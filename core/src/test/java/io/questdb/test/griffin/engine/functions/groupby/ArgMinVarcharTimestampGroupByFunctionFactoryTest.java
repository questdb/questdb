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
 * Tests for arg_min(varchar, timestamp) - returns varchar value at min timestamp key.
 */
public class ArgMinVarcharTimestampGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testArgMinAllNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES (null, null), (null, null)");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\n\n");
        });
    }

    @Test
    public void testArgMinEmptyStringValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES ('', '2023-01-01T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z')");
            assertQuery("SELECT arg_min(value, key), length(arg_min(value, key)) len FROM tab")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("arg_min\tlen\n\t0\n");
        });
    }

    @Test
    public void testArgMinEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\n\n");
            assertQuery("SELECT value, arg_min(value, key) FROM tab").noLeakCheck().expectSize().returns("value\targ_min\n");
        });
    }

    @Test
    public void testArgMinMixedNullValueAndNullKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES (null, '2023-01-01T00:00:00.000000Z'), ('beta', null)");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\n\n");
        });
    }

    @Test
    public void testArgMinParallel() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT rnd_symbol('A','B','C') sym, rnd_varchar('foo','bar','baz','qux') value, timestamp_sequence(0, 1000) key
                        FROM long_sequence(10_000)
                    )""");
            final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
            try (WorkerPool pool = new TestWorkerPool(4, workerPoolMode)) {
                TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> assertQuery("SELECT sym, arg_min(value, key) FROM tab GROUP BY sym ORDER BY sym")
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
                                              values: [arg_min(value, key)]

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
                                              values: [arg_min(value, key)]
                                        """)
                        .assertsPlan(
                                """
                                        Encode sort light
                                          keys: [sym]
                                            Async Group By workers: 4
                                              keys: [sym]
                                              values: [arg_min(value,key)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                        """
                        ), configuration, LOG);
            }
        });
    }

    @Test
    public void testArgMinParallelAllNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, null::TIMESTAMP key FROM long_sequence(100_000))");
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> assertQuery("SELECT sym, arg_min(value, key) FROM tab GROUP BY sym ORDER BY sym")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .returns("sym\targ_min\nA\t\nB\t\nC\t\nD\t\nE\t\n"), configuration, LOG);
            }
        });
    }

    @Test
    public void testArgMinParallelChunky() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, timestamp_sequence(0, 1000) key FROM long_sequence(20_000))");
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                    String sql = "SELECT sym, arg_min(value, key) FROM tab GROUP BY sym ORDER BY sym";
                    TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MIN_ORACLE, sql, LOG);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testArgMinParallelKeyedAndNotKeyed() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            (x % 5)::SYMBOL sym,
                            ('s' || (x % 100))::SYMBOL sym_value,
                            ('v' || x)::STRING str_value,
                            ('v' || x)::VARCHAR varchar_value,
                            CASE WHEN x <= 100_000 THEN null ELSE (200_001 - x)::TIMESTAMP END key
                        FROM long_sequence(200_000)
                    )""");
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                    assertQuery("""
                            SELECT sym, arg_min(sym_value, key) k, arg_min(str_value, key) s, arg_min(varchar_value, key) v
                            FROM tab
                            GROUP BY sym
                            ORDER BY sym
                            """)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    sym\tk\ts\tv
                                    0\ts0\tv200000\tv200000
                                    1\ts96\tv199996\tv199996
                                    2\ts97\tv199997\tv199997
                                    3\ts98\tv199998\tv199998
                                    4\ts99\tv199999\tv199999
                                    """);
                    assertQuery("SELECT arg_min(sym_value, key) k, arg_min(str_value, key) s, arg_min(varchar_value, key) v FROM tab")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("k\ts\tv\ns0\tv200000\tv200000\n");
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testArgMinParallelMergeNullDestValidSrc() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, CASE WHEN x <= 10_000 THEN null::TIMESTAMP ELSE timestamp_sequence(0, 1000) END key FROM long_sequence(20_000))");
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                    String sql = "SELECT sym, arg_min(value, key) FROM tab GROUP BY sym ORDER BY sym";
                    TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MIN_ORACLE, sql, LOG);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testArgMinParallelWithNullKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, CASE WHEN x % 2 = 0 THEN null::TIMESTAMP ELSE timestamp_sequence(0, 1000) END key FROM long_sequence(20_000))");
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                    String sql = "SELECT sym, arg_min(value, key) FROM tab GROUP BY sym ORDER BY sym";
                    TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MIN_ORACLE, sql, LOG);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testArgMinSimple() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES ('alpha', '2023-01-02T00:00:00.000000Z'), ('beta', '2023-01-01T00:00:00.000000Z'), ('gamma', '2023-01-03T00:00:00.000000Z')");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\nbeta\n");
        });
    }

    @Test
    public void testArgMinSymbolAndStringValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (sym_value SYMBOL, str_value STRING, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES ('alpha', 'one', '2023-01-02T00:00:00.000000Z'), ('beta', 'two', '2023-01-01T00:00:00.000000Z'), ('gamma', 'three', '2023-01-03T00:00:00.000000Z')");
            assertQuery("""
                    SELECT
                        arg_min(sym_value, key) k, arg_min(str_value, key) s,
                        typeOf(arg_min(sym_value, key)) k_type, typeOf(arg_min(str_value, key)) s_type,
                        typeOf(arg_max(sym_value, key)) k_max_type, typeOf(arg_max(str_value, key)) s_max_type
                    FROM tab
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            k\ts\tk_type\ts_type\tk_max_type\ts_max_type
                            beta\ttwo\tVARCHAR\tVARCHAR\tVARCHAR\tVARCHAR
                            """);
        });
    }

    @Test
    public void testArgMinTieBreaking() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES ('alpha', '2023-01-01T00:00:00.000000Z'), ('beta', '2023-01-01T00:00:00.000000Z'), ('gamma', '2023-01-03T00:00:00.000000Z')");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\nalpha\n");
        });
    }

    @Test
    public void testArgMinWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (sym SYMBOL, value VARCHAR, key TIMESTAMP)");
            execute("""
                    INSERT INTO tab VALUES
                        ('A', 'alpha', '2023-01-01T00:00:00.000000Z'),
                        ('A', 'beta', '2023-01-03T00:00:00.000000Z'),
                        ('B', 'gamma', '2023-01-05T00:00:00.000000Z'),
                        ('B', 'delta', '2023-01-04T00:00:00.000000Z'),
                        ('C', null, '2023-01-02T00:00:00.000000Z'),
                        ('C', 'epsilon', null)
                    """);
            assertQuery("SELECT sym, arg_min(value, key) FROM tab ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("sym\targ_min\nA\talpha\nB\tdelta\nC\t\n");
        });
    }

    @Test
    public void testArgMinWithNullKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES ('alpha', null), ('beta', '2023-01-03T00:00:00.000000Z'), ('gamma', '2023-01-02T00:00:00.000000Z')");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\ngamma\n");
        });
    }

    @Test
    public void testArgMinWithNullValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES (null, '2023-01-01T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z')");
            assertQuery("SELECT arg_min(value, key), length(arg_min(value, key)) len FROM tab")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("arg_min\tlen\n\t-1\n");
        });
    }

    @Test
    public void testArgMinWithNullValueNotAtMin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (value VARCHAR, key TIMESTAMP)");
            execute("INSERT INTO tab VALUES (null, '2023-01-03T00:00:00.000000Z'), ('beta', '2023-01-01T00:00:00.000000Z')");
            assertQuery("SELECT arg_min(value, key) FROM tab").noLeakCheck().noRandomAccess().expectSize().returns("arg_min\nbeta\n");
        });
    }
}
