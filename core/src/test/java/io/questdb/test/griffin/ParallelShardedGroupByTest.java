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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.mp.WorkerPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class ParallelShardedGroupByTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 500);
        super.setUp();
    }

    @Test
    public void testCountDistinctLongCardinalityEnablesSharding() throws Exception {
        // With 4 keys, only more than 100 distinct values (10x the threshold) can enable sharding.
        // v_104 exceeds that by one value per key, so missing a single value of each key fails the test.
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, ctx) -> {
            createCountDistinctShardingTable(compiler, ctx);
            for (String sql : new String[]{
                    "SELECT k, count_distinct(%s) cd FROM t ORDER BY k",
                    "SELECT k, count_distinct(%s + 0L) cd FROM t ORDER BY k",
                    "SELECT k, count_distinct(%s) cd FROM t WHERE k >= 0 ORDER BY k"
            }) {
                assertCountDistinctSharding(compiler, ctx, sql.formatted("v_100"), 25, false);
                assertCountDistinctSharding(compiler, ctx, sql.formatted("v_104"), 26, true);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCountDistinctLongCardinalityKeepsReusedQuerySharded() throws Exception {
        // A reused query starts sharded when its previous run counted enough distinct values.
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, ctx) -> {
            createCountDistinctShardingTable(compiler, ctx);
            for (String sql : new String[]{
                    "SELECT k, count_distinct(v_104 % $1) cd FROM t ORDER BY k",
                    "SELECT k, count_distinct(v_104) cd FROM t WHERE v_104 < $1 ORDER BY k"
            }) {
                ctx.getBindVariableService().setLong(0, 104);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    assertCountDistinctSharding(factory, ctx, sql, 26, true);
                    // This run starts sharded, so the sharded path does the counting.
                    assertCountDistinctSharding(factory, ctx, sql, 26, true);
                    // 4 values cannot enable sharding, only the previous run's count can.
                    ctx.getBindVariableService().setLong(0, 4);
                    assertCountDistinctSharding(factory, ctx, sql, 1, true);
                    assertCountDistinctSharding(factory, ctx, sql, 1, false);
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testCountDistinctLongKeyedBatchValuesAndFallback() throws Exception {
        assertMemoryLeak(() -> {
            for (int threshold : new int[]{10, 100_000}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, threshold);
                runParallel(2, (engine, compiler, ctx) -> {
                    execute(compiler, "CREATE TABLE t (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    execute(
                            compiler,
                            """
                                    INSERT INTO t VALUES
                                        (0, NULL, '2024-01-01T00:00:00.000000Z'),
                                        (0, NULL, '2024-01-01T00:00:01.000000Z'),
                                        (1, 0L, '2024-01-01T00:00:02.000000Z'),
                                        (1, 0L, '2024-01-01T00:00:03.000000Z'),
                                        (1, NULL, '2024-01-01T00:00:04.000000Z'),
                                        (2, -9_223_372_036_854_775_807L, '2024-01-01T00:00:05.000000Z'),
                                        (2, -9_223_372_036_854_775_807L, '2024-01-01T00:00:06.000000Z'),
                                        (2, 9_223_372_036_854_775_807L, '2024-01-01T00:00:07.000000Z'),
                                        (2, NULL, '2024-01-01T00:00:08.000000Z'),
                                        (3, -1L, '2024-01-01T00:00:09.000000Z'),
                                        (3, 0L, '2024-01-01T00:00:10.000000Z'),
                                        (3, 1L, '2024-01-01T00:00:11.000000Z'),
                                        (3, -9_223_372_036_854_775_807L, '2024-01-01T00:00:12.000000Z'),
                                        (3, 9_223_372_036_854_775_807L, '2024-01-01T00:00:13.000000Z'),
                                        (3, -1L, '2024-01-01T00:00:14.000000Z'),
                                        (3, 9_223_372_036_854_775_807L, '2024-01-01T00:00:15.000000Z')
                                    """,
                            ctx
                    );
                    execute(
                            compiler,
                            """
                                    INSERT INTO t
                                    SELECT (4 + (x % 196))::int, (x % 3)::long,
                                           dateadd('s', x::int, '2024-01-02T00:00:00.000000Z')
                                    FROM long_sequence(2_000)
                                    """,
                            ctx
                    );
                    execute(compiler, "ALTER TABLE t ADD COLUMN v_top LONG", ctx);
                    execute(
                            compiler,
                            """
                                    INSERT INTO t
                                    SELECT (x % 4)::int, NULL,
                                           dateadd('s', x::int, '2024-01-03T00:00:00.000000Z'),
                                           CASE WHEN (x % 4) = 0 THEN NULL
                                                WHEN (x % 4) = 1 THEN 7L
                                                WHEN (x % 4) = 2 THEN ((x / 4) % 2)::long
                                                ELSE ((x / 4) % 5)::long END
                                    FROM long_sequence(1_000)
                                    """,
                            ctx
                    );

                    final String expected = """
                            k\tcd
                            0\t0
                            1\t1
                            2\t2
                            3\t5
                            """;
                    assertParallel(compiler, ctx, "SELECT k, count_distinct(v) cd FROM t ORDER BY k LIMIT 4", expected);
                    assertParallel(compiler, ctx, "SELECT k, count_distinct(v + 0L) cd FROM t ORDER BY k LIMIT 4", expected);
                    assertParallel(compiler, ctx, "SELECT k, count_distinct(v_top) cd FROM t ORDER BY k LIMIT 4", expected);
                    assertParallel(
                            compiler,
                            ctx,
                            "SELECT k, count_distinct(v) cd FROM t WHERE k != 1 ORDER BY k LIMIT 3",
                            """
                                    k\tcd
                                    0\t0
                                    2\t2
                                    3\t5
                                    """
                    );
                    execute(compiler, "DROP TABLE t", ctx);
                });
            }
        });
    }

    @Test
    public void testOrderedMapDirectKeyBatchedAndSharded() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
            for (int threshold : new int[]{10, 100_000}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, threshold);
                runParallel(2, (engine, compiler, ctx) -> {
                    execute(compiler, "CREATE TABLE t (ki INT, kl LONG, kd DOUBLE, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    execute(
                            compiler,
                            """
                                    INSERT INTO t
                                    SELECT (x % 200)::int,
                                           (x % 200)::long,
                                           (x % 200)::double,
                                           ((x - 1) / 200 + 1)::long,
                                           dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                                    FROM long_sequence(4_000)
                                    """,
                            ctx
                    );
                    execute(compiler, "ALTER TABLE t ADD COLUMN ki_top INT", ctx);
                    execute(
                            compiler,
                            """
                                    INSERT INTO t
                                    SELECT (x % 200)::int,
                                           (x % 200)::long,
                                           (x % 200)::double,
                                           100L,
                                           dateadd('s', x::int, '2024-01-02T00:00:00.000000Z'),
                                           (x % 200)::int
                                    FROM long_sequence(1_000)
                                    """,
                            ctx
                    );

                    final String expectedAll = """
                            k\tc\ts\tmn\tmx\tcd
                            0\t25\t710\t1\t100\t21
                            1\t25\t710\t1\t100\t21
                            2\t25\t710\t1\t100\t21
                            """;
                    final String expectedFiltered = """
                            k\tc\ts\tmn\tmx\tcd
                            0\t20\t695\t6\t100\t16
                            1\t20\t695\t6\t100\t16
                            2\t20\t695\t6\t100\t16
                            """;
                    assertParallel(compiler, ctx, "SELECT ki k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t ORDER BY k LIMIT 3", expectedAll);
                    assertParallel(compiler, ctx, "SELECT ki k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t WHERE v > 5 ORDER BY k LIMIT 3", expectedFiltered);
                    assertParallel(compiler, ctx, "SELECT kl k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t ORDER BY k LIMIT 3", expectedAll);
                    assertParallel(compiler, ctx, "SELECT kl k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t WHERE v > 5 ORDER BY k LIMIT 3", expectedFiltered);

                    // Value-less GROUP BY forces batchEmptyValueStart == 0 on OrderedMap.
                    setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 4);
                    try {
                        assertParallel(
                                compiler,
                                ctx,
                                "SELECT kl k FROM t WHERE v > 5 GROUP BY kl ORDER BY k LIMIT 3",
                                """
                                        k
                                        0
                                        1
                                        2
                                        """
                        );
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
                    }

                    assertParallel(
                            compiler,
                            ctx,
                            "SELECT ki + 1 k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t ORDER BY k LIMIT 3",
                            """
                                    k\tc\ts\tmn\tmx\tcd
                                    1\t25\t710\t1\t100\t21
                                    2\t25\t710\t1\t100\t21
                                    3\t25\t710\t1\t100\t21
                                    """
                    );
                    assertParallel(
                            compiler,
                            ctx,
                            "SELECT ki + 1 k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t WHERE v > 5 ORDER BY k LIMIT 3",
                            """
                                    k\tc\ts\tmn\tmx\tcd
                                    1\t20\t695\t6\t100\t16
                                    2\t20\t695\t6\t100\t16
                                    3\t20\t695\t6\t100\t16
                                    """
                    );
                    assertParallel(
                            compiler,
                            ctx,
                            "SELECT ki_top k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t ORDER BY k LIMIT 3",
                            """
                                    k\tc\ts\tmn\tmx\tcd
                                    null\t4000\t42000\t1\t20\t20
                                    0\t5\t500\t100\t100\t1
                                    1\t5\t500\t100\t100\t1
                                    """
                    );
                    assertParallel(
                            compiler,
                            ctx,
                            "SELECT ki_top k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t WHERE v > 5 ORDER BY k LIMIT 3",
                            """
                                    k\tc\ts\tmn\tmx\tcd
                                    null\t3000\t39000\t6\t20\t15
                                    0\t5\t500\t100\t100\t1
                                    1\t5\t500\t100\t100\t1
                                    """
                    );
                    assertParallel(
                            compiler,
                            ctx,
                            "SELECT kd k, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t ORDER BY k LIMIT 3",
                            """
                                    k\tc\ts\tmn\tmx\tcd
                                    0.0\t25\t710\t1\t100\t21
                                    1.0\t25\t710\t1\t100\t21
                                    2.0\t25\t710\t1\t100\t21
                                    """
                    );
                    execute(compiler, "DROP TABLE t", ctx);
                });
            }
        });
    }

    @Test
    public void testOrderedMapMultiColumnFixedAndVarSizeSharded() throws Exception {
        assertMemoryLeak(() -> runParallel(2, (engine, compiler, ctx) -> {
            execute(compiler, "CREATE TABLE t (k1 INT, k2 LONG, kv VARCHAR, ks STRING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            execute(
                    compiler,
                    """
                            INSERT INTO t
                            SELECT (x % 1_000)::int,
                                   (x % 1_000)::long * 10,
                                   CASE WHEN (x % 1_000) = 0 THEN NULL
                                        WHEN (x % 1_000) = 1 THEN ''
                                        WHEN (x % 1_000) = 2 THEN 'utf8_🔥_key'
                                        ELSE concat('v_', (x % 1_000)) END,
                                   CASE WHEN (x % 1_000) = 0 THEN NULL
                                        ELSE concat('s_', (x % 1_000)) END,
                                   ((x - 1) / 1_000 + 1)::long,
                                   dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                            FROM long_sequence(4_000)
                            """,
                    ctx
            );

            assertParallel(
                    compiler,
                    ctx,
                    "SELECT k1, k2, count(*) c, sum(v) s FROM t ORDER BY k1, k2 LIMIT 3",
                    """
                            k1\tk2\tc\ts
                            0\t0\t4\t10
                            1\t10\t4\t10
                            2\t20\t4\t10
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT k1, k2, count(*) c, sum(v) s FROM t WHERE v > 1 ORDER BY k1, k2 LIMIT 3",
                    """
                            k1\tk2\tc\ts
                            0\t0\t3\t9
                            1\t10\t3\t9
                            2\t20\t3\t9
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT k1, kv, count(*) c, sum(v) s FROM t ORDER BY k1 LIMIT 4",
                    """
                            k1\tkv\tc\ts
                            0\t\t4\t10
                            1\t\t4\t10
                            2\tutf8_🔥_key\t4\t10
                            3\tv_3\t4\t10
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT k1, kv, count(*) c, sum(v) s FROM t WHERE v > 1 ORDER BY k1 LIMIT 4",
                    """
                            k1\tkv\tc\ts
                            0\t\t3\t9
                            1\t\t3\t9
                            2\tutf8_🔥_key\t3\t9
                            3\tv_3\t3\t9
                            """
            );
            assertParallelCount(
                    compiler,
                    ctx,
                    "SELECT count(*) c FROM (SELECT k1, kv FROM t GROUP BY k1, kv)",
                    """
                            c
                            1000
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT ks, count(*) c, sum(v) s FROM t ORDER BY ks LIMIT 3",
                    """
                            ks\tc\ts
                            \t4\t10
                            s_1\t4\t10
                            s_10\t4\t10
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT ks, count(*) c, sum(v) s FROM t WHERE v > 1 ORDER BY ks LIMIT 3",
                    """
                            ks\tc\ts
                            \t3\t9
                            s_1\t3\t9
                            s_10\t3\t9
                            """
            );
        }));
    }

    @Test
    public void testParquetFilteredShardedAndEmptyFilteredFrame() throws Exception {
        assertMemoryLeak(() -> runParallel(2, (engine, compiler, ctx) -> {
            execute(compiler, "CREATE TABLE t (ki INT, kl LONG, kv VARCHAR, flag INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            execute(
                    compiler,
                    """
                            INSERT INTO t
                            SELECT (x % 500)::int, (x % 500)::long, concat('k_', (x % 500)),
                                   1, 2L, dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                            FROM long_sequence(2_000)
                            """,
                    ctx
            );
            // Day 2 matches 0 rows under flag = 1, exercising the empty filtered frame exit.
            execute(
                    compiler,
                    """
                            INSERT INTO t
                            SELECT (x % 500)::int, (x % 500)::long, concat('k_', (x % 500)),
                                   0, 99L, dateadd('s', x::int, '2024-01-02T00:00:00.000000Z')
                            FROM long_sequence(1_000)
                            """,
                    ctx
            );
            execute(
                    compiler,
                    """
                            INSERT INTO t
                            SELECT (x % 500)::int, (x % 500)::long, concat('k_', (x % 500)),
                                   (x % 2)::int, 3L, dateadd('s', x::int, '2024-01-03T00:00:00.000000Z')
                            FROM long_sequence(2_000)
                            """,
                    ctx
            );
            execute(compiler, "ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'", ctx);

            assertParallel(
                    compiler,
                    ctx,
                    "SELECT ki, count(*) c, sum(v) s FROM t WHERE flag = 1 ORDER BY ki LIMIT 3",
                    """
                            ki\tc\ts
                            0\t4\t8
                            1\t8\t20
                            2\t4\t8
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT kl, count(*) c, sum(v) s FROM t WHERE flag = 1 ORDER BY kl LIMIT 3",
                    """
                            kl\tc\ts
                            0\t4\t8
                            1\t8\t20
                            2\t4\t8
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT kv, count(*) c, sum(v) s FROM t WHERE flag = 1 ORDER BY kv LIMIT 3",
                    """
                            kv\tc\ts
                            k_0\t4\t8
                            k_1\t8\t20
                            k_10\t4\t8
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT ki, kl, count(*) c, sum(v) s FROM t WHERE flag = 1 ORDER BY ki, kl LIMIT 3",
                    """
                            ki\tkl\tc\ts
                            0\t0\t4\t8
                            1\t1\t8\t20
                            2\t2\t4\t8
                            """
            );
        }));
    }

    @Test
    public void testShardBatchEmptyValueDispatch() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
        // Without a worker pool the owner processes every frame. The first partition
        // crosses the sharding threshold before the owner processes the second.
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, ctx) -> {
            execute(
                    compiler,
                    """
                            CREATE TABLE t AS (
                                SELECT (x % 100)::INT k, (x % 3)::INT k2, (x % 100)::VARCHAR s,
                                       x v, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(4000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    ctx
            );
            assertShardBatchEmptyValueDispatch(compiler, ctx, "k", true);
            assertShardBatchEmptyValueDispatch(compiler, ctx, "k, k2", false);
            assertShardBatchEmptyValueDispatch(compiler, ctx, "k + 1", false);
            assertShardBatchEmptyValueDispatch(compiler, ctx, "s", false);
        }, configuration, LOG));
    }

    @Test
    public void testShardedClusteredKeysDoNotOverReserveMemory() throws Exception {
        assertMemoryLeak(() -> {
            // Seed partition enables sharding; 3 MiB fits initial shards but fails if duplicate runs grow them.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 3 * 1024 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 40_000);
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 4 * 1024L);
            runParallel(1, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE t (ki INT, kl LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT (x % 200)::int, (x % 200)::long, 1L,
                                       dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                                FROM long_sequence(200)
                                """,
                        ctx
                );
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT ((x - 1) / 1000)::int,
                                       ((x - 1) / 1000)::long,
                                       1L,
                                       dateadd('u', x::int, '2024-01-02T00:00:00.000000Z')
                                FROM long_sequence(200_000)
                                """,
                        ctx
                );

                assertParallel(
                        compiler,
                        ctx,
                        "SELECT kl, count(*) c, min(v + 0L) mn FROM t ORDER BY kl LIMIT 3",
                        """
                                kl\tc\tmn
                                0\t1001\t1
                                1\t1001\t1
                                2\t1001\t1
                                """
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT ki, count(*) c, min(v + 0L) mn FROM t ORDER BY ki LIMIT 3",
                        """
                                ki\tc\tmn
                                0\t1001\t1
                                1\t1001\t1
                                2\t1001\t1
                                """
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT ki, count(*) c, sum(v) s, min(v) mn, max(v) mx, count_distinct(v) cd FROM t ORDER BY ki LIMIT 3",
                        """
                                ki\tc\ts\tmn\tmx\tcd
                                0\t1001\t1001\t1\t1\t1
                                1\t1001\t1001\t1\t1\t1
                                2\t1001\t1001\t1\t1\t1
                                """
                );
            });
        });
    }

    @Test
    public void testShardedFirstLastWithExpressionAndVarcharKeys() throws Exception {
        // first() and last() keep the rows with the lowest and highest row ids. Each hour is one
        // frame and lists the keys in the reverse order of the hour before, so a row id that ignored
        // its frame would pick another row. v is the row number, so first(v) = min(v) and
        // last(v) = max(v). Wide values keep expression keys on Unordered4Map and Unordered8Map,
        // and VARCHAR keys on UnorderedVarcharMap. Without a worker pool, the owner shards after
        // the first frame, and the reused factory starts sharded.
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 128);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, ctx) -> {
            execute(
                    compiler,
                    """
                            CREATE TABLE t AS (
                                SELECT k::INT ki, k kl, ('k_' || k)::VARCHAR kv, x v, ((x - 1) * 36_000_000)::TIMESTAMP ts
                                FROM (
                                    SELECT x, CASE WHEN ((x - 1) / 100) % 2 = 0 THEN (x - 1) % 100 ELSE 99 - (x - 1) % 100 END k
                                    FROM long_sequence(600)
                                )
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    ctx
            );
            for (String key : new String[]{"ki + 1", "kl + 1", "kv"}) {
                assertParallelCount(
                        compiler,
                        ctx,
                        "SELECT count() groups, sum(CASE WHEN f = mn AND l = mx THEN 1 ELSE 0 END) ok "
                                + "FROM (SELECT " + key + " k, min(v) mn, max(v) mx, first(v) f, last(v) l FROM t)",
                        """
                                groups\tok
                                100\t100
                                """
                );
            }
        }, configuration, LOG));
    }

    @Test
    public void testShardedScatterAcrossSuperBatches() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = 5_003;
            final int seedRows = keys;
            final int largeRows = 200_000;
            long unfilteredRows = 0;
            long unfilteredSum = 0;
            long filteredRows = 0;
            long filteredSum = 0;
            long filteredMax = 0;
            for (int n : new int[]{seedRows, largeRows}) {
                for (long x = 1; x <= n; x++) {
                    unfilteredRows++;
                    unfilteredSum += x;
                    if (x % 3 != 0) {
                        filteredRows++;
                        filteredSum += x;
                        filteredMax = Math.max(filteredMax, x);
                    }
                }
            }
            final String expectedUnfiltered = "groups\trows\ttotal_sum\n" + keys + "\t" + unfilteredRows + "\t" + unfilteredSum + "\n";
            final String expectedFiltered = "groups\trows\ttotal_sum\n" + keys + "\t" + filteredRows + "\t" + filteredSum + "\n";
            final String expectedWideUnfiltered = "groups\trows\ttotal_sum\tlo\thi\tav_cnt\n"
                    + keys + "\t" + unfilteredRows + "\t" + unfilteredSum + "\t1\t" + largeRows + "\t" + keys + "\n";
            final String expectedWideFiltered = "groups\trows\ttotal_sum\tlo\thi\tav_cnt\n"
                    + keys + "\t" + filteredRows + "\t" + filteredSum + "\t1\t" + filteredMax + "\t" + keys + "\n";

            // 100_000-row frames span multiple 32_768-row scatter chunks even after the 2/3 filter;
            // 3 frames across 2 workers guarantee at least one large frame runs after sharding enables.
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
            runParallel(2, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE t (ki INT, kl LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT (x % 5003)::int, (x % 5003)::long, x,
                                       dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                                FROM long_sequence(5_003)
                                """,
                        ctx
                );
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT (x % 5003)::int, (x % 5003)::long, x,
                                       dateadd('u', x::int, '2024-01-02T00:00:00.000000Z')
                                FROM long_sequence(200_000)
                                """,
                        ctx
                );

                final String nonVecSum = "sum(CASE WHEN v > 0 THEN v ELSE 0L END) sv";
                final String[] innerProjections = {
                        // Unordered4Map (4B key, 16B value)
                        "ki, count(*) c, " + nonVecSum,
                        // Unordered8Map (8B key, 16B value)
                        "kl, count(*) c, " + nonVecSum,
                        // OrderedMap 4B key (4B key, 48B value > 32B unordered limit)
                        "ki, count(*) c, " + nonVecSum + ", min(v) mn, max(v) mx, avg(v) av",
                        // OrderedMap 8B key (8B key, 48B value > 32B unordered limit)
                        "kl, count(*) c, " + nonVecSum + ", min(v) mn, max(v) mx, avg(v) av"
                };
                final String[] groupKeys = {"ki", "kl", "ki", "kl"};
                for (int i = 0; i < innerProjections.length; i++) {
                    final boolean isWide = i >= 2;
                    final String outerSelect = isWide
                            ? "SELECT count(*) groups, sum(c) rows, sum(sv) total_sum, min(mn) lo, max(mx) hi, count(av) av_cnt"
                            : "SELECT count(*) groups, sum(c) rows, sum(sv) total_sum";
                    assertParallelCount(
                            compiler,
                            ctx,
                            outerSelect + " FROM (SELECT " + innerProjections[i] + " FROM t GROUP BY " + groupKeys[i] + ")",
                            isWide ? expectedWideUnfiltered : expectedUnfiltered
                    );
                    assertParallelCount(
                            compiler,
                            ctx,
                            outerSelect + " FROM (SELECT " + innerProjections[i] + " FROM t WHERE v % 3 != 0 GROUP BY " + groupKeys[i] + ")",
                            isWide ? expectedWideFiltered : expectedFiltered
                    );
                }
            });
        });
    }

    @Test
    public void testShardedScatterMemoryLimitRecovery() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 4 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 4 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
            runParallel(2, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE t (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "INSERT INTO t SELECT x::int, x, dateadd('s', x::int, '2024-01-01T00:00:00.000000Z') FROM long_sequence(100_000)", ctx);

                // Expression arg avoids vectorized GroupBy while staying on Unordered4Map (4 + 16 <= 32B).
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024L);
                final String oomSql = "SELECT k, min(v + 0L), max(v + 0L) FROM t GROUP BY k";
                assertQuery(oomSql).noLeakCheck().withCompiler(compiler).withContext(ctx).assertsPlanContaining("Async Group By");
                boolean isOom = false;
                try (RecordCursorFactory factory = compiler.compile(oomSql, ctx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain until OOM
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        isOom = true;
                    }
                }
                Assert.assertTrue("expected memory limit breach", isOom);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024 * 1024L);
                assertParallelCount(
                        compiler,
                        ctx,
                        "SELECT count(*) c, sum(mn) sm FROM (SELECT k, min(v + 0L) mn, max(v + 0L) mx FROM t GROUP BY k)",
                        """
                                c\tsm
                                100000\t5000050000
                                """
                );
            });
        });
    }

    @Test
    public void testUnordered4MapShardedScatterAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Single worker ensures partition 1 enables sharding before partition 2 (35_000 rows > BATCH_SIZE) runs.
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 40_000);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_BATCH_SIZE, 16);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
            runParallel(1, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE t (ki INT, ip IPv4, sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT CASE WHEN x = 1 THEN NULL
                                            WHEN x = 2 THEN 0
                                            WHEN x = 3 THEN -2_147_483_647
                                            WHEN x = 4 THEN 2_147_483_647
                                            ELSE (x % 50)::int END,
                                       ((x % 50) + 1)::int::ipv4,
                                       concat('s', (x % 50))::symbol,
                                       x,
                                       dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                                FROM long_sequence(1_000)
                                """,
                        ctx
                );
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT (x % 50)::int,
                                       ((x % 50) + 1)::int::ipv4,
                                       concat('s', (x % 50))::symbol,
                                       (((x / 50) % 2) + 1)::long,
                                       dateadd('u', x::int, '2024-01-02T00:00:00.000000Z')
                                FROM long_sequence(35_000)
                                """,
                        ctx
                );

                // min(v + 0L) routes through AsyncGroupByRecordCursorFactory instead of vectorized GroupBy.
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT ki, count(*) c, min(v + 0L) mn, max(v + 0L) mx FROM t ORDER BY ki LIMIT 5",
                        """
                                ki\tc\tmn\tmx
                                null\t1\t1\t1
                                -2147483647\t1\t3\t3
                                0\t721\t1\t1000
                                1\t719\t1\t951
                                2\t719\t1\t952
                                """
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT ki, count(*) c, min(v) mn, max(v) mx FROM t WHERE v > 1 ORDER BY ki LIMIT 4",
                        """
                                ki\tc\tmn\tmx
                                -2147483647\t1\t3\t3
                                0\t371\t2\t1000
                                1\t369\t2\t951
                                2\t369\t2\t952
                                """
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT ip, count(*) c, min(v + 0L) mn FROM t ORDER BY ip LIMIT 3",
                        """
                                ip\tc\tmn
                                0.0.0.1\t720\t1
                                0.0.0.2\t720\t1
                                0.0.0.3\t720\t1
                                """
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT sym, count(*) c, min(v + 0L) mn FROM t ORDER BY sym LIMIT 3",
                        """
                                sym\tc\tmn
                                s0\t720\t1
                                s1\t720\t1
                                s10\t720\t1
                                """
                );

                final String reuseSql = "SELECT ki, count(*) c, min(v + 0L) mn FROM t GROUP BY ki ORDER BY ki LIMIT 3";
                assertQuery(reuseSql).noLeakCheck().withCompiler(compiler).withContext(ctx).assertsPlanContaining("Async Group By");
                try (RecordCursorFactory factory = compiler.compile(reuseSql, ctx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor(
                                """
                                        ki\tc\tmn
                                        null\t1\t1
                                        -2147483647\t1\t3
                                        0\t721\t1
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true,
                                sink
                        );
                    }
                    execute(compiler, "TRUNCATE TABLE t", ctx);
                    execute(
                            compiler,
                            """
                                    INSERT INTO t
                                    SELECT (x % 20)::int, (x % 20)::int::ipv4, 'a'::symbol, 5L,
                                           dateadd('s', x::int, '2024-01-03T00:00:00.000000Z')
                                    FROM long_sequence(200)
                                    """,
                            ctx
                    );
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor(
                                """
                                        ki\tc\tmn
                                        0\t10\t5
                                        1\t10\t5
                                        2\t10\t5
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true,
                                sink
                        );
                    }
                }

                execute(compiler, "ALTER TABLE t ADD COLUMN ki_top INT", ctx);
                execute(
                        compiler,
                        """
                                INSERT INTO t
                                SELECT (x % 20)::int, 1::ipv4, 'a'::symbol, 7L,
                                       dateadd('s', x::int, '2024-01-04T00:00:00.000000Z'),
                                       (x % 20)::int
                                FROM long_sequence(1_000)
                                """,
                        ctx
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT ki_top, count(*) c, min(v + 0L) mn FROM t ORDER BY ki_top LIMIT 3",
                        """
                                ki_top\tc\tmn
                                null\t200\t5
                                0\t50\t7
                                1\t50\t7
                                """
                );
                assertParallel(
                        compiler,
                        ctx,
                        "SELECT (ki + 1)::int k, count(*) c, min(v + 0L) mn FROM t ORDER BY k LIMIT 3",
                        """
                                k\tc\tmn
                                1\t60\t5
                                2\t60\t5
                                3\t60\t5
                                """
                );
            });
        });
    }

    @Test
    public void testUnordered8MapShardedScatterAndMapFallback() throws Exception {
        assertMemoryLeak(() -> runParallel(2, (engine, compiler, ctx) -> {
            execute(compiler, "CREATE TABLE t (kl LONG, kd DATE, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            execute(
                    compiler,
                    """
                            INSERT INTO t
                            SELECT CASE WHEN x = 1 THEN NULL
                                        WHEN x = 2 THEN 0L
                                        WHEN x = 3 THEN -9_223_372_036_854_775_807L
                                        WHEN x = 4 THEN 9_223_372_036_854_775_807L
                                        ELSE (x % 1_000)::long END,
                                   ((x % 1_000) * 1_000L)::date,
                                   ((x - 1) / 1_000 + 1)::long,
                                   dateadd('s', x::int, '2024-01-01T00:00:00.000000Z')
                            FROM long_sequence(4_000)
                            """,
                    ctx
            );

            assertParallel(
                    compiler,
                    ctx,
                    "SELECT kl, count(*) c, min(v) mn, max(v) mx FROM t ORDER BY kl LIMIT 5",
                    """
                            kl\tc\tmn\tmx
                            null\t1\t1\t1
                            -9223372036854775807\t1\t1\t1
                            0\t5\t1\t4
                            1\t3\t2\t4
                            2\t3\t2\t4
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT kl, count(*) c, min(v) mn, max(v) mx FROM t WHERE v > 1 ORDER BY kl LIMIT 3",
                    """
                            kl\tc\tmn\tmx
                            0\t3\t2\t4
                            1\t3\t2\t4
                            2\t3\t2\t4
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT kd, count(*) c FROM t ORDER BY kd LIMIT 2",
                    """
                            kd\tc
                            1970-01-01T00:00:00.000Z\t4
                            1970-01-01T00:00:01.000Z\t4
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT CASE WHEN kl = 9_223_372_036_854_775_807L THEN 9_223_372_036_854_775_807L ELSE kl + 1L END k, count(*) c, sum(v) s FROM t ORDER BY k LIMIT 5",
                    """
                            k\tc\ts
                            null\t1\t1
                            -9223372036854775806\t1\t1
                            1\t5\t11
                            2\t3\t9
                            3\t3\t9
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT CASE WHEN kl = 9_223_372_036_854_775_807L THEN 9_223_372_036_854_775_807L ELSE kl + 1L END k, count(*) c, sum(v) s FROM t WHERE v > 1 ORDER BY k LIMIT 3",
                    """
                            k\tc\ts
                            1\t3\t9
                            2\t3\t9
                            3\t3\t9
                            """
            );
        }));
    }

    @Test
    public void testUnorderedVarcharMapShardedAndHashCollision() throws Exception {
        assertMemoryLeak(() -> runParallel(2, (engine, compiler, ctx) -> {
            execute(compiler, "CREATE TABLE t (k VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            // 'aaaaaaaaaaaaaaaa' and 'DlbaaaaaB-3OPMy~' share the exact 64-bit Hash.hashMem64.
            execute(
                    compiler,
                    """
                            INSERT INTO t VALUES
                                (NULL, 10L, '2024-01-01T00:00:00.000000Z'),
                                (NULL, 20L, '2024-01-01T00:00:01.000000Z'),
                                ('', 3L, '2024-01-01T00:00:02.000000Z'),
                                ('', 4L, '2024-01-01T00:00:03.000000Z'),
                                ('utf8_🔥_str', 5L, '2024-01-01T00:00:04.000000Z'),
                                ('utf8_🔥_str', 6L, '2024-01-01T00:00:05.000000Z'),
                                ('aaaaaaaaaaaaaaaa', 100L, '2024-01-01T00:00:06.000000Z'),
                                ('DlbaaaaaB-3OPMy~', 200L, '2024-01-01T00:00:07.000000Z'),
                                ('aaaaaaaaaaaaaaaa', 101L, '2024-01-01T00:00:08.000000Z'),
                                ('DlbaaaaaB-3OPMy~', 202L, '2024-01-01T00:00:09.000000Z')
                            """,
                    ctx
            );
            execute(
                    compiler,
                    """
                            INSERT INTO t
                            SELECT concat('z_', (x % 500)),
                                   CASE WHEN (x % 2) = 0 THEN 0L ELSE 10L END,
                                   dateadd('s', x::int, '2024-01-02T00:00:00.000000Z')
                            FROM long_sequence(2_000)
                            """,
                    ctx
            );
            execute(
                    compiler,
                    """
                            INSERT INTO t VALUES
                                ('aaaaaaaaaaaaaaaa', 102L, '2024-01-03T00:00:00.000000Z'),
                                ('DlbaaaaaB-3OPMy~', 204L, '2024-01-03T00:00:01.000000Z'),
                                ('aaaaaaaaaaaaaaaa', 103L, '2024-01-03T00:00:02.000000Z'),
                                ('DlbaaaaaB-3OPMy~', 206L, '2024-01-03T00:00:03.000000Z')
                            """,
                    ctx
            );

            assertParallel(
                    compiler,
                    ctx,
                    "SELECT k, count(*) c, sum(v) s FROM t ORDER BY k LIMIT 5",
                    """
                            k\tc\ts
                            \t2\t30
                            \t2\t7
                            DlbaaaaaB-3OPMy~\t4\t812
                            aaaaaaaaaaaaaaaa\t4\t406
                            utf8_🔥_str\t2\t11
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT k, count(*) c, sum(v) s FROM t WHERE v > 5 ORDER BY k LIMIT 4",
                    """
                            k\tc\ts
                            \t2\t30
                            DlbaaaaaB-3OPMy~\t4\t812
                            aaaaaaaaaaaaaaaa\t4\t406
                            utf8_🔥_str\t1\t6
                            """
            );
            assertParallelCount(
                    compiler,
                    ctx,
                    "SELECT count(*) c FROM (SELECT k FROM t GROUP BY k)",
                    """
                            c
                            505
                            """
            );
            // Cast to VARCHAR because concat() returns STRING (which uses OrderedMap).
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT concat(k, '_x')::varchar k, count(*) c, sum(v) s FROM t ORDER BY k LIMIT 4",
                    """
                            k\tc\ts
                            DlbaaaaaB-3OPMy~_x\t4\t812
                            _x\t4\t37
                            aaaaaaaaaaaaaaaa_x\t4\t406
                            utf8_🔥_str_x\t2\t11
                            """
            );
            assertParallel(
                    compiler,
                    ctx,
                    "SELECT concat(k, '_x')::varchar k, count(*) c, sum(v) s FROM t WHERE v > 5 ORDER BY k LIMIT 4",
                    """
                            k\tc\ts
                            DlbaaaaaB-3OPMy~_x\t4\t812
                            _x\t2\t30
                            aaaaaaaaaaaaaaaa_x\t4\t406
                            utf8_🔥_str_x\t1\t6
                            """
            );
        }));
    }

    private void assertCountDistinctSharding(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            int expectedCount,
            boolean isShardingExpected
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            assertCountDistinctSharding(factory, ctx, sql, expectedCount, isShardingExpected);
        }
    }

    private void assertCountDistinctSharding(
            RecordCursorFactory factory,
            SqlExecutionContext ctx,
            String sql,
            int expectedCount,
            boolean isShardingExpected
    ) throws Exception {
        final String expected = """
                k\tcd
                0\t%1$d
                1\t%1$d
                2\t%1$d
                3\t%1$d
                """.formatted(expectedCount);
        final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, sql);
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
            // Closing the cursor resets the flag.
            Assert.assertEquals(sql, isShardingExpected, atom.isSharded());
        }
    }

    private void assertParallel(SqlCompiler compiler, SqlExecutionContext ctx, String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().withCompiler(compiler).withContext(ctx).assertsPlanContaining("Group By workers:");
        assertQuery(sql).noLeakCheck().withCompiler(compiler).withContext(ctx).expectSize().returns(expected);
    }

    private void assertParallelCount(SqlCompiler compiler, SqlExecutionContext ctx, String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().withCompiler(compiler).withContext(ctx).assertsPlanContaining("Group By workers:");
        assertQuery(sql).noLeakCheck().withCompiler(compiler).withContext(ctx).noRandomAccess().expectSize().returns(expected);
    }

    private void assertShardBatchEmptyValueDispatch(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String keys,
            boolean isInitializationExpected
    ) throws Exception {
        final String sql = "SELECT " + keys + ", min(v + 0L) FROM t GROUP BY " + keys;
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, sql);
            for (int pass = 0; pass < 2; pass++) {
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    // hasNext() finishes aggregation and merge. Closing the cursor resets the fragment.
                    Assert.assertTrue(sql, cursor.hasNext());
                    Assert.assertTrue(sql, atom.isSharded());
                    Assert.assertEquals(sql, isInitializationExpected, atom.getFragment(-1).isShardBatchEmptyValueInitialized());
                }
            }
        }
    }

    private void createCountDistinctShardingTable(SqlCompiler compiler, SqlExecutionContext ctx) throws Exception {
        // The last 500 rows hold NULLs, which must not count.
        execute(
                compiler,
                """
                        CREATE TABLE t AS (
                            SELECT (x % 4)::INT k,
                                   CASE WHEN x <= 2_000 THEN x % 100 END v_100,
                                   CASE WHEN x <= 2_000 THEN x % 104 END v_104,
                                   (x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(2_500)
                        ) TIMESTAMP(ts) PARTITION BY HOUR
                        """,
                ctx
        );
    }

    private void runParallel(int workers, CustomisableRunnable runnable) throws Exception {
        try (WorkerPool pool = new TestWorkerPool(workers, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, runnable, configuration, LOG);
        }
    }
}
