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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies that parallel keyed and unkeyed GROUP BY execute frames in deterministic per-lane
 * order so repeated evaluations agree bit-for-bit on floating-point sums, averages, ties, and
 * allocator-backed aggregates across worker schedules and fiber preemption.
 */
public class ParallelGroupByDeterminismTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        super.setUp();
    }

    @Test
    public void testArgMaxArgMinTiesDeterministicFiberHost() throws Exception {
        assertArgMaxArgMinTiesDeterministic(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testArgMaxArgMinTiesDeterministicLegacy() throws Exception {
        assertArgMaxArgMinTiesDeterministic(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testKeyedDoubleAggregatesDeterministicFiberHost() throws Exception {
        assertKeyedDoubleAggregatesDeterministic(WorkerPoolMode.FIBER_HOST, false);
    }

    @Test
    public void testKeyedDoubleAggregatesDeterministicLegacy() throws Exception {
        assertKeyedDoubleAggregatesDeterministic(WorkerPoolMode.LEGACY, false);
    }

    @Test
    public void testKeyedDoubleAggregatesDeterministicShardedFiberHost() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 4);
        assertKeyedDoubleAggregatesDeterministic(WorkerPoolMode.FIBER_HOST, true);
    }

    @Test
    public void testKeyedDoubleAggregatesDeterministicShardedLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 4);
        assertKeyedDoubleAggregatesDeterministic(WorkerPoolMode.LEGACY, true);
    }

    @Test
    public void testShardedMatchesNonShardedBitForBitFiberHost() throws Exception {
        assertShardedMatchesNonShardedBitForBit(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testShardedMatchesNonShardedBitForBitLegacy() throws Exception {
        assertShardedMatchesNonShardedBitForBit(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testMidLaneErrorAndRecoveryFiberHost() throws Exception {
        assertMidLaneErrorAndRecovery(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testMidLaneErrorAndRecoveryLegacy() throws Exception {
        assertMidLaneErrorAndRecovery(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testUnkeyedDoubleAggregatesDeterministicFiberHost() throws Exception {
        assertUnkeyedDoubleAggregatesDeterministic(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testUnkeyedDoubleAggregatesDeterministicLegacy() throws Exception {
        assertUnkeyedDoubleAggregatesDeterministic(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testVariableLengthAllocatorStatesFiberHost() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 4);
        assertVariableLengthAllocatorStates(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testVariableLengthAllocatorStatesLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 4);
        assertVariableLengthAllocatorStates(WorkerPoolMode.LEGACY);
    }

    private void assertArgMaxArgMinTiesDeterministic(WorkerPoolMode mode) throws Exception {
        runWithPool(mode, (eng, ctx) -> {
            eng.execute("""
                    CREATE TABLE ties (
                        ts TIMESTAMP,
                        k SYMBOL,
                        val DOUBLE,
                        payload VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            eng.execute("""
                    INSERT INTO ties
                    SELECT
                        timestamp_sequence('2025-01-01', 60_000_000L),
                        'k' || (x % 5),
                        100.0 + (x % 3)::DOUBLE,
                        'row_' || x
                    FROM long_sequence(10_000)""", ctx);

            final String sql = """
                    SELECT k, arg_max(payload, val) amax, arg_min(payload, val) amin
                    FROM ties
                    GROUP BY k
                    ORDER BY k""";
            assertQuery(sql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async Group By");

            final StringSink baseline = new StringSink();
            TestUtils.printSql(eng, ctx, sql, baseline);
            final String expected = baseline.toString();

            final StringSink actual = new StringSink();
            for (int i = 0; i < 16; i++) {
                actual.clear();
                TestUtils.printSql(eng, ctx, sql, actual);
                TestUtils.assertEquals(expected, actual);
            }
        });
    }

    private void assertKeyedDoubleAggregatesDeterministic(WorkerPoolMode mode, boolean sharded) throws Exception {
        runWithPool(mode, (eng, ctx) -> {
            final int keyMod = sharded ? 32 : 4;
            eng.execute("""
                    CREATE TABLE trades (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        venue SYMBOL,
                        px DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            eng.execute(
                    "INSERT INTO trades " +
                            "SELECT " +
                            "  timestamp_sequence('2025-01-01', 60_000_000L), " +
                            "  'S' || (x % " + keyMod + "), " +
                            "  CASE WHEN x % 2 = 0 THEN 'XLON' ELSE 'XNAS' END, " +
                            "  ((x * 137) % 10000) * 0.01 + 0.003 " +
                            "FROM long_sequence(12_000)",
                    ctx
            );

            final String[] aggs = {"sum(px)", "avg(px)", "ksum(px)"};
            for (String agg : aggs) {
                final String maxSubquery =
                        "WITH m AS (SELECT sym, " + agg + " s FROM trades WHERE venue = 'XLON' GROUP BY sym) " +
                                "SELECT count() FROM m WHERE s = (SELECT max(s) FROM m)";
                final String selfJoin =
                        "WITH m AS (SELECT sym, " + agg + " s FROM trades WHERE px >= 0.0 GROUP BY sym) " +
                                "SELECT count() FROM m a JOIN m b ON a.sym = b.sym AND a.s = b.s";

                assertQuery(maxSubquery).withEngine(eng).withContext(ctx).assertsPlanContaining("Async");
                assertQuery(selfJoin).withEngine(eng).withContext(ctx).assertsPlanContaining("Async");

                for (int i = 0; i < 12; i++) {
                    assertQuery(maxSubquery)
                            .withEngine(eng)
                            .withContext(ctx)
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n1\n");
                    assertQuery(selfJoin)
                            .withEngine(eng)
                            .withContext(ctx)
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n" + keyMod + "\n");
                }
            }
        });
    }

    private void assertMidLaneErrorAndRecovery(WorkerPoolMode mode) throws Exception {
        runWithPool(mode, (eng, ctx) -> {
            eng.execute("""
                    CREATE TABLE err_lanes (
                        ts TIMESTAMP,
                        k SYMBOL,
                        v VARCHAR,
                        px DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            eng.execute("""
                    INSERT INTO err_lanes
                    SELECT
                        timestamp_sequence('2025-01-01', 60_000_000L),
                        'S' || (x % 4),
                        CASE WHEN x = 3500 THEN 'bad' ELSE '42' END,
                        (x % 97) * 0.01
                    FROM long_sequence(8_000)""", ctx);

            final String failingSql = "SELECT k, count_distinct(v % 10L) FROM err_lanes GROUP BY k";
            assertQuery(failingSql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async Group By");
            for (int i = 0; i < 6; i++) {
                boolean failed = false;
                try {
                    TestUtils.printSql(eng, ctx, failingSql, new StringSink());
                } catch (ImplicitCastException expected) {
                    Assert.assertTrue(expected.getMessage().contains("inconvertible value"));
                    failed = true;
                }
                Assert.assertTrue("expected ImplicitCastException", failed);
            }

            // Follow-up valid query over the same table must succeed with zero leaked slots or memory.
            final String validSql = """
                    WITH m AS (SELECT k, sum(px) s FROM err_lanes WHERE px >= 0.0 GROUP BY k)
                    SELECT count() FROM m a JOIN m b ON a.k = b.k AND a.s = b.s""";
            assertQuery(validSql)
                    .withEngine(eng)
                    .withContext(ctx)
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n4\n");
        });
    }

    private void assertShardedMatchesNonShardedBitForBit(WorkerPoolMode mode) throws Exception {
        final String createSql = """
                CREATE TABLE sharded_cmp (
                    ts TIMESTAMP,
                    k SYMBOL,
                    px DOUBLE,
                    val DOUBLE,
                    payload VARCHAR
                ) TIMESTAMP(ts) PARTITION BY DAY""";
        final String insertSql = """
                INSERT INTO sharded_cmp
                SELECT
                    timestamp_sequence('2025-01-01', 60_000_000L),
                    'K' || lpad((x % 32)::VARCHAR, 2, '0'),
                    ((x * 137) % 10000) * 0.01 + 0.003,
                    100.0 + (x % 3)::DOUBLE,
                    'row_' || x
                FROM long_sequence(12_800)""";
        final String querySql = """
                SELECT
                    k,
                    count() c,
                    sum(px) spx,
                    avg(px) apx,
                    arg_max(payload, val) amax,
                    arg_min(payload, val) amin
                FROM sharded_cmp
                GROUP BY k
                ORDER BY k""";

        final StringSink nonSharded = new StringSink();
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000_000);
        runWithPool(mode, (eng, ctx) -> {
            eng.execute("DROP TABLE IF EXISTS sharded_cmp", ctx);
            eng.execute(createSql, ctx);
            eng.execute(insertSql, ctx);
            assertQuery(querySql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async Group By");
            TestUtils.printSql(eng, ctx, querySql, nonSharded);
        });

        final StringSink sharded = new StringSink();
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 4);
        runWithPool(mode, (eng, ctx) -> {
            eng.execute("DROP TABLE IF EXISTS sharded_cmp", ctx);
            eng.execute(createSql, ctx);
            eng.execute(insertSql, ctx);
            assertQuery(querySql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async Group By");
            TestUtils.printSql(eng, ctx, querySql, sharded);
        });

        TestUtils.assertEquals(nonSharded, sharded);
        // Independently verify key count (32 keys * 400 rows each = 12,800 rows) and exact count column.
        final String[] lines = sharded.toString().split("\n");
        Assert.assertEquals(33, lines.length);
        for (int i = 1; i < lines.length; i++) {
            final String[] cols = lines[i].split("\t");
            Assert.assertEquals("400", cols[1]);
        }
    }

    private void assertUnkeyedDoubleAggregatesDeterministic(WorkerPoolMode mode) throws Exception {
        runWithPool(mode, (eng, ctx) -> {
            eng.execute("""
                    CREATE TABLE unkeyed (
                        ts TIMESTAMP,
                        flag INT,
                        px DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            eng.execute("""
                    INSERT INTO unkeyed
                    SELECT
                        timestamp_sequence('2025-01-01', 60_000_000L),
                        (x % 3)::INT,
                        ((x * 131) % 9973) * 0.01 + 0.007
                    FROM long_sequence(12_000)""", ctx);

            final String[] queries = {
                    // Vectorized unkeyed (computeBatch)
                    "WITH m AS (SELECT sum(px) s, avg(px) a FROM unkeyed) SELECT count() FROM m a JOIN m b ON a.s = b.s AND a.a = b.a",
                    // Non-vectorized unkeyed (ksum)
                    "WITH m AS (SELECT ksum(px) s FROM unkeyed) SELECT count() FROM m a JOIN m b ON a.s = b.s",
                    // Filtered unkeyed
                    "WITH m AS (SELECT sum(px) s, ksum(px) ks FROM unkeyed WHERE flag != 0) SELECT count() FROM m a JOIN m b ON a.s = b.s AND a.ks = b.ks",
            };
            for (String sql : queries) {
                assertQuery(sql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async");
                for (int i = 0; i < 12; i++) {
                    assertQuery(sql)
                            .withEngine(eng)
                            .withContext(ctx)
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n1\n");
                }
            }
        });
    }

    private void assertVariableLengthAllocatorStates(WorkerPoolMode mode) throws Exception {
        runWithPool(mode, (eng, ctx) -> {
            eng.execute("""
                    CREATE TABLE alloc_t (
                        ts TIMESTAMP,
                        k SYMBOL,
                        tag VARCHAR,
                        v DOUBLE,
                        id LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            eng.execute("""
                    INSERT INTO alloc_t
                    SELECT
                        timestamp_sequence('2025-01-01', 60_000_000L),
                        'K' || (x % 12),
                        'v' || (x % 7),
                        (x % 100) * 0.25,
                        x % 250
                    FROM long_sequence(8_000)""", ctx);

            final String keyedSql = """
                    SELECT
                        k,
                        count_distinct(id) cd,
                        min(tag) mtag,
                        array_sum(array_agg(v)) asum
                    FROM alloc_t
                    GROUP BY k
                    ORDER BY k""";
            assertQuery(keyedSql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async Group By");

            final StringSink baselineKeyed = new StringSink();
            TestUtils.printSql(eng, ctx, keyedSql, baselineKeyed);
            final String expectedKeyed = baselineKeyed.toString();

            final String unkeyedSql = """
                    SELECT
                        count_distinct(id) cd,
                        min(tag) mtag,
                        array_sum(array_agg(v)) asum
                    FROM alloc_t""";
            assertQuery(unkeyedSql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async Group By");

            final StringSink baselineUnkeyed = new StringSink();
            TestUtils.printSql(eng, ctx, unkeyedSql, baselineUnkeyed);
            final String expectedUnkeyed = baselineUnkeyed.toString();

            final StringSink actual = new StringSink();
            for (int i = 0; i < 8; i++) {
                actual.clear();
                TestUtils.printSql(eng, ctx, keyedSql, actual);
                TestUtils.assertEquals(expectedKeyed, actual);

                actual.clear();
                TestUtils.printSql(eng, ctx, unkeyedSql, actual);
                TestUtils.assertEquals(expectedUnkeyed, actual);
            }
        });
    }

    @Test
    public void testFiberModeLaneChainingAndHandoffDeterministic() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 500);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 500);
        runWithPool(WorkerPoolMode.FIBER_HOST, (eng, ctx) -> {
            eng.execute("""
                    CREATE TABLE fiber_t AS (
                        SELECT
                            timestamp_sequence('2024-01-01', 1_000_000L) ts,
                            'S' || (x % 8) sym,
                            ((x * 131) % 10000) * 0.01 + 0.003 px,
                            x id
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String sql = "SELECT sym, count() c, sum(px) s FROM fiber_t WHERE id % 3 <> 0 GROUP BY sym ORDER BY sym";
            assertQuery(sql).withEngine(eng).withContext(ctx).assertsPlanContaining("Async");

            final StringSink baseline = new StringSink();
            TestUtils.printSql(eng, ctx, sql, baseline);
            final String expected = baseline.toString();

            final StringSink actual = new StringSink();
            for (int i = 0; i < 10; i++) {
                actual.clear();
                TestUtils.printSql(eng, ctx, sql, actual);
                TestUtils.assertEquals(expected, actual);
            }
        });
    }

    private void runWithPool(WorkerPoolMode mode, PoolTask task) throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool("parallelGroupByDet", 4, Metrics.DISABLED, mode);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                ctx.initNow();
                task.run(engine, ctx);
            } finally {
                pool.halt();
            }
        });
    }

    @FunctionalInterface
    private interface PoolTask {
        void run(CairoEngine engine, SqlExecutionContext ctx) throws Exception;
    }
}
