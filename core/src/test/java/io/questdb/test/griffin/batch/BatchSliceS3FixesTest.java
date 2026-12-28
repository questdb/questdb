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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic regression tests for all 15 Baseline Slice S3 planners, lowering, and explain fixes.
 */
public class BatchSliceS3FixesTest extends AbstractCairoTest {

    /**
     * Group 1 ([S3-C1]): Multi-stage alias-referencing projections ({@code a + 1 AS x, x AS y, y + 2 AS z},
     * {@code a AS x, x + 1 AS y}, deeper chains, mixed types, casts, NULLs, and repeated cached execution).
     */
    @Test(timeout = 60_000)
    public void testMultiStageAliasReferencingProjections() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            BatchPlannerWhiteBoxVerifiers.verifyMultiStageAliasProjection(engine, context);
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            CASE WHEN x % 7 = 0 THEN NULL ELSE x END a,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE ('s' || (x % 4)) END::SYMBOL sym,
                            CASE WHEN x % 6 = 0 THEN NULL ELSE ('v' || x) END::VARCHAR v,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(250)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String[] queries = {
                    // Alias chain after computed expression
                    "SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t",
                    // Derived-table wrapper exercising ProjectionMerge + PhysicalProjection.addStages
                    "SELECT * FROM (SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t)",
                    "SELECT y, x FROM (SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t)",
                    "SELECT x, y, y AS y2, z FROM (SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t)",
                    "SELECT z + 10 AS z10 FROM (SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t)",
                    // Pure input alias referenced by later computed expression
                    "SELECT a AS x, x + 1 AS y FROM t",
                    // Identity-cast intra-SELECT alias chains and derived-table wrappers
                    "SELECT a::LONG AS x, x + 1 AS y FROM t",
                    "SELECT a + 1 AS x, x::LONG AS y, y + 2 AS z FROM t",
                    "SELECT x, y, z FROM (SELECT a + 1 AS x, x::LONG AS y, y + 2 AS z FROM t)",
                    "SELECT x, y FROM (SELECT a::LONG AS x, x + 1 AS y FROM t)",
                    // Pure multi-hop alias chain with no computation
                    "SELECT a AS x, x AS y, y AS z FROM t",
                    // Deep mixed input-alias and computed-alias chains
                    "SELECT a AS x, x AS y, y + 2 AS z, z AS w, w * 3 AS q FROM t",
                    "SELECT a + 1 AS x, x AS y, y AS w, w + x AS z, z AS u, u - 1 AS v FROM t",
                    // Alias chains with casts, SYMBOL, VARCHAR, NULLs
                    "SELECT a + 1 AS x, x AS y, y::DOUBLE AS d, d AS d2, d2 + 0.5 AS res FROM t",
                    "SELECT sym AS s1, s1 AS s2, length(s2) AS slen, slen AS slen2, slen2 + 10 AS slen3 FROM t",
                    "SELECT v AS v1, v1 AS v2, concat(v2, '_ok') AS v3, v3 AS v4, length(v4) AS vlen FROM t",
                    // Inside subquery, filter, GROUP BY, ORDER BY, LIMIT, UNION ALL
                    "SELECT z, count() c FROM (SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t) WHERE z IS NOT NULL GROUP BY z ORDER BY z LIMIT 20",
                    """
                    WITH p AS (SELECT a + 1 AS x, x AS y, y + 2 AS z FROM t WHERE a <= 40)
                    SELECT x, y, z FROM p WHERE z > 10
                    UNION ALL
                    SELECT a AS x, x AS y, y + 1 AS z FROM t WHERE a <= 15
                    ORDER BY 1, 2, 3""",
            };

            for (String sql : queries) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                for (String variant : new String[]{sql, "SELECT /*+ parallel(1) */ * FROM (" + sql + ")"}) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(variant, context).getRecordCursorFactory()) {
                        // Execute twice on the same cached factory to prove non-pooled resolved expressions stay intact
                        for (int run = 0; run < 2; run++) {
                            TestUtils.assertEquals(variant + " run=" + run, expected, rows(factory, context));
                        }
                    }
                }
            }
        });
    }

    /**
     * Group 2 ([S3-C2]): Serial hash GROUP BY stream-order restoration on {@code drivers == 1} and morsel-grouped
     * paths when {@code streamKeyIndex >= 0} falls back to hash grouping with downstream elided ORDER BY / FILL / WINDOW.
     */
    @Test(timeout = 60_000)
    public void testSerialHashGroupByStreamOrderRestoration() throws Exception {
        assertMemoryLeak(() -> {
            BatchPlannerWhiteBoxVerifiers.verifySerialHashGroupByStreamSortFallback(engine, sqlExecutionContext);

            execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 17)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("CREATE TABLE d AS (SELECT x::INT k, x * 2 w FROM long_sequence(17))");

            final String[] queries = {
                    // Stream-key GROUP BY under 1-thread hint with downstream ORDER BY, WINDOW, and FILL
                    "SELECT /*+ parallel(1) */ timestamp_floor('1h', ts) b, sum(v) s FROM t GROUP BY b ORDER BY b",
                    "SELECT /*+ parallel(1) */ timestamp_floor('1h', ts) b, sum(v) s FROM t GROUP BY b ORDER BY b DESC",
                    "SELECT /*+ parallel(1) */ b, s, sum(s) OVER (ORDER BY b) run FROM (SELECT timestamp_floor('1h', ts) b, sum(v) s FROM t GROUP BY b)",
                    // Hash-grouped aggregate feeding downstream GROUP BY / ORDER BY
                    "SELECT /*+ parallel(1) */ b, sum(s) total FROM (SELECT k, timestamp_floor('1h', ts) b, sum(v) s FROM t GROUP BY k, b) GROUP BY b ORDER BY b",
                    // Join + stream-key GROUP BY + ORDER BY
                    "SELECT /*+ parallel(1) */ timestamp_floor('1h', t.ts) b, sum(t.v + d.w) s FROM t JOIN d ON t.k = d.k GROUP BY b ORDER BY b",
            };
            for (String sql : queries) {
                final String legacySql = sql.replace("/*+ parallel(1) */ ", "");
                final String expected = rows(QueryEngine.LEGACY, legacySql);
                TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
                TestUtils.assertEquals(legacySql, expected, rows(QueryEngine.BATCH, legacySql));
            }
        });

        // Also test on 4 workers with parallel(1) and parallel execution
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 13)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT b, s, sum(s) OVER (ORDER BY b) run FROM (SELECT timestamp_floor('1h', ts) b, sum(v) s FROM t GROUP BY b)";
            final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
            TestUtils.assertEquals(sql, expected, rows(compiler, context, QueryEngine.BATCH, sql));
            final String serialSql = "SELECT /*+ parallel(1) */ * FROM (" + sql + ")";
            TestUtils.assertEquals(serialSql, expected, rows(compiler, context, QueryEngine.BATCH, serialSql));
        });
    }

    /**
     * Group 3 ([S3-C3]): {@code BatchFallibility.canFail()} matches Rust {@code can_fail} semantics under {@code LIMIT}
     * so row 0 succeeds and row 1+ runtime errors are never evaluated ahead of {@code LIMIT 1}.
     */
    @Test(timeout = 60_000)
    public void testBatchFallibilityMatchesRustUnderLimit() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Row 0 is completely valid for every expression; rows 1..16_383 trigger runtime errors across
                // multiple page frames / morsels on 4 workers so speculative evaluation ahead of LIMIT 1 would fail.
                engine.execute("""
                        CREATE TABLE fallible AS (
                            SELECT
                                x,
                                CASE WHEN x = 1 THEN '2020-01-01T00:00:00.000000Z'::TIMESTAMP
                                     ELSE '3000-01-01T00:00:00.000000Z'::TIMESTAMP END ts_micro,
                                CASE WHEN x = 1 THEN '2020-01-01T00:00:00.000000001Z'::TIMESTAMP_NS
                                     ELSE '2020-01-02T00:00:00.000000001Z'::TIMESTAMP_NS END ts_nano,
                                CASE WHEN x = 1 THEN '2020-01-01'::DATE
                                     ELSE '3000-01-01'::DATE END d_col,
                                CASE WHEN x = 1 THEN '1'::CHAR ELSE 'z'::CHAR END ch_num,
                                CASE WHEN x = 1 THEN 'T'::CHAR ELSE 'z'::CHAR END ch_bool,
                                CASE WHEN x = 1 THEN 2 ELSE -1 END sub_len,
                                CASE WHEN x = 1 THEN 4 ELSE 2_000_000 END pad_len,
                                'hello'::VARCHAR txt
                            FROM long_sequence(16_384)
                        )""", context);

                final String[][] cases = {
                        // {projection expr, filter predicate that matches row 0 and fails on row 1+}
                        {"CAST(ts_micro AS TIMESTAMP_NS)", "CAST(ts_micro AS TIMESTAMP_NS) IS NOT NULL"},
                        {"CAST(d_col AS TIMESTAMP_NS)", "CAST(d_col AS TIMESTAMP_NS) IS NOT NULL"},
                        {"CAST(ch_num AS BYTE)", "CAST(ch_num AS BYTE) = 1"},
                        {"CAST(ch_num AS SHORT)", "CAST(ch_num AS SHORT) = 1"},
                        {"CAST(ch_num AS INT)", "CAST(ch_num AS INT) = 1"},
                        {"CAST(ch_num AS LONG)", "CAST(ch_num AS LONG) = 1"},
                        {"CAST(ch_num AS FLOAT)", "CAST(ch_num AS FLOAT) = 1.0"},
                        {"CAST(ch_num AS DOUBLE)", "CAST(ch_num AS DOUBLE) = 1.0"},
                        {"CAST(ch_bool AS BOOLEAN)", "CAST(ch_bool AS BOOLEAN)"},
                        {"datediff('s', ts_micro, ts_nano)", "datediff('s', ts_micro, ts_nano) >= 0"},
                        {"datediff('s', ts_nano, ts_micro)", "datediff('s', ts_nano, ts_micro) >= 0"},
                        {"datediff('s', d_col, ts_nano)", "datediff('s', d_col, ts_nano) >= 0"},
                        {"ts_nano BETWEEN d_col AND '2020-01-03T00:00:00.000000001Z'::TIMESTAMP_NS",
                                "ts_nano BETWEEN d_col AND '2020-01-03T00:00:00.000000001Z'::TIMESTAMP_NS"},
                        {"ts_nano BETWEEN ts_micro AND '2020-01-03T00:00:00.000000001Z'::TIMESTAMP_NS",
                                "ts_nano BETWEEN ts_micro AND '2020-01-03T00:00:00.000000001Z'::TIMESTAMP_NS"},
                        {"ts_micro = ts_nano", "NOT (ts_micro = ts_nano)"},
                        {"ts_micro < ts_nano", "ts_micro < ts_nano"},
                        {"coalesce(ts_micro, ts_nano)", "coalesce(ts_micro, ts_nano) IS NOT NULL"},
                        {"greatest(ts_micro, ts_nano)", "greatest(ts_micro, ts_nano) IS NOT NULL"},
                        {"least(ts_micro, ts_nano)", "least(ts_micro, ts_nano) IS NOT NULL"},
                        {"CASE WHEN x > 0 THEN ts_micro ELSE ts_nano END", "CASE WHEN x > 0 THEN ts_micro ELSE ts_nano END IS NOT NULL"},
                        {"substring(txt, 1, sub_len)", "substring(txt, 1, sub_len) = 'he'"},
                        {"lpad(txt, pad_len, 'x')", "lpad(txt, pad_len, 'x') IS NOT NULL"},
                        {"rpad(txt, pad_len, 'x')", "rpad(txt, pad_len, 'x') IS NOT NULL"},
                };

                for (String[] tc : cases) {
                    final String expr = tc[0];
                    final String pred = tc[1];

                    // 1) White-box Java vs Rust fallibility parity on both projection and filter descriptors
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory projFactory = compiler.compile("SELECT " + expr + " v FROM fallible", context).getRecordCursorFactory()) {
                        BatchPlannerWhiteBoxVerifiers.verifyBatchFallibilityParity(projFactory, true);
                    }
                    try (RecordCursorFactory filterFactory = compiler.compile("SELECT x FROM fallible WHERE " + pred + " LIMIT 1", context).getRecordCursorFactory()) {
                        BatchPlannerWhiteBoxVerifiers.verifyBatchFallibilityParity(filterFactory, true);
                    }

                    // 2) Projection under LIMIT 1 succeeds (both 4T and 1T) and matches LEGACY
                    final String limitedProjSql = "SELECT " + expr + " v FROM fallible LIMIT 1";
                    final String expectedProj = rows(compiler, context, QueryEngine.LEGACY, limitedProjSql);
                    TestUtils.assertEquals("4T " + limitedProjSql, expectedProj, rows(compiler, context, QueryEngine.BATCH, limitedProjSql));
                    final String serialLimitedProjSql = "SELECT /*+ parallel(1) */ " + expr + " v FROM fallible LIMIT 1";
                    TestUtils.assertEquals("1T " + serialLimitedProjSql, expectedProj, rows(compiler, context, QueryEngine.BATCH, serialLimitedProjSql));

                    // 3) Filter BELOW LIMIT 1 on 4 workers succeeds on row 0 without evaluating row 1+ ahead of LIMIT 1
                    final String limitedFilterSql = "SELECT x FROM fallible WHERE " + pred + " LIMIT 1";
                    TestUtils.assertEquals("4T " + limitedFilterSql, "x\n1\n", rows(compiler, context, QueryEngine.BATCH, limitedFilterSql));
                    final String serialLimitedFilterSql = "SELECT /*+ parallel(1) */ x FROM fallible WHERE " + pred + " LIMIT 1";
                    TestUtils.assertEquals("1T " + serialLimitedFilterSql, "x\n1\n", rows(compiler, context, QueryEngine.BATCH, serialLimitedFilterSql));

                    // 4) Confirm row 1+ actually fails in BOTH engines when LIMIT 2 reaches row 1
                    final String fullSql = "SELECT " + expr + " v FROM fallible LIMIT 2";
                    assertQueryFails(compiler, context, QueryEngine.LEGACY, fullSql);
                    assertQueryFails(compiler, context, QueryEngine.BATCH, fullSql);
                    assertQueryFails(compiler, context, QueryEngine.BATCH, "SELECT x FROM fallible WHERE " + pred + " LIMIT 2");
                }

                // BAR with width exceeding max buffer length on row 1+ (fails in both engines)
                engine.execute("CREATE TABLE bar_t AS (SELECT x, CASE WHEN x = 1 THEN 5 ELSE 2_000_000 END w FROM long_sequence(8_192))", context);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory barFactory = compiler.compile("SELECT x FROM bar_t WHERE bar(x::DOUBLE, 0.0, 10.0, w) IS NOT NULL LIMIT 1", context).getRecordCursorFactory()) {
                    BatchPlannerWhiteBoxVerifiers.verifyBatchFallibilityParity(barFactory, true);
                }
                final String barLimit1 = "SELECT x FROM bar_t WHERE bar(x::DOUBLE, 0.0, 10.0, w) IS NOT NULL LIMIT 1";
                TestUtils.assertEquals(barLimit1, "x\n1\n", rows(compiler, context, QueryEngine.BATCH, barLimit1));
                assertQueryFails(compiler, context, QueryEngine.BATCH, "SELECT bar(x::DOUBLE, 0.0, 10.0, w) b FROM bar_t LIMIT 2");
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    /**
     * Group 4 ([S3-H4]): {@code timestamp_shuffle(t, t)} with equal bounds (microsecond, nanosecond, zero, pre-1970,
     * reversed bounds, NULL bounds, and RNG stream parity alongside {@code rnd_long}).
     */
    @Test(timeout = 60_000)
    public void testTimestampShuffleEqualBoundsAndEdgeCases() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(10))", context);
            final String[] queries = {
                    // Equal microsecond bounds
                    "SELECT x, timestamp_shuffle('2024-01-01T00:00:00.000000Z'::TIMESTAMP, '2024-01-01T00:00:00.000000Z'::TIMESTAMP) ts FROM t",
                    // Equal nanosecond bounds
                    "SELECT x, timestamp_shuffle('2024-01-01T00:00:00.000000001Z'::TIMESTAMP_NS, '2024-01-01T00:00:00.000000001Z'::TIMESTAMP_NS) ts FROM t",
                    // Equal epoch zero and pre-1970 bounds
                    "SELECT x, timestamp_shuffle(0::TIMESTAMP, 0::TIMESTAMP) t0, timestamp_shuffle(-1_000_000::TIMESTAMP, -1_000_000::TIMESTAMP) tneg FROM t",
                    // NULL bounds
                    "SELECT x, timestamp_shuffle(NULL::TIMESTAMP, '2024-01-01'::TIMESTAMP) a, timestamp_shuffle('2024-01-01'::TIMESTAMP, NULL::TIMESTAMP) b, timestamp_shuffle(NULL::TIMESTAMP, NULL::TIMESTAMP) c FROM t",
                    // Equal bounds paired with rnd_long to verify RNG consumption parity (a == b does not advance RNG)
                    "SELECT x, timestamp_shuffle('2024-06-01'::TIMESTAMP, '2024-06-01'::TIMESTAMP) ts, rnd_long(0, 1000, 0) r FROM t",
            };
            for (String sql : queries) {
                context.setRandom(new Rnd(42, 42));
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                context.setRandom(new Rnd(42, 42));
                TestUtils.assertEquals("4T " + sql, expected, rows(compiler, context, QueryEngine.BATCH, sql));
                final String serialSql = "SELECT /*+ parallel(1) */ * FROM (" + sql + ")";
                context.setRandom(new Rnd(42, 42));
                TestUtils.assertEquals("1T " + serialSql, expected, rows(compiler, context, QueryEngine.BATCH, serialSql));
            }

            // Reversed bounds (a > b): verify every generated value lies in [min(a, b), max(a, b))
            final String reversedSql = "SELECT timestamp_shuffle('2024-01-02T00:00:00.000000Z'::TIMESTAMP, '2024-01-01T00:00:00.000000Z'::TIMESTAMP) ts FROM t";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(reversedSql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                int count = 0;
                final long lo = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
                final long hi = 1_704_153_600_000_000L; // 2024-01-02T00:00:00Z
                while (cursor.hasNext()) {
                    final long ts = cursor.getRecord().getTimestamp(0);
                    Assert.assertTrue("reversed timestamp_shuffle out of range: " + ts, ts >= lo && ts < hi);
                    count++;
                }
                Assert.assertEquals(10, count);
            }
        });
    }

    /**
     * Group 5 ([S3-H5], [S3-H7], [S3-H8]): WAL-suspending {@code PhysicalGuardedInput} / {@code PhysicalGuardedSource},
     * WAL-waiting {@code ProjectPlan} under {@code LIMIT}, and {@code HORIZON JOIN} with WAL-waiting master filter under {@code LIMIT}.
     */
    @Test(timeout = 60_000)
    public void testWalWaitingGuardedReadProjectAndHorizonJoinUnderLimit() throws Exception {
        // 5A: PhysicalGuardedInput (4T) & PhysicalGuardedSource (1T / 0 workers) with two WAL-waiting subqueries in guard
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wal_a (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wal_b (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE l AS (SELECT x::INT k FROM long_sequence(16))");
            execute("""
                    CREATE TABLE r AS (
                        SELECT (x % 12)::INT k, x v, timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final String guardedSql = """
                    SELECT l.k, r.v
                    FROM l LEFT JOIN r ON l.k = r.k
                    WHERE r.ts >= CASE WHEN wait_wal_table('wal_a') THEN CASE WHEN wait_wal_table('wal_b') THEN $1::TIMESTAMP END END
                    ORDER BY l.k, r.v""";

            // Verify Conditional Filter plan is genuinely generated
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01T12:00:00.000000Z");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + guardedSql, plan);
                TestUtils.assertContains(plan, "Conditional Filter");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // Test serial PhysicalGuardedSource suspend/resume across 2 executions (resumable memoization on wal_a then wal_b)
            assertGuardedWalSuspendResume(engine, sqlExecutionContext, guardedSql,
                    new String[]{"2024-01-01T12:00:00.000000Z", null});

            // Non-guardable WAL-waiting conjunct on LEFT JOIN master must block copying trailing slave conjunct ahead of it
            final String masterWalBarrierSql = """
                    SELECT l.k, r.v
                    FROM l LEFT JOIN r ON l.k = r.k
                    WHERE l.k >= CASE WHEN wait_wal_table('wal_a') THEN 1 END
                      AND r.ts >= $1
                    ORDER BY l.k, r.v""";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01T12:00:00.000000Z");
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink barrierPlan = new StringSink();
                TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + masterWalBarrierSql, barrierPlan);
                TestUtils.assertNotContains(barrierPlan.toString(), "Conditional Filter");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            for (String bound : new String[]{"2024-01-01T12:00:00.000000Z", null}) {
                bindVariableService.setStr(0, bound);
                TestUtils.drainWalQueue(engine);
                final String expectedBarrier = rows(QueryEngine.LEGACY, masterWalBarrierSql);
                TestUtils.assertEquals("barrier bound=" + bound, expectedBarrier, rows(QueryEngine.BATCH, masterWalBarrierSql));
            }

            // Guardable slave WAL-waiting conjunct whose guard is NULL-preserving (guardedCopy == null) must also block copying later slave conjunct
            final String uncopiedWalBarrierSql = """
                    SELECT l.k, r1.v v1, r2.v v2
                    FROM l
                    LEFT JOIN r r1 ON l.k = r1.k
                    LEFT JOIN r r2 ON l.k = r2.k
                    WHERE (r1.v IS NULL OR r1.v >= CASE WHEN wait_wal_table('wal_a') THEN 1 END)
                      AND r2.ts >= $1
                    ORDER BY l.k, r1.v, r2.v""";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01T12:00:00.000000Z");
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink uncopiedPlan = new StringSink();
                TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + uncopiedWalBarrierSql, uncopiedPlan);
                TestUtils.assertNotContains(uncopiedPlan.toString(), "Conditional Filter");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
            for (String bound : new String[]{"2024-01-01T12:00:00.000000Z", null}) {
                bindVariableService.setStr(0, bound);
                TestUtils.drainWalQueue(engine);
                final String expectedUncopied = rows(QueryEngine.LEGACY, uncopiedWalBarrierSql);
                TestUtils.assertEquals("uncopied barrier bound=" + bound, expectedUncopied, rows(QueryEngine.BATCH, uncopiedWalBarrierSql));
            }
            bindVariableService.clear();
        });

        // 5B: Parallel 4-worker tests for PhysicalGuardedInput, WAL-waiting ProjectPlan under LIMIT, and HORIZON JOIN master filter under LIMIT
        final TestWorkerPool pool = new TestWorkerPool("s3-wal-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (local, compiler, context) -> {
            local.getBatchTestHooks().setSmallDataShared(true);
            local.execute("CREATE TABLE wal_a (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            local.execute("CREATE TABLE wal_b (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            local.execute("CREATE TABLE l AS (SELECT x::INT k FROM long_sequence(16))", context);
            local.execute("""
                    CREATE TABLE r AS (
                        SELECT (x % 12)::INT k, x v, timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                        FROM long_sequence(256)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            local.execute("""
                    CREATE TABLE m AS (
                        SELECT x, (x % 4)::INT k, timestamp_sequence('2024-01-01', 60_000_000L) ts
                        FROM long_sequence(512)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            local.execute("""
                    CREATE TABLE s AS (
                        SELECT (x % 4)::INT k, x price, timestamp_sequence('2024-01-01', 30_000_000L) ts
                        FROM long_sequence(1_024)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // 5B-1: Parallel PhysicalGuardedInput with two WAL-waiting calls in the guard
            final String parallelGuarded = """
                    SELECT l.k, count(r.v) c
                    FROM l LEFT JOIN r ON l.k = r.k
                    WHERE r.ts >= CASE WHEN wait_wal_table('wal_a') THEN CASE WHEN wait_wal_table('wal_b') THEN $1::TIMESTAMP END END
                    GROUP BY l.k ORDER BY l.k""";
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "2024-01-02T00:00:00.000000Z");
            final String guardedPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + parallelGuarded);
            TestUtils.assertContains(guardedPlan, "Conditional Filter");
            assertGuardedWalSuspendResume(local, context, parallelGuarded,
                    new String[]{"2024-01-02T00:00:00.000000Z", null});
            context.getBindVariableService().clear();

            // 5B-2 ([S3-H8]): WAL-waiting ProjectPlan under LIMIT 1 must NOT run in parallel DriverSegment ahead of LIMIT
            final String walProjectLimit1 = """
                    SELECT x, CASE WHEN x = 1 THEN 10L
                                   ELSE CASE WHEN wait_wal_table('wal_a') THEN 20L ELSE 30L END END v
                    FROM m LIMIT 1""";
            final String projPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + walProjectLimit1);
            Assert.assertTrue("expected WAL-waiting Projection on 1 worker:\n" + projPlan,
                    projPlan.lines().anyMatch(line -> line.contains("Projection") && line.endsWith(" 1 |")));
            Assert.assertFalse("WAL-waiting Projection must not run on 4 workers:\n" + projPlan,
                    projPlan.lines().anyMatch(line -> line.contains("Projection") && line.endsWith(" 4 |")));

            // Compute expected results while WAL is clean, then dirty wal_a before testing LIMIT 1 (0 waits) and LIMIT 2 (1 wait)
            TestUtils.drainWalQueue(local);
            final String expectedProj1 = rows(compiler, context, QueryEngine.LEGACY, walProjectLimit1);
            local.execute("INSERT INTO wal_a VALUES (1)", context);
            assertWaitsAndRows(local, context, walProjectLimit1, expectedProj1, 0);
            TestUtils.drainWalQueue(local);

            // With LIMIT 2, row 1 evaluates wait_wal_table('wal_a'), suspends once, and resumes cleanly
            final String walProjectLimit2 = """
                    SELECT x, CASE WHEN x = 1 THEN 10L
                                   ELSE CASE WHEN wait_wal_table('wal_a') THEN 20L ELSE 30L END END v
                    FROM m LIMIT 2""";
            final String expectedProj2 = rows(compiler, context, QueryEngine.LEGACY, walProjectLimit2);
            local.execute("INSERT INTO wal_a VALUES (2)", context);
            assertWaitsAndRows(local, context, walProjectLimit2, expectedProj2, 1);

            // Under GROUP BY (not consumer-demanded), a WAL-waiting Projection still parallelizes on 4 workers
            final String walProjectAgg = """
                    SELECT count(), sum(v) FROM (
                        SELECT x, CASE WHEN x = 1 THEN 10L
                                       ELSE CASE WHEN wait_wal_table('wal_a') THEN 20L ELSE 30L END END v
                        FROM m
                    )""";
            final String projAggPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + walProjectAgg);
            Assert.assertTrue("expected non-demanded WAL-waiting Projection under GROUP BY on 4 workers:\n" + projAggPlan,
                    projAggPlan.lines().anyMatch(line -> line.contains("Projection") && line.endsWith(" 4 |")));

            // 5B-3 ([S3-H7]): HORIZON JOIN with consumer-demanded WAL-waiting master filter under LIMIT 1
            final String horizonWalLimit1 = """
                    SELECT m.x, h.offset, s.price
                    FROM (SELECT * FROM m WHERE x = 1 OR wait_wal_table('wal_a')) m
                    HORIZON JOIN s ON (k)
                    RANGE FROM 0 TO 0 STEP 1s AS h
                    LIMIT 1""";
            TestUtils.drainWalQueue(local);
            final String expectedHorizon1 = rows(compiler, context, QueryEngine.LEGACY, horizonWalLimit1);
            local.execute("INSERT INTO wal_a VALUES (3)", context);
            assertWaitsAndRows(local, context, horizonWalLimit1, expectedHorizon1, 0);
            TestUtils.drainWalQueue(local);

            // And with LIMIT 2, row 1 triggers wait_wal_table('wal_a'), suspends once, and resumes cleanly
            final String horizonWalLimit2 = """
                    SELECT m.x, h.offset, s.price
                    FROM (SELECT * FROM m WHERE x = 1 OR wait_wal_table('wal_a')) m
                    HORIZON JOIN s ON (k)
                    RANGE FROM 0 TO 0 STEP 1s AS h
                    LIMIT 2""";
            final String expectedHorizon2 = rows(compiler, context, QueryEngine.LEGACY, horizonWalLimit2);
            local.execute("INSERT INTO wal_a VALUES (4)", context);
            assertWaitsAndRows(local, context, horizonWalLimit2, expectedHorizon2, 1);

            // Also verify test_latched_counter() in HORIZON JOIN master filter is never evaluated ahead of LIMIT 1
            final String horizonCounter = """
                    SELECT m.x, h.offset, s.price
                    FROM (SELECT * FROM m WHERE test_latched_counter()) m
                    HORIZON JOIN s ON (k)
                    RANGE FROM 0 TO 0 STEP 1s AS h
                    LIMIT 1""";
            TestLatchedCounterFunctionFactory.reset(null);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(horizonCounter, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(1, TestLatchedCounterFunctionFactory.getCount());
                Assert.assertFalse(cursor.hasNext());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    /**
     * Group 6 ([S3-H6]): {@code LatestOnSpec} does not retain {@code BatchPlanGenerator} / {@code SqlExecutionContext}
     * inside cached {@code PhysicalPlan}, and cached {@code LATEST ON} queries reuse cleanly across contexts.
     */
    @Test(timeout = 60_000)
    public void testLatestOnSpecPlanCacheDoesNotRetainGenerator() throws Exception {
        assertMemoryLeak(() -> {
            BatchPlannerWhiteBoxVerifiers.verifyLatestOnSpecDoesNotRetainGenerator(engine, sqlExecutionContext);

            execute("""
                    CREATE TABLE quotes AS (
                        SELECT ('s' || (x % 10))::SYMBOL sym, x price, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(200)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("CREATE TABLE filter_syms AS (SELECT ('s' || x)::SYMBOL sym FROM long_sequence(5))");

            final String[] queries = {
                    "SELECT * FROM quotes WHERE sym IN ('s1', 's3', 's5') LATEST ON ts PARTITION BY sym ORDER BY sym",
                    "SELECT * FROM quotes WHERE sym IN (SELECT sym FROM filter_syms) LATEST ON ts PARTITION BY sym ORDER BY sym",
                    "SELECT * FROM quotes LATEST ON ts PARTITION BY sym ORDER BY sym",
            };
            for (String sql : queries) {
                final String expected = rows(QueryEngine.LEGACY, sql);
                try (SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext());
                     SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                    ctx1.setQueryEngine(QueryEngine.BATCH);
                    ctx2.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql, ctx1)) {
                        TestUtils.assertEquals("ctx1 " + sql, expected, rows(factory, ctx1));
                        TestUtils.assertEquals("ctx2 " + sql, expected, rows(factory, ctx2));
                    }
                }
            }
        });
    }

    /**
     * Group 7 ([S3-M9], [S3-M10], [S3-M11], [S3-L12..15]): {@code NativeSetLowering.choose()} cleanup,
     * descriptor {@code build()} fault-injection & tight memory limits with {@code assertMemoryLeak()},
     * {@code PhysicalSortedInput.explain()} idempotence, {@code JoinStepRules.canReportRows()},
     * 1-thread keyed GROUP BY over shared CTE, {@code NativeWindowSpec.codeOf()} cached parity,
     * {@code GroupSpec} costly columns with hidden SAMPLE BY bucket, {@code BatchExplain.render()} reset,
     * and {@code WindowAccumulatorGroup} {@code ObjList}.
     */
    @Test(timeout = 120_000)
    public void testDescriptorBuildFaultInjectionMemoryLimitsAndLowFixes() throws Exception {
        // 7A: Direct unit / white-box verifications ([S3-M10], [S3-M11], [S3-L13], [S3-L14])
        assertMemoryLeak(() -> {
            BatchPlannerWhiteBoxVerifiers.verifyNativeWindowFamilyCodes();
            BatchPlannerWhiteBoxVerifiers.verifyJoinStepRulesCanReportRows();
            BatchPlannerWhiteBoxVerifiers.verifyBatchExplainResetsLastFlagsAfterFailure();
            BatchPlannerWhiteBoxVerifiers.verifyGroupSpecCostlyColumnIndexWithHiddenSampleByBucket(engine, sqlExecutionContext);
        });

        // 7B: NativeSetLowering.choose() across all key types (including ARRAY, UUID, LONG256, GEOHASH, DECIMAL, cast/fallback & error paths)
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sw AS (
                        SELECT
                            x,
                            x::INT i,
                            x::DOUBLE d,
                            x::FLOAT f,
                            ('k' || x)::STRING s,
                            ('v' || x)::VARCHAR v,
                            ('y' || (x % 3))::SYMBOL sym,
                            CASE WHEN x = 1 THEN ARRAY[1.0, 2.0] ELSE ARRAY[3.0, 4.0] END arr,
                            CASE WHEN x = 1 THEN '11111111-1111-1111-1111-111111111111'::UUID
                                 ELSE '22222222-2222-2222-2222-222222222222'::UUID END u,
                            CASE WHEN x = 1 THEN '0x01'::LONG256 ELSE '0x02'::LONG256 END l256,
                            CAST(x AS DECIMAL(10, 2)) dec,
                            CAST('u09t' AS GEOHASH(4c)) g,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final String[] switchQueries = {
                    "SELECT x, CASE arr WHEN ARRAY[1.0, 2.0] THEN 1 WHEN NULL THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE u WHEN '11111111-1111-1111-1111-111111111111' THEN 1 WHEN 'not-a-uuid' THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE l256 WHEN '0x01' THEN 1 WHEN NULL THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE dec WHEN 1.00m THEN 1 WHEN 2.00m THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE g WHEN #u09t THEN 1 WHEN NULL THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE f WHEN 1.0 THEN 1 WHEN 2 THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE i WHEN 1 THEN 'a' WHEN '2' THEN 'b' WHEN 'bad' THEN 'c' ELSE 'd' END r FROM sw",
                    "SELECT x, CASE ts WHEN '2024-01-01T00:00:00.000000Z' THEN 1 WHEN '2024-01-01T00:00:01.000000Z' THEN 2 ELSE 3 END r FROM sw",
                    "SELECT x, CASE NULL WHEN 1 THEN 'a' WHEN NULL THEN 'b' ELSE 'c' END r FROM sw",
            };
            for (String sql : switchQueries) {
                final String expected = rows(QueryEngine.LEGACY, sql);
                TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
            }
            // Error paths inside choose() where a later arm fails compilation/lowering -> keys must be freed with zero leak
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory ignored = select("SELECT CASE u WHEN '11111111-1111-1111-1111-111111111111' THEN 1 WHEN '22222222-2222-2222-2222-222222222222' THEN unknown_col ELSE 3 END FROM sw")) {
                    Assert.fail("expected SqlException for unknown column in CASE arm");
                } catch (SqlException expectedEx) {
                    TestUtils.assertContains(expectedEx.getFlyweightMessage(), "Invalid column");
                }
                try (RecordCursorFactory ignored = select("SELECT CASE ts WHEN '2024-01-01T00:00:00.000000Z' THEN 1 WHEN 'not-a-ts' THEN 2 ELSE 3 END FROM sw")) {
                    Assert.fail("expected SqlException for invalid timestamp literal in CASE arm");
                } catch (SqlException expectedEx) {
                    TestUtils.assertContains(expectedEx.getFlyweightMessage(), "inconvertible value");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });

        // 7C: Descriptor build() fault injection, PhysicalSortedInput.explain() idempotence, JoinStepRules SPLICE SQL plan,
        // 1T shared CTE keyed GROUP BY, WindowAccumulatorGroup ObjList, and tight memory limit checks
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT (x % 16)::INT k, x v, ('s' || (x % 8))::SYMBOL sym,
                               rpad('a' || x, 32, 'x')::VARCHAR txt,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(512)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE b AS (
                        SELECT (x % 16)::INT k, (x * 2) v, ('s' || (x % 8))::SYMBOL sym,
                               rpad('b' || x, 32, 'y')::VARCHAR txt,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(512)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // [S3-L12] PhysicalSortedInput.explain() repeated idempotence on parallel ORDER BY
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory sortFactory = compiler.compile("SELECT k, v, txt FROM a ORDER BY v DESC, k", context).getRecordCursorFactory()) {
                BatchPlannerWhiteBoxVerifiers.verifySortedInputExplainIdempotent(sortFactory);
            }

            // [S3-M10] JOIN over SPLICE subquery must NOT claim "builds the input that reports fewer rows"
            final String spliceJoinPlan = rows(compiler, context, QueryEngine.BATCH,
                    "EXPLAIN SELECT count() FROM (SELECT a.k, a.v FROM a SPLICE JOIN b ON (k)) s JOIN b ON s.k = b.k");
            Assert.assertFalse("SPLICE subquery does not report exact row count:\n" + spliceJoinPlan,
                    spliceJoinPlan.contains("builds the input that reports fewer rows"));

            // [S3-M10] 1T keyed GROUP BY reading a shared CTE uses serial HashGroupBy without redundant Gather
            final String shared1TSql = """
                    WITH g AS (SELECT k, sum(v) s FROM a GROUP BY k)
                    SELECT /*+ parallel(1) */ k % 4 b, sum(s) total FROM g GROUP BY b
                    UNION ALL
                    SELECT /*+ parallel(1) */ count(), min(s) FROM g
                    ORDER BY 1, 2""";
            final String shared1TPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + shared1TSql);
            TestUtils.assertContains(shared1TPlan, "Shared Result");
            Assert.assertFalse("unexpected Gather in 1T shared CTE keyed GROUP BY:\n" + shared1TPlan, shared1TPlan.contains("Gather"));
            final String expectedShared1T = rows(compiler, context, QueryEngine.LEGACY,
                    shared1TSql.replace("/*+ parallel(1) */ ", ""));
            TestUtils.assertEquals(shared1TSql, expectedShared1T, rows(compiler, context, QueryEngine.BATCH, shared1TSql));

            // [S3-L15] Shared window accumulators (WindowAccumulatorGroup via ObjList)
            final String sharedWindowSql = """
                    SELECT k, v,
                           sum(v::DOUBLE) OVER (PARTITION BY k ORDER BY ts) s1,
                           avg(v::DOUBLE) OVER (PARTITION BY k ORDER BY ts) a1,
                           count(v::DOUBLE) OVER (PARTITION BY k ORDER BY ts) c1
                    FROM a ORDER BY ts""";
            TestUtils.assertEquals(sharedWindowSql,
                    rows(compiler, context, QueryEngine.LEGACY, sharedWindowSql),
                    rows(compiler, context, QueryEngine.BATCH, sharedWindowSql));

            // [S3-M9] Deterministic fault injection at every descriptor instantiation step across all 10 descriptor types
            final String[] faultQueries = {
                    // PhysicalSpliceInput
                    "SELECT count(), sum(a.v), sum(b.v) FROM a SPLICE JOIN b ON (k)",
                    // PhysicalWindowStep (streamed + stored) & PhysicalWindowInput
                    "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts) s, row_number() OVER (PARTITION BY k ORDER BY v DESC) r FROM a",
                    // PhysicalAsofJoin (table + subquery build)
                    "SELECT a.k, a.v, b.v bv FROM a ASOF JOIN b ON (k) WHERE a.v + b.v > 0",
                    "SELECT a.k, a.v, s.v bv FROM a ASOF JOIN (SELECT k, v, ts FROM b WHERE v > 10) s ON (k)",
                    // PhysicalWindowJoin (slices + subquery build)
                    "SELECT a.k, sum(b.v) sv FROM a WINDOW JOIN b ON a.k = b.k AND a.v + b.v > 0 RANGE BETWEEN 10 SECOND PRECEDING AND 10 SECOND FOLLOWING",
                    "SELECT a.k, sum(s.v) sv FROM a WINDOW JOIN (SELECT k, v, ts FROM b WHERE v > 10) s ON a.k = s.k RANGE BETWEEN 10 SECOND PRECEDING AND 10 SECOND FOLLOWING",
                    // PhysicalSort & PhysicalSortedInput
                    "SELECT k, v, txt FROM a ORDER BY v DESC, k LIMIT 25",
                    "SELECT /*+ parallel(1) */ k, v, txt FROM a ORDER BY v DESC, k LIMIT 25",
                    // PhysicalFunctionSource
                    "SELECT x, x * 2 FROM long_sequence(100) WHERE x % 2 = 0",
                    // PhysicalSharedResult (handed out + stored)
                    "WITH g AS (SELECT k, sum(v) s FROM a GROUP BY k) SELECT k, s FROM g UNION ALL SELECT k, s * 2 FROM g ORDER BY 1, 2",
                    "WITH g AS (SELECT k, sum(v) s FROM a GROUP BY k) SELECT g1.k, g1.s, g2.s FROM g g1 JOIN g g2 ON g1.k = g2.k ORDER BY 1, 2, 3",
                    // BatchSetPlanner (UNION ALL with cast & right sort)
                    "SELECT k, v FROM a UNION ALL SELECT k, v::DOUBLE FROM b ORDER BY 2 LIMIT 20",
                    // DriverJoinPlanner BuildSide.SMALLER (4T and 1T)
                    "SELECT count() FROM a JOIN b ON a.v > b.v",
                    "SELECT /*+ parallel(1) */ count() FROM a JOIN b ON a.v > b.v",
            };

            for (String sql : faultQueries) {
                // First count how many descriptors this query instantiates
                final AtomicInteger total = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                    }

                    @Override
                    public void onInstantiate() {
                        total.incrementAndGet();
                    }
                });
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // counted
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
                Assert.assertTrue("expected descriptor instantiations for " + sql, total.get() > 0);

                // Inject failure at each instantiation step 1..total and verify clean unwinding with zero leaks
                for (int failAt = 1; failAt <= total.get(); failAt++) {
                    final int target = failAt;
                    final AtomicInteger step = new AtomicInteger();
                    engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                        @Override
                        public void onGenerate() {
                        }

                        @Override
                        public void onInstantiate() {
                            if (step.incrementAndGet() == target) {
                                throw CairoException.nonCritical().put("injected build fault at step ").put(target);
                            }
                        }
                    });
                    boolean threw = false;
                    try (RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
                        Assert.fail("expected injected fault at step " + target + " for " + sql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "injected build fault");
                        threw = true;
                    } finally {
                        engine.getBatchTestHooks().setCompileObserver(null);
                    }
                    Assert.assertTrue(threw);
                }

                // Verify the query still executes cleanly after all fault injections
                final String legacySql = sql.replace("/*+ parallel(1) */ ", "")
                        .replace("WINDOW JOIN (SELECT k, v, ts FROM b WHERE v > 10) s ON a.k = s.k",
                                "WINDOW JOIN b ON a.k = b.k AND b.v > 10")
                        .replace("sum(s.v)", "sum(b.v)");
                final String expected = rows(compiler, context, QueryEngine.LEGACY, legacySql);
                TestUtils.assertEquals("post-fault " + sql, expected, rows(compiler, context, QueryEngine.BATCH, sql));
            }
        });

        // 7D: Tight per-query memory limit fault tests across heavy native descriptors (zero leak after OOM)
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16_384L);
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE big_a AS (
                            SELECT (x % 256)::INT k, x v, rpad('a' || x, 64, 'x')::VARCHAR txt,
                                   timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(2_048)
                        ) TIMESTAMP(ts) PARTITION BY DAY""");
                execute("""
                        CREATE TABLE big_b AS (
                            SELECT (x % 256)::INT k, x v, rpad('b' || x, 64, 'y')::VARCHAR txt,
                                   timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(2_048)
                        ) TIMESTAMP(ts) PARTITION BY DAY""");

                final String[] oomQueries = {
                        "SELECT k, v, txt FROM big_a ORDER BY txt DESC, v",
                        "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY txt) s FROM big_a",
                        "SELECT count(), sum(big_a.v), sum(big_b.v) FROM big_a SPLICE JOIN big_b ON (k)",
                        "SELECT big_a.k, sum(big_b.v) FROM big_a WINDOW JOIN big_b ON big_a.k = big_b.k RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING",
                };
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (String sql : oomQueries) {
                        boolean threwOom = false;
                        try (RecordCursorFactory factory = select(sql);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // drain until OOM
                            }
                            Assert.fail("expected out-of-memory error for " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected out-of-memory error for " + sql + ": " + e.getMessage(),
                                    e.isOutOfMemory() || e.getMessage().contains("memory"));
                            threwOom = true;
                        }
                        Assert.assertTrue("expected OOM for " + sql, threwOom);
                    }
                    // Verify engine still works after OOM failures
                    final String probe = rows(QueryEngine.BATCH, "SELECT count() FROM big_a");
                    TestUtils.assertEquals("count\n2048\n", probe);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
        }
    }

    private static void assertGuardedWalSuspendResume(CairoEngine local, SqlExecutionContext baseContext, String sql, String[] bounds) throws Exception {
        TestUtils.drainWalQueue(local);
        final BindVariableService binds = baseContext.getBindVariableService();
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(local, 0).with(baseContext.getSecurityContext(), binds)) {
            ctx.setQueryEngine(QueryEngine.BATCH);
            binds.setStr(0, bounds[0]);
            try (RecordCursorFactory factory = local.select(sql, ctx)) {
                for (int run = 0; run < bounds.length; run++) {
                    binds.setStr(0, bounds[run]);
                    TestUtils.drainWalQueue(local);
                    final String expected;
                    baseContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory legacyFactory = local.select(sql, baseContext);
                         RecordCursor legacyCursor = legacyFactory.getCursor(baseContext)) {
                        final StringSink sink = new StringSink();
                        CursorPrinter.println(legacyCursor, legacyFactory.getMetadata(), sink);
                        expected = sink.toString();
                    }

                    // Pending commits on BOTH wal_a and wal_b force two sequential suspensions inside the guard
                    local.execute("INSERT INTO wal_a VALUES (" + run + ")", baseContext);
                    local.execute("INSERT INTO wal_b VALUES (" + run + ")", baseContext);
                    final AtomicInteger waits = new AtomicInteger();
                    final TaskWait.Sink prev = TaskWait.enter(_ -> waits.incrementAndGet());
                    final StringSink actual = new StringSink();
                    try {
                        RecordCursor cursor = null;
                        int stage = 0;
                        while (cursor == null) {
                            try {
                                cursor = factory.getCursor(ctx);
                            } catch (QueryPendingException e) {
                                stage++;
                                if (stage == 1) {
                                    TestUtils.drainWalQueue(local);
                                    local.execute("INSERT INTO wal_b VALUES (" + (100 + run) + ")", baseContext);
                                } else {
                                    TestUtils.drainWalQueue(local);
                                }
                            }
                        }
                        try {
                            final ResultBatch batches = Objects.requireNonNull(ResultBatch.of(cursor));
                            CursorPrinter.println(factory.getMetadata(), actual);
                            while (true) {
                                try {
                                    if (!batches.advanceRow()) {
                                        break;
                                    }
                                } catch (QueryPendingException e) {
                                    stage++;
                                    if (stage == 1) {
                                        // Drain wal_a and re-dirty wal_b so the second wait_wal_table suspends next
                                        TestUtils.drainWalQueue(local);
                                        local.execute("INSERT INTO wal_b VALUES (" + (100 + run) + ")", baseContext);
                                    } else {
                                        TestUtils.drainWalQueue(local);
                                    }
                                    continue;
                                }
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                        } finally {
                            Misc.free(cursor);
                        }
                    } finally {
                        TaskWait.enter(prev);
                    }
                    TestUtils.assertEquals("run=" + run + " bound=" + bounds[run] + " " + sql, expected, actual);
                    Assert.assertTrue("expected at least 1 WAL wait for guarded read, got " + waits.get(), waits.get() >= 1);
                    TestUtils.drainWalQueue(local);
                }
            }
        }
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s3-fixes", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, test::run,
                new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    private static void assertQueryFails(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql) {
        final QueryEngine saved = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
            Assert.fail("expected runtime error for " + sql + " on " + engine);
        } catch (SqlException | CairoException | ImplicitCastException expected) {
            // expected
        } finally {
            context.setQueryEngine(saved);
        }
    }

    private static void assertWaitsAndRows(CairoEngine local, SqlExecutionContext baseContext, String sql, String expected, int expectedWaits) throws Exception {
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(local, 0).with(baseContext.getSecurityContext())) {
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = local.select(sql, ctx)) {
                final AtomicInteger waits = new AtomicInteger();
                final TaskWait.Sink prev = TaskWait.enter(_ -> waits.incrementAndGet());
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    final ResultBatch batches = Objects.requireNonNull(ResultBatch.of(cursor));
                    CursorPrinter.println(factory.getMetadata(), actual);
                    while (true) {
                        try {
                            if (!batches.advanceRow()) {
                                break;
                            }
                        } catch (QueryPendingException e) {
                            TestUtils.drainWalQueue(local);
                            continue;
                        }
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    }
                } finally {
                    TaskWait.enter(prev);
                }
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertEquals(sql + " wait count", expectedWaits, waits.get());
            }
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, QueryEngine queryEngine, String sql) throws SqlException {
        final QueryEngine saved = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        } finally {
            context.setQueryEngine(saved);
        }
    }

    private String rows(QueryEngine queryEngine, String sql) throws SqlException {
        final QueryEngine saved = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = select(sql)) {
            return rows(factory, sqlExecutionContext);
        } finally {
            sqlExecutionContext.setQueryEngine(saved);
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
