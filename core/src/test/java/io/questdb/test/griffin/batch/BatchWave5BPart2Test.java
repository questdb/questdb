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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Comprehensive integration tests for Wave 5B-GroupJoin Part 2:
 * <ul>
 *   <li>Deliverable 1: SIMD merge split in {@code group/table.rs}.</li>
 *   <li>Deliverable 2: Single-pass {@code join/lay.rs} + full SIMD dispatch.</li>
 *   <li>Deliverable 3: Call-level {@code NativeRun} tail {@code GroupDriver::push} fusion.</li>
 *   <li>Deliverable 4: Narrow per-partition fused {@code Merge -> Consume -> Destroy} for
 *       {@code HashGroups -> Top-N} and {@code HashGroups -> unkeyed outer aggregate}.</li>
 * </ul>
 */
public class BatchWave5BPart2Test extends AbstractCairoTest {

    @Test
    public void testDeliverable1SimdMergeSplitMixedKeysAndNulls() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("""
                        CREATE TABLE t_split AS (
                            SELECT
                                CASE WHEN x % 17 = 0 THEN NULL::LONG ELSE ((x * 2_654_435_761L) % 35_000) END lk,
                                CASE WHEN x % 19 = 0 THEN NULL::INT ELSE ((x * 37) % 18_000)::INT END ik,
                                CASE WHEN x % 23 = 0 THEN NULL::VARCHAR ELSE ('k_' || ((x * 13) % 25_000))::VARCHAR END vk,
                                CASE WHEN x % 29 = 0 THEN NULL::SYMBOL ELSE ('s_' || ((x * 11) % 4_000))::SYMBOL END sk,
                                (x % 100)::LONG v
                            FROM long_sequence(90_000)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                final String[][] cases = {
                        {
                                "SELECT count(*) g, sum(c) rows, sum(s) total, min(mn) lo, max(mx) hi FROM ("
                                        + "SELECT lk, count(*) c, sum(v) s, min(v) mn, max(v) mx FROM t_split GROUP BY lk)",
                                "g\trows\ttotal\tlo\thi\n35001\t90000\t4455000\t0\t99\n"
                        },
                        {
                                "SELECT count(*) g, sum(c) rows, sum(s) total FROM ("
                                        + "SELECT ik, sk, count(*) c, sum(v) s FROM t_split GROUP BY ik, sk)",
                                "g\trows\ttotal\n42764\t90000\t4455000\n"
                        },
                        {
                                "SELECT count(*) g, sum(c) rows, sum(s) total FROM ("
                                        + "SELECT vk, count(*) c, sum(v) s FROM t_split GROUP BY vk)",
                                "g\trows\ttotal\n25001\t90000\t4455000\n"
                        },
                        {
                                "SELECT lk, ik, sum(v) s FROM t_split GROUP BY lk, ik ORDER BY s DESC, lk ASC NULLS FIRST, ik ASC NULLS FIRST LIMIT 15",
                                expectedSplitTop15()
                        }
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : cases) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, tc[0], tc[1]);
                        assertZeroTrackedMemory(ctx);
                    }
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable2SinglePassJoinLayOrderedAndHashed() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                // Build tables covering: (a) dense range unique keys (Places), (b) sparse keys with repeats + heavy keys (Ranks),
                // (c) hashed wide/string keys with repeats, and (d) inequality extremes (<>).
                engine.execute("""
                        CREATE TABLE j_probe AS (
                            SELECT
                                x::LONG id,
                                (x % 20_000)::INT dense_k,
                                CASE WHEN x % 11 = 0 THEN 7L ELSE ((x * 1_000_003L) % 50_000_000L) END sparse_k,
                                ('key_' || (x % 15_000))::VARCHAR str_k,
                                (x % 50)::LONG pv
                            FROM long_sequence(60_000)
                        )
                        """, context);
                engine.execute("""
                        CREATE TABLE j_dense AS (
                            SELECT (x - 1)::INT k, (x * 3)::LONG bv1, ('d_' || (x % 100))::VARCHAR bv2
                            FROM long_sequence(20_000)
                        )
                        """, context);
                engine.execute("""
                        CREATE TABLE j_sparse_rep AS (
                            SELECT
                                CASE WHEN x <= 3_000 THEN 7L ELSE (((x % 12_000) * 1_000_003L) % 50_000_000L) END k,
                                (x % 97)::LONG bv
                            FROM long_sequence(30_000)
                        )
                        """, context);
                engine.execute("""
                        CREATE TABLE j_hash_rep AS (
                            SELECT
                                ('key_' || (x % 10_000))::VARCHAR k,
                                (x % 13)::LONG bv1,
                                (x % 29)::INT bv2
                            FROM long_sequence(35_000)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                final String[][] cases = {
                        // Dense ordered unique build (Places)
                        {"SELECT count(*) c, sum(p.pv + d.bv1) s FROM j_probe p JOIN j_dense d ON p.dense_k = d.k", "c\ts\n60000\t1801560000\n"},
                        // Sparse ordered build with repeats + heavy key (Ranks)
                        {"SELECT count(*) c, sum(p.pv) sp, sum(r.bv) sb FROM j_probe p JOIN j_sparse_rep r ON p.sparse_k = r.k", "c\tsp\tsb\n16386545\t401506333\t785326342\n"},
                        // Hashed VARCHAR build with repeats + multi-value columns
                        {"SELECT count(*) c, sum(p.pv + h.bv1 + h.bv2) s FROM j_probe p JOIN j_hash_rep h ON p.str_k = h.k", "c\ts\n140000\t6229892\n"},
                        // Semi-join / anti-join & non-equi inequality extremes
                        {"SELECT count(*) c, sum(p.pv) s FROM j_probe p LEFT JOIN j_dense d ON p.dense_k = d.k AND d.bv1 > 30_000", "c\ts\n60000\t1470000\n"},
                        {"SELECT count(*) c FROM j_dense a JOIN j_dense b ON a.k = b.k AND a.bv1 <> b.bv1 + 1", "c\n20000\n"}
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : cases) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, tc[0], tc[1]);
                        assertZeroTrackedMemory(ctx);
                    }
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable3NativeRunTailGroupPushParallelSerialOomCancelAndFallbacks() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16_384);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final long savedLimit = configuration.getQueryMemoryLimitBytes();
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("""
                        CREATE TABLE t_push AS (
                            SELECT
                                x::LONG id,
                                (x % 500)::INT k,
                                CASE WHEN x % 13 = 0 THEN NULL::VARCHAR ELSE ('vc_' || (x % 200))::VARCHAR END vc,
                                ('sym_' || (x % 40))::SYMBOL sym,
                                (x % 100)::LONG v,
                                timestamp_sequence(0, 1_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY YEAR
                        """, context);
                engine.execute("CREATE TABLE t_empty (k INT, vc VARCHAR, sym SYMBOL, v LONG)", context);
                engine.execute("CREATE TABLE t_dim AS (SELECT (x % 500)::INT k, (x * 2)::LONG w FROM long_sequence(500))", context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                // 1) Verify fused NativeRun -> GroupDriver::push runs with 0 intermediate outputs emitted from NativeRun
                //    while producing exact results across Filter, Project, JoinProbe, selective StageFew, tokens (first/last).
                final String[][] fusedCases = {
                        // Selective filter + GroupBy (exercises StageFew + lasting guard)
                        {
                                "SELECT k, count(*) c, sum(v) s FROM t_push WHERE id % 20 = 0 GROUP BY k ORDER BY k LIMIT 20",
                                expectedPushFusedQ0()
                        },
                        // Filter + Project + GroupBy on VARCHAR + SYMBOL
                        {
                                "SELECT vc, sym, count(*) c, sum(v + 3) s, first(id) f, last(id) l "
                                        + "FROM t_push WHERE id % 5 = 0 GROUP BY vc, sym ORDER BY s DESC, vc ASC NULLS FIRST, sym ASC LIMIT 15",
                                expectedPushFusedQ1()
                        },
                        // JoinProbe + Filter + Project + GroupBy
                        {
                                "SELECT p.k, count(*) c, sum(p.v + d.w) s "
                                        + "FROM t_push p JOIN t_dim d ON p.k = d.k WHERE p.v < 50 GROUP BY p.k ORDER BY p.k LIMIT 20",
                                expectedPushFusedQ2()
                        },
                        // All-filtered batch (0 rows survive filter)
                        {"SELECT k, sum(v) s FROM t_push WHERE id < 0 GROUP BY k ORDER BY k", "k\ts\n"},
                        // Empty table
                        {"SELECT k, count(*) c, sum(v) s FROM t_empty WHERE v > 0 GROUP BY k ORDER BY k", "k\tc\ts\n"}
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : fusedCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];

                        // Fused execution
                        engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);

                        // Unfused execution via hook must match bit-for-bit
                        engine.getBatchTestHooks().setGroupPushFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
                engine.getBatchTestHooks().setGroupPushFusionDeclined(false);

                // 2) Verify BatchMetrics proves NativeRun executed fused batches without materializing outputs to Java
                //    when enabled, vs emitting intermediate batches when declined.
                //    Pin read_mode(mmap) on the filter-only query because explicit I/O absorbs the sole filter into
                //    IoTableScan late materialization, and also verify a multi-stage Join + Project query in the active read mode.
                final String[] evidenceQueries = {
                        "SELECT /*+ read_mode(mmap) */ k, sum(v) s FROM t_push WHERE id % 4 = 0 GROUP BY k",
                        "SELECT p.v, sum(p.k + d.w) s FROM t_push p JOIN t_dim d ON p.k = d.k WHERE p.v < 50 GROUP BY p.v"
                };
                for (String evidenceSql : evidenceQueries) {
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                        final long[] fusedEv = runAndReadNativeRunMetrics(compiler, ctx, evidenceSql);
                        Assert.assertTrue("expected NativeRun batches when fused (" + evidenceSql + "): " + fusedEv[0], fusedEv[0] > 0);
                        Assert.assertEquals("expected 0 NativeRun intermediate outputs when fused into GroupPush (" + evidenceSql + ")",
                                0L, fusedEv[1]);

                        engine.getBatchTestHooks().setGroupPushFusionDeclined(true);
                        final long[] unfusedEv = runAndReadNativeRunMetrics(compiler, ctx, evidenceSql);
                        Assert.assertTrue("expected NativeRun outputs when GroupPush fusion declined (" + evidenceSql + "): " + unfusedEv[1],
                                unfusedEv[1] > 0);
                    }
                }
                engine.getBatchTestHooks().setGroupPushFusionDeclined(false);

                // 3) Verify EXPLAIN works cleanly on fused Filter -> Project -> GroupBy.
                context.setQueryEngine(QueryEngine.BATCH);
                final String explain = runBatchSql(compiler, context,
                        "EXPLAIN SELECT k, sum(v + 1) FROM t_push WHERE id % 4 = 0 GROUP BY k");
                TestUtils.assertContains(explain, "filter:");
                TestUtils.assertContains(explain, "Group By");

                // 4) Clean fallbacks: count-only, RowCount, CountDistinctSymbol, StreamGroupBy, GROUPING SETS.
                final String[][] fallbackCases = {
                        {"SELECT count(*) FROM t_push WHERE id % 3 = 0", "count\n13333\n"},
                        {"SELECT count_distinct(sym) FROM t_push WHERE id % 3 = 0", "count_distinct\n40\n"},
                        {"SELECT count(*) FROM (SELECT k FROM t_push WHERE id % 3 = 0 GROUP BY k)", "count\n500\n"},
                        {"SELECT ts, sum(v) FROM t_push WHERE id % 3 = 0 GROUP BY ts ORDER BY ts LIMIT 10", expectedPushFallbackQ3()},
                        {
                                "SELECT k, sym, sum(v) s FROM t_push WHERE id < 2_000 GROUP BY GROUPING SETS ((k), (sym)) "
                                        + "ORDER BY k ASC NULLS FIRST, sym ASC NULLS FIRST LIMIT 20",
                                expectedPushFallbackQ4()
                        }
                };
                for (String[] tc : fallbackCases) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertToTopAndReexecute(compiler, context, tc[0], tc[1]);
                    assertZeroTrackedMemory(context);
                }

                // 5) OOM mid-push must throw cleanly, leak 0 memory, and leave subsequent queries working.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024);
                try {
                    final SqlExecutionContext oomCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compileBatch(compiler, oomCtx,
                            "SELECT id, vc, sum(v) FROM t_push WHERE id > 0 GROUP BY id, vc")) {
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        }
                        Assert.fail("expected OOM under 64 KiB memory limit");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM error: " + e.getMessage(), e.isOutOfMemory());
                    }
                    assertZeroTrackedMemory(oomCtx);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                // 6) Cancellation mid-push must abort cleanly, leak 0 memory, and leave engine healthy.
                final AtomicInteger steps = new AtomicInteger(0);
                final AtomicBooleanCircuitBreaker cancelBreaker = new AtomicBooleanCircuitBreaker(engine);
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 2);
                cancelCtx.with(context.getSecurityContext(), null, null, -1, cancelBreaker);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                engine.getBatchTestHooks().setNativeStepObserver(() -> {
                    if (steps.incrementAndGet() >= 2) {
                        cancelBreaker.cancel();
                    }
                });
                try (RecordCursorFactory factory = compileBatch(compiler, cancelCtx,
                        "SELECT id, sum(v) FROM t_push WHERE id > 0 GROUP BY id")) {
                    try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    }
                    Assert.fail("expected cancellation exception");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled exception: " + e.getMessage(), e.isInterruption());
                } finally {
                    engine.getBatchTestHooks().setNativeStepObserver(null);
                }
                assertZeroTrackedMemory(cancelCtx);

                // Engine still healthy after OOM and cancellation
                context.setQueryEngine(QueryEngine.BATCH);
                assertQuery("SELECT k, sum(v) s FROM t_push WHERE id <= 10 GROUP BY k ORDER BY k")
                        .noLeakCheck().noRandomAccess().withEngine(engine).withContext(context)
                        .returns("""
                                k\ts
                                1\t1
                                2\t2
                                3\t3
                                4\t4
                                5\t5
                                6\t6
                                7\t7
                                8\t8
                                9\t9
                                10\t10
                                """);
            } finally {
                engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable3NonSharedNativeSymbolTableAndSpecialValueTypes() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("""
                        CREATE TABLE t_sym AS (
                            SELECT
                                x::LONG id,
                                ('sym_' || (x % 30))::SYMBOL sym,
                                (x % 50)::LONG v
                            FROM long_sequence(12_000)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                // 1) Non-shared NativeSymbolTable from rnd_symbol() under GROUP BY: must not produce silent NULL keys.
                final String rndSymSql = "SELECT s, count(*) c FROM ("
                        + "SELECT rnd_symbol('alpha', 'beta', 'gamma') s, x FROM long_sequence(6_000)"
                        + ") WHERE x > 0 GROUP BY s ORDER BY s ASC NULLS FIRST";
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final String batchOut = runBatchSql(compiler, ctx, rndSymSql);
                    TestUtils.assertContains(batchOut, "alpha\t");
                    TestUtils.assertContains(batchOut, "beta\t");
                    TestUtils.assertContains(batchOut, "gamma\t");
                    Assert.assertFalse("silent NULL symbol in rnd_symbol GROUP BY: " + batchOut,
                            batchOut.contains("\n\t"));
                    long total = 0;
                    int keys = 0;
                    try (RecordCursorFactory factory = compileBatch(compiler, ctx, rndSymSql)) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord().getSymA(0));
                                total += cursor.getRecord().getLong(1);
                                keys++;
                            }
                        }
                    }
                    Assert.assertEquals(3, keys);
                    Assert.assertEquals(6_000L, total);
                    assertZeroTrackedMemory(ctx);
                }

                // 2) CASE WHEN ... THEN sym ELSE NULL END produces a non-shared NativeSymbolTable in NativeProjection;
                //    both parallel and serial GROUP BY (with and without filter) must match exact computed groups.
                final String[][] caseSymCases = {
                        {
                                "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c, sum(v) sv "
                                        + "FROM t_sym WHERE id > 0 GROUP BY s ORDER BY s ASC NULLS FIRST",
                                expectedCaseSym(2, 0, false, Integer.MAX_VALUE)
                        },
                        {
                                "SELECT s, count(*) c, sum(v) sv FROM ("
                                        + "SELECT CASE WHEN id % 3 = 0 THEN sym ELSE NULL END s, id, v FROM t_sym"
                                        + ") WHERE id > 10 GROUP BY s ORDER BY s ASC NULLS FIRST",
                                expectedCaseSym(3, 10, false, Integer.MAX_VALUE)
                        },
                        {
                                "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c, sum(v) sv "
                                        + "FROM t_sym GROUP BY s ORDER BY s ASC NULLS FIRST LIMIT 12",
                                expectedCaseSym(2, 0, false, 12)
                        },
                        {
                                "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c "
                                        + "FROM t_sym GROUP BY s ORDER BY c DESC, s ASC NULLS FIRST LIMIT 10",
                                expectedCaseSym(2, 0, true, 10)
                        },
                        {
                                "SELECT count(*) g, sum(c) total FROM ("
                                        + "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c FROM t_sym GROUP BY s)",
                                "g\ttotal\n16\t12000\n"
                        }
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : caseSymCases) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, tc[0], tc[1]);
                        assertZeroTrackedMemory(ctx);
                    }
                }

                // 3) Special metadata types normalized by NativeColumns.valueType: REGCLASS and REGPROCEDURE.
                //    'pg_class'::REGCLASS = 1259, 'pg_namespace'::REGCLASS = 2615, *::REGPROCEDURE = 289208840.
                final String[][] specialTypeCases = {
                        {
                                "SELECT rc, count(*) c, sum(v) sv FROM ("
                                        + "SELECT CASE WHEN x % 2 = 0 THEN 'pg_class'::REGCLASS ELSE 'pg_namespace'::REGCLASS END rc, x::LONG v "
                                        + "FROM long_sequence(5_000)"
                                        + ") WHERE v > 10 GROUP BY rc ORDER BY rc",
                                "rc\tc\tsv\n1259\t2495\t6252470\n2615\t2495\t6249975\n"
                        },
                        {
                                "SELECT rp, count(*) c, sum(v) sv FROM ("
                                        + "SELECT CASE WHEN x % 2 = 0 THEN 'abc'::REGPROCEDURE ELSE 'def'::REGPROCEDURE END rp, x::LONG v "
                                        + "FROM long_sequence(5_000)"
                                        + ") WHERE v > 10 GROUP BY rp ORDER BY rp",
                                "rp\tc\tsv\n289208840\t4990\t12502445\n"
                        },
                        {
                                "SELECT rc, rp, count(*) c, sum(v) sv FROM ("
                                        + "SELECT CASE WHEN x % 2 = 0 THEN 'pg_class'::REGCLASS ELSE 'pg_namespace'::REGCLASS END rc, "
                                        + "CASE WHEN x % 3 = 0 THEN 'abc'::REGPROCEDURE ELSE 'def'::REGPROCEDURE END rp, x::LONG v "
                                        + "FROM long_sequence(5_000)"
                                        + ") WHERE v > 10 GROUP BY rc, rp ORDER BY rc, rp",
                                "rc\trp\tc\tsv\n1259\t289208840\t2495\t6252470\n2615\t289208840\t2495\t6249975\n"
                        }
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : specialTypeCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];
                        engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        final long[] ev = runAndReadNativeRunMetrics(compiler, ctx, sql);
                        Assert.assertTrue("expected NativeRun batches on REGCLASS/REGPROCEDURE GroupPush: " + ev[0],
                                ev[0] > 0);
                        Assert.assertEquals("expected 0 intermediate outputs on REGCLASS/REGPROCEDURE GroupPush",
                                0L, ev[1]);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupPushFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable3ExpandingManyToManyJoinProbeAndMidBatchCompactionResume() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16_384);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                // 1) Expanding many-to-many JoinProbe (16x fan-out per probe row => >1 output chunk per input batch)
                //    fused directly into GroupPush.
                engine.execute("""
                        CREATE TABLE t_m2m_probe AS (
                            SELECT x::LONG id, (x % 200)::INT k, (x % 37)::LONG pv
                            FROM long_sequence(4_000)
                        )
                        """, context);
                engine.execute("""
                        CREATE TABLE t_m2m_build AS (
                            SELECT ((x - 1) % 200)::INT k, (x % 19)::LONG bv
                            FROM long_sequence(3_200)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                // Group by non-join-key `p.pv` so BuildRowNumbers is not attached and expanding 16x JoinProbe
                // fuses directly into GroupPush with 0 intermediate outputs.
                final String m2mFusedSql = "SELECT p.pv, count(*) c, sum(p.k + b.bv) s "
                        + "FROM t_m2m_probe p JOIN t_m2m_build b ON p.k = b.k "
                        + "WHERE p.id > 0 GROUP BY p.pv ORDER BY p.pv LIMIT 25";
                // Also verify join-key GROUP BY (BuildRowNumbers fallback) matches exact computed sums.
                final String m2mKeySql = "SELECT p.k, count(*) c, sum(p.pv + b.bv) s "
                        + "FROM t_m2m_probe p JOIN t_m2m_build b ON p.k = b.k "
                        + "WHERE p.id > 0 GROUP BY p.k ORDER BY p.k LIMIT 25";
                final String expectedFused = expectedM2mByPv();
                final String expectedKey = expectedM2mByK();
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                    assertToTopAndReexecute(compiler, ctx, m2mFusedSql, expectedFused);
                    final long[] ev = runAndReadNativeRunMetrics(compiler, ctx, m2mFusedSql);
                    Assert.assertTrue("expected NativeRun batches on expanding m2m join -> GroupPush: " + ev[0],
                            ev[0] > 0);
                    Assert.assertEquals("expected 0 intermediate outputs on expanding m2m join -> GroupPush",
                            0L, ev[1]);
                    assertZeroTrackedMemory(ctx);

                    assertToTopAndReexecute(compiler, ctx, m2mKeySql, expectedKey);
                    assertZeroTrackedMemory(ctx);
                }

                // 2) High-cardinality filtered input exceeding GroupDriver's compacted_rows (1_048_576) so
                //    GroupDriver::push_step hits mid-batch compaction Progress::NotDone resume inside Step::GroupPush.
                final String compactSql = "SELECT count(*) g, sum(c) total_rows, sum(s) total_sum FROM ("
                        + "SELECT (x % 150_000)::INT k, count(*) c, sum(x % 17) s "
                        + "FROM long_sequence(1_200_000) WHERE x > 0 GROUP BY k)";
                final long expectedGroups = 150_000L;
                final long expectedRows = 1_200_000L;
                // Sum of (x % 17) for x = 1..1_200_000: 70_588 full cycles of 0..16 (sum=136) + remainder 1..4 (sum=10).
                final long fullCycles = 1_200_000L / 17L;
                final long rem = 1_200_000L % 17L;
                final long expectedSum = fullCycles * 136L + (rem * (rem + 1L)) / 2L;
                final String expectedCompact = "g\ttotal_rows\ttotal_sum\n"
                        + expectedGroups + "\t" + expectedRows + "\t" + expectedSum + "\n";

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{serialCtx, context}) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                    final String actual = runBatchSql(compiler, ctx, compactSql);
                    TestUtils.assertEquals("mid-batch compaction GroupPush mismatch", expectedCompact, actual);
                    final long[] ev = runAndReadNativeRunMetrics(compiler, ctx, compactSql);
                    Assert.assertTrue("expected NativeRun batches during compaction resume: " + ev[0],
                            ev[0] > 0);
                    Assert.assertEquals("expected 0 intermediate outputs during compaction resume",
                            0L, ev[1]);
                    assertZeroTrackedMemory(ctx);
                }
            } finally {
                engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable4FusedHashGroupsTopNCorrectnessMemoryOomAndFallbacks() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final long savedLimit = configuration.getQueryMemoryLimitBytes();
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("""
                        CREATE TABLE t_topn AS (
                            SELECT
                                x::LONG id,
                                CASE WHEN x % 25 = 0 THEN NULL::VARCHAR ELSE ('vkey_' || (x % 4_000))::VARCHAR END vk,
                                CASE WHEN x % 31 = 0 THEN NULL::STRING ELSE ('skey_' || (x % 4_000))::STRING END sk,
                                CASE WHEN x % 29 = 0 THEN NULL::SYMBOL ELSE ('sym_' || (x % 500))::SYMBOL END sym,
                                CASE
                                    WHEN x % 19 = 0 THEN CAST('NaN' AS DOUBLE)
                                    WHEN x % 17 = 0 THEN -0.0
                                    WHEN x % 13 = 0 THEN 0.0
                                    WHEN x % 11 = 0 THEN CAST('Infinity' AS DOUBLE)
                                    WHEN x % 7 = 0 THEN CAST('-Infinity' AS DOUBLE)
                                    ELSE ((x % 200) - 100)::DOUBLE * 0.25
                                END dv,
                                ((x % 1_000) * 100 + (x % 99))::DECIMAL(18, 2) decv,
                                (x % 50)::LONG lv
                            FROM long_sequence(20_000)
                        )
                        """, context);
                engine.execute("CREATE TABLE t_topn_empty (vk VARCHAR, lv LONG)", context);
                engine.execute("CREATE TABLE t_topn_one AS (SELECT 'only'::VARCHAR vk, 42L lv FROM long_sequence(1))", context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                final String[][] topNCases = {
                        // Multi-key ASC/DESC + NULLS FIRST/NULLS LAST + VARCHAR + ties
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC NULLS LAST, vk ASC NULLS FIRST LIMIT 12",
                                expectedTopNVk(true, true, true, 0, 12, false)
                        },
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s ASC NULLS FIRST, vk DESC NULLS LAST LIMIT 12",
                                expectedTopNVk(false, false, true, 0, 12, false)
                        },
                        // OFFSET + LIMIT (LIMIT 5, 15 -> skips first 5, emits 10 rows)
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC, vk ASC LIMIT 5, 15",
                                expectedTopNVk(true, true, true, 5, 15, false)
                        },
                        // LIMIT 0 (must skip scanning and emit 0 rows)
                        {"SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC LIMIT 0", "vk\tc\ts\n"},
                        // STRING + DECIMAL + DOUBLE (NaN, -0.0, +/-Infinity)
                        {
                                "SELECT sk, min(dv) md, max(decv) mdec, sum(lv) s FROM t_topn GROUP BY sk "
                                        + "ORDER BY md DESC NULLS LAST, mdec DESC NULLS LAST, sk ASC NULLS FIRST LIMIT 15",
                                expectedTopNSkDoubleDec()
                        },
                        // Static SYMBOL sort key + aggregate
                        {
                                "SELECT sym, count(*) c, sum(lv) s FROM t_topn GROUP BY sym ORDER BY sym DESC NULLS FIRST LIMIT 15",
                                expectedTopNSymByKeyDescNullsFirst(15)
                        },
                        {
                                "SELECT sym, count(*) c, sum(lv) s FROM t_topn GROUP BY sym ORDER BY s DESC, sym ASC NULLS LAST LIMIT 10",
                                expectedTopNSymBySumDesc(10)
                        },
                        // Pass-through reordering projection before & after SortPlan, plus computed projection after SortPlan
                        {
                                "SELECT s, vk, s + 100 AS s100 FROM (SELECT vk, sum(lv) s FROM t_topn GROUP BY vk) ORDER BY s DESC, vk ASC LIMIT 10",
                                expectedTopNVk(true, true, false, 0, 10, true)
                        },
                        // Empty and single-row tables
                        {"SELECT vk, sum(lv) s FROM t_topn_empty GROUP BY vk ORDER BY s DESC LIMIT 10", "vk\ts\n"},
                        {"SELECT vk, sum(lv) s FROM t_topn_one GROUP BY vk ORDER BY s DESC LIMIT 10", "vk\ts\nonly\t42\n"},
                        {"SELECT vk, sum(lv) s FROM t_topn_one GROUP BY vk ORDER BY s DESC LIMIT 1, 5", "vk\ts\n"}
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : topNCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Verify EXPLAIN confirms fused Top-N plan when enabled and unfused when declined.
                final String explainSql = "EXPLAIN SELECT vk, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC, vk ASC LIMIT 10";
                final String fusedExplain = runBatchSql(compiler, context, explainSql);
                TestUtils.assertContains(fusedExplain, "fuses partition merge into top-N");
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                final String unfusedExplain = runBatchSql(compiler, context, explainSql);
                Assert.assertFalse("unfused plan must not report fused top-N: " + unfusedExplain,
                        unfusedExplain.contains("fuses partition merge into top-N"));
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Clean fallback cases (negative LIMIT, huge LIMIT > 65_536, GROUPING SETS)
                final String[][] deterministicFallbacks = {
                        {
                                "SELECT vk, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC, vk ASC LIMIT -5",
                                expectedTopNVkLast5()
                        },
                        {
                                "SELECT sym, sum(lv) s FROM t_topn GROUP BY sym ORDER BY sym ASC NULLS FIRST LIMIT 70000",
                                expectedTopNSymAllAsc()
                        }
                };
                for (String[] tc : deterministicFallbacks) {
                    final String sql = tc[0];
                    final String plan = runBatchSql(compiler, context, "EXPLAIN " + sql);
                    Assert.assertFalse("fallback query must not fuse top-N: " + plan,
                            plan.contains("fuses partition merge into top-N"));
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertToTopAndReexecute(compiler, context, sql, tc[1]);
                    assertZeroTrackedMemory(context);
                }
                // GROUPING SETS produces two tied sym=NULL rows (689 from (sym) and 20000 from ()) whose relative
                // order is unspecified without a tie-breaker on c; verify exact header, tied pair, and remaining 8 rows.
                final String gsFallbackSql = "SELECT sym, count(*) c FROM t_topn GROUP BY GROUPING SETS ((sym), ()) ORDER BY sym ASC NULLS FIRST LIMIT 10";
                final String gsPlan = runBatchSql(compiler, context, "EXPLAIN " + gsFallbackSql);
                Assert.assertFalse("fallback query must not fuse top-N: " + gsPlan,
                        gsPlan.contains("fuses partition merge into top-N"));
                context.setQueryEngine(QueryEngine.BATCH);
                final String gsOut = runBatchSql(compiler, context, gsFallbackSql);
                assertToTopAndReexecute(compiler, context, gsFallbackSql, gsOut);
                assertZeroTrackedMemory(context);
                final String[] gsLines = gsOut.split("\n");
                Assert.assertEquals("sym\tc", gsLines[0]);
                Assert.assertEquals(11, gsLines.length);
                Assert.assertEquals(Set.of("\t689", "\t20000"), Set.of(gsLines[1], gsLines[2]));
                final String[] expectedGsTail = {
                        "sym_0\t39", "sym_1\t38", "sym_10\t39", "sym_100\t39",
                        "sym_101\t39", "sym_102\t38", "sym_103\t38", "sym_104\t38"
                };
                for (int i = 0; i < expectedGsTail.length; i++) {
                    Assert.assertEquals(expectedGsTail[i], gsLines[3 + i]);
                }

                // High-cardinality (>120_000 distinct VARCHAR groups) memory & correctness verification:
                // Fused per-partition Merge -> Top-N -> Destroy destroys every merged partition, source arena,
                // and GroupDriver before emitting rows, avoiding retained merged partitions + HashGroupsReader.
                engine.execute("""
                        CREATE TABLE t_hicard AS (
                            SELECT
                                ('high_cardinality_group_key_payload_' || lpad(x::STRING, 10, '0') || '_padding_abcdefghij')::VARCHAR k,
                                (x % 97)::LONG v
                            FROM long_sequence(130_000)
                        )
                        """, context);
                final String hiCardSql = "SELECT k, count(*) c, sum(v) s FROM t_hicard GROUP BY k ORDER BY s DESC, k ASC LIMIT 10";

                engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                final long[] unfusedMem = measureMemory(engine.getBatchTestHooks(), compiler, context, hiCardSql);
                final String unfusedOut = runBatchSql(compiler, context, hiCardSql);

                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                final long[] fusedMem = measureMemory(engine.getBatchTestHooks(), compiler, context, hiCardSql);
                final String fusedOut = runBatchSql(compiler, context, hiCardSql);

                Assert.assertEquals("fused and unfused high-cardinality Top-N must match", unfusedOut, fusedOut);
                TestUtils.assertEquals(expectedHiCardTop10(), fusedOut);
                Assert.assertTrue(
                        "expected fused retained memory at first row (" + fusedMem[1]
                                + ") to be strictly lower than unfused (" + unfusedMem[1] + ")",
                        fusedMem[1] < unfusedMem[1]
                );

                // Tight memory limit that causes OOM mid-merge in fused mode must clean up with zero leak!
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                try {
                    final SqlExecutionContext oomCtx = TestUtils.createSqlExecutionCtx(engine, 2);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compileBatch(compiler, oomCtx, hiCardSql)) {
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(1);
                            }
                        }
                        Assert.fail("expected OOM under 256 KiB memory limit on 130k VARCHAR groups");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM error: " + e.getMessage(), e.isOutOfMemory());
                    }
                    assertZeroTrackedMemory(oomCtx);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                // Cancellation mid-merge must abort cleanly, leak 0 memory, and leave engine healthy.
                final AtomicInteger mergeSteps = new AtomicInteger(0);
                final AtomicBooleanCircuitBreaker cancelMidMerge = new AtomicBooleanCircuitBreaker(engine);
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                cancelCtx.with(context.getSecurityContext(), null, null, -1, cancelMidMerge);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                engine.getBatchTestHooks().setNativeStepObserver(() -> {
                    if (mergeSteps.incrementAndGet() >= 4) {
                        cancelMidMerge.cancel();
                    }
                });
                try (RecordCursorFactory factory = compileBatch(compiler, cancelCtx, hiCardSql)) {
                    try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(1);
                        }
                    }
                    Assert.fail("expected cancellation exception during fused Top-N merge");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled exception: " + e.getMessage(), e.isInterruption());
                } finally {
                    engine.getBatchTestHooks().setNativeStepObserver(null);
                }
                assertZeroTrackedMemory(cancelCtx);
            } finally {
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable4FusedHashGroupsOuterAggCorrectnessMemoryAndFallbacks() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("""
                        CREATE TABLE t_outer AS (
                            SELECT
                                x::LONG id,
                                ('k_' || (x % 25_000))::VARCHAR vk,
                                ('sym_' || (x % 1_000))::SYMBOL sym,
                                CASE WHEN x % 5 = 0 THEN NULL::LONG ELSE (x % 100)::LONG END lv,
                                NULL::LONG all_null,
                                ((x % 100)::DOUBLE * 0.5) dv
                            FROM long_sequence(60_000)
                        )
                        """, context);
                engine.execute("CREATE TABLE t_outer_empty (vk VARCHAR, sym SYMBOL, lv LONG, dv DOUBLE)", context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                final String[][] outerCases = {
                        // Multi-agg count/sum/min/max/avg over inner GROUP BY
                        {
                                "SELECT count(*) g, sum(c) total_rows, sum(s) total_sum, min(s) min_s, max(s) max_s, avg(c) avg_c "
                                        + "FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer GROUP BY vk)",
                                "g\ttotal_rows\ttotal_sum\tmin_s\tmax_s\tavg_c\n25000\t60000\t2400000\t2\t297\t2.4\n"
                        },
                        // Empty table (must return 1 row with count=0, sum/min/max/avg=NULL)
                        {
                                "SELECT count(*) g, sum(c) total_rows, min(s) min_s, max(s) max_s, avg(s) avg_s "
                                        + "FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer_empty GROUP BY vk)",
                                "g\ttotal_rows\tmin_s\tmax_s\tavg_s\n0\tnull\tnull\tnull\tnull\n"
                        },
                        // All-NULL inner aggregate column
                        {
                                "SELECT count(*) g, count(s) non_null_s, sum(s) sum_s, min(s) min_s, max(s) max_s "
                                        + "FROM (SELECT vk, sum(all_null) s FROM t_outer GROUP BY vk)",
                                "g\tnon_null_s\tsum_s\tmin_s\tmax_s\n25000\t0\tnull\tnull\tnull\n"
                        },
                        // MIN/MAX on VARCHAR key and static SYMBOL key (verifies text copy before partition destroy!)
                        {
                                "SELECT count(*) g, min(vk) min_vk, max(vk) max_vk, min(sym) min_sym, max(sym) max_sym "
                                        + "FROM (SELECT vk, sym, count(*) c FROM t_outer GROUP BY vk, sym)",
                                "g\tmin_vk\tmax_vk\tmin_sym\tmax_sym\n25000\tk_0\tk_9999\tsym_0\tsym_999\n"
                        },
                        // Pass-through projection between inner GROUP BY and outer unkeyed agg
                        {
                                "SELECT count(*) g, sum(s2) ts, min(c2) mc FROM ("
                                        + "SELECT s AS s2, c AS c2 FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer GROUP BY vk))",
                                "g\tts\tmc\n25000\t2400000\t2\n"
                        }
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : outerCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Verify EXPLAIN confirms fused outer agg when enabled and unfused when declined.
                final String explainSql = "EXPLAIN SELECT count(*) g, sum(c) tc, min(s) ms, max(s) xs "
                        + "FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer GROUP BY vk)";
                final String fusedExplain = runBatchSql(compiler, context, explainSql);
                TestUtils.assertContains(fusedExplain, "fuses partition merge into outer aggregate");
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                final String unfusedExplain = runBatchSql(compiler, context, explainSql);
                Assert.assertFalse("unfused plan must not report fused outer aggregate: " + unfusedExplain,
                        unfusedExplain.contains("fuses partition merge into outer aggregate"));
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Clean fallbacks: keyed outer agg, FILTER on outer agg, computed expr inside outer agg.
                final String[][] fallbackCases = {
                        {"SELECT c, count(*) g FROM (SELECT vk, count(*) c FROM t_outer GROUP BY vk) GROUP BY c ORDER BY c LIMIT 10", "c\tg\n2\t15000\n3\t10000\n"},
                        {"SELECT count(*) FILTER (WHERE c > 2) FROM (SELECT vk, count(*) c FROM t_outer GROUP BY vk)", "count\n10000\n"},
                        {"SELECT sum(c + 1) FROM (SELECT vk, count(*) c FROM t_outer GROUP BY vk)", "sum\n85000\n"}
                };
                for (String[] tc : fallbackCases) {
                    final String sql = tc[0];
                    final String plan = runBatchSql(compiler, context, "EXPLAIN " + sql);
                    Assert.assertFalse("fallback outer query must not fuse: " + plan,
                            plan.contains("fuses partition merge into outer aggregate"));
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertToTopAndReexecute(compiler, context, sql, tc[1]);
                    assertZeroTrackedMemory(context);
                }
                // High-cardinality (>120_000 groups) verification for fused per-partition Merge -> OuterAgg -> Destroy:
                // exact parity, lower retained memory at first row, and clean OOM unwinding with zero leak.
                engine.execute("""
                        CREATE TABLE t_outer_hicard AS (
                            SELECT
                                ('grp_' || lpad(x::STRING, 8, '0'))::VARCHAR k,
                                (x % 97)::LONG v
                            FROM long_sequence(130_000)
                        )
                        """, context);
                final String hiOuterSql = "SELECT count(*) g, sum(c) tr, sum(s) ts, min(s) mn, max(s) mx "
                        + "FROM (SELECT k, count(*) c, sum(v) s FROM t_outer_hicard GROUP BY k)";
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                try {
                    engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                    final long[] unfusedOuterMem = measureMemory(engine.getBatchTestHooks(), compiler, context, hiOuterSql);
                    final String unfusedOuterOut = runBatchSql(compiler, context, hiOuterSql);

                    engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                    final long[] fusedOuterMem = measureMemory(engine.getBatchTestHooks(), compiler, context, hiOuterSql);
                    final String fusedOuterOut = runBatchSql(compiler, context, hiOuterSql);

                    Assert.assertEquals(unfusedOuterOut, fusedOuterOut);
                    TestUtils.assertEquals("g\ttr\tts\tmn\tmx\n130000\t130000\t6239250\t0\t96\n", fusedOuterOut);
                    Assert.assertTrue(
                            "expected fused outer-agg retained memory at first row (" + fusedOuterMem[1]
                                    + ") < unfused (" + unfusedOuterMem[1] + ")",
                            fusedOuterMem[1] < unfusedOuterMem[1]
                    );

                    // Tight memory limit OOM mid-merge in fused outer-agg mode must unwind cleanly with zero leak.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                    final SqlExecutionContext oomCtx = TestUtils.createSqlExecutionCtx(engine, 2);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compileBatch(compiler, oomCtx, hiOuterSql)) {
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        }
                        Assert.fail("expected OOM under 256 KiB limit on 130k outer-agg groups");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM error: " + e.getMessage(), e.isOutOfMemory());
                    }
                    assertZeroTrackedMemory(oomCtx);
                } finally {
                    engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }
            } finally {
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable4FusedTopNExtendedTypesEdgeCasesAndDistinct() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("""
                        CREATE TABLE t_ext AS (
                            SELECT
                                x::LONG id,
                                (x % 2_500)::INT k,
                                CASE
                                    WHEN x % 23 = 0 THEN NULL::VARCHAR
                                    WHEN x % 23 = 1 THEN ''::VARCHAR
                                    ELSE ('v_' || lpad((x % 2_500)::STRING, 5, '0'))::VARCHAR
                                END vk,
                                CASE
                                    WHEN x % 29 = 0 THEN NULL::STRING
                                    WHEN x % 29 = 1 THEN ''::STRING
                                    ELSE ('s_' || lpad((x % 2_500)::STRING, 5, '0'))::STRING
                                END sk,
                                CASE WHEN x % 17 = 0 THEN NULL::BINARY ELSE rnd_bin(4, 24, 0) END binv,
                                CASE WHEN x % 19 = 0 THEN NULL::DOUBLE[] ELSE ARRAY[(x % 10)::DOUBLE, (x % 7)::DOUBLE] END arr1,
                                CASE WHEN x % 21 = 0 THEN NULL::DOUBLE[][] ELSE ARRAY[ARRAY[(x % 5)::DOUBLE, 1.0], ARRAY[2.0, (x % 3)::DOUBLE]] END arr2,
                                CASE WHEN x % 13 = 0 THEN NULL::LONG256 ELSE ('0x' || lpad((x % 2_500)::STRING, 16, '0'))::LONG256 END l256,
                                CASE WHEN x % 11 = 0 THEN NULL::UUID ELSE ('00000000-0000-0000-0000-' || lpad((x % 2_500)::STRING, 12, '0'))::UUID END uid,
                                ((x % 2_500) * 1000 + (x % 97))::DECIMAL(76, 4) dec256,
                                (x % 40)::LONG lv
                            FROM long_sequence(10_000)
                        )
                        """, context);

                // Top 15 rows by s DESC, id ASC have id = 39, 79, ..., 599 (unique id, lv = id % 40 = 39).
                // Read their generated random binv payloads directly from the base table without GROUP BY.
                final String[] top15Binv = new String[15];
                final StringSink binSink = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compileBatch(compiler, context,
                        "SELECT id, binv FROM t_ext WHERE id % 40 = 39 ORDER BY id LIMIT 15");
                     RecordCursor cursor = factory.getCursor(context)) {
                    final Record rec = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        final long id = rec.getLong(0);
                        Assert.assertEquals(39L + idx * 40L, id);
                        final BinarySequence bin = rec.getBin(1);
                        Assert.assertEquals(id % 17 == 0, bin == null);
                        top15Binv[idx++] = formatBinary(bin, binSink);
                    }
                    Assert.assertEquals(15, idx);
                }

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                final String[][] extendedCases = {
                        // Empty string '' vs NULL in VARCHAR and STRING sort keys
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_ext GROUP BY vk ORDER BY vk ASC NULLS FIRST LIMIT 12",
                                expectedExtText("vk", 23, "v_", true, true, 12, false)
                        },
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_ext GROUP BY vk ORDER BY vk DESC NULLS LAST LIMIT 12",
                                expectedExtText("vk", 23, "v_", false, false, 12, false)
                        },
                        {
                                "SELECT sk, count(*) c, sum(lv) s FROM t_ext GROUP BY sk ORDER BY sk ASC NULLS LAST LIMIT 12",
                                expectedExtText("sk", 29, "s_", true, false, 12, false)
                        },
                        // LONG256, UUID, DECIMAL256 sort keys + payloads
                        {
                                "SELECT l256, count(*) c, sum(lv) s FROM t_ext GROUP BY l256 ORDER BY l256 DESC NULLS FIRST LIMIT 15",
                                expectedExtLong256(15)
                        },
                        {
                                "SELECT uid, count(*) c, sum(lv) s FROM t_ext GROUP BY uid ORDER BY uid ASC NULLS LAST LIMIT 15",
                                expectedExtUuid(true, false, 15, false)
                        },
                        {
                                "SELECT k, sum(dec256) sd, min(dec256) mnd FROM t_ext GROUP BY k ORDER BY sd DESC NULLS LAST, k ASC LIMIT 15",
                                expectedExtDec256(15)
                        },
                        // BINARY, DOUBLE[], DOUBLE[][] keys and array aggregate payloads copied cleanly before partition destruction
                        {
                                "SELECT id, binv, arr1, arr2, sum(lv) s FROM t_ext GROUP BY id, binv, arr1, arr2 "
                                        + "ORDER BY s DESC, id ASC LIMIT 15",
                                expectedExtBinArrays(top15Binv)
                        },
                        {
                                "SELECT k, array_elem_sum(arr1) s1, array_elem_sum(arr2) s2, sum(lv) s FROM t_ext GROUP BY k "
                                        + "ORDER BY s DESC, k ASC LIMIT 15",
                                expectedExtArrayElemSum(15)
                        },
                        // OFFSET >= total_groups -> 0 rows
                        {"SELECT k, sum(lv) s FROM t_ext GROUP BY k ORDER BY s DESC, k ASC LIMIT 10_000, 10_020", "k\ts\n"},
                        // Multi-batch Top-N (LIMIT 1_500 > BATCH_ROW_COUNT = 1_024)
                        {
                                "SELECT k, sum(lv) s FROM t_ext GROUP BY k ORDER BY s DESC, k ASC LIMIT 1_500",
                                expectedExtKSumLv(1_500, false)
                        },
                        // SELECT DISTINCT ... ORDER BY ... LIMIT
                        {
                                "SELECT DISTINCT vk FROM t_ext ORDER BY vk ASC NULLS FIRST LIMIT 20",
                                expectedExtText("vk", 23, "v_", true, true, 20, true)
                        },
                        {
                                "SELECT DISTINCT uid FROM t_ext ORDER BY uid DESC NULLS LAST LIMIT 20",
                                expectedExtUuid(false, false, 20, true)
                        }
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : extendedCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Verify EXPLAIN confirms SELECT DISTINCT ... ORDER BY ... LIMIT uses fused Top-N.
                final String distinctExplain = runBatchSql(compiler, context,
                        "EXPLAIN SELECT DISTINCT vk FROM t_ext ORDER BY vk ASC NULLS FIRST LIMIT 20");
                TestUtils.assertContains(distinctExplain, "fuses partition merge into top-N");

                // Early cursor close before reading all batches of multi-batch Top-N (LIMIT 1_500): 0 memory leak.
                final String multiBatchSql = "SELECT k, sum(lv) s FROM t_ext GROUP BY k ORDER BY s DESC, k ASC LIMIT 1_500";
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compileBatch(compiler, ctx, multiBatchSql)) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            int seen = 0;
                            while (seen < 10 && cursor.hasNext()) {
                                cursor.getRecord().getInt(0);
                                seen++;
                            }
                            Assert.assertEquals(10, seen);
                        }
                    }
                    assertZeroTrackedMemory(ctx);
                }

                // Virtual/omitted ColumnType.NULL grouping keys (GROUP BY NULL / GROUP BY NULL, k) shift native
                // column indices relative to metadata; fused Top-N and OuterAgg must decline cleanly when NULL
                // remains in the inner grouping keys and match exact computed results on both fused & unfused BATCH.
                final String[][] nullKeyCases = {
                        {"SELECT count(*) g, sum(k) sk FROM (SELECT NULL AS n, k, sum(lv) s FROM t_ext GROUP BY NULL, k)", "g\tsk\n2500\t3123750\n"},
                        {"SELECT count(*) g, count(n) cn, sum(k) sk FROM (SELECT NULL AS n, k, sum(lv) s FROM t_ext GROUP BY NULL, k)", "g\tcn\tsk\n2500\t0\t3123750\n"},
                        {"SELECT count(*) g, count(n) cn FROM (SELECT NULL AS n, sum(lv) s FROM t_ext GROUP BY NULL)", "g\tcn\n1\t0\n"},
                        {"SELECT NULL AS n, k, sum(lv) s FROM t_ext GROUP BY NULL, k ORDER BY s DESC, k ASC LIMIT 5", expectedExtKSumLv(5, true)},
                        {"SELECT NULL AS n, sum(lv) s FROM t_ext GROUP BY NULL ORDER BY s DESC LIMIT 5", "n\ts\nnull\t195000\n"}
                };
                for (int i = 1; i < nullKeyCases.length; i++) {
                    final String sql = nullKeyCases[i][0];
                    final String plan = runBatchSql(compiler, context, "EXPLAIN " + sql);
                    Assert.assertFalse("GROUP BY NULL must not fuse top-N: " + plan,
                            plan.contains("fuses partition merge into top-N"));
                    Assert.assertFalse("GROUP BY NULL must not fuse outer aggregate: " + plan,
                            plan.contains("fuses partition merge into outer aggregate"));
                }
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : nullKeyCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
                // Verify Wave 5B-JoinText 12-byte inline short text key seam (<= 9B, 10..=12B, > 12B VARCHAR and
                // <= 12B, > 12B STRING) through both FusedTopN and FusedOuterAgg (zero dangling pointers after
                // per-partition destruction).
                engine.execute("""
                        CREATE TABLE t_inline_text AS (
                            SELECT
                                CASE (x % 6)
                                    WHEN 0 THEN NULL::VARCHAR
                                    WHEN 1 THEN ''::VARCHAR
                                    WHEN 2 THEN ('v' || (x % 800))::VARCHAR
                                    WHEN 3 THEN ('ten_10_' || lpad((x % 900)::STRING, 3, '0'))::VARCHAR
                                    WHEN 4 THEN ('twlv_12_' || lpad((x % 900)::STRING, 4, '0'))::VARCHAR
                                    ELSE ('long_varchar_key_exceeding_12b_' || (x % 1_200))::VARCHAR
                                END vk,
                                CASE (x % 5)
                                    WHEN 0 THEN NULL::STRING
                                    WHEN 1 THEN ''::STRING
                                    WHEN 2 THEN ('s' || (x % 800))::STRING
                                    WHEN 3 THEN ('str12_' || lpad((x % 900)::STRING, 6, '0'))::STRING
                                    ELSE ('long_string_key_exceeding_12b_' || (x % 1_200))::STRING
                                END sk,
                                (x % 41)::LONG lv
                            FROM long_sequence(40_000)
                        )
                        """, context);
                final String[][] inlineTextCases = {
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY vk ORDER BY vk ASC NULLS FIRST LIMIT 25",
                                expectedInlineTextTopN(true, false, true, true, 25)
                        },
                        {
                                "SELECT vk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY vk ORDER BY s DESC, vk DESC NULLS LAST LIMIT 25",
                                expectedInlineTextTopN(true, true, false, false, 25)
                        },
                        {
                                "SELECT sk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY sk ORDER BY sk ASC NULLS LAST LIMIT 25",
                                expectedInlineTextTopN(false, false, true, false, 25)
                        },
                        {
                                "SELECT sk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY sk ORDER BY s DESC, sk ASC NULLS FIRST LIMIT 25",
                                expectedInlineTextTopN(false, true, true, true, 25)
                        },
                        {
                                "SELECT count(*) g, min(vk) mn_vk, max(vk) mx_vk, sum(s) ts FROM ("
                                        + "SELECT vk, sum(lv) s FROM t_inline_text GROUP BY vk)",
                                "g\tmn_vk\tmx_vk\tts\n902\t\tv98\t799825\n"
                        },
                        {
                                "SELECT count(*) g, min(sk) mn_sk, max(sk) mx_sk, sum(s) ts FROM ("
                                        + "SELECT sk, sum(lv) s FROM t_inline_text GROUP BY sk)",
                                "g\tmn_sk\tmx_sk\tts\n582\t\tstr12_000898\t799825\n"
                        }
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : inlineTextCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDeliverable4FusedCellErrorPropagationParity() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                // Table 1: inner sum(d) overflows DECIMAL256 on group k = 0 (small & multi-partition sizes).
                engine.execute("""
                        CREATE TABLE t_dec_inner_ovf AS (
                            SELECT
                                (x % 50)::INT k,
                                CASE WHEN x % 50 = 0 THEN rpad('9', 76, '9') ELSE '1' END::DECIMAL(76, 0) d
                            FROM long_sequence(200)
                        )
                        """, context);
                // Larger table (>30k groups) so parallel execution spills & merges multiple partitions.
                engine.execute("""
                        CREATE TABLE t_dec_inner_ovf_big AS (
                            SELECT
                                (x % 30_000)::INT k,
                                CASE WHEN x % 30_000 = 0 THEN rpad('9', 76, '9') ELSE '1' END::DECIMAL(76, 0) d
                            FROM long_sequence(60_000)
                        )
                        """, context);
                // Table 2: each inner group sum(d) fits in DECIMAL256 (1 row per group), but OUTER sum(s) overflows!
                engine.execute("""
                        CREATE TABLE t_dec_outer_ovf AS (
                            SELECT
                                x::INT k,
                                rpad('9', 76, '9')::DECIMAL(76, 0) d
                            FROM long_sequence(4)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                final String[][] overflowCases = {
                        // Fused Top-N sorting on overflowing inner sum(d) (single-table ConsumeWhole + parallel partitions)
                        {"SELECT k, sum(d) s FROM t_dec_inner_ovf GROUP BY k ORDER BY s DESC LIMIT 5", "sum(d)"},
                        {"SELECT k, sum(d) s FROM t_dec_inner_ovf_big GROUP BY k ORDER BY s DESC LIMIT 5", "sum(d)"},
                        // Fused Top-N carrying overflowing inner sum(d) in payload while sorting by k
                        {"SELECT k, sum(d) s FROM t_dec_inner_ovf GROUP BY k ORDER BY k ASC LIMIT 5", "sum(d)"},
                        // Fused OuterAgg reading overflowing inner sum(d) (ConsumeWhole + parallel partitions)
                        {"SELECT sum(s) total FROM (SELECT k, sum(d) s FROM t_dec_inner_ovf GROUP BY k)", "sum(d)"},
                        {"SELECT sum(s) total FROM (SELECT k, sum(d) s FROM t_dec_inner_ovf_big GROUP BY k)", "sum(d)"},
                        // Fused OuterAgg where inner sum(d) succeeds but outer sum(s) overflows on read
                        {"SELECT sum(s) total FROM (SELECT k, sum(d) s FROM t_dec_outer_ovf GROUP BY k)", "sum(s)"}
                };
                final String expectedOverflowMsg = "sum aggregation failed: an overflow occurred";

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String[] tc : overflowCases) {
                        final String sql = tc[0];
                        final int expectedPos = sql.indexOf(tc[1]);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        final CairoException unfusedErr = expectBatchCairoError(compiler, ctx, sql);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        final CairoException fusedErr = expectBatchCairoError(compiler, ctx, sql);
                        assertZeroTrackedMemory(ctx);

                        Assert.assertFalse("fused CellError must not be critical for: " + sql, fusedErr.isCritical());
                        Assert.assertEquals("error message mismatch vs unfused for: " + sql,
                                unfusedErr.getFlyweightMessage().toString(), fusedErr.getFlyweightMessage().toString());
                        Assert.assertEquals("error position mismatch vs unfused for: " + sql,
                                unfusedErr.getPosition(), fusedErr.getPosition());
                        Assert.assertEquals("unexpected error message for: " + sql,
                                expectedOverflowMsg, fusedErr.getFlyweightMessage().toString());
                        Assert.assertEquals("unexpected error position for: " + sql,
                                expectedPos, fusedErr.getPosition());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static void assertToTopAndReexecute(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expected
    ) throws SqlException {
        try (RecordCursorFactory factory = compileBatch(compiler, ctx, sql)) {
            // Pass 1 + cursor.toTop() Pass 2 on the same cursor
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                final StringSink sink = new StringSink();
                printCursor(cursor, factory.getMetadata(), sink);
                TestUtils.assertEquals("pass 1 mismatch for: " + sql, expected, sink.toString());

                cursor.toTop();
                sink.clear();
                printCursor(cursor, factory.getMetadata(), sink);
                TestUtils.assertEquals("toTop pass 2 mismatch for: " + sql, expected, sink.toString());
            }
            // Cached-plan re-execution (new cursor on the same compiled factory)
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                final StringSink sink = new StringSink();
                printCursor(cursor, factory.getMetadata(), sink);
                TestUtils.assertEquals("re-execute mismatch for: " + sql, expected, sink.toString());
            }
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext ctx) {
        final MemoryTracker tracker = ctx.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("tracked query memory leaked", 0L, tracker.getUsed());
        }
    }

    private static RecordCursorFactory compileBatch(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws SqlException {
        ctx.setQueryEngine(QueryEngine.BATCH);
        final RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
        Assert.assertNotNull(factory);
        return factory;
    }

    /**
     * Runs {@code sql} and returns {@code [peakTrackedBytes, usedBytesAtFirstRow]}.
     */
    private static long[] measureMemory(
            BatchTestHooks hooks,
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        ctx.setQueryEngine(QueryEngine.BATCH);
        final AtomicLong peak = new AtomicLong(0L);
        final Runnable sample = () -> {
            final MemoryTracker t = ctx.getMemoryTracker();
            if (t != null) {
                peak.accumulateAndGet(t.getUsed(), Math::max);
            }
        };
        hooks.setNativeStepObserver(sample);
        try (RecordCursorFactory factory = compileBatch(compiler, ctx, sql)) {
            long firstRowUsed = 0L;
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                final MemoryTracker tracker = ctx.getMemoryTracker();
                Assert.assertNotNull("expected non-null MemoryTracker inside open cursor", tracker);
                sample.run();
                if (cursor.hasNext()) {
                    firstRowUsed = tracker.getUsed();
                    sample.run();
                    cursor.getRecord().getLong(1);
                    while (cursor.hasNext()) {
                        sample.run();
                        cursor.getRecord().getLong(1);
                    }
                }
            }
            return new long[]{peak.get(), firstRowUsed};
        } finally {
            hooks.setNativeStepObserver(null);
        }
    }

    private static void printCursor(RecordCursor cursor, RecordMetadata metadata, StringSink sink) {
        CursorPrinter.println(metadata, sink);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, sink);
        }
    }

    private static long[] runAndReadNativeRunMetrics(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursorFactory factory = compileBatch(compiler, ctx, sql)) {
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                while (cursor.hasNext()) {
                    cursor.getRecord().getLong(0);
                }
            }
            return new long[]{
                    metrics.get(PlanAnalysis.Metric.NATIVE_RUN_BATCHES),
                    metrics.get(PlanAnalysis.Metric.NATIVE_RUN_OUTPUTS)
            };
        }
    }

    private static int compareNullableLong(@Nullable Long a, @Nullable Long b, boolean isAsc, boolean isNullsFirst) {
        if (a == null && b == null) {
            return 0;
        }
        if (a == null) {
            return isNullsFirst ? -1 : 1;
        }
        if (b == null) {
            return isNullsFirst ? 1 : -1;
        }
        return isAsc ? Long.compare(a, b) : Long.compare(b, a);
    }

    private static int compareNullableStr(@Nullable String a, @Nullable String b, boolean isAsc, boolean isNullsFirst) {
        if (a == null && b == null) {
            return 0;
        }
        if (a == null) {
            return isNullsFirst ? -1 : 1;
        }
        if (b == null) {
            return isNullsFirst ? 1 : -1;
        }
        return isAsc ? a.compareTo(b) : b.compareTo(a);
    }

    private static CairoException expectBatchCairoError(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                printCursor(cursor, factory.getMetadata(), sink);
            }
            Assert.fail("expected CairoException under BATCH for: " + sql);
            throw new AssertionError("unreachable");
        } catch (CairoException e) {
            return e;
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String expectedCaseSym(int mod, int minIdExclusive, boolean isOrderByCountDesc, int limit) {
        final Map<String, long[]> map = new HashMap<>();
        for (int x = 1; x <= 12_000; x++) {
            if (x <= minIdExclusive) {
                continue;
            }
            final String s = x % mod == 0 ? "sym_" + (x % 30) : null;
            final long[] st = map.computeIfAbsent(s, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 50;
        }
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> {
            if (isOrderByCountDesc) {
                final int cmp = Long.compare(b.getValue()[0], a.getValue()[0]);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return compareNullableStr(a.getKey(), b.getKey(), true, true);
        });
        final StringSink sink = new StringSink();
        sink.put(isOrderByCountDesc ? "s\tc\n" : "s\tc\tsv\n");
        final int n = Math.min(limit, rows.size());
        for (int i = 0; i < n; i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            sink.put('\t').put(e.getValue()[0]);
            if (!isOrderByCountDesc) {
                sink.put('\t').put(e.getValue()[1]);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedExtArrayElemSum(int limit) {
        final long[] sumLv = new long[2_500];
        final long[] a1_0 = new long[2_500];
        final long[] a1_1 = new long[2_500];
        final boolean[] hasA1 = new boolean[2_500];
        final long[] a2_00 = new long[2_500];
        final long[] a2_01 = new long[2_500];
        final long[] a2_10 = new long[2_500];
        final long[] a2_11 = new long[2_500];
        final boolean[] hasA2 = new boolean[2_500];
        for (int x = 1; x <= 10_000; x++) {
            final int k = x % 2_500;
            sumLv[k] += x % 40;
            if (x % 19 != 0) {
                hasA1[k] = true;
                a1_0[k] += x % 10;
                a1_1[k] += x % 7;
            }
            if (x % 21 != 0) {
                hasA2[k] = true;
                a2_00[k] += x % 5;
                a2_01[k] += 1;
                a2_10[k] += 2;
                a2_11[k] += x % 3;
            }
        }
        final List<Integer> keys = new ArrayList<>(2_500);
        for (int k = 0; k < 2_500; k++) {
            keys.add(k);
        }
        keys.sort((a, b) -> {
            final int cmp = Long.compare(sumLv[b], sumLv[a]);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put("k\ts1\ts2\ts\n");
        for (int i = 0; i < limit; i++) {
            final int k = keys.get(i);
            sink.put(k).put('\t');
            if (hasA1[k]) {
                sink.put('[').put((double) a1_0[k]).put(',').put((double) a1_1[k]).put(']');
            } else {
                sink.put("null");
            }
            sink.put('\t');
            if (hasA2[k]) {
                sink.put("[[").put((double) a2_00[k]).put(',').put((double) a2_01[k]).put("],[")
                        .put((double) a2_10[k]).put(',').put((double) a2_11[k]).put("]]");
            } else {
                sink.put("null");
            }
            sink.put('\t').put(sumLv[k]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedExtBinArrays(String[] top15Binv) {
        final StringSink sink = new StringSink();
        sink.put("id\tbinv\tarr1\tarr2\ts\n");
        for (int i = 0; i < 15; i++) {
            final int id = 39 + i * 40;
            sink.put(id).put('\t').put(top15Binv[i]).put('\t');
            if (id % 19 == 0) {
                sink.put("null");
            } else {
                sink.put('[').put((double) (id % 10)).put(',').put((double) (id % 7)).put(']');
            }
            sink.put('\t');
            if (id % 21 == 0) {
                sink.put("null");
            } else {
                sink.put("[[").put((double) (id % 5)).put(",1.0],[2.0,").put((double) (id % 3)).put("]]");
            }
            sink.put("\t39\n");
        }
        return sink.toString();
    }

    private static String expectedExtDec256(int limit) {
        final long[] sumDec = new long[2_500];
        final long[] minDec = new long[2_500];
        for (int k = 0; k < 2_500; k++) {
            minDec[k] = Long.MAX_VALUE;
        }
        for (int x = 1; x <= 10_000; x++) {
            final int k = x % 2_500;
            final long val = (long) k * 1_000L + (x % 97);
            sumDec[k] += val;
            if (val < minDec[k]) {
                minDec[k] = val;
            }
        }
        final List<Integer> keys = new ArrayList<>(2_500);
        for (int k = 0; k < 2_500; k++) {
            keys.add(k);
        }
        keys.sort((a, b) -> {
            final int cmp = Long.compare(sumDec[b], sumDec[a]);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put("k\tsd\tmnd\n");
        for (int i = 0; i < limit; i++) {
            final int k = keys.get(i);
            sink.put(k).put('\t').put(sumDec[k]).put(".0000\t").put(minDec[k]).put(".0000\n");
        }
        return sink.toString();
    }

    private static String expectedExtKSumLv(int limit, boolean withNullCol) {
        final long[] sumLv = new long[2_500];
        for (int x = 1; x <= 10_000; x++) {
            sumLv[x % 2_500] += x % 40;
        }
        final List<Integer> keys = new ArrayList<>(2_500);
        for (int k = 0; k < 2_500; k++) {
            keys.add(k);
        }
        keys.sort((a, b) -> {
            final int cmp = Long.compare(sumLv[b], sumLv[a]);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put(withNullCol ? "n\tk\ts\n" : "k\ts\n");
        for (int i = 0; i < limit; i++) {
            final int k = keys.get(i);
            if (withNullCol) {
                sink.put("null\t");
            }
            sink.put(k).put('\t').put(sumLv[k]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedExtLong256(int limit) {
        final Map<Long, long[]> map = new HashMap<>();
        for (int x = 1; x <= 10_000; x++) {
            final Long key = x % 13 == 0 ? null : Long.parseLong(String.valueOf(x % 2_500), 16);
            final long[] st = map.computeIfAbsent(key, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 40;
        }
        final List<Map.Entry<Long, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> compareNullableLong(a.getKey(), b.getKey(), false, true));
        final StringSink sink = new StringSink();
        sink.put("l256\tc\ts\n");
        for (int i = 0; i < limit; i++) {
            final Map.Entry<Long, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                Numbers.appendLong256(e.getKey(), 0L, 0L, 0L, sink);
            }
            sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedExtText(String colName, int nullMod, String prefix, boolean isAsc, boolean isNullsFirst, int limit, boolean isDistinctOnly) {
        final Map<String, long[]> map = new HashMap<>();
        for (int x = 1; x <= 10_000; x++) {
            final int m = x % nullMod;
            final String key;
            if (m == 0) {
                key = null;
            } else if (m == 1) {
                key = "";
            } else {
                key = prefix + lpadZeros(x % 2_500, 5);
            }
            final long[] st = map.computeIfAbsent(key, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 40;
        }
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> compareNullableStr(a.getKey(), b.getKey(), isAsc, isNullsFirst));
        final StringSink sink = new StringSink();
        sink.put(colName).put(isDistinctOnly ? "\n" : "\tc\ts\n");
        for (int i = 0; i < limit; i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            if (!isDistinctOnly) {
                sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedExtUuid(boolean isAsc, boolean isNullsFirst, int limit, boolean isDistinctOnly) {
        final Map<String, long[]> map = new HashMap<>();
        for (int x = 1; x <= 10_000; x++) {
            final String key = x % 11 == 0 ? null : "00000000-0000-0000-0000-" + lpadZeros(x % 2_500, 12);
            final long[] st = map.computeIfAbsent(key, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 40;
        }
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> compareNullableStr(a.getKey(), b.getKey(), isAsc, isNullsFirst));
        final StringSink sink = new StringSink();
        sink.put(isDistinctOnly ? "uid\n" : "uid\tc\ts\n");
        for (int i = 0; i < limit; i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            if (!isDistinctOnly) {
                sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedHiCardTop10() {
        final StringSink sink = new StringSink();
        sink.put("k\tc\ts\n");
        for (int i = 0; i < 10; i++) {
            final int x = 96 + i * 97;
            sink.put("high_cardinality_group_key_payload_").put(lpadZeros(x, 10)).put("_padding_abcdefghij\t1\t96\n");
        }
        return sink.toString();
    }

    private static String expectedInlineTextTopN(boolean isVarchar, boolean isOrderBySumDesc, boolean isKeyAsc, boolean isNullsFirst, int limit) {
        final Map<String, long[]> map = new HashMap<>();
        for (int x = 1; x <= 40_000; x++) {
            final String key;
            if (isVarchar) {
                key = switch (x % 6) {
                    case 0 -> null;
                    case 1 -> "";
                    case 2 -> "v" + (x % 800);
                    case 3 -> "ten_10_" + lpadZeros(x % 900, 3);
                    case 4 -> "twlv_12_" + lpadZeros(x % 900, 4);
                    default -> "long_varchar_key_exceeding_12b_" + (x % 1_200);
                };
            } else {
                key = switch (x % 5) {
                    case 0 -> null;
                    case 1 -> "";
                    case 2 -> "s" + (x % 800);
                    case 3 -> "str12_" + lpadZeros(x % 900, 6);
                    default -> "long_string_key_exceeding_12b_" + (x % 1_200);
                };
            }
            final long[] st = map.computeIfAbsent(key, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 41;
        }
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> {
            if (isOrderBySumDesc) {
                final int cmp = Long.compare(b.getValue()[1], a.getValue()[1]);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return compareNullableStr(a.getKey(), b.getKey(), isKeyAsc, isNullsFirst);
        });
        final StringSink sink = new StringSink();
        sink.put(isVarchar ? "vk\tc\ts\n" : "sk\tc\ts\n");
        for (int i = 0; i < limit; i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedM2mByK() {
        final long[] bCnt = new long[200];
        final long[] bSum = new long[200];
        for (int x = 1; x <= 3_200; x++) {
            final int k = (x - 1) % 200;
            bCnt[k]++;
            bSum[k] += x % 19;
        }
        final long[] c = new long[200];
        final long[] s = new long[200];
        for (int x = 1; x <= 4_000; x++) {
            final int k = x % 200;
            final long pv = x % 37;
            c[k] += bCnt[k];
            s[k] += pv * bCnt[k] + bSum[k];
        }
        final StringSink sink = new StringSink();
        sink.put("k\tc\ts\n");
        for (int k = 0; k < 25; k++) {
            sink.put(k).put('\t').put(c[k]).put('\t').put(s[k]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedM2mByPv() {
        final long[] bCnt = new long[200];
        final long[] bSum = new long[200];
        for (int x = 1; x <= 3_200; x++) {
            final int k = (x - 1) % 200;
            bCnt[k]++;
            bSum[k] += x % 19;
        }
        final long[] c = new long[37];
        final long[] s = new long[37];
        for (int x = 1; x <= 4_000; x++) {
            final int k = x % 200;
            final int pv = x % 37;
            c[pv] += bCnt[k];
            s[pv] += k * bCnt[k] + bSum[k];
        }
        final StringSink sink = new StringSink();
        sink.put("pv\tc\ts\n");
        for (int pv = 0; pv < 25; pv++) {
            sink.put(pv).put('\t').put(c[pv]).put('\t').put(s[pv]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedPushFallbackQ3() {
        final StringSink sink = new StringSink();
        sink.put("ts\tsum\n");
        for (int x = 3; x <= 30; x += 3) {
            MicrosFormatUtils.appendDateTimeUSec(sink, (long) (x - 1) * 1_000L);
            sink.put('\t').put(x % 100).put('\n');
        }
        return sink.toString();
    }

    private static String expectedPushFallbackQ4() {
        final Map<String, Long> bySym = new HashMap<>();
        for (int x = 1; x < 2_000; x++) {
            bySym.merge("sym_" + (x % 40), (long) (x % 100), Long::sum);
        }
        final List<String> syms = new ArrayList<>(bySym.keySet());
        syms.sort(String::compareTo);
        final StringSink sink = new StringSink();
        sink.put("k\tsym\ts\n");
        for (int i = 0; i < 20; i++) {
            final String sym = syms.get(i);
            sink.put("null\t").put(sym).put('\t').put(bySym.get(sym)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedPushFusedQ0() {
        final long[] cnt = new long[500];
        final long[] sum = new long[500];
        for (int x = 20; x <= 40_000; x += 20) {
            final int k = x % 500;
            cnt[k]++;
            sum[k] += x % 100;
        }
        final StringSink sink = new StringSink();
        sink.put("k\tc\ts\n");
        int emitted = 0;
        for (int k = 0; k < 500 && emitted < 20; k++) {
            if (cnt[k] > 0) {
                sink.put(k).put('\t').put(cnt[k]).put('\t').put(sum[k]).put('\n');
                emitted++;
            }
        }
        return sink.toString();
    }

    private static String expectedPushFusedQ1() {
        record Key(@Nullable String vc, String sym) {
        }
        final Map<Key, long[]> map = new HashMap<>();
        for (int x = 5; x <= 40_000; x += 5) {
            final String vc = x % 13 == 0 ? null : "vc_" + (x % 200);
            final String sym = "sym_" + (x % 40);
            final Key key = new Key(vc, sym);
            long[] st = map.get(key);
            if (st == null) {
                st = new long[]{1, (x % 100) + 3, x, x};
                map.put(key, st);
            } else {
                st[0]++;
                st[1] += (x % 100) + 3;
                st[3] = x;
            }
        }
        final List<Map.Entry<Key, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> {
            int cmp = Long.compare(b.getValue()[1], a.getValue()[1]);
            if (cmp != 0) {
                return cmp;
            }
            cmp = compareNullableStr(a.getKey().vc(), b.getKey().vc(), true, true);
            return cmp != 0 ? cmp : a.getKey().sym().compareTo(b.getKey().sym());
        });
        final StringSink sink = new StringSink();
        sink.put("vc\tsym\tc\ts\tf\tl\n");
        for (int i = 0; i < 15; i++) {
            final Map.Entry<Key, long[]> e = rows.get(i);
            if (e.getKey().vc() != null) {
                sink.put(e.getKey().vc());
            }
            final long[] st = e.getValue();
            sink.put('\t').put(e.getKey().sym()).put('\t').put(st[0]).put('\t').put(st[1]).put('\t').put(st[2]).put('\t').put(st[3]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedPushFusedQ2() {
        final long[] dimW = new long[500];
        for (int x = 1; x <= 500; x++) {
            dimW[x % 500] = x * 2L;
        }
        final long[] cnt = new long[500];
        final long[] sum = new long[500];
        for (int x = 1; x <= 40_000; x++) {
            final int v = x % 100;
            if (v < 50) {
                final int k = x % 500;
                cnt[k]++;
                sum[k] += v + dimW[k];
            }
        }
        final StringSink sink = new StringSink();
        sink.put("k\tc\ts\n");
        int emitted = 0;
        for (int k = 0; k < 500 && emitted < 20; k++) {
            if (cnt[k] > 0) {
                sink.put(k).put('\t').put(cnt[k]).put('\t').put(sum[k]).put('\n');
                emitted++;
            }
        }
        return sink.toString();
    }

    private static String expectedSplitTop15() {
        record Pair(@Nullable Long lk, @Nullable Integer ik) {
        }
        final Map<Pair, Long> sums = new HashMap<>();
        for (int x = 1; x <= 90_000; x++) {
            final Long lk = x % 17 == 0 ? null : ((long) x * 2_654_435_761L) % 35_000L;
            final Integer ik = x % 19 == 0 ? null : (int) (((long) x * 37L) % 18_000L);
            sums.merge(new Pair(lk, ik), (long) (x % 100), Long::sum);
        }
        final List<Map.Entry<Pair, Long>> rows = new ArrayList<>(sums.entrySet());
        rows.sort((a, b) -> {
            int cmp = Long.compare(b.getValue(), a.getValue());
            if (cmp != 0) {
                return cmp;
            }
            cmp = compareNullableLong(a.getKey().lk(), b.getKey().lk(), true, true);
            if (cmp != 0) {
                return cmp;
            }
            final Long ia = a.getKey().ik() == null ? null : a.getKey().ik().longValue();
            final Long ib = b.getKey().ik() == null ? null : b.getKey().ik().longValue();
            return compareNullableLong(ia, ib, true, true);
        });
        final StringSink sink = new StringSink();
        sink.put("lk\tik\ts\n");
        for (int i = 0; i < 15; i++) {
            final Map.Entry<Pair, Long> e = rows.get(i);
            sink.put(e.getKey().lk() == null ? "null" : e.getKey().lk().toString()).put('\t')
                    .put(e.getKey().ik() == null ? "null" : e.getKey().ik().toString()).put('\t')
                    .put(e.getValue()).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTopNSkDoubleDec() {
        final class Acc {
            double minDv = Double.NaN;
            long maxDec = Long.MIN_VALUE;
            long sumLv;
        }
        final Map<String, Acc> map = new HashMap<>();
        for (int x = 1; x <= 20_000; x++) {
            final String sk = x % 31 == 0 ? null : "skey_" + (x % 4_000);
            final double dv;
            if (x % 19 == 0) {
                dv = Double.NaN;
            } else if (x % 17 == 0) {
                dv = -0.0;
            } else if (x % 13 == 0) {
                dv = 0.0;
            } else if (x % 11 == 0 || x % 7 == 0) {
                dv = Double.NaN;
            } else {
                dv = ((x % 200) - 100) * 0.25;
            }
            final long decv = (long) (x % 1_000) * 100L + (x % 99);
            final Acc acc = map.computeIfAbsent(sk, ignored -> new Acc());
            if (!Double.isNaN(dv)) {
                if (Double.isNaN(acc.minDv) || Double.compare(dv, acc.minDv) < 0) {
                    acc.minDv = dv;
                }
            }
            if (decv > acc.maxDec) {
                acc.maxDec = decv;
            }
            acc.sumLv += x % 50;
        }
        final List<Map.Entry<String, Acc>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> {
            final double da = a.getValue().minDv;
            final double db = b.getValue().minDv;
            final boolean na = Double.isNaN(da);
            final boolean nb = Double.isNaN(db);
            if (na != nb) {
                return na ? 1 : -1;
            }
            if (!na) {
                final int cmp = Double.compare(db, da);
                if (cmp != 0) {
                    return cmp;
                }
            }
            final int cmpDec = Long.compare(b.getValue().maxDec, a.getValue().maxDec);
            if (cmpDec != 0) {
                return cmpDec;
            }
            return compareNullableStr(a.getKey(), b.getKey(), true, true);
        });
        final StringSink sink = new StringSink();
        sink.put("sk\tmd\tmdec\ts\n");
        for (int i = 0; i < 15; i++) {
            final Map.Entry<String, Acc> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            final Acc acc = e.getValue();
            sink.put('\t');
            if (Double.isNaN(acc.minDv)) {
                sink.put("null");
            } else {
                sink.put(acc.minDv);
            }
            sink.put('\t').put(acc.maxDec).put(".00\t").put(acc.sumLv).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTopNSymAllAsc() {
        final Map<String, long[]> map = computeTopNSym();
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> compareNullableStr(a.getKey(), b.getKey(), true, true));
        final StringSink sink = new StringSink();
        sink.put("sym\ts\n");
        for (Map.Entry<String, long[]> e : rows) {
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            sink.put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTopNSymByKeyDescNullsFirst(int limit) {
        final Map<String, long[]> map = computeTopNSym();
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> compareNullableStr(a.getKey(), b.getKey(), false, true));
        final StringSink sink = new StringSink();
        sink.put("sym\tc\ts\n");
        for (int i = 0; i < limit; i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTopNSymBySumDesc(int limit) {
        final Map<String, long[]> map = computeTopNSym();
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> {
            final int cmp = Long.compare(b.getValue()[1], a.getValue()[1]);
            return cmp != 0 ? cmp : compareNullableStr(a.getKey(), b.getKey(), true, false);
        });
        final StringSink sink = new StringSink();
        sink.put("sym\tc\ts\n");
        for (int i = 0; i < limit; i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static Map<String, long[]> computeTopNSym() {
        final Map<String, long[]> map = new HashMap<>();
        for (int x = 1; x <= 20_000; x++) {
            final String sym = x % 29 == 0 ? null : "sym_" + (x % 500);
            final long[] st = map.computeIfAbsent(sym, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 50;
        }
        return map;
    }

    private static List<Map.Entry<String, long[]>> computeTopNVkSorted(boolean isSumDesc, boolean isVkAsc) {
        final Map<String, long[]> map = new HashMap<>();
        for (int x = 1; x <= 20_000; x++) {
            final String vk = x % 25 == 0 ? null : "vkey_" + (x % 4_000);
            final long[] st = map.computeIfAbsent(vk, ignored -> new long[2]);
            st[0]++;
            st[1] += x % 50;
        }
        final List<Map.Entry<String, long[]>> rows = new ArrayList<>(map.entrySet());
        rows.sort((a, b) -> {
            final int cmp = isSumDesc
                    ? Long.compare(b.getValue()[1], a.getValue()[1])
                    : Long.compare(a.getValue()[1], b.getValue()[1]);
            if (cmp != 0) {
                return cmp;
            }
            return compareNullableStr(a.getKey(), b.getKey(), isVkAsc, isVkAsc);
        });
        return rows;
    }

    private static String expectedTopNVk(boolean isSumDesc, boolean isVkAsc, boolean includeCount, int lo, int hi, boolean isReorderedWithS100) {
        final List<Map.Entry<String, long[]>> rows = computeTopNVkSorted(isSumDesc, isVkAsc);
        final StringSink sink = new StringSink();
        if (isReorderedWithS100) {
            sink.put("s\tvk\ts100\n");
        } else {
            sink.put(includeCount ? "vk\tc\ts\n" : "vk\ts\n");
        }
        for (int i = lo; i < Math.min(hi, rows.size()); i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            final long s = e.getValue()[1];
            if (isReorderedWithS100) {
                sink.put(s).put('\t');
                if (e.getKey() != null) {
                    sink.put(e.getKey());
                }
                sink.put('\t').put(s + 100L).put('\n');
            } else {
                if (e.getKey() != null) {
                    sink.put(e.getKey());
                }
                if (includeCount) {
                    sink.put('\t').put(e.getValue()[0]);
                }
                sink.put('\t').put(s).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedTopNVkLast5() {
        final List<Map.Entry<String, long[]>> rows = computeTopNVkSorted(true, true);
        final StringSink sink = new StringSink();
        sink.put("vk\ts\n");
        for (int i = rows.size() - 5; i < rows.size(); i++) {
            final Map.Entry<String, long[]> e = rows.get(i);
            if (e.getKey() != null) {
                sink.put(e.getKey());
            }
            sink.put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static String formatBinary(@Nullable BinarySequence bin, StringSink sink) {
        if (bin == null) {
            return "";
        }
        sink.clear();
        Chars.toSink(bin, sink);
        return sink.toString();
    }

    private static String lpadZeros(int value, int width) {
        final String s = String.valueOf(value);
        if (s.length() >= width) {
            return s;
        }
        return "0".repeat(width - s.length()) + s;
    }

    private static String runBatchSql(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                printCursor(cursor, factory.getMetadata(), sink);
            }
            return sink.toString();
        } finally {
            ctx.setQueryEngine(prev);
        }
    }
}
