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
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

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
                final String[] queries = {
                        "SELECT count(*) g, sum(c) rows, sum(s) total, min(mn) lo, max(mx) hi FROM ("
                                + "SELECT lk, count(*) c, sum(v) s, min(v) mn, max(v) mx FROM t_split GROUP BY lk)",
                        "SELECT count(*) g, sum(c) rows, sum(s) total FROM ("
                                + "SELECT ik, sk, count(*) c, sum(v) s FROM t_split GROUP BY ik, sk)",
                        "SELECT count(*) g, sum(c) rows, sum(s) total FROM ("
                                + "SELECT vk, count(*) c, sum(v) s FROM t_split GROUP BY vk)",
                        "SELECT lk, ik, sum(v) s FROM t_split GROUP BY lk, ik ORDER BY s DESC, lk ASC NULLS FIRST, ik ASC NULLS FIRST LIMIT 15"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : queries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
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
                final String[] queries = {
                        // Dense ordered unique build (Places)
                        "SELECT count(*) c, sum(p.pv + d.bv1) s FROM j_probe p JOIN j_dense d ON p.dense_k = d.k",
                        // Sparse ordered build with repeats + heavy key (Ranks)
                        "SELECT count(*) c, sum(p.pv) sp, sum(r.bv) sb FROM j_probe p JOIN j_sparse_rep r ON p.sparse_k = r.k",
                        // Hashed VARCHAR build with repeats + multi-value columns
                        "SELECT count(*) c, sum(p.pv + h.bv1 + h.bv2) s FROM j_probe p JOIN j_hash_rep h ON p.str_k = h.k",
                        // Semi-join / anti-join & non-equi inequality extremes
                        "SELECT count(*) c, sum(p.pv) s FROM j_probe p LEFT JOIN j_dense d ON p.dense_k = d.k AND d.bv1 > 30_000",
                        "SELECT count(*) c FROM j_dense a JOIN j_dense b ON a.k = b.k AND a.bv1 <> b.bv1 + 1"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : queries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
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
                final String[] fusedQueries = {
                        // Selective filter + GroupBy (exercises StageFew + lasting guard)
                        "SELECT k, count(*) c, sum(v) s FROM t_push WHERE id % 20 = 0 GROUP BY k ORDER BY k LIMIT 20",
                        // Filter + Project + GroupBy on VARCHAR + SYMBOL
                        "SELECT vc, sym, count(*) c, sum(v + 3) s, first(id) f, last(id) l "
                                + "FROM t_push WHERE id % 5 = 0 GROUP BY vc, sym ORDER BY s DESC, vc ASC NULLS FIRST, sym ASC LIMIT 15",
                        // JoinProbe + Filter + Project + GroupBy
                        "SELECT p.k, count(*) c, sum(p.v + d.w) s "
                                + "FROM t_push p JOIN t_dim d ON p.k = d.k WHERE p.v < 50 GROUP BY p.k ORDER BY p.k LIMIT 20",
                        // All-filtered batch (0 rows survive filter)
                        "SELECT k, sum(v) s FROM t_push WHERE id < 0 GROUP BY k ORDER BY k",
                        // Empty table
                        "SELECT k, count(*) c, sum(v) s FROM t_empty WHERE v > 0 GROUP BY k ORDER BY k"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : fusedQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);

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
                final String explain = runSql(compiler, context, QueryEngine.BATCH,
                        "EXPLAIN SELECT k, sum(v + 1) FROM t_push WHERE id % 4 = 0 GROUP BY k");
                TestUtils.assertContains(explain, "filter:");
                TestUtils.assertContains(explain, "Group By");

                // 4) Clean fallbacks: count-only, RowCount, CountDistinctSymbol, StreamGroupBy, GROUPING SETS.
                final String[] fallbackQueries = {
                        "SELECT count(*) FROM t_push WHERE id % 3 = 0",
                        "SELECT count_distinct(sym) FROM t_push WHERE id % 3 = 0",
                        "SELECT count(*) FROM (SELECT k FROM t_push WHERE id % 3 = 0 GROUP BY k)",
                        "SELECT ts, sum(v) FROM t_push WHERE id % 3 = 0 GROUP BY ts ORDER BY ts LIMIT 10",
                        "SELECT k, sym, sum(v) s FROM t_push WHERE id < 2_000 GROUP BY GROUPING SETS ((k), (sym)) "
                                + "ORDER BY k ASC NULLS FIRST, sym ASC NULLS FIRST LIMIT 20"
                };
                for (String sql : fallbackQueries) {
                    final String expected = runSql(compiler, context, QueryEngine.LEGACY, sql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertToTopAndReexecute(compiler, context, sql, expected);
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
                        .returns(runSql(compiler, context, QueryEngine.LEGACY,
                                "SELECT k, sum(v) s FROM t_push WHERE id <= 10 GROUP BY k ORDER BY k"));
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
                    final String batchOut = runSql(compiler, ctx, QueryEngine.BATCH, rndSymSql);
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
                //    both parallel and serial GROUP BY (with and without filter) must match LEGACY exactly.
                final String[] caseSymQueries = {
                        "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c, sum(v) sv "
                                + "FROM t_sym WHERE id > 0 GROUP BY s ORDER BY s ASC NULLS FIRST",
                        "SELECT s, count(*) c, sum(v) sv FROM ("
                                + "SELECT CASE WHEN id % 3 = 0 THEN sym ELSE NULL END s, id, v FROM t_sym"
                                + ") WHERE id > 10 GROUP BY s ORDER BY s ASC NULLS FIRST",
                        "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c, sum(v) sv "
                                + "FROM t_sym GROUP BY s ORDER BY s ASC NULLS FIRST LIMIT 12",
                        "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c "
                                + "FROM t_sym GROUP BY s ORDER BY c DESC, s ASC NULLS FIRST LIMIT 10",
                        "SELECT count(*) g, sum(c) total FROM ("
                                + "SELECT CASE WHEN id % 2 = 0 THEN sym ELSE NULL END s, count(*) c FROM t_sym GROUP BY s)"
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : caseSymQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReexecute(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }

                // 3) Special metadata types normalized by NativeColumns.valueType: REGCLASS and REGPROCEDURE.
                final String[] specialTypeQueries = {
                        "SELECT rc, count(*) c, sum(v) sv FROM ("
                                + "SELECT CASE WHEN x % 2 = 0 THEN 'pg_class'::REGCLASS ELSE 'pg_namespace'::REGCLASS END rc, x::LONG v "
                                + "FROM long_sequence(5_000)"
                                + ") WHERE v > 10 GROUP BY rc ORDER BY rc",
                        "SELECT rp, count(*) c, sum(v) sv FROM ("
                                + "SELECT CASE WHEN x % 2 = 0 THEN 'abc'::REGPROCEDURE ELSE 'def'::REGPROCEDURE END rp, x::LONG v "
                                + "FROM long_sequence(5_000)"
                                + ") WHERE v > 10 GROUP BY rp ORDER BY rp",
                        "SELECT rc, rp, count(*) c, sum(v) sv FROM ("
                                + "SELECT CASE WHEN x % 2 = 0 THEN 'pg_class'::REGCLASS ELSE 'pg_namespace'::REGCLASS END rc, "
                                + "CASE WHEN x % 3 = 0 THEN 'abc'::REGPROCEDURE ELSE 'def'::REGPROCEDURE END rp, x::LONG v "
                                + "FROM long_sequence(5_000)"
                                + ") WHERE v > 10 GROUP BY rc, rp ORDER BY rc, rp"
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : specialTypeQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);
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
                // Also verify join-key GROUP BY (BuildRowNumbers fallback) matches LEGACY exactly.
                final String m2mKeySql = "SELECT p.k, count(*) c, sum(p.pv + b.bv) s "
                        + "FROM t_m2m_probe p JOIN t_m2m_build b ON p.k = b.k "
                        + "WHERE p.id > 0 GROUP BY p.k ORDER BY p.k LIMIT 25";
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    final String expectedFused = runSql(compiler, ctx, QueryEngine.LEGACY, m2mFusedSql);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    engine.getBatchTestHooks().setGroupPushFusionDeclined(false);
                    assertToTopAndReexecute(compiler, ctx, m2mFusedSql, expectedFused);
                    final long[] ev = runAndReadNativeRunMetrics(compiler, ctx, m2mFusedSql);
                    Assert.assertTrue("expected NativeRun batches on expanding m2m join -> GroupPush: " + ev[0],
                            ev[0] > 0);
                    Assert.assertEquals("expected 0 intermediate outputs on expanding m2m join -> GroupPush",
                            0L, ev[1]);
                    assertZeroTrackedMemory(ctx);

                    final String expectedKey = runSql(compiler, ctx, QueryEngine.LEGACY, m2mKeySql);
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
                    final String actual = runSql(compiler, ctx, QueryEngine.BATCH, compactSql);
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

                final String[] topNQueries = {
                        // Multi-key ASC/DESC + NULLS FIRST/NULLS LAST + VARCHAR + ties
                        "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC NULLS LAST, vk ASC NULLS FIRST LIMIT 12",
                        "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s ASC NULLS FIRST, vk DESC NULLS LAST LIMIT 12",
                        // OFFSET + LIMIT (LIMIT 5, 15 -> skips first 5, emits 10 rows)
                        "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC, vk ASC LIMIT 5, 15",
                        // LIMIT 0 (must skip scanning and emit 0 rows)
                        "SELECT vk, count(*) c, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC LIMIT 0",
                        // STRING + DECIMAL + DOUBLE (NaN, -0.0, +/-Infinity)
                        "SELECT sk, min(dv) md, max(decv) mdec, sum(lv) s FROM t_topn GROUP BY sk "
                                + "ORDER BY md DESC NULLS LAST, mdec DESC NULLS LAST, sk ASC NULLS FIRST LIMIT 15",
                        // Static SYMBOL sort key + aggregate
                        "SELECT sym, count(*) c, sum(lv) s FROM t_topn GROUP BY sym ORDER BY sym DESC NULLS FIRST LIMIT 15",
                        "SELECT sym, count(*) c, sum(lv) s FROM t_topn GROUP BY sym ORDER BY s DESC, sym ASC NULLS LAST LIMIT 10",
                        // Pass-through reordering projection before & after SortPlan, plus computed projection after SortPlan
                        "SELECT s, vk, s + 100 AS s100 FROM (SELECT vk, sum(lv) s FROM t_topn GROUP BY vk) ORDER BY s DESC, vk ASC LIMIT 10",
                        // Empty and single-row tables
                        "SELECT vk, sum(lv) s FROM t_topn_empty GROUP BY vk ORDER BY s DESC LIMIT 10",
                        "SELECT vk, sum(lv) s FROM t_topn_one GROUP BY vk ORDER BY s DESC LIMIT 10",
                        "SELECT vk, sum(lv) s FROM t_topn_one GROUP BY vk ORDER BY s DESC LIMIT 1, 5"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : topNQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);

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
                final String fusedExplain = runSql(compiler, context, QueryEngine.BATCH, explainSql);
                TestUtils.assertContains(fusedExplain, "fuses partition merge into top-N");
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                final String unfusedExplain = runSql(compiler, context, QueryEngine.BATCH, explainSql);
                Assert.assertFalse("unfused plan must not report fused top-N: " + unfusedExplain,
                        unfusedExplain.contains("fuses partition merge into top-N"));
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Clean fallback cases (negative LIMIT, huge LIMIT > 65_536, GROUPING SETS)
                final String[] fallbackQueries = {
                        "SELECT vk, sum(lv) s FROM t_topn GROUP BY vk ORDER BY s DESC, vk ASC LIMIT -5",
                        "SELECT sym, sum(lv) s FROM t_topn GROUP BY sym ORDER BY sym ASC NULLS FIRST LIMIT 70000",
                        "SELECT sym, count(*) c FROM t_topn GROUP BY GROUPING SETS ((sym), ()) ORDER BY sym ASC NULLS FIRST LIMIT 10"
                };
                for (String sql : fallbackQueries) {
                    final String expected = runSql(compiler, context, QueryEngine.LEGACY, sql);
                    final String plan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
                    Assert.assertFalse("fallback query must not fuse top-N: " + plan,
                            plan.contains("fuses partition merge into top-N"));
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertToTopAndReexecute(compiler, context, sql, expected);
                    assertZeroTrackedMemory(context);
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
                final String unfusedOut = runSql(compiler, context, QueryEngine.BATCH, hiCardSql);

                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                final long[] fusedMem = measureMemory(engine.getBatchTestHooks(), compiler, context, hiCardSql);
                final String fusedOut = runSql(compiler, context, QueryEngine.BATCH, hiCardSql);

                Assert.assertEquals("fused and unfused high-cardinality Top-N must match", unfusedOut, fusedOut);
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

                final String[] outerQueries = {
                        // Multi-agg count/sum/min/max/avg over inner GROUP BY
                        "SELECT count(*) g, sum(c) total_rows, sum(s) total_sum, min(s) min_s, max(s) max_s, avg(c) avg_c "
                                + "FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer GROUP BY vk)",
                        // Empty table (must return 1 row with count=0, sum/min/max/avg=NULL)
                        "SELECT count(*) g, sum(c) total_rows, min(s) min_s, max(s) max_s, avg(s) avg_s "
                                + "FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer_empty GROUP BY vk)",
                        // All-NULL inner aggregate column
                        "SELECT count(*) g, count(s) non_null_s, sum(s) sum_s, min(s) min_s, max(s) max_s "
                                + "FROM (SELECT vk, sum(all_null) s FROM t_outer GROUP BY vk)",
                        // MIN/MAX on VARCHAR key and static SYMBOL key (verifies text copy before partition destroy!)
                        "SELECT count(*) g, min(vk) min_vk, max(vk) max_vk, min(sym) min_sym, max(sym) max_sym "
                                + "FROM (SELECT vk, sym, count(*) c FROM t_outer GROUP BY vk, sym)",
                        // Pass-through projection between inner GROUP BY and outer unkeyed agg
                        "SELECT count(*) g, sum(s2) ts, min(c2) mc FROM ("
                                + "SELECT s AS s2, c AS c2 FROM (SELECT vk, count(*) c, sum(lv) s FROM t_outer GROUP BY vk))"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : outerQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);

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
                final String fusedExplain = runSql(compiler, context, QueryEngine.BATCH, explainSql);
                TestUtils.assertContains(fusedExplain, "fuses partition merge into outer aggregate");
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                final String unfusedExplain = runSql(compiler, context, QueryEngine.BATCH, explainSql);
                Assert.assertFalse("unfused plan must not report fused outer aggregate: " + unfusedExplain,
                        unfusedExplain.contains("fuses partition merge into outer aggregate"));
                engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);

                // Clean fallbacks: keyed outer agg, FILTER on outer agg, computed expr inside outer agg.
                final String[] fallbackQueries = {
                        "SELECT c, count(*) g FROM (SELECT vk, count(*) c FROM t_outer GROUP BY vk) GROUP BY c ORDER BY c LIMIT 10",
                        "SELECT count(*) FILTER (WHERE c > 2) FROM (SELECT vk, count(*) c FROM t_outer GROUP BY vk)",
                        "SELECT sum(c + 1) FROM (SELECT vk, count(*) c FROM t_outer GROUP BY vk)"
                };
                for (String sql : fallbackQueries) {
                    final String expected = runSql(compiler, context, QueryEngine.LEGACY, sql);
                    final String plan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
                    Assert.assertFalse("fallback outer query must not fuse: " + plan,
                            plan.contains("fuses partition merge into outer aggregate"));
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertToTopAndReexecute(compiler, context, sql, expected);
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
                    final String unfusedOuterOut = runSql(compiler, context, QueryEngine.BATCH, hiOuterSql);

                    engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                    final long[] fusedOuterMem = measureMemory(engine.getBatchTestHooks(), compiler, context, hiOuterSql);
                    final String fusedOuterOut = runSql(compiler, context, QueryEngine.BATCH, hiOuterSql);

                    Assert.assertEquals(unfusedOuterOut, fusedOuterOut);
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

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                final String[] extendedQueries = {
                        // Empty string '' vs NULL in VARCHAR and STRING sort keys
                        "SELECT vk, count(*) c, sum(lv) s FROM t_ext GROUP BY vk ORDER BY vk ASC NULLS FIRST LIMIT 12",
                        "SELECT vk, count(*) c, sum(lv) s FROM t_ext GROUP BY vk ORDER BY vk DESC NULLS LAST LIMIT 12",
                        "SELECT sk, count(*) c, sum(lv) s FROM t_ext GROUP BY sk ORDER BY sk ASC NULLS LAST LIMIT 12",
                        // LONG256, UUID, DECIMAL256 sort keys + payloads
                        "SELECT l256, count(*) c, sum(lv) s FROM t_ext GROUP BY l256 ORDER BY l256 DESC NULLS FIRST LIMIT 15",
                        "SELECT uid, count(*) c, sum(lv) s FROM t_ext GROUP BY uid ORDER BY uid ASC NULLS LAST LIMIT 15",
                        "SELECT k, sum(dec256) sd, min(dec256) mnd FROM t_ext GROUP BY k ORDER BY sd DESC NULLS LAST, k ASC LIMIT 15",
                        // BINARY, DOUBLE[], DOUBLE[][] keys and array aggregate payloads copied cleanly before partition destruction
                        "SELECT id, binv, arr1, arr2, sum(lv) s FROM t_ext GROUP BY id, binv, arr1, arr2 "
                                + "ORDER BY s DESC, id ASC LIMIT 15",
                        "SELECT k, array_elem_sum(arr1) s1, array_elem_sum(arr2) s2, sum(lv) s FROM t_ext GROUP BY k "
                                + "ORDER BY s DESC, k ASC LIMIT 15",
                        // OFFSET >= total_groups -> 0 rows
                        "SELECT k, sum(lv) s FROM t_ext GROUP BY k ORDER BY s DESC, k ASC LIMIT 10_000, 10_020",
                        // Multi-batch Top-N (LIMIT 1_500 > BATCH_ROW_COUNT = 1_024)
                        "SELECT k, sum(lv) s FROM t_ext GROUP BY k ORDER BY s DESC, k ASC LIMIT 1_500",
                        // SELECT DISTINCT ... ORDER BY ... LIMIT
                        "SELECT DISTINCT vk FROM t_ext ORDER BY vk ASC NULLS FIRST LIMIT 20",
                        "SELECT DISTINCT uid FROM t_ext ORDER BY uid DESC NULLS LAST LIMIT 20"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : extendedQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);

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
                final String distinctExplain = runSql(compiler, context, QueryEngine.BATCH,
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
                // remains in the inner grouping keys and match LEGACY/unfused BATCH on all forms.
                final String[] nullKeyQueries = {
                        "SELECT count(*) g, sum(k) sk FROM (SELECT NULL AS n, k, sum(lv) s FROM t_ext GROUP BY NULL, k)",
                        "SELECT count(*) g, count(n) cn, sum(k) sk FROM (SELECT NULL AS n, k, sum(lv) s FROM t_ext GROUP BY NULL, k)",
                        "SELECT count(*) g, count(n) cn FROM (SELECT NULL AS n, sum(lv) s FROM t_ext GROUP BY NULL)",
                        "SELECT NULL AS n, k, sum(lv) s FROM t_ext GROUP BY NULL, k ORDER BY s DESC, k ASC LIMIT 5",
                        "SELECT NULL AS n, sum(lv) s FROM t_ext GROUP BY NULL ORDER BY s DESC LIMIT 5"
                };
                for (int i = 1; i < nullKeyQueries.length; i++) {
                    final String sql = nullKeyQueries[i];
                    final String plan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
                    Assert.assertFalse("GROUP BY NULL must not fuse top-N: " + plan,
                            plan.contains("fuses partition merge into top-N"));
                    Assert.assertFalse("GROUP BY NULL must not fuse outer aggregate: " + plan,
                            plan.contains("fuses partition merge into outer aggregate"));
                }
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : nullKeyQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);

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
                final String[] inlineTextQueries = {
                        "SELECT vk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY vk ORDER BY vk ASC NULLS FIRST LIMIT 25",
                        "SELECT vk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY vk ORDER BY s DESC, vk DESC NULLS LAST LIMIT 25",
                        "SELECT sk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY sk ORDER BY sk ASC NULLS LAST LIMIT 25",
                        "SELECT sk, count(*) c, sum(lv) s FROM t_inline_text GROUP BY sk ORDER BY s DESC, sk ASC NULLS FIRST LIMIT 25",
                        "SELECT count(*) g, min(vk) mn_vk, max(vk) mx_vk, sum(s) ts FROM ("
                                + "SELECT vk, sum(lv) s FROM t_inline_text GROUP BY vk)",
                        "SELECT count(*) g, min(sk) mn_sk, max(sk) mx_sk, sum(s) ts FROM ("
                                + "SELECT sk, sum(lv) s FROM t_inline_text GROUP BY sk)"
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : inlineTextQueries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);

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

                final String[] overflowQueries = {
                        // Fused Top-N sorting on overflowing inner sum(d) (single-table ConsumeWhole + parallel partitions)
                        "SELECT k, sum(d) s FROM t_dec_inner_ovf GROUP BY k ORDER BY s DESC LIMIT 5",
                        "SELECT k, sum(d) s FROM t_dec_inner_ovf_big GROUP BY k ORDER BY s DESC LIMIT 5",
                        // Fused Top-N carrying overflowing inner sum(d) in payload while sorting by k
                        "SELECT k, sum(d) s FROM t_dec_inner_ovf GROUP BY k ORDER BY k ASC LIMIT 5",
                        // Fused OuterAgg reading overflowing inner sum(d) (ConsumeWhole + parallel partitions)
                        "SELECT sum(s) total FROM (SELECT k, sum(d) s FROM t_dec_inner_ovf GROUP BY k)",
                        "SELECT sum(s) total FROM (SELECT k, sum(d) s FROM t_dec_inner_ovf_big GROUP BY k)",
                        // Fused OuterAgg where inner sum(d) succeeds but outer sum(s) overflows on read
                        "SELECT sum(s) total FROM (SELECT k, sum(d) s FROM t_dec_outer_ovf GROUP BY k)"
                };

                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (String sql : overflowQueries) {
                        final CairoException legacyErr = expectCairoError(compiler, ctx, QueryEngine.LEGACY, sql);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        final CairoException unfusedErr = expectCairoError(compiler, ctx, QueryEngine.BATCH, sql);
                        assertZeroTrackedMemory(ctx);

                        engine.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        final CairoException fusedErr = expectCairoError(compiler, ctx, QueryEngine.BATCH, sql);
                        assertZeroTrackedMemory(ctx);

                        Assert.assertFalse("fused CellError must not be critical for: " + sql, fusedErr.isCritical());
                        Assert.assertEquals("error message mismatch vs unfused for: " + sql,
                                unfusedErr.getFlyweightMessage().toString(), fusedErr.getFlyweightMessage().toString());
                        Assert.assertEquals("error position mismatch vs unfused for: " + sql,
                                unfusedErr.getPosition(), fusedErr.getPosition());
                        Assert.assertEquals("error message mismatch vs legacy for: " + sql,
                                legacyErr.getFlyweightMessage().toString(), fusedErr.getFlyweightMessage().toString());
                        Assert.assertEquals("error position mismatch vs legacy for: " + sql,
                                legacyErr.getPosition(), fusedErr.getPosition());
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

    private static CairoException expectCairoError(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            QueryEngine engine,
            String sql
    ) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                printCursor(cursor, factory.getMetadata(), sink);
            }
            Assert.fail("expected CairoException under " + engine + " for: " + sql);
            throw new AssertionError("unreachable");
        } catch (CairoException e) {
            return e;
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String runSql(SqlCompiler compiler, SqlExecutionContext ctx, QueryEngine engine, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(engine);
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
