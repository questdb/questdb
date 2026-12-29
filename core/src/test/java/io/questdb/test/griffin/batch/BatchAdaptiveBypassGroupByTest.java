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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * End-to-end tests for adaptive pre-aggregation bypass, compact fixed-width arg rows,
 * key-only distinct bypass, and SIMD direct-count fused Top-N across ClickBench GROUP BY shapes.
 */
public class BatchAdaptiveBypassGroupByTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testAdaptiveBypassTriggersOnHighCardinalityAndStaysLocalOnLowCardinality() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("adaptive-bypass", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // Build 400,000 rows:
            // - Top 12 hot keys get strictly distinct counts (50, 49, ..., 39) so ORDER BY c DESC LIMIT 10
            //   has a unique deterministic answer with zero tie ambiguity across LEGACY and BATCH.
            // - Remaining ~399,400 rows carry near-unique keys plus explicit NULLs across all key types.
            db.execute("""
                    CREATE TABLE hits_bypass AS (
                        SELECT
                            CASE
                                WHEN x <= 534 THEN (
                                    CASE
                                        WHEN x <= 50 THEN 1L
                                        WHEN x <= 99 THEN 2L
                                        WHEN x <= 147 THEN 3L
                                        WHEN x <= 194 THEN 4L
                                        WHEN x <= 240 THEN 5L
                                        WHEN x <= 285 THEN 6L
                                        WHEN x <= 329 THEN 7L
                                        WHEN x <= 372 THEN 8L
                                        WHEN x <= 414 THEN 9L
                                        WHEN x <= 455 THEN 10L
                                        WHEN x <= 495 THEN 11L
                                        ELSE 12L
                                    END
                                )
                                WHEN x % 997 = 0 THEN NULL::LONG
                                ELSE x * 1_000_003L
                            END watch_id,
                            CASE
                                WHEN x <= 534 THEN (
                                    CASE
                                        WHEN x <= 50 THEN 101::IPv4
                                        WHEN x <= 99 THEN 102::IPv4
                                        WHEN x <= 147 THEN 103::IPv4
                                        WHEN x <= 194 THEN 104::IPv4
                                        WHEN x <= 240 THEN 105::IPv4
                                        WHEN x <= 285 THEN 106::IPv4
                                        WHEN x <= 329 THEN 107::IPv4
                                        WHEN x <= 372 THEN 108::IPv4
                                        WHEN x <= 414 THEN 109::IPv4
                                        WHEN x <= 455 THEN 110::IPv4
                                        WHEN x <= 495 THEN 111::IPv4
                                        ELSE 112::IPv4
                                    END
                                )
                                WHEN x % 1_009 = 0 THEN NULL::IPv4
                                ELSE ((x % 350_000) + 1_000)::INT::IPv4
                            END client_ip,
                            CASE
                                WHEN x <= 534 THEN (
                                    CASE
                                        WHEN x <= 50 THEN 1_001L
                                        WHEN x <= 99 THEN 1_002L
                                        WHEN x <= 147 THEN 1_003L
                                        WHEN x <= 194 THEN 1_004L
                                        WHEN x <= 240 THEN 1_005L
                                        WHEN x <= 285 THEN 1_006L
                                        WHEN x <= 329 THEN 1_007L
                                        WHEN x <= 372 THEN 1_008L
                                        WHEN x <= 414 THEN 1_009L
                                        WHEN x <= 455 THEN 1_010L
                                        WHEN x <= 495 THEN 1_011L
                                        ELSE 1_012L
                                    END
                                )
                                WHEN x % 1_013 = 0 THEN NULL::LONG
                                ELSE ((x % 300_000) + 10_000L)
                            END user_id,
                            CASE
                                WHEN x <= 534 THEN 1::SHORT
                                ELSE (x % 200)::SHORT
                            END search_engine_id,
                            (x % 2)::BYTE is_refresh,
                            ((x % 1_920) + 320)::SHORT resolution_width,
                            CASE WHEN x <= 534 THEN 0 ELSE (x % 32)::INT END low_k,
                            CASE
                                WHEN x <= 534 THEN ('hot_' || (
                                    CASE
                                        WHEN x <= 50 THEN 1
                                        WHEN x <= 99 THEN 2
                                        WHEN x <= 147 THEN 3
                                        WHEN x <= 194 THEN 4
                                        WHEN x <= 240 THEN 5
                                        WHEN x <= 285 THEN 6
                                        WHEN x <= 329 THEN 7
                                        WHEN x <= 372 THEN 8
                                        WHEN x <= 414 THEN 9
                                        WHEN x <= 455 THEN 10
                                        WHEN x <= 495 THEN 11
                                        ELSE 12
                                    END
                                ))::VARCHAR
                                WHEN x % 1_019 = 0 THEN NULL::VARCHAR
                                WHEN x % 1_021 = 0 THEN ''::VARCHAR
                                ELSE ('key_long_varchar_' || x)::VARCHAR
                            END vc_high,
                            CASE
                                WHEN x % 17 = 0 THEN NULL::VARCHAR
                                ELSE ('low_' || (x % 16))::VARCHAR
                            END vc_low,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String[] highCardQueries = {
                    // Q33: Pair (LONG, IPv4) 32B packed8 arg rows + SIMD direct-count FusedTopN
                    "SELECT watch_id, client_ip, count() c, sum(is_refresh) sr, avg(resolution_width) ar "
                            + "FROM hits_bypass GROUP BY watch_id, client_ip ORDER BY c DESC LIMIT 10",
                    // Q33 with OFFSET + LIMIT
                    "SELECT watch_id, client_ip, count() c, sum(is_refresh) sr, avg(resolution_width) ar "
                            + "FROM hits_bypass GROUP BY watch_id, client_ip ORDER BY c DESC LIMIT 2, 10",
                    // Q05: Word64 0-agg count_distinct (add_keys_only bypass)
                    "SELECT count_distinct(user_id) FROM hits_bypass",
                    // Q16: Word64 sole COUNT(*) + SIMD direct-count FusedTopN (state_stride == 8)
                    "SELECT user_id, count() c FROM hits_bypass GROUP BY user_id ORDER BY c DESC LIMIT 10",
                    // Q31: Word64 (SHORT, IPv4) 16B packed8 arg rows + SIMD direct-count FusedTopN
                    "SELECT search_engine_id, client_ip, count() c, sum(is_refresh) sr, avg(resolution_width) ar "
                            + "FROM hits_bypass GROUP BY search_engine_id, client_ip ORDER BY c DESC LIMIT 10",
                    // Q36: Word32 (IPv4) sole COUNT(*) + SIMD direct-count FusedTopN (state_stride == 8)
                    "SELECT client_ip, count() c FROM hits_bypass GROUP BY client_ip ORDER BY c DESC LIMIT 10",
                    // Multi-key variable-width VARCHAR + INT high-cardinality bypass
                    "SELECT vc_high, low_k, count() c, sum(resolution_width) s "
                            + "FROM hits_bypass GROUP BY vc_high, low_k ORDER BY c DESC LIMIT 10",
                    // Full group count & aggregate sum across all bypassed partitions (non-TopN)
                    "SELECT count() gs, sum(c) total_rows, sum(sr) total_ref FROM ("
                            + "SELECT watch_id, client_ip, count() c, sum(is_refresh) sr "
                            + "FROM hits_bypass GROUP BY watch_id, client_ip)"
            };

            final String[] lowCardQueries = {
                    // Low-cardinality fixed-width: must stay in local hash tables (0 bypassed rows)
                    "SELECT low_k, count() c, sum(resolution_width) s, avg(resolution_width) a, "
                            + "min(is_refresh) mn, max(is_refresh) mx "
                            + "FROM hits_bypass GROUP BY low_k ORDER BY low_k",
                    // Low-cardinality VARCHAR with NULLs: must stay in local hash tables (0 bypassed rows)
                    "SELECT vc_low, count() c, sum(resolution_width) s FROM hits_bypass GROUP BY vc_low ORDER BY vc_low",
                    // Empty input: 0 bypassed rows
                    "SELECT watch_id, client_ip, count() c, sum(is_refresh) sr, avg(resolution_width) ar "
                            + "FROM hits_bypass WHERE 1 = 0 GROUP BY watch_id, client_ip ORDER BY c DESC LIMIT 10",
                    // All-NULL watch_id subset: low cardinality, 0 bypassed rows
                    "SELECT watch_id, count() c, sum(is_refresh) sr FROM hits_bypass WHERE watch_id IS NULL GROUP BY watch_id"
            };

            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                parallelCtx.setQueryEngine(QueryEngine.BATCH);
                serialCtx.setQueryEngine(QueryEngine.BATCH);

                for (String sql : highCardQueries) {
                    final String expected = rows(compiler, ctx, QueryEngine.LEGACY, sql);
                    final AtomicLong bypassed = new AtomicLong();
                    db.getBatchTestHooks().setGroupBypassObserver(bypassed::addAndGet);
                    try {
                        assertToTopAndReuse(compiler, parallelCtx, sql, expected);
                    } finally {
                        db.getBatchTestHooks().setGroupBypassObserver(null);
                    }
                    Assert.assertTrue("expected adaptive bypass to trigger on parallel high-card query: " + sql, bypassed.get() > 0);
                    assertToTopAndReuse(compiler, serialCtx, sql, expected);
                }

                for (String sql : lowCardQueries) {
                    final String expected = rows(compiler, ctx, QueryEngine.LEGACY, sql);
                    final AtomicLong bypassed = new AtomicLong();
                    db.getBatchTestHooks().setGroupBypassObserver(bypassed::addAndGet);
                    try {
                        assertToTopAndReuse(compiler, parallelCtx, sql, expected);
                    } finally {
                        db.getBatchTestHooks().setGroupBypassObserver(null);
                    }
                    Assert.assertEquals("low-cardinality query must stay in local table without bypass: " + sql, 0L, bypassed.get());
                    assertToTopAndReuse(compiler, serialCtx, sql, expected);
                }

                // Direct-count FusedTopN ASC order parity (unique smallest counts: 1, 2, 3, 4, 5).
                db.execute("""
                        CREATE TABLE asc_topn AS (
                            SELECT
                                CASE
                                    WHEN x = 1 THEN 1L
                                    WHEN x <= 3 THEN 2L
                                    WHEN x <= 6 THEN 3L
                                    WHEN x <= 10 THEN 4L
                                    WHEN x <= 15 THEN 5L
                                    ELSE ((x % 2_000) + 100L)
                                END k,
                                (x % 7)::BYTE b,
                                (x % 100)::SHORT s,
                                timestamp_sequence('2024-01-01', 1_000L) ts
                            FROM long_sequence(100_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
                final String[] ascQueries = {
                        "SELECT k, count() c FROM asc_topn GROUP BY k ORDER BY c ASC LIMIT 5",
                        "SELECT k, count() c, sum(b) sb, avg(s) avs FROM asc_topn GROUP BY k ORDER BY c ASC LIMIT 5"
                };
                for (String sql : ascQueries) {
                    final String expected = rows(compiler, ctx, QueryEngine.LEGACY, sql);
                    assertToTopAndReuse(compiler, parallelCtx, sql, expected);
                    assertToTopAndReuse(compiler, serialCtx, sql, expected);
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testAdaptiveBypassTightMemoryLimit() throws Exception {
        // 24 MiB query memory limit (where LEGACY OOMs on 250K-group Q33): BATCH succeeds via
        // 32B compact Pair arg rows, direct key-only bypass, and streaming FusedTopN.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 24L * 1024 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("adaptive-bypass-mem", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE tight_q33 AS (
                        SELECT
                            CASE WHEN x <= 50 THEN 1L WHEN x <= 90 THEN 2L ELSE x * 1_000_003L END watch_id,
                            CASE WHEN x <= 50 THEN 10::IPv4 WHEN x <= 90 THEN 20::IPv4 ELSE ((x % 200_000) + 1)::INT::IPv4 END client_ip,
                            (x % 2)::BYTE is_refresh,
                            ((x % 1_000) + 100)::SHORT res_w,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(250_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String q33 = "SELECT watch_id, client_ip, count() c, sum(is_refresh) sr, avg(res_w) ar "
                    + "FROM tight_q33 GROUP BY watch_id, client_ip ORDER BY c DESC LIMIT 2";
            final String q05 = "SELECT count_distinct(watch_id) FROM tight_q33";
            final String q16 = "SELECT watch_id, count() c FROM tight_q33 GROUP BY watch_id ORDER BY c DESC LIMIT 2";

            // Independent exact expectations derived from the generator formula above.
            final String expectedQ33 = """
                    watch_id\tclient_ip\tc\tsr\tar
                    1\t0.0.0.10\t50\t25\t125.5
                    2\t0.0.0.20\t40\t20\t170.5
                    """;
            final String expectedQ05 = """
                    count_distinct
                    249912
                    """;
            final String expectedQ16 = """
                    watch_id\tc
                    1\t50
                    2\t40
                    """;

            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                parallelCtx.setQueryEngine(QueryEngine.BATCH);
                serialCtx.setQueryEngine(QueryEngine.BATCH);

                assertToTopAndReuse(compiler, parallelCtx, q33, expectedQ33);
                assertToTopAndReuse(compiler, serialCtx, q33, expectedQ33);
                assertToTopAndReuse(compiler, parallelCtx, q05, expectedQ05);
                assertToTopAndReuse(compiler, parallelCtx, q16, expectedQ16);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testAdaptiveBypassOomRecoveryBelowMinimumMemoryLimit() throws Exception {
        // Under a 2 MiB limit, 250K-group Q33 must fail cleanly with OOM and zero leaked bytes,
        // leaving the engine and context healthy for subsequent low-cardinality queries.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("adaptive-bypass-oom", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE oom_q33 AS (
                        SELECT
                            CASE WHEN x <= 50 THEN 1L WHEN x <= 90 THEN 2L ELSE x * 1_000_003L END watch_id,
                            CASE WHEN x <= 50 THEN 10::IPv4 WHEN x <= 90 THEN 20::IPv4 ELSE ((x % 200_000) + 1)::INT::IPv4 END client_ip,
                            (x % 2)::BYTE is_refresh,
                            ((x % 1_000) + 100)::SHORT res_w,
                            (x % 16)::INT low_k,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(250_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String q33 = "SELECT watch_id, client_ip, count() c, sum(is_refresh) sr, avg(res_w) ar "
                    + "FROM oom_q33 GROUP BY watch_id, client_ip ORDER BY c DESC LIMIT 2";
            final String small = "SELECT low_k, count() c, sum(res_w) s FROM oom_q33 GROUP BY low_k ORDER BY low_k";
            final String expectedSmall = rows(compiler, ctx, QueryEngine.LEGACY, small);

            ctx.setQueryEngine(QueryEngine.BATCH);
            final CairoException err = Assert.assertThrows(
                    CairoException.class,
                    () -> rows(compiler, ctx, QueryEngine.BATCH, q33)
            );
            Assert.assertTrue("expected out of memory, got: " + err.getMessage(), err.isOutOfMemory());
            assertZeroTrackedMemory(ctx);

            TestUtils.assertEquals(expectedSmall, rows(compiler, ctx, QueryEngine.BATCH, small));
            assertZeroTrackedMemory(ctx);
        }, configuration, LOG));
    }

    private static void assertToTopAndReuse(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expected
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                final StringSink pass1 = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                TestUtils.assertEquals("pass 1: " + sql, expected, pass1);

                cursor.toTop();
                final StringSink pass2 = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                TestUtils.assertEquals("toTop pass 2: " + sql, expected, pass2);
            }
            assertZeroTrackedMemory(ctx);

            TestUtils.assertEquals("re-execution: " + sql, expected, rows(factory, ctx));
            assertZeroTrackedMemory(ctx);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext ctx) {
        final MemoryTracker tracker = ctx.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("expected zero leaked tracked bytes", 0L, tracker.getUsed());
        }
    }

    private static String rows(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            QueryEngine engine,
            String sql
    ) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            return rows(factory, ctx);
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }
}
