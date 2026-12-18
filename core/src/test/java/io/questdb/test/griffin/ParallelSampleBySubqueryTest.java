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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestCloseCounterFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.ParallelGroupBySubqueryTest.ViewOnlySecurityContext;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelGroupBySubqueryTest.createOrdersTable;

public class ParallelSampleBySubqueryTest extends AbstractCairoTest {

    @Test
    public void testMultiWorkerSampleByInnerSubqueryPredicatesAndRlsHold() throws Exception {
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            assertMemoryLeak(() -> {
                final WorkerPool pool = new TestWorkerPool(4, mode);
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                try {
                    final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4);
                    ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                    try {
                        execute(
                                "CREATE TABLE fx_trades (" +
                                        "timestamp TIMESTAMP, ecn SYMBOL, symbol SYMBOL, side SYMBOL, " +
                                        "price DOUBLE, quantity DOUBLE, counterparty SYMBOL" +
                                        ") TIMESTAMP(timestamp) PARTITION BY DAY"
                        );
                        // 40 rows across 4 daily partitions:
                        // ecn = 'LMAX' has price = 50.0, counterparty = 'JPM' (never CITADEL or price > 100);
                        // ecn = 'EBS' has price = 250.0, counterparty = 'CITADEL'.
                        execute(
                                "INSERT INTO fx_trades " +
                                        "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 6 * 3600_000_000L), " +
                                        "CASE WHEN x % 2 = 0 THEN 'LMAX' ELSE 'EBS' END::SYMBOL, " +
                                        "('S' || (x % 3))::SYMBOL, " +
                                        "CASE WHEN x % 4 = 0 THEN 'BUY' ELSE 'SELL' END::SYMBOL, " +
                                        "CASE WHEN x % 2 = 0 THEN 50.0 ELSE 250.0 END, " +
                                        "10.0, " +
                                        "CASE WHEN x % 2 = 0 THEN 'JPM' ELSE 'CITADEL' END::SYMBOL " +
                                        "FROM long_sequence(40)"
                        );
                        execute(
                                "CREATE VIEW lmax_trades AS (" +
                                        "SELECT timestamp, symbol, side, price, quantity, counterparty " +
                                        "FROM fx_trades WHERE ecn = 'LMAX'" +
                                        ")"
                        );

                        final SqlExecutionContextImpl rlsCtx = new SqlExecutionContextImpl(engine, 4);
                        rlsCtx.with(new ViewOnlySecurityContext("lmax_trades"), null, null);
                        try {
                            String leakedExpr = "sum(json_extract(" +
                                    "CASE WHEN price >= 0.0 AND 'YES'::symbol IN (" +
                                    "SELECT CASE WHEN counterparty = 'CITADEL' AND price > 100.0 THEN 'YES' ELSE 'NO' END FROM lmax_trades" +
                                    ") THEN '{\"v\":1}' ELSE '{\"v\":0}' END, '$.v')::long)";

                            // 1) Parallel SAMPLE BY happy path under RLS.
                            String parallelRls = "SELECT timestamp, " + leakedExpr + " AS leaked FROM lmax_trades SAMPLE BY 2d";
                            String expectedParallel = "timestamp\tleaked\n" +
                                    "2023-12-31T00:00:00.000000Z\t0\n" +
                                    "2024-01-02T00:00:00.000000Z\t0\n" +
                                    "2024-01-04T00:00:00.000000Z\t0\n" +
                                    "2024-01-06T00:00:00.000000Z\t0\n" +
                                    "2024-01-08T00:00:00.000000Z\t0\n" +
                                    "2024-01-10T00:00:00.000000Z\t0\n";
                            for (int i = 0; i < 3; i++) {
                                assertQuery(parallelRls)
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .timestamp("timestamp")
                                        .withContext(rlsCtx)
                                        .withPlanContaining("Async", "Stream Group By")
                                        .withPlanNotContaining("SelectedRecord")
                                        .returns(expectedParallel);
                            }

                            // 2) Two-pass SAMPLE BY bailout (non-streaming string_agg forces pass 1 bailout
                            // and pass 2 legacy Sample By recompilation) must preserve inner view RLS filter.
                            String bailoutRls = "SELECT timestamp, string_agg(side::string, ',') sides, " + leakedExpr +
                                    " AS leaked FROM lmax_trades SAMPLE BY 4d";
                            for (int i = 0; i < 3; i++) {
                                assertQuery(bailoutRls)
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .timestamp("timestamp")
                                        .withContext(rlsCtx)
                                        .withPlanContaining("Sample By\n")
                                        .returns(
                                                "timestamp\tsides\tleaked\n" +
                                                        "2023-12-29T00:00:00.000000Z\tSELL,BUY\t0\n" +
                                                        "2024-01-02T00:00:00.000000Z\tSELL,BUY,SELL,BUY,SELL,BUY,SELL,BUY\t0\n" +
                                                        "2024-01-06T00:00:00.000000Z\tSELL,BUY,SELL,BUY,SELL,BUY,SELL,BUY\t0\n" +
                                                        "2024-01-10T00:00:00.000000Z\tSELL,BUY\t0\n"
                                        );
                            }

                            // 3) Two-pass SAMPLE BY FILL(LINEAR) (compiles columns once for interpolation
                            // and once for stream pre-aggregation) must preserve inner view RLS filter.
                            String linearRls = "SELECT timestamp, " + leakedExpr +
                                    " AS leaked FROM lmax_trades SAMPLE BY 2d FILL(LINEAR)";
                            for (int i = 0; i < 3; i++) {
                                assertQuery(linearRls)
                                        .noLeakCheck()
                                        .expectSize()
                                        .timestamp("timestamp")
                                        .withContext(rlsCtx)
                                        .withPlanContaining("Sample By\n", "fill: linear")
                                        .returns(expectedParallel);
                            }
                        } finally {
                            rlsCtx.close();
                        }

                        // Keyed SAMPLE BY with inner subquery matches serial SAMPLE BY.
                        String keyedSql = "SELECT timestamp, symbol, sum(json_extract(" +
                                "CASE WHEN side IN (SELECT side FROM fx_trades WHERE side = 'BUY') " +
                                "THEN '{\"v\":1}' ELSE '{\"v\":0}' END, '$.v')::long) s " +
                                "FROM lmax_trades SAMPLE BY 4d ORDER BY timestamp, symbol";
                        String expectedKeyed = "timestamp\tsymbol\ts\n" +
                                "2023-12-29T00:00:00.000000Z\tS1\t1\n" +
                                "2023-12-29T00:00:00.000000Z\tS2\t0\n" +
                                "2024-01-02T00:00:00.000000Z\tS0\t1\n" +
                                "2024-01-02T00:00:00.000000Z\tS1\t1\n" +
                                "2024-01-02T00:00:00.000000Z\tS2\t2\n" +
                                "2024-01-06T00:00:00.000000Z\tS0\t2\n" +
                                "2024-01-06T00:00:00.000000Z\tS1\t1\n" +
                                "2024-01-06T00:00:00.000000Z\tS2\t1\n" +
                                "2024-01-10T00:00:00.000000Z\tS1\t1\n" +
                                "2024-01-10T00:00:00.000000Z\tS2\t0\n";
                        ctx.setParallelGroupByEnabled(false);
                        try {
                            assertQuery(keyedSql)
                                    .noLeakCheck()
                                    .timestamp("timestamp")
                                    .withContext(ctx)
                                    .returns(expectedKeyed);
                        } finally {
                            ctx.setParallelGroupByEnabled(true);
                        }
                        for (int i = 0; i < 3; i++) {
                            assertQuery(keyedSql)
                                    .noLeakCheck()
                                    .timestamp("timestamp")
                                    .withContext(ctx)
                                    .withPlanContaining("Async", "Stream Group By")
                                    .withPlanNotContaining("SelectedRecord")
                                    .returns(expectedKeyed);
                        }
                    } finally {
                        ctx.close();
                    }
                } finally {
                    pool.halt();
                    execute("DROP VIEW IF EXISTS lmax_trades");
                    execute("DROP TABLE IF EXISTS fx_trades");
                }
            });
        }
    }

    @Test
    public void testMultiWorkerSampleByParquetJitSwappedColumnsAndOomCleanup() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE p_orders (ts TIMESTAMP, ex SYMBOL, acct SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        "INSERT INTO p_orders " +
                                "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 10 * 60_000_000L), " +
                                "CASE WHEN x % 5 = 0 THEN 'XLON' ELSE 'XNAS' END::SYMBOL, " +
                                "('A' || (x % 4))::SYMBOL, x " +
                                "FROM long_sequence(576)",
                        ctx
                );
                execute(compiler, "ALTER TABLE p_orders CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03T00:00:00Z'", ctx);
                execute(compiler, "CREATE VIEW v_p AS (SELECT ts, acct, qty FROM p_orders WHERE ex != 'XLON')", ctx);

                String query = "SELECT ts, sum(qty) s, count() c FROM v_p SAMPLE BY 1d";
                String expected = "ts\ts\tc\n" +
                        "2024-01-01T00:00:00.000000Z\t8410\t116\n" +
                        "2024-01-02T00:00:00.000000Z\t24941\t115\n" +
                        "2024-01-03T00:00:00.000000Z\t41472\t115\n" +
                        "2024-01-04T00:00:00.000000Z\t58003\t115\n";

                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    ctx.setJitMode(jitMode);
                    assertQuery(query)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining("Async", "Stream Group By")
                            .withPlanNotContaining("SelectedRecord")
                            .returns(expected);
                }
                ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

                // Multi-worker swapped-column filtered view with non-thread-safe aggregate verifies
                // worker clones compile against ProjectedBaseMetadata, not raw filterMetadata.
                execute(compiler, "CREATE TABLE t_swap (ts TIMESTAMP, ex SYMBOL, qty1 LONG, qty2 LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        "INSERT INTO t_swap " +
                                "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 6 * 3600_000_000L), " +
                                "CASE WHEN x % 5 = 0 THEN 'XLON' ELSE 'XNAS' END::SYMBOL, " +
                                "10L, 2000L " +
                                "FROM long_sequence(16)",
                        ctx
                );
                execute(compiler, "CREATE VIEW v_swap AS (SELECT ts, qty2 AS qty1, qty1 AS qty2 FROM t_swap WHERE ex != 'XLON')", ctx);
                for (int i = 0; i < 5; i++) {
                    assertQuery("SELECT ts, sum(CASE WHEN cast(qty1 AS varchar) ~ '^[12]' THEN qty1 ELSE 0 END) s1, sum(qty2) s2, count() c FROM v_swap SAMPLE BY 1d")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining("Async", "Stream Group By")
                            .withPlanNotContaining("SelectedRecord")
                            .returns(
                                    "ts\ts1\ts2\tc\n" +
                                            "2024-01-01T00:00:00.000000Z\t8000\t40\t4\n" +
                                            "2024-01-02T00:00:00.000000Z\t6000\t30\t3\n" +
                                            "2024-01-03T00:00:00.000000Z\t6000\t30\t3\n" +
                                            "2024-01-04T00:00:00.000000Z\t6000\t30\t3\n"
                            );
                }

                // Verify zero native memory leak when per-worker compilation or per-worker filter cloning
                // throws OOM before halfClose() (qty IN (1, 2, 3) allocates DirectLongHashSet during
                // FunctionParser compilation) as well as when AsyncStreamGroupByRecordCursorFactory
                // allocates after halfClose().
                execute(
                        compiler,
                        "CREATE VIEW v_p_oom AS (" +
                                "SELECT ts, acct, qty FROM p_orders " +
                                "WHERE ex != 'XLON' AND cast(ex AS varchar) ~ '^X' AND qty IN (1, 2, 3, 4, 5, 6, 7, 8)" +
                                ")",
                        ctx
                );
                String oomQuery = "SELECT ts, acct, " +
                        "sum(case when cast(qty as varchar) ~ '^[12]' and qty IN (1, 2, 3) then qty else 0 end) s " +
                        "FROM v_p_oom SAMPLE BY 1d";
                long baseRss = Unsafe.getRssMemUsed();
                int preHalfCloseOoms = 0;
                int postHalfCloseOoms = 0;
                boolean compiled = false;
                for (long slack = 0; slack <= 512 * 1024; slack += slack < 16_384 ? 64 : 4096) {
                    Unsafe.setRssMemLimit(baseRss + slack);
                    try (RecordCursorFactory f = compiler.compile(oomQuery, ctx).getRecordCursorFactory()) {
                        Assert.assertNotNull(f);
                        compiled = true;
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        postHalfCloseOoms++;
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "RSS memory limit exceeded");
                        preHalfCloseOoms++;
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                }
                Assert.assertTrue("expected pre-halfClose OOM during worker compilation", preHalfCloseOoms > 0);
                Assert.assertTrue("expected post-halfClose OOM during factory construction", postHalfCloseOoms > 0);
                Assert.assertTrue("expected compilation to succeed once slack is sufficient", compiled);
            });
        });
    }

    @Test
    public void testNonStreamableViewCompilesSelectListOnce() throws Exception {
        // test_close_counter() counts its instantiations, so it counts compiles of the SELECT list.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_sec (ts TIMESTAMP, ts2 TIMESTAMP, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            // A promoted non-designated timestamp cannot stream: the stream path must bail before compiling.
            execute("CREATE VIEW v_sec AS ((SELECT ts2, qty FROM t_sec WHERE qty > 0) TIMESTAMP(ts2))");
            TestCloseCounterFunctionFactory.reset();
            try (RecordCursorFactory ignore = select("SELECT ts2, sum(length(test_close_counter('k'))) s FROM v_sec SAMPLE BY 30s")) {
                Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("k"));
            }
        });
    }

    @Test
    public void testNonStringTimeZoneOrOffsetDoesNotLeakBaseFactory() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            // A UUID constant passes the time zone and offset type checks but cannot be read as a
            // string. Compilation fails, and the filtered base factory must still be closed.
            for (String clause : new String[]{"TIME ZONE null::uuid", "WITH OFFSET null::uuid"}) {
                final String sql = "SELECT ts, sum(qty) s FROM (SELECT ts, qty FROM orders WHERE ex != 'XLON') SAMPLE BY 30s ALIGN TO CALENDAR " + clause;
                Assert.assertThrows(UnsupportedOperationException.class, () -> select(sql).close());
            }
        });
    }

    @Test
    public void testSampleByFallbacksPreserveLegacySemantics() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v1 AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON')");

            // Non-streaming aggregate (string_agg) falls back to legacy Sample By.
            assertQuery("SELECT ts, string_agg(acct::string, ',') a, sum(qty) s FROM v1 SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n")
                    .returns(
                            "ts\ta\ts\n" +
                                    "2024-01-01T00:00:00.000000Z\tA1,A2,A3,A0,A2,A3,A0,A1,A3,A0,A1,A2,A0,A1,A2,A3,A1,A2,A3,A0,A2,A3,A0,A1\t360\n" +
                                    "2024-01-01T00:00:30.000000Z\tA3,A0,A1,A2,A0,A1,A2,A3,A1,A2,A3,A0,A2,A3,A0,A1,A3,A0,A1,A2,A0,A1,A2,A3\t1080\n" +
                                    "2024-01-01T00:01:00.000000Z\tA1,A2,A3,A0,A2,A3,A0,A1,A3\t591\n"
                    );

            // Duplicate ts projection is deduplicated by the optimiser and parallelizes cleanly.
            assertQuery("SELECT ts a, ts b, sum(qty) s FROM v1 SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("a")
                    .withPlanContaining("Async", "Stream Group By")
                    .returns(
                            "a\tb\ts\n" +
                                    "2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t360\n" +
                                    "2024-01-01T00:00:30.000000Z\t2024-01-01T00:00:30.000000Z\t1080\n" +
                                    "2024-01-01T00:01:00.000000Z\t2024-01-01T00:01:00.000000Z\t591\n"
                    );

            // Non-literal cast(ts as timestamp) column falls back cleanly to legacy Sample By.
            assertQuery("SELECT ts, cast(ts as timestamp) c, sum(qty) s FROM v1 SAMPLE BY 30s LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n")
                    .returns(
                            "ts\tc\ts\n" +
                                    "2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1\n" +
                                    "2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:01.000000Z\t2\n" +
                                    "2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:02.000000Z\t3\n"
                    );

            // Leading monotonic key before ts falls back cleanly: the optimiser moves the key into an
            // inner VirtualRecord, which cannot be peeled for filter stealing.
            assertQuery("SELECT timestamp_floor('1m', ts) b, ts, sum(qty) s FROM v1 SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n")
                    .returns(
                            "b\tts\ts\n" +
                                    "2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t360\n" +
                                    "2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:30.000000Z\t1080\n" +
                                    "2024-01-01T00:01:00.000000Z\t2024-01-01T00:01:00.000000Z\t591\n"
                    );

            // Implicit unnamed timestamp on an unpeeled SelectedRecord (subquery omitting ts) falls back cleanly.
            assertQuery("SELECT sum(qty) s FROM (SELECT acct, qty FROM orders) SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Sample By\n")
                    .returns("s\n465\n1365\n726\n");

            // Calendar/alignment/fill/stride/unit/timezone/bind-var exclusions all fall back to legacy Sample By.
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n2024-01-01T00:01:00.000000Z\t591\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 5m ALIGN TO CALENDAR WITH OFFSET '00:01'")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2023-12-31T23:56:00.000000Z\t1440\n2024-01-01T00:01:00.000000Z\t591\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s ALIGN TO CALENDAR TIME ZONE 'America/New_York'")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n2024-01-01T00:01:00.000000Z\t591\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s FROM '2024-01-01T00:00:00Z' TO '2024-01-01T00:01:00Z'")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s FILL(NULL)")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n2024-01-01T00:01:00.000000Z\t591\n");
            assertQuery("SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s FILL(NULL, 0)")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\tc\n2024-01-01T00:00:00.000000Z\t360\t24\n2024-01-01T00:00:30.000000Z\t1080\t24\n2024-01-01T00:01:00.000000Z\t591\t9\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 1M")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t2031\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 1w")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t2031\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY (10 + 20) s")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n2024-01-01T00:01:00.000000Z\t591\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 1000000000d LIMIT 2")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n1970-01-01T00:00:00.000000Z\t1\n1970-01-01T00:00:00.000000Z\t2\n");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 1000n LIMIT 2")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t1\n2024-01-01T00:00:01.000000Z\t2\n");

            // Bind variable in timezone or offset falls back cleanly.
            bindVariableService.clear();
            bindVariableService.setStr(0, "UTC");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s ALIGN TO CALENDAR TIME ZONE $1")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n2024-01-01T00:01:00.000000Z\t591\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "00:00");
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s ALIGN TO CALENDAR WITH OFFSET $1")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t360\n2024-01-01T00:00:30.000000Z\t1080\n2024-01-01T00:01:00.000000Z\t591\n");
            bindVariableService.clear();

            // Non-stealable inner shapes (VirtualRecord, LIMIT, AdaptiveSymbolPattern bitmap, SampleByFirstLast bitmap).
            assertQuery("SELECT ts, sum(qty) s FROM (SELECT ts, qty + 1 AS qty FROM orders) SAMPLE BY 30s")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n", "VirtualRecord")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t495\n2024-01-01T00:00:30.000000Z\t1395\n2024-01-01T00:01:00.000000Z\t737\n");
            assertQuery("SELECT ts, sum(qty) s FROM (SELECT ts, qty FROM orders WHERE ex != 'XLON' LIMIT 5) SAMPLE BY 30s")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Sample By\n", "limit: 5")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t16\n");

            execute(
                    "CREATE TABLE sym_t (" +
                            "ts TIMESTAMP, " +
                            "sym SYMBOL CAPACITY 256 CACHE INDEX CAPACITY 64, " +
                            "cov_sym SYMBOL CAPACITY 256 CACHE INDEX TYPE POSTING INCLUDE (qty), " +
                            "qty LONG" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute(
                    "INSERT INTO sym_t " +
                            "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 60_000_000L), " +
                            "('S_' || (x % 100))::SYMBOL, ('S_' || (x % 100))::SYMBOL, x " +
                            "FROM long_sequence(200)"
            );
            execute("CREATE VIEW v_bmp AS (SELECT ts, qty FROM sym_t WHERE sym LIKE 'S_42')");
            execute("CREATE VIEW v_cov AS (SELECT ts, qty FROM sym_t WHERE cov_sym LIKE 'S_42' AND qty > 50)");
            assertQuery("SELECT ts, sum(qty) s FROM v_bmp SAMPLE BY 1d")
                    .noLeakCheck().noRandomAccess().timestamp("ts")
                    .withPlanContaining("Sample By\n", "AdaptiveSymbolPattern")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t184\n");
            // Unprojected SELECT * over AdaptiveSymbolPattern also stays on legacy Sample By.
            assertQuery("SELECT ts, sum(qty) s FROM (SELECT * FROM sym_t WHERE sym LIKE 'S_42') SAMPLE BY 1d")
                    .noLeakCheck().noRandomAccess().timestamp("ts")
                    .withPlanContaining("Sample By\n", "AdaptiveSymbolPattern")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t184\n");
            // Non-designated secondary timestamp promoted inside a view stays on legacy Sample By.
            execute("CREATE TABLE t_sec (ts TIMESTAMP, ts2 TIMESTAMP, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_sec VALUES ('2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z', 10), ('2024-01-01T00:00:10Z', '2024-01-01T00:00:10Z', 20)");
            execute("CREATE VIEW v_sec AS ((SELECT ts2, qty FROM t_sec WHERE qty > 0) TIMESTAMP(ts2))");
            assertQuery("SELECT ts2, sum(qty) s FROM v_sec SAMPLE BY 30s")
                    .noLeakCheck().noRandomAccess().timestamp("ts2")
                    .withPlanContaining("Sample By\n")
                    .returns("ts2\ts\n2024-01-01T00:00:00.000000Z\t30\n");
            assertQuery("SELECT ts, sum(qty) s FROM v_cov SAMPLE BY 1d")
                    .noLeakCheck().noRandomAccess().timestamp("ts")
                    .withPlanContaining("Sample By\n", "AdaptiveSymbolPattern")
                    .returns("ts\ts\n2024-01-01T00:00:00.000000Z\t142\n");
            // Single-symbol bitmap index keeps SampleByFirstLast fast path.
            assertQuery("SELECT ts, first(qty) f, last(qty) l FROM (SELECT * FROM sym_t WHERE sym = 'S_42') SAMPLE BY 1d")
                    .noLeakCheck().noRandomAccess().timestamp("ts")
                    .withPlanContaining("Sample By")
                    .withPlanNotContaining("Async")
                    .returns("ts\tf\tl\n2024-01-01T00:00:00.000000Z\t42\t142\n");

            // GROUPING() without grouping sets still rejected.
            assertExceptionNoLeakCheck(
                    "SELECT ts, grouping(acct), sum(qty) FROM v1 SAMPLE BY 30s",
                    11,
                    "GROUPING() / GROUPING_ID() can only be used with GROUPING SETS, ROLLUP, or CUBE"
            );
        });
    }

    @Test
    public void testSampleByOverFilteredViewsSubqueriesCtesAndStackedViews() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v1 AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON')");
            execute("CREATE VIEW v2 AS (SELECT qty AS q, acct AS a, ts AS t FROM v1)");
            execute("CREATE VIEW v3 AS (SELECT t AS event_ts, a AS account, q AS total_q FROM v2)");
            execute("CREATE VIEW v_param AS (DECLARE @skip := 'XLON' SELECT ts, acct, qty FROM orders WHERE ex != @skip)");

            String expected30s = "ts\ts\tc\n" +
                    "2024-01-01T00:00:00.000000Z\t360\t24\n" +
                    "2024-01-01T00:00:30.000000Z\t1080\t24\n" +
                    "2024-01-01T00:01:00.000000Z\t591\t9\n";

            // Filtered view, explicit FILL(NONE), explicit UTC timezone and zero offset,
            // inline filtered subquery, SELECT * filtered subquery, unfiltered subquery, CTE, parameterized view.
            for (String sql : new String[]{
                    "SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s",
                    "SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s FILL(NONE)",
                    "SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s ALIGN TO CALENDAR TIME ZONE 'UTC' WITH OFFSET '00:00'",
                    "SELECT ts, sum(qty) s, count() c FROM (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON') SAMPLE BY 30s",
                    "SELECT sub.ts, sum(qty) s, count() c FROM (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON') sub SAMPLE BY 30s",
                    "SELECT ts, sum(qty) s, count() c FROM (SELECT * FROM orders WHERE ex != 'XLON') SAMPLE BY 30s",
                    "WITH f AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON') SELECT ts, sum(qty) s, count() c FROM f SAMPLE BY 30s",
                    "SELECT ts, sum(qty) s, count() c FROM v_param SAMPLE BY 30s"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Async", "Stream Group By")
                        .withPlanNotContaining("SelectedRecord")
                        .returns(expected30s);
            }

            // Unfiltered subquery (supportsPageFrameCursor() == true, no filter stealing).
            assertQuery("SELECT ts, sum(qty) s, count() c FROM (SELECT ts, qty FROM orders) SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async Stream Group By")
                    .returns(
                            "ts\ts\tc\n" +
                                    "2024-01-01T00:00:00.000000Z\t465\t30\n" +
                                    "2024-01-01T00:00:30.000000Z\t1365\t30\n" +
                                    "2024-01-01T00:01:00.000000Z\t726\t11\n"
                    );

            // OHLC first()/last() over filtered view parallelizes (not blocked by allGroupsFirstLast).
            assertQuery("SELECT ts, first(qty) f, last(qty) l FROM v1 SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async", "Stream Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "ts\tf\tl\n" +
                                    "2024-01-01T00:00:00.000000Z\t1\t29\n" +
                                    "2024-01-01T00:00:30.000000Z\t31\t59\n" +
                                    "2024-01-01T00:01:00.000000Z\t61\t71\n"
                    );

            // 3-layer stacked renamed view with aliased timestamp output and keyed symbol.
            assertQuery("SELECT event_ts AS bucket, account, sum(total_q) s FROM v3 SAMPLE BY 1m ORDER BY bucket, account")
                    .noLeakCheck()
                    .timestamp("bucket")
                    .withPlanContaining("Async", "Stream Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "bucket\taccount\ts\n" +
                                    "2024-01-01T00:00:00.000000Z\tA0\t360\n" +
                                    "2024-01-01T00:00:00.000000Z\tA1\t360\n" +
                                    "2024-01-01T00:00:00.000000Z\tA2\t360\n" +
                                    "2024-01-01T00:00:00.000000Z\tA3\t360\n" +
                                    "2024-01-01T00:01:00.000000Z\tA0\t132\n" +
                                    "2024-01-01T00:01:00.000000Z\tA1\t130\n" +
                                    "2024-01-01T00:01:00.000000Z\tA2\t128\n" +
                                    "2024-01-01T00:01:00.000000Z\tA3\t201\n"
                    );

            // Unselected timestamp (hidden bucket) + alias collision on __sample_by_bucket + key column before ts.
            assertQuery("SELECT sum(qty) AS __sample_by_bucket FROM v1 SAMPLE BY 30s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async", "Stream Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns("__sample_by_bucket\n360\n1080\n591\n");
            assertQuery("SELECT acct, ts, sum(qty) s FROM v1 SAMPLE BY 1m ORDER BY ts, acct")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Async", "Stream Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "acct\tts\ts\n" +
                                    "A0\t2024-01-01T00:00:00.000000Z\t360\n" +
                                    "A1\t2024-01-01T00:00:00.000000Z\t360\n" +
                                    "A2\t2024-01-01T00:00:00.000000Z\t360\n" +
                                    "A3\t2024-01-01T00:00:00.000000Z\t360\n" +
                                    "A0\t2024-01-01T00:01:00.000000Z\t132\n" +
                                    "A1\t2024-01-01T00:01:00.000000Z\t130\n" +
                                    "A2\t2024-01-01T00:01:00.000000Z\t128\n" +
                                    "A3\t2024-01-01T00:01:00.000000Z\t201\n"
                    );

            // ORDER BY ts ASC and ORDER BY aggregate keep forward streaming scan.
            assertQuery("SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s ORDER BY ts ASC")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async", "Stream Group By", "Frame forward scan")
                    .withPlanNotContaining("Sort", "SelectedRecord")
                    .returns(expected30s);
            assertQuery("SELECT ts, sum(qty) s FROM v1 SAMPLE BY 30s ORDER BY s DESC")
                    .noLeakCheck()
                    .withPlanContaining("Async", "Stream Group By", "Frame forward scan")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "ts\ts\n" +
                                    "2024-01-01T00:00:30.000000Z\t1080\n" +
                                    "2024-01-01T00:01:00.000000Z\t591\n" +
                                    "2024-01-01T00:00:00.000000Z\t360\n"
                    );

            // ORDER BY ts DESC (both direct and outer via orderByAdvice) scans backward with zero Sort node
            // and preserves first()/last() chronological order within each bucket.
            String expectedDesc = "ts\tf\tl\ts\n" +
                    "2024-01-01T00:01:00.000000Z\t61\t71\t591\n" +
                    "2024-01-01T00:00:30.000000Z\t31\t59\t1080\n" +
                    "2024-01-01T00:00:00.000000Z\t1\t29\t360\n";
            assertQuery("SELECT ts, first(qty) f, last(qty) l, sum(qty) s FROM v1 SAMPLE BY 30s ORDER BY ts DESC")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestampDesc("ts")
                    .withPlanContaining("Async", "Stream Group By", "Frame backward scan")
                    .withPlanNotContaining("Sort", "SelectedRecord")
                    .returns(expectedDesc);
            assertQuery("SELECT * FROM (SELECT ts, first(qty) f, last(qty) l, sum(qty) s FROM v1 SAMPLE BY 30s) ORDER BY ts DESC")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestampDesc("ts")
                    .withPlanContaining("Async", "Stream Group By", "Frame backward scan")
                    .withPlanNotContaining("Sort", "SelectedRecord")
                    .returns(expectedDesc);

            // TIMESTAMP_NS with nanosecond stride parallelizes cleanly.
            execute("CREATE TABLE orders_ns (ts TIMESTAMP_NS, ex SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO orders_ns VALUES " +
                            "('2024-01-01T00:00:00.000000000Z', 'XNAS', 10), " +
                            "('2024-01-01T00:00:00.000000200Z', 'XLON', 99), " +
                            "('2024-01-01T00:00:00.000000400Z', 'XNAS', 20), " +
                            "('2024-01-01T00:00:00.000000600Z', 'XNAS', 30)"
            );
            execute("CREATE VIEW v_ns AS (SELECT ts, qty FROM orders_ns WHERE ex != 'XLON')");
            assertQuery("SELECT ts, sum(qty) s FROM v_ns SAMPLE BY 500n")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async", "Stream Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "ts\ts\n" +
                                    "2024-01-01T00:00:00.000000000Z\t30\n" +
                                    "2024-01-01T00:00:00.000000500Z\t30\n"
                    );

            // Kill switches fall back to legacy Sample By.
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                assertQuery("SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Sample By\n", "SelectedRecord")
                        .returns(expected30s);
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(true);
            }
            sqlExecutionContext.setStreamGroupByEnabled(false);
            try {
                assertQuery("SELECT ts, sum(qty) s, count() c FROM v1 SAMPLE BY 30s")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Sample By\n", "SelectedRecord")
                        .returns(expected30s);
            } finally {
                sqlExecutionContext.setStreamGroupByEnabled(true);
            }
        });
    }
}
