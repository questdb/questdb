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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.agg.AggTestHooks;
import io.questdb.griffin.batch.agg.AggregateCall;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic regression tests for S4 pure-Java fixes:
 * C1 TimeBuild LAYOUT_ABSENT right timestamp,
 * H2 HandedOutInput + StreamGroupBy without preparations,
 * M5 CursorBatchSource WAL suspend inside filter.init(),
 * M7 FrameTable/FrameReader refcount, partial init fault, and out-of-order close,
 * M8 PercentileCall cursorClosed() & re-bound argument reuse,
 * L11/L13/S3-L15 symbolOwner propagation, CoveredIndexRows ObjList, and teardown hygiene.
 */
public class BatchS4FixesTest extends AbstractCairoTest {

    @Test
    public void testCursorBatchSourceFilterSuspend() throws Exception {
        assertMemoryLeak(() -> BatchWhiteBoxVerifiers.verifyCursorBatchSourceFilterSuspend(sqlExecutionContext));
    }

    @Test
    public void testFrameTableRefCountOutOfOrderCloseAndPartialInitFault() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ft_l (ts TIMESTAMP, k SYMBOL, lv LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE ft_r (ts TIMESTAMP, k SYMBOL, rv DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO ft_l SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 'k' || (x % 5), x FROM long_sequence(200)");
            execute("INSERT INTO ft_r SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 'k' || (x % 5), x * 1.5 FROM long_sequence(200)");

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                BatchOperatorWhiteBoxVerifiers.verifyFrameTableRefCountAndFaults(configuration, compiler, "SELECT * FROM ft_r", sqlExecutionContext);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });

        // Multi-worker mid-instantiation fault injection on ASOF and WINDOW JOIN FrameTable/FrameReader creation.
        final TestWorkerPool pool = new TestWorkerPool("ft-fault", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ft_ml (ts TIMESTAMP, k SYMBOL, lv LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE ft_mr (ts TIMESTAMP, k SYMBOL, rv DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO ft_ml SELECT ('2024-01-01'::TIMESTAMP + x * 3_600_000_000L)::TIMESTAMP, 'k' || (x % 4), x FROM long_sequence(100)", context);
            engine.execute("INSERT INTO ft_mr SELECT ('2024-01-01'::TIMESTAMP + x * 3_600_000_000L)::TIMESTAMP, 'k' || (x % 4), x * 2.0 FROM long_sequence(100)", context);

            final String[] queries = {
                    "SELECT l.ts, l.k, r.rv FROM ft_ml l ASOF JOIN ft_mr r ON (k)",
                    "SELECT l.ts, l.k, sum(r.rv) FROM ft_ml l WINDOW JOIN ft_mr r ON (k) RANGE BETWEEN 2 HOURS PRECEDING AND CURRENT ROW"
            };
            for (String sql : queries) {
                context.setQueryEngine(QueryEngine.BATCH);
                final AtomicInteger count = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                    }

                    @Override
                    public void onInstantiate() {
                        count.incrementAndGet();
                    }
                });
                try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(context)) {
                    while (c.hasNext()) {
                        // count instantiation points
                    }
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }

                final int totalPoints = count.get();
                Assert.assertTrue("expected multiple instantiation points, got " + totalPoints, totalPoints > 2);
                for (int failAt = 1; failAt <= totalPoints; failAt++) {
                    final int target = failAt;
                    final AtomicInteger seen = new AtomicInteger();
                    engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                        @Override
                        public void onGenerate() {
                        }

                        @Override
                        public void onInstantiate() {
                            if (seen.incrementAndGet() == target) {
                                throw CairoException.nonCritical().put("injected instantiate failure at " + target);
                            }
                        }
                    });
                    try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(context)) {
                        while (c.hasNext()) {
                            // unreachable when fault triggers
                        }
                        Assert.fail("expected injected failure at step " + target);
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.getFlyweightMessage().toString().contains("injected instantiate failure"));
                    } finally {
                        engine.getBatchTestHooks().setCompileObserver(null);
                    }
                }
                // After every fault, normal execution succeeds with exact LEGACY parity.
                assertBatchMatchesLegacy(compiler, context, sql);
            }
        }, configuration, LOG));
    }

    @Test
    public void testHandedOutInputStreamGroupByWithoutPreparations() throws Exception {
        // Direct white-box verification: HandedOutInput + LateRows(step=-1, StreamGroupBy.LastBucket) with zero preparations
        // MUST emit the final bucket (without S4-H2 fix, isPrepared stays false and endRows(-1) drops the final bucket!).
        assertMemoryLeak(() -> BatchWhiteBoxVerifiers.verifyHandedOutInputStreamGroupByWithoutPreparations(configuration, sqlExecutionContext));

        final TestWorkerPool pool = new TestWorkerPool("s4-h2", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ho_t (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE ho_r (ts TIMESTAMP, k SYMBOL, w LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("""
                    INSERT INTO ho_t
                    SELECT ('2024-01-01'::TIMESTAMP + x * 15_000_000L)::TIMESTAMP, 'k' || (x % 5), x
                    FROM long_sequence(500)
                    """, context);
            engine.execute("""
                    INSERT INTO ho_r
                    SELECT ('2024-01-01'::TIMESTAMP + x * 30_000_000L)::TIMESTAMP, 'k' || (x % 5), x * 10
                    FROM long_sequence(25)
                    """, context);
            engine.execute("CREATE TABLE ho_empty (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);

            // Identical JOIN producers under GROUP BY are shared via HandedOutRows/HandedOutInput with zero preparations on the consumers.
            final String[] queries = {
                    """
                    SELECT a.k, count() c, sum(a.v + b.w) total FROM ho_t a JOIN ho_r b ON a.k = b.k GROUP BY a.k
                    UNION ALL
                    SELECT a.k, count() c, max(a.v + b.w) total FROM ho_t a JOIN ho_r b ON a.k = b.k GROUP BY a.k
                    """,
                    """
                    SELECT x.k, x.total, y.c
                    FROM (SELECT a.k, sum(a.v + b.w) total FROM ho_t a JOIN ho_r b ON a.k = b.k GROUP BY a.k) x
                    JOIN (SELECT a.k, count() c FROM ho_t a JOIN ho_r b ON a.k = b.k GROUP BY a.k) y ON x.k = y.k
                    ORDER BY x.k
                    """,
                    """
                    SELECT a.k, count() c, sum(a.v + b.w) total FROM ho_empty a JOIN ho_r b ON a.k = b.k GROUP BY a.k
                    UNION ALL
                    SELECT a.k, count() c, max(a.v + b.w) total FROM ho_empty a JOIN ho_r b ON a.k = b.k GROUP BY a.k
                    """
            };

            // Verify EXPLAIN on the first query uses shared HandedOutInput ("handed out to")!
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            try (RecordCursorFactory f = compiler.compile("EXPLAIN " + queries[0], context).getRecordCursorFactory();
                 RecordCursor c = f.getCursor(context)) {
                CursorPrinter.println(c, f.getMetadata(), plan);
            }
            Assert.assertTrue("expected handed out to in plan:\n" + plan, plan.toString().contains("handed out to"));

            // Test under default settings AND smallDataShared=true (forces parallel drivers over small data).
            for (boolean smallShared : new boolean[]{false, true}) {
                engine.getBatchTestHooks().setSmallDataShared(smallShared);
                try {
                    for (String sql : queries) {
                        assertBatchMatchesLegacySorted(compiler, context, sql);
                    }
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testNativeSweepDoubleCloseAndSymbolOwnerHygiene() throws Exception {
        assertMemoryLeak(() -> {
            BatchOperatorWhiteBoxVerifiers.verifyNativeSweepDoubleCloseAndSymbolOwners(sqlExecutionContext);

            // WINDOW JOIN returning SYMBOL columns (exercises TableRows symbolOwner propagation).
            execute("CREATE TABLE wj_l (ts TIMESTAMP, k SYMBOL, lv INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE wj_r (ts TIMESTAMP, k SYMBOL, tag SYMBOL, rv DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO wj_l SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 'k' || (x % 3), x::INT FROM long_sequence(40)");
            execute("INSERT INTO wj_r SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 'k' || (x % 3), 'tag_' || (x % 5), x * 1.0 FROM long_sequence(40)");
            assertBatchMatchesLegacy("SELECT l.ts, l.k, count(r.tag), sum(r.rv) FROM wj_l l WINDOW JOIN wj_r r ON (k) RANGE BETWEEN 5 MINUTES PRECEDING AND CURRENT ROW");

            // CoveredIndexRows with ObjList<SymbolTable> & ObjList<ColumnBuffer> (S3-L15) across multiple SYMBOL columns.
            execute("""
                    CREATE TABLE cov_obj (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 32 INDEX TYPE POSTING_DELTA INCLUDE (s2, v),
                        s2 SYMBOL CAPACITY 32,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO cov_obj
                    SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                           'a' || (x % 4),
                           'b' || (x % 7),
                           x
                    FROM long_sequence(100)
                    """);
            assertBatchMatchesLegacy("SELECT ts, sym, s2, v FROM cov_obj WHERE sym IN ('a1', 'a3')");

            // BatchFilter scratch release after mid-batch row error (rest.clearViews()), including negative LIMIT:
            // LIMIT -1 enables isResumingAfterErrors so row 2 error allocates rest (from = 2) and returns tail row 3 cleanly;
            // LIMIT -2 also allocates rest (from = 2) and still throws because row 2 error falls within the 2-row tail.
            execute("CREATE TABLE bf_err (id INT)");
            execute("INSERT INTO bf_err VALUES (1), (2), (3)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory f = select("SELECT id FROM bf_err WHERE 10m / (id - 2) > 0 LIMIT -1")) {
                    for (int run = 0; run < 2; run++) {
                        final StringSink sink = new StringSink();
                        try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(c, f.getMetadata(), sink);
                        }
                        TestUtils.assertEquals("id\n3\n", sink);
                    }
                }
                for (String errSql : new String[]{
                        "SELECT id FROM bf_err WHERE 10m / (id - 2) > 0",
                        "SELECT id FROM bf_err WHERE 10m / (id - 2) > 0 LIMIT -2"
                }) {
                    try (RecordCursorFactory f = select(errSql)) {
                        for (int run = 0; run < 2; run++) {
                            boolean failed = false;
                            try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                                while (c.hasNext()) {
                                    // row 2 fails DECIMAL division by zero in BatchFilter
                                }
                            } catch (RuntimeException expected) {
                                failed = true;
                            }
                            Assert.assertTrue("expected division-by-zero row error for " + errSql + " run=" + run, failed);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacy("SELECT id FROM bf_err WHERE id <> 2");
        });
    }

    @Test
    public void testNativeSymbolTableSharedTextMultiWorker() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-h4", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ns_t (ts TIMESTAMP, id LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            // 6,000 rows with 3,000 distinct computed SYMBOLs (> 1 << DIRECTORY_FIRST_SEGMENT_BITS = 1,024)
            // forces concurrent multi-segment allocation in SharedDictionaries read through NativeSymbolTable.sharedText().
            engine.execute("""
                    INSERT INTO ns_t
                    SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, x, x * 3
                    FROM long_sequence(6_000)
                    """, context);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                assertBatchMatchesLegacy(compiler, context,
                        "SELECT ('sym_' || (id % 3000))::SYMBOL s, sum(v) total, count() c FROM ns_t GROUP BY s ORDER BY s");
                assertBatchMatchesLegacy(compiler, context,
                        "SELECT id, ('sym_' || (id % 3000))::SYMBOL s FROM ns_t ORDER BY id");
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPercentileCallCursorClosedAndReboundAcrossReuse() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger initCount = new AtomicInteger();
            final AtomicInteger closeCount = new AtomicInteger();

            final FunctionFactory trackedPctFactory = new FunctionFactory() {
                @Override
                public String getSignature() {
                    return "tracked_pct(D)";
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext sqlExecutionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new DoubleFunction() {
                        private double value = Double.NaN;

                        @Override
                        public void cursorClosed() {
                            closeCount.incrementAndGet();
                            arg.cursorClosed();
                        }

                        @Override
                        public double getDouble(Record rec) {
                            return value;
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                            arg.init(symbolTableSource, executionContext);
                            value = arg.getDouble(null);
                            initCount.incrementAndGet();
                        }

                        @Override
                        public boolean isNonDeterministic() {
                            return arg.isNonDeterministic();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public boolean isStableWithinExecution() {
                            return true;
                        }
                    };
                }
            };

            try (CairoEngine customEngine = new CairoEngine(configuration) {
                @Override
                public Iterable<FunctionFactory> getFunctionFactories() {
                    final ArrayList<FunctionFactory> list = new ArrayList<>();
                    for (FunctionFactory f : super.getFunctionFactories()) {
                        list.add(f);
                    }
                    list.add(trackedPctFactory);
                    return list;
                }
            }) {
                final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(customEngine, 1);
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null);
                final QueryEngine previousEngine = ctx.getQueryEngine();
                try (SqlCompiler compiler = customEngine.getSqlCompiler()) {
                    customEngine.execute("CREATE TABLE pct_t (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                    customEngine.execute("""
                            INSERT INTO pct_t
                            SELECT ('2024-01-01'::TIMESTAMP + x * 10_000_000L)::TIMESTAMP,
                                   'k' || (x % 3),
                                   x::DOUBLE
                            FROM long_sequence(100)
                            """, ctx);

                    // Cover all aggregation paths: HashGroups (ungrouped & GROUP BY), StreamGroups (SAMPLE BY), WindowJoinSpec (WINDOW JOIN).
                    final String[] queries = {
                            "SELECT percentile_cont(v, tracked_pct($1)), percentile_disc(v, tracked_pct($1)) FROM pct_t",
                            "SELECT k, percentile_cont(v, tracked_pct($1)), percentile_disc(v, tracked_pct($1)) FROM pct_t GROUP BY k ORDER BY k",
                            "SELECT ts, percentile_cont(v, tracked_pct($1)), percentile_disc(v, tracked_pct($1)) FROM pct_t SAMPLE BY 5m",
                            "SELECT l.ts, percentile_cont(r.v, tracked_pct($1)) FROM pct_t l WINDOW JOIN pct_t r ON (k) RANGE BETWEEN 30 SECONDS PRECEDING AND CURRENT ROW"
                    };

                    final double[] percentiles = {0.25, 0.5, 0.75};
                    for (String sql : queries) {
                        int batchInits = 0;
                        int batchCloses = 0;
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        bindVariableService.clear();
                        bindVariableService.setDouble(0, percentiles[0]);
                        try (RecordCursorFactory batchFactory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            for (double p : percentiles) {
                                bindVariableService.clear();
                                bindVariableService.setDouble(0, p);

                                final StringSink expected = new StringSink();
                                ctx.setQueryEngine(QueryEngine.LEGACY);
                                try (RecordCursorFactory legFactory = compiler.compile(sql, ctx).getRecordCursorFactory();
                                     RecordCursor legCursor = legFactory.getCursor(ctx)) {
                                    CursorPrinter.println(legCursor, legFactory.getMetadata(), expected);
                                }

                                initCount.set(0);
                                closeCount.set(0);
                                final StringSink actual1 = new StringSink();
                                final StringSink actual2 = new StringSink();
                                ctx.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursor batchCursor = batchFactory.getCursor(ctx)) {
                                    CursorPrinter.println(batchCursor, batchFactory.getMetadata(), actual1);
                                    batchCursor.toTop();
                                    CursorPrinter.println(batchCursor, batchFactory.getMetadata(), actual2);
                                }
                                batchInits += initCount.get();
                                batchCloses += closeCount.get();
                                TestUtils.assertEquals(sql + " p=" + p, expected, actual1);
                                TestUtils.assertEquals(sql + " toTop p=" + p, expected, actual2);
                            }
                            initCount.set(0);
                            closeCount.set(0);
                        }
                        batchInits += initCount.get();
                        batchCloses += closeCount.get();
                        Assert.assertTrue("expected tracked_pct init calls for " + sql, batchInits > 0);
                        Assert.assertEquals("PercentileCall must invoke cursorClosed() symmetrically for " + sql, batchInits, batchCloses);
                    }

                    // Directly exercise PercentileCall.openParams() / release() -> cursorClosed(),
                    // including symmetric cursorClosed() on open failure (out-of-range percentile = -0.5).
                    initCount.set(0);
                    closeCount.set(0);
                    final double[] boundPct = {0.5};
                    final Function directTracked = new DoubleFunction() {
                        private double value = Double.NaN;

                        @Override
                        public void cursorClosed() {
                            closeCount.incrementAndGet();
                        }

                        @Override
                        public double getDouble(Record rec) {
                            return value;
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            value = boundPct[0];
                            initCount.incrementAndGet();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public boolean isStableWithinExecution() {
                            return true;
                        }
                    };
                    try (AggregateCall call = AggTestHooks.newApproxPercentileCall(ColumnType.DOUBLE, directTracked, 0, 3, 0)) {
                        for (double p : percentiles) {
                            boundPct[0] = p;
                            call.openParams(ctx);
                            call.release();
                            Assert.assertEquals("PercentileCall.release() must invoke cursorClosed() for p=" + p,
                                    initCount.get(), closeCount.get());
                        }
                        // Out-of-range percentile throws after percentiles.init(); release() must still invoke cursorClosed().
                        boundPct[0] = -0.5;
                        boolean rejected = false;
                        try {
                            call.openParams(ctx);
                        } catch (SqlException expected) {
                            Assert.assertTrue(expected.getFlyweightMessage().toString().contains("percentile must be between 0.0 and 1.0"));
                            rejected = true;
                        } finally {
                            call.release();
                        }
                        Assert.assertTrue("expected SqlException for percentile=-0.5", rejected);
                        Assert.assertEquals("cursorClosed() must run on release() even after openParams() error",
                                initCount.get(), closeCount.get());
                    }
                    // Closing call after release() must not double-invoke cursorClosed().
                    Assert.assertEquals(percentiles.length + 1, initCount.get());
                    Assert.assertEquals(initCount.get(), closeCount.get());
                } finally {
                    bindVariableService.clear();
                    ctx.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testTimeBuildLayoutAbsentRightTimestamp() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-c1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE tb_l (ts TIMESTAMP, k SYMBOL, lv LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE tb_r (ts TIMESTAMP, k SYMBOL, rv DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO tb_l SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 'k' || (x % 3), x FROM long_sequence(30)", context);
            engine.execute("INSERT INTO tb_r SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 'k' || (x % 3), x * 10.0 FROM long_sequence(30)", context);
            // Newly added timestamp column t2 is LAYOUT_ABSENT across existing partitions (dataAddress == 0).
            engine.execute("ALTER TABLE tb_r ADD COLUMN t2 TIMESTAMP", context);

            // Force TimeBuild path by joining against a non-empty right subquery selecting the LAYOUT_ABSENT t2 column
            // with t2 = NULL / t2 = $1 (NULL) filter so rows arrive with address == 0 in TimeBuild.isTooLate().
            // Must NEVER SIGSEGV (Unsafe.getLong(0)) and must match LEGACY (either identical rows or identical NULL-ts error).
            final String[] queries = {
                    "SELECT l.ts, l.k, r.rv FROM tb_l l ASOF JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 IS NULL) TIMESTAMP(t2)) r ON (k)",
                    "SELECT l.ts, l.k, r.rv FROM tb_l l LT JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 IS NULL) TIMESTAMP(t2)) r ON (k)",
                    "SELECT l.ts, l.k, r.rv FROM tb_l l ASOF JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 = $1) TIMESTAMP(t2)) r ON (k)",
                    "SELECT l.ts, l.k, r.rv FROM tb_l l LT JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 = $1) TIMESTAMP(t2)) r ON (k)",
                    "SELECT h.timestamp, count(r.rv) FROM tb_l l HORIZON JOIN (tb_r WHERE t2 IS NULL) r ON (k) RANGE FROM 0s TO 1m STEP 1m AS h ORDER BY h.timestamp",
                    "SELECT l.ts, l.k, sum(r.rv) FROM tb_l l WINDOW JOIN tb_r r ON (k) RANGE BETWEEN 5 MINUTES PRECEDING AND CURRENT ROW"
            };

            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp(0, Numbers.LONG_NULL);
            try {
                for (boolean smallShared : new boolean[]{false, true}) {
                    engine.getBatchTestHooks().setSmallDataShared(smallShared);
                    try {
                        for (String sql : queries) {
                            assertBatchMatchesLegacyOrSameError(compiler, context, sql);
                        }
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            } finally {
                context.getBindVariableService().clear();
            }
        }, configuration, LOG));
    }

    private void assertBatchMatchesLegacy(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertBatchMatchesLegacy(compiler, sqlExecutionContext, sql);
        }
    }

    private static void assertBatchMatchesLegacyOrSameError(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink legacy = new StringSink();
        final StringSink batch = new StringSink();
        String legacyError = null;
        String batchError = null;
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), legacy);
        } catch (CairoException e) {
            legacyError = e.getFlyweightMessage().toString();
        }
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), batch);
        } catch (CairoException e) {
            batchError = e.getFlyweightMessage().toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
        if (legacyError != null || batchError != null) {
            Assert.assertNotNull("LEGACY threw [" + legacyError + "] but BATCH returned rows for: " + sql, batchError);
            Assert.assertNotNull("BATCH threw [" + batchError + "] but LEGACY returned rows for: " + sql, legacyError);
            Assert.assertTrue("error mismatch: legacy=" + legacyError + ", batch=" + batchError,
                    batchError.contains("NULL") || batchError.equals(legacyError));
        } else {
            TestUtils.assertEquals(sql, legacy, batch);
        }
    }

    private static void assertBatchMatchesLegacySorted(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink legacy = new StringSink();
        final StringSink batch = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), legacy);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), batch);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final String[] legacyLines = legacy.toString().split("\n");
        final String[] batchLines = batch.toString().split("\n");
        java.util.Arrays.sort(legacyLines, 1, legacyLines.length);
        java.util.Arrays.sort(batchLines, 1, batchLines.length);
        Assert.assertArrayEquals(sql, legacyLines, batchLines);
    }

    private static void assertBatchMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink legacy = new StringSink();
        final StringSink batch = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), legacy);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), batch);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, legacy, batch);
    }
}
