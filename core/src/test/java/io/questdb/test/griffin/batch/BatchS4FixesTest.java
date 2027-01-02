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
import io.questdb.cairo.MicrosTimestampDriver;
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
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.agg.AggTestHooks;
import io.questdb.griffin.batch.agg.AggregateCall;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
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

            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink expAsof = new StringSink();
            expAsof.put("ts\tk\trv\n");
            final StringSink expWindow = new StringSink();
            expWindow.put("ts\tk\tsum\n");
            for (int x = 1; x <= 100; x++) {
                final long ts = baseTs + x * 3_600_000_000L;
                final int key = x % 4;
                MicrosTimestampDriver.INSTANCE.append(expAsof, ts);
                expAsof.put("\tk").put(key).put('\t').put(x * 2.0).put('\n');

                double winSum = 0.0;
                final int lo = x - 2;
                boolean hasAtLo = false;
                int prevailingY = -1;
                for (int y = 1; y <= x; y++) {
                    if (y % 4 == key) {
                        if (y < lo) {
                            prevailingY = y;
                        } else {
                            if (y == lo) {
                                hasAtLo = true;
                            }
                            winSum += y * 2.0;
                        }
                    }
                }
                if (!hasAtLo && prevailingY > 0) {
                    winSum += prevailingY * 2.0;
                }
                MicrosTimestampDriver.INSTANCE.append(expWindow, ts);
                expWindow.put("\tk").put(key).put('\t').put(winSum).put('\n');
            }
            final String[] queries = {
                    "SELECT l.ts, l.k, r.rv FROM ft_ml l ASOF JOIN ft_mr r ON (k)",
                    "SELECT l.ts, l.k, sum(r.rv) FROM ft_ml l WINDOW JOIN ft_mr r ON (k) RANGE BETWEEN 2 HOURS PRECEDING AND CURRENT ROW"
            };
            final CharSequence[] expectedResults = {expAsof, expWindow};
            for (int qIdx = 0; qIdx < queries.length; qIdx++) {
                final String sql = queries[qIdx];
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
                // After every fault, normal execution succeeds with exact expected results.
                assertBatch(compiler, context, sql, expectedResults[qIdx]);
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

            // Independently compute expected totals for each key k0..k4 across ho_t (1..500) JOIN ho_r (1..25).
            final StringSink expUnion = new StringSink();
            expUnion.put("k\tc\ttotal\n");
            final StringSink expJoin = new StringSink();
            expJoin.put("k\ttotal\tc\n");
            for (int key = 0; key < 5; key++) {
                long sumV = 0;
                long maxV = Long.MIN_VALUE;
                long cntT = 0;
                for (long x = 1; x <= 500; x++) {
                    if (x % 5 == key) {
                        sumV += x;
                        maxV = x;
                        cntT++;
                    }
                }
                long sumW = 0;
                long maxW = Long.MIN_VALUE;
                long cntR = 0;
                for (long y = 1; y <= 25; y++) {
                    if (y % 5 == key) {
                        sumW += y * 10L;
                        maxW = y * 10L;
                        cntR++;
                    }
                }
                final long joinCount = cntT * cntR;
                final long joinSum = cntR * sumV + cntT * sumW;
                final long joinMax = maxV + maxW;
                expUnion.put('k').put(key).put('\t').put(joinCount).put('\t').put(joinSum).put('\n');
                expUnion.put('k').put(key).put('\t').put(joinCount).put('\t').put(joinMax).put('\n');
                expJoin.put('k').put(key).put('\t').put(joinSum).put('\t').put(joinCount).put('\n');
            }
            final CharSequence[] expectedResults = {expUnion, expJoin, "k\tc\ttotal\n"};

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
                    assertBatchSorted(compiler, context, queries[0], expectedResults[0]);
                    assertBatch(compiler, context, queries[1], expectedResults[1]);
                    assertBatchSorted(compiler, context, queries[2], expectedResults[2]);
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
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink expWj = new StringSink();
            expWj.put("ts\tk\tcount\tsum\n");
            for (int x = 1; x <= 40; x++) {
                final int key = x % 3;
                final int lo = x - 5;
                long cnt = 0;
                double sum = 0.0;
                boolean hasAtLo = false;
                int prevailingY = -1;
                for (int y = 1; y <= x; y++) {
                    if (y % 3 == key) {
                        if (y < lo) {
                            prevailingY = y;
                        } else {
                            if (y == lo) {
                                hasAtLo = true;
                            }
                            cnt++;
                            sum += y;
                        }
                    }
                }
                if (!hasAtLo && prevailingY > 0) {
                    cnt++;
                    sum += prevailingY;
                }
                MicrosTimestampDriver.INSTANCE.append(expWj, baseTs + x * 60_000_000L);
                expWj.put("\tk").put(key).put('\t').put(cnt).put('\t').put(sum).put('\n');
            }
            assertBatch("SELECT l.ts, l.k, count(r.tag), sum(r.rv) FROM wj_l l WINDOW JOIN wj_r r ON (k) RANGE BETWEEN 5 MINUTES PRECEDING AND CURRENT ROW", expWj);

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
            final StringSink expCov = new StringSink();
            expCov.put("ts\tsym\ts2\tv\n");
            for (int x = 1; x <= 100; x++) {
                if (x % 4 == 1 || x % 4 == 3) {
                    MicrosTimestampDriver.INSTANCE.append(expCov, baseTs + x * 1_000_000L);
                    expCov.put("\ta").put(x % 4).put("\tb").put(x % 7).put('\t').put(x).put('\n');
                }
            }
            assertBatch("SELECT ts, sym, s2, v FROM cov_obj WHERE sym IN ('a1', 'a3')", expCov);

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
            assertBatch("SELECT id FROM bf_err WHERE id <> 2", "id\n1\n3\n");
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
            final TreeMap<String, long[]> grouped = new TreeMap<>();
            final StringSink expOrdered = new StringSink();
            expOrdered.put("id\ts\n");
            for (long x = 1; x <= 6_000; x++) {
                final String sym = "sym_" + (x % 3000);
                final long[] acc = grouped.computeIfAbsent(sym, ignored -> new long[2]);
                acc[0] += x * 3L;
                acc[1]++;
                expOrdered.put(x).put('\t').put(sym).put('\n');
            }
            final StringSink expGrouped = new StringSink();
            expGrouped.put("s\ttotal\tc\n");
            for (Map.Entry<String, long[]> e : grouped.entrySet()) {
                expGrouped.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
            }
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                assertBatch(
                        compiler,
                        context,
                        "SELECT ('sym_' || (id % 3000))::SYMBOL s, sum(v) total, count() c FROM ns_t GROUP BY s ORDER BY s",
                        expGrouped
                );
                assertBatch(
                        compiler,
                        context,
                        "SELECT id, ('sym_' || (id % 3000))::SYMBOL s FROM ns_t ORDER BY id",
                        expOrdered
                );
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

                    final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
                    final double[] percentiles = {0.25, 0.5, 0.75};
                    for (int qIdx = 0; qIdx < queries.length; qIdx++) {
                        final String sql = queries[qIdx];
                        int batchInits = 0;
                        int batchCloses = 0;
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        bindVariableService.clear();
                        bindVariableService.setDouble(0, percentiles[0]);
                        try (RecordCursorFactory batchFactory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            for (double p : percentiles) {
                                bindVariableService.clear();
                                bindVariableService.setDouble(0, p);

                                final StringSink expected = computePercentileExpected(qIdx, p, baseTs);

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
            // Must NEVER SIGSEGV (Unsafe.getLong(0)) and must raise the exact NULL-timestamp error on ASOF/LT,
            // while HORIZON and WINDOW JOIN return exact expected results.
            final String[] nullTsQueries = {
                    "SELECT l.ts, l.k, r.rv FROM tb_l l ASOF JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 IS NULL) TIMESTAMP(t2)) r ON (k)",
                    "SELECT l.ts, l.k, r.rv FROM tb_l l LT JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 IS NULL) TIMESTAMP(t2)) r ON (k)",
                    "SELECT l.ts, l.k, r.rv FROM tb_l l ASOF JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 = $1) TIMESTAMP(t2)) r ON (k)",
                    "SELECT l.ts, l.k, r.rv FROM tb_l l LT JOIN ((SELECT t2, k, rv FROM tb_r WHERE t2 = $1) TIMESTAMP(t2)) r ON (k)"
            };
            final String horizonSql = "SELECT h.timestamp, count(r.rv) FROM tb_l l HORIZON JOIN (tb_r WHERE t2 IS NULL) r ON (k) RANGE FROM 0s TO 1m STEP 1m AS h ORDER BY h.timestamp";
            final String windowSql = "SELECT l.ts, l.k, sum(r.rv) FROM tb_l l WINDOW JOIN tb_r r ON (k) RANGE BETWEEN 5 MINUTES PRECEDING AND CURRENT ROW";

            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink expHorizon = new StringSink();
            expHorizon.put("timestamp\tcount\n");
            for (int m = 1; m <= 31; m++) {
                MicrosTimestampDriver.INSTANCE.append(expHorizon, baseTs + m * 60_000_000L);
                expHorizon.put('\t').put((m == 1 || m == 31) ? 1 : 2).put('\n');
            }
            final StringSink expWindow = new StringSink();
            expWindow.put("ts\tk\tsum\n");
            for (int x = 1; x <= 30; x++) {
                final int key = x % 3;
                final int lo = x - 5;
                double sum = 0.0;
                boolean hasAtLo = false;
                int prevailingY = -1;
                for (int y = 1; y <= x; y++) {
                    if (y % 3 == key) {
                        if (y < lo) {
                            prevailingY = y;
                        } else {
                            if (y == lo) {
                                hasAtLo = true;
                            }
                            sum += y * 10.0;
                        }
                    }
                }
                if (!hasAtLo && prevailingY > 0) {
                    sum += prevailingY * 10.0;
                }
                MicrosTimestampDriver.INSTANCE.append(expWindow, baseTs + x * 60_000_000L);
                expWindow.put("\tk").put(key).put('\t').put(sum).put('\n');
            }

            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp(0, Numbers.LONG_NULL);
            try {
                for (boolean smallShared : new boolean[]{false, true}) {
                    engine.getBatchTestHooks().setSmallDataShared(smallShared);
                    try {
                        for (String sql : nullTsQueries) {
                            assertBatchFailsWith(compiler, context, sql, "designated timestamp column cannot be NULL");
                        }
                        assertBatch(compiler, context, horizonSql, expHorizon);
                        assertBatch(compiler, context, windowSql, expWindow);
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            } finally {
                context.getBindVariableService().clear();
            }
        }, configuration, LOG));
    }

    private void assertBatch(String sql, CharSequence expected) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertBatch(compiler, sqlExecutionContext, sql, expected);
        }
    }

    private static void assertBatch(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        final StringSink batch = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), batch);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, expected, batch);
    }

    private static void assertBatchFailsWith(SqlCompiler compiler, SqlExecutionContext context, String sql, String expectedError) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            while (c.hasNext()) {
                // drain
            }
            Assert.fail("expected CairoException [" + expectedError + "] for: " + sql);
        } catch (CairoException e) {
            TestUtils.assertContains(sql, e.getFlyweightMessage(), expectedError);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchSorted(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        final StringSink batch = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor c = f.getCursor(context)) {
            CursorPrinter.println(c, f.getMetadata(), batch);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final String[] expectedLines = expected.toString().split("\n");
        final String[] batchLines = batch.toString().split("\n");
        Arrays.sort(expectedLines, 1, expectedLines.length);
        Arrays.sort(batchLines, 1, batchLines.length);
        Assert.assertArrayEquals(sql, expectedLines, batchLines);
    }

    private static StringSink computePercentileExpected(int queryIdx, double p, long baseTs) {
        final StringSink sink = new StringSink();
        switch (queryIdx) {
            case 0 -> {
                final double[] vals = new double[100];
                for (int i = 0; i < 100; i++) {
                    vals[i] = i + 1;
                }
                sink.put("percentile_cont\tpercentile_disc\n")
                        .put(percentileCont(vals, 100, p)).put('\t')
                        .put(percentileDisc(vals, 100, p)).put('\n');
            }
            case 1 -> {
                sink.put("k\tpercentile_cont\tpercentile_disc\n");
                for (int key = 0; key < 3; key++) {
                    final double[] vals = new double[40];
                    int n = 0;
                    for (int x = 1; x <= 100; x++) {
                        if (x % 3 == key) {
                            vals[n++] = x;
                        }
                    }
                    sink.put('k').put(key).put('\t')
                            .put(percentileCont(vals, n, p)).put('\t')
                            .put(percentileDisc(vals, n, p)).put('\n');
                }
            }
            case 2 -> {
                // SAMPLE BY 5m (300s) calendar buckets over x = 1..100 at ts = baseTs + x * 10s.
                sink.put("ts\tpercentile_cont\tpercentile_disc\n");
                final long bucketUs = 300_000_000L;
                final double[] vals = new double[40];
                for (int b = 0; b < 4; b++) {
                    final long lo = baseTs + b * bucketUs;
                    final long hi = lo + bucketUs;
                    int n = 0;
                    for (int x = 1; x <= 100; x++) {
                        final long ts = baseTs + x * 10_000_000L;
                        if (ts >= lo && ts < hi) {
                            vals[n++] = x;
                        }
                    }
                    MicrosTimestampDriver.INSTANCE.append(sink, lo);
                    sink.put('\t').put(percentileCont(vals, n, p)).put('\t')
                            .put(percentileDisc(vals, n, p)).put('\n');
                }
            }
            case 3 -> {
                sink.put("ts\tpercentile_cont\n");
                final double[] vals = new double[4];
                for (int x = 1; x <= 100; x++) {
                    int n = 0;
                    for (int y = Math.max(1, x - 3); y <= x; y++) {
                        if (y % 3 == x % 3) {
                            vals[n++] = y;
                        }
                    }
                    MicrosTimestampDriver.INSTANCE.append(sink, baseTs + x * 10_000_000L);
                    sink.put('\t').put(percentileCont(vals, n, p)).put('\n');
                }
            }
            default -> throw new AssertionError(queryIdx);
        }
        return sink;
    }

    private static double percentileCont(double[] sorted, int size, double p) {
        final double pos = p * (size - 1);
        final int lo = (int) Math.floor(pos);
        final int hi = (int) Math.ceil(pos);
        if (lo == hi) {
            return sorted[lo];
        }
        return SqlUtil.interpolatePercentile(sorted[lo], sorted[hi], pos - lo);
    }

    private static double percentileDisc(double[] sorted, int size, double p) {
        return sorted[(int) SqlUtil.getPercentileDiscIndex(p, size)];
    }
}
