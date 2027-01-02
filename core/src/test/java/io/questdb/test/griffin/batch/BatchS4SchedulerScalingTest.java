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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.ResultInput;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.scan.AtomicFrameSlice;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests for S4 scheduler scaling:
 * <ol>
 *     <li>Small-partition coalescing and parallel native partition open outside the claim lock.</li>
 *     <li>Driver-side sparse batch densification ({@code <= ~5%} selectivity) with OOM fallback.</li>
 *     <li>Bounded cancellable native calls ({@code mode()}, {@code GROUP BY} compaction, {@code JOIN} rounds).</li>
 *     <li>64-192 core scaling: chained driver wake-ups, atomic open-frame claim, and last-driver pipeline handoff.</li>
 *     <li>{@code DriverSegment.Mode} transitions and {@code MorselScheduler} lone/shared separation and padding.</li>
 * </ol>
 */
public class BatchS4SchedulerScalingTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testAtomicOpenFrameClaimParityForwardBackwardLimitAndCancel() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-atomic", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE big_native AS (
                        SELECT
                            x id,
                            (x % 97)::INT k,
                            (x * 1.25) v,
                            ('s_' || (x % 31))::SYMBOL sym,
                            ('vc_' || (x % 503))::VARCHAR vc,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(250_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final long[] kCnt = new long[97];
            final double[] kSumV = new double[97];
            final long[] kMaxId = new long[97];
            final Map<String, long[]> symLt50 = new TreeMap<>();
            for (long x = 1; x <= 250_000; x++) {
                final int k = (int) (x % 97);
                kCnt[k]++;
                kSumV[k] += x * 1.25;
                kMaxId[k] = x;
                if (k < 50) {
                    final long[] acc = symLt50.computeIfAbsent("s_" + (x % 31), unused -> new long[2]);
                    acc[0]++;
                    acc[1] += x;
                }
            }
            final StringSink expGroupK = new StringSink();
            expGroupK.put("k\tcount\tsum\tmax\n");
            final StringSink expAggK = new StringSink();
            expAggK.put("k\tcount\tsum\n");
            for (int k = 0; k < 97; k++) {
                expGroupK.put(k).put('\t').put(kCnt[k]).put('\t').put(kSumV[k]).put('\t').put(kMaxId[k]).put('\n');
                expAggK.put(k).put('\t').put(kCnt[k]).put('\t').put(kSumV[k]).put('\n');
            }
            final StringBuilder expSym = new StringBuilder("sym\tcount\tsum\n");
            for (Map.Entry<String, long[]> e : symLt50.entrySet()) {
                expSym.append(e.getKey()).append('\t').append(e.getValue()[0]).append('\t').append(e.getValue()[1]).append('\n');
            }
            final StringSink expDesc500 = new StringSink();
            expDesc500.put("id\tk\tv\tvc\n");
            for (long x = 250_000; x >= 500; x -= 500) {
                expDesc500.put(x).put('\t').put((int) (x % 97)).put('\t').put(x * 1.25).put("\tvc_").put((int) (x % 503)).put('\n');
            }
            final StringBuilder expDescLim25 = new StringBuilder("id\tk\n");
            for (long x = 249_007; x >= 225_007; x -= 1_000) {
                expDescLim25.append(x).append('\t').append(x % 97).append('\n');
            }
            final String[] sortedSyms = new String[31];
            for (int s = 0; s < 31; s++) {
                sortedSyms[s] = "s_" + s;
            }
            Arrays.sort(sortedSyms);
            final StringBuilder expDistinct = new StringBuilder("k\tsym\n");
            for (int k = 0; k < 97; k++) {
                for (String s : sortedSyms) {
                    expDistinct.append(k).append('\t').append(s).append('\n');
                }
            }
            final StringBuilder expSlice = new StringBuilder("id\tk\n");
            for (long x = 50_001; x <= 50_050; x++) {
                expSlice.append(x).append('\t').append(x % 97).append('\n');
            }

            // Force small morsels (2_048 rows) so every native partition exposes 100+ slices to AtomicFrameSlice.
            final int prevMorselRows = db.getBatchTestHooks().getMorselRows();
            db.getBatchTestHooks().setMorselRows(2_048);
            try {
                final String expBigNativeTotals = new StringSink()
                        .put("count\tsum\tsum1\tmin\tmax\n250000\t31250125000\t").put(39_062_656_250.0).put("\t0\t96\n").toString();
                final String[][] queryCases = {
                        {"SELECT count(), sum(id), sum(v), min(k), max(k) FROM big_native", expBigNativeTotals},
                        {"SELECT k, count(), sum(v), max(id) FROM big_native GROUP BY k ORDER BY k", expGroupK.toString()},
                        {"SELECT sym, count(), sum(id) FROM big_native WHERE k < 50 GROUP BY sym ORDER BY sym", expSym.toString()},
                        {"SELECT id, k, v, vc FROM big_native WHERE id % 500 = 0 ORDER BY ts DESC", expDesc500.toString()},
                        {"SELECT id, k FROM big_native WHERE id % 1000 = 7 ORDER BY ts DESC LIMIT 25", expDescLim25.toString()},
                        {"SELECT DISTINCT k, sym FROM big_native ORDER BY k, sym", expDistinct.toString()},
                        {"SELECT id, k FROM big_native LIMIT 50_000, 50_050", expSlice.toString()},
                };
                for (String[] qc : queryCases) {
                    assertBatch(compiler, ctx, qc[0], qc[1]);
                }

                // Mid-execution cancellation while drivers claim atomic slices concurrently, then clean reuse.
                final String aggSql = "SELECT k, count(), sum(v) FROM big_native GROUP BY k ORDER BY k";
                final String expected = expAggK.toString();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                cancelCtx.with(breaker);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(aggSql, cancelCtx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        breaker.cancel();
                        final CairoException err = Assert.assertThrows(
                                CairoException.class,
                                () -> CursorPrinter.println(cursor, factory.getMetadata(), new StringSink())
                        );
                        Assert.assertTrue("expected cancellation error, got: " + err.getMessage(), err.isCancellation());
                    }
                    breaker.reset();
                    TestUtils.assertEquals("reuse after cancel", expected, rows(factory, cancelCtx));
                }
            } finally {
                db.getBatchTestHooks().setMorselRows(prevMorselRows);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testChainedDriverWakeupsAcrossDriverCountsAndEarlyStop() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-chain", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            final int[] driverCounts = {1, 2, 3, 4, 8, 16, 32, 64};
            for (int driverCount : driverCounts) {
                runSyntheticChainedSegment(db, ctx, driverCount, 200, false, false);
            }
            // Early stop (LIMIT-style stop after 3 batches) and cancellation mid-cascade with 32 drivers on 4 workers.
            runSyntheticChainedSegment(db, ctx, 32, 400, true, false);
            runSyntheticChainedSegment(db, ctx, 32, 400, false, true);
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testDriverSegmentModeTransitionsAndMorselSchedulerLayout() throws Exception {
        assertMemoryLeak(() -> {
            BatchWhiteBoxVerifiers.verifyMorselSchedulerBoundedWindowWakeupsAndFastPathFailure(engine, sqlExecutionContext);

            execute("""
                    CREATE TABLE mode_tiny AS (
                        SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000L) ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Single-frame tiny projection enters DIRECT mode on 1T.
                try (RecordCursorFactory factory = select("SELECT id, k FROM mode_tiny");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final DriverSegment seg = bf.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    Assert.assertEquals(DriverSegment.Mode.DIRECT, seg.getModeForTesting());
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(100, count);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });

        // Multi-worker PARALLEL and 1T local-sink ALONE transitions on the same compiled factory.
        final TestWorkerPool pool = new TestWorkerPool("s4-mode", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE mode_big AS (
                        SELECT x id, (x % 19)::INT k, timestamp_sequence('2024-01-01', 1_000_000L) ts
                        FROM long_sequence(150_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final long[] mbCnt = new long[19];
            final long[] mbSum = new long[19];
            for (long x = 1; x <= 150_000; x++) {
                final int k = (int) (x % 19);
                mbCnt[k]++;
                mbSum[k] += x;
            }
            final StringBuilder expectedBuf = new StringBuilder("k\tcount\tsum\n");
            for (int k = 0; k < 19; k++) {
                expectedBuf.append(k).append('\t').append(mbCnt[k]).append('\t').append(mbSum[k]).append('\n');
            }
            final String sql = "SELECT k, count(), sum(id) FROM mode_big GROUP BY k ORDER BY k";
            final String expected = expectedBuf.toString();
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                 SqlExecutionContextImpl oneThread = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                oneThread.setQueryEngine(QueryEngine.BATCH);
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();

                // 4-worker execution enters PARALLEL mode.
                final StringSink actualParallel = new StringSink();
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actualParallel);
                    final DriverSegment seg = bf.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    Assert.assertEquals(DriverSegment.Mode.PARALLEL, seg.getModeForTesting());
                }
                TestUtils.assertEquals(sql, expected, actualParallel);

                // Reusing the same local-sink factory on a 1T context enters ALONE mode.
                final StringSink actualAlone = new StringSink();
                try (RecordCursor cursor = factory.getCursor(oneThread)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actualAlone);
                    final DriverSegment seg = bf.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    Assert.assertEquals(DriverSegment.Mode.ALONE, seg.getModeForTesting());
                }
                TestUtils.assertEquals(sql, expected, actualAlone);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testLastDriverDirectPipelineHandoffChainedGroupByJoinAndErrors() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-handoff", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE h_fact AS (
                        SELECT
                            x id,
                            (x % 4_000)::INT k1,
                            (x % 37)::INT k2,
                            (x * 0.5) v,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(160_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            db.execute("""
                    CREATE TABLE h_dim AS (
                        SELECT
                            (x % 4_000)::INT k1,
                            (x % 29)::INT d2,
                            x::DOUBLE w,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(60_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            // Independent plain-Java reference computation for chained GROUP BY and JOIN -> GROUP BY.
            final int[] pairCnt = new int[4_000 * 37];
            final double[] pairSum = new double[4_000 * 37];
            final long[] dimCnt = new long[4_000];
            final double[] dimSumW = new double[4_000];
            for (long x = 1; x <= 60_000; x++) {
                final int k1 = (int) (x % 4_000);
                dimCnt[k1]++;
                dimSumW[k1] += x;
            }
            final long[] joinCnt = new long[37];
            final double[] joinSum = new double[37];
            for (long x = 1; x <= 160_000; x++) {
                final int k1 = (int) (x % 4_000);
                final int k2 = (int) (x % 37);
                final double v = x * 0.5;
                final int slot = k1 * 37 + k2;
                pairCnt[slot]++;
                pairSum[slot] += v;
                joinCnt[k2] += dimCnt[k1];
                joinSum[k2] += dimCnt[k1] * v + dimSumW[k1];
            }
            final StringSink expectedChainedSink = new StringSink();
            expectedChainedSink.put("k2\tcount\tsum\tmax\n");
            final StringSink expectedJoinSink = new StringSink();
            expectedJoinSink.put("k2\tcount\tsum\n");
            for (int k2 = 0; k2 < 37; k2++) {
                long grpCnt = 0;
                double grpSum = 0.0;
                long grpMax = 0;
                for (int k1 = 0; k1 < 4_000; k1++) {
                    final int c = pairCnt[k1 * 37 + k2];
                    if (c > 0) {
                        grpCnt++;
                        grpSum += pairSum[k1 * 37 + k2];
                        if (c > grpMax) {
                            grpMax = c;
                        }
                    }
                }
                expectedChainedSink.put(k2).put('\t').put(grpCnt).put('\t').put(grpSum).put('\t').put(grpMax).put('\n');
                expectedJoinSink.put(k2).put('\t').put(joinCnt[k2]).put('\t').put(joinSum[k2]).put('\n');
            }

            // 1. Chained GROUP BY -> GROUP BY: verify exact results AND that direct handoff launched downstream.
            final String chainedSql = """
                    SELECT k2, count(), sum(s), max(c)
                    FROM (
                        SELECT k1, k2, sum(v) s, count() c
                        FROM h_fact
                        GROUP BY k1, k2
                    )
                    GROUP BY k2
                    ORDER BY k2""";
            final String expectedChained = expectedChainedSink.toString();
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(chainedSql, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                for (int run = 0; run < 3; run++) {
                    final StringSink actual = new StringSink();
                    int totalHandoffs = 0;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final BatchExecution exec = bf.getOpenedExecutionForTesting();
                        DriverSegment seg;
                        for (int i = 0; (seg = exec.getSegmentForTesting(i)) != null; i++) {
                            totalHandoffs += seg.getHandoffLaunchCountForTesting();
                        }
                    }
                    TestUtils.assertEquals("run=" + run + " " + chainedSql, expectedChained, actual);
                    Assert.assertTrue("expected last-driver handoff to launch downstream (run=" + run + ")", totalHandoffs > 0);
                }
            }

            // 2. Hash JOIN -> GROUP BY (JoinBuild direct handoff to probing segment).
            assertBatch(compiler, ctx, """
                    SELECT /*+ leading(h_fact h_dim) */ h_fact.k2, count(), sum(h_fact.v + h_dim.w)
                    FROM h_fact
                    JOIN h_dim ON h_fact.k1 = h_dim.k1
                    GROUP BY h_fact.k2
                    ORDER BY h_fact.k2""", expectedJoinSink);

            // 3. Fallback cases: empty upstream (0 parts) and single-group upstream (1 part -> host.useOwner()).
            assertBatch(compiler, ctx, """
                    SELECT k2, sum(s)
                    FROM (SELECT k1, k2, sum(v) s FROM h_fact WHERE id < 0 GROUP BY k1, k2)
                    GROUP BY k2
                    ORDER BY k2""", "k2\tsum\n");
            assertBatch(compiler, ctx, """
                    SELECT k2, sum(s)
                    FROM (SELECT 1::INT k1, 2::INT k2, sum(v) s FROM h_fact GROUP BY 1::INT, 2::INT)
                    GROUP BY k2
                    ORDER BY k2""", new StringSink().put("k2\tsum\n2\t").put(6_400_040_000.0).put('\n').toString());

            // 4. Upstream row error propagation during armed handoff must fail cleanly with zero leaks.
            ctx.setQueryEngine(QueryEngine.BATCH);
            final String errSql = """
                    SELECT k2, sum(s)
                    FROM (
                        SELECT k1, k2, sum((CASE WHEN id = 150_000 THEN ARRAY[1.0, 2.0, 3.0] ELSE ARRAY[1.0, 1.0] END * ARRAY[1.0, 1.0])[1]) s
                        FROM h_fact
                        GROUP BY k1, k2
                    )
                    GROUP BY k2""";
            try (RecordCursorFactory factory = compiler.compile(errSql, ctx).getRecordCursorFactory()) {
                Assert.assertThrows(CairoException.class, () -> rows(factory, ctx));
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testModeAndGroupByHighCardinalityBoundedResumptionAndCancellation() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-cancel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE hi_card AS (
                        SELECT
                            x id,
                            CASE WHEN x <= 10 THEN 7777L ELSE (x % 25_000)::LONG END k_num,
                            CASE WHEN x % 100 = 0 THEN NULL WHEN x <= 12 THEN 'win_str'::VARCHAR ELSE ('val_' || (x % 15_000))::VARCHAR END k_str,
                            (x % 25_000)::LONG k_tied,
                            (x % 3)::INT g,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            // 1. Non-cancelled multi-step NotDone -> Done exact results for numeric mode(), text mode(), and high-card GROUP BY.
            assertBatch(compiler, ctx, "SELECT mode(k_num), mode(k_str) FROM hi_card", "mode\tmode1\n7777\twin_str\n");

            final long[] kNumCnt = new long[50];
            final long[] kNumSum = new long[50];
            for (long x = 1; x <= 120_000; x++) {
                final long kn = x <= 10 ? 7_777L : x % 25_000;
                if (kn < 50) {
                    kNumCnt[(int) kn]++;
                    kNumSum[(int) kn] += x;
                }
            }
            final StringBuilder expTop50 = new StringBuilder("k_num\tcount\tsum\n");
            for (int k = 0; k < 50; k++) {
                expTop50.append(k).append('\t').append(kNumCnt[k]).append('\t').append(kNumSum[k]).append('\n');
            }
            assertBatch(compiler, ctx, "SELECT k_num, count(), sum(id) FROM hi_card GROUP BY k_num ORDER BY k_num LIMIT 50", expTop50);

            // Grouped mode() and tied 25k-cardinality numeric mode(): parallel BATCH must match 1-thread BATCH
            // bit-for-bit AND satisfy exact independent mode frequency invariants.
            try (SqlExecutionContextImpl batch1T = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                final String groupedModeSql = "SELECT g, mode(k_num), mode(k_str), count() FROM hi_card GROUP BY g ORDER BY g";
                final String grouped1T = rows(compiler, batch1T, QueryEngine.BATCH, groupedModeSql);
                final String groupedPar = rows(compiler, ctx, QueryEngine.BATCH, groupedModeSql);
                TestUtils.assertEquals("grouped mode() parallel vs 1T", grouped1T, groupedPar);
                final String[] gLines = groupedPar.split("\n");
                Assert.assertEquals(4, gLines.length);
                Assert.assertEquals("g\tmode\tmode1\tcount", gLines[0]);
                for (int g = 0; g < 3; g++) {
                    final String[] cols = gLines[g + 1].split("\t");
                    Assert.assertEquals(Integer.toString(g), cols[0]);
                    Assert.assertEquals("7777", cols[1]);
                    Assert.assertTrue("expected tied max-frequency val_* winner in group " + g + ", got " + cols[2], cols[2].startsWith("val_"));
                    final int r = Integer.parseInt(cols[2].substring(4));
                    Assert.assertTrue("invalid tied mode(k_str) winner r=" + r + " for g=" + g,
                            r >= 13 && r < 15_000 && r % 100 != 0 && r % 3 == g);
                    Assert.assertEquals("40000", cols[3]);
                }

                final String tied1T = rows(compiler, batch1T, QueryEngine.BATCH, "SELECT mode(k_tied) FROM hi_card");
                final String tiedPar = rows(compiler, ctx, QueryEngine.BATCH, "SELECT mode(k_tied) FROM hi_card");
                TestUtils.assertEquals("tied mode(k_tied) parallel vs 1T", tied1T, tiedPar);
                final String[] tiedLines = tiedPar.split("\n");
                Assert.assertEquals(2, tiedLines.length);
                Assert.assertEquals("mode", tiedLines[0]);
                final long tiedWinner = Long.parseLong(tiedLines[1]);
                Assert.assertTrue("expected tied max-frequency (5x) winner in 1..20_000, got " + tiedWinner,
                        tiedWinner >= 1 && tiedWinner <= 20_000);
            }

            // 2. Large high-cardinality mode() cancellation latency check + zero-leak factory reuse.
            db.execute("""
                    CREATE TABLE mode_big AS (
                        SELECT
                            x id,
                            CASE WHEN x <= 5 THEN 42L ELSE x END k,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(1_500_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String modeSql = "SELECT mode(k) FROM mode_big";
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
            final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
            cancelCtx.with(breaker);
            cancelCtx.setQueryEngine(QueryEngine.BATCH);

            try (RecordCursorFactory factory = compiler.compile(modeSql, cancelCtx).getRecordCursorFactory()) {
                // Deterministically cancel after the first bounded native step so the next bounded step
                // must observe cancellation unconditionally without any wall-clock sleep.
                final AtomicBoolean hasCancelled = new AtomicBoolean();
                final AtomicLong cancelStartNs = new AtomicLong();
                db.getBatchTestHooks().setNativeStepObserver(() -> {
                    if (hasCancelled.compareAndSet(false, true)) {
                        cancelStartNs.set(System.nanoTime());
                        breaker.cancel();
                    }
                });
                final CairoException err;
                try {
                    err = Assert.assertThrows(CairoException.class, () -> rows(factory, cancelCtx));
                } finally {
                    db.getBatchTestHooks().setNativeStepObserver(null);
                }
                final long cancelNs = System.nanoTime() - cancelStartNs.get();
                Assert.assertTrue("expected nativeStepObserver to trigger mid-execution", hasCancelled.get());
                Assert.assertTrue("expected cancellation CairoException, got: " + err.getMessage(), err.isCancellation());
                // Generous CI bound (500ms); M4 Pro target is < 10ms verified in benchmark.
                Assert.assertTrue("cancel took too long: " + (cancelNs / 1_000_000.0) + " ms", cancelNs < 500_000_000L);

                // Clean reuse on the same compiled factory must return exact winner 42.
                breaker.reset();
                final String result = rows(factory, cancelCtx);
                TestUtils.assertEquals("mode\n42\n", result);

                // M2: Verify non-thread-safe NetworkSqlExecutionCircuitBreaker cancels cleanly across workers
                // without sharing unsynchronized state, and refreshes startTime cleanly across pause/resume.
                try (NetworkSqlExecutionCircuitBreaker netBreaker = new NetworkSqlExecutionCircuitBreaker(
                        db,
                        db.getConfiguration().getCircuitBreakerConfiguration()
                )) {
                    netBreaker.resetTimer();
                    final SqlExecutionContextImpl netCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                    netCtx.with(netBreaker);
                    netCtx.setQueryEngine(QueryEngine.BATCH);
                    final AtomicBoolean hasNetCancelled = new AtomicBoolean();
                    db.getBatchTestHooks().setNativeStepObserver(() -> {
                        if (hasNetCancelled.compareAndSet(false, true)) {
                            netBreaker.cancel();
                        }
                    });
                    final CairoException netErr;
                    try {
                        netErr = Assert.assertThrows(CairoException.class, () -> rows(factory, netCtx));
                    } finally {
                        db.getBatchTestHooks().setNativeStepObserver(null);
                    }
                    Assert.assertTrue("expected NetworkSqlExecutionCircuitBreaker observer trigger", hasNetCancelled.get());
                    Assert.assertTrue("expected cancellation on NetworkSqlExecutionCircuitBreaker, got: " + netErr.getMessage(), netErr.isCancellation());

                    netBreaker.clearCancelSentinel();
                    netBreaker.resetTimer();
                    TestUtils.assertEquals("mode\n42\n", rows(factory, netCtx));
                }
            }

            // 3. Large JOIN build + high-cardinality GROUP BY with tight circuit-breaker timeout and clean reuse.
            final long[] joinKeyCnt = new long[25_000];
            final long[] joinKeySumId = new long[25_000];
            for (long x = 1; x <= 40_000; x++) {
                final int kn = (int) (x <= 10 ? 7_777L : x % 25_000);
                joinKeyCnt[kn]++;
                joinKeySumId[kn] += x;
            }
            long expectedJoinCount = 0;
            long expectedJoinSum = 0;
            for (int k = 0; k < 25_000; k++) {
                expectedJoinCount += joinKeyCnt[k] * joinKeyCnt[k];
                expectedJoinSum += 2L * joinKeyCnt[k] * joinKeySumId[k];
            }
            final String joinSql = """
                    SELECT count(), sum(a.id + b.id)
                    FROM hi_card a
                    JOIN hi_card b ON a.k_num = b.k_num
                    WHERE a.id <= 40_000 AND b.id <= 40_000""";
            final String expectedJoin = "count\tsum\n" + expectedJoinCount + '\t' + expectedJoinSum + '\n';
            try (RecordCursorFactory factory = compiler.compile(joinSql, cancelCtx).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                    breaker.cancel();
                    final CairoException err = Assert.assertThrows(
                            CairoException.class,
                            () -> CursorPrinter.println(cursor, factory.getMetadata(), new StringSink())
                    );
                    Assert.assertTrue("expected cancellation error, got: " + err.getMessage(), err.isCancellation());
                }
                breaker.reset();
                TestUtils.assertEquals("join reuse after cancel", expectedJoin, rows(factory, cancelCtx));
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testSmallNativePartitionCoalescingOpenColdOpenMixedParquetAndColumnTops() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-coal", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            // 300 small native partitions of 100 rows each (30_000 rows total, 1 partition per hour).
            db.execute("""
                    CREATE TABLE sp AS (
                        SELECT
                            x id,
                            (x % 23)::INT k,
                            (x * 1.5) v,
                            ('sym_' || (x % 13))::SYMBOL sym,
                            ('vc_' || x)::VARCHAR vc,
                            (((x - 1) / 100) * 3_600_000_000L + ((x - 1) % 100) * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);

            final long[] spKCnt = new long[23];
            final double[] spKSumV = new double[23];
            final long[] spKMaxId = new long[23];
            final Map<String, double[]> spSymAcc = new TreeMap<>();
            final List<String> spK5Rows = new ArrayList<>();
            for (long x = 1; x <= 30_000; x++) {
                final int k = (int) (x % 23);
                final double v = x * 1.5;
                spKCnt[k]++;
                spKSumV[k] += v;
                spKMaxId[k] = x;
                final double[] sa = spSymAcc.computeIfAbsent("sym_" + (x % 13), unused -> new double[2]);
                sa[0] += 1;
                sa[1] += v;
                if (k == 5) {
                    spK5Rows.add(x + "\t5\tsym_" + (x % 13) + "\tvc_" + x + "\n");
                }
            }
            final StringSink expSpK = new StringSink();
            expSpK.put("k\tcount\tsum\tmax\n");
            for (int k = 0; k < 23; k++) {
                expSpK.put(k).put('\t').put(spKCnt[k]).put('\t').put(spKSumV[k]).put('\t').put(spKMaxId[k]).put('\n');
            }
            final StringBuilder expSpK5Asc = new StringBuilder("id\tk\tsym\tvc\n");
            for (String r : spK5Rows) {
                expSpK5Asc.append(r);
            }
            final StringBuilder expSpK5Desc = new StringBuilder("id\tk\tsym\tvc\n");
            for (int i = spK5Rows.size() - 1; i >= 0; i--) {
                expSpK5Desc.append(spK5Rows.get(i));
            }
            final StringBuilder expSpLim = new StringBuilder("id\tk\tvc\n");
            for (long x = 501; x <= 1_200; x++) {
                expSpLim.append(x).append('\t').append(x % 23).append("\tvc_").append(x).append('\n');
            }
            final StringBuilder expSpDescLim = new StringBuilder("id\tk\tvc\n");
            for (long x = 29_700; x >= 29_101; x--) {
                expSpDescLim.append(x).append('\t').append(x % 23).append("\tvc_").append(x).append('\n');
            }
            final StringSink expSpSym = new StringSink();
            expSpSym.put("sym\tcount\tsum\n");
            for (Map.Entry<String, double[]> e : spSymAcc.entrySet()) {
                expSpSym.put(e.getKey()).put('\t').put((long) e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
            }

            final String expSpTotals = new StringSink()
                    .put("count\tsum\tsum1\tmin\tmax\n30000\t450015000\t").put(675_022_500.0).put("\t0\t22\n").toString();
            final String[][] queryCases = {
                    {"SELECT count(), sum(id), sum(v), min(k), max(k) FROM sp", expSpTotals},
                    {"SELECT k, count(), sum(v), max(id) FROM sp GROUP BY k ORDER BY k", expSpK.toString()},
                    {"SELECT id, k, sym, vc FROM sp WHERE k = 5 ORDER BY ts ASC", expSpK5Asc.toString()},
                    {"SELECT id, k, sym, vc FROM sp WHERE k = 5 ORDER BY ts DESC", expSpK5Desc.toString()},
                    {"SELECT id, k, vc FROM sp LIMIT 500, 1_200", expSpLim.toString()},
                    {"SELECT id, k, vc FROM sp ORDER BY ts DESC LIMIT 300, 900", expSpDescLim.toString()},
                    {"SELECT first(id), last(id), first(vc), last(vc) FROM sp", "first\tlast\tfirst1\tlast1\n1\t30000\tvc_1\tvc_30000\n"},
                    {"SELECT sym, count(), sum(v) FROM sp GROUP BY sym ORDER BY sym", expSpSym.toString()},
            };

            // Warm open (all partitions already open in TableReader).
            for (String[] qc : queryCases) {
                assertBatch(compiler, ctx, qc[0], qc[1]);
            }

            // Cold open (release all readers so drivers open native partitions in parallel outside claim lock).
            for (String[] qc : queryCases) {
                db.releaseAllReaders();
                assertBatch(compiler, ctx, qc[0], qc[1]);
            }

            // 1T check on the same small-partition table.
            try (SqlExecutionContextImpl oneThread = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                for (String[] qc : queryCases) {
                    db.releaseAllReaders();
                    assertBatch(compiler, oneThread, qc[0], qc[1]);
                }
            }

            // Add new columns after data exists (column tops!) and convert every 3rd partition to Parquet.
            db.execute("ALTER TABLE sp ADD COLUMN extra_l LONG", ctx);
            db.execute("ALTER TABLE sp ADD COLUMN extra_vc VARCHAR", ctx);
            db.execute("ALTER TABLE sp ADD COLUMN extra_s STRING", ctx);
            db.execute("ALTER TABLE sp ADD COLUMN extra_arr DOUBLE[]", ctx);
            // Insert additional rows into existing last partition (mid-partition column top!) and 30 new partitions.
            db.execute("""
                    INSERT INTO sp
                    SELECT
                        30_000 + x id,
                        (x % 23)::INT k,
                        (x * 2.0) v,
                        ('sym_' || (x % 13))::SYMBOL sym,
                        ('vc2_' || x)::VARCHAR vc,
                        ((299 + (x - 1) / 100) * 3_600_000_000L + 500_000L + ((x - 1) % 100) * 1_000L)::TIMESTAMP ts,
                        x * 10L extra_l,
                        ('evc_' || x)::VARCHAR extra_vc,
                        ('estr_' || x) extra_s,
                        ARRAY[x::DOUBLE, (x + 1)::DOUBLE] extra_arr
                    FROM long_sequence(3_000)""", ctx);
            // Convert a subset of partitions to Parquet to exercise mixed native + Parquet transitions.
            db.execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= '1970-01-01T10:00:00.000000Z' AND ts < '1970-01-01T20:00:00.000000Z'", ctx);
            db.execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= '1970-01-03T00:00:00.000000Z' AND ts < '1970-01-03T12:00:00.000000Z'", ctx);

            final List<String> mod47Rows = new ArrayList<>();
            final long[] mixKCnt = Arrays.copyOf(spKCnt, 23);
            final long[] mixKSumExtra = new long[23];
            for (long id = 47; id <= 30_000; id += 47) {
                mod47Rows.add(id + "\tnull\t\t\tnull\n");
            }
            for (long x = 1; x <= 3_000; x++) {
                final long id = 30_000 + x;
                final int k = (int) (x % 23);
                mixKCnt[k]++;
                mixKSumExtra[k] += x * 10L;
                if (id % 47 == 0) {
                    mod47Rows.add(id + "\t" + (x * 10L) + "\tevc_" + x + "\testr_" + x + "\t[" + (double) x + "," + (double) (x + 1) + "]\n");
                }
            }
            final StringBuilder expMod47Asc = new StringBuilder("id\textra_l\textra_vc\textra_s\textra_arr\n");
            for (String r : mod47Rows) {
                expMod47Asc.append(r);
            }
            final StringBuilder expMod47Desc = new StringBuilder("id\textra_l\textra_vc\textra_s\textra_arr\n");
            for (int i = mod47Rows.size() - 1; i >= 0; i--) {
                expMod47Desc.append(mod47Rows.get(i));
            }
            final StringBuilder expMixK = new StringBuilder("k\tcount\tsum\n");
            for (int k = 0; k < 23; k++) {
                expMixK.append(k).append('\t').append(mixKCnt[k]).append('\t').append(mixKSumExtra[k]).append('\n');
            }
            final StringBuilder expMixLim = new StringBuilder("id\textra_l\textra_vc\n");
            for (long id = 29_901; id <= 30_300; id++) {
                if (id <= 30_000) {
                    expMixLim.append(id).append("\tnull\t\n");
                } else {
                    final long x = id - 30_000;
                    expMixLim.append(id).append('\t').append(x * 10L).append("\tevc_").append(x).append('\n');
                }
            }

            final String[][] mixedQueryCases = {
                    {"SELECT count(), sum(id), sum(extra_l) FROM sp", "count\tsum\tsum1\n33000\t544516500\t45015000\n"},
                    {"SELECT id, extra_l, extra_vc, extra_s, extra_arr FROM sp WHERE id % 47 = 0 ORDER BY ts ASC", expMod47Asc.toString()},
                    {"SELECT id, extra_l, extra_vc, extra_s, extra_arr FROM sp WHERE id % 47 = 0 ORDER BY ts DESC", expMod47Desc.toString()},
                    {"SELECT k, count(), sum(extra_l) FROM sp GROUP BY k ORDER BY k", expMixK.toString()},
                    {"SELECT id, extra_l, extra_vc FROM sp LIMIT 29_900, 30_300", expMixLim.toString()},
            };
            for (String[] qc : mixedQueryCases) {
                db.releaseAllReaders();
                assertBatch(compiler, ctx, qc[0], qc[1]);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testSmallPartitionParallelOpenFaultInjectionCleanupAndRecovery() throws Exception {
        final AtomicBoolean failNextOpen = new AtomicBoolean(false);
        final FilesFacade faultingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failNextOpen.get() && Utf8s.containsAscii(name, "v.d")) {
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (failNextOpen.get() && Utf8s.containsAscii(name, "v.d")) {
                    return -1;
                }
                return super.openRONoCache(name);
            }
        };
        final CairoConfiguration faultConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return faultingFf;
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("s4-fault", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            // 400 small partitions x 100 rows = 40_000 rows so drivers open native partitions in parallel.
            db.execute("""
                    CREATE TABLE sp_fault AS (
                        SELECT
                            x id,
                            (x * 1.5) v,
                            (((x - 1) / 100) * 3_600_000_000L + ((x - 1) % 100) * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);

            final String sql = "SELECT count(), sum(id), sum(v) FROM sp_fault";
            final String expected = new StringSink()
                    .put("count\tsum\tsum1\n40000\t800020000\t").put(1_200_030_000.0).put('\n').toString();

            // Release all readers, enable I/O fault on partition open, confirm clean error with zero leaks.
            db.releaseAllReaders();
            failNextOpen.set(true);
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                Assert.assertThrows(CairoException.class, () -> rows(factory, ctx));
            } finally {
                failNextOpen.set(false);
            }

            // Table must recover cleanly and return exact results on subsequent execution.
            db.releaseAllReaders();
            TestUtils.assertEquals("recovery after parallel open fault", expected, rows(compiler, ctx, QueryEngine.BATCH, sql));
        }, faultConfig, LOG));
    }

    @Test(timeout = 120_000)
    public void testSparseBatchDensificationAllTypesSelectivitiesAndOomFallback() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool("s4-sparse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE sparse_all AS (
                        SELECT
                            x id,
                            (x % 1000)::INT mod1k,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 2 = 0) END b,
                            CASE WHEN x % 7 = 1 THEN NULL ELSE (x % 127)::BYTE END by,
                            CASE WHEN x % 7 = 2 THEN NULL ELSE (x % 1000)::SHORT END sh,
                            CASE WHEN x % 7 = 3 THEN NULL ELSE cast(65 + (x % 26) as CHAR) END ch,
                            CASE WHEN x % 7 = 4 THEN NULL ELSE (x - 5000)::INT END i,
                            CASE WHEN x % 7 = 5 THEN NULL ELSE (x * 1_000_000L) END l,
                            CASE WHEN x % 7 = 6 THEN NULL ELSE (x::FLOAT / 3.0f) END f,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE (x::DOUBLE * 1.25 - 500.5) END d,
                            CASE WHEN x % 11 = 1 THEN NULL ELSE (x * 86_400_000L)::DATE END dt,
                            CASE WHEN x % 11 = 2 THEN NULL ELSE (x * 1_000L)::TIMESTAMP_NS END ts_ns,
                            CASE WHEN x % 11 = 3 THEN NULL ELSE ('sym_' || (x % 19))::SYMBOL END sym,
                            CASE WHEN x % 11 = 4 THEN NULL WHEN x % 11 = 5 THEN '' WHEN x % 11 = 9 THEN '😀_𝄞_' || x ELSE ('str_' || x || '_☃') END s,
                            CASE WHEN x % 11 = 6 THEN NULL WHEN x % 11 = 7 THEN ''::VARCHAR WHEN x % 11 = 10 THEN ('😀_𝄞_' || x || '_vc')::VARCHAR ELSE ('vc_' || x)::VARCHAR END v,
                            CASE WHEN x % 11 = 8 THEN NULL ELSE rnd_bin(4, 16, 0) END bin,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_uuid4() END u,
                            CASE WHEN x % 13 = 1 THEN NULL ELSE cast('10.0.' || ((x / 256) % 256) || '.' || (x % 256) AS IPv4) END ip,
                            CASE WHEN x % 13 = 2 THEN NULL ELSE to_long128(x, x * 2) END l128,
                            CASE WHEN x % 13 = 3 THEN NULL ELSE to_long256(x, x + 1, x + 2, x + 3) END l256,
                            CASE WHEN x % 13 = 4 THEN NULL ELSE rnd_geohash(5) END g5,
                            CASE WHEN x % 13 = 5 THEN NULL ELSE rnd_geohash(15) END g15,
                            CASE WHEN x % 13 = 6 THEN NULL ELSE rnd_geohash(25) END g25,
                            CASE WHEN x % 13 = 7 THEN NULL ELSE rnd_geohash(45) END g45,
                            CASE WHEN x % 13 = 8 THEN NULL ELSE ((x % 90) / 10.0)::DECIMAL(2, 1) END dec8,
                            CASE WHEN x % 13 = 9 THEN NULL ELSE ((x % 900) / 100.0)::DECIMAL(4, 2) END dec16,
                            CASE WHEN x % 13 = 10 THEN NULL ELSE ((x % 90000) / 100.0)::DECIMAL(9, 2) END dec32,
                            CASE WHEN x % 13 = 11 THEN NULL ELSE (x / 10000.0)::DECIMAL(18, 4) END dec64,
                            CASE WHEN x % 13 = 12 THEN NULL ELSE (x / 1000000.0)::DECIMAL(38, 6) END dec128,
                            CASE WHEN x % 17 = 0 THEN NULL ELSE (x / 100000000.0)::DECIMAL(76, 8) END dec256,
                            CASE WHEN x % 17 = 1 THEN NULL WHEN x % 17 = 3 THEN ARRAY[]::DOUBLE[] ELSE ARRAY[x::DOUBLE, (x + 1)::DOUBLE] END arr1,
                            CASE WHEN x % 17 = 2 THEN NULL ELSE ARRAY[ARRAY[x::DOUBLE, -x::DOUBLE], ARRAY[0.0, 1.5]] END arr2,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            // Add a column top on an existing native table too.
            db.execute("ALTER TABLE sparse_all ADD COLUMN top_col LONG", ctx);

            // Independent reference outputs for the deterministic narrow queries.
            final StringSink expectedNarrow5 = new StringSink();
            expectedNarrow5.put("id\tl\td\tsym\tv\ts\n");
            final StringSink expectedNarrow1 = new StringSink();
            expectedNarrow1.put("id\tl\td\tsym\tv\ts\n");
            final StringSink expectedNarrow1Lim10 = new StringSink();
            expectedNarrow1Lim10.put("id\tl\td\tsym\tv\ts\n");
            int lim10Count = 0;
            for (long x = 1; x <= 80_000; x++) {
                final int mod1k = (int) (x % 1_000);
                if (mod1k % 20 == 0) {
                    appendSparseNarrowRow(expectedNarrow5, x);
                }
                if (mod1k < 10) {
                    appendSparseNarrowRow(expectedNarrow1, x);
                    if (lim10Count < 10) {
                        appendSparseNarrowRow(expectedNarrow1Lim10, x);
                        lim10Count++;
                    }
                }
            }

            // 0.5%, 1%, 5% (uniform 1-in-20), 10%, 50% selectivities.
            final String sql05 = "SELECT * FROM sparse_all WHERE mod1k < 5";
            final String sql1 = "SELECT * FROM sparse_all WHERE mod1k < 10";
            final String sql5Narrow = "SELECT id, l, d, sym, v, s FROM sparse_all WHERE mod1k % 20 = 0";
            final String sql5Wide = "SELECT * FROM sparse_all WHERE mod1k % 20 = 0";
            final String sql10 = "SELECT * FROM sparse_all WHERE mod1k < 100";
            final String sql50 = "SELECT * FROM sparse_all WHERE mod1k < 500";

            // Single-driver (1T) BATCH executes without parallel densification and serves as the same-engine baseline
            // for wide SELECT * queries containing rnd_* columns (checked alongside exact row counts and the
            // independent narrow reference outputs above).
            try (SqlExecutionContextImpl oneThread = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                final String base05 = rows(compiler, oneThread, QueryEngine.BATCH, sql05);
                Assert.assertEquals(401, countLines(base05));
                assertSparseDensification(compiler, ctx, sql05, true, base05);

                final String base1 = rows(compiler, oneThread, QueryEngine.BATCH, sql1);
                Assert.assertEquals(801, countLines(base1));
                assertSparseDensification(compiler, ctx, sql1, true, base1);

                assertSparseDensification(compiler, ctx, sql5Narrow, true, expectedNarrow5);

                final String base5Wide = rows(compiler, oneThread, QueryEngine.BATCH, sql5Wide);
                Assert.assertEquals(4_001, countLines(base5Wide));
                assertBatch(compiler, ctx, sql5Wide, base5Wide);

                final String base10 = rows(compiler, oneThread, QueryEngine.BATCH, sql10);
                Assert.assertEquals(8_001, countLines(base10));
                assertSparseDensification(compiler, ctx, sql10, false, base10);

                final String base50 = rows(compiler, oneThread, QueryEngine.BATCH, sql50);
                Assert.assertEquals(40_001, countLines(base50));
                assertSparseDensification(compiler, ctx, sql50, false, base50);

                // Tight memory limit fallback: densification falls back cleanly to sparse selection on OOM.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                try {
                    assertBatch(compiler, ctx, "SELECT id, l, d, sym, v, s FROM sparse_all WHERE mod1k < 10", expectedNarrow1);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // M1: Single-driver (1T) and Mode.LEADING (LIMIT) sparse queries must NOT trigger parallel densification.
                assertSparseDensification(compiler, oneThread, sql1, false, base1);
                assertSparseDensification(compiler, ctx, "SELECT id, l, d, sym, v, s FROM sparse_all WHERE mod1k < 10 LIMIT 10", false, expectedNarrow1Lim10);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testSmallPartitionUpdateAndPrivateReaderSafety() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-c1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE upd_parts AS (
                        SELECT x id, (x % 100)::LONG v, timestamp_sequence('2024-01-01', 36_000_000L) ts
                        FROM long_sequence(28_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);

            // C1a: Parallel batch UPDATE on >= 256 native partitions (sharedPartitions == null, isUpdate == true).
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("UPDATE upd_parts SET v = v + 10 WHERE id % 2 = 0", ctx);
            assertBatch(compiler, ctx, "SELECT count(), sum(v), min(v), max(v) FROM upd_parts", "count\tsum\tmin\tmax\n28000\t1526000\t1\t108\n");

            // C1b: Multi-reference query over >= 256 native partitions exercises TableReaderSnapshot.acquirePrivateReader()
            // (where privateSnapshot != null so getSharedPartitions() != null, while hasSharedPartitions() == false).
            db.releaseAllReaders();
            assertBatch(compiler, ctx, """
                    SELECT count(), sum(v) FROM upd_parts
                    UNION ALL
                    SELECT count(), sum(v) FROM upd_parts""", "count\tsum\n28000\t1526000\n28000\t1526000\n");
            db.releaseAllReaders();
            assertBatch(compiler, ctx, """
                    SELECT count(), sum(a.v + b.v)
                    FROM upd_parts a
                    JOIN upd_parts b ON a.id = b.id
                    WHERE a.id <= 5_000 AND b.id <= 5_000""", "count\tsum\n5000\t545000\n");

            // C1c: Direct concurrent openPartitionNativeParallel on a TableReader with sharedPartitions == null.
            db.releaseAllReaders();
            final TableToken token = db.verifyTableName("upd_parts");
            try (TableReader privateReader = db.getReader(token)) {
                Assert.assertFalse("unshared reader must have hasSharedPartitions() == false", privateReader.hasSharedPartitions());
                final int partCount = privateReader.getPartitionCount();
                Assert.assertTrue("expected >= 256 partitions, got " + partCount, partCount >= 256);

                final int threads = 4;
                final CountDownLatch ready = new CountDownLatch(threads);
                final CountDownLatch go = new CountDownLatch(1);
                final AtomicInteger nextPart = new AtomicInteger();
                final AtomicLong totalRows = new AtomicLong();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread[] workers = new Thread[threads];
                for (int t = 0; t < threads; t++) {
                    workers[t] = new Thread(() -> {
                        try (Path workerPath = new Path()) {
                            final int rootLen = privateReader.initWorkerPath(workerPath);
                            ready.countDown();
                            Assert.assertTrue(go.await(10, TimeUnit.SECONDS));
                            int p;
                            while ((p = nextPart.getAndIncrement()) < partCount) {
                                totalRows.addAndGet(privateReader.openPartitionNativeParallel(p, workerPath, rootLen));
                            }
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        }
                    }, "s4-private-reader-" + t);
                    workers[t].start();
                }
                Assert.assertTrue(ready.await(10, TimeUnit.SECONDS));
                go.countDown();
                for (Thread w : workers) {
                    w.join(30_000);
                    Assert.assertFalse("worker still alive", w.isAlive());
                }
                if (failure.get() != null) {
                    throw new AssertionError("concurrent privateReader.openPartitionNativeParallel failed", failure.get());
                }
                Assert.assertEquals(28_000L, totalRows.get());
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testParallelPartitionOpenListenerExceptionDoesNotDeadlock() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool("s4-c2", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE c2_parts AS (
                        SELECT x id, (x % 50)::LONG v, timestamp_sequence('2024-01-01', 36_000_000L) ts
                        FROM long_sequence(28_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);
            final String sql = "SELECT count(), sum(id), sum(v) FROM c2_parts";
            final String expected = "count\tsum\tsum1\n28000\t392014000\t686000\n";

            // Release pooled readers so all partitions open cold through TableReaderSnapshot.openPartitionNativeParallel.
            db.releaseAllReaders();

            final AtomicBoolean shouldThrow = new AtomicBoolean(true);
            final AtomicInteger failedOpenCalls = new AtomicInteger();
            final ReaderPool.ReaderListener listener = (reader, partitionIndex) -> {
                if (partitionIndex == 100 && shouldThrow.compareAndSet(true, false)) {
                    failedOpenCalls.incrementAndGet();
                    throw CairoException.nonCritical().put("injected-listener-boom");
                }
            };
            db.setReaderListener(listener);
            try {
                final CairoException thrown = Assert.assertThrows(
                        CairoException.class,
                        () -> rows(compiler, ctx, QueryEngine.BATCH, sql)
                );
                Assert.assertTrue("expected injected-listener-boom, got: " + thrown.getMessage(),
                        thrown.getMessage().contains("injected-listener-boom"));
                Assert.assertEquals(1, failedOpenCalls.get());

                // Partition 100 must NOT remain stuck in PARTITION_OPENING: the very next scan must succeed cleanly.
                final String actual = rows(compiler, ctx, QueryEngine.BATCH, sql);
                TestUtils.assertEquals("scan after listener failure must succeed without deadlock", expected, actual);
            } finally {
                db.setReaderListener(null);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testDirectHandoffErrorSinglePartFinishOnceAndStopRace() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-c34", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("x", ColumnType.LONG));

            // 1. C4: parts == 1 and parts == 0 fallbacks must invoke finishPrepare() strictly ONCE.
            for (int partsToReturn : new int[]{0, 1}) {
                final AtomicInteger finishCalls = new AtomicInteger();
                final AtomicInteger downstreamDriverOpened = new AtomicInteger();
                final DriverSegment upstream = buildSyntheticUpstream(db, 4, 8);
                final ResultInput resultInput = new SyntheticResultInput(upstream, 1, finishCalls, partsToReturn, false, downstreamDriverOpened);
                final DriverSegment downstream = buildDownstreamForResultInput(db, meta, resultInput, 4);
                try (downstream) {
                    try (BatchOpen open = new BatchOpen(ctx)) {
                        downstream.beginOpen(open);
                        open.finish();
                    }
                    long totalRows = 0;
                    BatchView batch;
                    while ((batch = downstream.next()) != null) {
                        totalRows += batch.getRowCount();
                    }
                    Assert.assertEquals("finishPrepare() must run strictly once for parts=" + partsToReturn, 1, finishCalls.get());
                    Assert.assertEquals("expected rows for parts=" + partsToReturn, partsToReturn * 8L, totalRows);
                    Assert.assertEquals("handoff must not launch when parts=" + partsToReturn, 0, downstream.getHandoffLaunchCountForTesting());
                }
            }

            // 2. C4: Fatal exception inside finishForDirectHandoff() must propagate without launching downstream drivers.
            {
                final AtomicInteger finishCalls = new AtomicInteger();
                final AtomicInteger downstreamDriverOpened = new AtomicInteger();
                final DriverSegment upstream = buildSyntheticUpstream(db, 4, 8);
                final ResultInput resultInput = new SyntheticResultInput(upstream, 1, finishCalls, 4, true, downstreamDriverOpened);
                final DriverSegment downstream = buildDownstreamForResultInput(db, meta, resultInput, 4);
                try (downstream) {
                    try (BatchOpen open = new BatchOpen(ctx)) {
                        downstream.beginOpen(open);
                        open.finish();
                    }
                    final CairoException err = Assert.assertThrows(CairoException.class, downstream::next);
                    Assert.assertTrue("expected handoff-prepare-boom, got: " + err.getMessage(),
                            err.getMessage().contains("handoff-prepare-boom"));
                    Assert.assertEquals("finishPrepare() must run strictly once even when throwing", 1, finishCalls.get());
                    Assert.assertEquals("downstream must not launch on finishForDirectHandoff() error", 0, downstream.getHandoffLaunchCountForTesting());
                    Assert.assertEquals("no downstream reader should read a part after handoff error", 0, downstreamDriverOpened.get());
                }
            }

            // 3. C3: Repeated concurrent stop()/reopen across armed direct handoff must never race or leak.
            {
                final AtomicInteger finishCalls = new AtomicInteger();
                final AtomicInteger downstreamDriverOpened = new AtomicInteger();
                final DriverSegment upstream = buildSyntheticUpstream(db, 4, 16);
                final ResultInput resultInput = new SyntheticResultInput(upstream, 1, finishCalls, 4, false, downstreamDriverOpened);
                final DriverSegment downstream = buildDownstreamForResultInput(db, meta, resultInput, 4);
                try (downstream) {
                    for (int iter = 0; iter < 10; iter++) {
                        finishCalls.set(0);
                        try (BatchOpen open = new BatchOpen(ctx)) {
                            downstream.beginOpen(open);
                            open.finish();
                        }
                        if ((iter & 1) == 0) {
                            // Consume first batch then stop early right after handoff launch.
                            final BatchView first = downstream.next();
                            Assert.assertNotNull(first);
                            downstream.stop();
                        } else {
                            // Full drain verifying clean reuse after previous early stop.
                            long total = 0;
                            BatchView batch;
                            while ((batch = downstream.next()) != null) {
                                total += batch.getRowCount();
                            }
                            Assert.assertEquals(32L, total);
                        }
                        Assert.assertEquals("finishPrepare() must run once per iteration " + iter, 1, finishCalls.get());
                        CairoException.rethrowCleanupFailure(downstream.release(null));
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testAtomicSliceClaimExceptionAndFiniteEndInput() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-c5h3", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("x", ColumnType.LONG));

            // 1. C5: OOM thrown inside claimAtomicSlice must decrement inFlight cleanly back to 0.
            {
                final AtomicBoolean isPublished = new AtomicBoolean();
                final AtomicBoolean isClaimedOnce = new AtomicBoolean();
                final SegmentInput oomInput = new SegmentInput() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                        isPublished.set(false);
                        isClaimedOnce.set(false);
                    }

                    @Override
                    public long calculateSize() {
                        return 256;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public DriverSource newDriverSource(int driver) {
                        return new DriverSource() {
                            private final BatchView view = new BatchView(1);
                            private boolean isEmitted;

                            @Override
                            public void beginOpen(BatchOpen open) {
                            }

                            @Override
                            public boolean canClaimAtOnce(int phase) {
                                return true;
                            }

                            @Override
                            public void claimAtomicSlice(AtomicFrameSlice atomic, int slice) {
                                throw CairoException.nonCritical().put("injected-atomic-slice-oom");
                            }

                            @Override
                            public boolean claimNext(int phase, int maxRows) {
                                if (isClaimedOnce.compareAndSet(false, true)) {
                                    isEmitted = false;
                                    return true;
                                }
                                return false;
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public @Nullable BatchView next() {
                                if (isEmitted) {
                                    return null;
                                }
                                isEmitted = true;
                                view.getColumn(0).ofAbsent();
                                view.setRowCount(8);
                                return view;
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return failure;
                            }

                            @Override
                            public @Nullable AtomicFrameSlice tryPublishAtomicFrame(int phase, int maxRows, int baseOrdinal) {
                                return isPublished.compareAndSet(false, true)
                                        ? AtomicFrameSlice.forTesting(meta, 16, baseOrdinal)
                                        : null;
                            }
                        };
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public long reportedSize() {
                        return -1;
                    }

                    @Override
                    public void stop() {
                    }
                };
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(4);
                for (int i = 0; i < 4; i++) {
                    stages.add(new ObjList<>(0));
                }
                final SegmentRows rows = new SegmentRows(oomInput, stages, ChainTraits.ofPhysical(new ObjList<>(0)), new SegmentSpec(), null);
                final SqlExecutionContextImpl c5Ctx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                c5Ctx.setQueryEngine(QueryEngine.BATCH);
                try (DriverSegment seg = new DriverSegment(db.getConfiguration(), rows, meta, BatchDelivery.unordered("s4-c5", "test"), false)) {
                    try (BatchOpen open = new BatchOpen(c5Ctx)) {
                        seg.beginOpen(open);
                        open.finish();
                    }
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                        while (seg.next() != null) {
                            // drain until injected atomic-slice OOM fails the execution
                        }
                    });
                    Assert.assertTrue("expected injected-atomic-slice-oom, got: " + err.getMessage(),
                            err.getMessage().contains("injected-atomic-slice-oom"));
                    CairoException.rethrowCleanupFailure(seg.release(null));
                    Assert.assertFalse("inFlight must drain to 0 after claimAtomicSlice OOM", seg.hasMorselInFlightForTesting());
                }
            }

            // 2. H3: Finite endInput(ordinal) must prevent lock-free atomic frame publication/claims beyond end.
            {
                final int endBound = 4;
                final AtomicInteger remaining = new AtomicInteger(64);
                final AtomicInteger maxClaimedOrdinal = new AtomicInteger(-1);
                final AtomicInteger publishCallsAfterEnd = new AtomicInteger();
                final SegmentInput boundedInput = new SegmentInput() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                        remaining.set(64);
                    }

                    @Override
                    public long calculateSize() {
                        return 64 * 8L;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public DriverSource newDriverSource(int driver) {
                        return new DriverSource() {
                            private final BatchView view = new BatchView(1);
                            private boolean isEmitted;

                            @Override
                            public void beginOpen(BatchOpen open) {
                            }

                            @Override
                            public boolean canClaimAtOnce(int phase) {
                                return true;
                            }

                            @Override
                            public void claimAtomicSlice(AtomicFrameSlice atomic, int slice) {
                                final int ord = atomic.getBaseOrdinal() + slice;
                                maxClaimedOrdinal.accumulateAndGet(ord, Math::max);
                                isEmitted = false;
                            }

                            @Override
                            public boolean claimNext(int phase, int maxRows) {
                                if (remaining.getAndDecrement() > 0) {
                                    isEmitted = false;
                                    return true;
                                }
                                return false;
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public @Nullable BatchView next() {
                                if (isEmitted) {
                                    return null;
                                }
                                isEmitted = true;
                                view.getColumn(0).ofAbsent();
                                view.setRowCount(8);
                                return view;
                            }

                            @Override
                            public void openMorsel(int ordinal) {
                                maxClaimedOrdinal.accumulateAndGet(ordinal, Math::max);
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return failure;
                            }

                            @Override
                            public @Nullable AtomicFrameSlice tryPublishAtomicFrame(int phase, int maxRows, int baseOrdinal) {
                                publishCallsAfterEnd.incrementAndGet();
                                return AtomicFrameSlice.forTesting(meta, 32, baseOrdinal);
                            }
                        };
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public long reportedSize() {
                        return -1;
                    }

                    @Override
                    public void stop() {
                    }
                };
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(4);
                for (int i = 0; i < 4; i++) {
                    stages.add(new ObjList<>(0));
                }
                final SegmentRows rows = new SegmentRows(boundedInput, stages, ChainTraits.ofPhysical(new ObjList<>(0)), new SegmentSpec(), null);
                final SqlExecutionContextImpl h3Ctx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                h3Ctx.setQueryEngine(QueryEngine.BATCH);
                try (DriverSegment seg = new DriverSegment(db.getConfiguration(), rows, meta, BatchDelivery.unordered("s4-h3", "test"), false)) {
                    try (BatchOpen open = new BatchOpen(h3Ctx)) {
                        seg.beginOpen(open);
                        open.finish();
                    }
                    seg.endInput(endBound);
                    int batches = 0;
                    while (seg.next() != null) {
                        batches++;
                    }
                    Assert.assertEquals(endBound, batches);
                    Assert.assertTrue("no claimed ordinal may reach endInput(" + endBound + "), max=" + maxClaimedOrdinal.get(),
                            maxClaimedOrdinal.get() < endBound);
                    Assert.assertEquals("tryPublishAtomicFrame must be skipped when end < Integer.MAX_VALUE", 0, publishCallsAfterEnd.get());
                    Assert.assertFalse("inFlight must drain to 0", seg.hasMorselInFlightForTesting());
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testHandedOutInputSingleDriverAndLeadingAfterPriorError() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s4-c6", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("x", ColumnType.LONG));

            // 1. C6a: Shared CTE (HandedOutInput) with 1 driver must stay on synchronized MorselScheduler
            // (never demote HandedOutInput to non-thread-safe LoneMorselScheduler).
            {
                db.execute("""
                        CREATE TABLE c6_shared AS (
                            SELECT x id, (x * 2)::LONG v, timestamp_sequence('2024-01-01', 1_000_000L) ts
                            FROM long_sequence(5_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
                final long[][] gSum = new long[23][7];
                for (long id = 1; id <= 5_000; id++) {
                    gSum[(int) (id % 23)][(int) (id % 7)] += id * 2L;
                }
                final long[][] pairs = new long[7 + 23][2];
                int p = 0;
                for (int x = 0; x < 7; x++) {
                    long s = 0;
                    for (int k = 0; k < 23; k++) {
                        s += gSum[k][x];
                    }
                    pairs[p][0] = x;
                    pairs[p][1] = s;
                    p++;
                }
                for (int k = 0; k < 23; k++) {
                    long m = Long.MIN_VALUE;
                    for (int x = 0; x < 7; x++) {
                        if (gSum[k][x] > m) {
                            m = gSum[k][x];
                        }
                    }
                    pairs[p][0] = k;
                    pairs[p][1] = m;
                    p++;
                }
                Arrays.sort(pairs, (u, v) -> {
                    int c = Long.compare(u[0], v[0]);
                    return c != 0 ? c : Long.compare(u[1], v[1]);
                });
                final StringBuilder expectedBuf = new StringBuilder("a\tb\n");
                for (long[] pair : pairs) {
                    expectedBuf.append(pair[0]).append('\t').append(pair[1]).append('\n');
                }
                final String expected = expectedBuf.toString();
                final String sharedSql = """
                        SELECT a, b FROM (
                            WITH g AS (SELECT (id % 23)::INT k, (id % 7)::INT x, sum(v) s FROM c6_shared GROUP BY 1, 2)
                            SELECT x a, sum(s) b FROM g GROUP BY x
                            UNION ALL
                            SELECT k a, max(s) b FROM g GROUP BY k
                        ) ORDER BY a, b""";
                try (SqlExecutionContextImpl oneCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                    oneCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sharedSql, oneCtx).getRecordCursorFactory()) {
                        final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                        final StringSink actual = new StringSink();
                        int handedSegments = 0;
                        try (RecordCursor cursor = factory.getCursor(oneCtx)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            final BatchExecution exec = bf.getOpenedExecutionForTesting();
                            DriverSegment seg;
                            for (int i = 0; (seg = exec.getSegmentForTesting(i)) != null; i++) {
                                if (seg.hasHandedInputForTesting()) {
                                    handedSegments++;
                                    Assert.assertFalse("HandedOutInput segment must never switch to LoneMorselScheduler",
                                            seg.isUsingLoneSchedulerForTesting());
                                }
                            }
                        }
                        TestUtils.assertEquals("shared CTE 1T exact rows", expected, actual);
                        Assert.assertTrue("expected HandedOutInput segments in shared CTE plan", handedSegments > 0);
                    }
                }
            }

            // 2. C6b: Brief/limited multi-driver segment with prior failed morsel must NOT enter Mode.LEADING
            // or trip the -ea copyToLone() assertion.
            {
                final AtomicInteger remaining = new AtomicInteger(8);
                final SegmentInput briefInput = new SegmentInput() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                        remaining.set(8);
                    }

                    @Override
                    public long calculateSize() {
                        return 64;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public DriverSource newDriverSource(int driver) {
                        return new DriverSource() {
                            private final BatchView view = new BatchView(1);
                            private boolean isEmitted;

                            @Override
                            public void beginOpen(BatchOpen open) {
                            }

                            @Override
                            public boolean canClaimAtOnce(int phase) {
                                return true;
                            }

                            @Override
                            public boolean claimNext(int phase, int maxRows) {
                                if (remaining.getAndDecrement() > 0) {
                                    isEmitted = false;
                                    return true;
                                }
                                return false;
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public @Nullable BatchView next() {
                                if (isEmitted) {
                                    return null;
                                }
                                isEmitted = true;
                                view.getColumn(0).ofAbsent();
                                view.setRowCount(8);
                                return view;
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return failure;
                            }
                        };
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public long reportedSize() {
                        return 64;
                    }

                    @Override
                    public void stop() {
                    }
                };
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(4);
                for (int i = 0; i < 4; i++) {
                    stages.add(new ObjList<>(0));
                }
                final SegmentRows rows = new SegmentRows(briefInput, stages, ChainTraits.ofPhysical(new ObjList<>(0)), new SegmentSpec(), null);
                final SqlExecutionContextImpl c6Ctx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                c6Ctx.setQueryEngine(QueryEngine.BATCH);
                try (DriverSegment seg = new DriverSegment(db.getConfiguration(), rows, meta, BatchDelivery.ordered("s4-c6b"), false)) {
                    try (BatchOpen open = new BatchOpen(c6Ctx)) {
                        seg.beginOpen(open);
                        open.finish();
                    }
                    // Demand few rows (would normally choose Mode.LEADING) and pre-seed a failed morsel.
                    seg.demand(8, 8);
                    seg.failMorselForTesting(0, CairoException.nonCritical().put("prior-morsel-error"));
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                        while (seg.next() != null) {
                            // drain until error raises
                        }
                    });
                    Assert.assertTrue("expected prior-morsel-error, got: " + err.getMessage(),
                            err.getMessage().contains("prior-morsel-error"));
                    Assert.assertEquals("segment with prior failed morsel must stay in PARALLEL mode",
                            DriverSegment.Mode.PARALLEL, seg.getModeForTesting());
                }
            }
        }, configuration, LOG));
    }

    private static DriverSegment buildDownstreamForResultInput(
            CairoEngine db,
            GenericRecordMetadata meta,
            ResultInput resultInput,
            int driverCount
    ) {
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            stages.add(new ObjList<>(0));
        }
        final SegmentSpec spec = new SegmentSpec();
        final SegmentRows rows = new SegmentRows(resultInput, stages, ChainTraits.ofPhysical(new ObjList<>(0)), spec, null);
        return new DriverSegment(db.getConfiguration(), rows, meta, BatchDelivery.unordered("s4-down", "test"), false);
    }

    private static DriverSegment buildSyntheticUpstream(CairoEngine db, int driverCount, int totalMorsels) {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("x", ColumnType.LONG));
        final AtomicInteger remaining = new AtomicInteger(totalMorsels);
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
                remaining.set(totalMorsels);
            }

            @Override
            public long calculateSize() {
                return totalMorsels * 8L;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private final BatchView view = new BatchView(1);
                    private boolean isEmitted;

                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean canClaimAtOnce(int phase) {
                        return true;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (remaining.getAndDecrement() > 0) {
                            isEmitted = false;
                            return true;
                        }
                        return false;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (isEmitted) {
                            return null;
                        }
                        isEmitted = true;
                        view.getColumn(0).ofAbsent();
                        view.setRowCount(8);
                        return view;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            stages.add(new ObjList<>(0));
        }
        final SegmentRows rows = new SegmentRows(input, stages, ChainTraits.ofPhysical(new ObjList<>(0)), new SegmentSpec(), null);
        return new DriverSegment(db.getConfiguration(), rows, meta, BatchDelivery.unordered("s4-up", "test"), true);
    }

    private static final class SyntheticResultInput extends ResultInput {
        private final int columnCount;
        private final AtomicInteger downstreamReadParts;
        private final AtomicInteger finishCalls;
        private final boolean isThrowInFinish;
        private final int partsToReturn;
        private final PipelineSink sink = (driver, ordinal, batch) -> {
        };

        private SyntheticResultInput(
                DriverSegment segment,
                int columnCount,
                AtomicInteger finishCalls,
                int partsToReturn,
                boolean isThrowInFinish,
                AtomicInteger downstreamReadParts
        ) {
            super(segment);
            this.columnCount = columnCount;
            this.finishCalls = finishCalls;
            this.partsToReturn = partsToReturn;
            this.isThrowInFinish = isThrowInFinish;
            this.downstreamReadParts = downstreamReadParts;
        }

        @Override
        public @Nullable Throwable closeResult(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        public int finishPrepare() {
            finishCalls.incrementAndGet();
            if (isThrowInFinish) {
                throw CairoException.nonCritical().put("handoff-prepare-boom");
            }
            return partsToReturn;
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            return new Reader(columnCount) {
                private boolean isEmitted;

                @Override
                public void beginPart(int part) {
                    downstreamReadParts.incrementAndGet();
                    isEmitted = false;
                }

                @Override
                public void openReader(BatchOpen open) {
                }

                @Override
                public boolean readNext(BatchView output) {
                    if (isEmitted) {
                        return false;
                    }
                    isEmitted = true;
                    output.getColumn(0).ofAbsent();
                    output.setRowCount(8);
                    return false;
                }

                @Override
                public @Nullable Throwable releaseReader(@Nullable Throwable failure) {
                    return failure;
                }
            };
        }

        @Override
        public void openResult(BatchOpen open) {
        }

        @Override
        public @Nullable Throwable releaseResult(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        public PipelineSink sink() {
            return sink;
        }
    }

    private static void appendSparseNarrowRow(StringSink sink, long x) {
        sink.put(x).put('\t');
        if (x % 7 == 5) {
            sink.put("null");
        } else {
            sink.put(x * 1_000_000L);
        }
        sink.put('\t');
        if (x % 11 == 0) {
            sink.put("null");
        } else {
            sink.put(x * 1.25 - 500.5);
        }
        sink.put('\t');
        if (x % 11 != 3) {
            sink.put("sym_").put((int) (x % 19));
        }
        sink.put('\t');
        final int m11 = (int) (x % 11);
        if (m11 == 6 || m11 == 7) {
            // NULL or empty VARCHAR both print empty string in CursorPrinter
        } else if (m11 == 10) {
            sink.put("😀_𝄞_").put(x).put("_vc");
        } else {
            sink.put("vc_").put(x);
        }
        sink.put('\t');
        if (m11 == 4 || m11 == 5) {
            // NULL or empty STRING both print empty string in CursorPrinter
        } else if (m11 == 9) {
            sink.put("😀_𝄞_").put(x);
        } else {
            sink.put("str_").put(x).put("_☃");
        }
        sink.put('\n');
    }

    private static int countLines(String text) {
        int lines = 0;
        for (int i = 0, n = text.length(); i < n; i++) {
            if (text.charAt(i) == '\n') {
                lines++;
            }
        }
        return lines;
    }

    private static void assertBatch(SqlCompiler compiler, SqlExecutionContext ctx, String sql, CharSequence expected) throws SqlException {
        TestUtils.assertEquals(sql, expected, rows(compiler, ctx, QueryEngine.BATCH, sql));
    }

    private static void assertSparseDensification(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            boolean isDensificationExpected,
            CharSequence expected
    ) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
            final StringSink actual = new StringSink();
            long densifiedBytes = 0;
            final PlanAnalysis ev;
            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(ctx)) {
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                final BatchExecution exec = bf.getOpenedExecutionForTesting();
                final DriverSegment seg = exec.getSegmentForTesting(0);
                Assert.assertNotNull(seg);
                for (int i = 0, n = seg.getActiveDriverCount(); i < n; i++) {
                    densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                }
                ev = metrics.metrics();
            }
            TestUtils.assertEquals(sql, expected, actual);
            Assert.assertEquals("native sparse densification must not pollute windowCopiedBytes: " + sql, 0L, ev.getMetric(Metric.WINDOW_COPIED_BYTES));
            if (isDensificationExpected) {
                Assert.assertTrue("expected densifiedBytes > 0 for sparse query: " + sql, densifiedBytes > 0);
            } else {
                Assert.assertEquals("expected zero densification when not expected: " + sql, 0L, densifiedBytes);
            }
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext ctx, QueryEngine mode, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(mode);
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

    private static void runSyntheticChainedSegment(
            CairoEngine db,
            SqlExecutionContext baseCtx,
            int driverCount,
            int totalMorsels,
            boolean isEarlyStop,
            boolean isCancelMidway
    ) throws SqlException {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        final AtomicInteger remaining = new AtomicInteger(totalMorsels);
        final int rowsPerMorsel = 8;
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
                remaining.set(totalMorsels);
            }

            @Override
            public long calculateSize() {
                return (long) totalMorsels * rowsPerMorsel;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private final BatchView view = new BatchView(1);
                    private boolean isEmitted;

                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean canClaimAtOnce(int phase) {
                        return true;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (remaining.getAndDecrement() > 0) {
                            isEmitted = false;
                            return true;
                        }
                        return false;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (isEmitted) {
                            return null;
                        }
                        isEmitted = true;
                        view.getColumn(0).ofAbsent();
                        view.setRowCount(rowsPerMorsel);
                        return view;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };

        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            stages.add(new ObjList<>(0));
        }
        final SegmentRows rows = new SegmentRows(input, stages, ChainTraits.ofPhysical(new ObjList<>(0)), new SegmentSpec(), null);
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
        final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(db, driverCount).with(baseCtx.getSecurityContext());
        ctx.with(breaker);
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (DriverSegment segment = new DriverSegment(db.getConfiguration(), rows, metadata, BatchDelivery.unordered("s4-chain", "test"), false)) {
            try (BatchOpen open = new BatchOpen(ctx)) {
                segment.beginOpen(open);
                open.finish();
            }
            if (isCancelMidway) {
                int seen = 0;
                try {
                    BatchView batch;
                    while ((batch = segment.next()) != null) {
                        seen += batch.getRowCount();
                        if (seen >= 3 * rowsPerMorsel) {
                            breaker.cancel();
                        }
                    }
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCancellation());
                }
            } else if (isEarlyStop) {
                int batches = 0;
                while (batches < 3 && segment.next() != null) {
                    batches++;
                }
                Assert.assertEquals(3, batches);
                segment.stop();
            } else {
                long totalRows = 0;
                BatchView batch;
                while ((batch = segment.next()) != null) {
                    totalRows += batch.getRowCount();
                }
                Assert.assertEquals("driverCount=" + driverCount, (long) totalMorsels * rowsPerMorsel, totalRows);
            }
        }
    }
}
