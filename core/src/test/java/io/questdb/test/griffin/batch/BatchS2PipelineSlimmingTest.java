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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.scan.MorselSource;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Regression tests for Stream S2 pipeline slimming, 1T fast-path upgrades, {@code baseWindowBytes} sync,
 * deterministic small-{@code LIMIT} static-1T routing, lazy {@code FrameStorages}, {@code ParkedPageEvictor},
 * {@code LeaseDrainer}, and {@code MorselSource.tryBindSingleFrame}.
 */
public class BatchS2PipelineSlimmingTest extends AbstractCairoTest {

    /**
     * Verifies that {@code DriverSegment} skips opening {@code BufferPool}, {@code StageOutputs}, and
     * {@code WindowCopier} for 1T {@code local != null} executions ({@code GROUP BY}, unkeyed aggregates,
     * {@code ORDER BY ... LIMIT}, {@code DISTINCT}, and {@code HashJoin} build), across multi-frame tables,
     * memory limits, and multi-worker-to-1T factory reuse.
     */
    @Test(timeout = 60_000)
    public void testLocalSinkSingleThreadSkipsBufferPoolStageOutputsAndWindowCopier() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 500);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ls AS (
                        SELECT x id, (x % 37)::INT k, (x * 1.5) v, ('s' || (x % 11))::SYMBOL sym,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE ls_dim AS (
                        SELECT (x % 37)::INT k, x w, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long[] lsCnt = new long[37];
            final double[] lsSumV = new double[37];
            final long[] lsMaxId = new long[37];
            for (int x = 1; x <= 8_000; x++) {
                final int k = x % 37;
                lsCnt[k]++;
                lsSumV[k] += x * 1.5;
                lsMaxId[k] = x;
            }
            final long[] dimCnt = new long[37];
            final long[] dimSumW = new long[37];
            for (int x = 1; x <= 3_000; x++) {
                final int k = x % 37;
                dimCnt[k]++;
                dimSumW[k] += x;
            }
            final StringSink expLsGroup = new StringSink();
            expLsGroup.put("k\tcount\tsum\tmax\n");
            final StringSink expLsJoin = new StringSink();
            expLsJoin.put("k\tsum\n");
            for (int k = 0; k < 37; k++) {
                expLsGroup.put(k).put('\t').put(lsCnt[k]).put('\t').put(lsSumV[k]).put('\t').put(lsMaxId[k]).put('\n');
                expLsJoin.put(k).put('\t').put(dimCnt[k] * lsSumV[k] + lsCnt[k] * (double) dimSumW[k]).put('\n');
            }
            final String[] sortedSyms11 = {"s0", "s1", "s10", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9"};
            final StringSink expLsDistinct = new StringSink();
            expLsDistinct.put("k\tsym\n");
            for (int k = 0; k < 37; k++) {
                for (String sym : sortedSyms11) {
                    expLsDistinct.put(k).put('\t').put(sym).put('\n');
                }
            }

            final String[][] queries = {
                    {"SELECT k, count(), sum(v), max(id) FROM ls GROUP BY k ORDER BY k", expLsGroup.toString()},
                    {"SELECT count(), sum(v), min(id), max(id) FROM ls WHERE id > 100", "count\tsum\tmin\tmax\n7900\t4.7998425E7\t101\t8000\n"},
                    {"SELECT DISTINCT k, sym FROM ls ORDER BY k, sym", expLsDistinct.toString()},
                    {"SELECT /*+ leading(ls ls_dim) */ ls.k, sum(ls.v + ls_dim.w) FROM ls JOIN ls_dim ON ls.k = ls_dim.k GROUP BY ls.k ORDER BY ls.k", expLsJoin.toString()},
            };

            for (String[] tc : queries) {
                final String sql = tc[0];
                final String expected = tc[1];
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final StringSink actual = new StringSink();
                    final PlanAnalysis ev;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int checkedSegments = 0;
                        DriverSegment seg;
                        while ((seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(checkedSegments)) != null) {
                            final BatchDriver driver0 = seg.getDriverForTesting(0);
                            Assert.assertFalse(sql + " seg=" + checkedSegments + " local 1T must skip BufferPool", BatchTestHooks.isPoolOpen(seg));
                            Assert.assertFalse(sql + " seg=" + checkedSegments + " local 1T must skip StageOutputs", BatchTestHooks.isStageOutputsOpen(driver0));
                            Assert.assertFalse(sql + " seg=" + checkedSegments + " local 1T must skip WindowCopier", driver0.isWindowCopierOpenForTesting());
                            checkedSegments++;
                        }
                        Assert.assertTrue(sql + " expected at least one DriverSegment", checkedSegments > 0);
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        ev = metrics.metrics();
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql + " freshColumns", 0, ev.getMetric(Metric.FRESH_COLUMNS));
                    Assert.assertEquals(sql + " freshMappings", 0, ev.getMetric(Metric.FRESH_MAPPINGS));
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }

            // Verify multi-worker -> 1T -> multi-worker reuse on the same compiled factory with memory limit.
            final TestWorkerPool pool = new TestWorkerPool("s2-local", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (db, compiler, ctx) -> {
                db.execute("CREATE TABLE ls2 AS (SELECT x id, (x % 29)::INT k, x::DOUBLE v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                final long[] ls2Cnt = new long[29];
                final double[] ls2SumV = new double[29];
                for (int x = 1; x <= 25_000; x++) {
                    final int k = x % 29;
                    ls2Cnt[k]++;
                    ls2SumV[k] += x;
                }
                final StringSink expLs2Group = new StringSink();
                expLs2Group.put("k\tcount\tsum\n");
                for (int k = 0; k < 29; k++) {
                    expLs2Group.put(k).put('\t').put(ls2Cnt[k]).put('\t').put(ls2SumV[k]).put('\n');
                }
                final StringSink expLs2Order = new StringSink();
                expLs2Order.put("id\tk\tv\n");
                for (int x = 25_000; x >= 1; x--) {
                    expLs2Order.put((long) x).put('\t').put(x % 29).put('\t').put((double) x).put('\n');
                }
                final String[][] multiToSingleQueries = {
                        {"SELECT k, count(), sum(v) FROM ls2 GROUP BY k ORDER BY k", expLs2Group.toString()},
                        {"SELECT id, k, v FROM ls2 ORDER BY v DESC", expLs2Order.toString()},
                };
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                try {
                    for (String[] tc : multiToSingleQueries) {
                        final String sql = tc[0];
                        final String expected = tc[1];
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                             SqlExecutionContextImpl oneThread = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                            oneThread.setQueryEngine(QueryEngine.BATCH);
                            TestUtils.assertEquals("parallel run 1 " + sql, expected, rows(factory, ctx));
                            final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                            try (RecordCursor cursor = factory.getCursor(oneThread)) {
                                final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                                Assert.assertFalse("1T reuse must skip BufferPool " + sql, BatchTestHooks.isPoolOpen(seg));
                                Assert.assertFalse("1T reuse must skip StageOutputs " + sql, BatchTestHooks.isStageOutputsOpen(seg.getDriverForTesting(0)));
                                Assert.assertFalse("1T reuse must skip WindowCopier " + sql, seg.getDriverForTesting(0).isWindowCopierOpenForTesting());
                                final StringSink sink = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                                TestUtils.assertEquals("1T reuse run " + sql, expected, sink);
                            }
                            TestUtils.assertEquals("parallel run 2 " + sql, expected, rows(factory, ctx));
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }, configuration, LOG);
        });
    }

    /**
     * Verifies that {@code routeSmallLimitToAlone()} updates {@code BatchDriver.baseWindowBytes} when switching from
     * multi-driver {@code OrderedGather} to single-driver {@code ReadyGather} on a Parquet table under a memory limit,
     * so subsequent real budget refreshes during Parquet decoding do not revert the source window limit to the stale
     * multi-driver {@code OrderedGather} value.
     */
    @Test(timeout = 60_000)
    public void testUpdateWindowByteLimitPreservesBaseWindowBytesAcrossRefresh() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_000);
        final TestWorkerPool pool = new TestWorkerPool("s2-wbl", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE wbl AS (
                        SELECT x id, rpad(x::VARCHAR, 64, '.') v,
                               ((x - 1) / 4_000 * 86_400_000_000L + (x - 1) % 4_000)::TIMESTAMP ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            db.execute("ALTER TABLE wbl CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);

            final String multiSql = "SELECT id, v FROM wbl WHERE id > 10";
            final String limitSql = "SELECT id, v FROM wbl LIMIT 1_500";
            final StringSink expectedLimitSink = new StringSink();
            expectedLimitSink.put("id\tv\n");
            for (int x = 1; x <= 1_500; x++) {
                final String s = Integer.toString(x);
                expectedLimitSink.put(s).put('\t').put(s);
                for (int p = s.length(); p < 64; p++) {
                    expectedLimitSink.put('.');
                }
                expectedLimitSink.put('\n');
            }
            final String expectedLimit = expectedLimitSink.toString();

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
            try {
                // Measure the multi-driver OrderedGather decode window limit under the same 16 MiB memory limit.
                final long multiDriverWindowBytes;
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory multiFactory = compiler.compile(multiSql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) multiFactory.getBaseFactory();
                    try (RecordCursor cursor = multiFactory.getCursor(ctx)) {
                        final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                        Assert.assertTrue("expected multi-driver OrderedGather baseline", seg.getActiveDriverCount() > 1);
                        multiDriverWindowBytes = BatchTestHooks.getBaseWindowBytes(seg.getDriverForTesting(0));
                        Assert.assertTrue("expected positive multi-driver baseWindowBytes", multiDriverWindowBytes > 0);
                        Assert.assertTrue(cursor.hasNext());
                    }
                }

                // Unfiltered small LIMIT starts with multi-driver OrderedGather in openDrivers(), then
                // LimitOperator -> DriverSegment.limitRows() -> routeSmallLimitToAlone() switches delivery to
                // 1-driver ReadyGather and calls driver0.updateWindowByteLimit(delivery.decodeWindowBytes()).
                try (RecordCursorFactory limitFactory = compiler.compile(limitSql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) limitFactory.getBaseFactory();
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = limitFactory.getCursor(ctx)) {
                        final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                        final BatchDriver driver0 = seg.getDriverForTesting(0);
                        Assert.assertEquals("routeSmallLimitToAlone must reduce to 1 driver", 1, seg.getActiveDriverCount());
                        Assert.assertTrue("routeSmallLimitToAlone must enable isAloneOpen", seg.isAloneOpenForTesting());
                        final long singleWindowBytes = BatchTestHooks.getDeliveryDecodeWindowBytes(seg);
                        Assert.assertTrue(
                                "1-driver window limit (" + singleWindowBytes + ") must exceed multi-driver limit (" + multiDriverWindowBytes + ')',
                                singleWindowBytes > multiDriverWindowBytes
                        );
                        Assert.assertEquals("routeSmallLimitToAlone must sync baseWindowBytes", singleWindowBytes, BatchTestHooks.getBaseWindowBytes(driver0));
                        Assert.assertEquals("routeSmallLimitToAlone must sync source warm limit", singleWindowBytes, BatchTestHooks.getWarmByteLimit(driver0));

                        // Drain all 1,500 rows: Parquet decoding runs admitPages() -> holdPages() -> updateWindowByteLimit()
                        // and leaveMorsel() -> updateWindowByteLimit() for real.
                        CursorPrinter.println(cursor, limitFactory.getMetadata(), actual);

                        Assert.assertTrue("Parquet scan must have opened FrameStorages", BatchTestHooks.isStoragesOpen(driver0));
                        Assert.assertEquals("baseWindowBytes must persist across real budget refreshes", singleWindowBytes, BatchTestHooks.getBaseWindowBytes(driver0));
                        final long refreshedWarmLimit = BatchTestHooks.getWarmByteLimit(driver0);
                        Assert.assertTrue(
                                "refreshed warm limit (" + refreshedWarmLimit + ") must not revert to stale multi-driver limit (" + multiDriverWindowBytes + ')',
                                refreshedWarmLimit > multiDriverWindowBytes && refreshedWarmLimit <= singleWindowBytes
                        );
                    }
                    TestUtils.assertEquals(limitSql, expectedLimit, actual);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    /**
     * Verifies deterministic small-{@code LIMIT} static-1T routing ({@code rowLimit <= 2_048}, unfiltered projection):
     * routes directly to static 1T before {@code startDrivers()} with zero fiber launches, stays parallel for
     * {@code LIMIT 2_049} and filtered {@code WHERE ... LIMIT 5}, and handles bind-variable factory reuse cleanly.
     */
    @Test(timeout = 60_000)
    public void testDeterministicSmallLimitRoutesToStaticSingleThread() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_000);
        final TestWorkerPool pool = new TestWorkerPool("s2-limit", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            final FiberRuntime runtime = pool.getFiberRuntime();
            db.execute("""
                    CREATE TABLE lim_t AS (
                        SELECT x id, ('s' || (x % 13))::SYMBOL sym, x::DOUBLE v,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final Object[][] staticSmallQueries = {
                    {"SELECT id, sym, v FROM lim_t LIMIT 5", 1L, 5L},
                    {"SELECT id, sym, v FROM lim_t LIMIT 2_048", 1L, 2_048L},
                    {"SELECT id, sym, v FROM lim_t LIMIT 40_000, 40_015", 40_001L, 40_015L},
                    {"SELECT id, sym, v FROM lim_t LIMIT -5", 79_996L, 80_000L},
                    {"SELECT id, sym, v FROM lim_t LIMIT -2_048", 77_953L, 80_000L},
                    {"SELECT id, sym, v FROM lim_t LIMIT 0", 1L, 0L},
            };
            ctx.setQueryEngine(QueryEngine.BATCH);
            for (Object[] tc : staticSmallQueries) {
                final String sql = (String) tc[0];
                final String expected = expectedIdSymVRange((Long) tc[1], (Long) tc[2], 13);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                        if (!sql.endsWith("LIMIT 0")) {
                            Assert.assertEquals(sql + " activeDrivers", 1, seg.getActiveDriverCount());
                            Assert.assertTrue(sql + " isAloneOpen", seg.isAloneOpenForTesting());
                            Assert.assertFalse(sql + " must not use lead path", BatchTestHooks.isLeading(seg));
                        }
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql + " must launch zero fibers", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // Boundary: LIMIT 2_049 (> BATCH_ROW_COUNT) and filtered LIMIT 5 stay multi-driver.
            final Object[][] parallelCases = {
                    {"SELECT id, sym, v FROM lim_t LIMIT 2_049", 1L, 2_049L},
                    {"SELECT id, sym, v FROM lim_t WHERE id > 10 LIMIT 5", 11L, 15L},
            };
            for (Object[] tc : parallelCases) {
                final String parallelSql = (String) tc[0];
                final String expected = expectedIdSymVRange((Long) tc[1], (Long) tc[2], 13);
                try (RecordCursorFactory factory = compiler.compile(parallelSql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                        Assert.assertTrue(parallelSql + " must keep parallel drivers, got " + seg.getActiveDriverCount(),
                                seg.getActiveDriverCount() > 1);
                    }
                    TestUtils.assertEquals(parallelSql, expected, actual);
                }
            }

            // Same compiled factory reused across small, large, zero, negative, and boundary bind limits.
            final String bindSql = "SELECT id, sym, v FROM lim_t LIMIT $1";
            final BindVariableService binds = ctx.getBindVariableService();
            try (RecordCursorFactory factory = compiler.compile(bindSql, ctx).getRecordCursorFactory()) {
                for (long limit : new long[]{5, 10_000, 0, -5, 2_048, 2_049, 12, -2_048, -3_000}) {
                    binds.clear();
                    binds.setLong(0, limit);
                    final String expected = limit == 0
                            ? expectedIdSymVRange(1, 0, 13)
                            : limit > 0
                              ? expectedIdSymVRange(1, limit, 13)
                              : expectedIdSymVRange(80_000 + limit + 1, 80_000, 13);
                    final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final String actual = rows(factory, ctx);
                    TestUtils.assertEquals("bind limit=" + limit, expected, actual);
                    if (Math.abs(limit) <= 2_048) {
                        Assert.assertEquals("bind limit=" + limit + " must launch zero fibers",
                                launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    }
                }
            }

            // Static small LIMIT under a memory limit works cleanly too.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try {
                final String expected = expectedIdSymVRange(1, 100, 13);
                TestUtils.assertEquals("memory-limited small LIMIT", expected, rowsBatch(compiler, ctx, "SELECT id, sym, v FROM lim_t LIMIT 100"));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    /**
     * Verifies lazy {@code MorselSource.storages} (0 {@code MorselStoragePool} opens on pure native mmap, lazy open
     * on mixed native+Parquet, Parquet ASOF {@code viewFrame}, and indexed/{@code LATEST ON} scans), direct symbol
     * table reads on {@code isAloneOpen}, and lock-free multi-phase {@code openPhasesAlone} on {@code FULL JOIN}.
     */
    @Test(timeout = 60_000)
    public void testLazyFrameStoragesDirectSymbolsAndLockFreeMultiPhaseAlone() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 500);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE nat AS (
                        SELECT x id, ('s' || (x % 17))::SYMBOL sym, x::DOUBLE v,
                               timestamp_sequence('2024-01-01', 100_000_000) ts
                        FROM long_sequence(6_000)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE rhs AS (
                        SELECT (x * 2) id, ('r' || (x % 7))::SYMBOL rsym, x * 10.0 rv,
                               timestamp_sequence('2024-01-01', 100_000_000) ts
                        FROM long_sequence(3_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // 1) Pure native multi-frame 1T scan: storages never opened, direct symbol table read works.
            final String natSql = "SELECT id, sym, v FROM nat WHERE id > 5";
            final String expectedNat = expectedIdSymVRange(6, 6_000, 17);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(natSql)) {
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actual = new StringSink();
                final PlanAnalysis ev;
                final DriverSegment closedSeg;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    closedSeg = seg;
                    final BatchDriver driver0 = seg.getDriverForTesting(0);
                    final SymbolTable clonedSym = cursor.newSymbolTable(1);
                    try {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        Assert.assertFalse("pure native mmap must not open FrameStorages", BatchTestHooks.isStoragesOpen(driver0));
                        TestUtils.assertEquals("s1", clonedSym.valueOf(0));
                    } finally {
                        Misc.freeIfCloseable(clonedSym);
                    }
                    ev = metrics.metrics();
                }
                Assert.assertNull("closed segment must return null SymbolTable", closedSeg.getSymbolTable(1));
                TestUtils.assertEquals(natSql, expectedNat, actual);
                Assert.assertEquals("builtStorages must be 0 on native mmap", 0, ev.getMetric(Metric.BUILT_STORAGES));
                Assert.assertEquals("freshStorages must be 0 on native mmap", 0, ev.getMetric(Metric.FRESH_STORAGES));
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }

            // 2) Indexed lookup & LATEST ON over native table (lazily opens storages for index/latest selections).
            final StringSink expectedS3 = new StringSink();
            expectedS3.put("id\tsym\tv\n");
            for (int x = 3; x <= 6_000; x += 17) {
                expectedS3.put((long) x).put("\ts3\t").put((double) x).put('\n');
            }
            TestUtils.assertEquals(expectedS3.toString(), rowsBatch("SELECT id, sym, v FROM nat WHERE sym = 's3' ORDER BY id"));

            final String[] syms17 = new String[17];
            for (int r = 0; r < 17; r++) {
                syms17[r] = "s" + r;
            }
            Arrays.sort(syms17);
            final StringSink expectedLatest = new StringSink();
            expectedLatest.put("id\tsym\tv\n");
            for (String s : syms17) {
                final int r = Integer.parseInt(s.substring(1));
                int last = 6_000;
                while (last % 17 != r) {
                    last--;
                }
                expectedLatest.put((long) last).put('\t').put(s).put('\t').put((double) last).put('\n');
            }
            TestUtils.assertEquals(expectedLatest.toString(), rowsBatch("SELECT id, sym, v FROM nat LATEST ON ts PARTITION BY sym ORDER BY sym"));

            // 3) Multi-phase FULL JOIN exercising lock-free MorselScheduler.openPhasesAlone / skipToAlone / stopAlone.
            final StringSink expectedFullJoin = new StringSink();
            expectedFullJoin.put("id\tsym\trsym\trv\n");
            final HashMap<String, String> fullJoinOracle = new HashMap<>();
            for (int rx = 3_001; rx <= 3_500; rx++) {
                final double rv = rx * 10.0;
                expectedFullJoin.put("null\t\tr").put(rx % 7).put('\t').put(rv).put('\n');
                fullJoinOracle.put("null\t" + rv, "1");
            }
            for (int x = 1; x <= 6_000; x++) {
                if (x % 2 == 0) {
                    final int rx = x / 2;
                    final double rv = rx * 10.0;
                    expectedFullJoin.put((long) x).put("\ts").put(x % 17).put("\tr").put(rx % 7).put('\t').put(rv).put('\n');
                    fullJoinOracle.put(x + "\t" + rv, "1");
                } else {
                    expectedFullJoin.put((long) x).put("\ts").put(x % 17).put("\t\tnull\n");
                    fullJoinOracle.put(x + "\tnull", "1");
                }
            }
            TestUtils.assertEquals(
                    expectedFullJoin.toString(),
                    rowsBatch("SELECT nat.id, nat.sym, rhs.rsym, rhs.rv FROM nat FULL JOIN rhs ON nat.id = rhs.id ORDER BY nat.id, rhs.rv")
            );
            final String limit20Full = rowsBatch("SELECT nat.id, rhs.rv FROM nat FULL JOIN rhs ON nat.id = rhs.id LIMIT 20");
            final String[] limit20Lines = limit20Full.split("\n");
            Assert.assertEquals("header + 20 rows", 21, limit20Lines.length);
            TestUtils.assertEquals("id\trv", limit20Lines[0]);
            final HashSet<String> seenLimit20 = new HashSet<>();
            for (int i = 1; i < limit20Lines.length; i++) {
                Assert.assertTrue("duplicate FULL JOIN LIMIT 20 row: " + limit20Lines[i], seenLimit20.add(limit20Lines[i]));
                Assert.assertTrue("unexpected FULL JOIN LIMIT 20 row: " + limit20Lines[i], fullJoinOracle.containsKey(limit20Lines[i]));
            }

            // 4) Mixed native-then-Parquet scan: convert a later partition ('2024-01-05') so native partitions
            //    '2024-01-01'..'2024-01-04' execute first with FrameStorages closed, and lazy open triggers mid-scan
            //    only when execution reaches the Parquet partition.
            execute("ALTER TABLE nat CONVERT PARTITION TO PARQUET LIST '2024-01-05'");
            execute("ALTER TABLE rhs CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            final String mixedSql = "SELECT id, sym, v FROM nat WHERE id > 5";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(mixedSql)) {
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actual = new StringSink();
                try (BatchMetrics midEv = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    final BatchDriver driver0 = seg.getDriverForTesting(0);
                    CursorPrinter.println(factory.getMetadata(), actual);
                    int nativeRead = 0;
                    while (nativeRead < 1_000 && cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        nativeRead++;
                    }
                    Assert.assertEquals("expected 1,000 rows from leading native partitions", 1_000, nativeRead);
                    Assert.assertFalse(
                            "native morsels before Parquet partition 2024-01-05 must keep FrameStorages closed",
                            BatchTestHooks.isStoragesOpen(driver0)
                    );
                    Assert.assertEquals("builtStorages must stay 0 before Parquet partition", 0, midEv.get(Metric.BUILT_STORAGES));
                    Assert.assertEquals("freshStorages must stay 0 before Parquet partition", 0, midEv.get(Metric.FRESH_STORAGES));

                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    }
                    Assert.assertTrue("Parquet partition 2024-01-05 must lazily open FrameStorages", BatchTestHooks.isStoragesOpen(driver0));
                }
                TestUtils.assertEquals(mixedSql, expectedNat, actual);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expectedAsof = new StringSink();
            expectedAsof.put("id\tsym\trv\tts\n");
            for (int x = 1; x <= 6_000; x++) {
                final int rx = Math.min(x, 3_500);
                expectedAsof.put((long) x).put("\ts").put(x % 17).put('\t').put(rx * 10.0).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expectedAsof, baseTs + (x - 1L) * 100_000_000L);
                expectedAsof.put('\n');
            }
            final String asofSql = "SELECT nat.id, nat.sym, rhs.rv, nat.ts FROM nat ASOF JOIN rhs";
            TestUtils.assertEquals(asofSql, expectedAsof.toString(), rowsBatch(asofSql));
        });
    }

    /**
     * Exercises {@code ParkedPageEvictor} and {@code LeaseDrainer} across both {@code OrderedGather} and
     * {@code ReadyGather} under concurrent multi-segment decode-page eviction and concurrent stop/close races.
     */
    @Test(timeout = 60_000)
    public void testParkedPageEvictorAndLeaseDrainerConcurrentEvictionAndStop() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
        final TestWorkerPool pool = new TestWorkerPool("s2-evict", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE pq_a AS (
                        SELECT x id, (x % 200)::INT k, rpad('a' || x, 160, '.')::VARCHAR v,
                               ((x - 1) / 8_000 * 86_400_000_000L + (x - 1) % 8_000)::TIMESTAMP ts
                        FROM long_sequence(48_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            db.execute("""
                    CREATE TABLE pq_b AS (
                        SELECT x id, (x % 200)::INT k, rpad('b' || x, 160, '.')::VARCHAR v,
                               ((x - 1) / 8_000 * 86_400_000_000L + (x - 1) % 8_000)::TIMESTAMP ts
                        FROM long_sequence(48_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            db.execute("ALTER TABLE pq_a CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
            db.execute("ALTER TABLE pq_b CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);

            // Multi-segment queries under tight memory limit exercising both OrderedGather and ReadyGather
            // ParkedPageEvictor + LeaseDrainer concurrently.
            final String[] queries = {
                    // OrderedGather + ASOF frame lookup decode-page eviction
                    "SELECT pq_a.id, pq_a.k, pq_b.id bid, length(pq_a.v) + length(pq_b.v) len FROM pq_a ASOF JOIN pq_b ON (k) WHERE pq_a.id % 5 = 0",
                    // ReadyGather (unordered UNION ALL feeding outer aggregate) + concurrent eviction
                    "SELECT count(), sum(len) FROM (SELECT id, length(v) len FROM pq_a WHERE id % 3 = 0 UNION ALL SELECT id, length(v) len FROM pq_b WHERE id % 3 = 0)",
                    // OrderedGather early LIMIT stop + LeaseDrainer drain outside lock
                    "SELECT pq_a.id, pq_a.v FROM pq_a WHERE pq_a.id % 7 = 0 LIMIT 150",
                    // ReadyGather early cancel/stop after first batch
                    "SELECT pq_a.id, pq_a.v FROM pq_a UNION ALL SELECT pq_b.id, pq_b.v FROM pq_b LIMIT 150",
            };

            final StringSink exp0 = new StringSink();
            exp0.put("id\tk\tbid\tlen\n");
            for (int x = 5; x <= 48_000; x += 5) {
                exp0.put((long) x).put('\t').put(x % 200).put('\t').put((long) x).put("\t320\n");
            }
            final StringSink exp2 = new StringSink();
            exp2.put("id\tv\n");
            for (int i = 1; i <= 150; i++) {
                final int x = i * 7;
                exp2.put((long) x).put('\t');
                appendRpad(exp2, "a" + x, 160, '.');
                exp2.put('\n');
            }
            final StringSink exp3 = new StringSink();
            exp3.put("id\tv\n");
            for (int x = 1; x <= 150; x++) {
                exp3.put((long) x).put('\t');
                appendRpad(exp3, "a" + x, 160, '.');
                exp3.put('\n');
            }
            final String[] expected = {
                    exp0.toString(),
                    "count\tsum\n32000\t5120000\n",
                    exp2.toString(),
                    exp3.toString(),
            };

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try {
                for (int i = 0; i < queries.length; i++) {
                    TestUtils.assertEquals("evict q" + i, expected[i], rowsBatch(compiler, ctx, queries[i]));
                }

                // Deterministic latch-synchronized concurrent stop + cancel while drivers are actively parking in gather.
                final AtomicInteger parkedEvents = new AtomicInteger();
                final CountDownLatch firstPark = new CountDownLatch(1);
                db.getBatchTestHooks().setGatherWaitObserver(waiters -> {
                    if (waiters > 0 && parkedEvents.incrementAndGet() == 1) {
                        firstPark.countDown();
                    }
                });
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
                ((SqlExecutionContextImpl) ctx).with(breaker);
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT id, v FROM pq_a WHERE id % 2 = 0", ctx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        // Trigger concurrent cancellation once a producer parks or immediately if all batches fit.
                        final CountDownLatch cancelDone = new CountDownLatch(1);
                        final AtomicReference<Throwable> cancelErr = new AtomicReference<>();
                        final Thread canceller = new Thread(() -> {
                            try {
                                firstPark.await(5, TimeUnit.SECONDS);
                                breaker.cancel();
                            } catch (Throwable th) {
                                cancelErr.set(th);
                            } finally {
                                cancelDone.countDown();
                            }
                        }, "s2-canceller");
                        canceller.start();
                        boolean wasCancelled = false;
                        try {
                            int read = 1;
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                                read++;
                                if (read == 16) {
                                    // Unblock canceller if single-pass reached row 16 before any gather park
                                    firstPark.countDown();
                                    Assert.assertTrue(cancelDone.await(5, TimeUnit.SECONDS));
                                }
                            }
                        } catch (Throwable th) {
                            Assert.assertTrue("expected CairoException interruption, got " + th, th instanceof CairoException e && e.isInterruption());
                            wasCancelled = true;
                        } finally {
                            firstPark.countDown();
                            Assert.assertTrue(cancelDone.await(10, TimeUnit.SECONDS));
                            canceller.join(10_000);
                            Assert.assertNull(cancelErr.get());
                            breaker.reset();
                        }
                        Assert.assertTrue("expected cancellation interruption to abort scan", wasCancelled);
                    }
                    // Subsequent execution on the same factory succeeds with exact row count after concurrent stop/cancel.
                    int count = 0;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                            count++;
                        }
                    }
                    Assert.assertEquals(24_000, count);
                } finally {
                    db.getBatchTestHooks().setGatherWaitObserver(null);
                    ((SqlExecutionContextImpl) ctx).with((SqlExecutionCircuitBreaker) null);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    /**
     * Verifies {@link MorselSource#tryBindSingleFrame} across 10-SYMBOL tables, {@code toTop()} reuse,
     * {@code newSymbolTable()}, {@code touch()}, table growth/shrinkage across the 2,048-row single-frame boundary,
     * and transition to Parquet on the same compiled factory.
     */
    @Test(timeout = 60_000)
    public void testSingleFrameAbsorptionSymbolTableAndLifecycleTransitions() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sym10 AS (
                        SELECT
                            x id,
                            ('a' || (x % 5))::SYMBOL s0, ('b' || (x % 5))::SYMBOL s1,
                            ('c' || (x % 5))::SYMBOL s2, ('d' || (x % 5))::SYMBOL s3,
                            ('e' || (x % 5))::SYMBOL s4, ('f' || (x % 5))::SYMBOL s5,
                            ('g' || (x % 5))::SYMBOL s6, ('h' || (x % 5))::SYMBOL s7,
                            ('i' || (x % 5))::SYMBOL s8, ('j' || (x % 5))::SYMBOL s9,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final StringSink expGt3 = new StringSink();
            expGt3.put("n\ts0\ts9\n");
            for (int x = 4; x <= 10; x++) {
                expGt3.put((long) (x + 1)).put("\ta").put(x % 5).put("\tj").put(x % 5).put('\n');
            }
            final String[][] queries = {
                    {"SELECT * FROM sym10", expectedSym10FullRange(1, 10)},
                    {"SELECT id + 1 n, s0, s9 FROM sym10 WHERE id > 3", expGt3.toString()},
                    {"SELECT count(), sum(id) FROM sym10", "count\tsum\n10\t55\n"},
                    {"SELECT * FROM sym10 LIMIT 4", expectedSym10FullRange(1, 4)},
                    {"SELECT * FROM sym10 LIMIT -4", expectedSym10FullRange(7, 10)},
                    {"SELECT touch(SELECT * FROM sym10)", "touch\n{\"data_pages\": 12, \"index_key_pages\":0, \"index_values_pages\": 0}\n"},
            };
            for (String[] tc : queries) {
                TestUtils.assertEquals(tc[0], tc[1], rowsBatch(tc[0]));
            }

            // Transition same compiled factory: 10 rows (single-frame) -> 2,048 rows (single-frame) ->
            // 2,049 rows (multi-batch) -> 0 rows (empty) -> 5 rows (single-frame) -> Parquet (decoded).
            final String sql = "SELECT id, s0, s9 FROM sym10";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                // 10 rows + toTop + newSymbolTable
                final String expected10 = expectedSym10ProjectionRange(1, 10);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final SymbolTable sym0 = cursor.newSymbolTable(1);
                    try {
                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals("10 rows pass 1", expected10, pass1);
                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals("10 rows pass 2", expected10, pass2);
                        Assert.assertNotNull(sym0.valueOf(0));
                    } finally {
                        Misc.freeIfCloseable(sym0);
                    }
                }

                // Grow to 2,048 rows (exact single-frame upper bound)
                execute("""
                        INSERT INTO sym10
                        SELECT x + 10,
                               ('a' || ((x + 10) % 5))::SYMBOL, ('b' || ((x + 10) % 5))::SYMBOL,
                               ('c' || ((x + 10) % 5))::SYMBOL, ('d' || ((x + 10) % 5))::SYMBOL,
                               ('e' || ((x + 10) % 5))::SYMBOL, ('f' || ((x + 10) % 5))::SYMBOL,
                               ('g' || ((x + 10) % 5))::SYMBOL, ('h' || ((x + 10) % 5))::SYMBOL,
                               ('i' || ((x + 10) % 5))::SYMBOL, ('j' || ((x + 10) % 5))::SYMBOL,
                               ('2024-01-01'::TIMESTAMP + (x + 10) * 1_000_000L)
                        FROM long_sequence(2_038)""");
                final String expected2048 = expectedSym10ProjectionRange(1, 2_048);
                TestUtils.assertEquals("2048 rows", expected2048, rows(factory, sqlExecutionContext));

                // Grow to 2,049 rows (exceeds single-frame batch limit)
                execute("INSERT INTO sym10 VALUES (2049, 'a4', 'b4', 'c4', 'd4', 'e4', 'f4', 'g4', 'h4', 'i4', 'j4', '2024-01-01T01:00:00.000000Z')");
                final String expected2049 = expectedSym10ProjectionRange(1, 2_049);
                TestUtils.assertEquals("2049 rows", expected2049, rows(factory, sqlExecutionContext));

                // Truncate to 0 rows
                execute("TRUNCATE TABLE sym10");
                TestUtils.assertEquals("0 rows", "id\ts0\ts9\n", rows(factory, sqlExecutionContext));

                // Re-insert 5 rows (back to single-frame) and convert partition to Parquet (exits single-frame cleanly)
                execute("""
                        INSERT INTO sym10
                        SELECT x, 'a1'::SYMBOL, 'b1'::SYMBOL, 'c1'::SYMBOL, 'd1'::SYMBOL, 'e1'::SYMBOL,
                               'f1'::SYMBOL, 'g1'::SYMBOL, 'h1'::SYMBOL, 'i1'::SYMBOL, 'j1'::SYMBOL,
                               timestamp_sequence('2024-01-01', 1_000_000)
                        FROM long_sequence(5)""");
                final String expected5 = """
                        id\ts0\ts9
                        1\ta1\tj1
                        2\ta1\tj1
                        3\ta1\tj1
                        4\ta1\tj1
                        5\ta1\tj1
                        """;
                TestUtils.assertEquals("5 rows native", expected5, rows(factory, sqlExecutionContext));

                execute("INSERT INTO sym10 VALUES (6, 'a2', 'b2', 'c2', 'd2', 'e2', 'f2', 'g2', 'h2', 'i2', 'j2', '2024-01-02T00:00:00.000000Z')");
                execute("ALTER TABLE sym10 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                final String expectedParquet = expected5 + "6\ta2\tj2\n";
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actualParquet = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    CursorPrinter.println(cursor, factory.getMetadata(), actualParquet);
                    Assert.assertTrue("Parquet partition must lazily open FrameStorages", BatchTestHooks.isStoragesOpen(seg.getDriverForTesting(0)));
                }
                TestUtils.assertEquals("parquet after single-frame", expectedParquet, actualParquet);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    /**
     * Regression test for HIGH-2: reusing a compiled factory with a late {@code WHERE} filter across a whole-frame
     * Parquet execution (which enables {@code RangeSelection.isSamplingFilter}) and a subsequent native single-frame
     * execution must reset filter sampling state cleanly without stale sampling on the single-frame pass.
     */
    @Test(timeout = 60_000)
    public void testParquetToNativeSingleFrameFactoryReuseWithLateFilter() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE lf AS (
                        SELECT x id, (x % 50)::INT k, (x * 2.5) v1, rpad('p' || x, 32, '.') v2,
                               ('s' || (x % 7))::SYMBOL sym,
                               ((x - 1) / 400 * 86_400_000_000L + (x - 1) % 400 * 1_000_000L + '2024-01-01'::TIMESTAMP)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE lf CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // Full-table non-pushdownable 2-column late filter so TableScan.canReadSingleFrame() is eligible,
            // single-column Parquet DictionaryConjuncts cannot decide it, and the same compiled factory transitions
            // Parquet -> native single-frame -> Parquet without plan invalidation.
            final String sql = "SELECT id, k, v1, v2, sym FROM lf WHERE (k + (id % 3)::INT) = 2";
            final StringSink expectedParquetSink = new StringSink();
            expectedParquetSink.put("id\tk\tv1\tv2\tsym\n");
            for (int x = 1; x <= 500; x++) {
                final int k = x % 50;
                if (k + (x % 3) == 2) {
                    expectedParquetSink.put((long) x).put('\t').put(k).put('\t').put(x * 2.5).put('\t');
                    appendRpad(expectedParquetSink, "p" + x, 32, '.');
                    expectedParquetSink.put("\ts").put(x % 7).put('\n');
                }
            }
            final String expectedParquet = expectedParquetSink.toString();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();

                // Run 1a (Parquet whole-frame on closed partition 2024-01-01, early close after 1 row while
                // RangeSelection.isSamplingFilter == true)
                final DriverSegment seg1;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    seg1 = seg;
                    final BatchDriver driver0 = seg.getDriverForTesting(0);
                    Assert.assertFalse("Parquet pass must not bind single-frame", BatchTestHooks.isSingleFrame(seg));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    Assert.assertTrue("Parquet pass 1a must open FrameStorages", BatchTestHooks.isStoragesOpen(driver0));
                    Assert.assertTrue("whole Parquet frame must enable filter sampling", BatchTestHooks.isSamplingFilterRows(driver0));
                }
                Assert.assertNull("closed segment after Parquet pass must return null SymbolTable", seg1.getSymbolTable(4));

                // Run 1b (Parquet whole-frame, full scan)
                TestUtils.assertEquals("parquet full scan", expectedParquet, rows(factory, sqlExecutionContext));

                // Run 2 (same compiled factory after TRUNCATE + 12 native rows in 1 partition <= 2,048 -> isSingleFrame == true)
                execute("TRUNCATE TABLE lf");
                execute("""
                        INSERT INTO lf
                        SELECT x, (x % 3)::INT, x * 1.5, 'n' || x, ('s' || (x % 3))::SYMBOL,
                               timestamp_sequence('2024-01-03', 1_000_000)
                        FROM long_sequence(12)""");
                final String expectedNative = """
                        id\tk\tv1\tv2\tsym
                        1\t1\t1.5\tn1\ts1
                        4\t1\t6.0\tn4\ts1
                        7\t1\t10.5\tn7\ts1
                        10\t1\t15.0\tn10\ts1
                        """;
                final StringSink actualNative = new StringSink();
                final DriverSegment seg2;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    seg2 = seg;
                    final BatchDriver driver0 = seg.getDriverForTesting(0);
                    Assert.assertTrue("native 12-row table must bind isSingleFrame", BatchTestHooks.isSingleFrame(seg));
                    Assert.assertFalse("native single-frame must not report sampling before scan", BatchTestHooks.isSamplingFilterRows(driver0));
                    CursorPrinter.println(cursor, factory.getMetadata(), actualNative);
                    Assert.assertFalse("native single-frame must not open FrameStorages", BatchTestHooks.isStoragesOpen(driver0));
                    Assert.assertFalse("native single-frame must not report sampling after scan", BatchTestHooks.isSamplingFilterRows(driver0));
                }
                Assert.assertNull("closed segment after single-frame pass must return null SymbolTable", seg2.getSymbolTable(4));
                TestUtils.assertEquals("native single-frame reuse", expectedNative, actualNative);

                // Run 3 (same compiled factory after converting partition 2024-01-03 to Parquet -> !isSingleFrame)
                execute("INSERT INTO lf VALUES (13, 1, 19.5, 'n13', 's1', '2024-01-04T00:00:00.000000Z')");
                execute("ALTER TABLE lf CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                final String expectedParquet2 = expectedNative + "13\t1\t19.5\tn13\ts1\n";
                final StringSink actualParquet2 = new StringSink();
                final DriverSegment seg3;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    seg3 = seg;
                    final BatchDriver driver0 = seg.getDriverForTesting(0);
                    Assert.assertFalse("subsequent Parquet pass must not bind single-frame", BatchTestHooks.isSingleFrame(seg));
                    CursorPrinter.println(cursor, factory.getMetadata(), actualParquet2);
                    Assert.assertTrue("subsequent Parquet pass must lazily open FrameStorages", BatchTestHooks.isStoragesOpen(driver0));
                }
                Assert.assertNull("closed segment after Parquet reuse must return null SymbolTable", seg3.getSymbolTable(4));
                TestUtils.assertEquals("parquet reuse after single-frame", expectedParquet2, actualParquet2);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    /**
     * Regression test for HIGH-1: {@code HandedOutInput} reader segments (CTE fan-out) must never set
     * {@code isAloneOpen} or invoke lock-free {@code MorselScheduler.*Alone} methods while a 1T worker-fiber
     * producer mutates the scheduler under synchronization, including under early {@code stop()} and concurrent
     * cancellation.
     */
    @Test(timeout = 60_000)
    public void testHandedOutInputWithSingleThreadWorkerProducerAndCancel() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_000);
        final TestWorkerPool pool = new TestWorkerPool("s2-handed", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            db.execute("""
                    CREATE TABLE ho_t AS (
                        SELECT x id, (x % 97)::INT k, (x * 1.25) v,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            db.execute("""
                    CREATE TABLE ho_d AS (
                        SELECT (x % 97)::INT k, (x % 19)::INT w,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String[][] handedQueries = {
                    {
                            "WITH g AS (SELECT t.k, t.v, d.w FROM (SELECT * FROM ho_t LIMIT 4_000) t JOIN ho_d d ON t.k = d.k)"
                                    + " SELECT * FROM (SELECT w, sum(v) s FROM g GROUP BY w UNION ALL SELECT max(w), count(k) FROM g) ORDER BY 1, 2",
                            expectedHandedJoinUnion(4_000)
                    },
                    {
                            "WITH g AS (SELECT x % 1_000 k, sum(x) s FROM long_sequence(20_000) GROUP BY 1)"
                                    + " SELECT * FROM (SELECT k % 7 a, max(s) m FROM g GROUP BY 1 UNION ALL SELECT count(), min(s) FROM g) ORDER BY 1, 2",
                            expectedHandedGroupUnion()
                    },
            };

            ctx.setQueryEngine(QueryEngine.BATCH);
            for (String[] tc : handedQueries) {
                final String sql = tc[0];
                final String expected = tc[1];
                final String plan = rowsBatch(compiler, ctx, "EXPLAIN " + sql);
                Assert.assertTrue("expected handed-out plan for " + sql + "\n" + plan, plan.contains("handed out to 2 readers"));

                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        int handedSegments = 0;
                        int idx = 0;
                        DriverSegment seg;
                        while ((seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(idx++)) != null) {
                            if (BatchTestHooks.hasHandedInput(seg)) {
                                handedSegments++;
                                Assert.assertFalse(
                                        "HandedOutInput reader segment must never enable isAloneOpen: " + sql,
                                        seg.isAloneOpenForTesting()
                                );
                            }
                        }
                        Assert.assertTrue("expected at least one HandedOutInput segment: " + sql, handedSegments > 0);
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals(sql, expected, actual);

                    // Early stop after reading 1 row exercises stopDrivers() on HandedOutInput reader segments.
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    // Subsequent full execution on the same factory succeeds cleanly.
                    TestUtils.assertEquals("reuse after early stop " + sql, expected, rows(factory, ctx));
                }
            }

            // Concurrent cancellation while a 1T worker-fiber producer feeds HandedOutInput readers.
            final String cancelSql = "WITH g AS (SELECT t.k, t.v, d.w FROM (SELECT * FROM ho_t LIMIT 12_000) t JOIN ho_d d ON t.k = d.k)"
                    + " SELECT * FROM (SELECT w, sum(v) s FROM g GROUP BY w UNION ALL SELECT max(w), count(k) FROM g) ORDER BY 1, 2";
            final String expectedCancel = expectedHandedJoinUnion(12_000);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
            ((SqlExecutionContextImpl) ctx).with(breaker);
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(cancelSql, ctx).getRecordCursorFactory()) {
                final CountDownLatch started = new CountDownLatch(1);
                final CountDownLatch cancelDone = new CountDownLatch(1);
                final AtomicReference<Throwable> cancelErr = new AtomicReference<>();
                final Thread canceller = new Thread(() -> {
                    try {
                        started.await(5, TimeUnit.SECONDS);
                        breaker.cancel();
                    } catch (Throwable th) {
                        cancelErr.set(th);
                    } finally {
                        cancelDone.countDown();
                    }
                }, "s2-handed-canceller");
                canceller.start();
                boolean wasCancelled = false;
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                    started.countDown();
                    Assert.assertTrue(cancelDone.await(5, TimeUnit.SECONDS));
                    while (cursor.hasNext()) {
                        cursor.getRecord().getLong(0);
                    }
                } catch (Throwable th) {
                    Assert.assertTrue("expected CairoException interruption, got " + th, th instanceof CairoException e && e.isInterruption());
                    wasCancelled = true;
                } finally {
                    started.countDown();
                    Assert.assertTrue(cancelDone.await(10, TimeUnit.SECONDS));
                    canceller.join(10_000);
                    Assert.assertNull(cancelErr.get());
                    breaker.reset();
                }
                Assert.assertTrue("expected cancellation interruption on HandedOutInput query", wasCancelled);
                TestUtils.assertEquals("reuse after cancel", expectedCancel, rows(factory, ctx));
            } finally {
                ((SqlExecutionContextImpl) ctx).with((SqlExecutionCircuitBreaker) null);
            }
        }, configuration, LOG));
    }

    /**
     * Verifies {@code routeSmallLimitToAlone()} edge cases: {@code EXPANDING} operators ({@code UNNEST} and
     * {@code CROSS JOIN ... LIMIT 5}), filtered negative {@code LIMIT -5} (must stay multi-driver), and
     * {@code toTop()} / {@code DriverSegment.rewind()} after {@code routeSmallLimitToAlone()}.
     */
    @Test(timeout = 60_000)
    public void testSmallLimitRoutingEdgeCasesExpandingFilteredNegativeAndRewind() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_000);
        final TestWorkerPool pool = new TestWorkerPool("s2-limit-edge", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            final FiberRuntime runtime = pool.getFiberRuntime();
            db.execute("""
                    CREATE TABLE edge_t AS (
                        SELECT x id, ('s' || (x % 11))::SYMBOL sym, x::DOUBLE v,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
            db.execute("""
                    CREATE TABLE edge_dim AS (
                        SELECT x w FROM long_sequence(5)
                    )""", ctx);
            db.execute("""
                    CREATE TABLE edge_arr AS (
                        SELECT x id, ARRAY[x::DOUBLE, (x + 0.5)::DOUBLE, (x + 1.0)::DOUBLE] arr,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            // 1) EXPANDING operators (CROSS JOIN and UNNEST) with small positive, negative, zero, and offset LIMITs.
            final String[][] expandingQueries = {
                    {"SELECT a.id, b.w FROM edge_t a CROSS JOIN edge_dim b LIMIT 5", "id\tw\n1\t1\n1\t2\n1\t3\n1\t4\n1\t5\n"},
                    {"SELECT a.id, b.w FROM edge_t a CROSS JOIN edge_dim b LIMIT 10, 15", "id\tw\n3\t1\n3\t2\n3\t3\n3\t4\n3\t5\n"},
                    {"SELECT a.id, b.w FROM edge_t a CROSS JOIN edge_dim b LIMIT -5", "id\tw\n80000\t1\n80000\t2\n80000\t3\n80000\t4\n80000\t5\n"},
                    {"SELECT a.id, b.w FROM edge_t a CROSS JOIN edge_dim b LIMIT 0", "id\tw\n"},
                    {"SELECT u.id, e.v FROM edge_arr u, UNNEST(u.arr) e(v) LIMIT 5", "id\tv\n1\t1.0\n1\t1.5\n1\t2.0\n2\t2.0\n2\t2.5\n"},
                    {"SELECT u.id, e.v FROM edge_arr u, UNNEST(u.arr) e(v) LIMIT 10, 15", "id\tv\n4\t4.5\n4\t5.0\n5\t5.0\n5\t5.5\n5\t6.0\n"},
                    {"SELECT u.id, e.v FROM edge_arr u, UNNEST(u.arr) e(v) LIMIT -5", "id\tv\n19999\t19999.5\n19999\t20000.0\n20000\t20000.0\n20000\t20000.5\n20000\t20001.0\n"},
                    {"SELECT u.id, e.v FROM edge_arr u, UNNEST(u.arr) e(v) LIMIT 0", "id\tv\n"},
            };
            for (String[] tc : expandingQueries) {
                TestUtils.assertEquals(tc[0], tc[1], rowsBatch(compiler, ctx, tc[0]));
            }

            // 2) Filtered negative LIMIT -5 must stay multi-driver (not routed to static 1T).
            final String filteredNegSql = "SELECT id, sym, v FROM edge_t WHERE id > 10 LIMIT -5";
            final String expectedFilteredNeg = expectedIdSymVRange(79_996, 80_000, 11);
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(filteredNegSql, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                    Assert.assertTrue(
                            "filtered LIMIT -5 must keep parallel drivers, got " + seg.getActiveDriverCount(),
                            seg.getActiveDriverCount() > 1
                    );
                }
                TestUtils.assertEquals(filteredNegSql, expectedFilteredNeg, actual);
            }

            // 3) cursor.toTop() and direct DriverSegment.rewind() after routeSmallLimitToAlone().
            final Object[][] rewindQueries = {
                    {"SELECT id, sym, v FROM edge_t LIMIT 10", 1L, 10L},
                    {"SELECT id, sym, v FROM edge_t LIMIT 40_000, 40_015", 40_001L, 40_015L},
                    {"SELECT id, sym, v FROM edge_t LIMIT -10", 79_991L, 80_000L},
            };
            for (Object[] tc : rewindQueries) {
                final String sql = (String) tc[0];
                final String expected = expectedIdSymVRange((Long) tc[1], (Long) tc[2], 11);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        final DriverSegment seg = batchFactory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                        Assert.assertEquals(sql + " activeDrivers", 1, seg.getActiveDriverCount());
                        Assert.assertTrue(sql + " isAloneOpen", seg.isAloneOpenForTesting());

                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals(sql + " pass1", expected, pass1);

                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals(sql + " toTop pass2", expected, pass2);

                        // Also exercise DriverSegment.rewind() directly after routeSmallLimitToAlone().
                        seg.rewind();
                        int rewoundRows = 0;
                        BatchView batch;
                        while ((batch = seg.next()) != null) {
                            rewoundRows += batch.getRowCount();
                        }
                        Assert.assertEquals(sql + " direct rewind row count", sql.contains("40_000") ? 15 : 10, rewoundRows);
                    }
                    Assert.assertEquals(sql + " must launch zero fibers across toTop/rewind", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }
        }, configuration, LOG));
    }

    /**
     * Regression test for {@code BatchPipeline.lastFinishStage} M3-H2 cancellation check: verifies that cancellation
     * still trips mid-{@code finish()} when stage {@code >= 1} repeatedly returns {@code Progress.HAVE_MORE_OUTPUT}
     * in both {@code drain()} and filtered {@code advance()}.
     */
    @Test(timeout = 60_000)
    public void testBatchPipelineLastFinishStagePollsCircuitBreakerOnRepeatedHaveMoreOutput() throws Exception {
        assertMemoryLeak(() -> {
            final class CountingCircuitBreaker extends AtomicBooleanCircuitBreaker {
                final AtomicInteger polls = new AtomicInteger();
                final int tripOnPoll;

                CountingCircuitBreaker(CairoEngine engine, int tripOnPoll) {
                    super(engine);
                    this.tripOnPoll = tripOnPoll;
                }

                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    if (polls.incrementAndGet() >= tripOnPoll) {
                        throw CairoException.queryCancelled();
                    }
                }
            }

            // mode 0: 2 stages, stage 1 repeats HAVE_MORE_OUTPUT in drain()
            // mode 1: 3 stages, stage 1 repeats HAVE_MORE_OUTPUT behind a drop-all stage 2 in advance()
            // mode 2: 3 stages, stage 2 repeats HAVE_MORE_OUTPUT in drain()
            for (int mode = 0; mode < 3; mode++) {
                final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 5);
                final AtomicInteger finishCalls = new AtomicInteger();
                final BatchSource emptySrc = new EmptySingleColBatchSource();
                final BatchOperator repeatingFinishOp = new PassThroughSingleColOperator() {
                    @Override
                    public Progress finish(BatchView output) {
                        finishCalls.incrementAndGet();
                        final ColumnBuffer col = output.getBuffer(0, ColumnType.LONG);
                        col.clear();
                        col.appendLong(42L);
                        col.publish(output.getColumn(0), null);
                        output.setRowCount(1);
                        return Progress.HAVE_MORE_OUTPUT;
                    }
                };
                final ObjList<BatchOperator> ops = new ObjList<>(3);
                ops.add(new PassThroughSingleColOperator());
                if (mode == 2) {
                    ops.add(new PassThroughSingleColOperator());
                    ops.add(repeatingFinishOp);
                } else {
                    ops.add(repeatingFinishOp);
                    if (mode == 1) {
                        ops.add(new DropAllSingleColOperator());
                    }
                }
                final BatchPipeline pipeline = new BatchPipeline(emptySrc, ops);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                    ctx.with(breaker);
                    boolean isOpen = false;
                    try {
                        try (BatchOpen open = new BatchOpen(ctx)) {
                            pipeline.beginOpen(open);
                            isOpen = true;
                            open.finish();
                        }
                        final boolean useAdvance = mode == 1;
                        final CairoException thrown = Assert.assertThrows(CairoException.class, () -> {
                            if (useAdvance) {
                                pipeline.advance(b -> {
                                });
                            } else {
                                pipeline.drain(b -> {
                                });
                            }
                        });
                        Assert.assertTrue("mode=" + mode + " expected cancellation interruption", thrown.isInterruption());
                        Assert.assertTrue(
                                "mode=" + mode + " expected bounded finish calls, got " + finishCalls.get(),
                                finishCalls.get() >= 2 && finishCalls.get() <= 6
                        );
                    } finally {
                        if (isOpen) {
                            CairoException.rethrowCleanupFailure(pipeline.release(null));
                        }
                        pipeline.close();
                    }
                }
            }
        });
    }

    private static final class EmptySingleColBatchSource implements BatchSource {
        @Override
        public void beginOpen(BatchOpen open) {
        }

        @Override
        public void close() {
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable BatchView next() {
            return null;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        public void stop() {
        }
    }

    private static class PassThroughSingleColOperator implements BatchOperator {
        @Override
        public void beginOpen(SymbolTableSource symbolTables, long outputRowCount, BatchOpen open) {
        }

        @Override
        public void close() {
        }

        @Override
        public Progress execute(BatchView input, BatchView output) {
            output.slice(input, 0, input.getRowCount());
            return Progress.NEED_INPUT;
        }

        @Override
        public Progress finish(BatchView output) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }

        @Override
        public int getColumnCount() {
            return 1;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        public BatchTraits traits() {
            return BatchTraits.sameRows();
        }
    }

    private static final class DropAllSingleColOperator extends PassThroughSingleColOperator {
        @Override
        public Progress execute(BatchView input, BatchView output) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }

        @Override
        public BatchTraits traits() {
            return BatchTraits.subsetRows();
        }
    }

    private static void appendRpad(StringSink sink, String s, int targetLen, char padChar) {
        sink.put(s);
        for (int i = s.length(); i < targetLen; i++) {
            sink.put(padChar);
        }
    }

    private static String expectedHandedGroupUnion() {
        final long[] sumByK = new long[1_000];
        for (int x = 1; x <= 20_000; x++) {
            sumByK[x % 1_000] += x;
        }
        final long[] maxByMod7 = new long[7];
        Arrays.fill(maxByMod7, Long.MIN_VALUE);
        long globalMin = Long.MAX_VALUE;
        for (int k = 0; k < 1_000; k++) {
            maxByMod7[k % 7] = Math.max(maxByMod7[k % 7], sumByK[k]);
            globalMin = Math.min(globalMin, sumByK[k]);
        }
        final long[][] rows = new long[8][];
        for (int r = 0; r < 7; r++) {
            rows[r] = new long[]{r, maxByMod7[r]};
        }
        rows[7] = new long[]{1_000L, globalMin};
        Arrays.sort(rows, (a, b) -> {
            final int c = Long.compare(a[0], b[0]);
            return c != 0 ? c : Long.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("a\tm\n");
        for (long[] r : rows) {
            sink.put(r[0]).put('\t').put(r[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHandedJoinUnion(int hoTLimit) {
        final long[] tCnt = new long[97];
        final double[] tSumV = new double[97];
        for (int x = 1; x <= hoTLimit; x++) {
            final int k = x % 97;
            tCnt[k]++;
            tSumV[k] += x * 1.25;
        }
        final double[] sumByW = new double[19];
        final boolean[] hasW = new boolean[19];
        long totalPairs = 0;
        int maxW = Integer.MIN_VALUE;
        for (int x = 1; x <= 500; x++) {
            final int k = x % 97;
            final int w = x % 19;
            if (tCnt[k] > 0) {
                hasW[w] = true;
                sumByW[w] += tSumV[k];
                totalPairs += tCnt[k];
                maxW = Math.max(maxW, w);
            }
        }
        final double[][] out = new double[20][];
        int n = 0;
        for (int w = 0; w < 19; w++) {
            if (hasW[w]) {
                out[n++] = new double[]{w, sumByW[w]};
            }
        }
        out[n++] = new double[]{maxW, (double) totalPairs};
        Arrays.sort(out, 0, n, (a, b) -> {
            final int c = Integer.compare((int) a[0], (int) b[0]);
            return c != 0 ? c : Double.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("w\ts\n");
        for (int i = 0; i < n; i++) {
            sink.put((int) out[i][0]).put('\t').put(out[i][1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedIdSymVRange(long fromInclusive, long toInclusive, int symMod) {
        final StringSink sink = new StringSink();
        sink.put("id\tsym\tv\n");
        for (long x = fromInclusive; x <= toInclusive; x++) {
            sink.put(x).put("\ts").put(x % symMod).put('\t').put((double) x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedSym10FullRange(int from, int to) throws Exception {
        final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("id\ts0\ts1\ts2\ts3\ts4\ts5\ts6\ts7\ts8\ts9\tts\n");
        for (int x = from; x <= to; x++) {
            final int m = x % 5;
            sink.put((long) x);
            for (int s = 0; s < 10; s++) {
                sink.put('\t').put((char) ('a' + s)).put(m);
            }
            sink.put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, baseTs + (x - 1L) * 1_000_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedSym10ProjectionRange(int from, int to) {
        final StringSink sink = new StringSink();
        sink.put("id\ts0\ts9\n");
        for (int x = from; x <= to; x++) {
            final int m = x % 5;
            sink.put((long) x).put("\ta").put(m).put("\tj").put(m).put('\n');
        }
        return sink.toString();
    }

    private String rowsBatch(String sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return rowsBatch(compiler, sqlExecutionContext, sql);
        }
    }

    private static String rowsBatch(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, ctx, sql, sink);
            return sink.toString();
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
