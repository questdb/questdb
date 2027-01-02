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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end tests for Wave-2 Track 7:
 * - P1-105: morsel-ordered single-group ordered-list aggregates (`string_agg`, `twap`, `array_agg`)
 *   and driver-level (non-morsel-ordered) `mode`.
 * - P1-62 & P1-63: bounded-time admission lead on costly filters and growing-aggregate admission-cap refusal.
 * - P1-109: cardinality-aware solo lead (`T=1`) for cheap bounded native fixed-key high-cardinality GROUP BY
 *   with strict anti-seesaw fan-out guards (low-card, VARCHAR, costly filter, Parquet).
 * - P1-101: bounded point-interval native table scans inline-eligible without literal `LIMIT`, with demotion
 *   on large intervals and Parquet partitions.
 * - P1-107: 1 ms worker fiber fairness slice when sibling work is queued, keeping 10 ms slice when running solo.
 */
public class Wave2Track7GroupByAggFairnessTest extends AbstractCairoTest {

    @Test
    public void testP1_101PointIntervalInlineWithoutLimitAndDemotionGuards() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE o4 AS (
                        SELECT x, ('v_' || x)::VARCHAR s, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    CREATE TABLE o4_pq AS (
                        SELECT
                            x,
                            ('p_' || x)::VARCHAR s,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 500) * 86_400_000_000L + ((x - 1) % 500) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("ALTER TABLE o4_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

                // 1. Exact-timestamp point query WITHOUT LIMIT: inline-eligible and inline-ready.
                final String pointSql = "SELECT x, s FROM o4 WHERE ts = '2024-01-01T00:00:10.000000Z'";
                try (RecordCursorFactory factory = compiler.compile(pointSql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue("point interval query without LIMIT must be inline-eligible",
                            BatchRecordCursorFactory.isInlineEligible(factory));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue("point interval query (1 row) must be inline-ready",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        final StringSink sink = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        TestUtils.assertEquals("x\ts\n10\tv_10\n", sink);
                    }
                    // Still eligible across re-execution.
                    Assert.assertTrue(BatchRecordCursorFactory.isInlineEligible(factory));
                }

                // 2. Small interval (100 rows <= 256) WITHOUT LIMIT: inline-eligible and inline-ready.
                final String smallRangeSql = "SELECT x, s FROM o4 WHERE ts BETWEEN '2024-01-01T00:00:01.000000Z' AND '2024-01-01T00:01:40.000000Z'";
                try (RecordCursorFactory factory = compiler.compile(smallRangeSql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(BatchRecordCursorFactory.isInlineEligible(factory));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue("100-row interval must be inline-ready",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        long count = 0;
                        long sum = 0;
                        while (cursor.hasNext()) {
                            count++;
                            sum += cursor.getRecord().getLong(0);
                        }
                        Assert.assertEquals(100L, count);
                        Assert.assertEquals(5_050L, sum);
                    }
                }

                // 3. Large interval (3,600 rows > 256) WITHOUT LIMIT: open-time demotion, hands off safely.
                final String largeRangeSql = "SELECT x, s FROM o4 WHERE ts BETWEEN '2024-01-01T00:00:01.000000Z' AND '2024-01-01T01:00:00.000000Z'";
                try (RecordCursorFactory factory = compiler.compile(largeRangeSql, sqlExecutionContext).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse("3,600-row interval must NOT run inline",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(3_600L, count);
                    }
                    Assert.assertFalse("large interval factory must demote after non-ready open",
                            BatchRecordCursorFactory.isInlineEligible(factory));
                }

                // 4. Parquet partition point interval WITHOUT LIMIT: must NOT run inline, demotes cleanly.
                final String pqPointSql = "SELECT x, s FROM o4_pq WHERE ts = '2024-01-01T00:00:10.000000Z'";
                try (RecordCursorFactory factory = compiler.compile(pqPointSql, sqlExecutionContext).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse("Parquet partition point query must NOT run inline",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        final StringSink sink = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        TestUtils.assertEquals("x\ts\n11\tp_11\n", sink);
                    }
                    Assert.assertFalse("Parquet point query factory must demote",
                            BatchRecordCursorFactory.isInlineEligible(factory));
                }

                // 5. Unbounded table scan WITHOUT LIMIT or interval: still rejected at plan time.
                try (RecordCursorFactory factory = compiler.compile("SELECT x, s FROM o4", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertFalse(BatchRecordCursorFactory.isInlineEligible(factory));
                }
            }
        });
    }

    @Test
    public void testP1_105OrderedListAggsAndModeParityAndTightMemory() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE t_ord AS (
                            SELECT
                                x,
                                (x % 250)::INT i,
                                (x % 100) * 0.5 d,
                                ('s_' || (x % 50))::VARCHAR vc,
                                ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);

                final String[] queries = {
                        "SELECT length(string_agg(vc, ',')) FROM t_ord",
                        "SELECT twap(d, ts) FROM t_ord",
                        "SELECT array_agg(d) FROM (SELECT d FROM t_ord LIMIT 2000)",
                        "SELECT sum(d), mode(i) FROM t_ord",
                        "SELECT avg(x), mode(vc) FROM t_ord",
                };
                for (String sql : queries) {
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(engine, context, sql, expected);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.printSql(engine, context, sql, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                }

                // Tight per-query memory limit on morsel-ordered ordered-list aggs: zero leaks, exact results.
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                try {
                    final SqlExecutionContext tightCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                    tightCtx.setQueryEngine(QueryEngine.BATCH);

                    for (String sql : new String[]{
                            "SELECT length(string_agg(vc, ',')) FROM t_ord",
                            "SELECT twap(d, ts) FROM t_ord",
                            "SELECT array_agg(d) FROM (SELECT d FROM t_ord LIMIT 2000)"
                    }) {
                        final StringSink expected = new StringSink();
                        context.setQueryEngine(QueryEngine.LEGACY);
                        TestUtils.printSql(engine, context, sql, expected);

                        final StringSink actual = new StringSink();
                        TestUtils.printSql(engine, tightCtx, sql, actual);
                        TestUtils.assertEquals("tight limit " + sql, expected, actual);
                        final MemoryTracker tracker = tightCtx.getMemoryTracker();
                        if (tracker != null) {
                            Assert.assertEquals("memory leak on " + sql, 0L, tracker.getUsed());
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testP1_107WorkerFiberYieldsAt1msUnderContentionAndKeeps10msSolo() throws Exception {
        // Synthetic clock advances 1.5 ms per read: > 1 ms ownerSlice() when queued work waits,
        // and < 10 ms SLICE_NANOS when running solo.
        final AtomicLong ticks = new AtomicLong();
        final long stepNanos = 1_500_000L;
        final DefaultTestCairoConfiguration clockConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public ScanReadMode getBatchReadMode() {
                return ScanReadMode.MMAP;
            }

            @Override
            public @NotNull NanosecondClock getNanosecondClock() {
                return () -> ticks.addAndGet(stepNanos);
            }
        };
        final TestWorkerPool queryPool = new TestWorkerPool("fair-query", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(queryPool, (engine, compiler, ignored) -> {
            engine.execute("""
                    CREATE TABLE t_fair AS (
                        SELECT x v, (x % 10)::INT k, ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, ignored);

            final String heavySql = "SELECT k, sum(v) FROM t_fair GROUP BY k";
            final String shortSql = "SELECT count() FROM t_fair WHERE ts = '2024-01-01T00:00:00.001000Z'";

            // Pre-compile both factories before measuring mounts so solo and contended runs execute
            // identical pre-compiled cursors without compilation overhead skewing solo mounts.
            final SqlExecutionContextImpl soloCtx = new SqlExecutionContextImpl(engine, 1).with(ignored.getSecurityContext());
            soloCtx.setQueryEngine(QueryEngine.BATCH);
            final SqlExecutionContextImpl heavyCtx = new SqlExecutionContextImpl(engine, 1).with(ignored.getSecurityContext());
            heavyCtx.setQueryEngine(QueryEngine.BATCH);
            final SqlExecutionContextImpl shortCtx = new SqlExecutionContextImpl(engine, 1).with(ignored.getSecurityContext());
            shortCtx.setQueryEngine(QueryEngine.BATCH);

            try (RecordCursorFactory heavyFactory = engine.select(heavySql, heavyCtx);
                 RecordCursorFactory shortFactory = engine.select(shortSql, shortCtx)) {
                // Warm up once outside mount measurement so JIT compilation does not skew solo vs contended.
                try (RecordCursor c = heavyFactory.getCursor(soloCtx)) {
                    int rows = 0;
                    while (c.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(10, rows);
                }
                // Drain any queued worker fiber from warmup before sampling soloMountsBefore.
                final CountDownLatch warmupDrained = new CountDownLatch(1);
                Assert.assertSame(LaunchResult.LAUNCHED, queryPool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected void onDone() {
                        warmupDrained.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        return true;
                    }
                }));
                Assert.assertTrue(warmupDrained.await(10, TimeUnit.SECONDS));

                // 1. Solo execution on the 1-worker query pool: no sibling queued -> uses 10 ms SLICE_NANOS.
                final long soloMountsBefore = queryPool.getFiberRuntime().getMountCount();
                final AtomicReference<Throwable> soloErr = new AtomicReference<>();
                final CountDownLatch soloDone = new CountDownLatch(1);
                Assert.assertSame(LaunchResult.LAUNCHED, queryPool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected void onDone() {
                        soloDone.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        soloErr.set(th);
                        soloDone.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterTimerShards(engine.getTimerShards());
                        try (RecordCursor c = heavyFactory.getCursor(soloCtx)) {
                            int rows = 0;
                            while (c.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(10, rows);
                        } catch (Throwable th) {
                            soloErr.set(th);
                        }
                        return true;
                    }
                }));
                Assert.assertTrue(soloDone.await(30, TimeUnit.SECONDS));
                if (soloErr.get() != null) {
                    throw new AssertionError(soloErr.get());
                }
                final long soloMounts = queryPool.getFiberRuntime().getMountCount() - soloMountsBefore;

                // 2. Contended execution on the same 1-worker query pool: queue a short query behind
                //    the heavy query. With 1 ms ownerSlice() on fiber workers, the heavy query yields
                //    at 1.5 ms and the short query finishes BEFORE the heavy query completes!
                final AtomicBoolean shortFinishedBeforeHeavy = new AtomicBoolean(false);
                final AtomicBoolean heavyFinished = new AtomicBoolean(false);
                final AtomicLong shortCount = new AtomicLong(-1);
                final AtomicReference<Throwable> err = new AtomicReference<>();
                final CountDownLatch bothDone = new CountDownLatch(2);

                final long contendedMountsBefore = queryPool.getFiberRuntime().getMountCount();
                Assert.assertSame(LaunchResult.LAUNCHED, queryPool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected void onDone() {
                        bothDone.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        err.set(th);
                        bothDone.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterTimerShards(engine.getTimerShards());
                        // Launch sibling short query onto the same 1-worker runtime right before running heavy query.
                        Assert.assertSame(LaunchResult.LAUNCHED, queryPool.getFiberRuntime().launch(new FiberTask() {
                            @Override
                            protected void onDone() {
                                bothDone.countDown();
                            }

                            @Override
                            protected void onError(Throwable th) {
                                err.set(th);
                                bothDone.countDown();
                            }

                            @Override
                            protected boolean runStep() {
                                SuspensionScope.enterTimerShards(engine.getTimerShards());
                                try (RecordCursor c = shortFactory.getCursor(shortCtx)) {
                                    Assert.assertTrue(c.hasNext());
                                    shortCount.set(c.getRecord().getLong(0));
                                    shortFinishedBeforeHeavy.set(!heavyFinished.get());
                                } catch (Throwable th) {
                                    err.set(th);
                                }
                                return true;
                            }
                        }));
                        try (RecordCursor c = heavyFactory.getCursor(heavyCtx)) {
                            int rows = 0;
                            while (c.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(10, rows);
                            heavyFinished.set(true);
                        } catch (Throwable th) {
                            err.set(th);
                        }
                        return true;
                    }
                }));
                Assert.assertTrue(bothDone.await(30, TimeUnit.SECONDS));
                if (err.get() != null) {
                    throw new AssertionError(err.get());
                }
                final long contendedMounts = queryPool.getFiberRuntime().getMountCount() - contendedMountsBefore;
                Assert.assertEquals(1L, shortCount.get());
                Assert.assertTrue(
                        "short queued query must complete before heavy query via 1 ms worker fiber yield",
                        shortFinishedBeforeHeavy.get()
                );
                Assert.assertTrue(
                        "solo mounts (" + soloMounts + ") must be strictly fewer than contended mounts (" + contendedMounts + ")",
                        soloMounts < contendedMounts
                );
            }
        }, clockConfig, LOG));
    }

    @Test
    public void testP1_109CardinalityAwareSoloLeadAndAntiSeesawGuards() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(false);
                // 200,000 rows (> LEAD_ROWS = 131,072 and <= 1,500,000) across 4 daily partitions
                // so Parquet conversion produces 4 parallelizable row groups.
                engine.execute("""
                        CREATE TABLE t_hc AS (
                            SELECT
                                (x % 60_000)::INT v_hc,
                                (x % 100)::INT v_lc,
                                ('vc_' || (x % 60_000))::VARCHAR vc_hc,
                                (x % 50)::DOUBLE d,
                                ('2024-01-01'::TIMESTAMP + ((x - 1) / 50_000) * 86_400_000_000L + ((x - 1) % 50_000) * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(200_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);

                context.setQueryEngine(QueryEngine.BATCH);

                // 1. High-cardinality dense INT plain GROUP BY on cheap native mmap -> stays solo T=1!
                //    Warm up once before checking driver count so loaded CI runners do not trip the
                //    5 ms wall-clock probe cap during cold JIT compilation, then verify `toTop()`
                //    re-execution and tight query memory limit refusal (fan-out + 0 leaks).
                final String soloSql = "SELECT v_hc, sum(d) s FROM t_hc GROUP BY v_hc";
                try (RecordCursorFactory factory = compiler.compile(soloSql, context).getRecordCursorFactory()) {
                    try (RecordCursor warmup = factory.getCursor(context)) {
                        while (warmup.hasNext()) {
                            // warm up JIT before asserting solo driver count
                        }
                    }

                    long groups = 0;
                    double totalSum = 0.0;
                    final int scanBuilt;
                    long topGroups = 0;
                    double topSum = 0.0;
                    final int topBuilt;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            groups++;
                            totalSum += cursor.getRecord().getDouble(1);
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        scanBuilt = seg.getBuiltDriverCountForTesting();

                        // `toTop()` re-execution must preserve exact results cleanly.
                        cursor.toTop();
                        while (cursor.hasNext()) {
                            topGroups++;
                            topSum += cursor.getRecord().getDouble(1);
                        }
                        topBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertEquals(60_000L, groups);
                    // sum_{x=1..200_000} (x % 50) = 4000 * (49 * 50 / 2) = 4,900,000
                    Assert.assertEquals(4_900_000.0, totalSum, 1e-6);
                    Assert.assertEquals(
                            "high-card bounded native fixed-key GROUP BY must stay on 1 driver",
                            1,
                            scanBuilt
                    );
                    Assert.assertEquals(60_000L, topGroups);
                    Assert.assertEquals(4_900_000.0, topSum, 1e-6);
                    Assert.assertEquals(1, topBuilt);

                    // Tight per-query memory limit disables solo-lead deferral -> fans out cleanly with 0 leaks.
                    final long savedLimit = configuration.getQueryMemoryLimitBytes();
                    final MemoryTracker prevTracker = context.getMemoryTracker();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                    try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(), 109, MemoryTrackerWorkload.QUERY)) {
                        context.setMemoryTracker(tracker);
                        long limGroups = 0;
                        double limSum = 0.0;
                        final int limBuilt;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                limGroups++;
                                limSum += cursor.getRecord().getDouble(1);
                            }
                            final DriverSegment seg = extractScanSegment(factory);
                            Assert.assertNotNull(seg);
                            limBuilt = seg.getBuiltDriverCountForTesting();
                        }
                        Assert.assertEquals(60_000L, limGroups);
                        Assert.assertEquals(4_900_000.0, limSum, 1e-6);
                        Assert.assertTrue(
                                "memory-limited high-card GROUP BY must refuse solo-lead and fan out, got " + limBuilt,
                                limBuilt > 1
                        );
                        Assert.assertEquals(0L, tracker.getUsed());
                    } finally {
                        context.setMemoryTracker(prevTracker);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                    }
                }

                // 2. Low-cardinality INT GROUP BY (100 groups) -> MUST fan out across threads!
                final String lowCardSql = "SELECT v_lc, sum(d) s FROM t_hc GROUP BY v_lc";
                try (RecordCursorFactory factory = compiler.compile(lowCardSql, context).getRecordCursorFactory()) {
                    long groups = 0;
                    double totalSum = 0.0;
                    final int scanBuilt;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            groups++;
                            totalSum += cursor.getRecord().getDouble(1);
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        scanBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertEquals(100L, groups);
                    Assert.assertEquals(4_900_000.0, totalSum, 1e-6);
                    Assert.assertTrue(
                            "low-card GROUP BY must fan out to multiple drivers, got " + scanBuilt,
                            scanBuilt > 1
                    );
                }

                // 3. High-cardinality VARCHAR GROUP BY -> MUST fan out across threads!
                final String vcSql = "SELECT vc_hc, count() c FROM t_hc GROUP BY vc_hc";
                try (RecordCursorFactory factory = compiler.compile(vcSql, context).getRecordCursorFactory()) {
                    long groups = 0;
                    long totalCount = 0;
                    final int scanBuilt;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            groups++;
                            totalCount += cursor.getRecord().getLong(1);
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        scanBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertEquals(60_000L, groups);
                    Assert.assertEquals(200_000L, totalCount);
                    Assert.assertTrue(
                            "VARCHAR high-card GROUP BY must fan out to multiple drivers, got " + scanBuilt,
                            scanBuilt > 1
                    );
                }

                // 4. High-cardinality INT GROUP BY with costly LIKE filter -> MUST fan out!
                final String likeSql = "SELECT v_hc, count() c FROM t_hc WHERE vc_hc LIKE '%7%' GROUP BY v_hc";
                try (RecordCursorFactory factory = compiler.compile(likeSql, context).getRecordCursorFactory()) {
                    long totalCount = 0;
                    final int scanBuilt;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            totalCount += cursor.getRecord().getLong(1);
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        scanBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertTrue(totalCount > 0);
                    Assert.assertTrue(
                            "costly LIKE filter GROUP BY must fan out, got " + scanBuilt,
                            scanBuilt > 1
                    );
                }

                // 5. High-cardinality INT GROUP BY on Parquet table -> MUST fan out!
                engine.execute("ALTER TABLE t_hc CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                try (RecordCursorFactory factory = compiler.compile(soloSql, context).getRecordCursorFactory()) {
                    long groups = 0;
                    double totalSum = 0.0;
                    final int scanBuilt;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            groups++;
                            totalSum += cursor.getRecord().getDouble(1);
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        scanBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertEquals(60_000L, groups);
                    Assert.assertEquals(4_900_000.0, totalSum, 1e-6);
                    Assert.assertTrue(
                            "Parquet high-card GROUP BY must fan out, got " + scanBuilt,
                            scanBuilt > 1
                    );
                }

                // 6. Re-executing the SAME compiled factory after table growth past 1,500,000 rows
                //    must cleanly reset solo-lead state and fan out across workers.
                engine.execute("""
                        CREATE TABLE t_grow AS (
                            SELECT
                                (x % 60_000)::INT k,
                                (x % 50)::DOUBLE d,
                                ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(200_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                final String growSql = "SELECT k, sum(d) s FROM t_grow GROUP BY k";
                try (RecordCursorFactory factory = compiler.compile(growSql, context).getRecordCursorFactory()) {
                    // Warm up then verify bounded 200K table stays solo T=1.
                    try (RecordCursor warmup = factory.getCursor(context)) {
                        while (warmup.hasNext()) {
                            // warm up
                        }
                    }
                    final int smallBuilt;
                    long smallGroups = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            smallGroups++;
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        smallBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertEquals(60_000L, smallGroups);
                    Assert.assertEquals(1, smallBuilt);

                    // Grow past 1,500,000 rows (total 1,600,000) and re-execute the SAME factory.
                    engine.execute("""
                            INSERT INTO t_grow
                            SELECT
                                (x % 60_000)::INT k,
                                (x % 50)::DOUBLE d,
                                ('2024-01-02'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(1_400_000)
                            """, context);
                    final int grownBuilt;
                    long grownGroups = 0;
                    double grownSum = 0.0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            grownGroups++;
                            grownSum += cursor.getRecord().getDouble(1);
                        }
                        final DriverSegment seg = extractScanSegment(factory);
                        Assert.assertNotNull(seg);
                        grownBuilt = seg.getBuiltDriverCountForTesting();
                    }
                    Assert.assertEquals(60_000L, grownGroups);
                    // 1,600,000 / 50 = 32,000 cycles * 1,225 = 39,200,000
                    Assert.assertEquals(39_200_000.0, grownSum, 1e-6);
                    Assert.assertTrue(
                            "grown >1.5M table re-executed on same factory must fan out, got " + grownBuilt,
                            grownBuilt > 1
                    );
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testP1_62CostlyFilterAdmissionLeadAndP1_63GrowingAggCapRefusal() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(false);
                engine.execute("""
                        CREATE TABLE t_cap AS (
                            SELECT
                                (x % 5)::INT k5,
                                ('s_' || (x % 20))::SYMBOL s20,
                                (x % 5_000)::INT v,
                                ('row_' || (x % 999))::VARCHAR vc,
                                (x % 100) * 0.25 d,
                                (x % 100)::DECIMAL(18, 2) dec_col,
                                ('2024-01-01'::TIMESTAMP + ((x - 1) / 50_000) * 86_400_000_000L + ((x - 1) % 50_000) * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(200_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);

                context.setQueryEngine(QueryEngine.BATCH);

                // 1. P1-62: costly regexp_replace filter + GROUP BY ... LIMIT 100 (above group count 5)
                //    must end admission lead via LEAD_NANOS and fan out across workers!
                final String costlySql = """
                        SELECT k5, count() c, avg(d) a
                        FROM t_cap
                        WHERE length(regexp_replace(vc, '[0-9]', 'x')) = 7
                        GROUP BY k5
                        LIMIT 100
                        """;
                final StringSink expectedCostly = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(engine, context, "SELECT * FROM (" + costlySql + ") ORDER BY k5", expectedCostly);

                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(costlySql, context).getRecordCursorFactory()) {
                    long totalRows = 0;
                    int maxBuilt = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            totalRows++;
                        }
                        maxBuilt = maxBuiltDrivers(factory);
                    }
                    Assert.assertEquals(5L, totalRows);
                    Assert.assertTrue(
                            "P1-62 costly filter GROUP BY ... LIMIT 100 must fan out across threads, got " + maxBuilt,
                            maxBuilt > 1
                    );
                }
                final StringSink actualCostly = new StringSink();
                TestUtils.printSql(engine, context, "SELECT * FROM (" + costlySql + ") ORDER BY k5", actualCostly);
                TestUtils.assertEquals(expectedCostly, actualCostly);

                // 2. P1-63: growing-state and decimal aggregates (including AVG_RESCALE) with LIMIT
                //    must refuse admission cap (not stall 1 thread on ADMISSION_LEAD_INPUT_ROWS) and
                //    match exact LEGACY oracle.
                final String[] growingQueries = {
                        "SELECT s20, count_distinct(v) c FROM t_cap GROUP BY s20",
                        "SELECT s20, mode(v) m FROM t_cap GROUP BY s20",
                        "SELECT s20, min(vc) mn FROM t_cap GROUP BY s20",
                        "SELECT s20, max(vc) mx FROM t_cap GROUP BY s20",
                        "SELECT s20, first(vc) f FROM t_cap GROUP BY s20",
                        "SELECT s20, avg(dec_col, 2) a FROM t_cap GROUP BY s20",
                        "SELECT s20, avg(dec_col) a FROM t_cap GROUP BY s20",
                };
                for (String baseSql : growingQueries) {
                    final HashMap<String, String> oracle = buildKeyValOracle(compiler, context, baseSql);
                    Assert.assertEquals(20, oracle.size());

                    final String limitedSql = baseSql + " LIMIT 19";
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(limitedSql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final HashSet<String> seen = new HashSet<>();
                        final Record rec = cursor.getRecord();
                        final RecordMetadata metadata = factory.getMetadata();
                        while (cursor.hasNext()) {
                            final String key = String.valueOf(rec.getSymA(0));
                            final String val = columnToString(rec, metadata);
                            Assert.assertTrue("duplicate key " + key, seen.add(key));
                            Assert.assertEquals(limitedSql + " key=" + key, oracle.get(key), val);
                        }
                        Assert.assertEquals(limitedSql, 19, seen.size());
                        if (baseSql.contains("avg(dec_col, 2)")) {
                            final int built = maxBuiltDrivers(factory);
                            Assert.assertTrue(
                                    "AVG_RESCALE LIMIT must refuse admission cap and fan out across workers, got " + built,
                                    built > 1
                            );
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static HashMap<String, String> buildKeyValOracle(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final HashMap<String, String> out = new HashMap<>();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            final RecordMetadata metadata = factory.getMetadata();
            while (cursor.hasNext()) {
                out.put(String.valueOf(rec.getSymA(0)), columnToString(rec, metadata));
            }
        }
        return out;
    }

    private static String columnToString(Record rec, RecordMetadata metadata) {
        final StringSink sink = new StringSink();
        CursorPrinter.printColumn(rec, metadata, 1, sink);
        return sink.toString();
    }

    private static DriverSegment extractScanSegment(RecordCursorFactory factory) {
        RecordCursorFactory cur = factory;
        while (cur != null && !(cur instanceof BatchRecordCursorFactory)) {
            cur = cur.getBaseFactory();
        }
        if (cur instanceof BatchRecordCursorFactory bf) {
            final BatchExecution exec = bf.getOpenedExecutionForTesting();
            return exec != null ? exec.getSegmentForTesting(0) : null;
        }
        return null;
    }

    private static int maxBuiltDrivers(RecordCursorFactory factory) {
        RecordCursorFactory cur = factory;
        while (cur != null && !(cur instanceof BatchRecordCursorFactory)) {
            cur = cur.getBaseFactory();
        }
        if (cur instanceof BatchRecordCursorFactory bf) {
            final BatchExecution exec = bf.getOpenedExecutionForTesting();
            if (exec != null) {
                int max = 0;
                DriverSegment seg;
                for (int i = 0; (seg = exec.getSegmentForTesting(i)) != null; i++) {
                    max = Math.max(max, seg.getBuiltDriverCountForTesting());
                }
                return max;
            }
        }
        return 0;
    }
}
