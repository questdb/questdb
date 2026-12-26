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
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

public class AsyncStreamGroupByMemoryLimitTest extends AbstractCairoTest {

    @Test
    public void testB1PerPrincipalAndReloadedMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE dense_t AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, x::DOUBLE d "
                        + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE VIEW v_100k AS (SELECT ts, d FROM dense_t)", ctx);

                for (String source : new String[]{"v_100k", "dense_t"}) {
                    final String sql = "SELECT ts, count(*), sum(d), avg(d) FROM " + source + " SAMPLE BY 1T";
                    // 1. Per-principal MemoryTracker (global config = 0, limit = 1 MiB)
                    try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1024 * 1024L)) {
                        ctx.setMemoryTracker(tracker);
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            assertPlanContains(factory, ctx, "Async Stream Group By workers: 4");
                            long rows = drainCount(factory, ctx);
                            Assert.assertEquals(source + " per-principal 1 MiB", 100_000L, rows);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }

                    // 2. Compiled with global = 0 (cached factory), then executed after reload to 1 MiB
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    try (RecordCursorFactory cached = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        assertPlanContains(cached, ctx, "Async Stream Group By workers: 4");
                        Assert.assertEquals(100_000L, drainCount(cached, ctx));
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                        try {
                            Assert.assertEquals(100_000L, drainCount(cached, ctx));
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testB2RenamingFilteredViewStreamGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE orders AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, "
                        + "CASE WHEN x % 7 = 0 THEN 'SKIP' ELSE 'KEEP' END::SYMBOL venue, "
                        + "('S' || (x % 4))::SYMBOL sym, "
                        + "x::DOUBLE price "
                        + "FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE VIEW v_renamed AS ("
                        + "SELECT ts AS event_ts, sym AS instrument, price FROM orders WHERE venue <> 'SKIP')", ctx);

                final String unkeyedSql = "SELECT timestamp_floor('1T', event_ts) b, count(*), sum(price), avg(price), "
                        + "min(price), max(price), first(price), last(price) FROM v_renamed GROUP BY b";
                final String keyedSql = "SELECT timestamp_floor('1T', event_ts) b, instrument, count(*), sum(price), avg(price) "
                        + "FROM v_renamed GROUP BY b, instrument";

                for (boolean parallelFilter : new boolean[]{true, false}) {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, Boolean.toString(parallelFilter));
                    for (long limit : new long[]{4 * 1024 * 1024L, 16 * 1024 * 1024L}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try {
                            try (RecordCursorFactory factory = compiler.compile(unkeyedSql, ctx).getRecordCursorFactory()) {
                                assertPlanContains(factory, ctx, "Stream Group By workers: 4");
                                Assert.assertEquals("unkeyed pf=" + parallelFilter + " lim=" + limit, 428_572L, drainCount(factory, ctx));
                            }
                            try (RecordCursorFactory factory = compiler.compile(keyedSql, ctx).getRecordCursorFactory()) {
                                assertPlanContains(factory, ctx, "Stream Group By workers: 4");
                                Assert.assertEquals("keyed pf=" + parallelFilter + " lim=" + limit, 428_572L, drainCount(factory, ctx));
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");

                // Also verify exact results match unlimited execution in both ASC and DESC and across toTop()
                final String descSql = "SELECT timestamp_floor('1T', event_ts) b, count(*), sum(price), first(price), last(price) "
                        + "FROM v_renamed GROUP BY b ORDER BY b DESC";
                final double expectedSum = sumDoubleCol(compiler, descSql, ctx, 2);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                try (RecordCursorFactory factory = compiler.compile(descSql, ctx).getRecordCursorFactory()) {
                    assertPlanContains(factory, ctx, "Stream Group By workers: 4");
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long rows1 = 0;
                        double sum1 = 0;
                        final Record r = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rows1++;
                            sum1 += r.getDouble(2);
                        }
                        Assert.assertEquals(428_572L, rows1);
                        Assert.assertEquals(expectedSum, sum1, 1e-3);

                        cursor.toTop();
                        long rows2 = 0;
                        while (cursor.hasNext()) {
                            rows2++;
                        }
                        Assert.assertEquals(428_572L, rows2);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testD3ViewBackedMatViewRefreshTightLimit() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                engine.load();
                execute(compiler, "CREATE TABLE dense_mv (ts TIMESTAMP, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                execute(compiler, "CREATE VIEW v_dense_mv AS (SELECT ts, d FROM dense_mv)", ctx);
                drainWalAndViewQueues(engine);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 4)) {
                    for (long mvLimit : new long[]{512 * 1024L, 2 * 1024 * 1024L}) {
                        final String mvName = "mv_" + mvLimit;
                        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, mvLimit);
                        try {
                            execute(compiler, "TRUNCATE TABLE dense_mv", ctx);
                            drainWalQueue(engine);
                            execute(compiler, "CREATE MATERIALIZED VIEW " + mvName + " AS ("
                                    + "SELECT ts, count(*) c, sum(d) s, avg(d) a FROM v_dense_mv SAMPLE BY 1T"
                                    + ") PARTITION BY DAY", ctx);
                            execute(compiler, "INSERT INTO dense_mv "
                                    + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, x::DOUBLE d "
                                    + "FROM long_sequence(200_000)", ctx);
                            drainWalAndMatViewQueues(refreshJob, engine);

                            try (RecordCursorFactory f = compiler.compile("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + mvName + "'", ctx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(ctx)) {
                                Assert.assertTrue(c.hasNext());
                                Assert.assertEquals("mvLimit=" + mvLimit + " reason=" + c.getRecord().getStrA(1),
                                        "valid", c.getRecord().getStrA(0).toString());
                            }
                            try (RecordCursorFactory f = compiler.compile("SELECT count() FROM " + mvName, ctx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(ctx)) {
                                Assert.assertTrue(c.hasNext());
                                Assert.assertEquals("mvLimit=" + mvLimit, 200_000L, c.getRecord().getLong(0));
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testD5CoarseBucketsKeepFullWave0ParallelismUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // 4,000,000 rows => 4+ frames of 1M rows each, coarse 1h buckets
                execute(compiler, "CREATE TABLE coarse_t AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 100_000L) ts, x::DOUBLE d "
                        + "FROM long_sequence(4_000_000)) TIMESTAMP(ts) PARTITION BY MONTH", ctx);
                execute(compiler, "CREATE VIEW v_coarse AS (SELECT ts, d FROM coarse_t)", ctx);

                for (String source : new String[]{"coarse_t", "v_coarse"}) {
                    final String sql = "SELECT ts, count(*), sum(d), avg(d) FROM " + source + " SAMPLE BY 1h";
                    // Warm up
                    try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        drainCount(f, ctx);
                    }

                    // Measure alternating unlimited vs 64 MiB limit
                    long unlimNanos = 0;
                    long limNanos = 0;
                    final int iters = 5;
                    for (int i = 0; i < iters; i++) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        long t0 = System.nanoTime();
                        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            Assert.assertEquals(112L, drainCount(f, ctx));
                        }
                        unlimNanos += System.nanoTime() - t0;

                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024 * 1024L);
                        t0 = System.nanoTime();
                        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            try (RecordCursor c = f.getCursor(ctx)) {
                                Assert.assertTrue(c.hasNext());
                                AsyncStreamGroupByRecordCursorFactory stream = findStreamFactory(f);
                                if (stream != null) {
                                    // Wave 0 must dispatch all 4 frames in parallel, never serialize to 1!
                                    Assert.assertTrue("wave0 dispatched=" + stream.getDispatchedFrameCount(),
                                            stream.getDispatchedFrameCount() >= 4);
                                } else {
                                    assertPlanContains(f, ctx, "Async Stream Group By workers: 4");
                                }
                                long rows = 1;
                                while (c.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(112L, rows);
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        limNanos += System.nanoTime() - t0;
                    }
                    // Guard against wave-0 serialization regression under explicit memory limits.
                    Assert.assertTrue("64MiB=" + limNanos + " vs unlimited=" + unlimNanos, limNanos < unlimNanos * 3);
                }
            });
        });
    }

    @Test
    public void testParquetUnderTightMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE pq_t AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, "
                        + "CASE WHEN x % 5 = 0 THEN 'SKIP' ELSE 'KEEP' END::SYMBOL venue, "
                        + "('S' || (x % 3))::SYMBOL sym, "
                        + "x::DOUBLE d "
                        + "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "INSERT INTO pq_t VALUES ('2026-01-02T00:00:00Z', 'KEEP', 'S0', 1.0)", ctx);
                execute(compiler, "ALTER TABLE pq_t CONVERT PARTITION TO PARQUET WHERE ts < '2026-01-02'", ctx);
                execute(compiler, "CREATE VIEW v_pq AS (SELECT ts AS event_ts, sym AS instrument, d FROM pq_t WHERE venue <> 'SKIP')", ctx);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024 * 1024L);
                try {
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d) FROM pq_t SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(200_001L, drainCount(f, ctx));
                    }
                    try (RecordCursorFactory f = compiler.compile("SELECT timestamp_floor('1T', event_ts) b, count(*), sum(d) FROM v_pq GROUP BY b", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(160_001L, drainCount(f, ctx));
                    }
                    try (RecordCursorFactory f = compiler.compile("SELECT timestamp_floor('1T', event_ts) b, instrument, count(*), sum(d) FROM v_pq GROUP BY b, instrument", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(160_001L, drainCount(f, ctx));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testEarlyCloseAndMultiFrameBoundaryStraddleUnder1MiB() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 25_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // Every 3 rows share a 1T bucket => buckets straddle frame boundaries (25_000 % 3 != 0)
                execute(compiler, "CREATE TABLE straddle AS ("
                        + "SELECT ('2026-01-01'::TIMESTAMP + ((x - 1) / 3) * 1_000L) ts, x v, x::DOUBLE d "
                        + "FROM long_sequence(150_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE VIEW v_straddle AS (SELECT ts, v, d FROM straddle WHERE v > 0)", ctx);

                final String sql = "SELECT ts, count(*), sum(v), avg(d), first(v), last(v) FROM v_straddle SAMPLE BY 1T";
                final String expected;
                try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    expected = readHash(f, ctx);
                }

                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1024 * 1024L)) {
                    ctx.setMemoryTracker(tracker);
                    try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(expected, readHash(f, ctx));
                        // Early close mid-chunk
                        try (RecordCursor c = f.getCursor(ctx)) {
                            for (int i = 0; i < 50; i++) {
                                Assert.assertTrue(c.hasNext());
                            }
                        }
                    } finally {
                        ctx.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            });
        });
    }

    @Test
    public void test16WorkersAndNonDeterministicFilterUnder1MiB() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20_000);
            final WorkerPool pool = new TestWorkerPool(16);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE dense16 AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, x::DOUBLE d "
                        + "FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE VIEW v_dense16 AS (SELECT ts, d FROM dense16)", ctx);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                try {
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d), avg(d) FROM v_dense16 SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        assertPlanContains(f, ctx, "Async Stream Group By workers: 16");
                        Assert.assertEquals(400_000L, drainCount(f, ctx));
                    }
                    // 16 workers with filtered view under 1 MiB
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d) FROM dense16 WHERE d > 100 SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        assertPlanContains(f, ctx, "Stream Group By workers: 16");
                        Assert.assertEquals(399_900L, drainCount(f, ctx));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testEmptyAndCoarsePrefixBeforeDenseBurstUnderTightLimit() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // First 20k rows: all same millisecond (coarse) OR filtered out (empty), followed by 200k 1T dense rows
                execute(compiler, "CREATE TABLE burst_t AS ("
                        + "SELECT CASE WHEN x <= 20_000 THEN '2026-01-01'::TIMESTAMP "
                        + "ELSE '2026-01-01T01:00:00Z'::TIMESTAMP + (x - 20_000) * 1_000L END ts, "
                        + "('S' || (x % 3))::SYMBOL sym, x::DOUBLE d "
                        + "FROM long_sequence(220_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE VIEW v_empty_prefix AS (SELECT ts, sym, d FROM burst_t WHERE d > 20_000)", ctx);
                execute(compiler, "CREATE VIEW v_coarse_prefix AS (SELECT ts, sym, d FROM burst_t)", ctx);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                try {
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d) FROM v_empty_prefix SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(200_000L, drainCount(f, ctx));
                    }
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d) FROM v_coarse_prefix SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(200_001L, drainCount(f, ctx));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Keyed coarse -> dense burst under 4 MiB
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024 * 1024L);
                try {
                    try (RecordCursorFactory f = compiler.compile("SELECT timestamp_floor('1T', ts) b, sym, count(*), sum(d) FROM v_coarse_prefix GROUP BY b, sym", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(200_003L, drainCount(f, ctx));
                    }
                    try (RecordCursorFactory f = compiler.compile("SELECT timestamp_floor('1T', ts) b, sym, count(*), sum(d) FROM v_empty_prefix GROUP BY b, sym", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(200_000L, drainCount(f, ctx));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testNoFalseSerializationOnMediumBucketsUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // Frame 0 is sparse (10 buckets), frames 1..19 have ~5,000 buckets (~200 KiB each).
                // Under 16 MiB limit (4 MiB budget) with 4 workers, dividing by 64 would shrink budget to 64 KiB and
                // falsely serialize every frame; capping window to 2 * initialDispatchLimit (10) keeps budget >= 400 KiB
                // so all 20 frames stay parallel with zero local owner fallback.
                execute(compiler, "CREATE TABLE med_t AS ("
                        + "SELECT CASE WHEN x <= 100_000 THEN '2026-01-01'::TIMESTAMP + (x / 10_000) * 10_000_000L "
                        + "ELSE '2026-01-02'::TIMESTAMP + (x - 100_000) * 500_000L END ts, "
                        + "x::DOUBLE d FROM long_sequence(2_000_000)) TIMESTAMP(ts) PARTITION BY MONTH", ctx);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024 * 1024L);
                try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d), avg(d) FROM med_t SAMPLE BY 10s", ctx).getRecordCursorFactory()) {
                    AsyncStreamGroupByRecordCursorFactory stream = findStreamFactory(f);
                    Assert.assertNotNull(stream);
                    final int dispatched;
                    final int locallyReduced;
                    long rows = 0;
                    try (RecordCursor c = f.getCursor(ctx)) {
                        while (c.hasNext()) {
                            rows++;
                        }
                        dispatched = stream.getDispatchedFrameCount();
                        locallyReduced = stream.getLocallyReducedFrameCount();
                    }
                    Assert.assertTrue("rows=" + rows, rows > 90_000L);
                    Assert.assertEquals(20, dispatched);
                    Assert.assertEquals("expected zero owner-local fallback on medium buckets", 0, locallyReduced);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testOwnerLocalEliminatesWorkerReDispatchAfterWave0AndRecoversOnCoarseTail() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // 20 frames x 20k rows = 400k 1T buckets; each frame ~800 KiB > 256 KiB budget (1 MiB limit).
                // After wave 0 (5 frames), owner must run frames 5..19 locally on slot -1 without dispatching to workers.
                execute(compiler, "CREATE TABLE dense20 AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, x::DOUBLE d "
                        + "FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d), avg(d) FROM dense20 WHERE d > 0 SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                    AsyncStreamGroupByRecordCursorFactory stream = findStreamFactory(f);
                    Assert.assertNotNull(stream);
                    final int dispatched;
                    final int locallyReduced;
                    long rows = 0;
                    try (RecordCursor c = f.getCursor(ctx)) {
                        while (c.hasNext()) {
                            rows++;
                        }
                        dispatched = stream.getDispatchedFrameCount();
                        locallyReduced = stream.getLocallyReducedFrameCount();
                    }
                    Assert.assertEquals(400_000L, rows);
                    // getDispatchedFrameCount() counts both published and locally reduced tasks;
                    // locallyReduced >= 15 proves frames 5..19 ran locally on slot -1 without worker handoff.
                    Assert.assertEquals(20, dispatched);
                    Assert.assertTrue("expected owner-local reduction >= 15, got " + locallyReduced, locallyReduced >= 15);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Dense prefix (frames 0..4) followed by coarse tail (frames 5..19): recovers back to parallel dispatch!
                execute(compiler, "CREATE TABLE dense_then_coarse AS ("
                        + "SELECT CASE WHEN x <= 100_000 THEN '2026-01-01'::TIMESTAMP + x * 1_000L "
                        + "ELSE '2026-01-02'::TIMESTAMP + (x / 10_000) * 1_000L END ts, x::DOUBLE d "
                        + "FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY MONTH", ctx);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d) FROM dense_then_coarse SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                    AsyncStreamGroupByRecordCursorFactory stream = findStreamFactory(f);
                    Assert.assertNotNull(stream);
                    final int dispatched;
                    final int locallyReduced;
                    long rows = 0;
                    try (RecordCursor c = f.getCursor(ctx)) {
                        while (c.hasNext()) {
                            rows++;
                        }
                        dispatched = stream.getDispatchedFrameCount();
                        locallyReduced = stream.getLocallyReducedFrameCount();
                    }
                    Assert.assertEquals(100_031L, rows);
                    // Only frame 5 (first frame after wave 0) runs locally to discover the coarse tail;
                    // frames 6..19 recover back to worker dispatch (locallyReduced <= 2).
                    Assert.assertEquals(20, dispatched);
                    Assert.assertTrue("expected recovery to parallel dispatch (locallyReduced <= 2), got " + locallyReduced,
                            locallyReduced <= 2);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testWideVarcharParquetAndMixedNativeParquetUnderTightLimit() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 25_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // 100k rows with 160-byte VARCHAR payload (~4 MiB decoded per 25k-row Parquet row group).
                // Day 1-2 converted to Parquet, Day 3 stays native (mixed native + Parquet).
                execute(compiler, "CREATE TABLE wide_pq AS ("
                        + "SELECT ('2026-01-01'::TIMESTAMP + ((x - 1) / 50_000) * 86_400_000_000L + ((x - 1) % 50_000) * 1_000L) ts, "
                        + "(lpad('x', 150, 'x') || x)::VARCHAR payload, "
                        + "x::DOUBLE d "
                        + "FROM long_sequence(150_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "ALTER TABLE wide_pq CONVERT PARTITION TO PARQUET WHERE ts < '2026-01-03'", ctx);
                execute(compiler, "CREATE VIEW v_wide_pq AS (SELECT ts, payload, d FROM wide_pq WHERE d > 10)", ctx);

                // 8 MiB limit: enough for 1 decoded row group (~4 MiB), would OOM if 5 workers decoded concurrently (~20 MiB).
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(8 * 1024 * 1024L)) {
                    ctx.setMemoryTracker(tracker);
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), count(payload), sum(d) FROM wide_pq SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(150_000L, drainCount(f, ctx));
                    }
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), count(payload), sum(d) FROM v_wide_pq SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(149_990L, drainCount(f, ctx));
                    } finally {
                        ctx.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            });
        });
    }

    @Test
    public void testKeyedHighCardinalityLastBucketPreservesShardMergeOnOwnerResume() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 4 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20_000);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // Frame 0: first 15k rows are dense 1T (triggers owner chunk resume under tight limit),
                // last 5k rows belong to one huge bucket at 01:00:00 with 500 distinct keys continuing across Frame 1.
                execute(compiler, "CREATE TABLE span_t AS ("
                        + "SELECT CASE WHEN x <= 15_000 THEN '2026-01-01'::TIMESTAMP + x * 1_000L "
                        + "ELSE '2026-01-01T01:00:00Z'::TIMESTAMP END ts, "
                        + "('K' || (x % 500))::VARCHAR k, x v "
                        + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE TABLE span_hash (ts TIMESTAMP, k VARCHAR, v LONG)", ctx);
                execute(compiler, "INSERT INTO span_hash SELECT * FROM span_t", ctx);

                final String sql = "SELECT timestamp_floor('1T', ts) b, k, count(*), sum(v) FROM %s GROUP BY b, k ORDER BY b, k";
                final long expectedRows;
                final long expectedSum;
                try (RecordCursorFactory f = compiler.compile(sql.formatted("span_hash"), ctx).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(ctx)) {
                    long rows = 0, sum = 0;
                    Record r = c.getRecord();
                    while (c.hasNext()) {
                        rows++;
                        sum += r.getLong(3);
                    }
                    expectedRows = rows;
                    expectedSum = sum;
                }

                // 8 MiB limit with 4 KiB small map pages fits 128-shard span maps while forcing frame 0's
                // 15k dense buckets (~900 KiB > 400 KiB per-frame wave-0 budget) to pause and resume on owner.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1024 * 1024L);
                try (RecordCursorFactory f = compiler.compile(sql.formatted("span_t"), ctx).getRecordCursorFactory()) {
                    AsyncStreamGroupByRecordCursorFactory stream = findStreamFactory(f);
                    Assert.assertNotNull(stream);
                    long rows = 0, sum = 0;
                    final int shardMerges;
                    try (RecordCursor c = f.getCursor(ctx)) {
                        Record r = c.getRecord();
                        while (c.hasNext()) {
                            rows++;
                            sum += r.getLong(3);
                        }
                        shardMerges = stream.getAtom().getShardMergeCount();
                    }
                    Assert.assertEquals(expectedRows, rows);
                    Assert.assertEquals(expectedSum, sum);
                    Assert.assertTrue("expected shard merge > 0", shardMerges > 0);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void test32KiBLimitAndMidChunkCancellationReuse() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20_000);
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE tight_t AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 1_000L) ts, x::DOUBLE d "
                        + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, "CREATE VIEW v_tight AS (SELECT ts, d FROM tight_t WHERE d > 0)", ctx);

                // 1. 32 KiB limit (below the old 64 KiB floor!) succeeds on unkeyed stream GROUP BY
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(32 * 1024L)) {
                    ctx.setMemoryTracker(tracker);
                    try (RecordCursorFactory f = compiler.compile("SELECT ts, count(*), sum(d) FROM v_tight SAMPLE BY 1T", ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(100_000L, drainCount(f, ctx));
                    } finally {
                        ctx.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }

                // 2. Mid-chunk cancellation releases pinned frame and MemoryTracker cleanly and allows factory reuse
                try (
                        LimitedMemoryTracker tracker = new LimitedMemoryTracker(512 * 1024L);
                        RecordCursorFactory factory = compiler.compile("SELECT ts, count(*), sum(d), avg(d) FROM v_tight SAMPLE BY 1T", ctx).getRecordCursorFactory()
                ) {
                    for (int tripAt : new int[]{1, 5, 25, 100}) {
                        final AtomicLong checks = new AtomicLong();
                        try (NetworkSqlExecutionCircuitBreaker net = new NetworkSqlExecutionCircuitBreaker(engine,
                                new DefaultSqlExecutionCircuitBreakerConfiguration() {
                                    @Override
                                    public int getCircuitBreakerThrottle() {
                                        return 0;
                                    }
                                })) {
                            final CountingSqlExecutionCircuitBreaker breaker = new CountingSqlExecutionCircuitBreaker(net) {
                                @Override
                                public void statefulThrowExceptionIfTripped() {
                                    if (checks.incrementAndGet() >= tripAt) {
                                        net.cancel();
                                    }
                                    super.statefulThrowExceptionIfTripped();
                                }

                                @Override
                                public void statefulThrowExceptionIfTrippedNoThrottle() {
                                    if (checks.incrementAndGet() >= tripAt) {
                                        net.cancel();
                                    }
                                    super.statefulThrowExceptionIfTrippedNoThrottle();
                                }
                            };
                            try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4)
                                    .with(ctx.getSecurityContext(), null, null, -1, breaker)) {
                                cancelCtx.setMemoryTracker(tracker);
                                try {
                                    drainCount(factory, cancelCtx);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                                }
                                Assert.assertEquals("leak after cancel at " + tripAt, 0, tracker.getUsed());
                            }
                        }
                        // Reuse the exact same factory after cancellation
                        ctx.setMemoryTracker(tracker);
                        try {
                            Assert.assertEquals(100_000L, drainCount(factory, ctx));
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals("leak after reuse", 0, tracker.getUsed());
                    }
                }
            });
        });
    }

    private static void assertPlanContains(RecordCursorFactory factory, SqlExecutionContext ctx, String expected) throws Exception {
        io.questdb.griffin.TextPlanSink sink = new io.questdb.griffin.TextPlanSink();
        sink.of(factory, ctx);
        TestUtils.assertContains(sink.getSink(), expected);
    }

    private static long drainCount(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            long count = 0;
            while (cursor.hasNext()) {
                count++;
            }
            return count;
        }
    }

    private static AsyncStreamGroupByRecordCursorFactory findStreamFactory(RecordCursorFactory factory) {
        RecordCursorFactory curr = factory;
        while (curr != null) {
            if (curr instanceof AsyncStreamGroupByRecordCursorFactory s) {
                return s;
            }
            curr = curr.getBaseFactory();
        }
        return null;
    }

    private static String readHash(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        long rows = 0;
        long sumCount = 0;
        long sumV = 0;
        double sumAvg = 0;
        long sumFirst = 0;
        long sumLast = 0;
        try (RecordCursor c = factory.getCursor(ctx)) {
            final Record r = c.getRecord();
            while (c.hasNext()) {
                rows++;
                sumCount += r.getLong(1);
                sumV += r.getLong(2);
                sumAvg += r.getDouble(3);
                sumFirst += r.getLong(4);
                sumLast += r.getLong(5);
            }
        }
        return rows + ":" + sumCount + ":" + sumV + ":" + Math.round(sumAvg) + ":" + sumFirst + ":" + sumLast;
    }

    private static double sumDoubleCol(SqlCompiler compiler, String sql, SqlExecutionContext ctx, int col) throws Exception {
        double sum = 0;
        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor c = f.getCursor(ctx)) {
            final Record r = c.getRecord();
            while (c.hasNext()) {
                sum += r.getDouble(col);
            }
        }
        return sum;
    }
}
