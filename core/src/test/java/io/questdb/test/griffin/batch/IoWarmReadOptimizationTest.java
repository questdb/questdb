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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.IoFdCache;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end integration tests for warm explicit-IO FD caching, DDL/DML staleness proofs across
 * WAL and non-WAL tables, Linux {@code RWF_NOWAIT} cold-backoff detection, and warm-only
 * L2-friendly window sizing.
 */
public class IoWarmReadOptimizationTest extends AbstractCairoTest {

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 4);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testDdlAndDmlStalenessMatrixNeverServesStaleData() throws Exception {
        for (boolean isWal : new boolean[]{false, true}) {
            final String walClause = isWal ? "WAL" : "BYPASS WAL";
            final String tbl = isWal ? "stale_wal" : "stale_nowal";
            final String renamed = tbl + "_renamed";
            final String nonPart = tbl + "_nonpart";
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            assertMemoryLeak(() -> {
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    // 1. Initial multi-partition table + warm cache population
                    execute("CREATE TABLE " + tbl + " (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x, 'v1_' || x, ('2024-01-01'::TIMESTAMP + ((x - 1) / 100) * 86_400_000_000L + ((x - 1) % 100) * 1_000_000L)::TIMESTAMP FROM long_sequence(500)");
                    drainWalIfNeeded(isWal);
                    // x = 1..500: sum = 125250, max('v1_' || x) = 'v1_99'
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n500\t125250\tv1_99\n");
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n500\t125250\tv1_99\n");
                    if (!Os.isWindows()) {
                        Assert.assertTrue("expected IoFdCache hits on warm repeat", engine.getIoFdCache().getHits() > 0);
                    }

                    // 2. In-order append to active tail partition (same inode): cache hits AND immediately sees new rows!
                    final long hitsBeforeAppend = engine.getIoFdCache().getHits();
                    execute("INSERT INTO " + tbl + " VALUES (10_000, 'tail_new', '2024-01-05T12:00:00.000000Z')");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n501\t135250\tv1_99\n");
                    if (!Os.isWindows()) {
                        Assert.assertTrue("in-order append must reuse cached fds", engine.getIoFdCache().getHits() > hitsBeforeAppend);
                    }

                    // 3. O3 insert into an existing earlier partition (rewrites partition under new nameTxn)
                    execute("INSERT INTO " + tbl + " VALUES (20_000, 'o3_val', '2024-01-02T00:00:00.500000Z')");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), min(v), max(v) FROM " + tbl, "count\tsum\tmin\tmax\n502\t155250\to3_val\tv1_99\n");

                    // 4. ALTER TABLE DROP PARTITION + re-insert into exact same partition timestamp!
                    // Drops 2024-01-02: x = 101..200 (100 rows, sum = 15050) + o3_val (20000) -> 401 rows, sum = 120200.
                    execute("ALTER TABLE " + tbl + " DROP PARTITION LIST '2024-01-02'");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x) FROM " + tbl, "count\tsum\n401\t120200\n");
                    // Re-inserts 50 rows with x + 50_000 (sum = 2_501_275) -> 451 rows, sum = 2_621_475.
                    execute("INSERT INTO " + tbl + " SELECT x + 50_000, 'reborn_' || x, ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(50)");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n451\t2621475\tv1_99\n");

                    // 5. ALTER TABLE ADD COLUMN + DROP COLUMN
                    execute("ALTER TABLE " + tbl + " ADD COLUMN extra DOUBLE");
                    execute("INSERT INTO " + tbl + " VALUES (30_000, 'with_extra', '2024-01-06T00:00:00.000000Z', 42.5)");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), sum(extra), max(v) FROM " + tbl, "count\tsum\tsum1\tmax\n452\t2651475\t42.5\twith_extra\n");
                    execute("ALTER TABLE " + tbl + " DROP COLUMN extra");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n452\t2651475\twith_extra\n");

                    // 6. ALTER TABLE CONVERT PARTITION TO PARQUET (mixed Native + Parquet partitions)
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n452\t2651475\twith_extra\n");
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n452\t2651475\twith_extra\n");

                    // 7. TRUNCATE TABLE (partitioned) + re-insert with completely different values
                    execute("TRUNCATE TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x) FROM " + tbl, "count\tsum\n0\tnull\n");
                    // 80 rows: x * 7 -> sum = 7 * 80 * 81 / 2 = 22680, max('after_trunc_' || x) = 'after_trunc_9'.
                    execute("INSERT INTO " + tbl + " SELECT x * 7, 'after_trunc_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(80)");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n80\t22680\tafter_trunc_9\n");

                    // 8. TRUNCATE TABLE on PARTITION BY NONE (in-place file truncation!)
                    execute("CREATE TABLE " + nonPart + " (x LONG, v VARCHAR)");
                    execute("INSERT INTO " + nonPart + " SELECT x, 'np1_' || x FROM long_sequence(200)");
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + nonPart, "count\tsum\tmax\n200\t20100\tnp1_99\n");
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + nonPart, "count\tsum\tmax\n200\t20100\tnp1_99\n");
                    execute("TRUNCATE TABLE " + nonPart);
                    execute("INSERT INTO " + nonPart + " SELECT x * 13, 'np2_' || x FROM long_sequence(50)");
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + nonPart, "count\tsum\tmax\n50\t16575\tnp2_9\n");

                    // 9. RENAME TABLE + query new name + recreate old name with different data
                    execute("RENAME TABLE " + tbl + " TO " + renamed);
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + renamed, "count\tsum\tmax\n80\t22680\tafter_trunc_9\n");
                    execute("CREATE TABLE " + tbl + " (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x * 100, 'fresh_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(30)");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n30\t46500\tfresh_9\n");

                    // 10. DROP TABLE + CREATE TABLE with same name + different schema/values
                    execute("DROP TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                    execute("CREATE TABLE " + tbl + " (x DOUBLE, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x * 0.25, 'recreated_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(40)");
                    drainWalIfNeeded(isWal);
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n40\t205.0\trecreated_9\n");

                    // 11. engine.releaseInactive() evicts idle FDs under test TTL cleanly and subsequent queries re-warm
                    if (!Os.isWindows()) {
                        Assert.assertTrue("expected cached FDs before idle sweep", engine.getIoFdCache().getSize() > 0);
                    }
                    engine.releaseInactive();
                    Assert.assertEquals(0, engine.getIoFdCache().getSize());
                    assertBatchSql("SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n40\t205.0\trecreated_9\n");

                    // 12. Concurrent reader + writer (appends + O3) while warm queries execute continuously
                    final AtomicBoolean stopWriter = new AtomicBoolean(false);
                    final AtomicInteger writerInserts = new AtomicInteger(0);
                    final AtomicReference<Throwable> writerErr = new AtomicReference<>();
                    final CountDownLatch writerStarted = new CountDownLatch(1);
                    final Thread writer = new Thread(() -> {
                        try (SqlExecutionContextImpl writerCtx = new SqlExecutionContextImpl(engine, 1)
                                .with(sqlExecutionContext.getSecurityContext())) {
                            writerStarted.countDown();
                            for (int i = 1; i <= 15 && !stopWriter.get(); i++) {
                                engine.execute(
                                        "INSERT INTO " + renamed + " VALUES (" + (90_000 + i) + ", 'conc_" + i
                                                + "', ('2024-01-01'::TIMESTAMP + " + (i * 500_000L) + ")::TIMESTAMP)",
                                        writerCtx
                                );
                                writerInserts.incrementAndGet();
                                if (isWal) {
                                    drainWalQueue();
                                }
                            }
                        } catch (Throwable th) {
                            writerErr.set(th);
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "io-fd-cache-conc-writer");
                    writer.start();
                    Assert.assertTrue(writerStarted.await(10, TimeUnit.SECONDS));
                    for (int q = 0; q < 20; q++) {
                        final StringSink sink = new StringSink();
                        printSql("SELECT count(), sum(x) FROM " + renamed, sink);
                        Assert.assertTrue(sink.length() > 0);
                    }
                    stopWriter.set(true);
                    writer.join(15_000);
                    Assert.assertFalse(writer.isAlive());
                    if (writerErr.get() != null) {
                        throw new AssertionError("concurrent writer failed", writerErr.get());
                    }
                    drainWalIfNeeded(isWal);
                    final int inserted = writerInserts.get();
                    final long expectedCount = 80L + inserted;
                    final long expectedSum = 22_680L + inserted * 90_000L + (long) inserted * (inserted + 1) / 2L;
                    String expectedMax = "after_trunc_9";
                    for (int i = 1; i <= inserted; i++) {
                        final String candidate = "conc_" + i;
                        if (candidate.compareTo(expectedMax) > 0) {
                            expectedMax = candidate;
                        }
                    }
                    assertBatchSql(
                            "SELECT count(), sum(x), max(v) FROM " + renamed,
                            "count\tsum\tmax\n" + expectedCount + '\t' + expectedSum + '\t' + expectedMax + '\n'
                    );

                    execute("DROP TABLE " + tbl);
                    execute("DROP TABLE " + renamed);
                    execute("DROP TABLE " + nonPart);
                    drainWalIfNeeded(isWal);
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
            });
        }
    }

    @Test
    public void testFaultInjectionOpenAndCloseFailuresHaveZeroLeaks() throws Exception {
        final AtomicBoolean failOpen = new AtomicBoolean(false);
        final AtomicBoolean failClose = new AtomicBoolean(false);
        final LongHashSet trackedFds = new LongHashSet();
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean isTracked;
                synchronized (trackedFds) {
                    isTracked = trackedFds.remove(fd) != -1;
                }
                final boolean isOk = super.close(fd);
                if (isTracked && failClose.compareAndSet(true, false)) {
                    return false;
                }
                return isOk;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final boolean isTarget = Utf8s.containsAscii(name, "io_fd_fault~") && Utf8s.endsWithAscii(name, Files.SEPARATOR + "x.d");
                if (isTarget && failOpen.get()) {
                    return -1;
                }
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && isTarget) {
                    synchronized (trackedFds) {
                        trackedFds.add(fd);
                    }
                }
                return fd;
            }
        };
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        assertMemoryLeak(faultFf, () -> {
            execute("""
                    CREATE TABLE io_fd_fault AS (
                        SELECT x, ('v_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 100) * 86_400_000_000L + ((x - 1) % 100) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Warm query runs with custom facade (cache bypassed)
                assertBatchSql("SELECT count(), sum(x), max(v) FROM io_fd_fault", "count\tsum\tmax\n500\t125250\tv_99\n");
                Assert.assertEquals(0, engine.getIoFdCache().getSize());

                // Inject open failure
                failOpen.set(true);
                try {
                    printSql("SELECT sum(x) FROM io_fd_fault", new StringSink());
                    Assert.fail("expected CairoException on injected open failure");
                } catch (CairoException expected) {
                    // Expected
                } finally {
                    failOpen.set(false);
                }

                // Inject close failure on a tracked column FD and verify it actually fires and throws!
                failClose.set(true);
                boolean isCloseFailed = false;
                try {
                    printSql("SELECT sum(x) FROM io_fd_fault", new StringSink());
                } catch (CairoException expected) {
                    isCloseFailed = true;
                    TestUtils.assertContains(expected.getFlyweightMessage(), "could not close column file");
                } finally {
                    failClose.set(false);
                }
                Assert.assertTrue("expected CairoException on injected close failure", isCloseFailed);
                Assert.assertFalse("close fault must have been consumed", failClose.get());

                // Table remains completely healthy
                assertBatchSql("SELECT count(), sum(x), max(v) FROM io_fd_fault", "count\tsum\tmax\n500\t125250\tv_99\n");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testWarmL2WindowSizingVsColdNowaitBackoffAndDirectIo() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool workerPool = new TestWorkerPool("io-warm-l2", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            TestUtils.execute(workerPool, (e, compiler, ctx) -> {
                // 262_144 rows (~100 B/row VARCHAR + 8 B LONG = ~28 MiB across 1 partition):
                // - Warm buffered io (512 KiB L2 cap): ~50+ windows
                // - Cold NOWAIT_EAGAIN backoff (full 8 MiB half-budget): <= ~8 windows
                // - direct_io (full 8 MiB half-budget + ahead2): <= ~8 windows
                e.execute("""
                        CREATE TABLE wide_l2 AS (
                            SELECT x,
                                   (x + 1)::LONG y,
                                   (x + 2)::LONG z,
                                   (x + 3)::LONG w,
                                   rpad(x::VARCHAR, 84, 'w')::VARCHAR v,
                                   ('2024-01-01'::TIMESTAMP + x * 100_000L)::TIMESTAMP ts
                            FROM long_sequence(262_144)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

                final String fixedSql = "SELECT count(), sum(x), sum(y), sum(z), sum(w) FROM wide_l2";
                final String wideSql = "SELECT count(), sum(x), max(v) FROM wide_l2";
                final String lateSql = "SELECT count(), sum(x), max(v) FROM wide_l2 WHERE x % 100 = 0";

                final long rows = 262_144L;
                final long sumX = rows * (rows + 1L) / 2L;
                final StringSink expectedFixed = new StringSink();
                expectedFixed.put("count\tsum\tsum1\tsum2\tsum3\n")
                        .put(rows).put('\t')
                        .put(sumX).put('\t')
                        .put(sumX + rows).put('\t')
                        .put(sumX + 2L * rows).put('\t')
                        .put(sumX + 3L * rows).put('\n');

                String maxWideV = "";
                long lateCount = 0;
                long lateSumX = 0;
                String maxLateV = "";
                final String pad84 = "w".repeat(84);
                for (long x = 1; x <= rows; x++) {
                    final String s = Long.toString(x);
                    final String v = s + pad84.substring(s.length());
                    if (v.compareTo(maxWideV) > 0) {
                        maxWideV = v;
                    }
                    if (x % 100 == 0) {
                        lateCount++;
                        lateSumX += x;
                        if (v.compareTo(maxLateV) > 0) {
                            maxLateV = v;
                        }
                    }
                }
                final StringSink expectedWide = new StringSink();
                expectedWide.put("count\tsum\tmax\n").put(rows).put('\t').put(sumX).put('\t').put(maxWideV).put('\n');
                final StringSink expectedLate = new StringSink();
                expectedLate.put("count\tsum\tmax\n").put(lateCount).put('\t').put(lateSumX).put('\t').put(maxLateV).put('\n');

                // 1. Warm buffered io: use real Linux preadv2(RWF_NOWAIT) on Linux, and deterministic
                //    NowaitReader on non-Linux so macOS CI never flakes on 500 us scheduler jitter.
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                final FileReadPool pool = e.getFileReadPool();
                if (!Os.isLinux()) {
                    pool.setNowaitReaderForTesting(Files::read);
                }
                final long warmWideWindows;
                final long warmFixedWindows;
                try {
                    TestUtils.assertEquals(expectedWide, printBatch(compiler, ctx, wideSql));
                    TestUtils.assertEquals(expectedFixed, printBatch(compiler, ctx, fixedSql));

                    final PlanAnalysis warmWide = analyzeBatch(compiler, ctx, wideSql, expectedWide);
                    final PlanAnalysis warmFixed = analyzeBatch(compiler, ctx, fixedSql, expectedFixed);
                    warmWideWindows = warmWide.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    warmFixedWindows = warmFixed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                } finally {
                    pool.setNowaitReaderForTesting(null);
                }

                // 2. Cold Linux NOWAIT_EAGAIN: flips isWarmNonBlocking() to false so IoMorselSource immediately
                //    widens to full 8 MiB windows (and skips preadNowait during the 64-batch backoff window)!
                final AtomicInteger eagainProbes = new AtomicInteger();
                pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                    eagainProbes.incrementAndGet();
                    return FileReadPool.NOWAIT_EAGAIN;
                });
                final long coldWideWindows;
                final long coldFixedWindows;
                try {
                    final PlanAnalysis coldWide = analyzeBatch(compiler, ctx, wideSql, expectedWide);
                    final PlanAnalysis coldFixed = analyzeBatch(compiler, ctx, fixedSql, expectedFixed);
                    coldWideWindows = coldWide.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    coldFixedWindows = coldFixed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                } finally {
                    pool.setNowaitReaderForTesting(null);
                }

                Assert.assertTrue("cold NOWAIT_EAGAIN probes must trigger backoff [probes=" + eagainProbes.get() + "]",
                        eagainProbes.get() >= 1 && eagainProbes.get() <= 4);
                Assert.assertTrue(
                        "warm wide scan must use L2-friendly ~512 KiB windows while cold uses full 8 MiB windows [warm="
                                + warmWideWindows + ", cold=" + coldWideWindows + "]",
                        warmWideWindows >= coldWideWindows * 3
                );
                Assert.assertTrue(
                        "warm fixed scan must use L2-friendly ~512 KiB windows while cold uses full 8 MiB windows [warm="
                                + warmFixedWindows + ", cold=" + coldFixedWindows + "]",
                        warmFixedWindows >= coldFixedWindows * 2
                );

                // 3. direct_io must also keep full 8 MiB windows (never capped to 512 KiB)
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "direct_io");
                final PlanAnalysis directWide = analyzeBatch(compiler, ctx, wideSql, expectedWide);
                final long directWideWindows = directWide.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                Assert.assertTrue(
                        "direct_io must use full 8 MiB windows [warm=" + warmWideWindows + ", direct=" + directWideWindows + "]",
                        warmWideWindows >= directWideWindows * 3
                );

                // 4. Late-filtered query maintains exact parity in both io and direct_io
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                TestUtils.assertEquals(expectedLate, printBatch(compiler, ctx, lateSql));
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "direct_io");
                TestUtils.assertEquals(expectedLate, printBatch(compiler, ctx, lateSql));

                e.execute("DROP TABLE wide_l2", ctx);
            }, configuration, LOG);
        });
    }

    @Test
    public void testWarmRepeatMultiPartitionQueryHitsFdCacheWithZeroSubmitLocks() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool workerPool = new TestWorkerPool("io-warm-fd", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            TestUtils.execute(workerPool, (e, compiler, ctx) -> {
                // 10 daily partitions with fixed + VARCHAR + aux-only queries + Parquet partitions
                e.execute("""
                        CREATE TABLE mp_warm AS (
                            SELECT x,
                                   (x * 0.5)::DOUBLE d,
                                   ('val_' || x)::VARCHAR v,
                                   ('2024-01-01'::TIMESTAMP + ((x - 1) / 500) * 86_400_000_000L + ((x - 1) % 500) * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(5_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

                final ObjList<String> nativeQueries = new ObjList<>(4);
                nativeQueries.add("SELECT count(), sum(x), sum(d) FROM mp_warm");
                nativeQueries.add("SELECT count(), sum(x), max(v) FROM mp_warm WHERE x % 7 = 0");
                nativeQueries.add("SELECT count() FROM mp_warm WHERE v IS NOT NULL");
                nativeQueries.add("SELECT count(), sum(x) FROM mp_warm WHERE ts BETWEEN '2024-01-02T00:01:00Z' AND '2024-01-08T00:05:00Z'");

                final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
                final long loTs = MicrosTimestampDriver.floor("2024-01-02T00:01:00.000000Z");
                final long hiTs = MicrosTimestampDriver.floor("2024-01-08T00:05:00.000000Z");
                long allSum = 0;
                long mod7Count = 0;
                long mod7Sum = 0;
                String mod7Max = "";
                long betweenCount = 0;
                long betweenSum = 0;
                for (long x = 1; x <= 5_000; x++) {
                    allSum += x;
                    if (x % 7 == 0) {
                        mod7Count++;
                        mod7Sum += x;
                        final String v = "val_" + x;
                        if (v.compareTo(mod7Max) > 0) {
                            mod7Max = v;
                        }
                    }
                    final long ts = baseTs + ((x - 1) / 500) * 86_400_000_000L + ((x - 1) % 500) * 1_000_000L;
                    if (ts >= loTs && ts <= hiTs) {
                        betweenCount++;
                        betweenSum += x;
                    }
                }
                final ObjList<StringSink> expectedResults = new ObjList<>(4);
                final StringSink exp0 = new StringSink();
                exp0.put("count\tsum\tsum1\n5000\t").put(allSum).put('\t').put(allSum * 0.5).put('\n');
                expectedResults.add(exp0);
                final StringSink exp1 = new StringSink();
                exp1.put("count\tsum\tmax\n").put(mod7Count).put('\t').put(mod7Sum).put('\t').put(mod7Max).put('\n');
                expectedResults.add(exp1);
                final StringSink exp2 = new StringSink();
                exp2.put("count\n5000\n");
                expectedResults.add(exp2);
                final StringSink exp3 = new StringSink();
                exp3.put("count\tsum\n").put(betweenCount).put('\t').put(betweenSum).put('\n');
                expectedResults.add(exp3);

                final IoFdCache fdCache = e.getIoFdCache();
                final FileReadPool pool = e.getFileReadPool();
                fdCache.clear();

                // Cold pass: populates IoFdCache across all 10 partitions
                final long locksBeforeCold = pool.getSubmitLockCount();
                for (int q = 0, n = nativeQueries.size(); q < n; q++) {
                    final String sql = nativeQueries.getQuick(q);
                    final StringSink actual = printBatch(compiler, ctx, sql);
                    TestUtils.assertEquals(sql, expectedResults.getQuick(q), actual);
                }
                final long coldLocks = pool.getSubmitLockCount() - locksBeforeCold;
                Assert.assertTrue("cold multi-partition pass must submit async tasks", coldLocks > 0);
                if (!Os.isWindows()) {
                    Assert.assertTrue("cold pass must populate IoFdCache", fdCache.getSize() > 0);
                    Assert.assertTrue("cold pass must record misses", fdCache.getMisses() > 0);
                }

                // Warm repeat passes on full-partition native queries: ZERO misses, ZERO FileReadPool submit locks!
                // On non-Linux, install deterministic NowaitReader so macOS CI cannot flake on 500 us timer pauses.
                if (!Os.isLinux()) {
                    pool.setNowaitReaderForTesting(Files::read);
                }
                try {
                    final long missesBeforeWarm = fdCache.getMisses();
                    final long hitsBeforeWarm = fdCache.getHits();
                    final long locksBeforeWarm = pool.getSubmitLockCount();
                    for (int iter = 0; iter < 3; iter++) {
                        for (int q = 0; q < 3; q++) {
                            final String sql = nativeQueries.getQuick(q);
                            final StringSink actual = printBatch(compiler, ctx, sql);
                            TestUtils.assertEquals(sql, expectedResults.getQuick(q), actual);
                        }
                    }
                    if (!Os.isWindows()) {
                        Assert.assertEquals("warm repeat queries must incur 0 FD cache misses", missesBeforeWarm, fdCache.getMisses());
                        Assert.assertTrue("warm repeat queries must hit FD cache", fdCache.getHits() > hitsBeforeWarm);
                        Assert.assertEquals("warm repeat queries must incur 0 FileReadPool submit locks", locksBeforeWarm, pool.getSubmitLockCount());
                    }
                } finally {
                    pool.setNowaitReaderForTesting(null);
                }

                // Interval query with boundary Search also reuses ts.d FD from IoFdCache with 0 new misses!
                final long missesBeforeBetween = fdCache.getMisses();
                final StringSink actualBetween = printBatch(compiler, ctx, nativeQueries.getQuick(3));
                TestUtils.assertEquals(expectedResults.getQuick(3), actualBetween);
                if (!Os.isWindows()) {
                    Assert.assertEquals("boundary interval search must reuse cached ts.d fd", missesBeforeBetween, fdCache.getMisses());
                }

                // Convert 2 partitions to Parquet: Parquet partitions reuse data.parquet FD from IoFdCache!
                e.execute("ALTER TABLE mp_warm CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", ctx);
                TestUtils.assertEquals(expectedResults.getQuick(0), printBatch(compiler, ctx, nativeQueries.getQuick(0)));
                final long missesAfterFirstMixed = fdCache.getMisses();
                final long hitsAfterFirstMixed = fdCache.getHits();
                TestUtils.assertEquals(expectedResults.getQuick(0), printBatch(compiler, ctx, nativeQueries.getQuick(0)));
                if (!Os.isWindows()) {
                    Assert.assertEquals("repeat mixed native+parquet query must incur 0 FD cache misses", missesAfterFirstMixed, fdCache.getMisses());
                    Assert.assertTrue("repeat mixed query must hit FD cache", fdCache.getHits() > hitsAfterFirstMixed);
                }

                e.execute("DROP TABLE mp_warm", ctx);
            }, configuration, LOG);
        });
    }

    private static PlanAnalysis analyzeBatch(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            StringSink expected
    ) throws Exception {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (BatchMetrics metrics = BatchMetrics.open();
             RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor c = f.getCursor(ctx)) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(c, f.getMetadata(), actual);
            TestUtils.assertEquals(sql, expected, actual);
            return metrics.metrics();
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static StringSink printBatch(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws Exception {
        final StringSink sink = new StringSink();
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor c = f.getCursor(ctx)) {
            CursorPrinter.println(c, f.getMetadata(), sink);
        } finally {
            ctx.setQueryEngine(prev);
        }
        return sink;
    }

    private void assertBatchSql(String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            printSql(sql, actual);
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void drainWalIfNeeded(boolean isWal) {
        if (isWal) {
            drainWalQueue();
        }
    }
}
