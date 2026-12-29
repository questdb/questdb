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
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);
                    if (!Os.isWindows()) {
                        Assert.assertTrue("expected IoFdCache hits on warm repeat", engine.getIoFdCache().getHits() > 0);
                    }

                    // 2. In-order append to active tail partition (same inode): cache hits AND immediately sees new rows!
                    final long hitsBeforeAppend = engine.getIoFdCache().getHits();
                    execute("INSERT INTO " + tbl + " VALUES (10_000, 'tail_new', '2024-01-05T12:00:00.000000Z')");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);
                    if (!Os.isWindows()) {
                        Assert.assertTrue("in-order append must reuse cached fds", engine.getIoFdCache().getHits() > hitsBeforeAppend);
                    }

                    // 3. O3 insert into an existing earlier partition (rewrites partition under new nameTxn)
                    execute("INSERT INTO " + tbl + " VALUES (20_000, 'o3_val', '2024-01-02T00:00:00.500000Z')");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), min(v), max(v) FROM " + tbl);

                    // 4. ALTER TABLE DROP PARTITION + re-insert into exact same partition timestamp!
                    execute("ALTER TABLE " + tbl + " DROP PARTITION LIST '2024-01-02'");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x) FROM " + tbl);
                    execute("INSERT INTO " + tbl + " SELECT x + 50_000, 'reborn_' || x, ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(50)");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 5. ALTER TABLE ADD COLUMN + DROP COLUMN
                    execute("ALTER TABLE " + tbl + " ADD COLUMN extra DOUBLE");
                    execute("INSERT INTO " + tbl + " VALUES (30_000, 'with_extra', '2024-01-06T00:00:00.000000Z', 42.5)");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), sum(extra), max(v) FROM " + tbl);
                    execute("ALTER TABLE " + tbl + " DROP COLUMN extra");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 6. ALTER TABLE CONVERT PARTITION TO PARQUET (mixed Native + Parquet partitions)
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 7. TRUNCATE TABLE (partitioned) + re-insert with completely different values
                    execute("TRUNCATE TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x) FROM " + tbl);
                    execute("INSERT INTO " + tbl + " SELECT x * 7, 'after_trunc_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(80)");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 8. TRUNCATE TABLE on PARTITION BY NONE (in-place file truncation!)
                    execute("CREATE TABLE " + nonPart + " (x LONG, v VARCHAR)");
                    execute("INSERT INTO " + nonPart + " SELECT x, 'np1_' || x FROM long_sequence(200)");
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + nonPart);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + nonPart);
                    execute("TRUNCATE TABLE " + nonPart);
                    execute("INSERT INTO " + nonPart + " SELECT x * 13, 'np2_' || x FROM long_sequence(50)");
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + nonPart);

                    // 9. RENAME TABLE + query new name + recreate old name with different data
                    execute("RENAME TABLE " + tbl + " TO " + renamed);
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + renamed);
                    execute("CREATE TABLE " + tbl + " (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x * 100, 'fresh_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(30)");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 10. DROP TABLE + CREATE TABLE with same name + different schema/values
                    execute("DROP TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                    execute("CREATE TABLE " + tbl + " (x DOUBLE, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x * 0.25, 'recreated_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(40)");
                    drainWalIfNeeded(isWal);
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 11. engine.releaseInactive() evicts idle FDs under test TTL cleanly and subsequent queries re-warm
                    if (!Os.isWindows()) {
                        Assert.assertTrue("expected cached FDs before idle sweep", engine.getIoFdCache().getSize() > 0);
                    }
                    engine.releaseInactive();
                    Assert.assertEquals(0, engine.getIoFdCache().getSize());
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + tbl);

                    // 12. Concurrent reader + writer (appends + O3) while warm queries execute continuously
                    final AtomicBoolean stopWriter = new AtomicBoolean(false);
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
                    assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM " + renamed);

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
                assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM io_fd_fault");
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
                assertBatchMatchesLegacy("SELECT count(), sum(x), max(v) FROM io_fd_fault");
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

                final StringSink expectedFixed = printWithEngine(compiler, ctx, fixedSql, QueryEngine.LEGACY);
                final StringSink expectedWide = printWithEngine(compiler, ctx, wideSql, QueryEngine.LEGACY);
                final StringSink expectedLate = printWithEngine(compiler, ctx, lateSql, QueryEngine.LEGACY);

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
                    TestUtils.assertEquals(expectedWide, printWithEngine(compiler, ctx, wideSql, QueryEngine.BATCH));
                    TestUtils.assertEquals(expectedFixed, printWithEngine(compiler, ctx, fixedSql, QueryEngine.BATCH));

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
                TestUtils.assertEquals(expectedLate, printWithEngine(compiler, ctx, lateSql, QueryEngine.BATCH));
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "direct_io");
                TestUtils.assertEquals(expectedLate, printWithEngine(compiler, ctx, lateSql, QueryEngine.BATCH));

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

                final IoFdCache fdCache = e.getIoFdCache();
                final FileReadPool pool = e.getFileReadPool();
                fdCache.clear();

                // Cold pass: populates IoFdCache across all 10 partitions
                final long locksBeforeCold = pool.getSubmitLockCount();
                for (int q = 0, n = nativeQueries.size(); q < n; q++) {
                    final String sql = nativeQueries.getQuick(q);
                    final StringSink expected = printWithEngine(compiler, ctx, sql, QueryEngine.LEGACY);
                    final StringSink actual = printWithEngine(compiler, ctx, sql, QueryEngine.BATCH);
                    TestUtils.assertEquals(sql, expected, actual);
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
                            final StringSink expected = printWithEngine(compiler, ctx, sql, QueryEngine.LEGACY);
                            final StringSink actual = printWithEngine(compiler, ctx, sql, QueryEngine.BATCH);
                            TestUtils.assertEquals(sql, expected, actual);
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
                final StringSink expectedBetween = printWithEngine(compiler, ctx, nativeQueries.getQuick(3), QueryEngine.LEGACY);
                final StringSink actualBetween = printWithEngine(compiler, ctx, nativeQueries.getQuick(3), QueryEngine.BATCH);
                TestUtils.assertEquals(expectedBetween, actualBetween);
                if (!Os.isWindows()) {
                    Assert.assertEquals("boundary interval search must reuse cached ts.d fd", missesBeforeBetween, fdCache.getMisses());
                }

                // Convert 2 partitions to Parquet: Parquet partitions reuse data.parquet FD from IoFdCache!
                e.execute("ALTER TABLE mp_warm CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", ctx);
                final StringSink expectedMixed = printWithEngine(compiler, ctx, nativeQueries.getQuick(0), QueryEngine.LEGACY);
                TestUtils.assertEquals(expectedMixed, printWithEngine(compiler, ctx, nativeQueries.getQuick(0), QueryEngine.BATCH));
                final long missesAfterFirstMixed = fdCache.getMisses();
                final long hitsAfterFirstMixed = fdCache.getHits();
                TestUtils.assertEquals(expectedMixed, printWithEngine(compiler, ctx, nativeQueries.getQuick(0), QueryEngine.BATCH));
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

    private static StringSink printWithEngine(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            QueryEngine qe
    ) throws Exception {
        final StringSink sink = new StringSink();
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(qe);
        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor c = f.getCursor(ctx)) {
            CursorPrinter.println(c, f.getMetadata(), sink);
        } finally {
            ctx.setQueryEngine(prev);
        }
        return sink;
    }

    private void assertBatchMatchesLegacy(String sql) throws Exception {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, expected);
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
