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
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.TestDeltaHarness;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic tests covering M2 Scan and Parquet improvements (Items 16-19):
 * lazy Parquet footer parsing, read_parquet footer cache, io-mode non-blocking
 * read-first and multi-window prefetch, and Delta pooling / leak-freedom.
 */
public class BatchM2ScanAndParquetTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testIoModeNonBlockingReadFirstAndPrefetchAhead() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool workerPool = new TestWorkerPool("m2-io", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            TestUtils.execute(workerPool, (e, compiler, ctx) -> {
                e.execute("""
                        CREATE TABLE io_t AS (
                            SELECT x,
                                   (x * 0.5)::DOUBLE d,
                                   ('v_' || x)::VARCHAR v,
                                   ('2024-01-01'::TIMESTAMP + (x - 1) * 60_000_000L)::TIMESTAMP ts
                            FROM long_sequence(20_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

                final StringSink expectedDesc = new StringSink();
                expectedDesc.put("x\td\n");
                for (int x = 20_000; x > 20_000 - 25; x--) {
                    expectedDesc.put(x).put('\t').put(x * 0.5).put('\n');
                }
                final String[][] queryCases = {
                        {"SELECT count(), sum(x), sum(d) FROM io_t", "count\tsum\tsum1\n20000\t200010000\t1.00005E8\n"},
                        {"SELECT count(), sum(x), max(v) FROM io_t WHERE x % 7 = 0", "count\tsum\tmax\n2857\t28578571\tv_9996\n"},
                        {"SELECT x, d FROM io_t ORDER BY ts DESC LIMIT 25", expectedDesc.toString()},
                        {"SELECT count(), sum(x) FROM io_t WHERE ts BETWEEN '2024-01-03T00:00:00Z' AND '2024-01-08T00:00:00Z'", "count\tsum\n7201\t46669681\n"}
                };

                // Buffered io mode (warm non-blocking read-first): warm OS cache first so comparison is deterministic
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                for (String[] qc : queryCases) {
                    assertBatchResult(compiler, ctx, qc[0], qc[1]);
                }
                final long locksBeforeBuffered = e.getFileReadPool().getSubmitLockCount();
                for (String[] qc : queryCases) {
                    assertBatchResult(compiler, ctx, qc[0], qc[1]);
                }
                final long bufferedLocks = e.getFileReadPool().getSubmitLockCount() - locksBeforeBuffered;

                // direct_io mode (async pool + 2-deep prefetch): exact parity
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "direct_io");
                final long locksBeforeDirect = e.getFileReadPool().getSubmitLockCount();
                for (String[] qc : queryCases) {
                    assertBatchResult(compiler, ctx, qc[0], qc[1]);
                }
                final long directLocks = e.getFileReadPool().getSubmitLockCount() - locksBeforeDirect;
                Assert.assertTrue(
                        "direct_io must submit through FileReadPool [direct=" + directLocks + "]",
                        directLocks > 0
                );
                Assert.assertTrue(
                        "buffered warm io mode must avoid submit locks on Linux and not exceed direct_io [buffered="
                                + bufferedLocks + ", direct=" + directLocks + "]",
                        Os.isLinux() ? bufferedLocks < directLocks : bufferedLocks <= directLocks
                );
            }, configuration, LOG);
        });
    }

    @Test
    public void testIoModeFaultInjectionRespectsCustomFilesFacade() throws Exception {
        final AtomicBoolean failReads = new AtomicBoolean(false);
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (failReads.get()) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };
        assertMemoryLeak(faultFf, () -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            execute("""
                    CREATE TABLE io_fault AS (
                        SELECT x, ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                failReads.set(true);
                try {
                    printSql("SELECT sum(x) FROM io_fault");
                    Assert.fail("expected CairoException on injected read failure");
                } catch (CairoException expected) {
                    // Fault injected cleanly without leak
                } finally {
                    failReads.set(false);
                }
                // Table remains healthy after injected failure
                final StringSink sink = new StringSink();
                printSql("SELECT count() FROM io_fault", sink);
                TestUtils.assertEquals("count\n5000\n", sink);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testParquetLazyFooterParsingSkipsPrunedPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_lazy AS (
                        SELECT x,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 43_200_000_000L)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("ALTER TABLE pq_lazy CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
            engine.releaseAllReaders();

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Every partition is pruned by _pm min/max (x in [1..100], filter x = -999)
                final StringSink sink = new StringSink();
                printSql("SELECT count() FROM pq_lazy WHERE x = -999", sink);
                TestUtils.assertEquals("count\n0\n", sink);

                // Verify NONE of the pruned Parquet partitions parsed its data.parquet Thrift footer
                try (TableReader reader = getReader("pq_lazy")) {
                    final int partCount = reader.getPartitionCount();
                    int parquetPartitions = 0;
                    for (int p = 0; p < partCount; p++) {
                        if (!reader.getTxFile().isPartitionParquet(p)) {
                            continue;
                        }
                        parquetPartitions++;
                        final ParquetPartitionDecoder dec = reader.getAndInitParquetPartitionDecoder(p);
                        if (dec != null) {
                            final ParquetMetaFileReader meta = dec.metadata();
                            Assert.assertFalse(
                                    "pruned partition " + p + " must not eagerly parse data.parquet page index",
                                    meta.hasAttemptedPageIndex()
                            );
                            Assert.assertEquals(0L, meta.getPageIndexPtr());
                        }
                    }
                    Assert.assertTrue("expected >= 40 Parquet partitions, got " + parquetPartitions, parquetPartitions >= 40);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testReadParquetFooterCacheHitsInvalidatesAndIsLeakFree() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE rp_v1 AS (
                        SELECT x, ('a_' || x)::VARCHAR s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO rp_v1 VALUES (0, 'tail', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rp_v1 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("""
                    CREATE TABLE rp_v2 AS (
                        SELECT (x + 1_000)::LONG x, ('b_' || x)::VARCHAR s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(750)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO rp_v2 VALUES (0, 'tail', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rp_v2 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final Path src1 = findParquetFile("rp_v1");
            final Path src2 = findParquetFile("rp_v2");
            final Path target = Path.of(root).resolve("cached_test.parquet");
            Files.copy(src1, target, StandardCopyOption.REPLACE_EXISTING);

            final ParquetFooterCache cache = engine.getParquetFooterCache();
            cache.clear();
            final long hitsBefore = cache.getHits();
            final long missesBefore = cache.getMisses();

            final String sql = "SELECT count() c, sum(x) s FROM read_parquet('cached_test.parquet')";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // First compile + execute populates cache (1 miss + 1 hit during cursor open on POSIX)
                final StringSink sink = new StringSink();
                printSql(sql, sink);
                TestUtils.assertEquals("c\ts\n500\t125250\n", sink);
                if (!Os.isWindows()) {
                    Assert.assertEquals(missesBefore + 1, cache.getMisses());
                    Assert.assertTrue("expected footer cache hit on cursor open", cache.getHits() >= hitsBefore + 1);
                }

                // Subsequent re-compile + re-execute must hit cache with ZERO additional misses on POSIX
                final long hitsAfterFirst = cache.getHits();
                for (int i = 0; i < 3; i++) {
                    sink.clear();
                    printSql(sql, sink);
                    TestUtils.assertEquals("c\ts\n500\t125250\n", sink);
                }
                if (!Os.isWindows()) {
                    Assert.assertEquals("repeated opens must not re-parse footer", missesBefore + 1, cache.getMisses());
                    Assert.assertTrue(cache.getHits() > hitsAfterFirst);
                }

                // Open cursor, call engine.releaseInactive() while cursor is still active, then read to completion
                try (RecordCursorFactory factory = select(sql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(engine.releaseInactive());
                    Assert.assertEquals(0, cache.getSize());
                    sink.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                    TestUtils.assertEquals("c\ts\n500\t125250\n", sink);
                }

                // Re-populate cache, then replace file atomically at same path -> must invalidate and serve new rows!
                sink.clear();
                printSql(sql, sink);
                TestUtils.assertEquals("c\ts\n500\t125250\n", sink);

                final Path tmp = Path.of(root).resolve("cached_test.parquet.tmp");
                Files.copy(src2, tmp, StandardCopyOption.REPLACE_EXISTING);
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

                sink.clear();
                printSql(sql, sink);
                TestUtils.assertEquals("c\ts\n750\t1031625\n", sink);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testReadParquetCustomFilesFacadeBypassesCacheForFaultInjection() throws Exception {
        final AtomicBoolean failOpen = new AtomicBoolean(false);
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failOpen.get() && Utf8s.endsWithAscii(name, "fault_rp.parquet")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(faultFf, () -> {
            execute("""
                    CREATE TABLE rp_fault_src AS (
                        SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO rp_fault_src VALUES (0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rp_fault_src CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final Path src = findParquetFile("rp_fault_src");
            final Path target = Path.of(root).resolve("fault_rp.parquet");
            Files.copy(src, target, StandardCopyOption.REPLACE_EXISTING);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink sink = new StringSink();
                printSql("SELECT count() FROM read_parquet('fault_rp.parquet')", sink);
                TestUtils.assertEquals("count\n100\n", sink);

                // Custom facade must not be bypassed by cache
                failOpen.set(true);
                try {
                    printSql("SELECT count() FROM read_parquet('fault_rp.parquet')", sink);
                    Assert.fail("expected error on injected openRO failure");
                } catch (Exception expected) {
                    // Expected
                } finally {
                    failOpen.set(false);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testReadParquetCursorOpenFailureDoesNotFreeLiveCachedEntry() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE rp_c10_v1 AS (
                        SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO rp_c10_v1 VALUES (0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rp_c10_v1 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            execute("""
                    CREATE TABLE rp_c10_v2 AS (
                        SELECT ('str_' || x)::VARCHAR x, (x * 2)::DOUBLE extra, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO rp_c10_v2 VALUES ('tail', 0.0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rp_c10_v2 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final Path src1 = findParquetFile("rp_c10_v1");
            final Path src2 = findParquetFile("rp_c10_v2");
            final Path target = Path.of(root).resolve("c10_shared.parquet");
            Files.copy(src1, target, StandardCopyOption.REPLACE_EXISTING);

            final String sql = "SELECT count() c, sum(x) s FROM read_parquet('c10_shared.parquet')";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory v1Factory = select(sql);
                 RecordCursor v1Cursor = v1Factory.getCursor(sqlExecutionContext)) {
                // Atomically swap file to v2 (different schema) and open a live v2 cursor so v2 is cached AND active
                final Path tmp = Path.of(root).resolve("c10_shared.parquet.tmp");
                Files.copy(src2, tmp, StandardCopyOption.REPLACE_EXISTING);
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

                try (RecordCursorFactory v2Factory = select("SELECT count() c, sum(extra) e FROM read_parquet('c10_shared.parquet')");
                     RecordCursor v2Cursor = v2Factory.getCursor(sqlExecutionContext)) {
                    // C10: reopening v1Factory against v2 throws TableReferenceOutOfDateException inside
                    // ReadParquetPageFrameCursor.of() while v2's CachedParquetFile is live in cache + v2Cursor!
                    try (RecordCursor ignored = v1Factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected TableReferenceOutOfDateException on schema change");
                    } catch (TableReferenceOutOfDateException expected) {
                        // Expected
                    }

                    // Both live cursors AND subsequent cached queries MUST still read cleanly without UAF/SIGSEGV!
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(v2Cursor, v2Factory.getMetadata(), sink);
                    TestUtils.assertEquals("c\te\n300\t90300.0\n", sink);

                    sink.clear();
                    CursorPrinter.println(v1Cursor, v1Factory.getMetadata(), sink);
                    TestUtils.assertEquals("c\ts\n200\t20100\n", sink);

                    sink.clear();
                    printSql("SELECT count() c, sum(extra) e FROM read_parquet('c10_shared.parquet')", sink);
                    TestUtils.assertEquals("c\te\n300\t90300.0\n", sink);
                }

                // R2-C1: race failing v1Factory.getCursor() (TableReferenceOutOfDateException inside of())
                // against concurrent cache eviction so pages.release(null) never triggers a double-free.
                final int rounds = 32;
                final CyclicBarrier startBarrier = new CyclicBarrier(2);
                final CyclicBarrier endBarrier = new CyclicBarrier(2);
                final AtomicReference<Throwable> workerError = new AtomicReference<>();
                final SqlExecutionContextImpl workerCtx = new SqlExecutionContextImpl(engine, 1);
                workerCtx.with(sqlExecutionContext.getSecurityContext(), null, null);
                workerCtx.setQueryEngine(QueryEngine.BATCH);
                final Thread worker = new Thread(() -> {
                    try {
                        for (int r = 0; r < rounds; r++) {
                            startBarrier.await();
                            try (RecordCursor ignored = v1Factory.getCursor(workerCtx)) {
                                Assert.fail("expected TableReferenceOutOfDateException");
                            } catch (TableReferenceOutOfDateException expected) {
                                // Expected schema mismatch
                            }
                            endBarrier.await();
                        }
                    } catch (Throwable th) {
                        workerError.set(th);
                        startBarrier.reset();
                        endBarrier.reset();
                    } finally {
                        io.questdb.std.str.Path.clearThreadLocals();
                    }
                });
                worker.start();
                try {
                    for (int r = 0; r < rounds; r++) {
                        // Warm v2 into cache before each round so both threads race on its CachedParquetFile
                        try (RecordCursorFactory warmFactory = select("SELECT count() c FROM read_parquet('c10_shared.parquet')");
                             RecordCursor warmCursor = warmFactory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(warmCursor.hasNext());
                        }
                        startBarrier.await();
                        engine.getParquetFooterCache().clear();
                        endBarrier.await();
                    }
                } finally {
                    worker.join(10_000L);
                }
                if (workerError.get() != null) {
                    throw new AssertionError("concurrent cursor open failure/eviction failed", workerError.get());
                }
                Assert.assertFalse("worker thread did not finish", worker.isAlive());
                final StringSink afterSink = new StringSink();
                printSql("SELECT count() c, sum(extra) e FROM read_parquet('c10_shared.parquet')", afterSink);
                TestUtils.assertEquals("c\te\n300\t90300.0\n", afterSink);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testParquetFooterCacheCloseAndConcurrentAcquireIsLeakFree() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE rp_h5_src AS (
                        SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO rp_h5_src VALUES (0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rp_h5_src CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final Path src = findParquetFile("rp_h5_src");
            final Path target = Path.of(root).resolve("h5_close.parquet");
            Files.copy(src, target, StandardCopyOption.REPLACE_EXISTING);

            final io.questdb.std.str.Path path = new io.questdb.std.str.Path();
            try (ParquetFooterCache localCache = new ParquetFooterCache(4)) {
                path.of(target.toString());
                final CyclicBarrier barrier = new CyclicBarrier(2);
                final AtomicReference<Throwable> workerError = new AtomicReference<>();
                final Thread acquirer = new Thread(() -> {
                    final io.questdb.std.str.Path tPath = new io.questdb.std.str.Path();
                    try {
                        tPath.of(target.toString());
                        barrier.await();
                        for (int i = 0; i < 16; i++) {
                            final ParquetFooterCache.CachedParquetFile f = localCache.acquire(configuration.getFilesFacade(), tPath.$(), LOG);
                            try {
                                Assert.assertTrue(f.getFileSize() > 0);
                            } finally {
                                CairoException.rethrowCleanupFailure(f.release(null));
                            }
                        }
                    } catch (Throwable th) {
                        workerError.set(th);
                    } finally {
                        tPath.close();
                    }
                });
                acquirer.start();
                barrier.await();
                localCache.close();
                acquirer.join();
                if (workerError.get() != null) {
                    throw new AssertionError("concurrent acquire/close failed", workerError.get());
                }

                // H5: acquire() after close() must NOT allocate & leak statBuf
                final ParquetFooterCache.CachedParquetFile afterClose = localCache.acquire(configuration.getFilesFacade(), path.$(), LOG);
                try {
                    Assert.assertTrue(afterClose.getFileSize() > 0);
                } finally {
                    CairoException.rethrowCleanupFailure(afterClose.release(null));
                }
            } finally {
                path.close();
            }
        });
    }

    @Test
    public void testIntervalCursorCircuitBreakerAndMidIterationSafety() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE iv_cb AS (
                        SELECT x, ('2024-01-01'::TIMESTAMP + (x - 1) * 3_600_000_000L)::TIMESTAMP ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // M1: cancelled circuit breaker trips inside AbstractIntervalPartitionFrameCursor.computeIntervalSize()
            final TripAtCheckCircuitBreaker cb = new TripAtCheckCircuitBreaker(new AtomicBooleanCircuitBreaker(engine), 1);
            final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1);
            cancelCtx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, cb);
            cancelCtx.setQueryEngine(QueryEngine.BATCH);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT count() FROM iv_cb WHERE ts BETWEEN '2024-01-02T00:00:00Z' AND '2024-03-01T00:00:00Z'")) {
                try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected queryCancelled exception");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.isInterruption());
                }
                // After disarming circuit breaker, same factory runs cleanly and returns exact row count
                cb.arm(Long.MAX_VALUE);
                try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                    TestUtils.assertEquals("count\n1417\n", sink);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // M1: calling intervalSize() mid-iteration returns -1 without clobbering live cursor state
            final String midSql = "SELECT x, ts FROM iv_cb WHERE ts BETWEEN '2024-01-02T06:00:00Z' AND '2024-01-05T18:00:00Z'";
            withQueryEngine(QueryEngine.LEGACY, () -> {
                try (RecordCursorFactory factory = select(midSql);
                     io.questdb.cairo.sql.PageFrameCursor pfc = factory.getPageFrameCursor(sqlExecutionContext, io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC)) {
                    Assert.assertNotNull(pfc);
                    final io.questdb.cairo.sql.PageFrame first = pfc.next();
                    Assert.assertNotNull(first);
                    long counted = first.getPartitionHi() - first.getPartitionLo();
                    // Mid-iteration intervalSize() must return -1 and leave iteration intact
                    Assert.assertEquals(-1L, pfc.intervalSize());
                    io.questdb.cairo.sql.PageFrame frame;
                    while ((frame = pfc.next()) != null) {
                        counted += frame.getPartitionHi() - frame.getPartitionLo();
                    }
                    Assert.assertEquals(85L, counted);
                    // After toTop(), intervalSize() computes exact row count cleanly
                    pfc.toTop();
                    Assert.assertEquals(85L, pfc.intervalSize());
                }
            });
        });
    }

    @Test
    public void testIoDeltaMorselSourcePoolingOomAndCancellation() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 1);

            final String table = "delta_m2_pool";
            final String refTable = "delta_m2_ref";
            final long day1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setPreinstalledExtentsRequired(true);
            final CairoConfiguration wrappedCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public PartitionFrameDecoder newPartitionFrameDecoder() {
                    return harness.newDecoder(this);
                }

                @Override
                public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                    if (table.equals(tableToken.getTableName())) {
                        return harness.newStateFactory(this, tableToken);
                    }
                    return null;
                }
            };
            final TestWorkerPool pool = new TestWorkerPool("m2-delta", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.execute("""
                            CREATE TABLE delta_m2_pool AS (
                                SELECT x, ('v_' || x)::VARCHAR v,
                                       timestamp_sequence('2024-01-01T00:00:00', 10_000_000L) ts
                                FROM long_sequence(400)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
                    deltaEng.execute("""
                            CREATE TABLE delta_m2_ref AS (
                                SELECT x, ('v_' || x)::VARCHAR v,
                                       timestamp_sequence('2024-01-01T00:00:00', 10_000_000L) ts
                                FROM long_sequence(400)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long nameTxn;
                    final long colVer;
                    final int tsColId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(400, r.openPartition(0));
                        nameTxn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        tsColId = r.getMetadata().getOriginalWriterIndex(2);
                    }
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    for (int w = 0; w < 16; w++) {
                        windows.add(new TestDeltaHarness.WindowSpec(w * 25L, 25L, false, false, new ObjList<>()));
                    }
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            day1, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                            PartitionFrameSource.NATIVE, nameTxn, colVer, 0, 400L, 64, new int[0], new int[0], windows
                    ));
                    deltaEng.releaseAllReaders();
                    deltaEng.releaseAllWriters();
                    try (TableWriter writer = TestUtils.newOffPoolWriter(deltaEng.getConfiguration(), token, deltaEng)) {
                        writer.getTxWriter().setPartitionDeltaActiveByTimestamp(day1);
                        writer.getTxWriter().setPartitionHasDelta(0, true);
                        writer.bumpPartitionTableVersion();
                    }

                    final QueryEngine prev = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        final StringSink expected = new StringSink();
                        try (RecordCursorFactory rf = compiler.compile("SELECT count(), sum(x), max(v) FROM " + refTable, ctx).getRecordCursorFactory();
                             RecordCursor rc = rf.getCursor(ctx)) {
                            CursorPrinter.println(rc, rf.getMetadata(), expected);
                        }

                        // 1. Repeated executions exercise WindowPin + SubframeLease + row-id pooling reuse
                        try (RecordCursorFactory f = compiler.compile("SELECT count(), sum(x), max(v) FROM " + table, ctx).getRecordCursorFactory()) {
                            for (int round = 0; round < 3; round++) {
                                final StringSink actual = new StringSink();
                                try (RecordCursor c = f.getCursor(ctx)) {
                                    CursorPrinter.println(c, f.getMetadata(), actual);
                                }
                                TestUtils.assertEquals("round=" + round, expected, actual);
                            }
                        }

                        // 2. Early cursor close / cancellation leaves zero native leaks
                        try (RecordCursorFactory f = compiler.compile("SELECT x, v FROM " + table, ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                        }

                        // 3. Tight per-query MemoryTracker exercises M10/L9 subframeLeases memory limit & OOM safety
                        try (MemoryTracker tracker = deltaEng.getMemoryTrackerProvider().acquire(
                                ctx.getSecurityContext(), 1024L, MemoryTrackerWorkload.QUERY
                        )) {
                            ctx.setMemoryTracker(tracker);
                            try (RecordCursorFactory f = compiler.compile("SELECT count(), sum(x), max(v) FROM " + table, ctx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(ctx)) {
                                final StringSink sink = new StringSink();
                                CursorPrinter.println(c, f.getMetadata(), sink);
                                TestUtils.assertEquals(expected, sink);
                            } catch (CairoException oom) {
                                // Clean OOM under 1 KiB cap is acceptable as long as nothing leaks
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals("IoDeltaMorselSource must release all tracked bytes", 0L, tracker.getUsed());
                        }
                    } finally {
                        ctx.setQueryEngine(prev);
                    }
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    private static void assertBatchResult(SqlCompiler compiler, SqlExecutionContext ctx, String sql, CharSequence expected) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine prev = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                 RecordCursor c = f.getCursor(ctx)) {
                CursorPrinter.println(c, f.getMetadata(), actual);
                TestUtils.assertEquals(sql, expected, actual);
                actual.clear();
                c.toTop();
                CursorPrinter.println(c, f.getMetadata(), actual);
                TestUtils.assertEquals(sql + " (toTop)", expected, actual);
            }
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private Path findParquetFile(String tableName) throws Exception {
        final Path tableDir = Path.of(root).resolve(engine.verifyTableName(tableName).getDirName());
        try (var stream = Files.walk(tableDir)) {
            return stream.filter(p -> p.getFileName().toString().equals("data.parquet"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no data.parquet found in " + tableDir));
        }
    }
}
