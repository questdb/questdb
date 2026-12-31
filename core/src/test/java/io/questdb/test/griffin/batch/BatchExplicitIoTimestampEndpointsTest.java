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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTracker;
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
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive tests for direct designated-timestamp endpoint aggregates ({@code MIN/MAX/FIRST/LAST/COUNT})
 * over explicit-IO ({@code io} and {@code direct_io}) scans: verifies O(1) partition opens, tiny
 * {@code READ_BYTES}, zero mmaps, exact expected endpoints across native/Parquet/mixed/interval/composite/empty
 * shapes, and zero FD or native memory leaks under I/O failures, OOM, and cancellation.
 */
@RunWith(Parameterized.class)
public class BatchExplicitIoTimestampEndpointsTest extends AbstractCairoTest {
    private final boolean isDirect;

    public BatchExplicitIoTimestampEndpointsTest(boolean isDirect) {
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "direct={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
    }

    @After
    @Override
    public void tearDown() throws Exception {
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        super.tearDown();
    }

    @Test
    public void testCompositeUnpartitionedAndEmptyTableEndpoints() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. Empty table
                engine.execute("CREATE TABLE empty_t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), first(ts), last(ts), first_not_null(ts), last_not_null(ts), count(*), count(ts) FROM empty_t",
                        "min\tmax\tfirst\tlast\tfirst_not_null\tlast_not_null\tcount\tcount1\n"
                                + "\t\t\t\t\t\t0\t0\n"
                );
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM empty_t WHERE ts BETWEEN '2024-01-01' AND '2024-01-05'",
                        "min\tmax\tcount\n"
                                + "\t\t0\n"
                );

                // 2. Single-row table
                engine.execute("INSERT INTO empty_t VALUES ('2024-06-15T12:34:56.789000Z', 1)", context);
                final PlanAnalysis singleEv = assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), first(ts), last(ts), count(*), count(ts) FROM empty_t",
                        "min\tmax\tfirst\tlast\tcount\tcount1\n"
                                + "2024-06-15T12:34:56.789000Z\t2024-06-15T12:34:56.789000Z\t2024-06-15T12:34:56.789000Z\t2024-06-15T12:34:56.789000Z\t1\t1\n"
                );
                final long maxSingleRead = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
                Assert.assertTrue(
                        "single-row direct read should read at most 1 block/long, got " + singleEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        singleEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && singleEv.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxSingleRead
                );

                // 3. Unpartitioned table (PARTITION BY NONE), unfiltered and interval
                engine.execute(
                        "CREATE TABLE unpart_t AS ("
                                + "SELECT timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts, x v FROM long_sequence(50_000)"
                                + ") TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL",
                        context
                );
                final PlanAnalysis unpartEv = assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), first(ts), last(ts), count(*) FROM unpart_t",
                        "min\tmax\tfirst\tlast\tcount\n"
                                + "2024-01-01T00:00:00.000000Z\t2024-01-01T13:53:19.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T13:53:19.000000Z\t50000\n"
                );
                final long maxUnpartRead = isDirect ? 2L * Files.DIRECT_IO_ALIGNMENT : 2L * Long.BYTES;
                Assert.assertTrue(
                        "unpartitioned direct read bytes too large: " + unpartEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        unpartEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && unpartEv.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxUnpartRead
                );
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM unpart_t WHERE ts BETWEEN '2024-01-01T00:05:00' AND '2024-01-01T00:10:00'",
                        "min\tmax\tcount\n"
                                + "2024-01-01T00:05:00.000000Z\t2024-01-01T00:10:00.000000Z\t301\n"
                );

                // 4. Composite partition via O3 split (falls back cleanly and returns exact endpoints)
                setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1024);
                engine.execute("CREATE TABLE comp_t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                engine.execute(
                        "INSERT INTO comp_t SELECT timestamp_sequence('2024-01-01T00:00:00', 1_000_000L), x FROM long_sequence(5_000)",
                        context
                );
                engine.execute(
                        "INSERT INTO comp_t SELECT timestamp_sequence('2024-01-01T00:00:05', 1_000_000L), x FROM long_sequence(100)",
                        context
                );
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), first(ts), last(ts), count(*), count(ts) FROM comp_t",
                        "min\tmax\tfirst\tlast\tcount\tcount1\n"
                                + "2024-01-01T00:00:00.000000Z\t2024-01-01T01:23:19.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T01:23:19.000000Z\t5100\t5100\n"
                );
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM comp_t WHERE ts BETWEEN '2024-01-01T00:01:00' AND '2024-01-01T00:20:00'",
                        "min\tmax\tcount\n"
                                + "2024-01-01T00:01:00.000000Z\t2024-01-01T00:20:00.000000Z\t1186\n"
                );

                // 5. Nanosecond designated timestamp precision
                engine.execute(
                        "CREATE TABLE ns_t AS ("
                                + "SELECT ('2024-03-01T00:00:00.000000000Z'::TIMESTAMP_NS + ((x - 1) / 5_000) * 86_400_000_000_000L + ((x - 1) % 5_000) * 1_000_000L)::TIMESTAMP_NS ts, x v "
                                + "FROM long_sequence(25_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final PlanAnalysis nsEv = assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), first(ts), last(ts), first_not_null(ts), last_not_null(ts), count(*) FROM ns_t",
                        "min\tmax\tfirst\tlast\tfirst_not_null\tlast_not_null\tcount\n"
                                + "2024-03-01T00:00:00.000000000Z\t2024-03-05T00:00:04.999000000Z\t2024-03-01T00:00:00.000000000Z\t2024-03-05T00:00:04.999000000Z\t2024-03-01T00:00:00.000000000Z\t2024-03-05T00:00:04.999000000Z\t25000\n"
                );
                Assert.assertTrue(
                        "nanosecond direct read bytes too large: " + nsEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        nsEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && nsEv.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxUnpartRead
                );
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(ts) FROM ns_t",
                        "min\tmax\tcount\n"
                                + "2024-03-01T00:00:00.000000000Z\t2024-03-05T00:00:04.999000000Z\t25000\n"
                );
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testIoFailureOomAndCircuitBreakerZeroLeaks() throws Exception {
        final AtomicBoolean failNextOpen = new AtomicBoolean();
        final AtomicBoolean failNextRead = new AtomicBoolean();
        final AtomicBoolean failNextClose = new AtomicBoolean();
        final ConcurrentHashMap<Long, Boolean> openColumnFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl trackingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean isTracked = openColumnFds.remove(fd) != null;
                final boolean isClosed = super.close(fd);
                if (isTracked && failNextClose.compareAndSet(true, false)) {
                    return false;
                }
                return isClosed;
            }

            @Override
            public long openRODirect(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "ts.d") && failNextOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRODirect(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "ts.d")) {
                    openColumnFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "ts.d") && failNextOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "ts.d")) {
                    openColumnFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (openColumnFds.containsKey(fd) && failNextRead.compareAndSet(true, false)) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(trackingFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute(
                        "CREATE TABLE fail_t AS ("
                                + "SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 5_000) * 86_400_000_000L + ((x - 1) % 5_000) * 1_000L)::TIMESTAMP ts, x v "
                                + "FROM long_sequence(25_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final String sql = "SELECT min(ts), max(ts), count(*) FROM fail_t";
                final String intervalSql = "SELECT min(ts), max(ts), count(*) FROM fail_t WHERE ts BETWEEN '2024-01-01T00:00:01' AND '2024-01-05T00:00:01'";
                context.setQueryEngine(QueryEngine.BATCH);

                // 1. Open failure: error propagates, 0 FDs leaked, 0 tracked memory leaked.
                for (String q : new String[]{sql, intervalSql}) {
                    failNextOpen.set(true);
                    try (RecordCursorFactory factory = compiler.compile(q, context).getRecordCursorFactory()) {
                        try (RecordCursor ignored = factory.getCursor(context)) {
                            Assert.fail("expected open failure for " + q);
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage().contains("could not open column file"));
                    } finally {
                        failNextOpen.set(false);
                    }
                    Assert.assertTrue("leaked FDs after open failure: " + openColumnFds, openColumnFds.isEmpty());
                    assertZeroTrackedMemory(context);
                }

                // 2. Read failure: error propagates, 0 FDs leaked, 0 tracked memory leaked.
                for (String q : new String[]{sql, intervalSql}) {
                    failNextRead.set(true);
                    try (RecordCursorFactory factory = compiler.compile(q, context).getRecordCursorFactory()) {
                        try (RecordCursor ignored = factory.getCursor(context)) {
                            Assert.fail("expected read failure for " + q);
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage().contains("could not read designated timestamp"));
                    } finally {
                        failNextRead.set(false);
                    }
                    Assert.assertTrue("leaked FDs after read failure: " + openColumnFds, openColumnFds.isEmpty());
                    assertZeroTrackedMemory(context);
                }

                // 3. Close failure: error propagates, 0 FDs leaked, 0 tracked memory leaked.
                failNextClose.set(true);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    try (RecordCursor ignored = factory.getCursor(context)) {
                        Assert.fail("expected close failure");
                    }
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage().contains("could not close column file"));
                } finally {
                    failNextClose.set(false);
                }
                Assert.assertTrue("leaked FDs after close failure: " + openColumnFds, openColumnFds.isEmpty());
                assertZeroTrackedMemory(context);

                // 4. Tight MemoryTracker OOM: fails cleanly before/without FD leak and tracker returns to 0.
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                try {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isDirect ? 4_096L : 4L);
                    final SqlExecutionContext oomCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, oomCtx).getRecordCursorFactory()) {
                        try (RecordCursor ignored = factory.getCursor(oomCtx)) {
                            Assert.fail("expected OOM under tight memory limit");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                    }
                    Assert.assertTrue("leaked FDs after OOM: " + openColumnFds, openColumnFds.isEmpty());
                    assertZeroTrackedMemory(oomCtx);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                // 5. Tripped circuit breaker: interrupts immediately without opening any file.
                final AtomicBoolean cancelTripped = new AtomicBoolean(true);
                final SqlExecutionCircuitBreaker cancelBreaker = new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public boolean checkIfTripped() {
                        return cancelTripped.get() || super.checkIfTripped();
                    }

                    @Override
                    public int getState() {
                        return cancelTripped.get() ? STATE_CANCELLED : super.getState();
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        if (cancelTripped.get()) {
                            throw CairoException.queryCancelled(-1);
                        }
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                };
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                cancelCtx.with(context.getSecurityContext(), null, null, -1, cancelBreaker);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, cancelCtx).getRecordCursorFactory()) {
                    try (RecordCursor ignored = factory.getCursor(cancelCtx)) {
                        Assert.fail("expected cancellation exception");
                    }
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption, got: " + e.getMessage(), e.isInterruption());
                }
                Assert.assertTrue("leaked FDs after cancel: " + openColumnFds, openColumnFds.isEmpty());
                assertZeroTrackedMemory(cancelCtx);

                // 6. Table remains completely healthy after every fault.
                assertBatchResult(
                        compiler,
                        context,
                        sql,
                        "min\tmax\tcount\n"
                                + "2024-01-01T00:00:00.000000Z\t2024-01-05T00:00:04.999000Z\t25000\n"
                );
                assertBatchResult(
                        compiler,
                        context,
                        intervalSql,
                        "min\tmax\tcount\n"
                                + "2024-01-01T00:00:01.000000Z\t2024-01-05T00:00:01.000000Z\t20001\n"
                );
                Assert.assertTrue("leaked FDs after healthy re-run: " + openColumnFds, openColumnFds.isEmpty());
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testMultiPartitionNativeUnfilteredAndIntervalEndpointsNeverOpenInteriorPartitions() throws Exception {
        final AtomicInteger tsOpens = new AtomicInteger();
        final AtomicInteger tsMmaps = new AtomicInteger();
        final AtomicBoolean counting = new AtomicBoolean();
        final TestFilesFacadeImpl countingFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (counting.get()) {
                    tsMmaps.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRODirect(LPSZ name) {
                if (counting.get() && Utf8s.endsWithAscii(name, "ts.d")) {
                    tsOpens.incrementAndGet();
                }
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (counting.get() && Utf8s.endsWithAscii(name, "ts.d")) {
                    tsOpens.incrementAndGet();
                }
                return super.openRONoCache(name);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(countingFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 12 partitions of 50_000 rows each (600_000 rows total, ~4.8 MB of ts.d alone).
                engine.execute(
                        "CREATE TABLE hits_ts AS ("
                                + "SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 50_000) * 86_400_000_000L + ((x - 1) % 50_000) * 1_000L)::TIMESTAMP ts, "
                                + "x::LONG v "
                                + "FROM long_sequence(600_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );

                final String allAggsSql = "SELECT min(ts), max(ts), first(ts), last(ts), first_not_null(ts), last_not_null(ts), count(*) FROM hits_ts";
                final String q06Sql = "SELECT min(ts), max(ts) FROM hits_ts";
                final String expectedQ06 = "min\tmax\n2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\n";

                // Warm TableReader metadata (_meta, _txn, _cv) without opening any partitions so mmap counting measures query reads only.
                try (io.questdb.cairo.TableReader ignored = engine.getReader("hits_ts")) {
                    // intentionally empty
                }

                // 1. Unfiltered full scan across 12 partitions: must open ONLY first & last partition (<= 2 opens),
                // zero mmaps, and READ_BYTES <= 16B (io) or <= 8192B (direct_io)!
                tsOpens.set(0);
                tsMmaps.set(0);
                final PlanAnalysis q06Ev = assertBatchResultCounting(compiler, context, q06Sql, expectedQ06, counting);
                final long maxExpectedReadBytes = isDirect ? 2L * Files.DIRECT_IO_ALIGNMENT : 2L * Long.BYTES;
                Assert.assertEquals("expected exactly 2 partition ts.d opens for 12-partition table", 2, tsOpens.get());
                Assert.assertEquals("explicit-IO endpoint read must never mmap", 0, tsMmaps.get());
                Assert.assertTrue(
                        "READ_BYTES too high for Q06 direct endpoint read: " + q06Ev.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        q06Ev.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && q06Ev.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxExpectedReadBytes
                );
                Assert.assertEquals(2L * Long.BYTES, q06Ev.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));

                // All 7 direct endpoint aggregate families together
                tsOpens.set(0);
                tsMmaps.set(0);
                assertBatchResultCounting(
                        compiler,
                        context,
                        allAggsSql,
                        "min\tmax\tfirst\tlast\tfirst_not_null\tlast_not_null\tcount\n"
                                + "2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\t2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\t2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\t600000\n",
                        counting
                );
                Assert.assertEquals(2, tsOpens.get());
                Assert.assertEquals(0, tsMmaps.get());
                // count(ts) implicitly casts ts::LONG so it falls back to HashGroups; verify exact output.
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(ts) FROM hits_ts",
                        "min\tmax\tcount\n"
                                + "2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\t600000\n"
                );

                // 2. Interval spanning 10 whole partitions (days 2..11): must NEVER open the 8 interior partitions!
                final String wholeSpanSql = "SELECT min(ts), max(ts), count(*) FROM hits_ts WHERE ts >= '2024-01-02' AND ts < '2024-01-12'";
                tsOpens.set(0);
                tsMmaps.set(0);
                final PlanAnalysis wholeSpanEv = assertBatchResultCounting(
                        compiler,
                        context,
                        wholeSpanSql,
                        "min\tmax\tcount\n"
                                + "2024-01-02T00:00:00.000000Z\t2024-01-11T00:00:49.999000Z\t500000\n",
                        counting
                );
                Assert.assertTrue("interior partitions should stay closed, opened=" + tsOpens.get(), tsOpens.get() <= 2);
                Assert.assertEquals(0, tsMmaps.get());
                Assert.assertTrue(
                        "whole-partition interval read bytes too high: " + wholeSpanEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        wholeSpanEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && wholeSpanEv.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxExpectedReadBytes
                );

                // 3. Interval with partial boundary partitions on both ends spanning 10 partitions: still opens ONLY 2 partitions!
                final String boundarySpanSql = "SELECT min(ts), max(ts), first(ts), last(ts), count(*) FROM hits_ts "
                        + "WHERE ts BETWEEN '2024-01-02T00:00:10.000000Z' AND '2024-01-11T00:00:25.000000Z'";
                tsOpens.set(0);
                tsMmaps.set(0);
                final PlanAnalysis boundaryEv = assertBatchResultCounting(
                        compiler,
                        context,
                        boundarySpanSql,
                        "min\tmax\tfirst\tlast\tcount\n"
                                + "2024-01-02T00:00:10.000000Z\t2024-01-11T00:00:25.000000Z\t2024-01-02T00:00:10.000000Z\t2024-01-11T00:00:25.000000Z\t465001\n",
                        counting
                );
                Assert.assertEquals("boundary interval across 10 partitions must open only the 2 boundary partitions", 2, tsOpens.get());
                Assert.assertEquals(0, tsMmaps.get());
                Assert.assertTrue(
                        "boundary interval binary search read bytes unexpectedly huge: " + boundaryEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        boundaryEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && boundaryEv.getMetric(PlanAnalysis.Metric.READ_BYTES) < 256_000L
                );

                // 4. Disjoint multi-interval within same partition & across partitions, plus empty interval
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM hits_ts WHERE ts IN ('2024-01-03T00:00:05.000000Z', '2024-01-03T00:00:40.000000Z', '2024-01-09T00:00:12.000000Z')",
                        "min\tmax\tcount\n"
                                + "2024-01-03T00:00:05.000000Z\t2024-01-09T00:00:12.000000Z\t3\n"
                );
                tsOpens.set(0);
                tsMmaps.set(0);
                assertBatchResultCounting(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM hits_ts WHERE ts BETWEEN '2025-01-01' AND '2025-01-02'",
                        "min\tmax\tcount\n"
                                + "\t\t0\n",
                        counting
                );
                Assert.assertEquals("empty interval must open 0 partitions", 0, tsOpens.get());
                Assert.assertEquals(0, tsMmaps.get());

                // 4b. Backward scan (ORDER BY ts DESC): first(ts) == max(ts) and last(ts) == min(ts),
                // still opening ONLY 2 partitions with tiny READ_BYTES and 0 mmaps!
                final String bwdSql = "SELECT min(ts), max(ts), first(ts), last(ts), first_not_null(ts), last_not_null(ts), count(*) "
                        + "FROM (SELECT ts FROM hits_ts ORDER BY ts DESC)";
                final String expectedBwd = "min\tmax\tfirst\tlast\tfirst_not_null\tlast_not_null\tcount\n"
                        + "2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\t2024-01-12T00:00:49.999000Z\t2024-01-01T00:00:00.000000Z\t2024-01-12T00:00:49.999000Z\t2024-01-01T00:00:00.000000Z\t600000\n";
                tsOpens.set(0);
                tsMmaps.set(0);
                context.setQueryEngine(QueryEngine.BATCH);
                final PlanAnalysis bwdEv;
                try (
                        BatchMetrics metrics = BatchMetrics.open();
                        RecordCursorFactory f = compiler.compile(bwdSql, context).getRecordCursorFactory()
                ) {
                    counting.set(true);
                    try (RecordCursor c = f.getCursor(context)) {
                        TestUtils.assertCursor(expectedBwd, c, f.getMetadata(), true, new StringSink());
                        counting.set(false);
                        c.toTop();
                        Assert.assertTrue(c.hasNext());
                        final io.questdb.cairo.sql.Record rec = c.getRecord();
                        final long minTs = rec.getTimestamp(0);
                        final long maxTs = rec.getTimestamp(1);
                        Assert.assertTrue("expected minTs < maxTs", minTs < maxTs);
                        Assert.assertEquals("backward first(ts) must equal max(ts)", maxTs, rec.getTimestamp(2));
                        Assert.assertEquals("backward last(ts) must equal min(ts)", minTs, rec.getTimestamp(3));
                        Assert.assertEquals("backward first_not_null(ts) must equal max(ts)", maxTs, rec.getTimestamp(4));
                        Assert.assertEquals("backward last_not_null(ts) must equal min(ts)", minTs, rec.getTimestamp(5));
                        Assert.assertEquals(600_000L, rec.getLong(6));
                        Assert.assertFalse(c.hasNext());
                    } finally {
                        counting.set(false);
                    }
                    bwdEv = metrics.metrics();
                }
                assertZeroTrackedMemory(context);
                Assert.assertEquals("backward endpoint scan must open only 2 partitions", 2, tsOpens.get());
                Assert.assertEquals(0, tsMmaps.get());
                Assert.assertTrue(
                        "backward endpoint READ_BYTES too high: " + bwdEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        bwdEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && bwdEv.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxExpectedReadBytes
                );

                final String bwdIntervalSql = "SELECT min(ts), max(ts), first(ts), last(ts), count(*) "
                        + "FROM (SELECT ts FROM hits_ts WHERE ts >= '2024-01-02' AND ts < '2024-01-12' ORDER BY ts DESC)";
                final String expectedBwdInt = "min\tmax\tfirst\tlast\tcount\n"
                        + "2024-01-02T00:00:00.000000Z\t2024-01-11T00:00:49.999000Z\t2024-01-11T00:00:49.999000Z\t2024-01-02T00:00:00.000000Z\t500000\n";
                tsOpens.set(0);
                tsMmaps.set(0);
                final PlanAnalysis bwdIntervalEv;
                try (
                        BatchMetrics metrics = BatchMetrics.open();
                        RecordCursorFactory f = compiler.compile(bwdIntervalSql, context).getRecordCursorFactory()
                ) {
                    counting.set(true);
                    try (RecordCursor c = f.getCursor(context)) {
                        TestUtils.assertCursor(expectedBwdInt, c, f.getMetadata(), true, new StringSink());
                        counting.set(false);
                        c.toTop();
                        Assert.assertTrue(c.hasNext());
                        final io.questdb.cairo.sql.Record rec = c.getRecord();
                        Assert.assertEquals(rec.getTimestamp(1), rec.getTimestamp(2));
                        Assert.assertEquals(rec.getTimestamp(0), rec.getTimestamp(3));
                        Assert.assertEquals(500_000L, rec.getLong(4));
                        Assert.assertFalse(c.hasNext());
                    } finally {
                        counting.set(false);
                    }
                    bwdIntervalEv = metrics.metrics();
                }
                assertZeroTrackedMemory(context);
                Assert.assertTrue("backward interval must open <= 2 partitions, opened=" + tsOpens.get(), tsOpens.get() <= 2);
                Assert.assertEquals(0, tsMmaps.get());
                Assert.assertTrue(
                        "backward interval READ_BYTES too high: " + bwdIntervalEv.getMetric(PlanAnalysis.Metric.READ_BYTES),
                        bwdIntervalEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0
                                && bwdIntervalEv.getMetric(PlanAnalysis.Metric.READ_BYTES) <= maxExpectedReadBytes
                );

                // 4c. Small single-partition whole interval (< 4 KiB): direct_io reuses block 0 in a single 4 KiB read.
                engine.execute(
                        "CREATE TABLE small_part_ts AS ("
                                + "SELECT ('2024-06-01'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(900)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                // Warm TableReader metadata (_meta, _txn, _cv) without opening any partitions so mmap counting measures query reads only.
                try (io.questdb.cairo.TableReader ignored = engine.getReader("small_part_ts")) {
                    // intentionally empty
                }
                tsOpens.set(0);
                tsMmaps.set(0);
                final PlanAnalysis singlePartIntEv = assertBatchResultCounting(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM small_part_ts WHERE ts >= '2024-06-02' AND ts < '2024-06-03'",
                        "min\tmax\tcount\n"
                                + "2024-06-02T00:00:00.000000Z\t2024-06-02T00:00:00.299000Z\t300\n",
                        counting
                );
                Assert.assertEquals("single whole partition interval must open 1 file", 1, tsOpens.get());
                Assert.assertEquals(0, tsMmaps.get());
                Assert.assertEquals(
                        "direct_io single-block whole partition interval must read 1 block only",
                        isDirect ? Files.DIRECT_IO_ALIGNMENT : 2L * Long.BYTES,
                        singlePartIntEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                );
                Assert.assertEquals(2L * Long.BYTES, singlePartIntEv.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));

                // 5. EXPLAIN ANALYZE + cached factory reuse across INSERT of a new partition and cursor.toTop()
                final StringSink explainOut = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "EXPLAIN ANALYZE " + q06Sql, explainOut);
                Assert.assertTrue(explainOut.toString().contains(isDirect ? "direct_io" : "io"));
                assertZeroTrackedMemory(context);

                try (RecordCursorFactory factory = compiler.compile(q06Sql, context).getRecordCursorFactory()) {
                    assertFactoryResult(factory, context, expectedQ06);
                    engine.execute("INSERT INTO hits_ts VALUES ('2024-01-20T05:06:07.000000Z', 999999)", context);
                    assertFactoryResult(
                            factory,
                            context,
                            "min\tmax\n2024-01-01T00:00:00.000000Z\t2024-01-20T05:06:07.000000Z\n"
                    );
                }
            } finally {
                counting.set(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetAndMixedNativeParquetTimestampEndpoints() throws Exception {
        final AtomicInteger pmOpens = new AtomicInteger();
        final AtomicInteger tsOpens = new AtomicInteger();
        final AtomicInteger anyMmaps = new AtomicInteger();
        final AtomicBoolean counting = new AtomicBoolean();
        final TestFilesFacadeImpl countingFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (counting.get()) {
                    anyMmaps.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRODirect(LPSZ name) {
                if (counting.get()) {
                    if (Utf8s.endsWithAscii(name, "ts.d")) {
                        tsOpens.incrementAndGet();
                    } else if (Utf8s.endsWithAscii(name, "_pm")) {
                        pmOpens.incrementAndGet();
                    }
                }
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (counting.get()) {
                    if (Utf8s.endsWithAscii(name, "ts.d")) {
                        tsOpens.incrementAndGet();
                    } else if (Utf8s.endsWithAscii(name, "_pm")) {
                        pmOpens.incrementAndGet();
                    }
                }
                return super.openRONoCache(name);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(countingFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 6 daily partitions of 10_000 rows each
                engine.execute(
                        "CREATE TABLE mix_ts AS ("
                                + "SELECT ('2024-02-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000L)::TIMESTAMP ts, "
                                + "x::LONG v "
                                + "FROM long_sequence(60_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                // Convert first 4 partitions to Parquet, leaving last 2 native (Parquet first, native last).
                engine.execute("ALTER TABLE mix_ts CONVERT PARTITION TO PARQUET WHERE ts < '2024-02-05'", context);

                final String q06Sql = "SELECT min(ts), max(ts), first(ts), last(ts), first_not_null(ts), last_not_null(ts), count(*) FROM mix_ts";
                final String expectedMixFull = "min\tmax\tfirst\tlast\tfirst_not_null\tlast_not_null\tcount\n"
                        + "2024-02-01T00:00:00.000000Z\t2024-02-06T00:00:09.999000Z\t2024-02-01T00:00:00.000000Z\t2024-02-06T00:00:09.999000Z\t2024-02-01T00:00:00.000000Z\t2024-02-06T00:00:09.999000Z\t60000\n";
                pmOpens.set(0);
                tsOpens.set(0);
                anyMmaps.set(0);
                assertBatchResultCounting(compiler, context, q06Sql, expectedMixFull, counting);
                Assert.assertEquals("expected 1 Parquet _pm open (first partition)", 1, pmOpens.get());
                Assert.assertEquals("expected 1 native ts.d open (last partition)", 1, tsOpens.get());
                Assert.assertEquals("explicit-IO Parquet/native endpoint read must never mmap", 0, anyMmaps.get());

                // Interval covering whole Parquet partitions (days 2..4) -> opens at most 2 _pm files, 0 mmaps!
                pmOpens.set(0);
                tsOpens.set(0);
                anyMmaps.set(0);
                assertBatchResultCounting(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM mix_ts WHERE ts >= '2024-02-02' AND ts < '2024-02-05'",
                        "min\tmax\tcount\n"
                                + "2024-02-02T00:00:00.000000Z\t2024-02-04T00:00:09.999000Z\t30000\n",
                        counting
                );
                Assert.assertEquals("whole Parquet interval must open only first & last _pm", 2, pmOpens.get());
                Assert.assertEquals(0, tsOpens.get());
                Assert.assertEquals(0, anyMmaps.get());

                // Interval straddling a Parquet row group (falls back cleanly to full explicit-IO scan)
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM mix_ts WHERE ts BETWEEN '2024-02-02T00:00:01' AND '2024-02-02T00:00:05'",
                        "min\tmax\tcount\n"
                                + "2024-02-02T00:00:01.000000Z\t2024-02-02T00:00:05.000000Z\t4001\n"
                );

                // Convert days 5..6 to Parquet by appending a trailing partition and dropping it so all 6 partitions are Parquet.
                engine.execute("INSERT INTO mix_ts VALUES ('2024-02-07T00:00:00.000000Z', 999999)", context);
                engine.execute("ALTER TABLE mix_ts CONVERT PARTITION TO PARQUET WHERE ts < '2024-02-07'", context);
                engine.execute("ALTER TABLE mix_ts DROP PARTITION LIST '2024-02-07'", context);
                pmOpens.set(0);
                tsOpens.set(0);
                anyMmaps.set(0);
                assertBatchResultCounting(compiler, context, q06Sql, expectedMixFull, counting);
                Assert.assertEquals("all-Parquet 6-partition table must open only 2 _pm files", 2, pmOpens.get());
                Assert.assertEquals(0, tsOpens.get());
                Assert.assertEquals(0, anyMmaps.get());

                // Single-partition Parquet table: opens _pm ONCE!
                engine.execute(
                        "CREATE TABLE single_pq AS ("
                                + "SELECT timestamp_sequence('2024-05-01'::TIMESTAMP, 1_000L) ts, x v FROM long_sequence(5_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                engine.execute("INSERT INTO single_pq VALUES ('2024-05-02T00:00:00.000000Z', 999999)", context);
                engine.execute("ALTER TABLE single_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-05-02'", context);
                engine.execute("ALTER TABLE single_pq DROP PARTITION LIST '2024-05-02'", context);
                pmOpens.set(0);
                tsOpens.set(0);
                anyMmaps.set(0);
                assertBatchResultCounting(
                        compiler,
                        context,
                        "SELECT min(ts), max(ts), count(*) FROM single_pq",
                        "min\tmax\tcount\n"
                                + "2024-05-01T00:00:00.000000Z\t2024-05-01T00:00:04.999000Z\t5000\n",
                        counting
                );
                Assert.assertEquals("single-partition Parquet must open _pm once", 1, pmOpens.get());
                Assert.assertEquals(0, tsOpens.get());
                Assert.assertEquals(0, anyMmaps.get());
            } finally {
                counting.set(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testMissingPartitionDirectoriesReportPartitionMissingError() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();

                // 1. Native partitioned table: missing partition directory across endpoint, interval search, and scan paths.
                engine.execute(
                        "CREATE TABLE miss_native AS ("
                                + "SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 100) * 86_400_000_000L + ((x - 1) % 100) * 1_000_000L)::TIMESTAMP ts, x v "
                                + "FROM long_sequence(300)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final TableToken nativeToken = engine.verifyTableName("miss_native");
                engine.releaseInactive();
                try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(nativeToken).concat("2024-01-01")) {
                    Assert.assertTrue(ff.rmdir(p));
                }
                final String expectedNativeMsg = "Partition '2024-01-01' does not exist in table 'miss_native' directory. "
                        + "Run [ALTER TABLE miss_native FORCE DROP PARTITION LIST '2024-01-01'] to repair the table or the database from the backup.";
                assertMissingPartitionError(compiler, context, "SELECT min(ts), max(ts), count(*) FROM miss_native", expectedNativeMsg);
                assertMissingPartitionError(compiler, context, "SELECT v FROM miss_native WHERE ts BETWEEN '2024-01-01T00:00:05' AND '2024-01-01T00:00:10'", expectedNativeMsg);
                assertMissingPartitionError(compiler, context, "SELECT sum(v) FROM miss_native", expectedNativeMsg);

                // 2. Parquet partitioned table: missing partition directory across Parquet endpoint, scan, and late-materialized ORDER BY LIMIT paths.
                engine.execute(
                        "CREATE TABLE miss_pq AS ("
                                + "SELECT ('2024-02-01'::TIMESTAMP + ((x - 1) / 100) * 86_400_000_000L + ((x - 1) % 100) * 1_000_000L)::TIMESTAMP ts, "
                                + "x v, rpad('payload_' || x::VARCHAR, 128, 'p') payload "
                                + "FROM long_sequence(200)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                engine.execute("ALTER TABLE miss_pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-02-01'", context);
                final TableToken pqToken = engine.verifyTableName("miss_pq");
                final long pqPartTs;
                final long pqNameTxn;
                try (TableReader r = engine.getReader(pqToken)) {
                    pqPartTs = r.getPartitionTimestampByIndex(0);
                    pqNameTxn = r.getPartitionNameTxnByIndex(0);
                }
                engine.releaseInactive();
                try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(pqToken)) {
                    TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, pqPartTs, pqNameTxn);
                    Assert.assertTrue(ff.rmdir(p));
                }
                final String expectedPqMsg = "Partition '2024-02-01' does not exist in table 'miss_pq' directory. "
                        + "Run [ALTER TABLE miss_pq FORCE DROP PARTITION LIST '2024-02-01'] to repair the table or the database from the backup.";
                assertMissingPartitionError(compiler, context, "SELECT min(ts), max(ts), count(*) FROM miss_pq", expectedPqMsg);
                assertMissingPartitionError(compiler, context, "SELECT min(v), max(v), count(*) FROM miss_pq", expectedPqMsg);
                assertMissingPartitionError(compiler, context, "SELECT sum(v) FROM miss_pq", expectedPqMsg);
                assertMissingPartitionError(compiler, context, "SELECT v, payload FROM miss_pq ORDER BY v DESC LIMIT 5", expectedPqMsg);

                // 3. Unpartitioned table: missing default data directory reports table data directory error.
                engine.execute(
                        "CREATE TABLE miss_unpart AS ("
                                + "SELECT timestamp_sequence('2024-03-01'::TIMESTAMP, 1_000_000L) ts, x v FROM long_sequence(100)"
                                + ") TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL",
                        context
                );
                final TableToken unpartToken = engine.verifyTableName("miss_unpart");
                engine.releaseInactive();
                try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(unpartToken).concat("default")) {
                    Assert.assertTrue(ff.rmdir(p));
                }
                final String expectedUnpartMsg = "Table 'miss_unpart' data directory does not exist on the disk at ";
                assertMissingPartitionError(compiler, context, "SELECT min(ts), max(ts), count(*) FROM miss_unpart", expectedUnpartMsg);
                assertMissingPartitionError(compiler, context, "SELECT sum(v) FROM miss_unpart", expectedUnpartMsg);
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testMissingSingleFileInsideExistingPartitionPreservesOriginalCairoException() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();

                // 1. Native partition: delete only ts.d while partition directory still exists.
                engine.execute(
                        "CREATE TABLE single_native AS ("
                                + "SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 100) * 86_400_000_000L + ((x - 1) % 100) * 1_000_000L)::TIMESTAMP ts, x v "
                                + "FROM long_sequence(200)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final TableToken nativeToken = engine.verifyTableName("single_native");
                engine.releaseInactive();
                try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(nativeToken).concat("2024-01-01")) {
                    final int dirLen = p.size();
                    Assert.assertTrue(ff.exists(p.$()));
                    p.trimTo(dirLen).concat("ts.d");
                    ff.remove(p.$());
                    Assert.assertTrue(ff.exists(p.trimTo(dirLen).$()));
                }
                for (String sql : new String[]{
                        "SELECT min(ts), max(ts), count(*) FROM single_native",
                        "SELECT v FROM single_native WHERE ts BETWEEN '2024-01-01T00:00:05' AND '2024-01-01T00:00:10'",
                        "SELECT sum(ts::LONG) FROM single_native"
                }) {
                    assertOriginalFileErrorNotMissingPartition(compiler, context, sql);
                }

                // 2. Parquet partition: delete only _pm while partition directory still exists.
                engine.execute(
                        "CREATE TABLE single_pq AS ("
                                + "SELECT ('2024-02-01'::TIMESTAMP + ((x - 1) / 100) * 86_400_000_000L + ((x - 1) % 100) * 1_000_000L)::TIMESTAMP ts, "
                                + "x v, rpad('payload_' || x::VARCHAR, 128, 'p') payload "
                                + "FROM long_sequence(200)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                engine.execute("ALTER TABLE single_pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-02-01'", context);
                final TableToken pqToken = engine.verifyTableName("single_pq");
                final long pqPartTs;
                final long pqNameTxn;
                try (TableReader r = engine.getReader(pqToken)) {
                    pqPartTs = r.getPartitionTimestampByIndex(0);
                    pqNameTxn = r.getPartitionNameTxnByIndex(0);
                }
                engine.releaseInactive();
                try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(pqToken)) {
                    TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, pqPartTs, pqNameTxn);
                    final int dirLen = p.size();
                    Assert.assertTrue(ff.exists(p.$()));
                    p.trimTo(dirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME);
                    ff.remove(p.$());
                    Assert.assertTrue(ff.exists(p.trimTo(dirLen).$()));
                }
                for (String sql : new String[]{
                        "SELECT min(ts), max(ts), count(*) FROM single_pq",
                        "SELECT min(v), max(v), count(*) FROM single_pq",
                        "SELECT sum(v) FROM single_pq",
                        "SELECT v, payload FROM single_pq ORDER BY v DESC LIMIT 5"
                }) {
                    assertOriginalFileErrorNotMissingPartition(compiler, context, sql);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testRepairDataGapsRowCountMismatchFallsBackForUnfilteredAndIntervalEndpoints() throws Exception {
        // Test IoTableScan (io / direct_io) on every parameterized run, and also TableScan (mmap) once.
        final String[] modes = isDirect ? new String[]{"direct_io"} : new String[]{"io", "mmap"};
        final String configuredMode = isDirect ? "direct_io" : "io";
        try {
            for (String mode : modes) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
                assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                    try {
                        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                        final String nativeTable = "gap_t_" + mode;
                        final String pqTable = "gap_pq_" + mode;
                        engine.execute(
                                "CREATE TABLE " + nativeTable + " AS ("
                                        + "SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 10) * 86_400_000_000L + ((x - 1) % 10) * 1_000_000L)::TIMESTAMP ts, x v "
                                        + "FROM long_sequence(50)"
                                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                context
                        );
                        final TableToken token = engine.verifyTableName(nativeTable);
                        engine.releaseInactive();

                        // Delete the second-to-last partition directory (2024-01-04), then trigger
                        // TableWriter.repairDataGaps() via a failing FORCE DROP of the last partition (2024-01-05):
                        // dropping 2024-01-05 tries to open 2024-01-04 to find the new maxTimestamp, fails and rolls
                        // back while leaving _txn rowCount diverged from attached partition sizes.
                        try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(token).concat("2024-01-04")) {
                            Assert.assertTrue(ff.rmdir(p));
                        }
                        try {
                            engine.execute("ALTER TABLE " + nativeTable + " FORCE DROP PARTITION LIST '2024-01-05'", context);
                            Assert.fail("expected FORCE DROP to fail on missing interior partition 2024-01-04");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "2024-01-04");
                        }

                        final String expectedMsg = "Partition '2024-01-04' does not exist in table '" + nativeTable + "' directory.";
                        // Unfiltered timestamp-endpoint shortcut must fall back and surface the missing interior partition.
                        assertMissingPartitionError(compiler, context, "SELECT min(ts), max(ts), count(*) FROM " + nativeTable, expectedMsg);
                        // Interval timestamp-endpoint shortcut spanning the missing interior partition (2024-01-03 .. 2024-01-05)
                        // must also fall back and surface the missing interior partition rather than returning inflated counts.
                        assertMissingPartitionError(
                                compiler,
                                context,
                                "SELECT min(ts), max(ts), count(*) FROM " + nativeTable + " WHERE ts BETWEEN '2024-01-03T00:00:01' AND '2024-01-05T00:00:05'",
                                expectedMsg
                        );

                        // Also test all-Parquet partitioned table after repairDataGaps(): covers tryReadParquetColumnStats,
                        // tryReadUnfilteredTimestampEndpoints, and tryReadIntervalTimestampEndpoints.
                        engine.execute(
                                "CREATE TABLE " + pqTable + " AS ("
                                        + "SELECT ('2024-02-01'::TIMESTAMP + ((x - 1) / 10) * 86_400_000_000L + ((x - 1) % 10) * 1_000_000L)::TIMESTAMP ts, x v "
                                        + "FROM long_sequence(50)"
                                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                context
                        );
                        engine.execute("ALTER TABLE " + pqTable + " CONVERT PARTITION TO PARQUET WHERE ts >= '2024-02-01'", context);
                        final TableToken pqToken = engine.verifyTableName(pqTable);
                        final long pqPartTs;
                        final long pqNameTxn;
                        try (TableReader r = engine.getReader(pqToken)) {
                            pqPartTs = r.getPartitionTimestampByIndex(3);
                            pqNameTxn = r.getPartitionNameTxnByIndex(3);
                        }
                        engine.releaseInactive();
                        try (Path p = new Path().of(engine.getConfiguration().getDbRoot()).concat(pqToken)) {
                            TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, pqPartTs, pqNameTxn);
                            Assert.assertTrue(ff.rmdir(p));
                        }
                        try {
                            engine.execute("ALTER TABLE " + pqTable + " FORCE DROP PARTITION LIST '2024-02-05'", context);
                            Assert.fail("expected FORCE DROP to fail on missing interior Parquet partition 2024-02-04");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "2024-02-04");
                        }

                        final String expectedPqMsg = "Partition '2024-02-04' does not exist in table '" + pqTable + "' directory.";
                        assertMissingPartitionError(compiler, context, "SELECT min(ts), max(ts), count(*) FROM " + pqTable, expectedPqMsg);
                        assertMissingPartitionError(compiler, context, "SELECT min(v), max(v), count(*) FROM " + pqTable, expectedPqMsg);
                        assertMissingPartitionError(
                                compiler,
                                context,
                                "SELECT min(ts), max(ts), count(*) FROM " + pqTable + " WHERE ts BETWEEN '2024-02-03T00:00:01' AND '2024-02-05T00:00:05'",
                                expectedPqMsg
                        );
                    } finally {
                        pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                    }
                }, configuration, LOG));
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, configuredMode);
        }
    }

    private static void assertOriginalFileErrorNotMissingPartition(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            cursor.hasNext();
            Assert.fail("expected file-open error for: " + sql);
        } catch (CairoException e) {
            final String msg = e.getFlyweightMessage().toString();
            Assert.assertFalse("existing partition dir must not report missing partition, got: " + msg, msg.contains("does not exist in table"));
            Assert.assertFalse("existing partition dir must not suggest FORCE DROP, got: " + msg, msg.contains("FORCE DROP PARTITION"));
        } finally {
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertMissingPartitionError(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expectedMessage
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            cursor.hasNext();
            Assert.fail("expected missing partition error for: " + sql);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        } finally {
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertFactoryResult(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            CharSequence expected
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursor cursor = factory.getCursor(context)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            cursor.toTop();
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        }
        assertZeroTrackedMemory(context);
    }

    private static PlanAnalysis assertBatchResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws Exception {
        return assertBatchResultCounting(compiler, context, sql, expected, null);
    }

    private static PlanAnalysis assertBatchResultCounting(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            AtomicBoolean counting
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        if (counting != null) {
            counting.set(true);
        }
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            if (counting != null) {
                counting.set(false);
            }
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }
}
