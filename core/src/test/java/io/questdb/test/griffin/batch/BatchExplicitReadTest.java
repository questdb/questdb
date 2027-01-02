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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.read.FileRead;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.regex.AbstractLikeSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;

/**
 * The batch engine's scan with explicit reads of the column files of native partitions and of the files of Parquet ones,
 * see {@code cairo.sql.batch.read.mode}: it matches mapped scans and independent expected results, through the page cache
 * and past it, and maps none of the files.
 */
@RunWith(Parameterized.class)
public class BatchExplicitReadTest extends AbstractCairoTest {
    // what a query held when its memory limit refused an allocation, the allocation and its memory tag
    private static final Pattern LIMIT_EXCEEDED = Pattern.compile("query memory limit exceeded \\[.*used=(\\d+), size=(\\d+), memoryTag=(\\d+)");
    // the bytes a row of the table of testLateReadCountersMatchTheirModel takes of l, u, the aux entries of v and its
    // values, and their sum; and of ts as well, which a scan from the last row to the first reads to order its output
    private static final long[] BACKWARD_PAYLOAD_WIDTHS = {Long.BYTES, Long.BYTES, 32, 16, 1_024};
    private static final long PAYLOAD_ROW_BYTES = 1_080;
    private static final long[] PAYLOAD_WIDTHS = {Long.BYTES, 32, 16, 1_024};
    // the marks pollBatches lists for the polls that wait for a read and for the WAL
    private static final int READ_WAIT = -1;
    private static final int WAL_WAIT = -2;

    private static final long WIDE_VALUE_CHARS = 600_000;
    private final boolean isDirect;

    public BatchExplicitReadTest(boolean isDirect) {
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
        // the drivers of a few rows show what those of many do
        engine.getBatchTestHooks().setSmallDataShared(true);
    }

    @After
    @Override
    public void tearDown() throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        super.tearDown();
    }

    @Test
    public void testSkewedRowGroupPrefetchBriefLimitAddColumnAndBackoff() throws Exception {
        // Exercises IoRowGroups.prefetchNext(), ChunkStorage per-column full-range tracking, and
        // ChunkWindow.accountRequestedPrefetch() on an async read pool:
        // 1) Brief LIMIT 5 skips speculative next-RG prefetch and still reports neededReadBytes > 0,
        // 2) ADD COLUMN across Parquet partitions resets isPrefetchAllColumns per partition,
        // 3) Tight memory limit skips speculative prefetch without false OOM,
        // 4) Skewed dictionary-rejected RGs after a full RG back off prefetch and do not inflate neededReadBytes,
        // 5) Partial-window payload column is not falsely marked full-RG when only the filter column spans the RG.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 5_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE skew_pq (
                        ts TIMESTAMP,
                        k LONG,
                        a VARCHAR PARQUET(RLE_DICTIONARY),
                        f LONG,
                        b VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            // Day 1: 8 row groups of 5,000 rows each (40,000 rows).
            // - Column `a`: RG 0 is all 'hit'; RGs 1..7 alternate 'aaa'/'zzz' so row-group min/max ('aaa'..'zzz')
            //   cannot prune `a = 'hit'` and Parquet dictionary filtering must reject RGs 1..7.
            // - Column `f`: RG 0 matches only the first 50 rows (x <= 50), RGs 1..7 match 0 rows (f = 1).
            engine.execute("""
                    INSERT INTO skew_pq
                    SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        CASE WHEN x <= 5_000 THEN 'hit' WHEN x % 2 = 0 THEN 'aaa' ELSE 'zzz' END,
                        CASE WHEN x <= 50 THEN 1 ELSE 0 END,
                        rpad(x::VARCHAR, 180, '.')
                    FROM long_sequence(40_000)""", context);
            // Open day 2 before converting day 1 so day 1 is inactive and converts to Parquet before ADD COLUMN c.
            engine.execute("INSERT INTO skew_pq VALUES ('2024-01-02T00:00:00.000000Z', 0, 'hit', 1, 'seed')", context);
            engine.execute("ALTER TABLE skew_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute("ALTER TABLE skew_pq ADD COLUMN c VARCHAR", context);
            engine.execute("""
                    INSERT INTO skew_pq
                    SELECT ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        'hit',
                        1,
                        rpad(x::VARCHAR, 180, '.'),
                        'added_' || x
                    FROM long_sequence(10_000)""", context);
            engine.execute("INSERT INTO skew_pq VALUES ('2024-01-03T00:00:00.000000Z', -1, 'aaa', 0, 't', 't')", context);
            engine.execute("ALTER TABLE skew_pq CONVERT PARTITION TO PARQUET LIST '2024-01-02'", context);

            // Baseline full scan of day 1 (8 row groups, all columns read whole).
            final PlanAnalysis fullDay1 = readEvidence(compiler, context,
                    "SELECT k, a, f, b FROM skew_pq WHERE ts IN '2024-01-01'");
            Assert.assertTrue(fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0);
            Assert.assertTrue(fullDay1.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) > 0);

            // 1. Brief LIMIT 5 skips next-RG speculative prefetch and still accounts active needed bytes.
            final PlanAnalysis limitEv = readEvidence(compiler, context,
                    "SELECT k, a, b, c FROM skew_pq LIMIT 5");
            Assert.assertTrue("brief LIMIT 5 read too many bytes [limit=" + limitEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ", full=" + fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                    limitEv.getMetric(PlanAnalysis.Metric.READ_BYTES) < fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) / 4);
            Assert.assertTrue("brief LIMIT 5 must report neededReadBytes > 0", limitEv.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) > 0);

            // 2. Cross-partition query spanning pre-ADD COLUMN and post-ADD COLUMN Parquet partitions.
            final StringSink expectedAll = new StringSink();
            expectedAll.put("k\ta\tb\tc\n");
            for (int x = 1; x <= 40_000; x++) {
                expectedAll.put(x).put('\t')
                        .put(x <= 5_000 ? "hit" : (x % 2 == 0 ? "aaa" : "zzz")).put('\t')
                        .put(rpadChar(Integer.toString(x), 180, '.')).put("\t\n");
            }
            expectedAll.put("0\thit\tseed\t\n");
            for (int x = 1; x <= 10_000; x++) {
                expectedAll.put(x).put("\thit\t")
                        .put(rpadChar(Integer.toString(x), 180, '.')).put("\tadded_").put(x).put('\n');
            }
            expectedAll.put("-1\taaa\tt\tt\n");
            assertMatchesMappedAndExpected(compiler, context, "SELECT k, a, b, c FROM skew_pq", expectedAll);

            // 3. Skewed dictionary selectivity on day 1: RG 0 matches 100%, RGs 1..7 dictionary-rejected (0%).
            //    Prefetch backs off after RG 1, and neededReadBytes is not inflated by unread data pages in RGs 1..7.
            final PlanAnalysis skewEv = readEvidence(compiler, context,
                    "SELECT k, b FROM skew_pq WHERE ts IN '2024-01-01' AND a = 'hit'");
            Assert.assertTrue("expected dictionary dropped rows > 0", skewEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
            Assert.assertTrue("expected dictionary decided morsels > 0", skewEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);
            Assert.assertTrue("dictionary-rejected RGs kept prefetching [skewRead=" + skewEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ", fullRead=" + fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                    skewEv.getMetric(PlanAnalysis.Metric.READ_BYTES) < fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) / 2);
            Assert.assertTrue("neededReadBytes inflated by unread prefetched columns [skewNeeded=" + skewEv.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) + ", fullNeeded=" + fullDay1.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) + ']',
                    skewEv.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) < fullDay1.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) / 2);

            // 4. Non-dictionary partial-window filter: `f` is read whole on RG 0 [0, 5000), while wide `b` is only
            //    decoded for the 50 matching rows in the first window. Per-column range tracking must not mark `b`
            //    as fully read, so RGs 1..7 never speculatively prefetch `b`'s wide data chunks.
            final PlanAnalysis partialEv = readEvidence(compiler, context,
                    "SELECT k, b FROM skew_pq WHERE ts IN '2024-01-01' AND f = 1");
            Assert.assertTrue("partial-window payload column `b` was falsely prefetched [partialRead=" + partialEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ", fullRead=" + fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                    partialEv.getMetric(PlanAnalysis.Metric.READ_BYTES) < fullDay1.getMetric(PlanAnalysis.Metric.READ_BYTES) / 3);

            // 5. Tight memory limit skips speculative prefetch cleanly without false OOM.
            final StringSink expectedHit = new StringSink();
            expectedHit.put("k\tb\tc\n");
            for (int x = 1; x <= 5_000; x++) {
                expectedHit.put(x).put('\t').put(rpadChar(Integer.toString(x), 180, '.')).put("\t\n");
            }
            expectedHit.put("0\tseed\t\n");
            for (int x = 1; x <= 10_000; x++) {
                expectedHit.put(x).put('\t').put(rpadChar(Integer.toString(x), 180, '.')).put("\tadded_").put(x).put('\n');
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                assertMatchesMappedAndExpected(compiler, context, "SELECT k, b, c FROM skew_pq WHERE a = 'hit'", expectedHit);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            engine.execute("DROP TABLE skew_pq", context);
        });
    }

    @Test
    public void testWideNativeTableCapsPreopenFds() throws Exception {
        // Wide native table (40 columns x 10 partitions = 410 column files): preopenAhead scales down native
        // pre-opens by NATIVE_PREOPEN_FD_BUDGET (64), so peak concurrent open FDs stay strictly bounded (<= 2
        // partitions at once, ~82 FDs) rather than opening 1 + 4 = 5 partitions (~205 FDs).
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicInteger currentOpenFds = new AtomicInteger();
        final AtomicInteger peakOpenFds = new AtomicInteger();
        final Set<Long> trackedFds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (trackedFds.remove(fd)) {
                    currentOpenFds.decrementAndGet();
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                return track(name, super.openRO(name));
            }

            @Override
            public long openRODirect(LPSZ name) {
                return track(name, super.openRODirect(name));
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(name, super.openRONoCache(name));
            }

            private long track(LPSZ name, long fd) {
                if (fd >= 0 && isTracking.get() && Chars.contains(name.asAsciiCharSequence(), "wide_io") && Chars.endsWith(name.asAsciiCharSequence(), ".d")) {
                    if (trackedFds.add(fd)) {
                        final int cur = currentOpenFds.incrementAndGet();
                        peakOpenFds.accumulateAndGet(cur, Math::max);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            final StringBuilder ddl = new StringBuilder("CREATE TABLE wide_io (ts TIMESTAMP");
            final StringBuilder insert = new StringBuilder("INSERT INTO wide_io SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L)::TIMESTAMP");
            final StringBuilder select = new StringBuilder("SELECT sum(c0 + c39) s, count() n");
            for (int i = 0; i < 40; i++) {
                ddl.append(", c").append(i).append(" LONG");
                insert.append(", x + ").append(i);
            }
            ddl.append(") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            insert.append(" FROM long_sequence(2_000)");
            select.append(" FROM wide_io");
            engine.execute(ddl.toString(), context);
            engine.execute(insert.toString(), context);

            final StringBuilder allCols = new StringBuilder("SELECT ts");
            for (int i = 0; i < 40; i++) {
                allCols.append(", c").append(i);
            }
            allCols.append(" FROM wide_io");
            final String allColsSql = allCols.toString();
            final StringSink expected = new StringSink();
            expected.put("ts");
            for (int i = 0; i < 40; i++) {
                expected.put("\tc").put(i);
            }
            expected.put('\n');
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            for (long x = 1; x <= 2_000; x++) {
                MicrosFormatUtils.appendDateTimeUSec(expected, baseTs + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L);
                for (int i = 0; i < 40; i++) {
                    expected.put('\t').put(x + i);
                }
                expected.put('\n');
            }
            final StringSink mapped = new StringSink();
            printMapped(compiler, context, allColsSql, mapped);
            TestUtils.assertEquals(expected, mapped);
            engine.releaseInactive();

            // Track open FDs exclusively during the batch explicit-IO scan across all 41 columns x 10 partitions.
            // Uncapped PREOPEN_AHEAD (4) + 1 active partition would open 5 * 41 = 205 FDs concurrently;
            // capped targetAhead = max(1, 64 / 41) = 1 keeps peak concurrent FDs <= 2 * 41 (plus at most 1 worker overlap).
            trackedFds.clear();
            currentOpenFds.set(0);
            peakOpenFds.set(0);
            isTracking.set(true);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (SqlExecutionContextImpl singleWorker = TestUtils.createSqlExecutionCtx(engine, 1)) {
                    singleWorker.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(allColsSql, singleWorker).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(singleWorker)
                    ) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
            } finally {
                isTracking.set(false);
                context.setQueryEngine(previousEngine);
            }
            // Active partition (41) + at most 1 pre-opened partition (41) = 82 FDs; uncapped would open 5 * 41 = 205 FDs.
            Assert.assertTrue("expected wide_io column files to be opened, got peak=" + peakOpenFds.get(), peakOpenFds.get() >= 41);
            Assert.assertTrue("native preopen FD cap exceeded [peakOpenFds=" + peakOpenFds.get() + ']', peakOpenFds.get() <= 90);
            Assert.assertEquals("leaked wide_io column FDs after cursor close", 0, currentOpenFds.get());

            assertMatchesMappedAndExpected(compiler, context, select.toString(), "s\tn\n4080000\t2000\n");
            engine.execute("DROP TABLE wide_io", context);
        }, configuration, LOG));
    }

    @Test
    public void testIoTableScanPreopenCancelAndMultiDriverMemoryWait() throws Exception {
        // Verifies (1) mid-stream cancellation while pre-open tasks are running leaks 0 FDs/memory, and
        // (2) 4 concurrent workers under a tight query memory limit exercise IoTableScan.awaitRowGroupMemory
        //     (AtomicInteger waitingClaims) across 5 runs with zero lost-wakeup deadlocks.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final TestWorkerPool pool = new TestWorkerPool("io-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE io_mw (ts TIMESTAMP, k LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                engine.execute("""
                        INSERT INTO io_mw
                        SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000) * 1_000_000L)::TIMESTAMP,
                            x,
                            rpad(x::VARCHAR, 180, '.')
                        FROM long_sequence(120_000)""", context);
                engine.execute("ALTER TABLE io_mw CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                final String sql = "SELECT k, v FROM io_mw";

                // 1. Mid-stream cancellation during pre-open / multi-partition scan.
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        breaker.cancel();
                        final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        });
                        Assert.assertTrue(err.isInterruption());
                    } finally {
                        breaker.reset();
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }

                // 2. 4 workers under tight query memory limit -> concurrent awaitRowGroupMemory / leaveRowGroup.
                final StringSink expectedMw = new StringSink();
                expectedMw.put("k\tv\n");
                for (int x = 1; x <= 120_000; x++) {
                    expectedMw.put(x).put('\t').put(rpadChar(Integer.toString(x), 180, '.')).put('\n');
                }
                final StringSink mappedMw = new StringSink();
                printMapped(compiler, context, sql, mappedMw);
                TestUtils.assertEquals(expectedMw, mappedMw);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12L << 20);
                try {
                    for (int run = 0; run < 5; run++) {
                        assertMatchesExpected(compiler, context, sql, expectedMw);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                engine.execute("DROP TABLE io_mw", context);

                // 3. Mixed Parquet -> Native -> Parquet table under tight memory limit: when woken drivers transition
                //    from Parquet awaitRowGroupMemory onto native partitions or rowsLeft == 0, waitingClaims must
                //    clear back to 0 rather than staying stuck > 0 for the rest of the scan.
                engine.execute("CREATE TABLE io_mix (ts TIMESTAMP, k LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                engine.execute("""
                        INSERT INTO io_mix
                        SELECT ('2024-01-01'::TIMESTAMP + ((x - 1) / 15_000) * 86_400_000_000L + ((x - 1) % 15_000) * 1_000_000L)::TIMESTAMP,
                            x,
                            rpad(x::VARCHAR, 200, '.')
                        FROM long_sequence(180_000)""", context);
                // Convert days 1..4 and 9..12 to Parquet, leaving days 5..8 native in the middle.
                engine.execute("""
                        ALTER TABLE io_mix CONVERT PARTITION TO PARQUET LIST
                        '2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04',
                        '2024-01-09', '2024-01-10', '2024-01-11', '2024-01-12'""", context);
                final StringSink expectedMix = new StringSink();
                expectedMix.put("k\tv\n");
                for (int x = 1; x <= 180_000; x++) {
                    expectedMix.put(x).put('\t').put(rpadChar(Integer.toString(x), 200, '.')).put('\n');
                }
                final StringSink mappedMix = new StringSink();
                printMapped(compiler, context, "SELECT k, v FROM io_mix", mappedMix);
                TestUtils.assertEquals(expectedMix, mappedMix);
                final AtomicInteger memoryWaits = new AtomicInteger();
                engine.getBatchTestHooks().setPageWaitObserver(memoryWaits::incrementAndGet);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 10L << 20);
                try {
                    for (int run = 0; run < 3; run++) {
                        final PlanAnalysis ev = readEvidence(compiler, context, "SELECT k, v FROM io_mix", expectedMix);
                        Assert.assertTrue("expected non-empty read bytes", ev.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0);
                    }
                    Assert.assertTrue("expected drivers to enter awaitRowGroupMemory under 10 MiB limit", memoryWaits.get() > 0);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    engine.getBatchTestHooks().setPageWaitObserver(null);
                }
                engine.execute("DROP TABLE io_mix", context);
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCalculatedSizeOfIntervalsOpensOnlyTheTimestampFiles() throws Exception {
        final Map<String, Integer> opens = new ConcurrentHashMap<>();
        final AtomicBoolean isCounting = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                count(name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                count(name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                count(name);
                return super.openRONoCache(name);
            }

            private void count(LPSZ name) {
                if (isCounting.get() && Utf8s.containsAscii(name, "sized~")) {
                    final String path = Utf8s.stringFromUtf8Bytes(name);
                    opens.merge(path.substring(path.lastIndexOf(Files.SEPARATOR) + 1), 1, Integer::sum);
                }
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE sized (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO sized SELECT (x * 3_600_000_000)::TIMESTAMP, x, 'value ' || x FROM long_sequence(96)");
            // the negative limit sizes the scan of the interval, which reaches the first three days, as the query opens
            final String sql = "SELECT a, v FROM sized WHERE ts BETWEEN '1970-01-01T12:00' AND '1970-01-03T12:00' LIMIT -3";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                isCounting.set(true);
                final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                isCounting.set(false);
                try (cursor) {
                    // only the two boundary days (1970-01-01 and 1970-01-03) need timestamp search;
                    // the interior day (1970-01-02) is wholly inside the interval and counted from metadata alone
                    Assert.assertEquals("{ts.d=2}", new TreeMap<>(opens).toString());
                    TestUtils.assertCursor("""
                            a\tv
                            58\tvalue 58
                            59\tvalue 59
                            60\tvalue 60
                            """, cursor, factory.getMetadata(), true, new StringSink());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testInteriorPartitionsSkipIntervalTimestampSearch() throws Exception {
        final AtomicInteger tsOpens = new AtomicInteger();
        final AtomicInteger xOpens = new AtomicInteger();
        final AtomicBoolean isCounting = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                count(name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                count(name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                count(name);
                return super.openRONoCache(name);
            }

            private void count(LPSZ name) {
                if (isCounting.get() && Utf8s.containsAscii(name, "interior~")) {
                    if (Utf8s.endsWithAscii(name, "ts.d")) {
                        tsOpens.incrementAndGet();
                    } else if (Utf8s.endsWithAscii(name, "x.d")) {
                        xOpens.incrementAndGet();
                    }
                }
            }
        };
        assertMemoryLeak(ff, () -> {
            // 10 daily partitions of 10 rows each
            execute("""
                    CREATE TABLE interior AS (
                        SELECT x,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 10) * 86_400_000_000L + ((x - 1) % 10) * 3_600_000_000L)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String allInteriorExpected = "count\tsum\n80\t3240\n";
                final String allInteriorWithTsExpected = "count\tsum\tmax\n80\t3240\t2024-01-08T09:00:00.000000Z\n";
                final String boundedExpected = "count\tsum\n73\t3650\n";
                final String boundedWithTsExpected = "count\tsum\tmax\n73\t3650\t2024-01-09T05:00:00.000000Z\n";
                final StringSink boundedDescExpected = new StringSink();
                boundedDescExpected.put("x\n");
                for (int x = 86; x >= 14; x--) {
                    boundedDescExpected.put(x).put('\n');
                }
                final String limitMidExpected = "x\n26\n27\n28\n29\n30\n31\n32\n33\n34\n35\n";
                final String limitNegExpected = "x\n76\n77\n78\n79\n80\n";

                // Entirely open-ended upper bound on a partition boundary: AccessPathPlanning absorbs ts < '2024-01-09'
                // and prunes the unused ts column, so ts.d is neither read as data nor opened for interval search.
                final String allInteriorSql = "SELECT count(), sum(x) FROM interior WHERE ts < '2024-01-09'";
                tsOpens.set(0);
                xOpens.set(0);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                isCounting.set(true);
                try {
                    TestUtils.printSql(compiler, sqlExecutionContext, allInteriorSql, new StringSink());
                } finally {
                    isCounting.set(false);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(8, xOpens.get());
                Assert.assertEquals("all partitions strictly inside interval with pruned ts must not open ts.d", 0, tsOpens.get());
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, allInteriorSql, allInteriorExpected);

                // When ts is projected downstream, all 8 interior partitions read ts.d once for data and skip interval search.
                final String allInteriorWithTsSql = "SELECT count(), sum(x), max(ts) FROM interior WHERE ts < '2024-01-09'";
                tsOpens.set(0);
                xOpens.set(0);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                isCounting.set(true);
                try {
                    TestUtils.printSql(compiler, sqlExecutionContext, allInteriorWithTsSql, new StringSink());
                } finally {
                    isCounting.set(false);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(8, xOpens.get());
                Assert.assertEquals("all partitions strictly inside interval must skip ts.d search", xOpens.get(), tsOpens.get());
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, allInteriorWithTsSql, allInteriorWithTsExpected);

                // Two boundary partitions (day 2 and day 9) and 6 interior partitions (days 3..8) with pruned ts ->
                // ts.d is opened only for the 2 boundary interval searches (0 times for the 6 interior partitions).
                final String boundedSql = "SELECT count(), sum(x) FROM interior WHERE ts BETWEEN '2024-01-02T03:00' AND '2024-01-09T05:00'";
                tsOpens.set(0);
                xOpens.set(0);
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                isCounting.set(true);
                try {
                    TestUtils.printSql(compiler, sqlExecutionContext, boundedSql, new StringSink());
                } finally {
                    isCounting.set(false);
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
                Assert.assertEquals(8, xOpens.get());
                Assert.assertEquals("only the two boundary partitions should search ts.d when ts is pruned", 2, tsOpens.get());
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, boundedSql, boundedExpected);

                // When ts is projected downstream, ts.d is opened once per partition for data plus 2 boundary searches.
                final String boundedWithTsSql = "SELECT count(), sum(x), max(ts) FROM interior WHERE ts BETWEEN '2024-01-02T03:00' AND '2024-01-09T05:00'";
                tsOpens.set(0);
                xOpens.set(0);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                isCounting.set(true);
                try {
                    TestUtils.printSql(compiler, sqlExecutionContext, boundedWithTsSql, new StringSink());
                } finally {
                    isCounting.set(false);
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
                Assert.assertEquals(8, xOpens.get());
                Assert.assertEquals("only the two boundary partitions should search ts.d", xOpens.get() + 2, tsOpens.get());
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, boundedWithTsSql, boundedWithTsExpected);

                // Verify forward, backward, and mixed Parquet + native partitions match mapped scans and expected results identically
                execute("ALTER TABLE interior CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-06'");
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, allInteriorSql, allInteriorExpected);
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, boundedSql, boundedExpected);
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT x FROM interior WHERE ts BETWEEN '2024-01-02T03:00' AND '2024-01-09T05:00' ORDER BY ts DESC", boundedDescExpected);
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT x FROM interior WHERE ts < '2024-01-09' LIMIT 25, 35", limitMidExpected);
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT x FROM interior WHERE ts < '2024-01-09' LIMIT -5", limitNegExpected);
            }
        });
    }

    @Test
    public void testCancellationAtEachCheckBeforeAndAfterTheFirstRow() throws Exception {
        // a sort and a window read the whole scan before their first row. The checks of the breaker before it count those
        // the owner makes while it waits for drivers that wait for their reads, which vary from one execution to the
        // next; those after it, as the operator emits, do not. The test trips each check before the first row in turn,
        // then each check after it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a, (x % 13)::INT k, rnd_varchar(1, 40, 1) v, timestamp_sequence(0, 360_000_000) ts "
                    + "FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT a, v FROM t ORDER BY v, a",
                    // the sort keeps v by locator, which it reads back as it emits its rows
                    "SELECT a, v FROM t ORDER BY a",
                    // the window keeps five sixths of the rows the scan reads, which the checks of its evaluation count,
                    // and v by locator, which it reads back as it emits its rows, in more than one batch
                    "SELECT a, v, max(a) OVER (PARTITION BY k) m FROM t WHERE a % 6 <> 0"
            };
            final int[] rowCounts = {3_000, 3_000, 2_500};
            final AtomicBoolean isEmitting = new AtomicBoolean();
            final AtomicInteger scanChecks = new AtomicInteger();
            final AtomicInteger emittingChecks = new AtomicInteger();
            final AtomicInteger scanCancelAt = new AtomicInteger();
            final AtomicInteger emittingCancelAt = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    final boolean isCancelling = isEmitting.get()
                            ? emittingChecks.incrementAndGet() == emittingCancelAt.get()
                            : scanChecks.incrementAndGet() == scanCancelAt.get();
                    if (isCancelling) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }
            });
            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final int rowCount = rowCounts[q];
                    assertExplainContains(sql, expectedReadDetail());
                    final StringSink expected = new StringSink();
                    printMapped(sql, expected);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        // each check before the first row in turn: the execution fails before its first row, until the
                        // check it trips lies past those it makes before it
                        int scanCancellations = 0;
                        emittingCancelAt.set(0);
                        for (int at = 1; ; at++) {
                            scanCancelAt.set(at);
                            final long rows = cancelledRows(factory, isEmitting, scanChecks, emittingChecks);
                            if (rows < 0) {
                                break;
                            }
                            Assert.assertEquals(sql, 0, rows);
                            scanCancellations++;
                        }
                        Assert.assertTrue(sql, scanCancellations > 0);
                        // each check after the first row in turn: only the last, before the end is reported, follows the
                        // last row
                        long cancelledEmissions = 0;
                        boolean isEndCancelled = false;
                        scanCancelAt.set(0);
                        for (int at = 1; ; at++) {
                            emittingCancelAt.set(at);
                            final long rows = cancelledRows(factory, isEmitting, scanChecks, emittingChecks);
                            if (rows < 0) {
                                break;
                            }
                            Assert.assertFalse(sql, isEndCancelled);
                            Assert.assertTrue(sql + " rows " + rows, rows > 0 && rows <= rowCount);
                            isEndCancelled = rows == rowCount;
                            if (!isEndCancelled) {
                                cancelledEmissions++;
                            }
                        }
                        Assert.assertTrue(sql, cancelledEmissions > 0);
                        Assert.assertTrue(sql, isEndCancelled);
                        // the factory runs again without a cancellation
                        emittingCancelAt.set(0);
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(factory.getMetadata(), actual);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testCancellationOfConsumerFailsCountWaitingForRead() throws Exception {
        final HeldRead ff = new HeldRead("waited~", "x.d");
        // a limit under which a LIMIT that keeps more rows than a tail would hold counts the filtered rows first, on the
        // consumer, whose task wait the count's wait for its read joins
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(10_000))");
            final String sql = "SELECT x FROM waited WHERE x % 3 <> 0 LIMIT -5_000";
            // the cancellation of the fiber the consumer runs on, which the query's breaker does not see
            final FiberCancellationSignal cancellation = new FiberCancellationSignal();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                ff.hold();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final TaskWait.Sink previous = TaskWait.enter(wait -> {
                });
                SuspensionScope.enterCancellationSignal(cancellation);
                try (
                        RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    pollUntilEntered(result, ff.entered);
                    cancellation.cancel();
                    // the count fails at its next step, while the read is still held
                    Assert.assertEquals(ResultBatch.Status.FAILED, result.poll());
                    Assert.assertTrue(result.getFailure() instanceof CairoException e && e.isCancellation());
                    ff.release();
                } finally {
                    ff.release();
                    SuspensionScope.enterCancellationSignal(null);
                    TaskWait.enter(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                final StringSink expected = new StringSink();
                expected.put("x\n");
                final IntList kept = new IntList(6_667);
                for (int x = 1; x <= 10_000; x++) {
                    if (x % 3 != 0) {
                        kept.add(x);
                    }
                }
                for (int i = kept.size() - 5_000; i < kept.size(); i++) {
                    expected.put(kept.getQuick(i)).put('\n');
                }
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, sql, expected);
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testCancellationWhileOwnerWaitsForReadFailsTheQuery() throws Exception {
        // the owner has no task wait sink: it waits for the drivers, one of which waits for the read the test holds
        final HeldRead ff = new HeldRead("waited~", "x.d");
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x, (x % 7)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            // a sort and windows, which read the whole scan before their first row
            final String[] queries = {
                    "SELECT x, k FROM waited ORDER BY k, x DESC",
                    "SELECT x, rank() OVER (PARTITION BY k ORDER BY x DESC) r, sum(x) OVER (ORDER BY ts ROWS 10 PRECEDING) s FROM waited"
            };
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 4).with(context.getSecurityContext(), null, null, -1, breaker)) {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final StringSink expected = new StringSink();
                    printMapped(compiler, context, sql, expected);
                    final StringSink javaExpected = new StringSink();
                    if (q == 0) {
                        javaExpected.put("x\tk\n");
                        for (int k = 0; k < 7; k++) {
                            for (int x = 10_000; x >= 1; x--) {
                                if (x % 7 == k) {
                                    javaExpected.put(x).put('\t').put(k).put('\n');
                                }
                            }
                        }
                        TestUtils.assertEquals(sql, javaExpected, expected);
                    } else {
                        javaExpected.put("x\tr\ts\n");
                        final int[] maxPerK = new int[7];
                        for (int x = 1; x <= 10_000; x++) {
                            maxPerK[x % 7] = x;
                        }
                        long rollingSum = 0;
                        for (int x = 1; x <= 10_000; x++) {
                            rollingSum += x;
                            if (x > 11) {
                                rollingSum -= (x - 11);
                            }
                            final int rank = (maxPerK[x % 7] - x) / 7 + 1;
                            javaExpected.put(x).put('\t').put(rank).put('\t').put((double) rollingSum).put('\n');
                        }
                        TestUtils.assertEquals(sql, sortedLines(javaExpected), sortedLines(expected));
                    }
                    ff.hold();
                    // the query's connection cancels it once the pool holds the read
                    final Thread canceller = new Thread(() -> {
                        try {
                            ff.awaitEntered();
                            breaker.cancel();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    canceller.start();
                    final QueryEngine previousEngine = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    final ReleasedWindows released = new ReleasedWindows(engine);
                    try (RecordCursorFactory factory = compiler.compile(sql, cancellable).getRecordCursorFactory()) {
                        final RecordCursor cursor = factory.getCursor(cancellable);
                        final MemoryTracker tracker = cancellable.getMemoryTracker();
                        try {
                            final CairoException e = Assert.assertThrows(sql, CairoException.class, () -> {
                                while (cursor.hasNext()) {
                                    Assert.assertNotNull(cursor.getRecord());
                                }
                            });
                            Assert.assertTrue(sql, e.isCancellation());
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the owner failed while the read was still held, which the close does not wait for
                        closeWhileReadIsHeld(cursor, ff, released, tracker);
                    } finally {
                        released.close();
                        ff.release();
                        canceller.join();
                        cancellable.setQueryEngine(previousEngine);
                        breaker.reset();
                    }
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                    final StringSink actual = new StringSink();
                    final QueryEngine previousEngine2 = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, cancellable, sql, actual);
                    } finally {
                        cancellable.setQueryEngine(previousEngine2);
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testCancellationWhileSuspendedOnReadReleasesEverything() throws Exception {
        final HeldRead ff = new HeldRead("waited~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            // the aggregate, the bucketed aggregate, the window and the window join, suspended as the scan of waited waits
            // for its first read
            final String[] queries = {
                    "SELECT k, count_distinct(v) FROM waited GROUP BY k ORDER BY k",
                    "SELECT ts, sum(v) FROM waited SAMPLE BY 1T ALIGN TO FIRST OBSERVATION",
                    "SELECT v, row_number() OVER (PARTITION BY v % 3 ORDER BY v DESC) FROM waited",
                    "SELECT w.v, sum(u.v) FROM waited w WINDOW JOIN u ON (k) RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING"
            };
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    assertExplainContains(sql, expectedReadDetail());
                    final StringSink expected = new StringSink();
                    printMapped(sql, expected);
                    if (q == 0) {
                        TestUtils.assertEquals(sql, "k\tcount_distinct\n0\t3333\n1\t3334\n2\t3333\n", expected);
                    }
                    for (boolean isCancelled : new boolean[]{false, true}) {
                        ff.hold();
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        final ReleasedWindows released = new ReleasedWindows(engine);
                        try (RecordCursorFactory factory = select(sql, context)) {
                            final RecordCursor cursor = factory.getCursor(context);
                            final MemoryTracker tracker = context.getMemoryTracker();
                            try {
                                hasNextUntilEntered(sql, cursor, ff.entered);
                                Assert.assertNotNull(sql, wait.get());
                                if (isCancelled) {
                                    // the cancellation ends the driver's wait for the read, which the pool still holds
                                    breaker.cancel();
                                    final CairoException e = Assert.assertThrows(sql, CairoException.class, cursor::hasNext);
                                    Assert.assertTrue(sql, e.isCancellation());
                                }
                            } catch (Throwable th) {
                                ff.release();
                                Misc.free(cursor);
                                throw th;
                            }
                            // the read that fills the window of the suspended driver frees it as it completes
                            closeWhileReadIsHeld(cursor, ff, released, tracker);
                        } finally {
                            released.close();
                            ff.release();
                            TaskWait.enter(previous);
                            context.setQueryEngine(previousEngine);
                            breaker.reset();
                        }
                        // closing the suspended query, cancelled or not, released its readers and its memory
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        final StringSink actual = new StringSink();
                        final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try {
                            printSql(sql, actual);
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine2);
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testLatestOnExplicitIoForwardAndBackward() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE latest_io AS (
                        SELECT
                            x,
                            (x % 5)::INT k,
                            's' || (x % 7) sym,
                            timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                        FROM long_sequence(200)
                    ), CAST(sym AS SYMBOL) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final String[] queries = {
                    "SELECT * FROM latest_io LATEST ON ts PARTITION BY sym",
                    "SELECT * FROM latest_io LATEST ON ts PARTITION BY sym ORDER BY ts DESC",
                    "SELECT * FROM latest_io LATEST ON ts PARTITION BY sym LIMIT 3",
                    "SELECT * FROM latest_io LATEST ON ts PARTITION BY sym LIMIT -3",
                    "SELECT * FROM latest_io WHERE x % 2 = 0 LATEST ON ts PARTITION BY sym",
                    "SELECT * FROM latest_io LATEST ON ts PARTITION BY k",
                    "SELECT * FROM latest_io WHERE x <= 50 LATEST ON ts PARTITION BY k ORDER BY ts DESC",
                    "SELECT * FROM latest_io ORDER BY ts DESC LIMIT 10",
                    "SELECT * FROM latest_io ORDER BY ts DESC LIMIT -10"
            };
            final int[][] expectedXs = {
                    {194, 195, 196, 197, 198, 199, 200},
                    {200, 199, 198, 197, 196, 195, 194},
                    {194, 195, 196},
                    {198, 199, 200},
                    {188, 190, 192, 194, 196, 198, 200},
                    {196, 197, 198, 199, 200},
                    {50, 49, 48, 47, 46},
                    {200, 199, 198, 197, 196, 195, 194, 193, 192, 191},
                    {10, 9, 8, 7, 6, 5, 4, 3, 2, 1}
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final StringSink javaExpected = new StringSink();
                javaExpected.put("x\tk\tsym\tts\n");
                for (int x : expectedXs[q]) {
                    javaExpected.put(x).put('\t').put(x % 5).put("\ts").put(x % 7).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(javaExpected, baseTs + (x - 1L) * 3_600_000_000L);
                    javaExpected.put('\n');
                }
                final StringSink mapped = new StringSink();
                final StringSink actual = new StringSink();
                printMapped(compiler, context, sql, mapped);
                TestUtils.assertEquals(sql, javaExpected, mapped);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, context, sql, actual);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                TestUtils.assertEquals(sql, javaExpected, actual);
            }
        });
    }

    @Test
    public void testCarriedBlocksMatchMapped() throws Exception {
        // a limit that keeps each window to a batch or two, so that a morsel reads many windows, whose boundaries odd
        // widths, a column top, intervals and limits leave inside blocks
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 << 20);
        runParallel(BatchExplicitReadTest::assertCarriedBlockShapesMatchMapped);
    }

    @Test
    public void testClaimWaitsForItsSearchOffTheDriverWhileOthersRead() throws Exception {
        final FileHolds ff = new FileHolds();
        // the first read of the first day, and the search of the rows of the interval on the third (boundary) day;
        // the interior second day needs no timestamp search
        final FileHold read = ff.holdRead("searched~", "1970-01-01", "x.d");
        final FileHold search = ff.holdRead("searched~", "1970-01-03", "ts.d");
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // three days of 1_000 rows, a page frame and a morsel each
            engine.execute("""
                    CREATE TABLE searched AS (SELECT x, ((x - 1) * 86_400_000)::TIMESTAMP ts FROM long_sequence(3_000))
                    TIMESTAMP(ts) PARTITION BY DAY""", context);
            context.changePageFrameSizes(1_000, 1_000);
            final StringSink expected = new StringSink();
            expected.put("x\n");
            for (int x = 501; x <= 2_501; x++) {
                expected.put(x).put('\n');
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM searched WHERE ts BETWEEN '1970-01-01T12:00' AND '1970-01-03T12:00'",
                            context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                read.awaitEntered();
                search.awaitEntered();
                // a thread of the read pool searches the third day, while the claim waits for it with saved state and
                // the driver of the first day waits for its read: no driver holds its worker
                TestUtils.assertContains(search.threadName, FileReadPool.WORKER_NAME_PREFIX);
                awaitDriversParked(pool);
                // the driver of the first day goes on and delivers its rows while the search is held
                read.release();
                final StringSink rows = new StringSink();
                CursorPrinter.println(factory.getMetadata(), rows);
                ResultBatch.Status status;
                while ((status = result.poll()) == ResultBatch.Status.PENDING) {
                    Os.pause();
                }
                Assert.assertEquals(ResultBatch.Status.READY, status);
                Assert.assertTrue(search.isHeld());
                search.release();
                printRows(result, factory.getMetadata(), rows);
                TestUtils.assertEquals(expected, rows);
            } finally {
                ff.releaseAll();
                TaskWait.enter(previous);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testClaimWaitsForTheMemoryOfARowGroupBeforeItSearchesIt() throws Exception {
        // two days of one row group of 1 MiB each, of which the memory limit has room for one at a time. The interval cuts
        // the second day, whose claim has to search its timestamps: it waits for the memory of the first day before it
        // reads any, as the search takes the memory of the whole row group
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1 << 20);
        final Set<Long> firstDayFds = ConcurrentHashMap.newKeySet();
        final Set<Long> secondDayFds = ConcurrentHashMap.newKeySet();
        final AtomicBoolean isFirstDayReading = new AtomicBoolean();
        final AtomicBoolean isSecondDayReadToo = new AtomicBoolean();
        final CountDownLatch secondDayRead = new CountDownLatch(1);
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public boolean close(long fd) {
                firstDayFds.remove(fd);
                secondDayFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (secondDayFds.contains(fd)) {
                    secondDayRead.countDown();
                } else if (firstDayFds.contains(fd) && isFirstDayReading.compareAndSet(false, true)) {
                    try {
                        // the first day is not read as long as this read lasts
                        isSecondDayReadToo.set(secondDayRead.await(500, TimeUnit.MILLISECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "cut~") && Utf8s.endsWithAscii(name, "data.parquet")) {
                    (Utf8s.containsAscii(name, "1970-01-01") ? firstDayFds : secondDayFds).add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            // a row a second over two days and an hour
            engine.execute("""
                    CREATE TABLE cut AS (SELECT rnd_long() x, ((x - 1) * 1_000_000)::TIMESTAMP ts FROM long_sequence(176_400))
                    TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE cut CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-02'", context);
            final String sql = "SELECT count(), sum(x) FROM cut WHERE ts < '1970-01-02T12:00:00'";
            final StringSink expected = new StringSink();
            printMapped(compiler, context, sql, expected);
            Assert.assertTrue(expected.toString(), expected.toString().startsWith("count\tsum\n129600\t"));
            engine.releaseInactive();
            firstDayFds.clear();
            secondDayFds.clear();
            isFirstDayReading.set(false);
            limitedEvidence(compiler, context, sql, expected, 5L << 20, null, false);
            Assert.assertTrue(isFirstDayReading.get());
            Assert.assertFalse(isSecondDayReadToo.get());
        }, configuration, LOG));
    }

    @Test
    public void testCloseTakesBackTheOpenOrSearchNoWorkerStarted() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 1);
        final FileHolds ff = new FileHolds();
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE busy AS (SELECT x FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE waited AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY",
                    context);
            // the open of the files of waited, whose first is that of x, and the search of its rows, which opens ts
            final String[][] shapes = {
                    {"SELECT sum(x) FROM waited", "x.d", "sum\n500500\n"},
                    {"SELECT sum(x) FROM waited WHERE ts > '1970-01-01T00:10'", "ts.d", "sum\n320200\n"}
            };
            final ReleasedTasks released = new ReleasedTasks(engine);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String[] shape : shapes) {
                    final FileHold busyRead = ff.holdRead("busy~", "", "x.d");
                    final FileHold open = ff.watchOpen("waited~", "", shape[1]);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    try (
                            RecordCursorFactory busyFactory = compiler.compile("SELECT sum(x) FROM busy", context).getRecordCursorFactory();
                            RecordCursor busyCursor = busyFactory.getCursor(context)
                    ) {
                        final ResultBatch busyResult = Objects.requireNonNull(ResultBatch.of(busyCursor));
                        Assert.assertEquals(ResultBatch.Status.PENDING, busyResult.poll());
                        // the one worker of the read pool holds the read of busy
                        busyRead.awaitEntered();
                        try (
                                RecordCursorFactory factory = compiler.compile(shape[0], context).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(context)
                        ) {
                            Assert.assertEquals(shape[0], ResultBatch.Status.PENDING, Objects.requireNonNull(ResultBatch.of(cursor)).poll());
                            // the driver of waited waits for the open, or its claim for the search, which waits in the queue
                            awaitDriversParked(pool);
                        }
                        // the close took the task back: no thread opened the file, and no task holds what the query held
                        Assert.assertEquals(shape[0], 1, open.entered.getCount());
                        Assert.assertEquals(shape[0], 0, released.getHandOffs());
                        Assert.assertEquals(shape[0], 1, engine.getBusyReaderCount());
                        busyRead.release();
                        final StringSink rows = new StringSink();
                        CursorPrinter.println(busyFactory.getMetadata(), rows);
                        printRows(busyResult, busyFactory.getMetadata(), rows);
                        TestUtils.assertEquals("sum\n500500\n", rows);
                    } finally {
                        ff.releaseAll();
                        TaskWait.enter(previous);
                    }
                    Assert.assertEquals(shape[0], 0, engine.getBusyReaderCount());
                    final StringSink sink = new StringSink();
                    TestUtils.printSql(compiler, context, shape[0], sink);
                    TestUtils.assertEquals(shape[0], shape[2], sink);
                }
            } finally {
                released.close();
                context.setQueryEngine(previousEngine);
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testCloseOrCancelDropsQueuedReadsOfTheWindowAhead() throws Exception {
        // one read worker, which a read of no file holds while the window ahead queues its read behind it
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 1);
        // a limit that leaves the morsel more than two windows
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
        final WorkerHold ff = new WorkerHold();
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(60_000))");
            // the read of each window the driver starts completes before the driver looks whether it did: the driver
            // serves the window in the call that started it, and starts the window after it only in the next call. A
            // driver that looked first waited, and started that window as it resumed, so the reads the first poll started
            // depended on how fast the pool read
            final AtomicBoolean isReadAheadCompleted = new AtomicBoolean();
            engine.getBatchTestHooks().setReadAheadObserver(() -> {
                if (isReadAheadCompleted.get()) {
                    Assert.assertTrue(engine.getFileReadPool().awaitIdle(60_000));
                }
            });
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)
            ) {
                // one morsel
                cancellable.changePageFrameSizes(1_000_000, 1_000_000);
                // the query reads on, closes or is cancelled while the worker holds the read of no file
                for (String ending : new String[]{"read on", "closed", "cancelled"}) {
                    final boolean isReadOn = ending.equals("read on");
                    ff.countColumnReads(2);
                    isReadAheadCompleted.set(true);
                    final QueryEngine previousEngine = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    try (RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", cancellable).getRecordCursorFactory()) {
                        final RecordCursor cursor = factory.getCursor(cancellable);
                        try {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            // the first poll serves the first window and starts no other, the second starts the read of the
                            // second window, which completes; then the read of no file holds the worker
                            long x = pollRows(result, 0);
                            Assert.assertEquals(ending, 1, ff.columnReads.get());
                            x = pollRows(result, x);
                            ff.awaitColumnReads(2);
                            isReadAheadCompleted.set(false);
                            ff.hold(engine.getFileReadPool());
                            // the driver serves the second window, at or below the row its read of x started at, and
                            // starts the read of the third, which waits in the queue, in the call that serves the second
                            // window or, where the call that started the second window served it, in the next call
                            final long secondWindowRow = ff.secondReadOffset / Long.BYTES;
                            do {
                                x = pollRows(result, x);
                            } while (x <= secondWindowRow);
                            Assert.assertEquals(ending, 2, ff.columnReads.get());
                            if (isReadOn) {
                                // the read of the third window waits in the queue: it runs once the worker is let go of,
                                // with no poll
                                ff.countColumnReads(1);
                                ff.release();
                                ff.awaitColumnReads(1);
                            } else if (ending.equals("cancelled")) {
                                breaker.cancel();
                                ResultBatch.Status status;
                                do {
                                    result.skip(result.remaining());
                                    status = result.poll();
                                } while (status == ResultBatch.Status.READY);
                                Assert.assertEquals(ResultBatch.Status.FAILED, status);
                                Assert.assertTrue(result.getFailure() instanceof CairoException e && e.isCancellation());
                            }
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the close takes the read of the third window back from the queue rather than wait for it
                        cursor.close();
                        Assert.assertEquals(ending, !isReadOn, ff.isHeld());
                    } finally {
                        ff.release();
                        TaskWait.enter(previous);
                        cancellable.setQueryEngine(previousEngine);
                        breaker.reset();
                    }
                    ff.awaitReleased();
                    // the third window read once, where the query read on, and not at all where it ended
                    Assert.assertEquals(ending, isReadOn ? 1 : 2, ff.columnReads.get());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    assertMatchesMappedAndExpected(compiler, cancellable, "SELECT count(), sum(x) FROM waited", "count\tsum\n60000\t1800030000\n");
                }
            } finally {
                engine.getBatchTestHooks().setReadAheadObserver(null);
            }
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testCloseOrCancelWhileLateReadIsInFlightReleasesEverything() throws Exception {
        // the scan reads x for the rows the filter keeps alone, in the payload window that the facade holds
        final HeldRead ff = new HeldRead("waited~", "x.d");
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x, (x % 10)::INT k FROM long_sequence(10_000))", context);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 4).with(context.getSecurityContext(), null, null, -1, breaker)) {
                for (boolean isCancelled : new boolean[]{false, true}) {
                    ff.hold();
                    final QueryEngine previousEngine = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    final ReleasedWindows released = new ReleasedWindows(engine);
                    try (RecordCursorFactory factory = compiler.compile("SELECT sum(x) FROM waited WHERE k = 3", cancellable).getRecordCursorFactory()) {
                        final RecordCursor cursor = factory.getCursor(cancellable);
                        final MemoryTracker tracker = cancellable.getMemoryTracker();
                        try {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            ff.awaitEntered();
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            if (isCancelled) {
                                // the cancellation wakes the driver that waits for its payload window
                                breaker.cancel();
                                ResultBatch.Status status;
                                do {
                                    status = result.poll();
                                } while (status == ResultBatch.Status.PENDING);
                                Assert.assertEquals(ResultBatch.Status.FAILED, status);
                                Assert.assertTrue(result.getFailure() instanceof CairoException e && e.isCancellation());
                            }
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the read still fills the payload window, which it frees as it completes, after the close
                        closeWhileReadIsHeld(cursor, ff, released, tracker);
                    } finally {
                        released.close();
                        ff.release();
                        TaskWait.enter(previous);
                        cancellable.setQueryEngine(previousEngine);
                        breaker.reset();
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(0, engine.getTimerShards().size());
                    final StringSink sink = new StringSink();
                    final QueryEngine previousEngine2 = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, cancellable, "SELECT sum(x) FROM waited WHERE k = 3", sink);
                    } finally {
                        cancellable.setQueryEngine(previousEngine2);
                    }
                    // x = 10 * i + 3 for i in [0, 1_000)
                    TestUtils.assertEquals("sum\n4998000\n", sink);
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testCloseOrCancelWhileOpenIsHeldReleasesEverything() throws Exception {
        final FileHolds ff = new FileHolds();
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x, x::VARCHAR v FROM long_sequence(10_000))", context);
            // the open of the aux file of v follows those of the files of x and of the data of v
            assertCloseOrCancelWhileTaskIsHeld(engine, compiler, context, ff, "SELECT sum(x), max(v) FROM waited",
                    "sum\tmax\n50005000\t9999\n", () -> ff.holdOpen("waited~", "", "v.i"));
            // the open of a Parquet file follows the read of its metadata
            createParquetTable(engine, context);
            assertCloseOrCancelWhileTaskIsHeld(engine, compiler, context, ff, "SELECT sum(x), count(v) FROM p",
                    "sum\tcount\n72006000\t10910\n", () -> ff.holdOpen("p~", "1970-01-01", "data.parquet"));
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testCloseOrCancelWhileReadAheadIsHeldReleasesEverything() throws Exception {
        // the read of the window the driver reads ahead, while the consumer reads the batches of the first
        final HeldRead ff = new HeldRead("waited~", "x.d", 1);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            // a first window and the rest of the rows ahead
            engine.execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(20_000))", context);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 4).with(context.getSecurityContext(), null, null, -1, breaker)) {
                // one morsel
                cancellable.changePageFrameSizes(1_000_000, 1_000_000);
                for (boolean isCancelled : new boolean[]{false, true}) {
                    ff.hold();
                    final QueryEngine previousEngine = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    final ReleasedWindows released = new ReleasedWindows(engine);
                    try (RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", cancellable).getRecordCursorFactory()) {
                        final RecordCursor cursor = factory.getCursor(cancellable);
                        final MemoryTracker tracker = cancellable.getMemoryTracker();
                        try {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            ResultBatch.Status status;
                            while ((status = result.poll()) == ResultBatch.Status.PENDING) {
                                Os.pause();
                            }
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            Assert.assertEquals(1, result.nextRow().getLong(0));
                            ff.awaitEntered();
                            if (isCancelled) {
                                // the consumer reads the rows of the first window, then fails as it waits for the next
                                breaker.cancel();
                                do {
                                    result.skip(result.remaining());
                                    status = result.poll();
                                } while (status != ResultBatch.Status.FAILED && status != ResultBatch.Status.END);
                                Assert.assertEquals(ResultBatch.Status.FAILED, status);
                                Assert.assertTrue(result.getFailure() instanceof CairoException e && e.isCancellation());
                            }
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the pool still reads into the window ahead, which the read frees as it completes
                        closeWhileReadIsHeld(cursor, ff, released, tracker);
                    } finally {
                        released.close();
                        ff.release();
                        TaskWait.enter(previous);
                        cancellable.setQueryEngine(previousEngine);
                        breaker.reset();
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    final StringSink sink = new StringSink();
                    final QueryEngine previousEngine2 = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, cancellable, "SELECT sum(x) FROM waited", sink);
                    } finally {
                        cancellable.setQueryEngine(previousEngine2);
                    }
                    TestUtils.assertEquals("sum\n200010000\n", sink);
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testCloseOrCancelWhileReadBackOfParquetIsInFlightReleasesEverything() throws Exception {
        // the scan reads r and x, which lie at the start of the file, and the values of v that the sort keeps lie past them
        assertCloseOrCancelWhileReadIsInFlight(new HeldRead("waited~", "data.parquet", 8_192), "SELECT x, v FROM waited ORDER BY r LIMIT 50");
    }

    @Test
    public void testCloseOrCancelWhileReadIsInFlightReleasesEverything() throws Exception {
        assertCloseOrCancelWhileReadIsInFlight(new HeldRead("waited~", "x.d"), "SELECT sum(x) FROM waited");
    }

    @Test
    public void testCloseOrCancelWhileReadOfParquetIsInFlightReleasesEverything() throws Exception {
        assertCloseOrCancelWhileReadIsInFlight(new HeldRead("waited~", "data.parquet"), "SELECT sum(x) FROM waited");
    }

    @Test
    public void testCloseOrCancelWhileSearchIsHeldReleasesEverything() throws Exception {
        final FileHolds ff = new FileHolds();
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY",
                    context);
            assertCloseOrCancelWhileTaskIsHeld(engine, compiler, context, ff, "SELECT sum(x) FROM waited WHERE ts > '1970-01-01T00:10'",
                    "sum\n49824700\n", () -> ff.holdRead("waited~", "", "ts.d"));
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testClosedEngineStartsNoReadThreads() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isStarted : new boolean[]{false, true}) {
                final CairoEngine closed = newEngine(configuration);
                if (isStarted) {
                    Assert.assertEquals(2, closed.getFileReadPool().getWorkerCount());
                }
                closed.close();
                // the reads of a closed engine run on the calling thread, as nothing would stop its threads
                Assert.assertEquals(0, closed.getFileReadPool().getWorkerCount());
            }
        });
    }

    @Test
    public void testClosedQueryKeepsItsTrackerUntilTheHeldReadReturns() throws Exception {
        // the read of the window the driver reads ahead, while the owner reads the rows of the first
        final HeldRead ff = new HeldRead("waited~", "x.d", 1);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(20_000))", context);
            // one morsel
            context.changePageFrameSizes(1_000_000, 1_000_000);
            final PerQueryMemoryTrackerProvider provider = (PerQueryMemoryTrackerProvider) engine.getMemoryTrackerProvider();
            ff.hold();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final ReleasedWindows released = new ReleasedWindows(engine);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", context).getRecordCursorFactory()) {
                final RecordCursor cursor = factory.getCursor(context);
                final MemoryTracker tracker = context.getMemoryTracker();
                try {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    ff.awaitEntered();
                } catch (Throwable th) {
                    ff.release();
                    Misc.free(cursor);
                    throw th;
                }
                final int pooled = provider.getPooledCount();
                cursor.close();
                // the owner of the tracker closed it as the query ended, but the read of the window ahead keeps it from
                // the provider, charged with the window, so that no later query takes it over
                Assert.assertTrue(released.isInFlight());
                Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() >= ff.heldSize);
                Assert.assertEquals(pooled, provider.getPooledCount());
                ff.release();
                released.awaitSettled();
                // the read freed the window against the tracker, then let go of it, which returned to the provider empty
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(pooled + 1, provider.getPooledCount());
            } finally {
                released.close();
                ff.release();
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testColumnTopsMatchMapped() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t SELECT (x * 3_600_000_000)::TIMESTAMP, x::INT FROM long_sequence(60)", context);
            // the new columns start in the middle of the second day and are absent from the first
            engine.execute("ALTER TABLE t ADD COLUMN v VARCHAR", context);
            engine.execute("ALTER TABLE t ADD COLUMN l LONG", context);
            engine.execute("INSERT INTO t SELECT (216_000_000_000 + x * 3_600_000_000)::TIMESTAMP, x::INT, 'value ' || x, x FROM long_sequence(40)", context);
            final StringSink expectedAll = new StringSink();
            expectedAll.put("ts\ta\tv\tl\n");
            for (int r = 1; r <= 100; r++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedAll, r * 3_600_000_000L);
                if (r <= 60) {
                    expectedAll.put('\t').put(r).put("\t\tnull\n");
                } else {
                    final int y = r - 60;
                    expectedAll.put('\t').put(y).put("\tvalue ").put(y).put('\t').put(y).put('\n');
                }
            }
            final StringSink expectedDesc = new StringSink();
            expectedDesc.put("ts\ta\tv\tl\n");
            for (int r = 100; r >= 1; r--) {
                MicrosFormatUtils.appendDateTimeUSec(expectedDesc, r * 3_600_000_000L);
                if (r <= 60) {
                    expectedDesc.put('\t').put(r).put("\t\tnull\n");
                } else {
                    final int y = r - 60;
                    expectedDesc.put('\t').put(y).put("\tvalue ").put(y).put('\t').put(y).put('\n');
                }
            }
            final StringSink expectedFiltered = new StringSink();
            expectedFiltered.put("v\tl\ta\n");
            for (int x = 1; x <= 60; x++) {
                expectedFiltered.put("\tnull\t").put(x).put('\n');
            }
            for (int y = 3; y <= 40; y += 3) {
                expectedFiltered.put("value ").put(y).put('\t').put(y).put('\t').put(y).put('\n');
            }
            final StringSink expectedLimit = new StringSink();
            expectedLimit.put("ts\ta\tv\tl\n");
            for (int r = 56; r <= 70; r++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedLimit, r * 3_600_000_000L);
                if (r <= 60) {
                    expectedLimit.put('\t').put(r).put("\t\tnull\n");
                } else {
                    final int y = r - 60;
                    expectedLimit.put('\t').put(y).put("\tvalue ").put(y).put('\t').put(y).put('\n');
                }
            }
            overPartitionFormats(engine, compiler, context, "t", () -> {
                assertMatchesMappedAndExpected(compiler, context, "SELECT * FROM t", expectedAll);
                assertMatchesMappedAndExpected(compiler, context, "SELECT * FROM t ORDER BY ts DESC", expectedDesc);
                assertMatchesMappedAndExpected(compiler, context, "SELECT v, l, a FROM t WHERE l IS NULL OR l % 3 = 0", expectedFiltered);
                assertMatchesMappedAndExpected(compiler, context, "SELECT * FROM t LIMIT 55, 70", expectedLimit);
            });
        });
    }

    @Test
    public void testCompositePartitionCarriedBlocksMatchMapped() throws Exception {
        // a limit that keeps each window of the one driver to a batch or two, whose boundaries the pieces leave inside
        // blocks
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, by BYTE, i INT, l LONG, v VARCHAR, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t SELECT (x * 7_000_000 + 3)::TIMESTAMP, x::BYTE, x::INT, x,
                    CASE WHEN x % 7 = 0 THEN NULL WHEN x % 3 = 0 THEN 'v' || x ELSE rpad('value ' || x, 11 + (x % 29)::INT, '.') END,
                    CASE WHEN x % 5 = 0 THEN NULL ELSE rpad('s' || x, 1 + (x % 13)::INT, '-') END
                    FROM long_sequence(20_001)
                    """);
            drainWalQueue();
            // rows between those of the first day leave it a partition of several pieces
            execute("""
                    INSERT INTO t SELECT (20_000_000_001 + x * 5_000_000)::TIMESTAMP, 7::BYTE, -x::INT, -x, 'between ' || x, rpad('between', 9, '=')
                    FROM long_sequence(5_003)
                    """);
            drainWalQueue();
            final StringSink partitions = new StringSink();
            printSql("SELECT name, deadRows > 0 composite FROM table_partitions('t')", partitions);
            TestUtils.assertEquals("""
                    name\tcomposite
                    1970-01-01\ttrue
                    1970-01-02\tfalse
                    """, partitions);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT * FROM t",
                        "SELECT * FROM t ORDER BY ts DESC",
                        "SELECT * FROM t WHERE ts IN '1970-01-01T05:33;9h'",
                        "SELECT * FROM t WHERE ts IN '1970-01-01T05:33;9h' ORDER BY ts DESC",
                        "SELECT * FROM t LIMIT 1_001, 21_000",
                        "SELECT * FROM t ORDER BY ts DESC LIMIT 3, 22_000"
                }) {
                    assertMatchesMapped(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testCompositePartitionMatchesMapped() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t SELECT timestamp_sequence('2024-01-01', 1_800_000_000L), x,
                    CASE WHEN x % 3 = 0 THEN NULL ELSE 'v' || x || '-padding-to-leave-the-aux-entry' END
                    FROM long_sequence(150)""");
            drainWalQueue();
            // rows between those of the second day leave it a partition of several pieces
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-02T00:15', 1_800_000_000L), -x, 'o' || x FROM long_sequence(5)");
            drainWalQueue();
            final StringSink partitions = new StringSink();
            printSql("SELECT name, deadRows > 0 composite FROM table_partitions('t')", partitions);
            TestUtils.assertEquals("""
                    name\tcomposite
                    2024-01-01\tfalse
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """, partitions);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t");
                assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t ORDER BY ts DESC");
                assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t WHERE ts IN '2024-01-02'");
                assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t WHERE ts BETWEEN '2024-01-02T01:00' AND '2024-01-02T03:00' ORDER BY ts DESC");
                // intervals whose search probes the rows of the later pieces
                assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t WHERE ts BETWEEN '2024-01-02T18:00' AND '2024-01-02T23:00'");
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT a FROM t WHERE ts > '2024-01-02T12:00' LIMIT 3", "a\n74\n75\n76\n");
            }
        });
    }

    @Test
    public void testCompositePartitionOfParallelScanMatchesMapped() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, i INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::INT,
                    CASE WHEN x % 3 = 0 THEN NULL ELSE rpad('value ' || x, 11 + (x % 29)::INT, '.') END
                    FROM long_sequence(120_000)
                    """);
            drainWalQueue();
            // rows between those of the first day leave it a partition of several pieces
            execute("INSERT INTO t SELECT (20_000_000_001 + x * 3_000_000)::TIMESTAMP, -x::INT, 'between ' || x FROM long_sequence(9_001)");
            drainWalQueue();
            final StringSink partitions = new StringSink();
            printSql("SELECT name, deadRows > 0 composite FROM table_partitions('t')", partitions);
            TestUtils.assertEquals("""
                    name\tcomposite
                    1970-01-01\ttrue
                    1970-01-02\tfalse
                    """, partitions);
            final TestWorkerPool pool = newPool();
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                // the page frames of the test split the composite partition among the 4 workers, whose drivers read its
                // pieces at once
                for (String sql : new String[]{
                        "SELECT * FROM t",
                        "SELECT * FROM t ORDER BY ts DESC",
                        "SELECT * FROM t WHERE ts IN '1970-01-01T05:33;9h'",
                        "SELECT i, v FROM t WHERE ts IN '1970-01-01T05:33;9h' ORDER BY ts DESC"
                }) {
                    final PlanAnalysis evidence = readEvidence(compiler, context, sql);
                    Assert.assertTrue(sql + ": drivers " + evidence.getMetric(PlanAnalysis.Metric.DRIVERS), evidence.getMetric(PlanAnalysis.Metric.DRIVERS) > 1);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testConsumerWithoutTaskWaitWaitsForOpenOrSearch() throws Exception {
        // a limit under which a LIMIT that keeps more rows than a tail would hold counts the filtered rows first, on the
        // consumer, which has no task-wait sink: it waits for its drivers, which wait for the open of the files or the
        // search with saved state as a thread of the read pool runs it
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
        final FileHolds ff = new FileHolds();
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the open of the files of the scan, whose first is that of x, and that of the designated timestamp, which the
            // search of the interval opens
            final String[][] shapes = {
                    {"SELECT x FROM waited WHERE x % 3 <> 0 LIMIT -5_000", "x.d"},
                    {"SELECT x FROM waited WHERE ts > '1970-01-01T00:10' AND x % 3 <> 0 LIMIT -5_000", "ts.d"}
            };
            for (int s = 0; s < shapes.length; s++) {
                final String[] shape = shapes[s];
                final StringSink expected = new StringSink();
                printMapped(shape[0], expected);
                final StringSink javaExpected = new StringSink();
                javaExpected.put("x\n");
                final IntList kept = new IntList(6_667);
                for (int x = s == 0 ? 1 : 601; x <= 10_000; x++) {
                    if (x % 3 != 0) {
                        kept.add(x);
                    }
                }
                for (int i = kept.size() - 5_000; i < kept.size(); i++) {
                    javaExpected.put(kept.getQuick(i)).put('\n');
                }
                TestUtils.assertEquals(shape[0], javaExpected, expected);
                final FileHold open = ff.holdOpen("waited~", "", shape[1]);
                final StringSink actual = new StringSink();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread consumer = new Thread(() -> {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        printSql(shape[0], actual);
                    } catch (Throwable th) {
                        failure.set(th);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                        Path.clearThreadLocals();
                    }
                }, "consumer");
                consumer.start();
                try {
                    open.awaitEntered();
                    TestUtils.assertContains(open.threadName, FileReadPool.WORKER_NAME_PREFIX);
                } finally {
                    open.release();
                    TestUtils.joinThreads(consumer);
                }
                Assert.assertNull(shape[0], failure.get());
                TestUtils.assertEquals(shape[0], expected, actual);
                Assert.assertEquals(shape[0], 0, engine.getBusyReaderCount());
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testConsumersMatchMapped() throws Exception {
        runParallel((engine, compiler, context) -> {
            createWideTable(engine, context, 20_000);
            final String expectedUnion = "a\n1\n2\n3\n4\n5\n6\n7\n8\n9\n19991\n19992\n19993\n19994\n19995\n19996\n19997\n19998\n19999\n20000\n";
            overPartitionFormats(engine, compiler, context, "t", () -> {
                assertMatchesMapped(compiler, context, "SELECT a, v FROM t ORDER BY v, a");
                assertMatchesMapped(compiler, context, "SELECT k, count(), sum(a), max(v) FROM t GROUP BY k ORDER BY k");
                assertMatchesMapped(compiler, context, "SELECT ts, a, sum(a) OVER (PARTITION BY k ORDER BY ts) s FROM t ORDER BY ts LIMIT 50");
                assertMatchesMapped(compiler, context, "SELECT t.a, u.v FROM t JOIN (SELECT a, v FROM t WHERE a % 100 = 0) u ON t.a = u.a ORDER BY t.a",
                        ScanRead.EXPLICIT_BUILD);
                assertMatchesMappedAndExpected(compiler, context, "SELECT a FROM t WHERE a < 10 UNION ALL SELECT a FROM t WHERE a > 19_990", expectedUnion);
            });
        });
    }

    @Test
    public void testCountSuspendsAtItsPayloadWindow() throws Exception {
        // the scan reads x for the rows the filter keeps alone, in the payload window that the facade holds
        final HeldRead ff = new HeldRead("waited~", "x.d");
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE waited AS (SELECT x, (x % 10)::INT k FROM long_sequence(10_000))");
            // under a memory limit, the limit counts the rows of the scan through the segment's delivery, whose driver
            // runs under its task wait: it suspends at the payload window, the one of selected rows, and the read that
            // completes wakes it. The cast that may fail keeps the limit from reading the tail
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 << 20);
            ff.hold();
            final AtomicBoolean isEntered = new AtomicBoolean();
            final Thread releaser = new Thread(() -> {
                try {
                    ff.awaitEntered();
                    isEntered.set(true);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    ff.release();
                }
            });
            releaser.start();
            try {
                // x = 10 * i + 3 for i in [0, 1_000)
                assertBatchReturns("SELECT x FROM waited WHERE k::DECIMAL(3, 0) = 3 LIMIT -3", "x\n9973\n9983\n9993\n");
            } finally {
                ff.release();
                releaser.join();
            }
            Assert.assertTrue(isEntered.get());
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testCountedReadDecidesItsLateWindowsAfresh() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x * 1_000_000)::TIMESTAMP ts, x::INT k, x l, rnd_long256() u FROM long_sequence(4_096)) TIMESTAMP(ts) "
                    + "PARTITION BY DAY");
            // a LIMIT from the end of more rows than the memory limit is sure to hold counts the rows the filter keeps,
            // then reads them again: one driver reads the morsel in a window past the page
            // cache, of 16 blocks of k, and in a window of a batch and one of the rest through it, as the count does,
            // then in one window the measured rows fit
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 << 20);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // half the rows, whose payload takes the whole of each window: the count reads its first window late, and
                // plans its second as the first begins, before the filter sampled the first, so it reads that late too;
                // the read forgets the payload fraction the count learned and begins again as an execution does, its
                // window late, where a read that kept the fraction would read it at once
                final String sql = "SELECT k, l, u FROM t WHERE (k % 2)::DECIMAL(3, 0) = 0 LIMIT -1_500";
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, sql);
                Assert.assertEquals(isDirect ? 2 : 3, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(isDirect ? 2 : 3, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                // and the rows of a row group are read again after their count
                execute("INSERT INTO t (ts, k) VALUES ('1970-01-02', 1)");
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                assertMatchesMapped(compiler, sqlExecutionContext, sql);
            }
        });
    }

    @Test
    public void testDriverWaitsWithSavedStateWhileReadIsInFlight() throws Exception {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicReference<String> blockedThread = new AtomicReference<>();
        final Set<Long> columnFds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (columnFds.contains(fd) && release.getCount() > 0) {
                    blockedThread.compareAndSet(null, Thread.currentThread().getName());
                    entered.countDown();
                    awaitQuietly(release);
                }
                return super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "waited~") && Utf8s.endsWithAscii(name, "x.d")) {
                    columnFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(10_000))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                // the read blocks a thread of the read pool, while the driver returns its worker with saved state
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                TestUtils.assertContains(blockedThread.get(), "questdb-file-read-");
                release.countDown();
                long x = 0;
                ResultBatch.Status status;
                while ((status = result.poll()) != ResultBatch.Status.END) {
                    if (status == ResultBatch.Status.READY) {
                        while (result.remaining() > 0) {
                            Assert.assertEquals(++x, result.nextRow().getLong(0));
                        }
                    }
                }
                Assert.assertEquals(10_000, x);
            } finally {
                release.countDown();
                TaskWait.enter(previous);
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testEveryAllocationFailureReleasesItsWindows() throws Exception {
        // one read worker, which a read of no file holds while each poll runs: the reads a poll starts wait in the queue
        // until it returns, so an allocation that fails in a poll fails while the reads started before it are in flight
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 1);
        final WorkerHold ff = new WorkerHold();
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            // two days of fixed and variable-size columns, whose values of 8 KiB from row 10_000 on take more than a
            // small window budget holds: the windows of a morsel read ahead, read the data of their values once the aux
            // entries tell its range, and hold the rows of wide values that fit the budget
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, CASE WHEN x <= 10_000 THEN 'v' || x ELSE rpad(x::VARCHAR, 8_192, 'v') END::VARCHAR v,
                            CASE WHEN x % 3 = 0 THEN NULL ELSE 's' || x END s, timestamp_sequence(0, 10_000_000) ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // and rows of a Parquet partition, whose timestamps the interval searches, and which the sort reads back
            createParquetTable(engine, sqlExecutionContext);
            final String[] queries = {
                    "SELECT x, v, s FROM t",
                    "SELECT x, length(v) n, s FROM t WHERE x % 7 = 4",
                    "SELECT x, v, s FROM p WHERE ts > '1970-01-01T18:10' AND ts < '1970-01-02' AND i % 7 = 4",
                    "SELECT x, v, s FROM p WHERE ts < '1970-01-01T01' ORDER BY i, x"
            };
            for (String sql : queries) {
                assertExplainContains(sql, expectedReadDetail());
                final StringSink expected = new StringSink();
                printMapped(sql, expected);
                final StringSink actual = new StringSink();
                // a run that fails leaves behind the memory that a run that completes leaves
                Assert.assertNull(pollRowsWhileReadsWait(sql, ff, 0, actual));
                TestUtils.assertEquals(sql, expected, actual);
                final long readerBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                // each run raises the limit by the allocation that failed the run before, so that each allocation of the
                // query fails once
                long limit = 1;
                int windowFailures = 0;
                while (true) {
                    final CairoException failure = pollRowsWhileReadsWait(sql, ff, limit, actual);
                    if (failure == null) {
                        TestUtils.assertEquals(sql + " limit " + limit, expected, actual);
                        break;
                    }
                    final Matcher refused = LIMIT_EXCEEDED.matcher(failure.getFlyweightMessage());
                    Assert.assertTrue(sql + ": " + failure.getFlyweightMessage(), failure.isOutOfMemory() && refused.find());
                    Assert.assertEquals(sql, readerBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                    if (Integer.parseInt(refused.group(3)) == MemoryTag.NATIVE_TABLE_READER) {
                        windowFailures++;
                    }
                    final long next = Long.parseLong(refused.group(1)) + Long.parseLong(refused.group(2));
                    Assert.assertTrue(sql + " limit " + limit + ": " + failure.getFlyweightMessage(), next > limit);
                    limit = next;
                }
                // the buffers of the windows failed in their turn, of the first window and of those read ahead, for the
                // entries and for the data of their values, so the sweep reached the allocations of the scan
                Assert.assertTrue(sql + " window failures " + windowFailures, windowFailures > 3);
            }
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testExplainShowsTheColumnsReadAfterTheFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, k INT, l LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('k1', 1, 10, 'a', '1970-01-01T01'), ('k2', 2, 20, 'b', '1970-01-02T01'), ('k1', 3, 30, 'c', '1970-01-03T01')");
            final String sql = "SELECT k, l, v FROM t WHERE k > 1";
            // the scan reads k of every row, and l and v of the rows the filter keeps
            assertExplain(sql, """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Table Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - filter: k > 1
                          %s
                          read after filter: l, v
                    """.formatted(expectedReadDetail()));
            // the filter reads every column the scan reads
            assertExplainLacks("SELECT k FROM t WHERE k > 1", "read after filter");
            // the only driver loads the value of the sub-query itself, so its predicate waits for no other driver's load
            final String scalar = "SELECT k, l FROM t WHERE k > (SELECT min(k) FROM t)";
            assertExplainContains(scalar, "read after filter: l");
            assertBatchReturns(scalar, """
                    k\tl
                    2\t20
                    3\t30
                    """);
            // an index read maps the index and the frames of the rows it selects
            assertExplainLacks("SELECT k, l FROM t WHERE s = 'k1' AND k > 0", "read after filter");
            // the sort reads the table rows of the descending scan, which then reads the frames
            final String sorted = "SELECT * FROM (SELECT k, l, v, ts FROM t WHERE k > 1 ORDER BY ts DESC LIMIT 2) ORDER BY l";
            assertExplainContains(sorted, "filter: k > 1");
            assertExplainLacks(sorted, expectedReadDetail());
            assertExplainLacks(sorted, "read after filter");
            // late reads disabled
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "false");
            assertExplainContains(sql, expectedReadDetail());
            assertExplainLacks(sql, "read after filter");
        });
    }

    @Test
    public void testExplainShowsTheScansThatReadExplicitly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, a LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('k1', 1, '1970-01-01T01'), ('k2', 2, '1970-01-02T01'), ('k1', 3, '1970-01-03T01')");
            assertExplain("SELECT a FROM t", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |  0 | Table Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - %s
                    """.formatted(expectedReadDetail()));
            assertExplain("SELECT * FROM t WHERE ts IN '1970-01-02'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in [1970-01-02, 1970-01-03)
                          %s
                    
                    Note
                      - output ordered by ts
                    """.formatted(expectedReadDetail()));
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", 86_400_000_000L);
            // runtime values bound the intervals the plan's first execution extracts as the plan is described
            assertExplainContains("SELECT a FROM t WHERE ts >= :lo", expectedReadDetail());
            assertExplainContains("SELECT a FROM t WHERE ts < now()", expectedReadDetail());
            // an index read maps the index and the frames of the rows it selects
            assertExplainLacks("SELECT a FROM t WHERE s = 'k1'", expectedReadDetail());
            // the Parquet export reads the frames of the plan's scan; its request stays for the export's next compile
            sqlExecutionContext.setPageFrameRead(true);
            try {
                assertExplainLacks("SELECT a FROM t", expectedReadDetail());
                Assert.assertTrue(sqlExecutionContext.isPageFrameRead());
            } finally {
                sqlExecutionContext.setPageFrameRead(false);
            }
            assertExplainContains("SELECT a FROM t", expectedReadDetail());
        });
    }

    @Test
    public void testFactoryReuseSeesNewRowsAndTruncate() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("INSERT INTO t SELECT (x * 600_000_000)::TIMESTAMP, 'first ' || x FROM long_sequence(20)", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT count(), max(v) FROM t", context).getRecordCursorFactory()) {
                assertFactory(factory, context, "count\tmax\n20\tfirst 9\n");
                engine.execute("INSERT INTO t SELECT (12_000_000_000 + x * 600_000_000)::TIMESTAMP, 'second ' || x FROM long_sequence(5)", context);
                assertFactory(factory, context, "count\tmax\n25\tsecond 5\n");
                engine.execute("TRUNCATE TABLE t", context);
                assertFactory(factory, context, "count\tmax\n0\t\n");
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFailedOpenOrSearchSurfacesItsErrorWithAndWithoutReadWorkers() throws Exception {
        final int injectedErrno = 77;
        // the file whose open fails, or whose first read does
        final AtomicReference<String> failingOpen = new AtomicReference<>();
        final AtomicReference<String> failingRead = new AtomicReference<>();
        final AtomicReference<String> failedPath = new AtomicReference<>();
        final AtomicReference<String> failedThread = new AtomicReference<>();
        final Set<Long> failingFds = ConcurrentHashMap.newKeySet();
        // whether the failing read returns half of what it read rather than fail
        final AtomicBoolean isShortRead = new AtomicBoolean();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public int errno() {
                return failedThread.get() != null ? injectedErrno : super.errno();
            }

            @Override
            public long openRODirect(LPSZ name) {
                return isFailing(name) ? -1 : super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return isFailing(name) ? -1 : super.openRONoCache(name);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (failingFds.remove(fd)) {
                    failedThread.set(Thread.currentThread().getName());
                    return isShortRead.get() ? super.read(fd, buf, size, offset) / 2 : -1;
                }
                return super.read(fd, buf, size, offset);
            }

            private boolean isFailing(LPSZ name) {
                if (isFile(name, failingOpen.get()) && failingOpen.getAndSet(null) != null) {
                    failedPath.set(Utf8s.stringFromUtf8Bytes(name));
                    failedThread.set(Thread.currentThread().getName());
                    return true;
                }
                return false;
            }

            private boolean isFile(LPSZ name, @Nullable String file) {
                return file != null && Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, Files.SEPARATOR + file);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (isFile(name, failingRead.get()) && failingRead.getAndSet(null) != null) {
                    failingFds.add(fd);
                }
                return fd;
            }
        };
        for (int workerCount : new int[]{0, 2}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workerCount);
            assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
                Assert.assertEquals(workerCount, engine.getFileReadPool().getWorkerCount());
                // Match setUp(): bypass the small-scan 1T inline fast path so workerCount > 0 exercises pool workers.
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("CREATE TABLE failing (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO failing SELECT (x * 60_000_000)::TIMESTAMP, x, 'value ' || x FROM long_sequence(1_000)", context);
                // the open of the aux file of v, which follows the opens of a and of the data of v, the open of the
                // designated timestamp that the search of the interval reads, and the search, whose first probe, of row
                // 500, reads the first block of the designated timestamp, which fails or returns half of it
                final String[][] shapes = {
                        {"v.i", null, "SELECT sum(a), max(v) FROM failing", "sum\tmax\n500500\tvalue 999\n", "-1"},
                        {"ts.d", null, "SELECT sum(a), max(v) FROM failing WHERE ts > '1970-01-01T00:10'", "sum\tmax\n500445\tvalue 999\n", "-1"},
                        {null, "ts.d", "SELECT sum(a), max(v) FROM failing WHERE ts > '1970-01-01T00:10'", "sum\tmax\n500445\tvalue 999\n", "-1"},
                        {null, "ts.d", "SELECT sum(a), max(v) FROM failing WHERE ts > '1970-01-01T00:10'", "sum\tmax\n500445\tvalue 999\n", "2048"}
                };
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (String[] shape : shapes) {
                        failedPath.set(null);
                        failedThread.set(null);
                        failingOpen.set(shape[0]);
                        failingRead.set(shape[1]);
                        isShortRead.set(!"-1".equals(shape[4]));
                        try {
                            TestUtils.printSql(compiler, context, shape[2], new StringSink());
                            Assert.fail(shape[2]);
                        } catch (CairoException e) {
                            final String expected = shape[0] != null
                                    ? "could not open column file [path=" + failedPath.get() + ']'
                                    : "could not read designated timestamp [table=failing, partitionIndex=0, offset=0, size=4096, read=" + shape[4] + ']';
                            TestUtils.assertEquals(shape[2], expected, e.getFlyweightMessage());
                            // a short read has no errno
                            Assert.assertEquals(shape[2], isShortRead.get() ? 0 : injectedErrno, e.getErrno());
                        }
                        // the threads of the read pool open and search, or the driver without them
                        Assert.assertEquals(shape[2] + ": " + failedThread.get(), workerCount > 0,
                                failedThread.get().startsWith(FileReadPool.WORKER_NAME_PREFIX));
                        failedThread.set(null);
                        Assert.assertEquals(shape[2], 0, engine.getBusyReaderCount());
                        final StringSink sink = new StringSink();
                        TestUtils.printSql(compiler, context, shape[2], sink);
                        TestUtils.assertEquals(shape[2], shape[3], sink);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                engine.execute("DROP TABLE failing", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testFilesOfAQueryEndedWithAReadInFlightCloseOnceTheReadPoolIsIdle() throws Exception {
        final HeldRead ff = new HeldRead("held~", "x.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE held AS (SELECT x FROM long_sequence(10_000))");
            // one driver, which the consumer's thread runs in its polls
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
            ) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                final TaskWait.Sink previous = TaskWait.enter(wait -> {
                });
                final ReleasedWindows released = new ReleasedWindows(engine);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM held", context).getRecordCursorFactory()) {
                    // the files open before the query, as the fault oracle of the query fuzzer counts them
                    engine.releaseInactive();
                    final long openFiles = Files.getOpenFileCount();
                    ff.hold();
                    final RecordCursor cursor = factory.getCursor(context);
                    try {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        // the driver waits for the open of the partition and then for the read of its first window,
                        // which the pool holds
                        while (ff.entered.getCount() > 0) {
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            Os.pause();
                        }
                    } finally {
                        // the query ends with the read in flight, which the window, and the files of its partition, are
                        // handed to
                        cursor.close();
                    }
                    // what the fault oracle counted as leaked files, while the pool still runs the read
                    engine.releaseInactive();
                    Assert.assertTrue(released.isInFlight());
                    Assert.assertTrue("open files " + Files.getOpenFileCount() + ", before " + openFiles, Files.getOpenFileCount() > openFiles);
                    Assert.assertFalse(engine.awaitFileReadPoolIdle(0));
                    // the read completes and closes the files as it settles, before the pool is idle
                    ff.release();
                    Assert.assertTrue(engine.awaitFileReadPoolIdle(TimeUnit.SECONDS.toMillis(60)));
                    Assert.assertFalse(released.isInFlight());
                    engine.releaseInactive();
                    Assert.assertEquals(openFiles, Files.getOpenFileCount());
                } finally {
                    released.close();
                    ff.release();
                    TaskWait.enter(previous);
                    context.setQueryEngine(previousEngine);
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testFilterOfAWindowReadsItsBatchesWholeUnderAMemoryLimit() throws Exception {
        // the filter collects the rows of a window for the scan, which reads their other columns then; the projection after
        // it reads a batch in parts, as it cannot tell how wide the VARCHAR is that it writes
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 40, 'v')::VARCHAR v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String sql = "SELECT x, v || 'w' w FROM t WHERE x % 7 = 4";
            assertExplainContains(sql, "read after filter: v");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, sql);
                Assert.assertTrue("sized read " + evidence.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS), evidence.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS) > 0);
            }
        });
    }

    @Test
    public void testFirstWindowOfFixedColumnsHoldsWholeBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, b BYTE, l LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::BYTE, x FROM long_sequence(10_000)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT ts, b, l FROM t");
                assertFixedWidthWindows(evidence, 10_000, Long.BYTES, Byte.BYTES, Long.BYTES);
            }
        });
    }

    @Test
    public void testFirstWindowOfFixedColumnsStaysWithinWindowBudget() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, b BYTE, a LONG256, c LONG256, d LONG256, e LONG256, f LONG256) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::BYTE, rnd_long256(), rnd_long256(), rnd_long256(), rnd_long256(), rnd_long256()
                    FROM long_sequence(60_000)
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT * FROM t");
                // the 60_000 rows of 169 bytes take more than half the window budget, so no window holds them all
                assertFixedWidthWindows(evidence, 60_000, Long.BYTES, Byte.BYTES, 32, 32, 32, 32, 32);
            }
        });
    }

    @Test
    public void testFirstWindowOfLoweredBatchesTakesABatch() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 << 20);
        final AtomicLong firstReadBytes = new AtomicLong(-1);
        final Set<Long> fds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (fds.contains(fd)) {
                    firstReadBytes.compareAndSet(-1, size);
                }
                return super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "t~") && Utf8s.endsWithAscii(name, "l.d")) {
                    fds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE t (ts TIMESTAMP, b BYTE, l LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::BYTE, x FROM long_sequence(10_000)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis plain = readEvidence(compiler, sqlExecutionContext, "SELECT ts, b, l FROM t");
                final long plainReadBytes = firstReadBytes.getAndSet(-1);
                Assert.assertTrue("first read " + plainReadBytes, plainReadBytes >= 2_048L * Long.BYTES);
                // under a memory limit, the projection reads the batches of the scan in parts, as it cannot tell how wide a
                // VARCHAR it writes: the scan reads its windows as it does without the projection
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT ts, b, l, l::VARCHAR s FROM t");
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
                Assert.assertTrue("sized read " + evidence.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS), evidence.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS) > 0);
                Assert.assertEquals(10_000L * (Long.BYTES + Byte.BYTES + Long.BYTES), evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
                Assert.assertEquals(plain.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(plainReadBytes, firstReadBytes.get());
            }
        });
    }

    @Test
    public void testHashBuildCancelledWhileItsReadIsHeldReleasesEverything() throws Exception {
        // a read of the scan whose rows the join builds is in flight as the query ends: closed by its consumer, which polls
        // under a task wait, or cancelled while the build waits for it in place, the query lets go of the window, which the
        // read frees as it completes, and of the files, and the table reads again
        final HeldRead ff = new HeldRead("hbheld~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE hbheld AS (SELECT x::INT id, rpad(x::VARCHAR, 2_000, 'v')::VARCHAR v FROM long_sequence(3_000))");
            execute("CREATE TABLE hpheld AS (SELECT x, (x % 3_000 + 1)::INT id FROM long_sequence(6_000))");
            final String sql = "SELECT hpheld.x, hbheld.v FROM hpheld JOIN hbheld ON hpheld.id = hbheld.id";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlCompiler compiler = engine.getSqlCompiler(); ReleasedWindows released = new ReleasedWindows(engine)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                for (boolean isPolled : new boolean[]{true, false}) {
                    breaker.reset();
                    ff.hold();
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        try {
                            if (isPolled) {
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                                }));
                                while (ff.entered.getCount() > 0) {
                                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                                }
                            } else {
                                final CountDownLatch cancelled = new CountDownLatch(1);
                                final Thread canceller = new Thread(() -> {
                                    try {
                                        ff.awaitEntered();
                                        breaker.cancel();
                                    } catch (Throwable th) {
                                        throw new AssertionError(th);
                                    } finally {
                                        cancelled.countDown();
                                    }
                                });
                                canceller.start();
                                try {
                                    countRows(cursor);
                                    Assert.fail("expected the cancellation");
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isInterruption());
                                } finally {
                                    Assert.assertTrue(cancelled.await(60, TimeUnit.SECONDS));
                                    canceller.join();
                                }
                            }
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        closeWhileReadIsHeld(cursor, ff, released, tracker);
                    } finally {
                        ff.release();
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                breaker.reset();
                assertMatchesMapped(compiler, sqlExecutionContext, sql);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testHashBuildOfWideValuesMatchesMapped() throws Exception {
        // the drivers of the build copy the values of variable size of hb, whose windows the scan reads others into: values
        // of every type of variable size, NULL and empty ones, 4-byte UTF-8 and a column added after the first rows, in the
        // rows inner, outer and residual joins match, and the build rows they leave unmatched, beside the probe rows they
        // NULL-extend, with and without a memory limit, of native partitions and of Parquet ones
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE hb AS (SELECT
                        x::INT id,
                        CASE WHEN x % 11 = 0 THEN NULL WHEN x % 11 = 1 THEN '' WHEN x % 11 = 2 THEN '😀' || x
                            ELSE rpad('v' || x, 200 + (x % 600)::INT, 'é') END v,
                        CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN '' ELSE 's' || x || rpad('', 40 + 2 * (x % 20)::INT, '𝄞') END::STRING s,
                        rnd_bin(64, 160, 4) b,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, x * 0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] END arr,
                        CASE WHEN x % 9 = 0 THEN NULL WHEN x % 9 = 1 THEN '' ELSE '😀' || (x % 100) END vn,
                        timestamp_sequence('2024-01-01', 60_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("ALTER TABLE hb ADD COLUMN late VARCHAR", context);
            engine.execute("""
                    INSERT INTO hb SELECT (12_000 + x)::INT, rpad('w' || x, 300, 'w'), rpad('s' || x, 50, 's'), rnd_bin(64, 96, 0),
                        ARRAY[-x::DOUBLE, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0], 'n' || (x % 10),
                        '2024-01-10'::TIMESTAMP + x * 60_000_000, CASE WHEN x % 4 = 0 THEN NULL ELSE rpad('late ' || x, 300, '!') END
                    FROM long_sequence(500)
                    """, context);
            // probe rows of most ids of hb once or twice, of ids past them, and NULL ids
            engine.execute("CREATE TABLE hp AS (SELECT x, CASE WHEN x % 97 = 0 THEN NULL ELSE (x * 7_919 % 14_000)::INT END id"
                    + " FROM long_sequence(20_000))", context);
            final String[] shapes = {
                    "SELECT hp.x, hb.id, hb.v, hb.s, hb.b, hb.arr, hb.vn, hb.late FROM hp JOIN hb ON hp.id = hb.id",
                    "SELECT hp.x, hb.id, hb.v, hb.vn, hb.late FROM hp LEFT JOIN hb ON hp.id = hb.id",
                    // a STRING, a BINARY and an array, without the widest column
                    "SELECT hp.x, hb.id, hb.s, hb.b, hb.arr, hb.vn FROM hp JOIN hb ON hp.id = hb.id",
                    "SELECT hp.x, hb.id, hb.v, hb.arr FROM hp RIGHT JOIN hb ON hp.id = hb.id",
                    // a build of the input that reports fewer rows, which the scan of each input binds
                    "SELECT hp.x, hb.id, hb.v, hb.s, hb.b FROM hp FULL JOIN hb ON hp.id = hb.id",
                    // ON residuals over the build's values
                    "SELECT hp.x, hb.id, hb.v FROM hp JOIN hb ON hp.id = hb.id AND length(hb.v) > 400",
                    "SELECT hp.x, hb.id, hb.v, hb.s FROM hp LEFT JOIN hb ON hp.id = hb.id AND hb.s <> ''",
                    // a filtered build, whose late payload windows map the rows it keeps
                    "SELECT hp.x, hb.id, hb.v FROM hp JOIN (hb WHERE id % 5 <> 0) hb ON hp.id = hb.id",
                    // two scans of one table, of which the execution builds the one that reports fewer rows
                    "SELECT a.id, a.s, b.v FROM hb a FULL JOIN hb b ON a.id = b.id",
                    // the narrow values alone
                    "SELECT hp.x, hb.id, hb.vn FROM hp JOIN hb ON hp.id = hb.id",
                    "SELECT hp.x, hb.id, hb.vn FROM hp FULL JOIN hb ON hp.id = hb.id"
            };
            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    engine.execute("ALTER TABLE hb CONVERT PARTITION TO PARQUET LIST '2024-01-02', '2024-01-04'", context);
                }
                for (String sql : shapes) {
                    for (long limit : new long[]{0, 128L << 20}) {
                        limitedEvidence(compiler, context, sql, limit, null, true);
                    }
                }
            }
        });
    }

    @Test
    public void testHashBuildPastTheMemoryLimitFails() throws Exception {
        // the build keeps the 12 MiB of the values of hr, so the query fails under a limit of 8 MiB, on one driver and on
        // four, lets go of all its memory and files, and returns its rows under a limit that holds them
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE hl AS (SELECT (x * 2_000)::INT id FROM long_sequence(4))", context);
            engine.execute("CREATE TABLE hr AS (SELECT x::INT id, rpad(x::VARCHAR, 2_048, 'z')::VARCHAR payload FROM long_sequence(6_000))", context);
            final String sql = "SELECT hl.id, length(hr.payload) n, left(hr.payload, 8) p FROM hl LEFT JOIN hr ON hl.id = hr.id";
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                for (SqlExecutionContext executionContext : new SqlExecutionContext[]{serial, context}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                    final QueryEngine previousEngine = executionContext.getQueryEngine();
                    executionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, executionContext).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(executionContext)) {
                        countRows(cursor);
                        Assert.fail("expected the limit to fail the build");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        executionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    final String expected = """
                            id\tn\tp
                            2000\t2048\t2000zzzz
                            4000\t2048\t4000zzzz
                            6000\t2048\t6000zzzz
                            8000\t-1\t
                            """;
                    final StringSink mapped = new StringSink();
                    printMapped(compiler, executionContext, sql, mapped);
                    TestUtils.assertEquals(sql, sortedLines(expected), sortedLines(mapped));
                    limitedEvidence(compiler, executionContext, sql, expected, 64L << 20, null, true);
                }
            }
        });
    }

    @Test
    public void testHashBuildReadFailureSurfacesAndTableStillReads() throws Exception {
        // the open, or a read, of a file of the scan whose rows the join builds fails: the query fails with the error, and
        // the table reads again
        final AtomicBoolean isOpenFailing = new AtomicBoolean();
        final AtomicBoolean isReadFailing = new AtomicBoolean();
        final Set<Long> fds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public boolean close(long fd) {
                fds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                return fds.contains(fd) && isReadFailing.compareAndSet(true, false) ? -1 : super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (fd > -1 && Utf8s.containsAscii(name, "hbfail~") && Utf8s.endsWithAscii(name, "v.d")) {
                    if (isOpenFailing.compareAndSet(true, false)) {
                        super.close(fd);
                        return -1;
                    }
                    fds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE hbfail AS (SELECT x::INT id, rpad(x::VARCHAR, 2_000, 'v')::VARCHAR v FROM long_sequence(3_000))");
            execute("CREATE TABLE hpfail AS (SELECT x, (x % 3_000 + 1)::INT id FROM long_sequence(6_000))");
            final String sql = "SELECT hpfail.x, hbfail.v FROM hpfail LEFT JOIN hbfail ON hpfail.id = hbfail.id ORDER BY hpfail.x";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (AtomicBoolean failure : new AtomicBoolean[]{isOpenFailing, isReadFailing}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        failure.set(true);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            countRows(cursor);
                            Assert.fail("expected the build to fail");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), failure == isOpenFailing ? "could not open column file" : "could not read column file");
                            TestUtils.assertContains(e.getFlyweightMessage(), failure == isOpenFailing ? "v.d" : "column=v");
                        }
                        Assert.assertFalse(failure.get());
                    } finally {
                        failure.set(false);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    assertMatchesMapped(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testHashBuildTestsNullKeyRowsOverItsWideValues() throws Exception {
        // the INNER join after the outer step implies its key a.w = b.k, so a NULL key of a or b joins only through the
        // step's ON condition, length(b.v) > 150, which reads v of the build b. The rows are those of the same join over a
        // LIMIT, which implies no key: every row of a pairs with a row of b whose v takes 200 bytes, and the rows 11 and 15
        // of b, of 100 bytes, with none. The rows of a with w = 99 join no row of c, and make b the smaller input, which the
        // join builds
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nk_a (id INT, x INT, w INT)");
            execute("CREATE TABLE nk_b (id INT, k INT, v VARCHAR)");
            execute("CREATE TABLE nk_c (id INT, k INT)");
            execute("INSERT INTO nk_a VALUES (1, 1, NULL), (2, 1, 5), (3, 0, 5), (4, NULL, NULL), (5, 1, 7), (6, 1, 99), (7, 1, 99), (8, 1, 99)");
            execute("""
                    INSERT INTO nk_b VALUES (10, 5, rpad('10', 200, 'v')), (11, NULL, rpad('11', 100, 'v')), (12, 9, rpad('12', 200, 'v')),
                        (13, NULL, rpad('13', 200, 'v')), (14, 5, rpad('14', 200, 'v')), (15, NULL, rpad('15', 100, 'v'))
                    """);
            execute("INSERT INTO nk_c VALUES (20, NULL), (21, 5), (22, 9), (23, 7)");
            final String preserved = """
                    aid\tbid\tcid
                    1\t13\t20
                    2\t10\t21
                    2\t14\t21
                    3\t10\t21
                    3\t14\t21
                    4\t13\t20
                    """;
            final String extended = """
                    aid\tbid\tcid
                    null\t11\t20
                    null\t15\t20
                    1\t13\t20
                    2\t10\t21
                    2\t14\t21
                    3\t10\t21
                    3\t14\t21
                    4\t13\t20
                    """;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the ON condition reads a too, or it would filter the scan of b and the build would not keep v; {join, rows}
                for (String[] step : new String[][]{{"LEFT", preserved}, {"RIGHT", extended}, {"FULL", extended}}) {
                    final String sql = "SELECT a.id aid, b.id bid, c.id cid FROM nk_a a " + step[0] + " JOIN nk_b b ON length(b.v) > 150 + a.id * 0"
                            + " JOIN nk_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
                    final String reference = "SELECT ab.aid, ab.bid, c.id cid FROM (SELECT a.id aid, a.w aw, b.id bid, b.k bk FROM nk_a a "
                            + step[0] + " JOIN nk_b b ON length(b.v) > 150 LIMIT 1_000_000) ab JOIN nk_c c ON c.k = ab.aw AND c.k = ab.bk ORDER BY 1, 2, 3";
                    final StringSink rows = new StringSink();
                    printMapped(reference, rows);
                    TestUtils.assertEquals(sql, step[1], rows);
                    assertMatchesMappedAndExpected(compiler, sqlExecutionContext, sql, step[1]);
                }
            }
        });
    }

    @Test
    public void testHashBuildsOfWideValuesRunOneAfterTheOtherUnderAMemoryLimit() throws Exception {
        // the build of first_build copies the values of v, whose bytes nothing bounds, so next_build waits for it under a
        // memory limit; and so where the build computes its wide column, and where the scan of first_build reads w for its
        // filter alone, as its windows take what the values of w hold
        assertHashBuildsOverlap(
                "CREATE TABLE first_build AS (SELECT ('w' || (x % 7))::VARCHAR w, x % 401 c, x id, rpad(x::VARCHAR, 200, 'v')::VARCHAR v,"
                        + " timestamp_sequence(0, 8_640_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY",
                new long[][]{{1L << 30, 0}},
                "SELECT p.id, n.c, f.id, f.v FROM probe p JOIN next_build n ON p.j = n.j JOIN first_build f ON n.c = f.c",
                "SELECT p.id, n.c, f.id, f.v FROM probe p JOIN next_build n ON p.j = n.j"
                        + " JOIN (SELECT c, id, v FROM first_build WHERE w <> 'w3') f ON n.c = f.c",
                "SELECT p.id, n.c, f.id FROM probe p JOIN next_build n ON p.j = n.j"
                        + " JOIN (SELECT c, id FROM first_build WHERE w <> 'w3_exceeds_inline') f ON n.c = f.c",
                "SELECT p.id, n.c, f.id, f.u FROM probe p JOIN next_build n ON p.j = n.j"
                        + " JOIN (SELECT c, id, v || 'u' u FROM first_build) f ON n.c = f.c"
        );
    }

    @Test
    public void testHashBuildsOverlapWithinTheQueryMemoryLimit() throws Exception {
        // under a limit L, each of the 4 drivers of a build's scan holds two windows of half its budget L / 16, its spare
        // windows being those two, so the reads of both builds take about L / 2, and each driver takes up to 1 MiB for the
        // rows it has not cut into blocks yet, which makes 8 MiB: the builds overlap under 64 MiB and not under 16 MiB
        assertHashBuildsOverlap(
                "CREATE TABLE first_build AS (SELECT x % 401 c, x id, timestamp_sequence(0, 8_640_000) ts FROM long_sequence(20_000))"
                        + " TIMESTAMP(ts) PARTITION BY DAY",
                new long[][]{{1L << 30, 1}, {64L << 20, 1}, {16L << 20, 0}},
                "SELECT p.id, n.c, f.id FROM probe p JOIN next_build n ON p.j = n.j JOIN first_build f ON n.c = f.c"
        );
    }

    @Test
    public void testHashJoinOfWideValuesAllocatesNothingPerBatch() throws Exception {
        // an execution that emits four times the batches allocates no more than one of a quarter of them. Each takes the
        // least it allocated in the passes after the first two, as the compilations that replace the code of a path
        // allocate now and then until they settle
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ab AS (SELECT x::INT id, rpad(x::VARCHAR, 1_000, 'a')::VARCHAR v FROM long_sequence(4_000))");
            execute("CREATE TABLE ap AS (SELECT x, (x * 7_919 % 4_000 + 1)::INT id FROM long_sequence(40_000))");
            final String sql = "SELECT ap.x, ab.id, ab.v FROM ap JOIN ab ON ap.id = ab.id LIMIT $1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    RecordCursorFactory factory = select(sql)
            ) {
                final long threadId = Thread.currentThread().threadId();
                final long[] allocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                final long[] limits = {8_192, 32_768};
                for (int pass = 0; pass < 8; pass++) {
                    for (int i = 0; i < 2; i++) {
                        bindVariableService.setLong(0, limits[i]);
                        final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                        long rows = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                rows++;
                            }
                        }
                        if (pass > 1) {
                            allocated[i] = Math.min(allocated[i], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                        }
                        Assert.assertEquals(limits[i], rows);
                    }
                }
                // 12 batches more, of 2_048 rows each, so an allocation per batch or row would take kilobytes
                Assert.assertTrue(allocated[0] + " then " + allocated[1], allocated[1] <= allocated[0] + 1_024);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHeadWaitForReadCountsOnceWithLaterOutputReady() throws Exception {
        // the read of the head morsel, the first of x, waits until the test releases it; the other seven morsels finish
        final HeldRead ff = new HeldRead("t~", "x.d", 0, 0);
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(16_000))", context);
            context.changePageFrameSizes(2_000, 2_000);
            final CountDownLatch laterRows = new CountDownLatch(14_000);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    laterRows.countDown();
                    return true;
                }
            });
            ff.hold();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE test_latched_counter()", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                ff.awaitEntered();
                // every row of the later morsels passed the filter, and their drivers delivered their batches and
                // ended while the driver of the head waits for its read: the next poll counts the wait for the head,
                // and the polls after it count no other
                Assert.assertTrue(laterRows.await(60, TimeUnit.SECONDS));
                awaitDriversParked(pool);
                for (int i = 0; i < 4; i++) {
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertEquals(1, metrics.get(PlanAnalysis.Metric.HEAD_WAITS));
                }
                ff.release();
                long x = 0;
                ResultBatch.Status status;
                while ((status = result.poll()) != ResultBatch.Status.END) {
                    Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                    while (result.remaining() > 0) {
                        Assert.assertEquals(++x, result.nextRow().getLong(0));
                    }
                }
                Assert.assertEquals(16_000, x);
                // the consumer waited for one head morsel while later output was ready, however often it polled
                Assert.assertEquals(1, metrics.get(PlanAnalysis.Metric.HEAD_WAITS));
            } finally {
                ff.release();
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testIntervalsMatchMapped() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, a INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY", context);
            // a day with no rows leaves a gap between the partitions
            engine.execute("""
                    INSERT INTO t SELECT CASE WHEN x <= 300 THEN x * 600_000_000 ELSE 172_800_000_000 + x * 600_000_000 END::TIMESTAMP,
                    x::INT, CASE WHEN x % 4 = 0 THEN NULL ELSE 's' || x END
                    FROM long_sequence(600)""", context);
            final String[] filters = {
                    "ts IN '1970-01-01'",
                    "ts IN '1970-01-02'",
                    "ts IN '1970-01-02T12;6h'",
                    "ts >= '1970-01-01T23:00' AND ts < '1970-01-03T01:00'",
                    "ts IN '1970-01-03' OR ts IN '1970-01-04T10'",
                    "ts < '1970-01-01T00:20'",
                    "ts > '1970-01-05T02'",
                    "ts IN '2024'",
                    "ts BETWEEN '1969-12-31' AND '1970-01-01T00:10'"
            };
            overPartitionFormats(engine, compiler, context, "t", () -> {
                for (String filter : filters) {
                    assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter);
                    assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter + " ORDER BY ts DESC");
                    assertMatchesMapped(compiler, context, "SELECT a FROM t WHERE " + filter + " LIMIT 3, 12");
                }
            });
            // intervals that runtime values bound read explicitly from the plan's first execution on
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts < now()");
            assertMatchesMappedAndExpected(compiler, context, "SELECT a FROM t WHERE ts > dateadd('y', -100, now()) ORDER BY ts DESC LIMIT 3, 12",
                    "a\n597\n596\n595\n594\n593\n592\n591\n590\n589\n");
            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp("lo", 86_400_000_000L);
            context.getBindVariableService().setTimestamp("hi", 200_000_000_000L);
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts BETWEEN :lo AND :hi");
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts BETWEEN :lo AND :hi ORDER BY ts DESC");
        });
    }

    @Test
    public void testIntervalsMatchMappedWithAndWithoutReadWorkers() throws Exception {
        for (int workerCount : new int[]{0, 1, 4}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workerCount);
            runParallel((engine, compiler, context) -> {
                Assert.assertEquals(workerCount, engine.getFileReadPool().getWorkerCount());
                engine.execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR", context);
                // ten hours of a row every 10 seconds, but for the fifth hour, which has no partition
                engine.execute("""
                        INSERT INTO t SELECT ((x - 1) * 10_000_000)::TIMESTAMP, x::INT, CASE WHEN x % 5 = 0 THEN NULL ELSE 'v' || x END
                        FROM long_sequence(3_600) WHERE x <= 1_440 OR x > 1_800""", context);
                // a column that the partitions of the first ten hours hold no file of
                engine.execute("ALTER TABLE t ADD COLUMN n LONG", context);
                engine.execute("INSERT INTO t SELECT (36_000_000_000 + x * 10_000_000)::TIMESTAMP, x::INT, 'w' || x, x * 3 FROM long_sequence(720)", context);
                final String[] filters = {
                        // intervals that cross the end of each hour, one of them into the hour without rows, and two
                        // into the hours of the added column
                        "ts IN '1970-01-01T00:50;20m;1h;11'",
                        "ts BETWEEN '1970-01-01T02:59:59' AND '1970-01-01T07:00:01'",
                        "ts IN '1970-01-01T04'",
                        "ts IN '1970-01-01T01:30;1m' OR ts > '1970-01-01T09:58'",
                        "ts < '1970-01-01T00:00:30' OR ts IN '1970-01-01T05:00:00;1s;1h;3'"
                };
                overPartitionFormats(engine, compiler, context, "t", () -> {
                    for (String filter : filters) {
                        assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter);
                        assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter + " ORDER BY ts DESC");
                        assertMatchesMapped(compiler, context, "SELECT a, v FROM t WHERE " + filter + " LIMIT 3, 12");
                        for (String limit : new String[]{"-5", "-9, -4", "3, -2", "0, -7", "-10_000"}) {
                            assertMatchesMapped(compiler, context, "SELECT a, v FROM t WHERE " + filter + " LIMIT " + limit);
                        }
                        assertMatchesMapped(compiler, context, "SELECT a % 7 k, count(), sum(a), max(v), sum(n) FROM t WHERE " + filter + " GROUP BY k ORDER BY k");
                    }
                });
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testIntervalsOfLargeRowGroupsMatchMapped() throws Exception {
        // the row groups hold more rows than the search of the end of an interval decodes at once, in many pages or in one
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20_000);
        for (int pageSize : new int[]{1_024, 1 << 20}) {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, pageSize);
            runParallel((engine, compiler, context) -> {
                // a day has 21_600 rows
                engine.execute("CREATE TABLE t AS (SELECT x a, ((x - 1) * 4_000_000)::TIMESTAMP ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-02'", context);
                for (int row : new int[]{1, 4_095, 4_096, 4_097, 10_000, 12_288, 19_999, 20_000, 20_001, 21_599}) {
                    final long lo = row * 4_000_000L;
                    final long hi = 86_400_000_000L + lo;
                    final String filter = " FROM t WHERE ts >= " + lo + " AND ts <= " + hi;
                    // rows [row, row + 21_600] of the table, whose a is one more
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile("SELECT count(), min(a), max(a)" + filter, context).getRecordCursorFactory()) {
                        assertFactory(factory, context, "count\tmin\tmax\n21601\t" + (row + 1) + '\t' + (row + 21_601) + '\n');
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    assertMatchesMapped(compiler, context, "SELECT *" + filter + " ORDER BY ts DESC LIMIT 3, 12");
                    assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts > " + lo + " AND ts < " + (lo + 40_000_000));
                    // between two rows
                    assertMatchesMappedAndExpected(compiler, context, "SELECT * FROM t WHERE ts > " + lo + " AND ts < " + (lo + 4_000_000), "a\tts\n");
                }
                // both ends in one row group, far from each other
                assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts > " + 100 * 4_000_000L + " AND ts < " + 19_900 * 4_000_000L);
                // a LIMIT from the end of an interval, whose rows nothing has counted, decodes the rows it takes alone, in
                // one window, not the 19_999 rows that the interval has in the row group
                final String tail = "SELECT a, ts FROM t WHERE ts < " + 19_999 * 4_000_000L + " LIMIT -9, -4";
                final StringSink tailExpected = new StringSink();
                tailExpected.put("a\tts\n");
                for (long x = 19_991; x <= 19_995; x++) {
                    tailExpected.put(x).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(tailExpected, (x - 1) * 4_000_000L);
                    tailExpected.put('\n');
                }
                assertMatchesMappedAndExpected(compiler, context, tail, tailExpected);
                Assert.assertEquals(1, readEvidence(compiler, context, tail, tailExpected).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testIntervalsOfTableWithoutPartitionsMatchMapped() throws Exception {
        // the one partition of a table that is not partitioned holds the rows of every interval
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts)", context);
            final String[] filters = {
                    "ts < '2030-01-01'",
                    "ts IN '1970-01-01T00:30'",
                    "ts BETWEEN '1970-01-01T00:10' AND '1970-01-01T00:20' OR ts > '1970-01-01T01:20'",
                    "ts > '1970-01-02'",
                    "ts < dateadd('y', 100, now())"
            };
            for (String filter : filters) {
                assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter);
                assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter + " ORDER BY ts DESC");
                assertMatchesMapped(compiler, context, "SELECT id FROM t WHERE " + filter + " AND v > 97 LIMIT 3, 12");
            }
        });
    }

    @Test
    public void testJoinsByTimeReadTextInPlace() throws Exception {
        // a join by time reads the rows of a table in place, on the mapped frames of the scan in io mode, too: it copies no
        // text of the latest rows of its keys, and reads none back. Values of every type of variable size, NULL and empty
        // ones and 4-byte UTF-8, of rows that later rows of their keys supersede, of keys a tolerance evicts, and
        // NULL-extended rows
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE ll AS (SELECT x id, (x % 1_500)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("""
                    CREATE TABLE lr AS (SELECT
                        x id,
                        (x * 7 % 2_000)::INT k,
                        CASE WHEN x % 11 = 0 THEN NULL WHEN x % 11 = 1 THEN '' WHEN x % 11 = 2 THEN '😀' || x
                            ELSE rpad('v' || x, 100 + (x % 400)::INT, 'é') END s,
                        CASE WHEN x % 13 = 0 THEN NULL ELSE rpad('t' || x, 40 + (x % 40)::INT, '𝄞') END::STRING st,
                        rnd_bin(64, 160, 4) b,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, x * 0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] END arr,
                        CASE WHEN x % 9 = 0 THEN NULL WHEN x % 9 = 1 THEN '' ELSE '😀' || (x % 100) END vn,
                        timestamp_sequence('2023-12-31T23:00', 900_000) ts
                    FROM long_sequence(16_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String[] shapes = {
                    "SELECT ll.id, lr.id, lr.s, lr.st, lr.vn FROM ll SPLICE JOIN lr ON (k)",
                    "SELECT ll.id, lr.id, lr.s, lr.b FROM ll SPLICE JOIN lr",
                    "SELECT ll.id, lr.id, lr.s, lr.b, lr.arr, lr.vn FROM ll ASOF JOIN lr ON (k) WHERE lr.id > 0",
                    // a STRING, a BINARY and an array, without the widest column
                    "SELECT ll.id, lr.id, lr.st, lr.b, lr.arr, lr.vn FROM ll ASOF JOIN lr ON (k) WHERE lr.id > 0",
                    "SELECT ll.id, lr.id, lr.s FROM ll LT JOIN lr ON (k) TOLERANCE 30s WHERE lr.id > 0",
                    "SELECT ll.id, h.offset, lr.id, lr.s, lr.arr FROM (ll WHERE id > 0) ll HORIZON JOIN lr ON (k) LIST (-1s, 1s) AS h",
                    "SELECT ll.id, lr.id, lr.vn FROM ll SPLICE JOIN lr ON (k)",
                    "SELECT ll.id, lr.id, lr.vn FROM ll ASOF JOIN lr ON (k) WHERE lr.id > 0"
            };
            // the texts of lr take 10 MB
            for (String sql : shapes) {
                Assert.assertEquals(sql, 0, limitedEvidence(compiler, context, sql, 8L << 20, null, false).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
            }
        });
        // each of 20_000 keys has a latest row
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x id, x::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE rr AS (SELECT x id, x::INT k, rnd_varchar(100, 200, 0) s, timestamp_sequence('2023-12-31', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] shapes = {
                    "SELECT l.id, rr.s FROM l SPLICE JOIN rr ON (k)",
                    "SELECT l.id, rr.s FROM l ASOF JOIN rr ON (k) WHERE rr.id > 0",
                    "SELECT l.id, rr.s FROM l HORIZON JOIN rr ON (k) LIST (-1s, 1s) AS h"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : shapes) {
                    Assert.assertEquals(sql, 0, limitedEvidence(compiler, sqlExecutionContext, sql, 8L << 20, null, false).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    Assert.assertEquals(sql, 0, limitedEvidence(compiler, sqlExecutionContext, sql, 0, null, false).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
        });
    }

    @Test
    public void testJoinsByTimeSurfaceAFailedOpenAndTableStillReads() throws Exception {
        // the open of a file of the right table fails while the join runs: the query fails with the error and lets go of what
        // it held, and the table reads again. Under a limit of 4 MiB a join runs only as it copies no text of its 6_000 keys,
        // which take 6 MB
        final AtomicBoolean isFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                return isFailing.get() && Utf8s.containsAscii(name, "lrfail~") && Utf8s.endsWithAscii(name, "s.d") ? -1 : super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE llfail AS (SELECT x id, x::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE lrfail AS (SELECT x id, x::INT k, rpad(x::VARCHAR, 1_000, 's')::VARCHAR s, timestamp_sequence('2023-12-31', 1_000_000) ts"
                    + " FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] shapes = {
                    "SELECT llfail.id, lrfail.s FROM llfail SPLICE JOIN lrfail ON (k)",
                    "SELECT llfail.id, lrfail.s FROM llfail ASOF JOIN lrfail ON (k) WHERE lrfail.id > 0",
                    "SELECT llfail.id, lrfail.s FROM llfail HORIZON JOIN lrfail ON (k) LIST (-1s, 1s) AS h"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int s = 0; s < shapes.length; s++) {
                    final String sql = shapes[s];
                    engine.releaseAllReaders();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        isFailing.set(true);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            countRows(cursor);
                            Assert.fail(sql);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                            TestUtils.assertContains(e.getFlyweightMessage(), "s.d");
                        } finally {
                            isFailing.set(false);
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    final StringSink expected = new StringSink();
                    expected.put("id\ts\n");
                    if (s == 0) {
                        for (int x = 1; x <= 6_000; x++) {
                            expected.put("null\t").put(rpadChar(Integer.toString(x), 1_000, 's')).put('\n');
                        }
                        for (int x = 1; x <= 6_000; x++) {
                            expected.put(x).put('\t').put(rpadChar(Integer.toString(x), 1_000, 's')).put('\n');
                        }
                    } else if (s == 1) {
                        for (int x = 1; x <= 6_000; x++) {
                            expected.put(x).put('\t').put(rpadChar(Integer.toString(x), 1_000, 's')).put('\n');
                        }
                    } else {
                        for (int x = 1; x <= 6_000; x++) {
                            final String padded = rpadChar(Integer.toString(x), 1_000, 's');
                            expected.put(x).put('\t').put(padded).put('\n');
                            expected.put(x).put('\t').put(padded).put('\n');
                        }
                    }
                    Assert.assertEquals(sql, 0, limitedEvidence(compiler, sqlExecutionContext, sql, expected, 4L << 20, null, false).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
        });
    }

    @Test
    public void testLateFilterFailureEmitsTheRowsItKeptBeforeIt() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, 'value ' || x v, x::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the filter keeps rows 1 and 2 of the first window, of a batch, and row 2_500 of the second, the rest of the
            // morsel, then fails at row 3_000: each window reads v of the rows it kept after it
            final String sql = "SELECT x, v FROM t WHERE (CASE WHEN x = 3_000 THEN 1_000 WHEN x IN (1, 2, 2_500) THEN 1 ELSE 0 END)::DECIMAL(3, 0) > 0";
            assertExplainContains(sql, "read after filter: v");
            // the rows before the error, as the batch engine returns them on every path, see
            // BatchEngineTest#testParquetFilterPrefixAndRewind, and on two executions of one factory
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int i = 0; i < 2; i++) {
                    TestUtils.assertEquals(sql, "1\tvalue 1\n2\tvalue 2\n2500\tvalue 2500\nerror: inconvertible value: 1000 [INT -> DECIMAL(3,0)]\n",
                            rowsBeforeError(factory));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertLateMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT x, v FROM t WHERE x IN (1, 2, 2_500, 2_999)",
                        "x\tv\n1\tvalue 1\n2\tvalue 2\n2500\tvalue 2500\n2999\tvalue 2999\n");
            }
        });
    }

    @Test
    public void testLateReadCountersMatchTheirModel() throws Exception {
        assertMemoryLeak(() -> {
            // every value of v takes 1_024 bytes of its data file: row r takes [r * 1_024, (r + 1) * 1_024) of it
            execute("CREATE TABLE t (ts TIMESTAMP, k INT, l LONG, u LONG256, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t SELECT (x * 800_000)::TIMESTAMP, x::INT, x, rnd_long256(), rpad(x::VARCHAR, 1_024, '.')
                    FROM long_sequence(102_400)
                    """);
            // one driver reads morsels of 25_600 rows. While it has measured no value of v, it reads a morsel in a
            // window of a batch and one of the rest, which fits half of its 16 MiB budget at the 48 bytes a value of v
            // is taken to need; once it has, in one window of rows sized by k and the share of their payload it expects
            // to read. Every boundary falls on a block of every file
            sqlExecutionContext.changePageFrameSizes(25_600, 25_600);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // every 100th row, of which a tenth of the bytes of the payload of a window or less: each window reads
                // late, and the first measures v; each keeps fewer than a quarter of its rows, whose batches copy their
                // values of k
                assertReadCounters(compiler, "k % 100 = 0", 5, 5, 5, 1_024 * Integer.BYTES, 1_024 * PAYLOAD_ROW_BYTES,
                        lateReadBytes(99, 100, 1_024, 5));
                // 1_024 rows in a run in the first window of the third morsel, half of its 2_048, which measures v
                assertReadCounters(compiler, "k BETWEEN 51_201 AND 52_224", 7, 7, 1, 0, 1_024 * PAYLOAD_ROW_BYTES,
                        lateReadBytes(51_200, 1, 1_024, 7));
                // no row, and no width of v: every window reads late
                assertReadCounters(compiler, "k < 0", 8, 8, 0, 0, 0, 0);
                // every other row: the first window tells no fraction, as no window measured v as it began; the second,
                // whose payload takes the whole of it, leaves the windows after it to read every column at once, in
                // windows of 6_144 rows, which fit half the budget at 1_084 bytes a row. Each of the two reads the
                // payload of the rows it keeps, whose reads span every row, in payload windows within the 8 MiB of the
                // window less the k of its rows, in whole batches of the rows it keeps: the second of the first morsel
                // in five, from the first in the order of the scan
                final long firstBudget = (8L << 20) - 2_048L * Integer.BYTES;
                final long secondBudget = (8L << 20) - 23_552L * Integer.BYTES;
                long[] first = payloadReads(1, 2_047, firstBudget, false, PAYLOAD_WIDTHS);
                long[] second = payloadReads(2_049, 25_599, secondBudget, false, PAYLOAD_WIDTHS);
                Assert.assertEquals(5, second[0]);
                assertReadCounters(compiler, "k % 2 = 0", 14, 2, first[0] + second[0], 0, (12_800 + 76_800) * PAYLOAD_ROW_BYTES,
                        first[1] + second[1] + 76_800 * PAYLOAD_ROW_BYTES);
                // from the last row to the first: the first morsel the scan reads is the last, and the payload holds ts
                final long backwardRowBytes = PAYLOAD_ROW_BYTES + Long.BYTES;
                first = payloadReads(100_353, 102_399, firstBudget, true, BACKWARD_PAYLOAD_WIDTHS);
                second = payloadReads(76_801, 100_351, secondBudget, true, BACKWARD_PAYLOAD_WIDTHS);
                Assert.assertEquals(5, second[0]);
                assertReadCounters(compiler, "k % 2 = 0 ORDER BY ts DESC", 14, 2, first[0] + second[0], 0, (12_800 + 76_800) * backwardRowBytes,
                        first[1] + second[1] + 76_800 * backwardRowBytes);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLateReadFailureFailsQueryAndTableStillReads() throws Exception {
        // the payload window of the one row the filter keeps, row 400, reads [3_200, 3_208) of l, the aux entry
        // [6_400, 6_416) of v, then its 20-byte value [8_000, 8_020), each in its first read of the file, and each in
        // the second half of its block
        record Range(String file, String column, long lo, long hi) {
        }
        for (Range range : new Range[]{new Range("l.d", "l", 3_200, 3_208), new Range("v.i", "v", 6_400, 6_416), new Range("v.d", "v", 8_000, 8_020)}) {
            final String prefix = "could not read column file [table=failing, column=" + range.column() + ", partitionIndex=0, offset=" + range.lo()
                    + ", size=" + (range.hi() - range.lo()) + ", read=";
            assertLateFailureThenRecovery(new ReadFailure(range.file(), 1, false), prefix + "-1]");
            // the read asks for the aligned blocks around the range, and returns half of them, which end before it
            final long readLo = range.lo() / alignment() * alignment();
            final long readHi = (range.hi() + alignment() - 1) / alignment() * alignment();
            assertLateFailureThenRecovery(new ReadFailure(range.file(), 1, true), prefix + Math.max(0, readLo + (readHi - readLo) / 2 - range.lo()) + "]");
        }
    }

    @Test
    public void testLateReadLeavesAbsentFilterColumnsUncopied() throws Exception {
        // every window reads late, whatever share of its payload the filter keeps
        node1.getConfigurationOverrides().setBatchReadLateFractionLimit(Double.POSITIVE_INFINITY);
        assertMemoryLeak(() -> {
            // two days of 4_096 rows, then b, which their files do not hold, and a day of rows that hold it
            execute("CREATE TABLE t (ts TIMESTAMP, k INT, l LONG, u LONG256) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT ((x - 1) * 21_093_750)::TIMESTAMP, x::INT, x, rnd_long256() FROM long_sequence(8_192)");
            execute("ALTER TABLE t ADD COLUMN b INT");
            execute("INSERT INTO t SELECT (172_800_000_000 + (x - 1) * 21_093_750)::TIMESTAMP, x::INT, x, rnd_long256(), x::INT FROM long_sequence(4_096)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the filter reads k and b first, and keeps a row in 8 of the first two days, whose windows of whole
                // batches each keep fewer than a quarter of their rows: their batches copy the 4 bytes of k of each row
                // they keep, and leave b absent. Denser windows copy nothing
                final long sparseBytes = 8_192 / 8 * Integer.BYTES;
                Assert.assertEquals(sparseBytes, readEvidence(compiler, sqlExecutionContext, "SELECT k, l, u FROM t WHERE k % 8 = 0 AND b IS NULL").getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                Assert.assertEquals(sparseBytes, readEvidence(compiler, sqlExecutionContext, "SELECT k, l, u FROM t WHERE k % 8 = 0 AND b IS NULL ORDER BY ts DESC").getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                Assert.assertEquals(0, readEvidence(compiler, sqlExecutionContext, "SELECT k, l, u FROM t WHERE k % 2 = 0 AND b IS NULL").getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                Assert.assertEquals(0, readEvidence(compiler, sqlExecutionContext, "SELECT k, l, u FROM t WHERE k % 2 = 0 AND b IS NULL ORDER BY ts DESC").getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            }
        });
    }

    @Test
    public void testLateReadShapesMatchMapped() throws Exception {
        // every window reads late, whatever share of its payload the filter keeps
        node1.getConfigurationOverrides().setBatchReadLateFractionLimit(Double.POSITIVE_INFINITY);
        runParallel((engine, compiler, context) -> {
            createWideTable(engine, context, 20_000);
            // the new column starts in the middle of the hours, absent from the windows before
            engine.execute("ALTER TABLE t ADD COLUMN n LONG", context);
            engine.execute("""
                    INSERT INTO t SELECT 20_000 + x, (x % 13)::INT, 'after the top ' || x, 's' || x, rnd_bin(1, 40, 4), rnd_double_array(1, 3),
                    timestamp_sequence('2024-01-01T01:23:20', 250_000), x FROM long_sequence(5_000)
                    """, context);
            // a predicate that waits for the value of a sub-query, which the scan reads at once, see
            // testExplainShowsTheColumnsReadAfterTheFilter
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE k > (SELECT min(k) FROM t) LIMIT 3");
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE k > (SELECT min(k) FROM t)");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE k = 3");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE k = 3 ORDER BY ts DESC");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE k = 3 LIMIT 10");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE k = 3 LIMIT -10");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE k = 3 LIMIT 100, 120");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE k = 3 ORDER BY ts DESC LIMIT 15");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE a < 0");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE a > 0");
            assertLateMatchesMapped(compiler, context, "SELECT a, v, n FROM t WHERE n IS NULL OR n % 7 = 0");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE v IS NULL");
            assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts IN '2024-01-01T01' AND k = 5");
            assertLateMatchesMapped(compiler, context, "SELECT k, count(), sum(a), max(v), sum(n) FROM t WHERE a % 7 = 0 GROUP BY k ORDER BY k");
            assertLateMatchesMapped(compiler, context, "SELECT k, a, v FROM t WHERE a % 5 = 0 LATEST ON ts PARTITION BY k");
            // a table with no row, and with one
            engine.execute("CREATE TABLE one (ts TIMESTAMP, k INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
            assertLateMatchesMappedAndExpected(compiler, context, "SELECT * FROM one WHERE k = 1", "ts\tk\tv\n");
            engine.execute("INSERT INTO one VALUES ('2024-01-01', 1, 'the one row')", context);
            assertLateMatchesMappedAndExpected(compiler, context, "SELECT * FROM one WHERE k = 1", "ts\tk\tv\n2024-01-01T00:00:00.000000Z\t1\tthe one row\n");
            assertLateMatchesMappedAndExpected(compiler, context, "SELECT * FROM one WHERE k = 2", "ts\tk\tv\n");
        });
    }

    @Test
    public void testLateReadsOfCompositePartitionMatchMapped() throws Exception {
        // every window reads late, whatever share of its payload the filter keeps
        node1.getConfigurationOverrides().setBatchReadLateFractionLimit(Double.POSITIVE_INFINITY);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t SELECT timestamp_sequence('2024-01-01', 1_800_000_000L), x,
                    CASE WHEN x % 3 = 0 THEN NULL ELSE 'v' || x || '-padding-to-leave-the-aux-entry' END
                    FROM long_sequence(150)""");
            drainWalQueue();
            // rows between those of the second day leave it a partition of several pieces
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-02T00:15', 1_800_000_000L), -x, 'o' || x FROM long_sequence(5)");
            drainWalQueue();
            final StringSink partitions = new StringSink();
            printSql("SELECT name FROM table_partitions('t') WHERE deadRows > 0", partitions);
            TestUtils.assertEquals("name\n2024-01-02\n", partitions);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertLateMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t WHERE a % 4 = 1");
                assertLateMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t WHERE a % 4 = 1 ORDER BY ts DESC");
                assertLateMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT * FROM t WHERE ts IN '2024-01-02' AND a < 0", """
                        ts\ta\tv
                        2024-01-02T00:15:00.000000Z\t-1\to1
                        2024-01-02T00:45:00.000000Z\t-2\to2
                        2024-01-02T01:15:00.000000Z\t-3\to3
                        2024-01-02T01:45:00.000000Z\t-4\to4
                        2024-01-02T02:15:00.000000Z\t-5\to5
                        """);
            }
        });
    }

    @Test
    public void testLateReadsOfEmptyValuesBesideWideOnesMatchMapped() throws Exception {
        // every window reads late, whatever share of its payload the filter keeps: the aligned reads of rows far apart
        // past the page cache take more than the window
        node1.getConfigurationOverrides().setBatchReadLateFractionLimit(Double.POSITIVE_INFINITY);
        runParallel((engine, compiler, context) -> {
            // of each 100 rows the filter keeps the first, whose VARCHAR is NULL, empty or inlined and whose array is NULL
            // or empty, and the second, of wide values: the 98 wide rows between two kept pairs leave their payloads
            // farther apart than the gap, and each empty value past the data of the pair before
            engine.execute("""
                    CREATE TABLE t AS (SELECT
                        x::INT n,
                        CASE WHEN x % 300 = 1 THEN NULL WHEN x % 300 = 101 THEN '' WHEN x % 100 = 1 THEN 'inl' ELSE rnd_varchar(400, 600, 0) END vc,
                        CASE WHEN x % 100 = 1 THEN NULL ELSE rnd_double_array(1, 0, 0, 60) END arr,
                        timestamp_sequence('2024-01-01', 7_000_000) ts
                    FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            // half the arrays of the first rows empty rather than NULL, which a CASE of an empty array and others fails to
            // copy as the table is created
            engine.execute("UPDATE t SET arr = ARRAY[]::DOUBLE[] WHERE n % 200 = 101", context);
            // the pairs, and the empty values alone, whose payload windows read no data
            for (String filter : new String[]{"n % 100 IN (1, 2)", "n % 100 = 1"}) {
                for (long gapBytes : new long[]{16_384, 0}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, gapBytes);
                    // the consumers that copy the values of a run of consecutive slots of the payload at once
                    assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter);
                    assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE " + filter + " LIMIT -50");
                    assertLateMatchesMapped(compiler, context, "SELECT n, vc, arr FROM t WHERE " + filter + " ORDER BY vc, n");
                    assertLateMatchesMapped(compiler, context, "SELECT n, vc, arr, row_number() OVER (ORDER BY ts DESC) r FROM t WHERE " + filter);
                    assertMatchesMapped(compiler, context,
                            "SELECT t.n, u.vc, u.arr FROM t JOIN (SELECT n, vc, arr FROM t WHERE " + filter + ") u ON t.n = u.n ORDER BY t.n",
                            ScanRead.EXPLICIT_BUILD);
                }
            }
        });
    }

    @Test
    public void testLateReadsOfEveryTypeMatchMapped() throws Exception {
        // every window reads late, whatever share of its payload the filter keeps
        node1.getConfigurationOverrides().setBatchReadLateFractionLimit(Double.POSITIVE_INFINITY);
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (SELECT
                        CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_boolean() END bo,
                        rnd_byte() by, rnd_short() sh, rnd_char() ch,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE rnd_int() END i,
                        CASE WHEN x % 7 = 1 THEN NULL ELSE rnd_long() END l,
                        rnd_float() f, rnd_double() d,
                        rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) dt,
                        rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) tm,
                        rnd_uuid4() u, rnd_ipv4() ip, rnd_long256() l256,
                        rnd_geohash(5) g1, rnd_geohash(15) g2, rnd_geohash(30) g4, rnd_geohash(60) g8,
                        rnd_symbol('aa', 'bbb', NULL, 'ç∂') sym,
                        CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN '' WHEN x % 5 = 2 THEN 'inline' ELSE rnd_varchar(10, 300, 0) END vc,
                        CASE WHEN x % 6 = 0 THEN NULL WHEN x % 6 = 1 THEN '' ELSE rnd_str(1, 200, 0) END st,
                        rnd_bin(1, 64, 3) bi,
                        rnd_double_array(1, 2) arr,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 1.25)::DECIMAL(18, 2) END dec64,
                        CASE WHEN x % 9 = 1 THEN NULL ELSE (x * 7)::DECIMAL(38, 3) END dec128,
                        (x % 999)::DECIMAL(4, 1) dec16,
                        x::INT n,
                        timestamp_sequence('2024-01-01', 37_000_000) ts
                    FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            for (String jitMode : new String[]{"on", "off"}) {
                setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, jitMode);
                // every other column a payload of the rows the filter keeps
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE n % 3 = 0");
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE n % 3 = 0 ORDER BY ts DESC");
                // filters over columns of variable size, a symbol and columns with NULLs
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE length(vc) > 100");
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE st IS NULL ORDER BY ts DESC");
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE sym = 'bbb'");
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE i > 0 AND l IS NULL");
                assertLateMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts IN '2024-01-01T10;90m' AND d > 0.5");
            }
        });
    }

    @Test
    public void testLateReadWithinQueryMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 8 << 20);
        assertMemoryLeak(() -> {
            // STRING values of 1.2 MB in the first 4 rows and of 4.8 MB in the fifth, which a window holds
            execute("""
                    CREATE TABLE t AS (SELECT x::INT k,
                    CASE WHEN x <= 4 THEN rpad(x::STRING, 600_000, '.') WHEN x = 5 THEN rpad(x::STRING, 2_400_000, '.') END v,
                    x::TIMESTAMP ts
                    FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // a window budget of a quarter of the limit, half of it for each window
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the payload window of one of them fits the limit
                assertLateMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT k, length(v) FROM t WHERE k = 3", "k\tlength\n3\t600000\n");
                // each value of the first four takes more than the 512 KiB of the window: a payload window holds each,
                // from the first in the order of the scan
                final String[][] fourQueries = {
                        {"SELECT k, length(v) FROM t WHERE k <= 4", "k\tlength\n1\t600000\n2\t600000\n3\t600000\n4\t600000\n"},
                        {"SELECT k, length(v) FROM t WHERE k <= 4 ORDER BY ts DESC", "k\tlength\n4\t600000\n3\t600000\n2\t600000\n1\t600000\n"}
                };
                for (String[] q : fourQueries) {
                    assertLateMatchesMappedAndExpected(compiler, sqlExecutionContext, q[0], q[1]);
                    Assert.assertEquals(4, readEvidence(compiler, sqlExecutionContext, q[0], q[1]).getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
                }
                // the payload window of the fifth takes more than the limit, and fails the query, which leaves nothing
                // behind
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, sqlExecutionContext, "SELECT k, length(v) FROM t WHERE k = 5", new StringSink());
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                assertLateMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT k, length(v) FROM t WHERE k = 4", "k\tlength\n4\t600000\n");
            }
        });
    }

    @Test
    public void testLateWindowsFollowTheAverageOfTheirPayloadFractions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::INT FROM long_sequence(8_192)");
            // the column starts at row 8_192, its values in their aux entries
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("INSERT INTO t SELECT ((8_192 + x) * 1_000_000)::TIMESTAMP, (8_192 + x)::INT, 'v' || (x % 10) FROM long_sequence(12_288)");
            // one driver reads morsels of 2_048 rows, a window each, and decides each window as it begins
            sqlExecutionContext.changePageFrameSizes(2_048, 2_048);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // every row: the four windows before the top read no payload, whose fraction is 0; the fifth tells none,
                // as no window measured v as it began; the sixth and seventh need the whole of their payload, which
                // takes the average to 0.3 and then to 0.51, past the limit of 0.5: the three windows after them read
                // every column at once
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT k, v FROM t WHERE k > 0");
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(7, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                Assert.assertEquals(7, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLateWindowsHoldTheRowsOfTheirFilterAndExpectedPayload() throws Exception {
        // half of a window budget of 256 KiB for each window
        node1.getConfigurationOverrides().setBatchReadWindowByteLimit(256 << 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, b BYTE, u LONG256) TIMESTAMP(ts) PARTITION BY DAY");
            // one morsel, in whose every batch b is 1 in the first 512 rows: their values of u take 16 KiB from a block,
            // which the next 48 KiB of the batch leave apart from those of the next batch
            execute("""
                    INSERT INTO t SELECT (x * 100_000)::TIMESTAMP, CASE WHEN (x - 1) % 2_048 < 512 THEN 1 ELSE 0 END::BYTE, rnd_long256()
                    FROM long_sequence(131_072)
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the first window holds a batch, as 128 KiB hold no more than 3_971 rows of 33 bytes, and so does the
                // second, which the scan sizes as it serves the first; the windows after it hold the rows whose b and
                // the share of their payload the scan expects to read fit 128 KiB, that share no fewer bytes than b's.
                // No row: 2 bytes a row
                PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT b, u FROM t WHERE b = 2");
                long windows = countWindows(131_072, 2_048, 2_048, (128 << 10) / 2 / 2_048 * 2_048);
                Assert.assertEquals(4, windows);
                Assert.assertEquals(windows, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(windows, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                Assert.assertEquals(131_072, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
                Assert.assertEquals(131_072, evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
                // a quarter of the rows, in runs of 16 KiB of u: 1 + 32 / 4 bytes a row, and windows of 14_336 rows,
                // whose payload of 112 KiB fits the 128 KiB of the window less their 14_336 bytes of b
                evidence = readEvidence(compiler, sqlExecutionContext, "SELECT b, u FROM t WHERE b = 1");
                windows = countWindows(131_072, 2_048, 2_048, (128 << 10) / 9 / 2_048 * 2_048);
                Assert.assertEquals(11, windows);
                Assert.assertEquals(windows, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(windows, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                Assert.assertEquals(windows, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
                // each window keeps a quarter of its rows, sparse at the bound: its batches copy their byte of b
                Assert.assertEquals(32_768, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                Assert.assertEquals(131_072 + 32_768 * 32, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
                Assert.assertEquals(131_072 + 32_768 * 32, evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
            }
        });
    }

    @Test
    public void testLatestByLocatorAllocatesNothingPerBatch() throws Exception {
        // LATEST ON reads its winners back in batches of the same windows, lists and buffers, which grow to the most a
        // batch needs and stay: an execution that emits four times the batches, over the same scan and from the same
        // partitions, allocates no more than one of a quarter of them. Each takes the least it allocated in the passes
        // after the first two, as the compilations that replace the code of a path allocate now and then until they settle
        assertMemoryLeak(() -> {
            // the last rows of the 8_000 keys of k1, 5 rows each, and of the 32_000 keys of k4, lie in every partition
            execute("""
                    CREATE TABLE t AS (SELECT x a, ((x - 1) / 5)::INT k1, ((x - 1) * 4 / 5)::INT k4, rpad(x::VARCHAR, 100, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 60_000_000) ts
                    FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    "SELECT a, k1, v, ts FROM t LATEST ON ts PARTITION BY k1",
                    "SELECT a, k4, v, ts FROM t LATEST ON ts PARTITION BY k4"
            };
            final long[] winners = {8_000, 32_000};
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                final long[] allocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                for (int i = 0; i < queries.length; i++) {
                    try (RecordCursorFactory factory = select(queries[i])) {
                        for (int pass = 0; pass < 8; pass++) {
                            final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                            long rows;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                rows = countRows(cursor);
                            }
                            if (pass > 1) {
                                allocated[i] = Math.min(allocated[i], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                            Assert.assertEquals(winners[i], rows);
                        }
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertEquals(winners[i], countRows(cursor));
                            evidence = metrics.metrics();
                        }
                        Assert.assertEquals(winners[i], evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
                // 12 batches more, of 2_048 rows each, so an allocation per batch or row would take kilobytes
                Assert.assertTrue(allocated[0] + " then " + allocated[1], allocated[1] <= allocated[0] + 1_024);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestByLocatorCancelledAtEachCheckReleasesEverything() throws Exception {
        // LATEST ON reads the whole scan before its first row, then reads its 3_000 winners back as it emits them, in two
        // batches: v, of 100 to 160 characters or NULL, is wide enough to keep by locator. The test trips each check of the
        // breaker before the first row in turn, then each check after it: each execution fails with the cancellation, with
        // no row or with the rows of the batches it emitted before the check, and releases what it held, and the factory
        // then runs again
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a, (x % 3_000)::INT k, rnd_varchar(100, 160, 1) v, timestamp_sequence(0, 60_000_000) ts "
                    + "FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT a, k, v, ts FROM t LATEST ON ts PARTITION BY k";
            final int rowCount = 3_000;
            final AtomicBoolean isEmitting = new AtomicBoolean();
            final AtomicInteger scanChecks = new AtomicInteger();
            final AtomicInteger emittingChecks = new AtomicInteger();
            final AtomicInteger scanCancelAt = new AtomicInteger();
            final AtomicInteger emittingCancelAt = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    final boolean isCancelling = isEmitting.get()
                            ? emittingChecks.incrementAndGet() == emittingCancelAt.get()
                            : scanChecks.incrementAndGet() == scanCancelAt.get();
                    if (isCancelling) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }
            });
            try {
                assertExplainContains(sql, expectedReadDetail());
                final StringSink expected = new StringSink();
                printMapped(sql, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    int scanCancellations = 0;
                    for (int at = 1; ; at++) {
                        scanCancelAt.set(at);
                        final long rows = cancelledRows(factory, isEmitting, scanChecks, emittingChecks);
                        if (rows < 0) {
                            break;
                        }
                        Assert.assertEquals(0, rows);
                        scanCancellations++;
                    }
                    Assert.assertTrue(scanCancellations > 0);
                    // a check after the first row stops the emission after a batch it read back: the first, or the
                    // last, before the end is reported
                    int midEmissionCancellations = 0;
                    scanCancelAt.set(0);
                    for (int at = 1; ; at++) {
                        emittingCancelAt.set(at);
                        final long rows = cancelledRows(factory, isEmitting, scanChecks, emittingChecks);
                        if (rows < 0) {
                            break;
                        }
                        Assert.assertTrue("rows " + rows, rows == BatchRuntime.BATCH_ROW_COUNT || rows == rowCount);
                        midEmissionCancellations += rows == BatchRuntime.BATCH_ROW_COUNT ? 1 : 0;
                    }
                    Assert.assertTrue(midEmissionCancellations > 0);
                    // the factory runs again without a cancellation, and reads each winner back once
                    emittingCancelAt.set(0);
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(factory.getMetadata(), actual);
                    final PlanAnalysis evidence;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                        evidence = metrics.metrics();
                    }
                    TestUtils.assertEquals(expected, actual);
                    Assert.assertEquals(rowCount, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testLatestByLocatorCancelledWhileReadBackIsHeldReleasesEverything() throws Exception {
        // the read of the read-back of the first batch LATEST ON emits is in flight as the query ends: closed by its
        // consumer, which polls under a task wait, or cancelled while the read-back waits for it in place, the query lets
        // go of the window, which the read frees as it completes, and of the files, and the table reads again
        final ReadBackFiles ff = new ReadBackFiles("held~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE held AS (SELECT x a, (x % 700)::INT k, rpad(x::VARCHAR, 300, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, k, v, ts FROM held LATEST ON ts PARTITION BY k";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlCompiler compiler = engine.getSqlCompiler(); ReleasedWindows released = new ReleasedWindows(engine)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                for (boolean isPolled : new boolean[]{true, false}) {
                    breaker.reset();
                    ff.holdReadBack(false);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        try {
                            if (isPolled) {
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                                }));
                                while (!ff.isEntered()) {
                                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                                }
                            } else {
                                final CountDownLatch cancelled = new CountDownLatch(1);
                                final Thread canceller = new Thread(() -> {
                                    try {
                                        ff.awaitEntered();
                                        breaker.cancel();
                                    } catch (Throwable th) {
                                        throw new AssertionError(th);
                                    } finally {
                                        cancelled.countDown();
                                    }
                                });
                                canceller.start();
                                try {
                                    countRows(cursor);
                                    Assert.fail("expected the cancellation");
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isInterruption());
                                } finally {
                                    Assert.assertTrue(cancelled.await(60, TimeUnit.SECONDS));
                                    canceller.join();
                                }
                            }
                        } catch (Throwable th) {
                            ff.releaseHold();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the query lets go of the window whose read the pool holds, which the query's memory still
                        // charges, and which the read frees as it completes
                        cursor.close();
                        Assert.assertTrue(released.isInFlight());
                        Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() > 0);
                        ff.releaseHold();
                        released.awaitSettled();
                        Assert.assertEquals(0, tracker.getUsed());
                    } finally {
                        ff.reset();
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                breaker.reset();
                assertMatchesMapped(compiler, sqlExecutionContext, sql);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testLatestByLocatorKeepsNoWindowAndCopiesNoValue() throws Exception {
        // LATEST ON reads lw newest first, and the filter drops the newest row of a third of its 10_000 keys, whose second
        // newest rows win one in three rows of the middle third of the table, each alone in its run of rows. Kept in the
        // window it came from, such a winner held the window, 3.8 MB for a value of 1 KiB, past twice its bytes and 1 MiB,
        // and moved to the copy at once, copying its value, 2_667 times. Kept by locator, the winners move no row out of a
        // window and copy no value of variable size, and LATEST ON reads the 10_000 winners back as it emits them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lw AS (SELECT x, (x % 10_000)::INT k, ('s' || (x % 50))::SYMBOL s, lpad(x::VARCHAR, 512, 'z') payload,"
                    + " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final AtomicLong copied = new AtomicLong();
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT * FROM lw WHERE x % 3 <> 1 LATEST ON ts PARTITION BY k",
                        "SELECT * FROM lw LATEST ON ts PARTITION BY k"
                }) {
                    final StringSink expected = new StringSink();
                    printMapped(compiler, sqlExecutionContext, sql, expected);
                    copied.set(0);
                    hooks.setRetainedCopyObserver(copied::addAndGet);
                    final PlanAnalysis evidence;
                    try {
                        evidence = readEvidence(compiler, sqlExecutionContext, sql, expected);
                    } finally {
                        hooks.setRetainedCopyObserver(null);
                    }
                    Assert.assertEquals(sql, 0, copied.get());
                    Assert.assertEquals(sql, 10_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
        });
    }

    @Test
    public void testLatestByLocatorMatchesMapped() throws Exception {
        // the latest rows keep their columns of variable size by locator, and LATEST ON reads them back from the column
        // files as it emits its winners: values of every type of variable size, NULL and empty ones, 4-byte UTF-8, and a
        // column added after the first rows, which the partitions before it hold no file of; keys of an INT and of
        // variable size, SYMBOL keys read newest first, every key and listed ones, a late filter, a derived input, whose
        // hash partitions choose the latest rows, a backward scan, one partition, an empty table and one row. An indexed
        // SYMBOL reads the rows of its keys through the index over mapped frames, whose rows the latest rows keep. The
        // values of vn, NULL, empty and 4-byte UTF-8 too, are too narrow to read back, see IoRetainedRows.LOCATED_MIN_WIDTH:
        // the latest rows copy them, beside the located columns or alone
        keepFileValuesWide();
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (SELECT
                        x a,
                        (x * 7_919 % 1_000)::INT k,
                        ('s' || (x % 37))::SYMBOL s,
                        ('i' || (x % 23))::SYMBOL i,
                        CASE WHEN x % 11 = 0 THEN NULL WHEN x % 11 = 1 THEN '' WHEN x % 11 = 2 THEN '\uD83D\uDE00' || x
                            ELSE rpad('v' || x, 20 + (x % 300)::INT, '\u00e9') END v,
                        CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN '' ELSE 's' || x || rpad('', 40 + 2 * (x % 20)::INT, '\uD834\uDD1E') END::STRING str,
                        rnd_bin(64, 160, 4) b,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, x * 0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] END arr,
                        CASE WHEN x % 9 = 0 THEN NULL WHEN x % 9 = 1 THEN '' ELSE '\uD83D\uDE00' || (x % 100) END vn,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(3_000)), INDEX(i) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("ALTER TABLE t ADD COLUMN late VARCHAR", context);
            engine.execute("""
                    INSERT INTO t SELECT 3_000 + x, (x * 31 % 1_000)::INT, 's' || (x % 37), 'i' || (x % 23), rpad('w' || x, 90, 'w'),
                        rpad('s' || x, 50, 's'), rnd_bin(64, 96, 0), ARRAY[-x::DOUBLE, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0], 'n' || (x % 10),
                        '2024-01-21T21:00'::TIMESTAMP + x * 600_000_000, CASE WHEN x % 4 = 0 THEN NULL ELSE rpad('late ' || x, 100, '!') END
                    FROM long_sequence(500)
                    """, context);
            engine.execute("CREATE TABLE e (a LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            // one row, whose value of 70 bytes the latest rows keep by locator
            engine.execute("CREATE TABLE o AS (SELECT 7L a, rpad('one', 70, '!') v, '2024-01-01'::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String emptyExpected = "a\tv\tts\n";
            final String oneExpected = "a\tv\tts\n7\t" + rpadChar("one", 70, '!') + "\t2024-01-01T00:00:00.000000Z\n";
            final String[] shapes = {
                    "SELECT * FROM t LATEST ON ts PARTITION BY k",
                    "SELECT a, k, v, late, ts FROM t WHERE a % 3 <> 1 LATEST ON ts PARTITION BY k",
                    "SELECT a, k, v, vn, ts FROM t LATEST ON ts PARTITION BY k",
                    // a BINARY, and an array, of the only located column
                    "SELECT a, k, b, ts FROM t LATEST ON ts PARTITION BY k",
                    "SELECT a, k, arr, vn, ts FROM t LATEST ON ts PARTITION BY k",
                    "SELECT a, v, str, ts FROM t LATEST ON ts PARTITION BY v",
                    "SELECT a, k, s, str, ts FROM t LATEST ON ts PARTITION BY k, str",
                    "SELECT a, s, v, b, ts FROM t LATEST ON ts PARTITION BY s",
                    "SELECT a, s, v, arr, ts FROM t WHERE s IN ('s3', 's17', 's40') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM (SELECT a, k, v, arr, ts FROM t WHERE a > 0) LATEST ON ts PARTITION BY k",
                    "SELECT * FROM (SELECT a, k, v, ts FROM t ORDER BY ts DESC) LATEST ON ts PARTITION BY k",
                    // one partition, and only the rows of the column added after the others
                    "SELECT a, k, v, str, ts FROM t WHERE ts IN '2024-01-03' LATEST ON ts PARTITION BY k",
                    "SELECT a, k, late, ts FROM t WHERE ts > '2024-01-21T21' LATEST ON ts PARTITION BY k",
                    "SELECT a, v, ts FROM e LATEST ON ts PARTITION BY a",
                    "SELECT a, v, ts FROM o LATEST ON ts PARTITION BY a"
            };
            overPartitionFormats(engine, compiler, context, "t", () -> {
                for (String sql : shapes) {
                    if (sql.contains("FROM e ")) {
                        assertMatchesMappedAndExpected(compiler, context, sql, emptyExpected);
                    } else if (sql.contains("FROM o ")) {
                        assertMatchesMappedAndExpected(compiler, context, sql, oneExpected);
                    } else {
                        assertMatchesMapped(compiler, context, sql);
                    }
                    // LATEST ON reads each winner it emits back once
                    Assert.assertEquals(sql, mappedRowCount(compiler, context, sql), readEvidence(compiler, context, sql).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            });
            // the index read lists keys without a row in the interval, or in the table, too: verify against independent
            // explicit-scan / Java-computed winners rather than mapped-vs-mapped
            final String allIndexedSql = "SELECT a, i, v, b, ts FROM t LATEST ON ts PARTITION BY i";
            final StringSink allIndexedExpected = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context,
                    "SELECT a, i, v, b, ts FROM t WHERE a >= 3478", allIndexedExpected));
            assertMatchesExpected(compiler, context, allIndexedSql, allIndexedExpected, ScanRead.MAPPED);
            Assert.assertEquals(allIndexedSql, 0, readEvidence(compiler, context, allIndexedSql, allIndexedExpected).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));

            final String listedIndexedSql = "SELECT a, i, v, late, ts FROM t WHERE i IN ('i3', 'i9') LATEST ON ts PARTITION BY i";
            final String listedIndexedExpected = "a\ti\tv\tlate\tts\n"
                    + "3486\ti3\t" + rpadChar("w486", 90, 'w') + "\t" + rpadChar("late 486", 100, '!') + "\t2024-01-25T06:00:00.000000Z\n"
                    + "3492\ti9\t" + rpadChar("w492", 90, 'w') + "\t\t2024-01-25T07:00:00.000000Z\n";
            assertMatchesExpected(compiler, context, listedIndexedSql, listedIndexedExpected, ScanRead.MAPPED);
            Assert.assertEquals(listedIndexedSql, 0, readEvidence(compiler, context, listedIndexedSql, listedIndexedExpected).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));

            final String earlyIndexedSql = "SELECT a, i, v, ts FROM t WHERE i IN ('i3', 'i9', 'i99') AND ts < '2024-01-01T01' LATEST ON ts PARTITION BY i";
            final String earlyIndexedExpected = "a\ti\tv\tts\n"
                    + "3\ti3\t" + rpadChar("v3", 23, '\u00e9') + "\t2024-01-01T00:20:00.000000Z\n";
            assertMatchesExpected(compiler, context, earlyIndexedSql, earlyIndexedExpected, ScanRead.MAPPED);
            Assert.assertEquals(earlyIndexedSql, 0, readEvidence(compiler, context, earlyIndexedSql, earlyIndexedExpected).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));

            // rows of columns of fixed size alone, or of values too narrow to read back, and the rows of a SAMPLE BY, which
            // no scan delivers, are copied
            for (String sql : new String[]{
                    "SELECT a, k, s, ts FROM t LATEST ON ts PARTITION BY k",
                    "SELECT a, k, vn, ts FROM t LATEST ON ts PARTITION BY k",
                    "SELECT a, vn, ts FROM t LATEST ON ts PARTITION BY vn"
            }) {
                assertMatchesMapped(compiler, context, sql);
                Assert.assertEquals(sql, 0, readEvidence(compiler, context, sql).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
            }
            assertMatchesMapped(compiler, context, "SELECT * FROM (SELECT ts, k, count() c FROM t SAMPLE BY 1d ALIGN TO FIRST OBSERVATION)"
                    + " LATEST ON ts PARTITION BY k");
            // a SPLICE JOIN reads the mapped files, as the other joins by time do
            final StringSink spliceExpected = new StringSink();
            spliceExpected.put("a\tv\ta1\tv1\n");
            final String ov = rpadChar("one", 70, '!');
            for (int x = 1; x <= 3_000; x++) {
                final String tv;
                if (x % 11 == 0 || x % 11 == 1) {
                    tv = "";
                } else if (x % 11 == 2) {
                    tv = "\uD83D\uDE00" + x;
                } else {
                    tv = rpadChar("v" + x, 20 + (x % 300), '\u00e9');
                }
                spliceExpected.put("7\t").put(ov).put('\t').put(x).put('\t').put(tv).put('\n');
            }
            for (int x = 1; x <= 500; x++) {
                spliceExpected.put("7\t").put(ov).put('\t').put(3_000 + x).put('\t').put(rpadChar("w" + x, 90, 'w')).put('\n');
            }
            assertMatchesExpected(compiler, context, "SELECT o.a, o.v, t.a, t.v FROM o SPLICE JOIN t", spliceExpected, ScanRead.MAPPED);
        });
    }

    @Test
    public void testLatestByLocatorReadBackFailureSurfacesAndTableStillReads() throws Exception {
        // the open, or a read, of a file the read-back of the winners opens after the scan read the table fails: the query
        // fails with the error, the read-back lets go of what it held, and the table reads again
        final ReadBackFiles ff = new ReadBackFiles("lrb~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE lrb AS (SELECT x a, (x % 700)::INT k, rpad(x::VARCHAR, 300, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, k, v, ts FROM lrb LATEST ON ts PARTITION BY k";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isOpenFailing : new boolean[]{true, false}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        ff.failReadBack(isOpenFailing);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            countRows(cursor);
                            Assert.fail("expected the read-back to fail");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), isOpenFailing ? "could not open column file" : "could not read column file");
                            TestUtils.assertContains(e.getFlyweightMessage(), isOpenFailing ? "v.d" : "column=v");
                        } finally {
                            ff.reset();
                        }
                        Assert.assertTrue(ff.isFailed());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    assertMatchesMapped(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testLatestByLocatorResumesFromWaitsAtEachStep() throws Exception {
        // a wait before every other step of every stage of every pipeline, the emission of LATEST ON included, and the
        // waits of its read-backs for their opens and reads, which the consumer's task wait takes: LATEST ON continues each
        // read-back where the wait left it, and returns the mapped scan's rows, with reads inline and on the pool
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, (x * 7_919 % 5_000)::INT k, ('s' || (x % 37))::SYMBOL s,
                        rpad(x::VARCHAR, 20 + (x % 200)::INT, 'v')::VARCHAR v, timestamp_sequence('2024-01-01', 30_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    "SELECT a, k, v, ts FROM t LATEST ON ts PARTITION BY k",
                    "SELECT a, k, v, ts FROM t WHERE a % 3 <> 0 LATEST ON ts PARTITION BY k",
                    "SELECT a, s, v, ts FROM t LATEST ON ts PARTITION BY s",
                    "SELECT * FROM (SELECT a, k, v, ts FROM t WHERE a > 0) LATEST ON ts PARTITION BY k"
            };
            for (int workers : new int[]{0, 2}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
                // the read pool starts again with the worker count of the test
                engine.clear();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (String sql : queries) {
                        final StringSink expected = new StringSink();
                        printMapped(sql, expected);
                        final AtomicLong injected = new AtomicLong();
                        final StringSink actual = new StringSink();
                        final PlanAnalysis evidence = injectedRows(sql, injected, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                        Assert.assertTrue(sql, injected.get() > 0);
                        Assert.assertEquals(sql, mappedRowCount(compiler, sqlExecutionContext, sql), evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
            }
        });
    }

    @Test
    public void testLatestByLocatorRetriesTheBatchWhoseReadBackWaits() throws Exception {
        // the first read of the read-back of the 5_000 winners is held while the consumer polls under a task wait: the
        // emission waits for it with the rows of its first batch, and once it completes publishes that batch, then the
        // two after it, and reads each winner back once
        final ReadBackFiles ff = new ReadBackFiles("retry~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE retry AS (SELECT x a, (x * 7_919 % 5_000)::INT k, rpad(x::VARCHAR, 20 + (x % 200)::INT, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 30_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, k, v, ts FROM retry LATEST ON ts PARTITION BY k";
            final StringSink expected = new StringSink();
            printMapped(sql, expected);
            ff.holdReadBack(false);
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = select(sql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                }));
                CursorPrinter.println(factory.getMetadata(), actual);
                boolean isReleased = false;
                for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                    Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                    if (!isReleased && ff.isEntered()) {
                        // the emission waits for the read of its first batch, of which it published nothing
                        Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                        Assert.assertEquals(0, result.remaining());
                        ff.releaseHold();
                        isReleased = true;
                    }
                    while (result.remaining() > 0) {
                        CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                    }
                }
                Assert.assertTrue(isReleased);
                Assert.assertEquals(5_000, metrics.get(PlanAnalysis.Metric.REFETCHED_ROWS));
            } finally {
                ff.reset();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            TestUtils.assertEquals(expected, actual);
            Assert.assertEquals(0, engine.getBusyReaderCount());
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testLatestByLocatorScanReadsWhatChoosesTheWinnersFirst() throws Exception {
        // LATEST ON chooses its winners by k, a VARCHAR of 80 bytes a row that it keeps by locator, by ts and by the
        // filter's f: the scan reads those and a, which the latest rows copy, and leaves v, which they keep by locator, to
        // the read-back alone, which reads v and k of the winners. k is read twice, by the scan to choose and by the
        // read-back for the winners
        final ReadBackFiles ff = new ReadBackFiles("lk~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE lk AS (SELECT x a, (x % 3)::INT f, rpad('k' || (x % 100), 80, 'k')::VARCHAR k, ('s' || (x % 10))::SYMBOL s,
                        rpad(x::VARCHAR, 1_000, 'v')::VARCHAR v, timestamp_sequence('2024-01-01', 3_600_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // over the table, which reads newest first, the first row of a key wins whatever its timestamp; over a
                // derived input, the timestamp chooses the winners too
                for (String sql : new String[]{
                        "SELECT a, k, v, ts FROM lk LATEST ON ts PARTITION BY k",
                        "SELECT a, k, v, ts FROM lk WHERE f <> 1 LATEST ON ts PARTITION BY k",
                        "SELECT * FROM (SELECT a, k, v, ts FROM lk WHERE f <> 1) LATEST ON ts PARTITION BY k"
                }) {
                    final StringSink expected = new StringSink();
                    printMapped(compiler, sqlExecutionContext, sql, expected);
                    assertMatchesExpected(compiler, sqlExecutionContext, sql, expected);
                    ff.reset();
                    final PlanAnalysis evidence = batchEvidence(compiler, sql, expected);
                    Assert.assertEquals(sql, 100, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    final int scanOpens = ff.opens("ts.d");
                    Assert.assertTrue(sql, scanOpens > 0);
                    Assert.assertEquals(sql, scanOpens, ff.opens("a.d"));
                    Assert.assertEquals(sql, sql.contains("WHERE") ? scanOpens : 0, ff.opens("f.d"));
                    Assert.assertEquals(sql, scanOpens + evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("k.d"));
                    Assert.assertEquals(sql, scanOpens + evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("k.i"));
                    Assert.assertEquals(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("v.d"));
                    Assert.assertEquals(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("v.i"));
                    Assert.assertEquals(sql, 0, ff.readBytes("v.d", false) + ff.readBytes("v.i", false));
                    Assert.assertTrue(sql, ff.readBytes("k.d", false) > 0);
                    Assert.assertTrue(sql, ff.readBytes("k.d", true) > 0);
                    // the scan reads what its windows ask for, and the read-back what its fetches ask for, of k and v
                    Assert.assertEquals(sql, ff.readBytes(false), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
                    Assert.assertEquals(sql, ff.readBytes(true), evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES));
                    Assert.assertEquals(sql, ff.readBytes("k.d", true) + ff.readBytes("k.i", true) + ff.readBytes("v.d", true)
                            + ff.readBytes("v.i", true), evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES));
                    if (!isDirect && !sql.contains("WHERE")) {
                        // through the page cache every window reads the bytes of its rows of a, k and ts, as the files
                        // hold them
                        Assert.assertEquals(sql, columnFileBytes(engine, "lk", "a") + columnFileBytes(engine, "lk", "k")
                                + columnFileBytes(engine, "lk", "ts"), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
                    }
                }
                // over SYMBOL keys the table reads newest first, and the first row of a key wins whatever its timestamp: the
                // scan reads s and a to choose and copy the winners of the 10 symbols, and leaves v to the read-back
                final String sql = "SELECT a, s, v FROM lk LATEST ON ts PARTITION BY s";
                final StringSink expected = new StringSink();
                printMapped(compiler, sqlExecutionContext, sql, expected);
                assertMatchesExpected(compiler, sqlExecutionContext, sql, expected);
                ff.reset();
                final PlanAnalysis evidence = batchEvidence(compiler, sql, expected);
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                Assert.assertTrue(ff.opens("s.d") > 0);
                Assert.assertEquals(ff.opens("s.d"), ff.opens("a.d"));
                Assert.assertEquals(evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("v.d"));
                Assert.assertEquals(0, ff.readBytes("v.d", false) + ff.readBytes("v.i", false));
                Assert.assertEquals(ff.readBytes(true), evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES));
            }
        });
    }

    @Test
    public void testLatestByLocatorSizesItsBatchesWithTheirReadBack() throws Exception {
        // under a memory limit a batch LATEST ON emits takes no more than its share of the limit, an eighth of it at most,
        // with the windows that read the values of its winners back: batches of 2_048 winners of 3 KB values took 6 MB,
        // three times the share of a 16 MiB limit, and their windows on top
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE lt AS (SELECT x, (x % 4_000)::INT k, rpad(x::VARCHAR, 3_000, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 60_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final long limit = 16L << 20;
            final long share = limit / 8;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT * FROM lt LATEST ON ts PARTITION BY k",
                        "SELECT * FROM lt WHERE x % 3 <> 1 LATEST ON ts PARTITION BY k"
                }) {
                    final IntList batches = new IntList();
                    final PlanAnalysis evidence = limitedEvidence(compiler, sqlExecutionContext, sql, limit, batches, false);
                    Assert.assertEquals(sql, 4_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    // a winner's values take the 3_000 bytes of v and its 16-byte aux entry at the least
                    for (int i = 0, n = batches.size(); i < n; i++) {
                        Assert.assertTrue(sql + ": " + batches, batches.getQuick(i) <= share / (3_000 + 16));
                    }
                    // a batch rounds to whole rows of the bytes the batch before it measured
                    Assert.assertTrue(sql + ": batch " + evidence.getMetric(PlanAnalysis.Metric.EMITTED_BATCH_BYTES) + ", share " + share,
                            evidence.getMetric(PlanAnalysis.Metric.EMITTED_BATCH_BYTES) > 0 && evidence.getMetric(PlanAnalysis.Metric.EMITTED_BATCH_BYTES) <= share + share / 8);
                }
            }
        });
    }

    @Test
    public void testLimitEndsWhileReadAheadIsHeld() throws Exception {
        // the read of the window the driver reads ahead, past the first window, which holds the rows of the LIMIT. The
        // driver starts it as it serves the first window once it waited for that window's read, which the facade holds
        // until the driver waited: a driver that found the first window read would serve it at once, and start the
        // window ahead only in a later call, which the LIMIT may end the query before
        final HeldRead ff = new HeldRead("waited~", "x.d", 1);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(20_000))");
            final String sql = "SELECT x FROM waited WHERE x % 2 = 0 LIMIT 5";
            // one driver, which the consumer's thread runs in its polls, as no worker runs drivers
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
            ) {
                // one morsel
                context.changePageFrameSizes(1_000_000, 1_000_000);
                for (boolean isReadFailing : new boolean[]{false, true}) {
                    ff.hold(isReadFailing);
                    ff.holdFirstReadBelow();
                    MemoryTracker tracker = null;
                    final ReleasedWindows released = new ReleasedWindows(engine);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final RecordCursor cursor = factory.getCursor(context);
                        try {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            final StringSink rows = new StringSink();
                            ResultBatch.Status status;
                            while ((status = result.poll()) != ResultBatch.Status.END) {
                                if (status == ResultBatch.Status.FAILED) {
                                    throw result.getFailure();
                                }
                                // the driver runs in the polls: the poll that submitted the read of the first window
                                // returned once the driver found the read in flight and waited for it
                                if (ff.isFirstReadBelowHeld()) {
                                    ff.releaseFirstReadBelow();
                                }
                                while (result.remaining() > 0) {
                                    rows.put(result.nextRow().getLong(0)).put('\n');
                                }
                            }
                            TestUtils.assertEquals("2\n4\n6\n8\n10\n", rows);
                            // the query ended while the pool holds the read of the window ahead, the rest of the rows,
                            // which no thread waits for: it asks for x from its aligned offset to the aligned end of the
                            // file, into a window the query's memory charges
                            ff.awaitEntered();
                            final long fileEnd = (20_000L * Long.BYTES + alignment() - 1) / alignment() * alignment();
                            Assert.assertEquals(fileEnd - ff.heldOffset, ff.heldSize);
                            tracker = context.getMemoryTracker();
                            Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() >= ff.heldSize);
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the read frees the window as it completes, after the close, and a read that failed fails
                        // nothing
                        closeWhileReadIsHeld(cursor, ff, released, tracker);
                    } finally {
                        released.close();
                        ff.release();
                        TaskWait.enter(previous);
                        context.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    // the comparison's executions end at the LIMIT too: the reads of the windows they let go of complete
                    // before the facade holds a read again, which would otherwise hold one of those
                    try (ReleasedWindows compared = new ReleasedWindows(engine)) {
                        assertMatchesMappedAndExpected(compiler, context, sql, "x\n2\n4\n6\n8\n10\n");
                        compared.awaitSettled();
                    }
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testLimitsMatchMapped() throws Exception {
        runParallel((engine, compiler, context) -> {
            final TestUtils.LeakProneCode shapes = () -> {
                for (String limit : new String[]{"1", "0", "-1", "-25", "10, 20", "1_499, 1_502", "2_990, 4_000", "-30, -10", "5_000"}) {
                    assertMatchesMapped(compiler, context, "SELECT * FROM t LIMIT " + limit);
                    assertMatchesMapped(compiler, context, "SELECT * FROM t ORDER BY ts DESC LIMIT " + limit);
                }
            };
            createWideTable(engine, context, 3_000);
            shapes.run();
            // two partitions more, of as many rows: some limits then end in the second one
            engine.execute("INSERT INTO t SELECT a + 3_000 * y, k, v, s, b, arr, dateadd('h', y, ts) FROM t CROSS JOIN (SELECT x::INT y FROM long_sequence(2))", context);
            overPartitionFormats(engine, compiler, context, "t", shapes);
        });
    }

    @Test
    public void testMorselsFollowThePageFrameRowLimit() throws Exception {
        final Set<Long> columnFds = ConcurrentHashMap.newKeySet();
        final AtomicInteger columnReads = new AtomicInteger();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public boolean close(long fd) {
                columnFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (columnFds.contains(fd)) {
                    columnReads.incrementAndGet();
                }
                return super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "framed~") && Utf8s.endsWithAscii(name, "x.d")) {
                    columnFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE framed AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(1_024)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final StringSink expectedDesc = new StringSink();
            expectedDesc.put("x\n");
            for (int x = 1_024; x >= 1; x--) {
                expectedDesc.put(x).put('\n');
            }
            final String[][] shapes = {
                    {"SELECT sum(x) FROM framed", "sum\n524800\n"},
                    {"SELECT x FROM framed ORDER BY ts DESC", expectedDesc.toString()}
            };
            context.changePageFrameSizes(64, 64);
            try {
                for (String[] shape : shapes) {
                    final String sql = shape[0];
                    final StringSink mapped = new StringSink();
                    printMapped(compiler, context, sql, mapped);
                    TestUtils.assertEquals(sql, shape[1], mapped);
                    columnReads.set(0);
                    assertMatchesExpected(compiler, context, sql, shape[1]);
                    // each of the two executions reads every page frame of 64 rows, a morsel of its own, at once
                    Assert.assertEquals(sql, 2 * 16, columnReads.get());
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testMorselsLieInThePageFramesOfTheExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t ADD COLUMN y LONG");
            execute("INSERT INTO t SELECT 1_000 + x, ((1_000 + x) * 1_000_000)::TIMESTAMP, x FROM long_sequence(1_048)");
            final StringSink expectedXyFwd = new StringSink();
            expectedXyFwd.put("x\ty\n");
            for (int x = 1; x <= 2_048; x++) {
                expectedXyFwd.put(x).put('\t');
                if (x <= 1_000) {
                    expectedXyFwd.put("null");
                } else {
                    expectedXyFwd.put(x - 1_000);
                }
                expectedXyFwd.put('\n');
            }
            final StringSink expectedXyBwd = new StringSink();
            expectedXyBwd.put("x\ty\n");
            for (int x = 2_048; x >= 1; x--) {
                expectedXyBwd.put(x).put('\t');
                if (x <= 1_000) {
                    expectedXyBwd.put("null");
                } else {
                    expectedXyBwd.put(x - 1_000);
                }
                expectedXyBwd.put('\n');
            }
            final StringSink expectedXFwd = new StringSink();
            expectedXFwd.put("x\n");
            for (int x = 1; x <= 2_048; x++) {
                expectedXFwd.put(x).put('\n');
            }
            final StringSink expectedXBwd = new StringSink();
            expectedXBwd.put("x\n");
            for (int x = 2_048; x >= 1; x--) {
                expectedXBwd.put(x).put('\n');
            }
            // a scan of mapped frames splits the partition's 2_048 rows into frames of 64, and ends one at the top of y,
            // at row 1_000, where the next begins; a batch never spans two morsels
            final IntList forward = new IntList();
            final IntList backward = new IntList();
            final IntList whole = new IntList();
            for (int i = 0; i < 32; i++) {
                whole.add(64);
            }
            for (int i = 0; i < 15; i++) {
                forward.add(64);
            }
            forward.add(40);
            for (int i = 0; i < 16; i++) {
                forward.add(64);
                backward.add(64);
            }
            forward.add(24);
            backward.add(24);
            for (int i = 0; i < 15; i++) {
                backward.add(64);
            }
            backward.add(40);
            sqlExecutionContext.changePageFrameSizes(64, 64);
            try {
                assertBatches("SELECT x, y FROM t", forward, expectedXyFwd);
                assertBatches("SELECT x, y FROM t ORDER BY ts DESC", backward, expectedXyBwd);
                // a scan that does not read y has no top to end a frame at
                assertBatches("SELECT x FROM t", whole, expectedXFwd);
                assertBatches("SELECT x FROM t ORDER BY ts DESC", whole, expectedXBwd);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // a frame of 150_000 rows holds a morsel of 131_072 rows, the most a morsel takes, and one of the rest
            execute("CREATE TABLE big AS (SELECT x, (x * 1_000)::TIMESTAMP ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final StringSink expectedBigFwd = new StringSink();
            expectedBigFwd.put("x\n");
            for (int x = 1; x <= 300_000; x++) {
                expectedBigFwd.put(x).put('\n');
            }
            final StringSink expectedBigBwd = new StringSink();
            expectedBigBwd.put("x\n");
            for (int x = 300_000; x >= 1; x--) {
                expectedBigBwd.put(x).put('\n');
            }
            final IntList frames = new IntList();
            for (int frame = 0; frame < 2; frame++) {
                for (int i = 0; i < 131_072 / 2_048 + 18_928 / 2_048; i++) {
                    frames.add(2_048);
                }
                frames.add(18_928 % 2_048);
            }
            sqlExecutionContext.changePageFrameSizes(150_000, 150_000);
            try {
                assertBatches("SELECT x FROM big", frames, expectedBigFwd);
                assertBatches("SELECT x FROM big ORDER BY ts DESC", frames, expectedBigBwd);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOpenFailureFailsQueryAndTableStillReads() throws Exception {
        final AtomicInteger failures = new AtomicInteger(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                return isTarget(name) && failures.getAndDecrement() > 0 ? -1 : super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                return isTarget(name) && failures.getAndDecrement() > 0 ? -1 : super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return isTarget(name) && failures.getAndDecrement() > 0 ? -1 : super.openRONoCache(name);
            }

            private boolean isTarget(LPSZ name) {
                return Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, "v.i");
            }
        };
        assertFailureThenRecovery(ff, "could not open column file [path=");
    }

    @Test
    public void testOpenFailureKeepsItsErrorWhenCloseFails() throws Exception {
        // the partition opens the data file of a, then fails to open the aux file of v, and the close of a's file, which
        // closes it all the same, fails too
        final AtomicInteger openFailures = new AtomicInteger(1);
        final AtomicBoolean isCloseFailed = new AtomicBoolean();
        final Set<Long> closingFds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean isClosed = super.close(fd);
                return isClosed && !(closingFds.remove(fd) && isCloseFailed.compareAndSet(false, true));
            }

            @Override
            public long openRO(LPSZ name) {
                return isFile(name, "v.i") && openFailures.getAndDecrement() > 0 ? -1 : track(super.openRO(name), name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                return isFile(name, "v.i") && openFailures.getAndDecrement() > 0 ? -1 : track(super.openRODirect(name), name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return isFile(name, "v.i") && openFailures.getAndDecrement() > 0 ? -1 : track(super.openRONoCache(name), name);
            }

            private boolean isFile(LPSZ name, String file) {
                return Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, Files.SEPARATOR + file);
            }

            private long track(long fd, LPSZ name) {
                if (isFile(name, "a.d")) {
                    closingFds.add(fd);
                }
                return fd;
            }
        };
        // the driver's failure reaches the consumer as its message alone, which the close failure must not replace
        assertFailureThenRecovery(ff, "could not open column file [path=");
        Assert.assertTrue(isCloseFailed.get());
    }

    @Test
    public void testOpenWaitSuspendsWhenScanBoundReadsBesideReads() throws Exception {
        // the facade holds no read: the sub-query reads its columns in place
        final HeldReads ff = new HeldReads("~", ".d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            // a scan's sub-query bound keeps no rows, so it reads its sub-query in place: the sub-query's open, which
            // waits, suspends the scan's open at its wait, and the consumer's sink receives the WAL wait, as for every
            // other wait of an open; the explicit reads of the sub-query and of the scan go on once the wait fires
            final String sql = "SELECT v FROM w WHERE ts BETWEEN 5::TIMESTAMP AND (SELECT max(ts) FROM w WHERE v IN "
                    + "(CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3))";
            assertExplainContains(sql, expectedReadDetail());
            execute("INSERT INTO waiting VALUES (1)");
            drainWalQueue();
            final StringSink expected = new StringSink();
            printMapped(sql, expected);
            execute("INSERT INTO waiting VALUES (1)");
            final StringSink suspended = new StringSink();
            Assert.assertEquals(1, countWaits(pollWaits(sqlExecutionContext, sql, ff, suspended, AbstractCairoTest::drainWalQueue), WAL_WAIT));
            TestUtils.assertEquals(sql, expected, suspended);
            // the next execution reads the applied WAL, and waits for no transaction, whatever its reads wait for
            final StringSink actual = new StringSink();
            Assert.assertEquals(0, countWaits(pollWaits(sqlExecutionContext, sql, ff, actual, AbstractCairoTest::drainWalQueue), WAL_WAIT));
            TestUtils.assertEquals(sql, expected, actual);
        });
    }

    @Test
    public void testOpenWaitReadsSubqueryOnceBesideReadWaits() throws Exception {
        final HeldReads ff = new HeldReads("~", ".d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            // the sub-query, read before the wait, counts its rows: the step that runs again after the wait keeps the
            // value it read, so the sub-query reads its 50 rows once, as a mapped scan reads them, however its reads wait
            final String[] queries = {
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v, v < (SELECT max(v) FROM w WHERE test_latched_counter()) l, v IN (" + waits + "1 ELSE 2 END) m FROM w",
                    "SELECT v FROM w WHERE v::STRING::SYMBOL IN (SELECT v::STRING::SYMBOL FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    // the scan's intervals read the sub-query bound before the bound that waits
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w WHERE test_latched_counter())"
            };
            try {
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    TestLatchedCounterFunctionFactory.reset(null);
                    // the reads of the sub-query of the last, a bound of the scan's intervals, wait in place
                    assertOpenWaitSuspends(sql, ff, i < queries.length - 1, AbstractCairoTest::drainWalQueue);
                    // the mapped baseline reads the 50 rows of the sub-query once, and so does the explicit-read execution across its waits
                    Assert.assertEquals(sql, 2 * 50, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testOpenWaitWindowSettlesRuntimeConstantBesideReadWaits() throws Exception {
        final HeldReads ff = new HeldReads("~", ".d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            // windows that cannot repeat a call read a value fixed for the execution that waits: the stage ahead of them
            // waits for it at the first row, once, however the reads of the scan wait
            final String following = "ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING";
            final String[] queries = {
                    "SELECT v, first_value(CASE WHEN wait_wal_table('waiting') THEN 7 END) OVER (ORDER BY ts " + following + ") m FROM w",
                    "SELECT v, row_number() OVER (PARTITION BY wait_wal_table('waiting')) m FROM w",
                    "SELECT v, max(wait_wal_table('waiting')::INT + v) OVER (PARTITION BY k ORDER BY ts " + following + ") m FROM w",
                    "SELECT v, count(CASE WHEN wait_wal_table('waiting') THEN v END) OVER (PARTITION BY k ORDER BY ts " + following + ") m, "
                            + "row_number() OVER (PARTITION BY wait_wal_table('waiting')) r FROM w"
            };
            for (String sql : queries) {
                assertOpenWaitSuspends(sql, ff, true, AbstractCairoTest::drainWalQueue);
            }
            // no row reaches the window, which then reads no value and waits for no transaction
            final String empty = queries[0].replace("FROM w", "FROM w WHERE v > 100");
            ff.hold();
            final StringSink actual = new StringSink();
            Assert.assertEquals(0, countWaits(pollWaits(sqlExecutionContext, empty, ff, actual, AbstractCairoTest::drainWalQueue), WAL_WAIT));
            TestUtils.assertEquals("v\tm\n", actual);
            drainWalQueue();
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testOpenWaitsBindTargetsBesideReadWaits() throws Exception {
        final HeldReads ff = new HeldReads("~", ".d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            // a commit while an argument of an open waits: the evaluation that runs again keeps the target it bound, so
            // the scan's intervals, the bucket, the fill and a table function wait once, however the scan's reads wait
            final String[] queries = {
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO " + waits + "40::TIMESTAMP END FILL(NULL)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(LINEAR)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:00' END",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO 40::TIMESTAMP FILL(NULL) ALIGN TO CALENDAR WITH OFFSET "
                            + waits + "'00:00' END",
                    "SELECT a.x, b.v FROM long_sequence(" + waits + "2 END) a CROSS JOIN (SELECT v FROM w LIMIT 2) b",
                    "SELECT b.x, a.v FROM (SELECT v FROM w LIMIT 2) a CROSS JOIN long_sequence(" + waits + "2 END) b"
            };
            for (String sql : queries) {
                final AtomicBoolean isCommitted = new AtomicBoolean();
                assertOpenWaitSuspends(sql, ff, true, () -> {
                    drainWalQueue();
                    if (isCommitted.compareAndSet(false, true)) {
                        execute("INSERT INTO waiting VALUES (1)");
                    }
                });
                drainWalQueue();
            }
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testOpenWaitsSuspendBesideReadWaits() throws Exception {
        final HeldReads ff = new HeldReads("~", ".d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sy AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            // an open that waits for the WAL suspends at the consumer and resumes where it stopped, as the reads of the
            // scans, which the test holds until a poll waits for one, suspend it too: LIMIT bounds, arguments read when a
            // filter, a projection or an aggregate key opens, the scan's intervals, both inputs of a join, a residual,
            // an order-sensitive projection, and a step that reads a sub-query before or after its wait
            final String[] queries = {
                    "SELECT v FROM w LIMIT " + waits + "3 ELSE 4 END",
                    "SELECT v FROM w LIMIT 2, " + waits + "5 END",
                    "SELECT v FROM w LIMIT " + waits + "-3 END",
                    "SELECT v FROM w ORDER BY v DESC LIMIT " + waits + "3 ELSE 4 END",
                    "SELECT a.v, b.k FROM (SELECT v FROM w LIMIT " + waits + "3 ELSE 4 END) a JOIN w b ON a.v = b.v ORDER BY a.v",
                    "SELECT v FROM w WHERE v < 3 UNION ALL SELECT v FROM (SELECT v FROM w LIMIT " + waits + "-2 END)",
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT k, count() FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3, 7) GROUP BY k ORDER BY k",
                    "SELECT v, v IN (" + waits + "1 ELSE 2 END) m FROM w",
                    "SELECT ts, count() FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END",
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END",
                    "SELECT v FROM w WHERE ts BETWEEN 5::TIMESTAMP AND " + waits + "9::TIMESTAMP END ORDER BY v DESC",
                    "SELECT a.v, b.v FROM (w WHERE ts > " + waits + "10::TIMESTAMP END) a ASOF JOIN (w WHERE ts > " + waits + "5::TIMESTAMP END) b",
                    "SELECT v FROM w LIMIT " + waits + "$1 END",
                    "SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3) ORDER BY a.v, b.v",
                    "SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)",
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM w)",
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v FROM sy WHERE k IN (SELECT k FROM sy WHERE v < 3) AND v IN (" + waits + "1 ELSE 2 END, 5, 6) "
                            + "AND v <= (SELECT max(v) FROM w)",
                    "SELECT v FROM w WHERE ts < (SELECT max(ts) FROM w) AND ts > " + waits + "10::TIMESTAMP END"
            };
            bindVariableService.setLong(0, 2);
            for (int i = 0; i < queries.length; i++) {
                // the reads of the sub-query of the last, a bound of the scan's intervals, wait in place
                assertOpenWaitSuspends(queries[i], ff, i < queries.length - 1, AbstractCairoTest::drainWalQueue);
            }
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testOwnedCopyKeepsTheKeysOfStoredSymbols() throws Exception {
        assertMemoryLeak(() -> {
            // 50 stored values of 16 KiB each: a copy that keeps their keys fits the limit, translating them does not
            execute("CREATE TABLE wide AS (SELECT lpad((x % 50)::string, 8_000, 'z')::symbol s FROM long_sequence(3_000))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s FROM wide");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                owned.open(tracker);
                final BatchCopier copier = new BatchCopier(factory.getMetadata());
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    while (batch.ensureRows()) {
                        batch.copyTo(copier, 0, batch.remaining(), owned);
                        batch.skip(batch.remaining());
                    }
                }
                // the copy reads the values from the dictionary of the table's snapshot, which it pins past the execution
                record.of(owned);
                for (int row = 0; row < 3_000; row++) {
                    record.setRow(row);
                    final String value = Long.toString((row + 1) % 50);
                    TestUtils.assertEquals("z".repeat(8_000 - value.length()) + value, record.getSymA(0));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetFileFailuresFailQueryAndTableStillReads() throws Exception {
        // an open or a read that fails, a read that returns half of its bytes, or a wrong size, of the file of a Parquet
        // partition or of its metadata, and metadata that does not match the file or the table, on a thread of the read pool
        // or on the driver: the search of an interval reads first, or the decode
        enum Kind {
            ABSENT, EMPTY, FAR_CHUNKS, LOST_ROWS, OPEN, OTHER_FILE, READ, SHORT_READ, TRUNCATED
        }
        record Fault(String file, Kind kind, String message) {
            // the metadata stays wrong for every read of it
            private boolean isDamage() {
                return kind == Kind.FAR_CHUNKS || kind == Kind.LOST_ROWS || kind == Kind.OTHER_FILE;
            }
        }
        final int injectedErrno = 5;
        final AtomicReference<Fault> armed = new AtomicReference<>();
        final AtomicBoolean isFired = new AtomicBoolean();
        final Set<Long> failingFds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public int errno() {
                return isFired.get() ? injectedErrno : super.errno();
            }

            @Override
            public long length(LPSZ name) {
                return isFailing(name, Kind.ABSENT) ? -1 : isFailing(name, Kind.TRUNCATED) ? 1 : super.length(name);
            }

            @Override
            public long length(long fd) {
                return take(fd, Kind.EMPTY) ? 0 : super.length(fd);
            }

            @Override
            public long openRODirect(LPSZ name) {
                return isFailing(name, Kind.OPEN) ? -1 : super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return isFailing(name, Kind.OPEN) ? -1 : super.openRONoCache(name);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (take(fd, Kind.READ)) {
                    return -1;
                }
                final boolean isShort = take(fd, Kind.SHORT_READ);
                final long bytes = super.read(fd, buf, size, offset);
                final Fault fault = armed.get();
                if (fault != null && fault.isDamage() && failingFds.contains(fd)) {
                    damage(buf, size, fault.kind());
                }
                return isShort ? bytes / 2 : bytes;
            }

            // Changes the metadata file of size bytes at addr, whose first row group has a row in the table for each of the
            // file, and its checksum.
            private void damage(long addr, long size, Kind kind) {
                // the length of the footer ends the file, and the checksum lies before it
                final long footer = addr + size - Integer.BYTES - Unsafe.getInt(addr + size - Integer.BYTES);
                final long rowGroup = addr + (Integer.toUnsignedLong(Unsafe.getInt(footer + 40)) << 3);
                switch (kind) {
                    // the offset of the footer in the Parquet file, which tells its size
                    case OTHER_FILE -> Unsafe.putLong(footer, Unsafe.getLong(footer) + 1);
                    case LOST_ROWS -> Unsafe.putLong(rowGroup, 1);
                    default -> {
                        final int columnCount = Unsafe.getInt(addr + 24);
                        for (int i = 0; i < columnCount; i++) {
                            // where the chunk of the column starts
                            Unsafe.putLong(rowGroup + Long.BYTES + 64L * i + 16, 1L << 40);
                        }
                    }
                }
                final CRC32 crc = new CRC32();
                for (long p = addr + Long.BYTES, hi = addr + size - 2 * Integer.BYTES; p < hi; p++) {
                    crc.update(Unsafe.getByte(p));
                }
                Unsafe.putInt(addr + size - 2 * Integer.BYTES, (int) crc.getValue());
            }

            private boolean isFailing(LPSZ name, Kind kind) {
                final Fault fault = armed.get();
                if (fault != null && fault.kind() == kind && isFile(name, fault) && armed.compareAndSet(fault, null)) {
                    isFired.set(true);
                    return true;
                }
                return false;
            }

            private boolean isFile(LPSZ name, Fault fault) {
                return Utf8s.containsAscii(name, "p~") && Utf8s.endsWithAscii(name, Files.SEPARATOR + fault.file());
            }

            private boolean take(long fd, Kind kind) {
                final Fault fault = armed.get();
                if (fault != null && fault.kind() == kind && failingFds.contains(fd) && armed.compareAndSet(fault, null)) {
                    isFired.set(true);
                    return true;
                }
                return false;
            }

            @Override
            long track(long fd, LPSZ name) {
                final Fault fault = armed.get();
                if (fault != null && isFile(name, fault)) {
                    failingFds.add(fd);
                }
                return fd;
            }
        };
        final Fault[] faults = {
                new Fault("_pm", Kind.OPEN, "could not open column file [path="),
                new Fault("data.parquet", Kind.OPEN, "could not open column file [path="),
                new Fault("_pm", Kind.READ, "could not read _pm file [path="),
                new Fault("_pm", Kind.SHORT_READ, "could not read _pm file [path="),
                new Fault("data.parquet", Kind.READ, "could not read parquet file [table=p, partitionIndex="),
                new Fault("data.parquet", Kind.SHORT_READ, "could not read parquet file [table=p, partitionIndex="),
                new Fault("data.parquet", Kind.ABSENT, "parquet partition data file missing [path="),
                new Fault("data.parquet", Kind.TRUNCATED, "parquet partition file too short [expected="),
                new Fault("_pm", Kind.EMPTY, "invalid _pm file: size [path="),
                new Fault("_pm", Kind.OTHER_FILE, "invalid _pm file: failed to resolve footer [path="),
                new Fault("_pm", Kind.LOST_ROWS, "parquet partition row count mismatch [table=p, partitionIndex="),
                new Fault("_pm", Kind.FAR_CHUNKS, "invalid column chunk in _pm file [table=p, partitionIndex=")
        };
        final String[] queries = {"SELECT sum(x), count(v) FROM p", "SELECT sum(x), count(v) FROM p WHERE ts > '1970-01-01T00:10'",
                "SELECT x, v FROM p WHERE x > 5 ORDER BY i, x LIMIT 5"};
        for (int workerCount : new int[]{0, 2}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workerCount);
            assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
                createParquetTable(engine, context);
                for (String sql : queries) {
                    for (Fault fault : faults) {
                        failingFds.clear();
                        armed.set(fault);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try {
                            TestUtils.printSql(compiler, context, sql, new StringSink());
                            Assert.fail(sql + ": " + fault);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), fault.message());
                            // no call failed when it returned too little
                            final boolean isCallFailed = fault.kind() == Kind.OPEN || fault.kind() == Kind.READ || fault.kind() == Kind.ABSENT;
                            Assert.assertEquals(sql + ": " + fault, isCallFailed ? injectedErrno : 0, e.getErrno());
                        } finally {
                            armed.set(null);
                            context.setQueryEngine(previousEngine);
                            isFired.set(false);
                        }
                        Assert.assertEquals(sql + ": " + fault, 0, engine.getBusyReaderCount());
                        if (sql.equals(queries[0])) {
                            assertMatchesMappedAndExpected(compiler, context, sql, "sum\tcount\n72006000\t10910\n");
                        } else {
                            assertMatchesMapped(compiler, context, sql);
                        }
                    }
                }
                engine.execute("DROP TABLE p", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testParquetFiltersMatchMapped() throws Exception {
        // a filter reads its columns before the others, the metadata rules out row groups, values convert to the type that the
        // column took since, and a window function reads the columns it passes on back: whole row groups or windows of a few
        // rows, and mapped files, over files that an insert into their day wrote again too
        record ParquetRow(String x, long i, String k, double d, @Nullable String v, @Nullable String s, long ts,
                          @Nullable String late) {
        }
        final List<ParquetRow> allRows = new ArrayList<>(12_700);
        for (int x = 1; x <= 12_000; x++) {
            final long i = (x * 7_919L) % 10_007L;
            final String k = x > 2_100 && x <= 2_200 ? "rare" : "k" + (x % 4);
            final String v = x % 11 == 0 ? null : rpadChar("v" + x, 60 + (x % 50), 'v');
            allRows.add(new ParquetRow(Integer.toString(x), i, k, x / 4.0, v, "s" + x, (x - 1L) * 21_600_000L, null));
        }
        for (int x = 1; x <= 700; x++) {
            allRows.add(new ParquetRow(Integer.toString(20_000 + x), x, "late", x / 4.0, "o3 " + x, null, (x - 1L) * 43_200_000L, "l" + x));
        }
        final String[] filters = {
                "k = 'rare'", "k = 'none'", "k IN ('rare', 'late')", "k <> 'k1'", "k = 'rare' AND d > 530", "k = 'late' OR v IS NULL",
                "i = 77", "i % 301 = 5", "i > 9_990", "v LIKE 'v21%'", "v IS NULL AND k = 'k2'", "s = 's2150'", "d < 3", "x = '2150'",
                "late IS NOT NULL", "ts IN '1970-01-01T14;40m' AND k = 'rare'", "ts > '1970-01-02T23:50' AND i % 3 = 0"
        };
        final String[] ioBaseline = new String[filters.length * 7];
        for (int round = 0; round < 3; round++) {
            final int currentRound = round;
            final ScanRead read = round < 2 ? ScanRead.EXPLICIT : ScanRead.MAPPED;
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, read == ScanRead.MAPPED ? "mmap" : "io");
            node1.getConfigurationOverrides().setBatchReadWindowByteLimit(round == 1 ? 64 * 1024 : 0);
            runParallel((engine, compiler, context) -> {
                createParquetTable(engine, context);
                engine.execute("ALTER TABLE p ADD COLUMN late VARCHAR", context);
                engine.execute("INSERT INTO p SELECT 20_000 + x, x::INT, 'late', x / 4.0, 'o3 ' || x, NULL, ((x - 1) * 43_200_000)::TIMESTAMP, 'l' || x"
                        + " FROM long_sequence(700)", context);
                engine.execute("ALTER TABLE p ALTER COLUMN i TYPE LONG", context);
                engine.execute("ALTER TABLE p ALTER COLUMN x TYPE VARCHAR", context);
                final StringSink sink = new StringSink();
                for (int f = 0; f < filters.length; f++) {
                    final String filter = filters[f];
                    final String[] queries = {
                            "SELECT * FROM p WHERE " + filter,
                            "SELECT x, v, ts FROM p WHERE " + filter + " ORDER BY ts DESC",
                            "SELECT x, s, late FROM p WHERE " + filter + " LIMIT 2, 9",
                            "SELECT k, v, i FROM p WHERE " + filter + " LIMIT -7",
                            "SELECT k, count(), sum(d), max(v), min(i) FROM p WHERE " + filter + " GROUP BY k ORDER BY k",
                            "SELECT x, v, s, late FROM p WHERE " + filter + " ORDER BY d DESC, x LIMIT 11",
                            "SELECT x, i, late, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM p WHERE " + filter
                    };
                    if (currentRound == 0) {
                        for (int q = 0; q < queries.length; q++) {
                            sink.clear();
                            printMapped(compiler, context, queries[q], sink);
                            assertMatchesExpected(compiler, context, queries[q], sink, read);
                            ioBaseline[f * 7 + q] = sink.toString();
                        }
                        // Independent plain-Java verification so bugs shared by io and mmap cannot hide.
                        final List<ParquetRow> matched = new ArrayList<>();
                        for (ParquetRow r : allRows) {
                            final boolean keep = switch (f) {
                                case 0 -> "rare".equals(r.k());
                                case 1 -> "none".equals(r.k());
                                case 2 -> "rare".equals(r.k()) || "late".equals(r.k());
                                case 3 -> !"k1".equals(r.k());
                                case 4 -> "rare".equals(r.k()) && r.d() > 530.0;
                                case 5 -> "late".equals(r.k()) || r.v() == null;
                                case 6 -> r.i() == 77;
                                case 7 -> r.i() % 301 == 5;
                                case 8 -> r.i() > 9_990;
                                case 9 -> r.v() != null && r.v().startsWith("v21");
                                case 10 -> r.v() == null && "k2".equals(r.k());
                                case 11 -> "s2150".equals(r.s());
                                case 12 -> r.d() < 3.0;
                                case 13 -> "2150".equals(r.x());
                                case 14 -> r.late() != null;
                                case 15 ->
                                        r.ts() >= 50_400_000_000L && r.ts() < 52_800_000_000L && "rare".equals(r.k());
                                case 16 -> r.ts() > 172_200_000_000L && r.i() % 3 == 0;
                                default -> throw new AssertionError("unexpected filter " + f);
                            };
                            if (keep) {
                                matched.add(r);
                            }
                        }
                        // q0: SELECT * (all rows and columns, order-independent for equal-ts O3 merges)
                        sink.clear();
                        sink.put("x\ti\tk\td\tv\ts\tts\tlate\n");
                        for (ParquetRow r : matched) {
                            sink.put(r.x()).put('\t').put(r.i()).put('\t').put(r.k()).put('\t').put(r.d()).put('\t');
                            if (r.v() != null) {
                                sink.put(r.v());
                            }
                            sink.put('\t');
                            if (r.s() != null) {
                                sink.put(r.s());
                            }
                            sink.put('\t');
                            MicrosTimestampDriver.INSTANCE.append(sink, r.ts());
                            sink.put('\t');
                            if (r.late() != null) {
                                sink.put(r.late());
                            }
                            sink.put('\n');
                        }
                        TestUtils.assertEquals(queries[0], sortedLines(sink), sortedLines(ioBaseline[f * 7]));

                        // q1: SELECT x, v, ts ORDER BY ts DESC
                        sink.clear();
                        sink.put("x\tv\tts\n");
                        for (ParquetRow r : matched) {
                            sink.put(r.x()).put('\t');
                            if (r.v() != null) {
                                sink.put(r.v());
                            }
                            sink.put('\t');
                            MicrosTimestampDriver.INSTANCE.append(sink, r.ts());
                            sink.put('\n');
                        }
                        TestUtils.assertEquals(queries[1], sortedLines(sink), sortedLines(ioBaseline[f * 7 + 1]));

                        // q2 & q3: exact row counts for LIMIT 2, 9 and LIMIT -7
                        Assert.assertEquals(queries[2], Math.max(0, Math.min(9, matched.size()) - 2), countOccurrences(ioBaseline[f * 7 + 2], "\n") - 1);
                        Assert.assertEquals(queries[3], Math.min(7, matched.size()), countOccurrences(ioBaseline[f * 7 + 3], "\n") - 1);

                        // q4: GROUP BY k ORDER BY k
                        final Map<String, List<ParquetRow>> byK = new TreeMap<>();
                        for (ParquetRow r : matched) {
                            byK.computeIfAbsent(r.k(), ignore -> new ArrayList<>()).add(r);
                        }
                        sink.clear();
                        sink.put("k\tcount\tsum\tmax\tmin\n");
                        for (Map.Entry<String, List<ParquetRow>> entry : byK.entrySet()) {
                            final List<ParquetRow> group = entry.getValue();
                            double sumD = 0.0;
                            String maxV = null;
                            long minI = Long.MAX_VALUE;
                            for (ParquetRow r : group) {
                                sumD += r.d();
                                if (r.v() != null && (maxV == null || r.v().compareTo(maxV) > 0)) {
                                    maxV = r.v();
                                }
                                if (r.i() < minI) {
                                    minI = r.i();
                                }
                            }
                            sink.put(entry.getKey()).put('\t').put(group.size()).put('\t').put(sumD).put('\t');
                            if (maxV != null) {
                                sink.put(maxV);
                            }
                            sink.put('\t').put(minI).put('\n');
                        }
                        TestUtils.assertEquals(queries[4], sink, ioBaseline[f * 7 + 4]);

                        // q5: ORDER BY d DESC, x LIMIT 11 (x is VARCHAR and unique, so total order has no ties)
                        matched.sort(Comparator.comparingDouble(ParquetRow::d).reversed().thenComparing(ParquetRow::x));
                        sink.clear();
                        sink.put("x\tv\ts\tlate\n");
                        for (int idx = 0, lim = Math.min(11, matched.size()); idx < lim; idx++) {
                            final ParquetRow r = matched.get(idx);
                            sink.put(r.x()).put('\t');
                            if (r.v() != null) {
                                sink.put(r.v());
                            }
                            sink.put('\t');
                            if (r.s() != null) {
                                sink.put(r.s());
                            }
                            sink.put('\t');
                            if (r.late() != null) {
                                sink.put(r.late());
                            }
                            sink.put('\n');
                        }
                        TestUtils.assertEquals(queries[5], sink, ioBaseline[f * 7 + 5]);

                        // q6: row_number() OVER (PARTITION BY k ORDER BY d) (unique d within each k)
                        sink.clear();
                        sink.put("x\ti\tlate\trn\n");
                        for (List<ParquetRow> group : byK.values()) {
                            group.sort(Comparator.comparingDouble(ParquetRow::d));
                            for (int rn = 0; rn < group.size(); rn++) {
                                final ParquetRow r = group.get(rn);
                                sink.put(r.x()).put('\t').put(r.i()).put('\t');
                                if (r.late() != null) {
                                    sink.put(r.late());
                                }
                                sink.put('\t').put(rn + 1).put('\n');
                            }
                        }
                        TestUtils.assertEquals(queries[6], sortedLines(sink), sortedLines(ioBaseline[f * 7 + 6]));
                    } else {
                        for (int q = 0; q < queries.length; q++) {
                            assertMatchesExpected(compiler, context, queries[q], ioBaseline[f * 7 + q], read);
                        }
                    }
                }
                engine.execute("DROP TABLE p", context);
            });
        }
    }

    @Test
    public void testParquetCrossRowGroupReadAheadReadsEachByteOnce() throws Exception {
        // With async read workers and multi-row-group Parquet partitions, cross-row-group read-ahead overlaps I/O
        // with decode without reading any byte twice and without hurting early LIMIT or selective-filter shapes.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
        final ParquetReads ff = new ParquetReads("p~");
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            createParquetTable(engine, context);
            final String[] queries = {
                    "SELECT count(), sum(x), sum(d) FROM p",
                    "SELECT count(), sum(x) FROM p WHERE i % 2 = 0",
                    "SELECT v, s FROM p WHERE k = 'rare'",
                    "SELECT x, d FROM p ORDER BY ts DESC",
                    "SELECT x, d FROM p WHERE ts < '1970-01-03' ORDER BY ts DESC LIMIT 10"
            };
            final StringSink expected0 = new StringSink();
            expected0.put("count\tsum\tsum1\n12000\t72006000\t").put(72_006_000L / 4.0).put('\n');
            for (String sql : queries) {
                final StringSink expected = new StringSink();
                printMapped(compiler, context, sql, expected);
                if (sql.equals(queries[0])) {
                    TestUtils.assertEquals(sql, expected0, expected);
                }
                ff.reset();
                final PlanAnalysis evidence = readEvidence(compiler, context, sql, expected);
                final long read = ff.assertReadOnce(sql, isDirect, false);
                Assert.assertTrue(sql + " should read bytes", read > 0);
                Assert.assertTrue(sql + " evidence should include all parquet bytes read",
                        evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) + evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES) >= read);
                assertMatchesExpected(compiler, context, sql, expected);
            }
            engine.execute("DROP TABLE p", context);
        }, configuration, LOG));
    }

    @Test
    public void testParquetReadsEachByteOnce() throws Exception {
        // the reads span no gap, so that they ask for what the query needs alone but for the blocks of direct IO
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        // a query, the columns that it reads whole, those that it reads a share of, and whether a consumer reads some of them
        // back by locator
        record Shape(String sql, String whole, String partial, double share, boolean isReadBack) {
            private Shape(String sql, String whole, String partial, double share) {
                this(sql, whole, partial, share, false);
            }
        }
        final String[] columns = {"x", "i", "k", "d", "v", "s", "ts"};
        final Shape[] shapes = {
                new Shape("SELECT * FROM p", "x i k d v s ts", "", 0),
                new Shape("SELECT * FROM p ORDER BY ts DESC", "x i k d v s ts", "", 0),
                // a column that the filter and the output read, and pages that several windows read
                new Shape("SELECT i, v FROM p WHERE i % 2 = 0", "i v", "", 0),
                new Shape("SELECT count(), sum(i), max(v) FROM p WHERE i % 2 = 0 AND v IS NOT NULL", "i v", "", 0),
                // every row by locator, in an order that returns to each row group
                new Shape("SELECT x, v, s, row_number() OVER (PARTITION BY k ORDER BY d DESC) rn FROM p", "x v s k d", "", 0, true),
                // the filter keeps 100 rows, of one row group in eight
                new Shape("SELECT v, s FROM p WHERE k = 'rare'", "k", "v s", 0.03),
                // the metadata leaves one row group in eight
                new Shape("SELECT s FROM p WHERE x > 2_120 AND x < 2_130", "", "x s", 0.13),
                // an interval of two hours, of rows of one row group in eight, whose timestamps the claim searches
                new Shape("SELECT ts, v FROM p WHERE ts IN '1970-01-01T12:05;40m'", "", "ts v", 0.13),
                new Shape("SELECT v, s FROM p LIMIT 3", "", "v s", 0.05),
                // the values of v are read back by locator for the five winning rows (rows 5_847, 6_887 and 7_927 in Parquet)
                new Shape("SELECT x, v, s FROM p ORDER BY i, x LIMIT 5", "x i s", "v", 0.55, true)
        };
        final Shape[] uncompressedShapes = shapes.clone();
        // uncompressed v pages are wider, so reading back the three winning Parquet rows takes at most 0.35 of v
        uncompressedShapes[shapes.length - 1] = new Shape("SELECT x, v, s FROM p ORDER BY i, x LIMIT 5", "x i s", "v", 0.35, true);
        for (int round = 0; round < 4; round++) {
            final boolean isCompressed = round < 2;
            final ParquetReads ff = new ParquetReads("p~");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, isCompressed ? "lz4_raw" : "uncompressed");
            node1.getConfigurationOverrides().setBatchReadWindowByteLimit(round % 2 == 0 ? 0 : 64 * 1024);
            assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
                createParquetTable(engine, context);
                final Map<String, Long> bytes = new TreeMap<>();
                long everyColumn = 0;
                final StringSink expected = new StringSink();
                for (String column : columns) {
                    final String sql = "SELECT " + column + " FROM p";
                    expected.clear();
                    printMapped(compiler, context, sql, expected);
                    ff.reset();
                    readEvidence(compiler, context, sql, expected);
                    bytes.put(column, ff.assertReadOnce(column, isDirect, false));
                    everyColumn += bytes.get(column);
                }
                // the chunks of the columns, 8 of each, fill the two files from the magic number on. The metadata of a chunk
                // follows it, at most 168 bytes, which only a read of the chunks on both sides of it takes, and with direct IO
                // a chunk begins and ends within a block
                final long metadataBytes = columns.length * 8 * 168;
                final long slack = isDirect ? 2L * 8 * Files.DIRECT_IO_ALIGNMENT : 0;
                final long chunkBytes = ff.getChunkBytes(isDirect ? Files.DIRECT_IO_ALIGNMENT : 0);
                Assert.assertTrue(everyColumn + " bytes read of " + chunkBytes,
                        chunkBytes - metadataBytes <= everyColumn && everyColumn <= chunkBytes + columns.length * slack);
                for (Shape shape : isCompressed ? shapes : uncompressedShapes) {
                    expected.clear();
                    printMapped(compiler, context, shape.sql(), expected);
                    ff.reset();
                    final PlanAnalysis evidence = readEvidence(compiler, context, shape.sql(), expected);
                    final long read = ff.assertReadOnce(shape.sql(), isDirect, shape.isReadBack());
                    long whole = 0;
                    long partial = 0;
                    for (String column : columns) {
                        whole += Arrays.asList(shape.whole().split(" ")).contains(column) ? bytes.get(column) : 0;
                        partial += Arrays.asList(shape.partial().split(" ")).contains(column) ? bytes.get(column) : 0;
                    }
                    // ExtentPlan spans gaps up to 10% (SPAN_PERCENT = 90) when coalescing non-adjacent columns or read-back
                    final long spanAllowance = whole / 9;
                    final String message = shape.sql() + ": " + read + " bytes read, whole " + whole + ", partial " + partial;
                    Assert.assertTrue(message, read >= whole - columns.length * slack && read <= whole + spanAllowance + partial * shape.share() + metadataBytes + columns.length * slack);
                    // the evidence counts the reads of the native partition too
                    Assert.assertTrue(message, evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) + evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES) >= read);
                }
                engine.execute("DROP TABLE p", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testParquetPagesThatADictionaryExcludesAreNotRead() throws Exception {
        // two row groups of 20_000 rows, whose pages have 1_024 rows. v has a value for 1_000 rows in a row, and u one for 20
        // rows among 900 others, and the pages of w take 100 KB each. The dictionaries tell which rows the filter may keep, and
        // those which pages of w to read: one or two around each run, and 4 KiB of each page before them for its header
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024 * Long.BYTES);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        // a query, the columns it may read whole, and the one it reads a share of
        record Shape(String sql, String whole, String partial, double minShare, double maxShare) {
        }
        final Shape[] shapes = {
                new Shape("SELECT count() n, max(w) w FROM pages WHERE v = 3", "v", "w", 0.1, 0.3),
                new Shape("SELECT x, w FROM pages WHERE v = 3 ORDER BY ts DESC", "x v", "w", 0.1, 0.3),
                new Shape("SELECT count() n, max(w) w FROM pages WHERE v = 3 AND x % 7 = 2", "x v", "w", 0.1, 0.3),
                new Shape("SELECT x, w FROM pages WHERE u = 'the key 77'", "x u", "w", 0.02, 0.05),
                // no value of a dictionary passes: the scan reads u's dictionaries, page headers and page index, and no page of w
                new Shape("SELECT count() n, max(w) w FROM pages WHERE u = 'the key 5x'", "", "u", 0, 0.85)
        };
        final ParquetReads ff = new ParquetReads("pages~");
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pages (x LONG, v INT PARQUET(RLE_DICTIONARY), u VARCHAR PARQUET(RLE_DICTIONARY), w VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY), ts TIMESTAMP)"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO pages SELECT x, (x / 1_000 % 10)::INT, 'the key ' || CASE WHEN x % 20_000 BETWEEN 1_540 AND 1_559 THEN 77 ELSE 100 + x % 900 END, rpad('w' || x, 100, 'w'), x::TIMESTAMP"
                    + " FROM long_sequence(40_000)", context);
            // the last day stays native
            engine.execute("INSERT INTO pages (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE pages CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final Map<String, Long> bytes = new TreeMap<>();
            final StringSink expected = new StringSink();
            for (String column : new String[]{"x", "v", "u", "w"}) {
                final String sql = "SELECT " + column + " FROM pages";
                expected.clear();
                printMapped(compiler, context, sql, expected);
                ff.reset();
                readEvidence(compiler, context, sql, expected);
                bytes.put(column, ff.assertReadOnce(column, isDirect, false));
            }
            for (Shape shape : shapes) {
                expected.clear();
                printMapped(compiler, context, shape.sql(), expected);
                ff.reset();
                final PlanAnalysis evidence = readEvidence(compiler, context, shape.sql(), expected);
                final long read = ff.assertReadOnce(shape.sql(), isDirect, false);
                // direct IO aligns page-index and footer reads to 4 KiB blocks on top of the data/dictionary share
                double max = bytes.get(shape.partial()) * shape.maxShare() + (isDirect ? 8L * Files.DIRECT_IO_ALIGNMENT : 0);
                for (String column : shape.whole().split(" ")) {
                    max += bytes.getOrDefault(column, 0L);
                }
                final String message = shape + ": " + read + " bytes read, of " + bytes;
                Assert.assertTrue(message, read >= bytes.get(shape.partial()) * shape.minShare() && read <= max);
                // it decodes the rows that the dictionaries leave alone
                Assert.assertTrue(message, evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS) > 0);
                Assert.assertTrue(message, evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetPartitionsThatGrowMatchMapped() throws Exception {
        // a WAL table may have its last partition in Parquet too, and rows arrive in every one of them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT (x * 3_600_000_000)::TIMESTAMP, x, 'v' || x FROM long_sequence(100)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int i = 1; i <= 3; i++) {
                    drainWalQueue();
                    assertQuery("SELECT DISTINCT isParquet FROM table_partitions('t')").sizeMayVary().returns("isParquet\ntrue\n");
                    assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t");
                    assertMatchesMapped(compiler, sqlExecutionContext, "SELECT * FROM t LIMIT -7");
                    assertMatchesMapped(compiler, sqlExecutionContext, "SELECT count(), sum(a), max(v) FROM t WHERE ts > '1970-01-03T12' AND a % 3 = 0");
                    execute("INSERT INTO t SELECT (x * 3_600_000_000 + " + i + " * 600_000_000)::TIMESTAMP, " + i + " * 1_000 + x, 'o' || x FROM long_sequence(100)");
                }
            }
        });
    }

    @Test
    public void testParquetRowGroupsAllocateNoObjects() throws Exception {
        // reads on the driver, which runs on the test thread
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 500);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT x, 'v' || x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final String[] queries = {
                    "SELECT count(), sum(length(v)), sum(x) FROM p",
                    "SELECT count(), sum(length(v)), sum(x) FROM p WHERE x % 100 = 3 AND ts > '1970-01-01T00:00:10'"
            };
            final long[] few = new long[queries.length];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                for (int rowGroups : new int[]{2, 100}) {
                    if (rowGroups > 2) {
                        execute("INSERT INTO p SELECT 1_000 + x, 'v' || x, (1_000_000_000 + x * 1_000_000)::TIMESTAMP FROM long_sequence(49_000)");
                    }
                    execute("ALTER TABLE p CONVERT PARTITION TO " + (rowGroups > 2 ? "NATIVE" : "PARQUET") + " LIST '1970-01-01'");
                    execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                    drainWalQueue();
                    for (int i = 0; i < queries.length; i++) {
                        try (RecordCursorFactory factory = compiler.compile(queries[i], sqlExecutionContext).getRecordCursorFactory()) {
                            long least = Long.MAX_VALUE;
                            for (int j = 0; j < 5; j++) {
                                final long before = scope.getBean().getCurrentThreadAllocatedBytes();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertTrue(cursor.getRecord().getLong(0) >= rowGroups * (i == 0 ? 500 : 5) - 1);
                                    least = Math.min(least, scope.getBean().getCurrentThreadAllocatedBytes() - before);
                                }
                            }
                            if (rowGroups == 2) {
                                few[i] = least;
                            } else {
                                // an object for each of the other row groups takes 16 bytes or more
                                Assert.assertTrue(queries[i] + ": 2 row groups " + few[i] + ", 100 row groups " + least, least < few[i] + 98 * 16);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetRowGroupsDecodeOnceIntoReusedWindowsUnderAMemoryLimit() throws Exception {
        // a day of eight row groups in pages of 16 KiB. The limit splits each into windows of a batch, between which the
        // driver waits for its reads: it keeps the page of s, which reaches over all of them, and decompresses it once. And
        // the limit has moments without room for a row group for every driver, which free the windows the drivers keep: they
        // go on to keep windows after such a moment
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s,
                            timestamp_sequence('1970-01-01', 500_000) ts
                        FROM long_sequence(131_072)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, d, v, s FROM t";
            final long pages = limitedEvidence(compiler, context, sql, 0, null, false).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("pages " + pages, pages >= 8 * 4);
            final PlanAnalysis evidence = limitedEvidence(compiler, context, sql, 4L << 20, null, false);
            Assert.assertEquals(pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            final long windows = evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
            Assert.assertTrue("windows " + windows, windows >= 8 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
            Assert.assertTrue("windows " + windows + ", fresh " + evidence.getMetric(PlanAnalysis.Metric.FRESH_STORAGES), evidence.getMetric(PlanAnalysis.Metric.FRESH_STORAGES) * 2 < windows);
        });
    }

    @Test
    public void testParquetRowGroupsReadBackKeepNoDecompressedPages() throws Exception {
        // the 20 rows of the sort lie in 3 row groups, whose values of s are a page of 3.7 MB each that takes 75 KB in the
        // file: the read-back decodes the rows of one after the other, and holds one of the pages at a time
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, x * 7_919 % 10_007 r, rpad(x::VARCHAR, 1_024, 'p')::VARCHAR s,"
                    + " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = limitedEvidence(compiler, sqlExecutionContext, "SELECT id, s || 'q' p FROM t ORDER BY r, id LIMIT 20", 7L << 20, null, false);
                Assert.assertEquals(20, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                Assert.assertTrue("decodes " + evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES), evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES) >= 3);
            }
        });
    }

    @Test
    public void testParquetRowGroupsReadBackWithinTheMemoryLimit() throws Exception {
        // a sort in no order whose every batch has rows in each of the 8 row groups of 4 MiB of v that it reads back. Without
        // a limit it decodes the rows of the first batch, and then each row group once, for the batches after it. A limit
        // of 20 MiB does not hold them: a batch decodes its rows of those that it has no room for alone, one after the
        // other, and keeps none of their bytes
        final int rowGroups = 8;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        for (String codec : new String[]{"uncompressed", "lz4_raw"}) {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, codec);
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t AS (SELECT x, x * 7_919 % 10_007 h, rnd_str(2_000, 2_000, 0)::VARCHAR v, ((x - 1) * 21_600_000)::TIMESTAMP ts"
                        + " FROM long_sequence(16_000)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES (0, 0, 'last', '1970-01-10')");
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-10'");
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final String sql = "SELECT x, v FROM t ORDER BY h, x";
                    Assert.assertEquals(2 * rowGroups, limitedEvidence(compiler, sqlExecutionContext, sql, 0, null, false).getMetric(PlanAnalysis.Metric.FETCH_DECODES));
                    final long decodes = limitedEvidence(compiler, sqlExecutionContext, sql, 20L << 20, null, false).getMetric(PlanAnalysis.Metric.FETCH_DECODES);
                    Assert.assertTrue("decodes " + decodes, decodes > 4 * rowGroups);
                }
                execute("DROP TABLE t");
            });
        }
    }

    @Test
    public void testPartitionConvertedToParquetAfterCompile() throws Exception {
        // a plan compiled while every partition of its table was native reads the partition that turned to Parquet since, on
        // toTop and on its next open, and reads its file explicitly; a plan compiled in a context that tolerates changes of
        // the partitions maps its scans, which read the converted partition too
        assertMemoryLeak(() -> {
            for (String table : new String[]{"explicit", "tolerant"}) {
                execute("CREATE TABLE " + table + " AS (SELECT x a, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
                final boolean isTolerant = table.equals("tolerant");
                final String sql = "SELECT * FROM " + table;
                sqlExecutionContext.setPartitionFormatChangeTolerated(isTolerant);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, sqlExecutionContext, "EXPLAIN " + sql, plan);
                    Assert.assertEquals(plan.toString(), !isTolerant, Chars.contains(plan, expectedReadDetail()));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(100, countRows(cursor));
                        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                        cursor.toTop();
                        Assert.assertEquals(100, countRows(cursor));
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(100, countRows(cursor));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    sqlExecutionContext.setPartitionFormatChangeTolerated(false);
                }
            }
        });
    }

    @Test
    public void testPartitionServedRemotelyAfterCompile() throws Exception {
        // a plan that reads a table explicitly fails its next execution once cold storage serves a partition of the table,
        // with the signal that makes the caller compile it again, and the plan compiled again maps the table
        assertMemoryLeak(() -> {
            createParquetTable(engine, sqlExecutionContext);
            final String sql = "SELECT count(), sum(x) FROM p";
            final String expected = "count\tsum\n12000\t72006000\n";
            Assert.assertEquals(1, countOccurrences(explain(sql), expectedReadDetail()));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                assertFactory(factory, sqlExecutionContext, expected);
                try (TableWriter writer = getWriter("p")) {
                    // the partition has no file of its own any more
                    writer.getTxWriter().setPartitionRemote(0, true);
                    writer.getTxWriter().setPartitionParquetGenerated(0, false);
                    writer.bumpPartitionTableVersion();
                }
                for (int i = 0; i < 2; i++) {
                    TestUtils.assertContains(Assert.assertThrows(TableReferenceOutOfDateException.class,
                            () -> factory.getCursor(sqlExecutionContext).close()).getFlyweightMessage(), "[table=p");
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(0, countOccurrences(explain(sql), expectedReadDetail()));
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery(sql).noLeakCheck().inferRandomAccess().expectSize().returns(expected);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testPartitionConvertedToParquetBetweenExecutions() throws Exception {
        // a plan that reads a table explicitly, its own, that of its sub-query or that of a join, goes on after a partition
        // of that table turned to Parquet: toTop of a cursor that read rows (which rewinds its pinned snapshot), the next
        // opens, and the poll that resumes an open whose wait deferred the scan's open past the change. The scan of a filter
        // that the plan would push down to Parquet row groups still reads its pinned snapshot on toTop (since it opened
        // before the change), while the next cursor open fails cleanly with the signal that makes the caller compile it
        // again. Nothing leaks, and the plan compiled again reads the converted partition explicitly
        record Case(String sql, String table, boolean isPushedDown, int scans, String expected) {
        }
        final String joinRows = """
                x\tts
                1\t1970-01-01T01:00:00.000000Z
                2\t1970-01-01T02:00:00.000000Z
                3\t1970-01-01T03:00:00.000000Z
                5\t1970-01-01T01:00:00.000000Z
                """;
        final Case[] cases = {
                new Case("SELECT count(), sum(x) FROM a", "a", false, 1, "count\tsum\n100\t5050\n"),
                new Case("SELECT count(), sum(x) FROM a WHERE k IN (SELECT k FROM b)", "b", false, 2, "count\tsum\n75\t3750\n"),
                new Case("SELECT x, b.ts FROM a JOIN b ON k WHERE x < 6", "a", true, 2, joinRows),
                new Case("SELECT x, b.ts FROM a JOIN b ON k WHERE x < 6", "b", false, 2, joinRows)
        };
        assertMemoryLeak(() -> {
            for (String walMode : new String[]{"BYPASS WAL", "WAL"}) {
                for (Case c : cases) {
                    final String convert = "ALTER TABLE " + c.table() + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'";
                    final String stale = "cached query plan cannot be used because table partition format has changed [table=" + c.table() + ']';
                    createConvertedTables(walMode);
                    final String plan = explain(c.sql());
                    Assert.assertEquals(plan, c.scans(), countOccurrences(plan, expectedReadDetail()));
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(c.sql())) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            execute(convert);
                            drainWalQueue();
                            // The cursor opened before the conversion; toTop() rewinds its pinned snapshot.
                            cursor.toTop();
                            TestUtils.assertCursor(c.expected(), cursor, factory.getMetadata(), true, new StringSink());
                        }
                        for (int i = 0; i < 2; i++) {
                            if (c.isPushedDown()) {
                                TestUtils.assertEquals(stale, Assert.assertThrows(TableReferenceOutOfDateException.class,
                                        () -> factory.getCursor(sqlExecutionContext)).getFlyweightMessage());
                            } else {
                                assertFactory(factory, sqlExecutionContext, c.expected());
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    final String recompiled = explain(c.sql());
                    Assert.assertEquals(recompiled, c.scans(), countOccurrences(recompiled, expectedReadDetail()));
                    final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        assertQuery(c.sql()).noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(c.expected());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine2);
                    }

                    // each step of the open waits once, so that the open of the scans past its first step waits too
                    createConvertedTables(walMode);
                    final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
                    final AtomicInteger openSteps = new AtomicInteger();
                    final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(c.sql())) {
                        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                            if (stage == BatchTestHooks.OPEN_STEP && openSteps.getAndIncrement() % 2 == 0) {
                                throw deferredWait(sink, wakes);
                            }
                        });
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                            }));
                            execute(convert);
                            drainWalQueue();
                            final StringSink rows = new StringSink();
                            CursorPrinter.println(factory.getMetadata(), rows);
                            ResultBatch.Status status;
                            while ((status = result.poll()) != ResultBatch.Status.END && status != ResultBatch.Status.FAILED) {
                                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                                    wake.run();
                                }
                                while (result.remaining() > 0) {
                                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                                }
                            }
                            Assert.assertTrue(openSteps.get() > 1);
                            Assert.assertEquals(ResultBatch.Status.END, status);
                            TestUtils.assertEquals(c.expected(), rows);
                        } finally {
                            engine.getBatchTestHooks().setPendingInjection(null);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine3);
                    }
                }
            }
        });
    }

    @Test
    public void testPartitionOpenWaitsOffTheClaimWhileOthersRead() throws Exception {
        final FileHolds ff = new FileHolds();
        // the open of the files of the second day, and the first read of the file of the third
        final FileHold open = ff.holdOpen("opened~", "1970-01-02", "x.d");
        final FileHold read = ff.watchRead("opened~", "1970-01-03", "x.d");
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // three days of 1_000 rows, a page frame and a morsel each
            engine.execute("""
                    CREATE TABLE opened AS (SELECT x, ((x - 1) * 86_400_000)::TIMESTAMP ts FROM long_sequence(3_000))
                    TIMESTAMP(ts) PARTITION BY DAY""", context);
            context.changePageFrameSizes(1_000, 1_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT count(), sum(x) FROM opened", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                open.awaitEntered();
                // the claim of the second day returned while a thread of the read pool opens its files, and another
                // driver claims and reads the third day
                TestUtils.assertContains(open.threadName, FileReadPool.WORKER_NAME_PREFIX);
                read.awaitReturned();
                // the driver of the second day waits for the open with saved state: no driver holds its worker
                awaitDriversParked(pool);
                Assert.assertTrue(open.isHeld());
                open.release();
                final StringSink rows = new StringSink();
                CursorPrinter.println(factory.getMetadata(), rows);
                printRows(result, factory.getMetadata(), rows);
                TestUtils.assertEquals("count\tsum\n3000\t4501500\n", rows);
            } finally {
                ff.releaseAll();
                TaskWait.enter(previous);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testPayloadNarrowerThanItsFilterReadsEveryWindowAtOnce() throws Exception {
        assertMemoryLeak(() -> {
            // values of v that their aux entries hold, 16 bytes a row
            execute("CREATE TABLE t (ts TIMESTAMP, k LONG, b BYTE, h LONG256, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x, x::BYTE, rnd_long256(), 'v' || (x % 10) FROM long_sequence(20_480)");
            // one driver reads morsels of 2_048 rows, a window each
            sqlExecutionContext.changePageFrameSizes(2_048, 2_048);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the byte of b against the 8 bytes of k
                PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT k, b FROM t WHERE k % 100 = 0");
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
                // the 16 bytes of v against the 40 of k and h, once the payload of the first window measured them
                evidence = readEvidence(compiler, sqlExecutionContext, "SELECT k, h, v FROM t WHERE k % 100 = 0 AND h IS NOT NULL");
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPinnedWindowReleasedAfterNextOpenFreesItsMemory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(10_000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = select("SELECT x FROM t")) {
                final MemoryTracker first;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(result.ensureRows());
                    Assert.assertEquals(1, result.nextRow().getLong(0));
                    pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(0)).retainData());
                    first = sqlExecutionContext.getMemoryTracker();
                }
                // the pin keeps the window of the first execution, which that execution's tracker charges
                Assert.assertTrue("used " + first.getUsed(), first.getUsed() > 0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertNotSame(first, sqlExecutionContext.getMemoryTracker());
                    // the window, released while the second execution reads, frees its memory before its tracker
                    // returns to the pool, from which a later query takes it
                    pin.close();
                    pin = null;
                    Assert.assertEquals(0, first.getUsed());
                    long expected = 0;
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++expected, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(10_000, expected);
                }
            } finally {
                Misc.free(pin);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPinnedWindowReleasedAroundNextOpenStaysCold() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(10_000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = select("SELECT x FROM t")) {
                // the storages an execution that holds no batch takes without the memory of a window before
                final long fresh;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertRowsOfX(cursor, 1, 10_000);
                    fresh = metrics.get(PlanAnalysis.Metric.FRESH_STORAGES);
                }
                // a pin on the first batch of an execution, released after the execution ended and before the next opens,
                // or once the next has opened, as the test thread orders them
                for (boolean isReleasedBeforeOpen : new boolean[]{true, false}) {
                    final MemoryTracker first;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(0)).retainData());
                        // every row, so that no read of the execution is in flight as it ends
                        long expected = 0;
                        do {
                            while (result.remaining() > 0) {
                                Assert.assertEquals(++expected, result.nextRow().getLong(0));
                            }
                        } while (result.ensureRows());
                        Assert.assertEquals(10_000, expected);
                        first = sqlExecutionContext.getMemoryTracker();
                    }
                    // the pin keeps the window of the first execution, which that execution's tracker charges
                    Assert.assertTrue("used " + first.getUsed(), first.getUsed() > 0);
                    if (isReleasedBeforeOpen) {
                        pin.close();
                        pin = null;
                        Assert.assertEquals(0, first.getUsed());
                    }
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (!isReleasedBeforeOpen) {
                            // the pin keeps the tracker of the first execution from the second
                            Assert.assertNotSame(first, sqlExecutionContext.getMemoryTracker());
                            pin.close();
                            pin = null;
                            Assert.assertEquals(0, first.getUsed());
                        }
                        assertRowsOfX(cursor, 1, 10_000);
                        // the window of the first execution kept no memory for the windows of this one, which take as
                        // many storages without memory as those of an execution that followed none, all of them storages
                        // of the executions before
                        Assert.assertEquals(fresh, metrics.get(PlanAnalysis.Metric.FRESH_STORAGES));
                        Assert.assertEquals(0, metrics.get(PlanAnalysis.Metric.BUILT_STORAGES));
                        if (!isReleasedBeforeOpen) {
                            // no window of this execution charges the tracker of the first
                            Assert.assertEquals(0, first.getUsed());
                        }
                    }
                }
            } finally {
                Misc.free(pin);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadCountersMatchColumnRanges() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (ts TIMESTAMP, b BYTE, sh SHORT, i INT, l LONG, u UUID, l256 LONG256, v VARCHAR, s STRING, bi BINARY)
                    TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // values of one size: 20 bytes of VARCHAR data, 3 chars of STRING, 10 bytes of BINARY
            execute("""
                    INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::BYTE, x::SHORT, x::INT, x, rnd_uuid4(), rnd_long256(),
                    rpad(x::VARCHAR, 20, '.'), rpad((x % 1_000)::STRING, 3, '0'), rnd_bin(10, 10, 0)
                    FROM long_sequence(3_001)
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT * FROM t");
                // one window reads the partition: the rest after a first batch does not fill another
                final long[] bounds = {0, 3_001};
                new FileRanges()
                        .add(Long.BYTES, 0, bounds)
                        .add(Byte.BYTES, 0, bounds)
                        .add(Short.BYTES, 0, bounds)
                        .add(Integer.BYTES, 0, bounds)
                        .add(Long.BYTES, 0, bounds)
                        .add(16, 0, bounds)
                        .add(32, 0, bounds)
                        // the 16-byte aux entries and the data of VARCHAR
                        .add(16, 0, bounds)
                        .add(20, 0, bounds)
                        // the offsets of STRING and BINARY, one past the last row, and their data with its length
                        .add(Long.BYTES, Long.BYTES, bounds)
                        .add(Integer.BYTES + 3 * Character.BYTES, 0, bounds)
                        .add(Long.BYTES, Long.BYTES, bounds)
                        .add(Long.BYTES + 10, 0, bounds)
                        .assertReads(evidence, 1, 0);
            }
        });
    }

    @Test
    public void testReadCountersOfParallelScanMatchMorselRanges() throws Exception {
        // a limit that keeps each window to a batch, so that the drivers read the morsels in several windows
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, b BYTE, i INT, l LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // 30_000 rows an hour, whose VARCHAR values are a NULL, an inlined value and 20 bytes of data in turn
            engine.execute("""
                    INSERT INTO t SELECT ((x - 1) * 120_000)::TIMESTAMP, x::BYTE, x::INT, x,
                    CASE x % 3 WHEN 0 THEN NULL WHEN 1 THEN 'short' ELSE rpad(x::VARCHAR, 20, '.') END
                    FROM long_sequence(100_000)
                    """, context);
            // the page frames of the test split each partition among the 5 drivers of 4 workers and the query's thread, into
            // 5 morsels, of which those of 6_000 rows take several windows; frames of at least 30_000 rows make each partition a morsel, which takes
            // many windows
            for (int partitionFrames : new int[]{5, 1}) {
                final int leastWindows = partitionFrames == 5 ? 4 * 5 : 4 * 10;
                if (partitionFrames == 1) {
                    context.changePageFrameSizes(30_000, 1_000_000);
                }
                try {
                    // a morsel, which one driver reads in windows that carry the blocks at their boundaries, asks for
                    // the bytes from the aligned offset below its bytes in each file to the aligned offset above them,
                    // however the windows split it
                    final FileRanges ranges = new FileRanges();
                    for (long x = 1; x <= 100_000; x += 30_000) {
                        final long rows = Math.min(30_000, 100_001 - x);
                        final long frameRows = rows / partitionFrames;
                        long dataBytes = 0;
                        for (long lo = 0; lo < rows; lo += frameRows) {
                            final long hi = lo + frameRows;
                            final long dataLo = dataBytes;
                            for (long y = x + lo; y < x + hi; y++) {
                                dataBytes += y % 3 == 2 ? 20 : 0;
                            }
                            ranges.add(Long.BYTES, 0, lo, hi)
                                    .add(Byte.BYTES, 0, lo, hi)
                                    .add(Integer.BYTES, 0, lo, hi)
                                    .add(Long.BYTES, 0, lo, hi)
                                    .add(16, 0, lo, hi)
                                    .addBytes(dataLo, dataBytes);
                        }
                    }
                    for (String sql : new String[]{"SELECT * FROM t", "SELECT * FROM t ORDER BY ts DESC"}) {
                        final PlanAnalysis evidence = readEvidence(compiler, context, sql);
                        Assert.assertTrue(sql + ": drivers " + evidence.getMetric(PlanAnalysis.Metric.DRIVERS), evidence.getMetric(PlanAnalysis.Metric.DRIVERS) > 1);
                        Assert.assertTrue(sql + ": windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > leastWindows);
                        ranges.assertReads(evidence);
                    }
                } finally {
                    context.restoreToDefaultPageFrameSizes();
                }
            }
        });
    }

    @Test
    public void testReadFailureAfterCarriedBlockFailsQuery() throws Exception {
        // the second window's read of the INT column, which follows the block it carried from the first
        assertCarriedFailureThenRecovery(new ReadFailure("a.d", 2, false), "column=a, partitionIndex=0, offset=8196, size=11804, read=-1]");
    }

    @Test
    public void testReadFailureFailsQueryAndTableStillReads() throws Exception {
        final AtomicInteger failures = new AtomicInteger(1);
        final Set<Long> targetFds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public long read(long fd, long buf, long size, long offset) {
                return targetFds.contains(fd) && failures.getAndDecrement() > 0 ? -1 : super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, "a.d")) {
                    targetFds.add(fd);
                }
                return fd;
            }
        };
        assertFailureThenRecovery(ff, "could not read column file [table=failing, column=a, partitionIndex=0, offset=0");
    }

    @Test
    public void testReadWaitsInterleaveWithWalWaits() throws Exception {
        final ReadGate gate = new ReadGate();
        assertMemoryLeak(gate, () -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE waited AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the batches of 2_048 rows of the scan, two of every three rows each, and the waits for the reads of the
            // windows after the first between them, as the scan serves them without a wait for the WAL. The scan reads
            // the column of the filter alone, as the predicates that wait for the WAL read every window: the batches of
            // a window read late would hold the rows its filter keeps of each batch the scan read of it
            final IntList plain = pollBatches("SELECT v FROM waited WHERE v % 3 <> 0", gate, new StringSink());
            final int firstWindowRows = 2_048 * plain.indexOf(READ_WAIT, 0, plain.size());
            Assert.assertTrue(plain.toString(), firstWindowRows > 0);
            // the predicate waits for the WAL at a row the filter keeps: in the first window, at the first the filter
            // keeps of the second, whose read the query waits for first, and further in the second
            final int[] waitRows = {1_000, keptRow(firstWindowRows + 1), keptRow(firstWindowRows + 2_500)};
            for (int waitRow : waitRows) {
                final String sql = "SELECT v FROM waited WHERE test_latched_counter() AND v % 3 <> 0 AND (v <> " + waitRow
                        + " OR wait_wal_table('waiting'))";
                // those batches and waits, and the wait for the WAL right before the batch of the row that waits
                final IntList expected = new IntList();
                for (int i = 0, batch = 0, n = plain.size(); i < n; i++) {
                    final int value = plain.getQuick(i);
                    if (value != READ_WAIT && batch++ == (waitRow - 1) / 2_048) {
                        expected.add(WAL_WAIT);
                    }
                    expected.add(value);
                }
                execute("INSERT INTO waiting VALUES (0)");
                drainWalQueue();
                final StringSink expectedRows = new StringSink();
                TestLatchedCounterFunctionFactory.reset(null);
                printMapped(sql, expectedRows);
                // a transaction the row waits for
                execute("INSERT INTO waiting VALUES (0)");
                TestLatchedCounterFunctionFactory.reset(null);
                gate.grantedReads.set(0);
                final StringSink actual = new StringSink();
                TestUtils.assertEquals(sql, expected.toString(), pollBatches(sql, gate, actual).toString());
                TestUtils.assertEquals(sql, expectedRows, actual);
                // the filter evaluated each row once across both waits
                Assert.assertEquals(sql, 12_000, TestLatchedCounterFunctionFactory.getCount());
                Assert.assertTrue(sql, gate.grantedReads.get() > 0);
            }
            Assert.assertFalse(gate.isTimedOut.get());
        });
    }

    @Test
    public void testReadWaitsKeepBatchesFull() throws Exception {
        final ReadGate gate = new ReadGate();
        assertMemoryLeak(gate, () -> {
            execute("CREATE TABLE waited AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE partner AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the filter reads every column the scan reads: the batches of a window read late would hold the rows its
            // filter keeps of each batch the scan read of it
            final String[] queries = {
                    "SELECT v FROM waited WHERE v % 3 <> 0",
                    "SELECT a.v, b.v FROM waited a LEFT JOIN partner b ON a.v = b.v AND a.v + b.v > 2",
                    "SELECT v, sum(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM waited",
                    "SELECT ts, v, sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s, lag(v, 2) OVER (ORDER BY ts) l, row_number() OVER (ORDER BY ts) rn FROM waited"
            };
            final StringSink expectedMod3 = new StringSink();
            expectedMod3.put("v\n");
            for (int v = 1; v <= 12_000; v++) {
                if (v % 3 != 0) {
                    expectedMod3.put(v).put('\n');
                }
            }
            for (int q = 0; q < queries.length; q++) {
                // the scan serves batches of 2_048 of its rows, the waits for the reads of the windows after its first
                // between them, -1 in the list
                final IntList expected = new IntList();
                for (int lo = 1; lo <= 12_000; lo += 2_048) {
                    int rows = 0;
                    for (int v = lo, hi = Math.min(lo + 2_047, 12_000); v <= hi; v++) {
                        if (q > 0 || v % 3 != 0) {
                            rows++;
                        }
                    }
                    expected.add(rows);
                }
                final String sql = queries[q];
                final StringSink expectedRows = new StringSink();
                printMapped(sql, expectedRows);
                if (q == 0) {
                    TestUtils.assertEquals(sql, expectedMod3, expectedRows);
                }
                final StringSink actual = new StringSink();
                final IntList batches = pollBatches(sql, gate, actual);
                Assert.assertTrue(sql + ' ' + batches, batches.contains(READ_WAIT));
                while (batches.contains(READ_WAIT)) {
                    batches.remove(READ_WAIT);
                }
                TestUtils.assertEquals(sql, expected.toString(), batches.toString());
                TestUtils.assertEquals(sql, expectedRows, actual);
            }
            Assert.assertFalse(gate.isTimedOut.get());
        });
    }

    @Test
    public void testReadWaitsReevaluateNoRow() throws Exception {
        final ReadGate gate = new ReadGate();
        assertMemoryLeak(gate, () -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            execute("CREATE TABLE waited AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(15_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE partner AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(15_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // each query reads past the scan's first window, which the gate's grants show, and evaluates the counter once
            // for each row it reads:
            // a filter that cannot wait evaluates whole batches, one that can, as a wait for an applied transaction can,
            // the rows up to the last one the LIMIT reads; the n-th row v % 3 <> 0 keeps is v = 3n/2 - 1 for an even n,
            // 8_249 for the 5_500th, in the fifth batch, and 12_599 for the 8_400th, and every row joins one partner row
            final String mayWait = "(v <> 14_000 OR wait_wal_table('waiting'))";
            final String[] queries = {
                    "SELECT v FROM waited WHERE test_latched_counter() AND v % 3 <> 0 LIMIT 5_500",
                    "SELECT v FROM waited WHERE test_latched_counter() AND v % 3 <> 0",
                    "SELECT v FROM waited WHERE test_latched_counter() AND v % 3 <> 0 AND " + mayWait + " LIMIT 5_500",
                    "SELECT v FROM waited WHERE test_latched_counter() AND v % 3 <> 0 AND " + mayWait + " LIMIT 5, 5_500",
                    "SELECT v FROM waited WHERE test_latched_counter() AND v % 3 <> 0 AND " + mayWait + " LIMIT 8_400",
                    "SELECT a.v, b.v FROM waited a LEFT JOIN partner b ON a.v = b.v AND ((a.v + b.v > 0 AND test_latched_counter()) "
                            + "OR wait_wal_table('waiting')) LIMIT 8_400",
                    "SELECT a.v, b.v FROM waited a LEFT JOIN partner b ON a.v = b.v AND ((a.v + b.v > 0 AND test_latched_counter()) "
                            + "OR wait_wal_table('waiting'))",
                    "SELECT v, sum(CASE WHEN test_latched_counter() AND " + mayWait + " THEN v END) "
                            + "OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM waited LIMIT 8_400"
            };
            final int[] evaluated = {5 * 2_048, 15_000, 8_249, 8_249, 12_599, 8_400, 15_000, 8_400};
            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                final StringSink expected = new StringSink();
                TestLatchedCounterFunctionFactory.reset(null);
                printMapped(sql, expected);
                TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
                gate.grantedReads.set(0);
                final StringSink actual = new StringSink();
                pollBatches(sql, gate, actual);
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                TestUtils.assertEquals(sql, expected, actual);
                // the query waited for the read of its second window
                Assert.assertTrue(sql, gate.grantedReads.get() > 0);
            }
            Assert.assertFalse(gate.isTimedOut.get());
        });
    }

    @Test
    public void testReadWorkerCountAppliesToTheSharedEngineAfterClear() throws Exception {
        assertMemoryLeak(() -> Assert.assertEquals(2, engine.getFileReadPool().getWorkerCount()));
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            Assert.assertEquals(0, engine.getFileReadPool().getWorkerCount());
            execute("CREATE TABLE t AS (SELECT x a, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT count(), sum(a) FROM t").noRandomAccess().expectSize().returns("count\tsum\n1000\t500500\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReaderClosedWhileItsTasksRunFreesThem() throws Exception {
        final FileHolds ff = new FileHolds();
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x, x::VARCHAR v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY",
                    context);
            // the open of the aux file of v, the last file the open of the partition opens, and the first read of the
            // search of the interval, each of which lets go of what it holds as it completes after the factory closed
            final String[][] shapes = {
                    {"SELECT sum(x), max(v) FROM waited", "v.i"},
                    {"SELECT sum(x) FROM waited WHERE ts > '1970-01-01T00:10'", "ts.d"}
            };
            for (String[] shape : shapes) {
                final boolean isSearch = "ts.d".equals(shape[1]);
                final FileHold hold = isSearch ? ff.holdRead("waited~", "", shape[1]) : ff.holdOpen("waited~", "", shape[1]);
                final FileHold closed = ff.watchClose("waited~", "", shape[1]);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                final TaskWait.Sink previous = TaskWait.enter(wait -> {
                });
                try {
                    final RecordCursorFactory factory = compiler.compile(shape[0], context).getRecordCursorFactory();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals(shape[0], ResultBatch.Status.PENDING, Objects.requireNonNull(ResultBatch.of(cursor)).poll());
                        hold.awaitEntered();
                    } finally {
                        factory.close();
                    }
                    // the close of the factory waited for no task
                    Assert.assertTrue(shape[0], hold.isHeld());
                    Assert.assertEquals(shape[0], 1, closed.returned.getCount());
                    Assert.assertEquals(shape[0], 0, engine.getBusyReaderCount());
                    hold.release();
                    // the task closed the file it opened, and freed its path, as it completed
                    closed.awaitReturned();
                } finally {
                    ff.releaseAll();
                    TaskWait.enter(previous);
                    context.setQueryEngine(previousEngine);
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testReadsAlignTheirOffsetsLengthsAndAddresses() throws Exception {
        // the shapes of the carried blocks, under their memory limit, read fixed and variable-size columns, a column top,
        // intervals that search the designated timestamp, backward scans, limits, carried blocks, and the ends of the
        // files of closed partitions
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 << 20);
        final AlignedReads ff = new AlignedReads();
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            assertCarriedBlockShapesMatchMapped(engine, compiler, context);
            Assert.assertTrue("reads " + ff.reads.get(), ff.reads.get() > 0);
            // a column chunk starts at any byte of a Parquet file, and the last ends before the end of the file
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-02'", context);
            ff.reads.set(0);
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts < '1970-01-02T17:40:01.5'");
            assertMatchesMapped(compiler, context, "SELECT i, vc, bi FROM t WHERE i % 97 = 3 ORDER BY ts DESC");
            assertMatchesMapped(compiler, context, "SELECT * FROM t ORDER BY i, ts LIMIT 100");
            Assert.assertTrue("reads " + ff.reads.get(), ff.reads.get() > 0);
            Assert.assertEquals("first misaligned read: " + ff.misaligned.get(), 0, ff.misalignedReads.get());
        }, configuration, LOG));
    }

    @Test
    public void testReadsColumnFilesWithoutMappingThem() throws Exception {
        final Set<Long> columnFds = ConcurrentHashMap.newKeySet();
        final AtomicInteger columnReads = new AtomicInteger();
        final AtomicInteger columnMappings = new AtomicInteger();
        final AtomicInteger directOpens = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (columnFds.contains(fd)) {
                    columnMappings.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                return track(super.openRO(name), name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                directOpens.incrementAndGet();
                return track(super.openRODirect(name), name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(super.openRONoCache(name), name);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (columnFds.contains(fd)) {
                    columnReads.incrementAndGet();
                }
                return super.read(fd, buf, size, offset);
            }

            private long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "counted~")
                        && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i") || Utf8s.endsWithAscii(name, "data.parquet"))) {
                    columnFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE counted (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("INSERT INTO counted SELECT (x * 60_000_000)::TIMESTAMP, x, 'value ' || x FROM long_sequence(300)", context);
            for (String converted : new String[]{null, "1970-01-01T01", "1970-01-01T02"}) {
                if (converted != null) {
                    engine.execute("ALTER TABLE counted CONVERT PARTITION TO PARQUET LIST '" + converted + '\'', context);
                }
                columnReads.set(0);
                columnMappings.set(0);
                directOpens.set(0);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink sink = new StringSink();
                    // rows 60 to 179, whose values sort with 'value 99' last
                    TestUtils.printSql(compiler, context, "SELECT count(), sum(a), max(v) FROM counted WHERE ts >= '1970-01-01T01:00' AND ts < '1970-01-01T03:00'", sink);
                    TestUtils.assertEquals("count\tsum\tmax\n120\t14340\tvalue 99\n", sink);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                Assert.assertTrue("column reads " + columnReads.get(), columnReads.get() > 0);
                Assert.assertEquals(0, columnMappings.get());
                Assert.assertEquals(isDirect, directOpens.get() > 0);
            }
        }, configuration, LOG));
    }

    @Test
    public void testReleaseFailureKeepsItsErrorAndReleasesTheReader() throws Exception {
        // the close of the descriptor of a column file that the query opens first fails, and closes the file all the same
        final AtomicReference<String> failingFile = new AtomicReference<>();
        final AtomicLong failingFd = new AtomicLong(-1);
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public boolean close(long fd) {
                final boolean isClosed = super.close(fd);
                return isClosed && !(fd == failingFd.get() && failingFd.compareAndSet(fd, Long.MIN_VALUE));
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, Files.SEPARATOR + failingFile.get())) {
                    failingFd.compareAndSet(-1, fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE failing (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO failing SELECT (x * 60_000_000)::TIMESTAMP, x, 'value ' || x FROM long_sequence(1_000)", context);
            engine.execute("CREATE TABLE parquet_failing AS (SELECT * FROM failing) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO parquet_failing VALUES ('1970-01-02', 0, NULL)", context);
            engine.execute("ALTER TABLE parquet_failing CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // the scan still holds the partition that the limit ends in when it lets go of the reader, and the search
            // that sizes the interval for the negative limit keeps the designated timestamp file it opened until then
            final String[][] shapes = {
                    {"a.d", "SELECT a, v FROM failing LIMIT 3", "a\tv\n1\tvalue 1\n2\tvalue 2\n3\tvalue 3\n"},
                    {"ts.d", "SELECT a, v FROM failing WHERE ts > '1970-01-01T16:37' LIMIT -2", "a\tv\n999\tvalue 999\n1000\tvalue 1000\n"},
                    {"data.parquet", "SELECT a, v FROM parquet_failing LIMIT 3", "a\tv\n1\tvalue 1\n2\tvalue 2\n3\tvalue 3\n"}
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String[] shape : shapes) {
                    failingFile.set(shape[0]);
                    failingFd.set(-1);
                    try (RecordCursorFactory factory = compiler.compile(shape[1], context).getRecordCursorFactory()) {
                        try {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                TestUtils.assertCursor(shape[2], cursor, factory.getMetadata(), true, new StringSink());
                            }
                            Assert.fail(shape[1]);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "could not close " + (shape[0].endsWith(".parquet") ? "parquet" : "column") + " file [fd=");
                        }
                        // the release that failed let go of the readers of the execution all the same
                        Assert.assertEquals(shape[1], 0, engine.getBusyReaderCount());
                        assertFactory(factory, context, shape[2]);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testRepeatPublishersResumeFromWaitsAtEachStep() throws Exception {
        // a wait before every other step of every stage of every pipeline, the probe's and the joins' emissions included,
        // and the waits of their scans for their opens and reads, which the consumer's task wait takes: each stage
        // continues where the wait left it, the outputs publish the rows they collected before it, and the rows are
        // the mapped scan's, with reads inline and on the pool
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wb AS (SELECT x::INT id, rpad(x::VARCHAR, 200 + (x % 400)::INT, 'w')::VARCHAR v FROM long_sequence(4_000))");
            execute("CREATE TABLE wp AS (SELECT x, CASE WHEN x % 37 = 0 THEN NULL ELSE (x * 7_919 % 4_500)::INT END id FROM long_sequence(9_000))");
            execute("CREATE TABLE wl AS (SELECT x id, (x % 900)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE wr AS (SELECT x id, (x * 7 % 1_000)::INT k, rpad(x::VARCHAR, 20 + (x % 300)::INT, 'r')::VARCHAR s,"
                    + " timestamp_sequence('2023-12-31T23:00', 900_000) ts FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] queries = {
                    "SELECT wp.x, wb.id, wb.v FROM wp JOIN wb ON wp.id = wb.id",
                    "SELECT wp.x, wb.id, wb.v FROM wp FULL JOIN wb ON wp.id = wb.id",
                    "SELECT wp.x, wb.id, wb.v FROM wp LEFT JOIN wb ON wp.id = wb.id AND length(wb.v) > 100",
                    "SELECT wl.id, wr.id, wr.s FROM wl SPLICE JOIN wr ON (k)",
                    "SELECT wl.id, wr.id, wr.s FROM wl ASOF JOIN wr ON (k) WHERE wr.id > 0",
                    "SELECT wl.id, h.offset, wr.id, wr.s FROM (wl WHERE id > 0) wl HORIZON JOIN wr ON (k) LIST (-1s, 1s) AS h"
            };
            for (int workers : new int[]{0, 2}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
                // the read pool starts again with the worker count of the test
                engine.clear();
                for (String sql : queries) {
                    final StringSink expected = new StringSink();
                    printMapped(sql, expected);
                    final AtomicLong injected = new AtomicLong();
                    final StringSink actual = new StringSink();
                    // a join by time puts out the rows in the order of the time, and keeps none of them but the latest
                    final boolean isByTime = sql.contains("wr");
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isByTime ? 8L << 20 : 64L << 20);
                    final PlanAnalysis evidence;
                    try {
                        evidence = injectedRows(sql, injected, actual);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    if (isByTime) {
                        TestUtils.assertEquals(sql, expected, actual);
                    } else {
                        TestUtils.assertEquals(sql, sortedLines(expected), sortedLines(actual));
                    }
                    Assert.assertTrue(sql, injected.get() > 0);
                    Assert.assertEquals(sql, 0, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
        });
    }

    @Test
    public void testResumeAfterReadWaitEvaluatesEachRowOnce() throws Exception {
        final HeldRead ff = new HeldRead("waited~", "x.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(10_000))");
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger yields = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    yields.incrementAndGet();
                    super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                }
            };
            final String[] queries = {
                    "SELECT count(), sum(x) FROM waited WHERE test_latched_counter()",
                    // the step of the open that waits for the WAL reads the sub-query first, whose scan waits for the
                    // read: the step that runs again after the read keeps the value the sub-query read
                    "SELECT x FROM long_sequence(3) WHERE x <= (SELECT max(x) - 9_998 FROM waited WHERE test_latched_counter()) "
                            + "AND x IN (CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3)"
            };
            final String[] expectedResults = {
                    "count\tsum\n10000\t50005000\n",
                    "x\n1\n"
            };
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl counted = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)
            ) {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    execute("INSERT INTO waiting VALUES (1)");
                    drainWalQueue();
                    final StringSink expected = new StringSink();
                    TestLatchedCounterFunctionFactory.reset(null);
                    printMapped(sql, expected);
                    TestUtils.assertEquals(sql, expectedResults[q], expected);
                    execute("INSERT INTO waiting VALUES (1)");
                    TestLatchedCounterFunctionFactory.reset(null);
                    ff.hold();
                    final QueryEngine previousEngine = counted.getQueryEngine();
                    counted.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    final StringSink actual = new StringSink();
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, counted).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(counted)
                    ) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        // the consumer returns with saved state while the read is held, then resumes where it stopped
                        pollUntilEntered(result, ff.entered);
                        Assert.assertEquals(sql, ResultBatch.Status.PENDING, result.poll());
                        ff.release();
                        CursorPrinter.println(factory.getMetadata(), actual);
                        ResultBatch.Status status;
                        while ((status = result.poll()) != ResultBatch.Status.END) {
                            if (status == ResultBatch.Status.PENDING) {
                                drainWalQueue();
                            } else if (status == ResultBatch.Status.FAILED) {
                                throw result.getFailure();
                            }
                            while (result.remaining() > 0) {
                                CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                            }
                        }
                    } finally {
                        ff.release();
                        TaskWait.enter(previous);
                        counted.setQueryEngine(previousEngine);
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql, 10_000, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            // a consumer with a task-wait sink returns at a wait for a read rather than polling the breaker
            Assert.assertEquals(0, yields.get());
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testRuntimeIntervalsReadExplicitlyInEveryExecution() throws Exception {
        // the plan chooses how its scan reads as it is described: the first execution, whose scan reads the intervals
        // the description extracted, and the executions the plan builds for concurrent cursors read the column files,
        // and the plan serves no page frames, which explicit reads have none of
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a, (x * 60_000_000)::TIMESTAMP ts FROM long_sequence(600)) TIMESTAMP(ts) PARTITION BY HOUR");
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", 3_600_000_000L);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT a FROM t WHERE ts >= :lo", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) factory.getBaseFactory();
                Assert.assertFalse(batch.hasFrameRows());
                for (int i = 0; i < 2; i++) {
                    final PlanAnalysis firstMetrics = PlanAnalysis.forMetrics();
                    final PlanAnalysis secondMetrics = PlanAnalysis.forMetrics();
                    try (
                            RecordCursor first = openWithMetrics(batch, sqlExecutionContext, firstMetrics);
                            RecordCursor concurrent = openWithMetrics(batch, sqlExecutionContext, secondMetrics)
                    ) {
                        // rows 60 to 600, the minutes from the first hour on; AccessPathPlanning prunes unused ts so only column a is read
                        assertReadRows(first, 541, 178_530);
                        assertReadRows(concurrent, 541, 178_530);
                    }
                    Assert.assertEquals(541 * Long.BYTES, firstMetrics.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
                    Assert.assertEquals(541 * Long.BYTES, secondMetrics.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReleasedWindowOfAQueryWithoutATrackerIsFreedUntracked() throws Exception {
        // the read of the window the driver reads ahead, while the owner reads the rows of the first
        final HeldRead ff = new HeldRead("waited~", "x.d", 1);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(20_000))", context);
            // one morsel
            context.changePageFrameSizes(1_000_000, 1_000_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final ReleasedWindows released = new ReleasedWindows(engine);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", context).getRecordCursorFactory()) {
                // the batch factory itself, which no registration of the query gives a tracker
                final RecordCursorFactory batch = factory.getBaseFactory();
                Assert.assertNull(context.getMemoryTracker());
                Assert.assertEquals(200_010_000, sumRows(batch.getCursor(context)));
                final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                ff.hold();
                final RecordCursor cursor = batch.getCursor(context);
                try {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    ff.awaitEntered();
                } catch (Throwable th) {
                    ff.release();
                    Misc.free(cursor);
                    throw th;
                }
                cursor.close();
                Assert.assertTrue(released.isInFlight());
                final long held = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                Assert.assertTrue("held " + (held - idle), held - idle >= ff.heldSize);
                ff.release();
                released.awaitSettled();
                Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));
                Assert.assertEquals(200_010_000, sumRows(batch.getCursor(context)));
            } finally {
                released.close();
                ff.release();
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testReleasedWindowWhoseFilesFailToCloseIsFreed() throws Exception {
        // the read of the window the driver reads ahead, while the owner reads the rows of the first
        final HeldRead ff = new HeldRead("waited~", "x.d", 1);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(20_000))", context);
            // one morsel
            context.changePageFrameSizes(1_000_000, 1_000_000);
            ff.hold();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final ReleasedWindows released = new ReleasedWindows(engine);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", context).getRecordCursorFactory()) {
                final RecordCursor cursor = factory.getCursor(context);
                final MemoryTracker tracker = context.getMemoryTracker();
                try {
                    Assert.assertTrue(cursor.hasNext());
                    ff.awaitEntered();
                } catch (Throwable th) {
                    ff.release();
                    Misc.free(cursor);
                    throw th;
                }
                // the read keeps the last reference to the files of the partition, whose close then fails
                cursor.close();
                Assert.assertTrue(released.isInFlight());
                ff.failCloses(true);
                ff.release();
                released.awaitSettled();
                // the thread of the pool logged the failure, and freed the window all the same
                Assert.assertEquals(0, tracker.getUsed());
                ff.failCloses(false);
                Assert.assertEquals(200_010_000, sumRows(factory.getCursor(context)));
            } finally {
                released.close();
                ff.failCloses(false);
                ff.release();
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testScanOpensNoFileOfTheColumnsItLeavesUnread() throws Exception {
        // a scan whose consumer keeps a column by locator and reads it back itself neither reads nor opens its files: the
        // read-back alone opens them, once a partition it reads rows back from. The width of a column of variable size
        // opens its aux file in 4 of the 12 partitions, an execution, and a window, which locates whatever the width,
        // opens none
        final ConcurrentHashMap<String, AtomicInteger> opens = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, AtomicInteger> widthOpens = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                count(widthOpens, name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                count(opens, name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                count(opens, name);
                return super.openRONoCache(name);
            }

            private void count(ConcurrentHashMap<String, AtomicInteger> counts, LPSZ name) {
                if (Utf8s.containsAscii(name, "uo~")) {
                    final String path = Utf8s.stringFromUtf8Bytes(name);
                    counts.computeIfAbsent(path.substring(path.lastIndexOf(Files.SEPARATOR) + 1), file -> new AtomicInteger()).incrementAndGet();
                }
            }
        };
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE uo AS (SELECT x id, rnd_long() r, (x % 7)::INT k, rpad(x::VARCHAR, 1_000, 's')::VARCHAR s,
                        timestamp_sequence('2024-01-01', 36_000_000) ts
                    FROM long_sequence(1_200)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final int partitions = 12;
            // {query, the files the scan opens, those the read-back alone opens, the aux files the width opens}
            final String[][] queries = {
                    {"SELECT id, s FROM uo ORDER BY r", "id.d r.d", "s.d s.i", "s.i"},
                    {"SELECT id, s, sum(r) OVER (PARTITION BY k) w FROM uo", "k.d r.d", "id.d s.d s.i", ""}
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String[] query : queries) {
                    final String sql = query[0];
                    final StringSink expected = new StringSink();
                    printMapped(sql, expected);
                    for (int execution = 0; execution < 2; execution++) {
                        opens.clear();
                        widthOpens.clear();
                        final PlanAnalysis evidence = batchEvidence(compiler, sql, expected);
                        Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS) > 0);
                        int files = 0;
                        for (String file : query[1].split(" ")) {
                            Assert.assertEquals(sql + ": " + file, partitions, opens.getOrDefault(file, new AtomicInteger()).get());
                            files++;
                        }
                        for (String file : query[2].split(" ")) {
                            Assert.assertEquals(sql + ": " + file, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), opens.getOrDefault(file, new AtomicInteger()).get());
                            files++;
                        }
                        // the scan and the read-back open no other file of the table
                        Assert.assertEquals(sql, files, opens.size());
                        Assert.assertEquals(sql, query[3].isEmpty() ? 0 : 1, widthOpens.size());
                        if (!query[3].isEmpty()) {
                            Assert.assertEquals(sql, 4, widthOpens.get(query[3]).get());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSecondExecutionRunsWhileTheFirstOnesReadIsHeld() throws Exception {
        // the read of the window the first execution reads ahead, which holds one thread of the pool while the second
        // execution reads on the other
        final HeldRead ff = new HeldRead("waited~", "x.d", 1);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(20_000))", context);
            // one morsel
            context.changePageFrameSizes(1_000_000, 1_000_000);
            ff.hold();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final ReleasedWindows released = new ReleasedWindows(engine);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM waited", context).getRecordCursorFactory()) {
                final RecordCursor first = factory.getCursor(context);
                final MemoryTracker firstTracker = context.getMemoryTracker();
                try {
                    Assert.assertTrue(first.hasNext());
                    Assert.assertEquals(1, first.getRecord().getLong(0));
                    ff.awaitEntered();
                } catch (Throwable th) {
                    ff.release();
                    Misc.free(first);
                    throw th;
                }
                first.close();
                Assert.assertTrue(released.isInFlight());
                final int handOffs = released.getHandOffs();
                // the second execution of the factory opens the files of the partition anew and reads every row, while
                // the read of the first execution, which keeps the files it opened, is held
                try (RecordCursor second = factory.getCursor(context)) {
                    long count = 0;
                    long sum = 0;
                    while (second.hasNext()) {
                        count++;
                        sum += second.getRecord().getLong(0);
                    }
                    Assert.assertEquals(20_000, count);
                    Assert.assertEquals(200_010_000, sum);
                }
                Assert.assertTrue(released.isInFlight());
                Assert.assertEquals(handOffs, released.getHandOffs());
                Assert.assertTrue("used " + firstTracker.getUsed(), firstTracker.getUsed() >= ff.heldSize);
                ff.release();
                released.awaitSettled();
                Assert.assertEquals(0, firstTracker.getUsed());
                // and the factory reads once more, through the storages the first execution's read returned
                Assert.assertEquals(200_010_000, sumRows(factory.getCursor(context)));
            } finally {
                released.close();
                ff.release();
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testShortAuxReadAfterCarriedBlockFailsQuery() throws Exception {
        // the second window needs bytes [32_784, 80_000) of the VARCHAR entries, and reads past the page cache from the
        // block after the one it carried; through it, the boundary falls on a long, which it reads: half that read
        // leaves the window short of its last entries
        final long readOffset = isDirect ? 36_864 : 32_784;
        final long readLength = (80_000 + alignment() - 1) / alignment() * alignment() - readOffset;
        assertCarriedFailureThenRecovery(new ReadFailure("v.i", 2, true),
                "column=v, partitionIndex=0, offset=32784, size=47216, read=" + (readOffset + readLength / 2 - 32_784) + ']');
    }

    @Test
    public void testShortReadAfterCarriedBlockFailsQuery() throws Exception {
        // the second window reads from the block after the one it carried, to the end of the rows: half that read
        // leaves the window short of its last values
        final long readOffset = (8_196 + alignment() - 1) / alignment() * alignment();
        final long readLength = (20_000 + alignment() - 1) / alignment() * alignment() - readOffset;
        assertCarriedFailureThenRecovery(new ReadFailure("a.d", 2, true),
                "column=a, partitionIndex=0, offset=8196, size=11804, read=" + (readOffset + readLength / 2 - 8_196) + ']');
    }

    @Test
    public void testShortReadFailsQuery() throws Exception {
        final Set<Long> targetFds = ConcurrentHashMap.newKeySet();
        final AtomicInteger failures = new AtomicInteger(1);
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public long read(long fd, long buf, long size, long offset) {
                final long bytes = super.read(fd, buf, size, offset);
                return targetFds.contains(fd) && failures.getAndDecrement() > 0 ? bytes / 2 : bytes;
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, "v.d")) {
                    targetFds.add(fd);
                }
                return fd;
            }
        };
        assertFailureThenRecovery(ff, "could not read column file [table=failing, column=v, partitionIndex=0");
    }

    @Test
    public void testSinkRefusingReadWaitFailsCountAndTableStillReads() throws Exception {
        // a limit under which a LIMIT that keeps more rows than a tail would hold counts the filtered rows first, on the
        // consumer, whose task wait the count's wait for its first window joins: the pool holds the read of that window,
        // so that the count finds it in flight and waits. The sink lets the count wait for what comes before, the open of
        // the partition on the pool, and each poll resumes the count, which waits again while the open is in flight
        final HeldRead ff = new HeldRead("waited~", "x.d");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waited AS (SELECT x FROM long_sequence(10_000))");
            final String sql = "SELECT x FROM waited WHERE x % 3 <> 0 LIMIT -5_000";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                ff.hold();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    if (ff.isEntered()) {
                        throw CairoException.nonCritical().put("sink refused the wait");
                    }
                });
                final ReleasedWindows released = new ReleasedWindows(engine);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                    final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                    try {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        ResultBatch.Status status;
                        while ((status = result.poll()) == ResultBatch.Status.PENDING) {
                            Os.pause();
                        }
                        Assert.assertEquals(ResultBatch.Status.FAILED, status);
                        TestUtils.assertContains(((CairoException) result.getFailure()).getFlyweightMessage(), "sink refused the wait");
                    } catch (Throwable th) {
                        ff.release();
                        Misc.free(cursor);
                        throw th;
                    }
                    // the failed count let go of the window whose read the pool holds, which the read frees as it
                    // completes, after the close
                    closeWhileReadIsHeld(cursor, ff, released, tracker);
                } finally {
                    released.close();
                    ff.release();
                    TaskWait.enter(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                final StringSink expected = new StringSink();
                expected.put("x\n");
                final IntList kept = new IntList(6_667);
                for (int x = 1; x <= 10_000; x++) {
                    if (x % 3 != 0) {
                        kept.add(x);
                    }
                }
                for (int i = kept.size() - 5_000; i < kept.size(); i++) {
                    expected.put(kept.getQuick(i)).put('\n');
                }
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, sql, expected);
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testSizesMatchThoseOfMappedScans() throws Exception {
        // the scans report and count the rows of a query as a scan of mapped frames does: an interval
        // scan reports no size and counts the rows of its intervals
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            // rows 1 to 300 every 10 minutes from the epoch, 144 of them on the second day, then rows 301 to 600 from the
            // fifth day on
            execute("""
                    INSERT INTO t SELECT CASE WHEN x <= 300 THEN x * 600_000_000 ELSE 172_800_000_000 + x * 600_000_000 END::TIMESTAMP,
                    x::INT, 's' || x FROM long_sequence(600)""");
            final Object[][] sizes = {
                    {"SELECT * FROM t", 600L, 600L},
                    {"SELECT * FROM t WHERE ts IN '1970-01-02'", -1L, 144L},
                    {"SELECT * FROM t LIMIT 3, 12", 9L, 9L},
                    {"SELECT * FROM t LIMIT -5, -2", 3L, 3L},
                    {"SELECT * FROM t WHERE ts IN '1970-01-02' LIMIT 3, 12", -1L, 9L},
                    {"SELECT * FROM t WHERE ts IN '1970-01-02' LIMIT -5, -2", -1L, 3L}
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String mode : new String[]{"io", "mmap"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    for (Object[] size : sizes) {
                        final String sql = (String) size[0];
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (
                                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            Assert.assertEquals(mode + ": " + sql, size[1], cursor.size());
                            final RecordCursor.Counter counter = new RecordCursor.Counter();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                            Assert.assertEquals(mode + ": " + sql, size[2], counter.get());
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSortByLocatorAllocatesNothingPerBatch() throws Exception {
        // the sort reads its rows back in batches of the same windows, lists and buffers, which grow to the most a batch
        // needs and stay: an execution that emits four times the batches allocates no more than one of a quarter of them.
        // Each takes the least it allocated in the passes after the first two, as the compilations that replace the code
        // of a path allocate now and then until they settle
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 100, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 60_000_000) ts
                    FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, v FROM t ORDER BY r LIMIT $1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    RecordCursorFactory factory = select(sql)
            ) {
                final long threadId = Thread.currentThread().threadId();
                final long[] allocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                final long[] limits = {8_192, 32_768};
                for (int pass = 0; pass < 8; pass++) {
                    for (int i = 0; i < 2; i++) {
                        bindVariableService.setLong(0, limits[i]);
                        final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                        long rows = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                rows++;
                            }
                        }
                        if (pass > 1) {
                            allocated[i] = Math.min(allocated[i], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                        }
                        Assert.assertEquals(limits[i], rows);
                    }
                }
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(limits[1], countRows(cursor));
                    evidence = metrics.metrics();
                }
                Assert.assertEquals(limits[1], evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                // 12 batches more, of 2_048 rows each, so an allocation per batch or row would take kilobytes
                Assert.assertTrue(allocated[0] + " then " + allocated[1], allocated[1] <= allocated[0] + 1_024);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSortByLocatorCancelledWhileReadBackIsHeldReleasesEverything() throws Exception {
        // the read of a read-back is in flight as the query ends: closed by its consumer, which polls under a task wait,
        // or cancelled while the read-back waits for it in place, the query lets go of the window, which the read frees
        // as it completes, and of the files, and the table reads again
        final ReadBackFiles ff = new ReadBackFiles("held~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE held AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 4_200, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, v FROM held ORDER BY r";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlCompiler compiler = engine.getSqlCompiler(); ReleasedWindows released = new ReleasedWindows(engine)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                for (boolean isPolled : new boolean[]{true, false}) {
                    breaker.reset();
                    ff.holdReadBack(false);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        try {
                            if (isPolled) {
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                                }));
                                while (!ff.isEntered()) {
                                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                                }
                            } else {
                                final CountDownLatch cancelled = new CountDownLatch(1);
                                final Thread canceller = new Thread(() -> {
                                    try {
                                        ff.awaitEntered();
                                        breaker.cancel();
                                    } catch (Throwable th) {
                                        throw new AssertionError(th);
                                    } finally {
                                        cancelled.countDown();
                                    }
                                });
                                canceller.start();
                                try {
                                    countRows(cursor);
                                    Assert.fail("expected the cancellation");
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isInterruption());
                                } finally {
                                    Assert.assertTrue(cancelled.await(60, TimeUnit.SECONDS));
                                    canceller.join();
                                }
                            }
                        } catch (Throwable th) {
                            ff.releaseHold();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the query lets go of the window whose read the pool holds, which the query's memory still
                        // charges, and which the read frees as it completes
                        cursor.close();
                        Assert.assertTrue(released.isInFlight());
                        Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() > 0);
                        ff.releaseHold();
                        released.awaitSettled();
                        Assert.assertEquals(0, tracker.getUsed());
                    } finally {
                        ff.reset();
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                breaker.reset();
                assertMatchesMapped(compiler, sqlExecutionContext, sql);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }

    @Test
    public void testSortByLocatorCopiesAColumnWhoseWidthNoAuxFileTells() throws Exception {
        // the sort measures the width of s from the aux files of 4 of the 5 partitions, those of 2024-01-01, 02, 03 and 05: a
        // partition whose aux file does not open tells nothing. While none opens, the sort copies s as a narrow column,
        // which the scan reads; while 2024-01-05's alone opens, its 200-byte values tell the width, and the sort reads s
        // back, as it does once every file opens
        final AtomicBoolean isAuxFailing = new AtomicBoolean();
        // the partition whose aux file opens while the others fail, none when null
        final AtomicReference<String> openingPartition = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isAuxFailing.get() && Utf8s.containsAscii(name, "t~") && Utf8s.endsWithAscii(name, "s.i")) {
                    final String opening = openingPartition.get();
                    if (opening == null || !Utf8s.containsAscii(name, opening)) {
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 4_200, 's')::VARCHAR s,
                        timestamp_sequence('2024-01-01', 144_000_000) ts
                    FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, s FROM t ORDER BY r";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final StringSink expected = new StringSink();
                printMapped(sql, expected);
                isAuxFailing.set(true);
                try {
                    Assert.assertEquals(0, batchEvidence(compiler, sql, expected).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    openingPartition.set("2024-01-05");
                    Assert.assertEquals(3_000, batchEvidence(compiler, sql, expected).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                } finally {
                    isAuxFailing.set(false);
                }
                Assert.assertEquals(3_000, batchEvidence(compiler, sql, expected).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
            }
        });
    }

    @Test
    public void testSortByLocatorLocatesValuesOfSixtyFourBytesAndMore() throws Exception {
        // a column of variable size is kept by locator when its values take 64 bytes a row of its data file or more: read
        // back in no order, a narrower value costs a read of its own, an aligned block past the page cache, where a copy
        // takes its bytes alone. VARCHARs of 63 and 64 bytes, STRINGs of 29 and 30 chars, 62 and 64 bytes with their
        // length, and short VARCHARs, inlined in their entries, which take no data
        final ReadBackFiles ff = new ReadBackFiles("w~", "v64.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE w AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 63, 'v')::VARCHAR v63, rpad(x::VARCHAR, 64, 'v')::VARCHAR v64,
                        rpad(x::VARCHAR, 29, 's')::STRING s29, rpad(x::VARCHAR, 30, 's')::STRING s30, ('i' || (x % 100))::VARCHAR vi,
                        rpad(x::VARCHAR, 4_095, 'm')::VARCHAR v4095, rpad(x::VARCHAR, 4_096, 'x')::VARCHAR v4096,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final int partitions = 21;
            // Top-K (Publishing.ANY_ORDER) locates var-size columns >= 64 B and copies < 64 B.
            final String topKSql = "SELECT a, v63, v64, s29, s30, vi FROM w ORDER BY r LIMIT 2_000";
            // Full scattered ORDER BY (Publishing.SORTED) copies < 4_096 B sequentially and locates >= 4_096 B.
            final String fullSql = "SELECT a, v64, v4095, v4096 FROM w ORDER BY r";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final StringSink expected = new StringSink();
                printMapped(compiler, sqlExecutionContext, topKSql, expected);
                assertMatchesExpected(compiler, sqlExecutionContext, topKSql, expected);
                ff.reset();
                final PlanAnalysis evidence = batchEvidence(compiler, topKSql, expected);
                Assert.assertEquals(2_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                // the scan opens every file of the copied columns of a partition once, and the read-back alone those of the
                // located columns
                for (String file : new String[]{"v64.d", "v64.i", "s30.d", "s30.i"}) {
                    Assert.assertEquals(file, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens(file));
                    Assert.assertEquals(file, 0, ff.readBytes(file, false));
                    Assert.assertTrue(file, ff.readBytes(file, true) > 0);
                }
                for (String file : new String[]{"v63.d", "v63.i", "s29.d", "s29.i", "vi.d", "vi.i"}) {
                    Assert.assertEquals(file, partitions, ff.opens(file));
                    Assert.assertEquals(file, 0, ff.readBytes(file, true));
                }

                expected.clear();
                printMapped(compiler, sqlExecutionContext, fullSql, expected);
                assertMatchesExpected(compiler, sqlExecutionContext, fullSql, expected);
                ff.reset();
                final PlanAnalysis fullEvidence = batchEvidence(compiler, fullSql, expected);
                Assert.assertEquals(3_000, fullEvidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                for (String file : new String[]{"v4096.d", "v4096.i"}) {
                    Assert.assertEquals(file, fullEvidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens(file));
                    Assert.assertEquals(file, 0, ff.readBytes(file, false));
                    Assert.assertTrue(file, ff.readBytes(file, true) > 0);
                }
                for (String file : new String[]{"v64.d", "v64.i", "v4095.d", "v4095.i"}) {
                    Assert.assertEquals(file, partitions, ff.opens(file));
                    Assert.assertEquals(file, 0, ff.readBytes(file, true));
                }
            }
        });
    }

    @Test
    public void testSortByLocatorMatchesMapped() throws Exception {
        // the sort keeps its columns of variable size by locator and reads them back from the column files as it emits its
        // rows, in an order of its own across the partitions: values of every type of variable size, NULL and empty ones,
        // 4-byte UTF-8, and a column added after the first rows, which the partitions before it hold no file of; and copies
        // vs, whose short values take no data
        keepFileValuesWide();
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (SELECT
                        x a,
                        (x * 7_919 % 1_000)::INT k,
                        CASE WHEN x % 11 = 0 THEN NULL WHEN x % 11 = 1 THEN '' WHEN x % 11 = 2 THEN '\uD83D\uDE00' || x
                            ELSE rpad('v' || x, 20 + (x % 300)::INT, '\u00e9') END v,
                        CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN '' ELSE 's' || x || rpad('', 40 + 2 * (x % 20)::INT, '\uD834\uDD1E') END::STRING s,
                        rnd_bin(64, 160, 4) b,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, x * 0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] END arr,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE 'i' || (x % 100) END vs,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("ALTER TABLE t ADD COLUMN late VARCHAR", context);
            engine.execute("""
                    INSERT INTO t SELECT 3_000 + x, (x * 31 % 1_000)::INT, rpad('w' || x, 90, 'w'), rpad('s' || x, 50, 's'), rnd_bin(64, 96, 0),
                        ARRAY[-x::DOUBLE, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0], 'j' || x, '2024-01-21T21:00'::TIMESTAMP + x * 600_000_000,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE rpad('late ' || x, 100, '!') END
                    FROM long_sequence(500)
                    """, context);
            engine.execute("CREATE TABLE e (a LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            // one row, whose value of 70 bytes the sort keeps by locator
            engine.execute("CREATE TABLE o AS (SELECT 7L a, rpad('one', 70, '!') v, '2024-01-01'::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String emptyExpected = "a\tv\n";
            final String oneExpected = "a\tv\n7\t" + rpadChar("one", 70, '!') + "\n";
            final String[] shapes = {
                    "SELECT a, k, v, s, b, arr, vs, late FROM t ORDER BY k, a",
                    "SELECT a, k, v, s, b, arr, vs, late FROM t ORDER BY k, a LIMIT 100_000",
                    "SELECT a, v, late FROM t ORDER BY k DESC, a DESC LIMIT 100_000",
                    "SELECT a, v, s FROM t ORDER BY k, a LIMIT 37",
                    "SELECT a, v, s FROM t ORDER BY k, a LIMIT -37",
                    "SELECT a, v, arr FROM t ORDER BY k DESC, a LIMIT 100, 160",
                    "SELECT a, v, late FROM t WHERE k <> 3 ORDER BY k, a LIMIT 100_000",
                    // the timestamp descending, which the scan does not serve: it reads forward, and the sort orders every row
                    "SELECT a, k, v FROM t ORDER BY ts DESC, k",
                    // one partition of the table, and only its rows of the column added after them
                    "SELECT a, v, s FROM t WHERE ts IN '2024-01-03' ORDER BY k, a LIMIT 100_000",
                    "SELECT a, late FROM t WHERE ts > '2024-01-21T21' ORDER BY k, a LIMIT 100_000",
                    "SELECT a, v FROM e ORDER BY a LIMIT 100_000",
                    "SELECT a, v FROM o ORDER BY a LIMIT 100_000"
            };
            overPartitionFormats(engine, compiler, context, "t", () -> {
                for (String sql : shapes) {
                    if (sql.contains("FROM e ")) {
                        assertMatchesMappedAndExpected(compiler, context, sql, emptyExpected);
                    } else if (sql.contains("FROM o ")) {
                        assertMatchesMappedAndExpected(compiler, context, sql, oneExpected);
                    } else {
                        assertMatchesMapped(compiler, context, sql);
                    }
                    // Top-K and non-scattered sorts (Publishing.ANY_ORDER, e.g. ORDER BY ts DESC) locate >= 64 B
                    // var-size columns and read each emitted row back once; unbounded scattered sorts
                    // (Publishing.SORTED) copy moderate-width (< 4 KiB) var-size columns sequentially during the scan.
                    final boolean isScatteredSort = !sql.contains(" LIMIT ") && !sql.contains("ORDER BY ts DESC");
                    final long expectedRefetched = isScatteredSort ? 0L : mappedRowCount(compiler, context, sql);
                    Assert.assertEquals(sql, expectedRefetched, readEvidence(compiler, context, sql).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            });
        });
    }

    @Test
    public void testSortByLocatorReadBackBoundsItsReadsAndOpens() throws Exception {
        // the read-back reads each row's value and aux entry by extents whose gaps the bytes of a row bound, about three
        // times the bytes its rows need at most, and the alignment of each row's ranges more; it opens the files of the
        // located column alone, once a partition in scan order, and keeps the partitions it read most recently open
        final ReadBackFiles ff = new ReadBackFiles("bound~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            // 12 partitions of 1_000 rows of values of 4 KiB and more
            execute("""
                    CREATE TABLE bound AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 4_096 + (x % 50)::INT, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 3_600_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final int partitions = 12;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int openPartitions : new int[]{16, 1}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LOCATOR_OPEN_PARTITIONS, openPartitions);
                    for (String order : new String[]{"a", "r"}) {
                        final String sql = "SELECT a, v FROM bound ORDER BY " + order;
                        final StringSink expected = new StringSink();
                        printMapped(sql, expected);
                        ff.reset();
                        final PlanAnalysis evidence = batchEvidence(compiler, sql, expected);
                        Assert.assertEquals(sql, 12_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                        // a row needs its 16-byte aux entry and its value from each of the two files of v
                        Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES) >= 12_000L * (16 + 4_096));
                        Assert.assertTrue(sql + ": read " + evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES) + ", needed " + evidence.getMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES),
                                evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES) <= 3 * evidence.getMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES) + 2 * alignment() * 2 * 12_000);
                        // the scan opens each file of a partition it reads once, and none of v, and the read-back those of v
                        // alone, once a partition in scan order, and of a partition it returns to after the most recent it
                        // keeps open
                        Assert.assertEquals(sql, partitions, ff.opens("a.d"));
                        Assert.assertEquals(sql, order.equals("r") ? partitions : 0, ff.opens("r.d"));
                        Assert.assertEquals(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("v.d"));
                        Assert.assertEquals(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS), ff.opens("v.i"));
                        if (order.equals("a") || openPartitions == 16) {
                            Assert.assertEquals(sql, partitions, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS));
                        } else {
                            Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS) > partitions);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSortByLocatorReadBackFailureSurfacesAndTableStillReads() throws Exception {
        // the open, or a read, of a file the read-back opens after the scan read the table fails: the query fails with the
        // error, the read-back lets go of what it held, and the table reads again
        final ReadBackFiles ff = new ReadBackFiles("rb~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE rb AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 4_200, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, v FROM rb ORDER BY r";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isOpenFailing : new boolean[]{true, false}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        ff.failReadBack(isOpenFailing);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            countRows(cursor);
                            Assert.fail("expected the read-back to fail");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), isOpenFailing ? "could not open column file" : "could not read column file");
                            TestUtils.assertContains(e.getFlyweightMessage(), isOpenFailing ? "v.d" : "column=v");
                        } finally {
                            ff.reset();
                        }
                        Assert.assertTrue(ff.isFailed());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    assertMatchesMapped(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testSortByLocatorReadsTheSnapshotOfItsScan() throws Exception {
        // a change of the table between the scan and the first read-back, which waits for its open meanwhile, leaves the
        // rows the sort emits as the scan read them: the read-back reads the files of the snapshot the execution holds.
        // TRUNCATE of a table that is not WAL, which would truncate its files in place, waits for no reader: it fails
        // while the query reads the table
        final ReadBackFiles ff = new ReadBackFiles("snap~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            final String sql = "SELECT a, v FROM snap ORDER BY k, a";
            final StringSink expectedSnapshot = new StringSink();
            expectedSnapshot.put("a\tv\n");
            for (int k = 0; k < 97; k++) {
                for (int a = k == 0 ? 97 : k; a <= 3_000; a += 97) {
                    expectedSnapshot.put(a).put('\t').put(rpadChar(Integer.toString(a), 4_200, 'v')).put('\n');
                }
            }
            final String[] changes = {
                    "ALTER TABLE snap DROP PARTITION LIST '2024-01-02'",
                    "ALTER TABLE snap ADD COLUMN z VARCHAR",
                    "UPDATE snap SET v = 'changed ' || a WHERE a % 2 = 0",
                    "TRUNCATE TABLE snap",
                    "TRUNCATE TABLE snap"
            };
            for (int c = 0; c < changes.length; c++) {
                final String change = changes[c];
                final boolean isWal = c < changes.length - 1;
                execute("CREATE TABLE snap AS (SELECT x a, (x % 97)::INT k, rpad(x::VARCHAR, 4_200, 'v')::VARCHAR v,"
                        + " timestamp_sequence('2024-01-01', 90_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY "
                        + (isWal ? "DAY WAL" : "NONE BYPASS WAL"));
                drainWalQueue();
                final StringSink expected = new StringSink();
                printMapped(sql, expected);
                TestUtils.assertEquals(change, expectedSnapshot, expected);
                ff.holdReadBack(true);
                final StringSink actual = new StringSink();
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                    }));
                    CursorPrinter.println(factory.getMetadata(), actual);
                    boolean isChanged = false;
                    for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                        Assert.assertNotEquals(change, ResultBatch.Status.FAILED, status);
                        if (!isChanged && ff.isEntered()) {
                            // the scan has read the table, and the read-back of the first batch waits for its open
                            try (SqlExecutionContextImpl changeContext = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                                changeContext.setQueryEngine(QueryEngine.BATCH);
                                if (isWal) {
                                    execute(change, changeContext);
                                    drainWalQueue();
                                } else {
                                    try {
                                        execute(change, changeContext);
                                        Assert.fail("expected the active query to fail " + change);
                                    } catch (SqlException e) {
                                        TestUtils.assertContains(e.getFlyweightMessage(), "there is an active query against 'snap'");
                                    }
                                }
                            }
                            isChanged = true;
                            ff.releaseHold();
                        }
                        while (result.remaining() > 0) {
                            CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                        }
                    }
                    Assert.assertTrue(change, isChanged);
                } finally {
                    ff.reset();
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
                TestUtils.assertEquals(change, expectedSnapshot, actual);
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("DROP TABLE snap");
                drainWalQueue();
            }
            Assert.assertFalse(ff.isGuardFired());
        });
    }


    @Test
    public void testSortByLocatorResumesFromWaitsAtEachStep() throws Exception {
        // a wait before every other step of every stage of every pipeline, the sort's emission included, and the waits of
        // its read-backs for their opens and reads, which the consumer's task wait takes: the sort continues each
        // read-back where the wait left it, and returns the mapped scan's rows, with reads inline and on the pool
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, (x * 7_919 % 1_000)::INT k, rpad(x::VARCHAR, 4_096 + (x % 200)::INT, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 300_000_000) ts
                    FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    "SELECT a, v FROM t ORDER BY k, a",
                    "SELECT a, v FROM t ORDER BY k DESC, a LIMIT 300",
                    "SELECT a, v FROM t WHERE a % 3 <> 0 ORDER BY k, a"
            };
            for (int workers : new int[]{0, 2}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
                // the read pool starts again with the worker count of the test
                engine.clear();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (String sql : queries) {
                        final StringSink expected = new StringSink();
                        printMapped(sql, expected);
                        final AtomicLong injected = new AtomicLong();
                        final StringSink actual = new StringSink();
                        final PlanAnalysis evidence = injectedRows(sql, injected, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                        Assert.assertTrue(sql, injected.get() > 0);
                        Assert.assertEquals(sql, mappedRowCount(compiler, sqlExecutionContext, sql), evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
            }
        });
    }

    @Test
    public void testSortByLocatorScanReadsNoLocatedColumn() throws Exception {
        // the scan under a sort that keeps s by locator leaves s unread, which the sort reads back as it emits its rows: the
        // scan reads the bytes of the files of the other columns, and the read-back those of s; behind a filter that the
        // scan reads first, the payload windows of the rows the filter keeps read id and r alone
        final ReadBackFiles ff = new ReadBackFiles("t~", "s.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE t AS (SELECT x id, rnd_long() r, (x % 11)::INT k, rpad(x::VARCHAR, 4_200, 'p')::VARCHAR s,
                        timestamp_sequence('2024-01-01', 1_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{"SELECT id, s FROM t ORDER BY r", "SELECT id, s FROM t WHERE k = 3 ORDER BY r"}) {
                    final StringSink expected = new StringSink();
                    printMapped(compiler, sqlExecutionContext, sql, expected);
                    assertMatchesExpected(compiler, sqlExecutionContext, sql, expected);
                    ff.reset();
                    final PlanAnalysis evidence = batchEvidence(compiler, sql, expected);
                    Assert.assertEquals(sql, 0, ff.readBytes("s.d", false));
                    Assert.assertEquals(sql, 0, ff.readBytes("s.i", false));
                    // the scan reads what its windows ask for, and the read-back what its fetches ask for
                    Assert.assertEquals(sql, ff.readBytes(false), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
                    Assert.assertEquals(sql, ff.readBytes(true), evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES));
                    Assert.assertEquals(sql, ff.readBytes("s.d", true) + ff.readBytes("s.i", true), evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES));
                    if (!isDirect && !sql.contains("WHERE")) {
                        // through the page cache every window reads the bytes of its rows of id and r, as the files hold them
                        Assert.assertEquals(sql, columnFileBytes(engine, "t", "id") + columnFileBytes(engine, "t", "r"), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
                    }
                }
            }
        });
    }

    @Test
    public void testSortByLocatorScanWithOnlyFilterColumnsReadsNoPayloadWindow() throws Exception {
        // the scan reads g, the column of the filter and the key of the sort, and leaves s, which the sort keeps by
        // locator, unread: with no payload columns to defer, every window reads in one phase (zero late/payload windows)
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT lpad(x::VARCHAR, 6, '0') g, rpad(x::VARCHAR, 4_200, 's')::VARCHAR s,
                        timestamp_sequence('2024-01-01', 1_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT g, s FROM t WHERE g <> '000003' ORDER BY g",
                        "SELECT g, s FROM t WHERE g <> '000003' ORDER BY g DESC"
                }) {
                    assertMatchesMapped(compiler, sqlExecutionContext, sql);
                    final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, sql);
                    Assert.assertEquals(sql, 0, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                    Assert.assertEquals(sql, 0, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
                    Assert.assertEquals(sql, 11_999, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
        });
    }

    @Test
    public void testSortByLocatorScanSizesTheWindowsOfEachMorselByTheColumnsItReads() throws Exception {
        // a scan that leaves s to the sort's read-back reads id and r alone, in the windows of a scan of id and r: each
        // morsel after the first takes the bytes of a row the windows before it measured, which no value of s takes
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x id, rnd_long() r, rpad(x::VARCHAR, 100, 's')::VARCHAR s,
                        timestamp_sequence('2024-01-01', 120_000) ts
                    FROM long_sequence(120_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
            ) {
                final PlanAnalysis located = readEvidence(compiler, serial, "SELECT id, s FROM t ORDER BY r LIMIT 100_000");
                final PlanAnalysis read = readEvidence(compiler, serial, "SELECT id, r FROM t ORDER BY r LIMIT 100_000");
                Assert.assertEquals(100_000, located.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                Assert.assertEquals(0, read.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                Assert.assertEquals(read.getMetric(PlanAnalysis.Metric.MORSELS), located.getMetric(PlanAnalysis.Metric.MORSELS));
                Assert.assertEquals("morsels " + located.getMetric(PlanAnalysis.Metric.MORSELS) + ", drivers " + located.getMetric(PlanAnalysis.Metric.DRIVERS),
                        read.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), located.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(read.getMetric(PlanAnalysis.Metric.READ_BYTES), located.getMetric(PlanAnalysis.Metric.READ_BYTES));
            }
        });
    }

    @Test
    public void testSortByLocatorSizesItsBatchesWithTheirReadBack() throws Exception {
        // under a memory limit a batch the sort emits takes no more than its share of the limit, the batch byte limit, with
        // the windows that read its located values back, which take the bytes of the values and more, an aligned block of
        // each file a row past the page cache: a batch sized by its values alone took the windows on top
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, rnd_long() r, rpad(x::VARCHAR, 4_200, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // and with a column the sort's payload computes from the values it reads back, and with the values alone
            for (String sql : new String[]{
                    "SELECT a, v FROM t ORDER BY r",
                    "SELECT a, v, v || 'w' w FROM t ORDER BY r",
                    "SELECT v FROM t ORDER BY r"
            }) {
                final StringSink expected = new StringSink();
                printMapped(sql, expected);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (
                        BatchMetrics metrics = BatchMetrics.open();
                        RecordCursorFactory factory = select(sql);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                    final long batchByteLimit = tracker.getBudget().getBatchByteLimit() > 0 ? tracker.getBudget().getBatchByteLimit() : tracker.getLimit() / 8;
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    Assert.assertEquals(sql, 4_000, metrics.get(PlanAnalysis.Metric.REFETCHED_ROWS));
                    final long emittedBytes = metrics.get(PlanAnalysis.Metric.EMITTED_BATCH_BYTES);
                    // a batch rounds to whole rows of the bytes the batch before it measured
                    Assert.assertTrue(sql + ": batch " + emittedBytes + ", limit " + batchByteLimit,
                            emittedBytes > 0 && emittedBytes <= batchByteLimit + batchByteLimit / 8);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    @Test
    public void testSparseWindowsLeaveTheirStorageToTheNextWindows() throws Exception {
        // every window reads late, whatever share of its payload the filter keeps
        node1.getConfigurationOverrides().setBatchReadLateFractionLimit(Double.POSITIVE_INFINITY);
        assertMemoryLeak(() -> {
            // values of v that their aux entries hold, 16 bytes a row
            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, p LONG, u LONG256) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, 'v' || (x % 1_000), x, rnd_long256() FROM long_sequence(20_480)");
            // one driver reads morsels of 2_048 rows, a window each
            sqlExecutionContext.changePageFrameSizes(2_048, 2_048);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the sort keeps every row the filter keeps, a tenth: their values of v, which the batches copied, rather
                // than the window, whose storage the next window takes, and their payload, which it copies; each window
                // and its payload window then take the storages of the window before, past the first two
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT v, p, u FROM t WHERE v LIKE '%7' ORDER BY p DESC");
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                Assert.assertEquals(10, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
                Assert.assertEquals(2, evidence.getMetric(PlanAnalysis.Metric.FRESH_STORAGES));
                Assert.assertEquals(2_048 * 16, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testStaleWakesResumeNoDriverWaitingForRead() throws Exception {
        final HeldReads ff = new HeldReads("t~", "x.d");
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(16_000))", context);
            context.changePageFrameSizes(2_000, 2_000);
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            final AtomicInteger waits = new AtomicInteger();
            final CountDownLatch firstWait = new CountDownLatch(1);
            // the first row of every morsel waits, once in each execution
            final AtomicReference<LongHashSet> paused = new AtomicReference<>(new LongHashSet());
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final long x = rec.getLong(0);
                    final TaskWait.Sink sink = TaskWait.current();
                    if (x % 2_000 == 1 && sink != null) {
                        final LongHashSet rows = paused.get();
                        synchronized (rows) {
                            if (!rows.add(x)) {
                                return true;
                            }
                        }
                        waits.incrementAndGet();
                        firstWait.countDown();
                        throw deferredWait(sink, wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE test_latched_counter()", context).getRecordCursorFactory()) {
                // the drivers of the first execution wait at the first rows of their morsels, and the execution ends
                final ObjList<Runnable> stale = new ObjList<>();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertEquals(ResultBatch.Status.PENDING, Objects.requireNonNull(ResultBatch.of(cursor)).poll());
                    Assert.assertTrue(firstWait.await(60, TimeUnit.SECONDS));
                }
                // the close stopped every driver, including one that a read completing late woke to its wait
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    stale.add(wake);
                }
                Assert.assertTrue(stale.size() > 0);
                // the drivers of the next execution wait for their reads; the wakes of the first execution find none
                paused.set(new LongHashSet());
                waits.set(0);
                TestLatchedCounterFunctionFactory.reset(null);
                ff.hold();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    ff.awaitEntered();
                    awaitDriversParked(pool);
                    for (int i = 0, n = stale.size(); i < n; i++) {
                        stale.getQuick(i).run();
                    }
                    awaitDriversParked(pool);
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertEquals(0, TestLatchedCounterFunctionFactory.getCount());
                    Assert.assertEquals(0, waits.get());
                    Assert.assertTrue(wakes.isEmpty());
                    // the reads complete, which wakes their drivers, and each morsel waits at its first row once
                    ff.release();
                    long x = 0;
                    ResultBatch.Status status;
                    while ((status = result.poll()) != ResultBatch.Status.END) {
                        Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                        for (Runnable wake; (wake = wakes.poll()) != null; ) {
                            wake.run();
                        }
                        while (result.remaining() > 0) {
                            Assert.assertEquals(++x, result.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals(16_000, x);
                    Assert.assertEquals(8, waits.get());
                    // the filter evaluated each row once, and the first row of each morsel again as it resumed its wait
                    Assert.assertEquals(16_000 + 8, TestLatchedCounterFunctionFactory.getCount());
                } finally {
                    ff.release();
                }
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertFalse(ff.isGuardFired.get());
        }, configuration, LOG));
    }

    @Test
    public void testStopWaitsForTheDriverThatArmsItsWait() throws Exception {
        // the close of a cursor stops a driver that arms the wait its step returned with once the driver armed it: the
        // stop, which fires the wait as the driver arms it, then releases it, and the next execution reads every row
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(16_000))", context);
            context.changePageFrameSizes(2_000, 2_000);
            final Thread consumer = Thread.currentThread();
            final AtomicBoolean canWait = new AtomicBoolean(true);
            final CountDownLatch arming = new CountDownLatch(1);
            final ConcurrentLinkedQueue<String> events = new ConcurrentLinkedQueue<>();
            // the first row of a morsel that a worker filters waits, once
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final TaskWait.Sink sink = TaskWait.current();
                    if (rec.getLong(0) % 2_000 == 1 && sink != null && Thread.currentThread() != consumer && canWait.compareAndSet(true, false)) {
                        sink.accept(new StopOrderWait(arming, events));
                        throw QueryPendingException.INSTANCE;
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE test_latched_counter()", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Objects.requireNonNull(ResultBatch.of(cursor)).poll();
                    Assert.assertTrue(arming.await(60, TimeUnit.SECONDS));
                }
                Assert.assertEquals("[fired, armed, closed]", events.toString());
                TaskWait.enter(previous);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    long x = 0;
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++x, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(16_000, x);
                }
                Assert.assertEquals("[fired, armed, closed]", events.toString());
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testSymbolPatternFollowsTheDictionaryAcrossExecutions() throws Exception {
        // the expression engine matches the keys of a SYMBOL column by the dictionary of each execution, and by its
        // pattern; the LIKE function, which would match the whole dictionary first, takes no part in it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (sym SYMBOL)");
            execute("INSERT INTO x VALUES ('alpha'), ('beta')");
            final String sql = "SELECT sym FROM x WHERE sym LIKE $1";
            assertExplainContains(sql, expectedReadDetail());
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.set(0);
            AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
            try (RecordCursorFactory factory = select(sql)) {
                bindVariableService.setStr(0, "al%");
                assertFactory(factory, sqlExecutionContext, "sym\nalpha\n");
                execute("INSERT INTO x VALUES ('alto')");
                assertFactory(factory, sqlExecutionContext, "sym\nalpha\nalto\n");
                bindVariableService.setStr(0, "b%");
                assertFactory(factory, sqlExecutionContext, "sym\nbeta\n");
                Assert.assertEquals(0, AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get());
            } finally {
                AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableWithParquetPartitionReadsExplicitly() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t SELECT (x * 3_600_000_000)::TIMESTAMP, x, 'v' || x FROM long_sequence(100)", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT count(), sum(a) FROM t", context).getRecordCursorFactory()) {
                assertFactory(factory, context, "count\tsum\n100\t5050\n");
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                // the plan of a table of native partitions reads the converted one too
                assertFactory(factory, context, "count\tsum\n100\t5050\n");
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final StringSink expectedAll = new StringSink();
            expectedAll.put("ts\ta\tv\n");
            for (int x = 1; x <= 100; x++) {
                MicrosTimestampDriver.INSTANCE.append(expectedAll, x * 3_600_000_000L);
                expectedAll.put('\t').put(x).put('\t').put('v').put(x).put('\n');
            }
            assertMatchesMappedAndExpected(compiler, context, "SELECT * FROM t", expectedAll);
            assertMatchesMappedAndExpected(compiler, context, "SELECT count(), sum(a), max(v) FROM t WHERE ts IN '1970-01-02'",
                    "count\tsum\tmax\n24\t852\tv47\n");
            assertMatchesMappedAndExpected(compiler, context, "SELECT count(), sum(a), max(v) FROM t WHERE ts IN '1970-01-01'",
                    "count\tsum\tmax\n23\t276\tv9\n");
        });
    }

    @Test
    public void testTailOfFilteredLimitReadsTheLastPartitions() throws Exception {
        // a LIMIT from the end over a filter reads the scan from its other end and stops once it holds its rows: the
        // column files of the partitions at that end alone open
        final IntList opened = new IntList();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                record(name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                record(name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                record(name);
                return super.openRONoCache(name);
            }

            private void record(LPSZ name) {
                final int at = Utf8s.indexOfAscii(name, 0, name.size(), "/2024-01-01T0");
                if (at > -1 && Utf8s.containsAscii(name, "tail~") && Utf8s.endsWithAscii(name, "x.d")) {
                    final int partition = name.byteAt(at + 13) - '0';
                    if (!opened.contains(partition)) {
                        opened.add(partition);
                    }
                }
            }
        };
        assertMemoryLeak(ff, () -> {
            // ten hourly partitions of 1_000 rows
            execute("CREATE TABLE tail AS (SELECT x, timestamp_sequence('2024-01-01', 3_600_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the query, the partitions it reads, from the end of the scan the limit keeps: the last, the first of a
            // backward scan, and the last the interval reaches
            final Object[][] queries = {
                    {"SELECT x FROM tail WHERE x % 37 = 0 LIMIT -11, -3", "[9]"},
                    {"SELECT x FROM tail WHERE x % 37 = 0 ORDER BY ts DESC LIMIT -11, -3", "[0]"},
                    {"SELECT x FROM tail WHERE ts < '2024-01-01T08' AND x % 37 = 0 LIMIT -11, -3", "[7]"},
                    {"SELECT x FROM tail WHERE x % 37 = 0 LIMIT -40", "[9,8]"}
            };
            final StringSink expectedQ0 = new StringSink();
            expectedQ0.put("x\n");
            for (int k = 260; k <= 267; k++) {
                expectedQ0.put(k * 37).put('\n');
            }
            final StringSink expectedQ1 = new StringSink();
            expectedQ1.put("x\n");
            for (int k = 11; k >= 4; k--) {
                expectedQ1.put(k * 37).put('\n');
            }
            final StringSink expectedQ2 = new StringSink();
            expectedQ2.put("x\n");
            for (int k = 206; k <= 213; k++) {
                expectedQ2.put(k * 37).put('\n');
            }
            final StringSink expectedQ3 = new StringSink();
            expectedQ3.put("x\n");
            for (int k = 231; k <= 270; k++) {
                expectedQ3.put(k * 37).put('\n');
            }
            final String[] independentExpected = {expectedQ0.toString(), expectedQ1.toString(), expectedQ2.toString(), expectedQ3.toString()};
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int q = 0; q < queries.length; q++) {
                    final Object[] query = queries[q];
                    final String sql = (String) query[0];
                    final StringSink expected = new StringSink();
                    printMapped(compiler, sqlExecutionContext, sql, expected);
                    TestUtils.assertEquals(sql, independentExpected[q], expected);
                    opened.clear();
                    final StringSink actual = new StringSink();
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, sqlExecutionContext, sql, actual);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    TestUtils.assertEquals(sql, (String) query[1], opened.toString());
                    assertMatchesExpected(compiler, sqlExecutionContext, sql, expected);
                }
                // frames of 64 rows split a partition of 1_000 rows into 15 frames of 64 rows and one of 40, which the
                // tail cuts from its own end, as the tail of a scan of mapped frames does: [936, 1_000), [872, 936) and
                // so on, the rows of x - 9_001 in the last partition. A morsel is a frame, which one window reads: the
                // last 11 rows the filter keeps, 9_620 to 9_990 in steps of 37, lie in the last 6 frames, 384 rows, and
                // the last 2 in the last frame alone
                sqlExecutionContext.changePageFrameSizes(64, 64);
                try {
                    final Object[][] tails = {{"LIMIT -11, -3", 6, 384}, {"LIMIT -2", 1, 64}};
                    for (Object[] tail : tails) {
                        final String sql = "SELECT x FROM tail WHERE x % 37 = 0 " + tail[0];
                        final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, sql);
                        Assert.assertEquals(sql, 1, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
                        Assert.assertEquals(sql, (int) tail[1], evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                        Assert.assertEquals(sql, (int) tail[2] * Long.BYTES, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
                    }
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
            }
        });
    }

    @Test
    public void testTopKByLocatorPinsNoWindowAndCopiesNoValue() throws Exception {
        // a sort under a LIMIT of 1_000 compacts its candidates once they reach 4_096 rows, past twice its LIMIT: kept in
        // the windows they came from, the candidates of the batch that reached it pinned two windows of 3.6 MiB, then
        // each candidate that a later window added pinned that window alone, past twice its bytes and 1 MiB, and moved
        // to the copy at once, copying its value, 934 times and 2.2 MiB in all. Kept by locator, the candidates pin no
        // window and copy no value of variable size, and the sort reads the values of the 1_000 rows it emits back
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x id, rnd_long() r, (x % 11)::INT k, rpad(x::VARCHAR, 4_200, 'p')::VARCHAR s,
                        timestamp_sequence('2024-01-01', 1_000_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final AtomicLong copied = new AtomicLong();
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT id, s FROM t ORDER BY r LIMIT 1_000",
                        "SELECT id, s FROM t ORDER BY r LIMIT -1_000",
                        "SELECT id, s FROM t WHERE k <> 3 ORDER BY r LIMIT 1_000"
                }) {
                    final StringSink expected = new StringSink();
                    printMapped(compiler, sqlExecutionContext, sql, expected);
                    copied.set(0);
                    hooks.setRetainedCopyObserver(copied::addAndGet);
                    final PlanAnalysis evidence;
                    try {
                        evidence = readEvidence(compiler, sqlExecutionContext, sql, expected);
                    } finally {
                        hooks.setRetainedCopyObserver(null);
                    }
                    Assert.assertEquals(sql, 0, copied.get());
                    Assert.assertEquals(sql, 1_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
        });
    }

    @Test
    public void testTouchMapsTheFramesOfItsSubquery() throws Exception {
        // touch() faults in the mapped pages of the frames of its sub-query, which explicit reads have none of: the
        // sub-query maps the column files, and the queries beside it read them explicitly
        final Set<Long> columnFds = ConcurrentHashMap.newKeySet();
        final AtomicInteger columnMappings = new AtomicInteger();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (columnFds.contains(fd)) {
                    columnMappings.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "touched~") && Utf8s.endsWithAscii(name, ".d")) {
                    columnFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE touched (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO touched VALUES ('2024-01-01T01', 1), ('2024-01-02T01', NULL), ('2024-01-03T01', 3)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final StringSink sink = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, "SELECT sum(a) FROM touched", sink);
                TestUtils.assertEquals("sum\n4\n", sink);
                Assert.assertEquals(0, columnMappings.get());
                // each column of each of the three partitions holds less than a page
                try (RecordCursorFactory factory = compiler.compile("SELECT touch(SELECT * FROM touched)", sqlExecutionContext).getRecordCursorFactory()) {
                    assertFactory(factory, sqlExecutionContext, "touch\n{\"data_pages\": 6, \"index_key_pages\":0, \"index_values_pages\": 0}\n");
                }
                final int mappings = columnMappings.get();
                Assert.assertTrue(mappings > 0);
                sink.clear();
                TestUtils.printSql(compiler, sqlExecutionContext, "SELECT sum(a), count() FROM touched WHERE a > 0", sink);
                TestUtils.assertEquals("sum\tcount\n4\t2\n", sink);
                Assert.assertEquals(mappings, columnMappings.get());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTrackerThatCannotOutliveItsOwnerIsCreditedAtTheHandOff() throws Exception {
        // the scan reads x for the rows the filter keeps alone, in the payload window that the facade holds, whose rows
        // the storage of the window keeps beside it; and the chunks of a Parquet file, the first of which are those of k
        assertTrackerCreditedAtTheHandOff(new HeldRead("waited~", "x.d"));
        assertTrackerCreditedAtTheHandOff(new HeldRead("waited~", "data.parquet"));
    }

    @Test
    public void testTypesMatchMapped() throws Exception {
        for (boolean isRawArray : new boolean[]{true, false}) {
            // a Parquet file has an array as bytes of its own, or its values as those of a repeated column
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, String.valueOf(isRawArray));
            runParallel((engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE t AS (SELECT
                            CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_boolean() END bo,
                            rnd_byte() by, rnd_short() sh, rnd_char() ch,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE rnd_int() END i,
                            CASE WHEN x % 7 = 1 THEN NULL ELSE rnd_long() END l,
                            rnd_float() f, rnd_double() d,
                            rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) dt,
                            rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) tm,
                            rnd_uuid4() u, rnd_ipv4() ip, rnd_long256() l256,
                            rnd_geohash(5) g1, rnd_geohash(15) g2, rnd_geohash(30) g4, rnd_geohash(60) g8,
                            rnd_symbol('aa', 'bbb', NULL, 'ç∂') sym,
                            CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN '' WHEN x % 5 = 2 THEN 'inline' ELSE rnd_varchar(10, 300, 0) END vc,
                            CASE WHEN x % 6 = 0 THEN NULL WHEN x % 6 = 1 THEN '' ELSE rnd_str(1, 200, 0) END st,
                            rnd_bin(1, 64, 3) bi,
                            rnd_double_array(1, 2) arr,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 1.25)::DECIMAL(18, 2) END dec64,
                            CASE WHEN x % 9 = 1 THEN NULL ELSE (x * 7)::DECIMAL(38, 3) END dec128,
                            (x % 999)::DECIMAL(4, 1) dec16,
                            timestamp_sequence('2024-01-01', 37_000_000) ts
                        FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR
                        """, context);
                overPartitionFormats(engine, compiler, context, "t", () -> {
                    assertMatchesMapped(compiler, context, "SELECT * FROM t");
                    assertMatchesMapped(compiler, context, "SELECT * FROM t ORDER BY ts DESC");
                    assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE i > 0 AND length(vc) > 5");
                    assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE ts IN '2024-01-01T10;90m'");
                });
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testWaitThatFiresAsItsDriverArmsItResumesTheDriverOnce() throws Exception {
        // the wait of the first row of each morsel fires as the driver, which the consumer runs, arms it, as a read that
        // completes before then does: the driver runs the row again before the consumer waits, and once
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(16_000))");
            sqlExecutionContext.changePageFrameSizes(2_000, 2_000);
            final AtomicInteger fired = new AtomicInteger();
            final AtomicInteger resumed = new AtomicInteger();
            final LongHashSet paused = new LongHashSet();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final long x = rec.getLong(0);
                    final TaskWait.Sink sink = TaskWait.current();
                    if (x % 2_000 == 1 && sink != null) {
                        if (!paused.add(x)) {
                            resumed.incrementAndGet();
                            return true;
                        }
                        sink.accept(new TaskWait() {
                            @Override
                            public void arm(Runnable wake) {
                                fired.incrementAndGet();
                                wake.run();
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getReason() {
                                return FiberWaitCoordinator.REASON_PROGRESS;
                            }
                        });
                        throw QueryPendingException.INSTANCE;
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final AtomicReference<TaskWait> registered = new AtomicReference<>();
            final TaskWait.Sink previous = TaskWait.enter(registered::set);
            try (
                    RecordCursorFactory factory = select("SELECT x FROM t WHERE test_latched_counter()");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                long x = 0;
                ResultBatch.Status status;
                while ((status = result.poll()) != ResultBatch.Status.END) {
                    Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                    if (status == ResultBatch.Status.PENDING) {
                        // only the reads keep the driver waiting
                        Assert.assertEquals(fired.get(), resumed.get());
                        final CountDownLatch progressed = new CountDownLatch(1);
                        registered.getAndSet(null).arm(progressed::countDown);
                        Assert.assertTrue(progressed.await(60, TimeUnit.SECONDS));
                    }
                    while (result.remaining() > 0) {
                        Assert.assertEquals(++x, result.nextRow().getLong(0));
                    }
                }
                Assert.assertEquals(16_000, x);
                Assert.assertEquals(8, fired.get());
                Assert.assertEquals(8, resumed.get());
                Assert.assertEquals(16_000 + 8, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWaitsSuspendRatherThanPollBesideReadWaits() throws Exception {
        final HeldReads ff = new HeldReads("~", ".d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN test_latched_counter() AND (w.v <> 4 OR wait_wal_table('waiting')) THEN w.v END";
            final String slaveValue = "CASE WHEN test_latched_counter() AND (w.v <> 4 OR wait_wal_table('waiting')) THEN u.v END";
            // an aggregate or a window join repeats only the call a wait interrupted, and a window that cannot repeat a
            // call reads the values a stage ahead of it computed: the wait for the WAL, as each wait for a read of the
            // scans, which the test holds until a poll waits for one, suspends the query on its task wait rather than
            // polling, and the query computes what a run without the waits computes
            final String[] queries = {
                    "SELECT k, count_distinct(" + value + "), count_distinct(v::INT) FROM w GROUP BY k ORDER BY k",
                    "SELECT ts, count_distinct(" + value + ") FROM w SAMPLE BY 1s FILL(NULL)",
                    "SELECT ts, first(" + value + "), last(" + value + "), string_agg(" + value + "::VARCHAR, ',') FROM w SAMPLE BY 7U ALIGN TO FIRST OBSERVATION",
                    "SELECT v, row_number() OVER (PARTITION BY " + value + " % 3 ORDER BY v DESC) FROM w",
                    "SELECT v, lag(" + value + ", 1, v) OVER (ORDER BY ts), sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM w",
                    "SELECT w.v, sum(" + slaveValue + ") FROM w WINDOW JOIN u ON (k) RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING"
            };
            final AtomicInteger polls = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    // only a wait that polls asks the breaker whether it may yield, which ends the query
                    polls.incrementAndGet();
                    cancel();
                    super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                for (String sql : queries) {
                    execute("INSERT INTO waiting VALUES (0)");
                    TestLatchedCounterFunctionFactory.reset(null);
                    ff.hold();
                    final StringSink actual = new StringSink();
                    final IntList waited = pollWaits(context, sql, ff, actual, AbstractCairoTest::drainWalQueue);
                    Assert.assertEquals(sql, 0, polls.get());
                    Assert.assertEquals(sql + " " + waited, 1, countWaits(waited, WAL_WAIT));
                    assertReadWaited(sql, waited);
                    // a run without the wait for the WAL computes as many calls, its reads unheld
                    final int calls = TestLatchedCounterFunctionFactory.getCount();
                    final StringSink expected = new StringSink();
                    Assert.assertEquals(sql, 0, countWaits(pollWaits(context, sql, ff, expected, AbstractCairoTest::drainWalQueue), WAL_WAIT));
                    Assert.assertEquals(sql, 0, polls.get());
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql, TestLatchedCounterFunctionFactory.getCount() - calls, calls);
                    expected.clear();
                    TestLatchedCounterFunctionFactory.reset(null);
                    printMapped(sql, expected);
                    TestUtils.assertEquals(sql, expected, actual);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            Assert.assertEquals(0, polls.get());
            Assert.assertFalse(ff.isGuardFired.get());
        });
    }

    @Test
    public void testWindowOfWideValuesHoldsTheRowsThatFitItsBudget() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (SELECT (x * 1_000_000)::TIMESTAMP ts, CASE WHEN x <= 10_000 THEN 'v' || (x % 100) ELSE rpad(x::VARCHAR, 8_192, '.') END v
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            // values of 8 KiB from row 10_000 on: a first window of a batch of them, or one sized by the narrow rows
            // before, would take megabytes, past the query's limit
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 << 20);
            assertMatchesMappedAndExpected(compiler, context, "SELECT count(), sum(length(v)), max(v) FROM t",
                    "count\tsum\tmax\n12000\t16413000\tv99\n");
            assertMatchesMapped(compiler, context, "SELECT ts, length(v), left(v, 8) FROM t ORDER BY ts DESC");
        });
    }

    @Test
    public void testWindowAfterTheFirstIsPlannedAsTheFirstBegins() throws Exception {
        // the filter reads qty alone, whose bytes a row no window has measured, so the first window holds a batch. As the
        // scan begins to serve it, no window has told the share of the payload the filter keeps: the scan reads the first
        // window in two phases, and plans the window after it then. That window starts as the first becomes the one the
        // scan serves when the driver waited for the reads of the first, or on the next call, once the filter sampled
        // the first, when they completed before the driver looked; either way it reads in two phases too. The filter
        // keeps 9 of every 20 rows: 918 of the first 2_048 and 1_782 of the other 3_952, a batch each. A HORIZON JOIN
        // under a task wait ends a step at each batch of its master, and searches again the slave rows that the offset
        // span of the step before reached, so the filter of its slave runs as often whatever the reads wait for
        final String scan = "SELECT id, sym, ts FROM trades WHERE qty::INT > 10";
        final String join = "SELECT t.id, h.offset, p.price, p.id FROM trades t HORIZON JOIN (prices WHERE test_latched_counter()) p "
                + "ON (sym) LIST (0s, 1s) AS h WHERE t.qty::INT > 10";
        final int[] heldEvaluations = new int[1];
        final HeldReads ff = new HeldReads("trades~", "qty.i");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE trades AS (SELECT x id, (x % 7)::STRING::SYMBOL sym, (x % 20)::VARCHAR qty, timestamp_sequence(0, 100_000) ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE prices AS (SELECT x id, (x % 5)::STRING::SYMBOL sym, x price, timestamp_sequence(0, 37_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the driver waits for the reads of the first window, which the facade holds until the first poll waits
            assertPlannedWindows(scan, ff, "[918,1782]");
            heldEvaluations[0] = assertPlannedWindows(join, ff, null);
            Assert.assertFalse(ff.isGuardFired.get());
        });
        // the reads complete on the driver as it starts them
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            assertPlannedWindows(scan, null, "[918,1782]");
            Assert.assertEquals(heldEvaluations[0], assertPlannedWindows(join, null, null));
        });
    }

    @Test
    public void testWindowByLocatorAllocatesNothingPerBatch() throws Exception {
        // the window reads its rows back in batches of the same windows, lists and buffers, which grow to the most a batch
        // needs and stay: an execution that emits four times the batches allocates no more than one of a quarter of them.
        // Each takes the least it allocated in the passes after the first two, as the compilations that replace the code
        // of a path allocate now and then until they settle
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, (x % 5)::INT k, rnd_long() r, rpad(x::VARCHAR, 100, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 60_000_000) ts
                    FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, v, row_number() OVER (PARTITION BY k ORDER BY r) rn FROM t WHERE a <= $1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    RecordCursorFactory factory = select(sql)
            ) {
                final long threadId = Thread.currentThread().threadId();
                final long[] allocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                final long[] rowCounts = {8_192, 32_768};
                for (int pass = 0; pass < 8; pass++) {
                    for (int i = 0; i < 2; i++) {
                        bindVariableService.setLong(0, rowCounts[i]);
                        final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                        long rows = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                rows++;
                            }
                        }
                        if (pass > 1) {
                            allocated[i] = Math.min(allocated[i], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                        }
                        Assert.assertEquals(rowCounts[i], rows);
                    }
                }
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(rowCounts[1], countRows(cursor));
                    evidence = metrics.metrics();
                }
                Assert.assertEquals(rowCounts[1], evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                // 12 batches more, of 2_048 rows each, so an allocation per batch or row would take kilobytes
                Assert.assertTrue(allocated[0] + " then " + allocated[1], allocated[1] <= allocated[0] + 1_024);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowByLocatorCancelledWhileComputingOrReadingBackReleasesEverything() throws Exception {
        // a window cancelled at each check of its drivers in turn, until it reads something back, and one whose read-back
        // has a read in flight as the query ends: closed by its consumer, which polls under a task wait, or cancelled
        // while the read-back waits for it in place. The query fails with the cancellation, or lets go of the window,
        // which the read frees as it completes, and of the files, and the table reads again
        final ReadBackFiles ff = new ReadBackFiles("held~", "v.d");
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE held AS (SELECT x a, (x % 13)::INT k, rnd_long() r, rpad(x::VARCHAR, 300, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final String sql = "SELECT a, v, rank() OVER (PARTITION BY k ORDER BY r) rk FROM held";
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            // the number of the check that cancels, or 0
            final AtomicInteger checksToCancel = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public int getState(long millis, long fd) {
                    if (checksToCancel.getAndDecrement() == 1) {
                        cancel();
                    }
                    return super.getState(millis, fd);
                }

                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    // the check of a driver that the query's thread runs alone
                    if (checksToCancel.getAndDecrement() == 1) {
                        cancel();
                    }
                    statefulThrowExceptionIfTrippedNoThrottle();
                }
            };
            try (ReleasedWindows released = new ReleasedWindows(engine)) {
                ((SqlExecutionContextImpl) context).with(breaker);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // the scan opens no file of v, which it leaves to the read-back
                    int cancellations = 0;
                    for (int check = 1; ff.opens("v.d") == 0; check++) {
                        checksToCancel.set(check);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            countRows(cursor);
                            Assert.fail("expected the cancellation");
                        } catch (CairoException e) {
                            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                        }
                        breaker.reset();
                        released.awaitSettled();
                        Assert.assertNull(context.getMemoryTracker());
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                        cancellations++;
                    }
                    checksToCancel.set(0);
                    Assert.assertTrue("cancellations " + cancellations, cancellations > 1);
                    for (boolean isPolled : new boolean[]{true, false}) {
                        breaker.reset();
                        ff.holdReadBack(false);
                        final RecordCursor cursor = factory.getCursor(context);
                        final MemoryTracker tracker = context.getMemoryTracker();
                        try {
                            if (isPolled) {
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                                }));
                                while (!ff.isEntered()) {
                                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                                }
                            } else {
                                final CountDownLatch cancelled = new CountDownLatch(1);
                                final Thread canceller = new Thread(() -> {
                                    try {
                                        ff.awaitEntered();
                                        breaker.cancel();
                                    } catch (Throwable th) {
                                        throw new AssertionError(th);
                                    } finally {
                                        cancelled.countDown();
                                    }
                                });
                                canceller.start();
                                try {
                                    countRows(cursor);
                                    Assert.fail("expected the cancellation");
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isInterruption());
                                } finally {
                                    Assert.assertTrue(cancelled.await(60, TimeUnit.SECONDS));
                                    canceller.join();
                                }
                            }
                        } catch (Throwable th) {
                            ff.releaseHold();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the query lets go of the window whose read the pool holds, which the query's memory still
                        // charges, and which the read frees as it completes
                        cursor.close();
                        Assert.assertTrue(released.isInFlight());
                        Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() > 0);
                        ff.releaseHold();
                        released.awaitSettled();
                        Assert.assertEquals(0, tracker.getUsed());
                        ff.reset();
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                } finally {
                    ff.reset();
                    context.setQueryEngine(previousEngine);
                }
                breaker.reset();
                assertMatchesMapped(compiler, context, sql);
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    @Test
    public void testWindowByLocatorMatchesMapped() throws Exception {
        // a materialized window keeps every column it passes on by locator, those of fixed size too, and reads them back
        // from the column files in the order of its rows as it emits them: values of every type, NULL and empty ones,
        // 4-byte UTF-8, and columns added after the first rows, which the partitions before them hold no file of; under
        // PARTITION BY, whose partitions the drivers evaluate in parallel, frames of rows and of time, several functions,
        // a filter and intervals; the sums of d are exact, in whatever order an engine adds its values
        keepFileValuesWide();
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (SELECT
                        x a, (x * 7_919 % 13)::INT k,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_boolean() END bo,
                        rnd_byte() by, rnd_short() sh, rnd_char() ch,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE rnd_int() END i,
                        CASE WHEN x % 7 = 1 THEN NULL ELSE rnd_long() END l,
                        rnd_float() f, (rnd_int() % 512_000) / 1024.0 d,
                        rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) dt,
                        rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) tm,
                        rnd_uuid4() u, rnd_ipv4() ip, rnd_long256() l256,
                        rnd_geohash(5) g1, rnd_geohash(15) g2, rnd_geohash(30) g4, rnd_geohash(60) g8,
                        rnd_symbol('aa', 'bbb', NULL, 'ç∂') sym,
                        CASE WHEN x % 11 = 0 THEN NULL WHEN x % 11 = 1 THEN '' WHEN x % 11 = 2 THEN '😀' || x
                            ELSE rpad('v' || x, 20 + (x % 300)::INT, 'é') END vc,
                        CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN '' ELSE 's' || x || rpad('', 2 * (x % 20)::INT, '𝄞') END::STRING st,
                        rnd_bin(1, 64, 3) bi,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, x * 0.5] END arr,
                        (x % 9)::DECIMAL(2, 1) dec8,
                        (x % 999)::DECIMAL(4, 1) dec16,
                        CASE WHEN x % 9 = 2 THEN NULL ELSE (x * 3)::DECIMAL(9, 2) END dec32,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 1.25)::DECIMAL(18, 2) END dec64,
                        CASE WHEN x % 9 = 1 THEN NULL ELSE (x * 7)::DECIMAL(38, 3) END dec128,
                        (x * 11)::DECIMAL(76, 4) dec256,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("ALTER TABLE t ADD COLUMN late VARCHAR", context);
            engine.execute("ALTER TABLE t ADD COLUMN late_l LONG", context);
            engine.execute("""
                    INSERT INTO t (a, k, vc, ts, late, late_l) SELECT 3_000 + x, (x * 31 % 13)::INT, 'w' || x,
                        '2024-01-21T21:00'::TIMESTAMP + x * 600_000_000, CASE WHEN x % 4 = 0 THEN NULL ELSE rpad('late ' || x, 30, '!') END,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE x * 3 END
                    FROM long_sequence(500)
                    """, context);
            engine.execute("CREATE TABLE e (a LONG, k INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE o AS (SELECT 7L a, 3 k, 'one' v, '2024-01-01'::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String every = "a, bo, by, sh, ch, i, l, f, d, dt, tm, u, ip, l256, g1, g2, g4, g8, sym, vc, st, bi, arr, dec8, dec16, dec32, dec64, "
                    + "dec128, dec256, late, late_l";
            final String[] shapes = {
                    "SELECT " + every + ", row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM t",
                    "SELECT a, vc, st, arr, late, sum(d) OVER (PARTITION BY k) s, "
                            + "count(*) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) c FROM t",
                    "SELECT a, vc, bi, avg(d) OVER (ORDER BY ts DESC RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) av, "
                            + "rank() OVER (PARTITION BY k ORDER BY d DESC) r FROM t",
                    "SELECT a, vc, sym, max(i) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) m "
                            + "FROM t WHERE l > 0 AND length(vc) > 5",
                    "SELECT a, vc, late, lead(a) OVER (PARTITION BY k ORDER BY ts) ld FROM t WHERE ts IN '2024-01-03'",
                    "SELECT a, late, late_l, ntile(4) OVER (PARTITION BY k ORDER BY ts) n FROM t WHERE ts > '2024-01-21T21'",
                    "SELECT a, v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM e",
                    "SELECT a, v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM o"
            };
            // the drivers that read the scan evaluate the partitions of the window
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN " + shapes[0], plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertContains(plan, "└─Cached Window |       |       4 |");
            overPartitionFormats(engine, compiler, context, "t", () -> {
                for (String sql : shapes) {
                    if (sql.endsWith("FROM e")) {
                        assertMatchesMappedAndExpected(compiler, context, sql, "a\tv\trn\n");
                    } else if (sql.endsWith("FROM o")) {
                        assertMatchesMappedAndExpected(compiler, context, sql, "a\tv\trn\n7\tone\t1\n");
                    } else {
                        assertMatchesMapped(compiler, context, sql);
                    }
                    // the window reads each row it emits back once
                    Assert.assertEquals(sql, mappedRowCount(compiler, context, sql), readEvidence(compiler, context, sql).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            });
        });
    }

    @Test
    public void testWindowByLocatorReadBackFailureSurfacesAndTableStillReads() throws Exception {
        // the open, or a read, of a file the read-back of a window opens after the scan read the table fails: the query
        // fails with the error, the read-back lets go of what it held, and the table reads again
        final ReadBackFiles ff = new ReadBackFiles("rb~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("""
                    CREATE TABLE rb AS (SELECT x a, (x % 7)::INT k, rnd_long() r, rpad(x::VARCHAR, 300, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, v, sum(r) OVER (PARTITION BY k) s FROM rb";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isOpenFailing : new boolean[]{true, false}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        ff.failReadBack(isOpenFailing);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            countRows(cursor);
                            Assert.fail("expected the read-back to fail");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), isOpenFailing ? "could not open column file" : "could not read column file");
                            TestUtils.assertContains(e.getFlyweightMessage(), isOpenFailing ? "v.d" : "column=v");
                        } finally {
                            ff.reset();
                        }
                        Assert.assertTrue(ff.isFailed());
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    assertMatchesMapped(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testWindowByLocatorReadsItsFilterLate() throws Exception {
        // the window keeps a, b, c and d by locator, which the scan leaves unread: they are no bytes of the filter, whose
        // f takes 4 bytes a row against the 12 of the payload k and r, so the scan reads f first and k and r for the rows
        // the filter keeps alone, one in 10_000. Counted as filter bytes, the 32 bytes of a to d made the payload look
        // narrower than the filter, and every window read f, k and r for every row
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE lw AS (SELECT (x % 10_000)::INT f, (x % 7)::INT k, x r, x a, 2 * x b, 3 * x c, 4 * x d,
                        timestamp_sequence('2024-01-01', 1_000_000) ts
                    FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT a, b, c, d, sum(r) OVER (PARTITION BY k) w FROM lw WHERE f = 3";
            final long[] sumByK = new long[7];
            for (int j = 0; j < 20; j++) {
                final long x = 10_000L * j + 3;
                sumByK[(int) (x % 7)] += x;
            }
            final StringSink expected = new StringSink();
            expected.put("a\tb\tc\td\tw\n");
            for (int j = 0; j < 20; j++) {
                final long x = 10_000L * j + 3;
                expected.put(x).put('\t').put(2 * x).put('\t').put(3 * x).put('\t').put(4 * x)
                        .put('\t').put((double) sumByK[(int) (x % 7)]).put('\n');
            }
            final long filterBytes = columnFileBytes(engine, "lw", "f");
            final long payloadBytes = columnFileBytes(engine, "lw", "k") + columnFileBytes(engine, "lw", "r");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, sql, expected);
                final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, sql, expected);
                Assert.assertEquals(20, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                Assert.assertTrue("late windows " + evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
                Assert.assertTrue("read " + evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) + ", filter " + filterBytes + ", payload " + payloadBytes,
                        evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) < filterBytes + payloadBytes / 2);
            }
        });
    }

    @Test
    public void testWindowByLocatorReadsItsPassedColumnsBackOnce() throws Exception {
        // a window reads the columns it passes on back in the order of their files: every byte of their files once, and
        // the alignment of the reads of each partition of each batch more. It opens their files alone, once a partition,
        // and no file of the columns it reads, which it copied
        final ReadBackFiles ff = new ReadBackFiles("once~", "v.d");
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            // 12 partitions of 1_000 rows of values of 1 KiB and more
            execute("""
                    CREATE TABLE once AS (SELECT x a, (x % 7)::INT k, rnd_long() r, rpad(x::VARCHAR, 1_000 + (x % 50)::INT, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 3_600_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final int partitions = 12;
            final long rows = 12_000;
            final long passedBytes = columnFileBytes(engine, "once", "a") + columnFileBytes(engine, "once", "v");
            // a batch reads a, the aux entries of v and its values, of each partition it holds rows of, as one range each
            final long ranges = 3 * (partitions + (rows + BatchRuntime.BATCH_ROW_COUNT - 1) / BatchRuntime.BATCH_ROW_COUNT);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT a, v, sum(r) OVER (PARTITION BY k) s FROM once",
                        "SELECT a, v, first_value(r) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) f FROM once"
                }) {
                    final StringSink expected = new StringSink();
                    printMapped(sql, expected);
                    ff.reset();
                    final PlanAnalysis evidence = batchEvidence(compiler, sql, expected);
                    Assert.assertEquals(sql, rows, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    Assert.assertEquals(sql, passedBytes, evidence.getMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES));
                    Assert.assertTrue(sql + ": read " + evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES) + ", needed " + passedBytes,
                            evidence.getMetric(PlanAnalysis.Metric.REFETCH_BYTES) <= passedBytes + 2 * alignment() * ranges);
                    // the scan opens each file it reads once a partition, and none of a and v, which the read-back alone
                    // opens, once a partition
                    Assert.assertEquals(sql, partitions, ff.opens("k.d"));
                    Assert.assertEquals(sql, partitions, ff.opens("r.d"));
                    Assert.assertEquals(sql, partitions, ff.opens("a.d"));
                    Assert.assertEquals(sql, partitions, ff.opens("v.d"));
                    Assert.assertEquals(sql, partitions, ff.opens("v.i"));
                    Assert.assertEquals(sql, partitions, evidence.getMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS));
                }
            }
        });
    }

    @Test
    public void testWindowByLocatorResumesFromWaitsAtEachStep() throws Exception {
        // a wait before every other step of every stage of every pipeline, the window's emission included, and the waits of
        // its read-backs for their opens and reads, which the consumer's task wait takes: the window continues each
        // read-back where the wait left it, and returns the mapped scan's rows, with reads inline and on the pool
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x a, (x * 7_919 % 1_000)::INT k, rpad(x::VARCHAR, 4_096 + (x % 200)::INT, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 300_000_000) ts
                    FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    "SELECT a, v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM t",
                    "SELECT a, v, sum(k) OVER (ORDER BY ts DESC ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) s FROM t WHERE a % 3 <> 0"
            };
            for (int workers : new int[]{0, 2}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
                // the read pool starts again with the worker count of the test
                engine.clear();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (String sql : queries) {
                        final StringSink expected = new StringSink();
                        printMapped(sql, expected);
                        final AtomicLong injected = new AtomicLong();
                        final StringSink actual = new StringSink();
                        final PlanAnalysis evidence = injectedRows(sql, injected, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                        Assert.assertTrue(sql, injected.get() > 0);
                        Assert.assertEquals(sql, mappedRowCount(compiler, sqlExecutionContext, sql), evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
            }
        });
    }

    @Test
    public void testWindowByLocatorSizesItsBatchesToTheirShareOfTheLimit() throws Exception {
        // the window reads back values of 1 KiB and more, which take their bytes twice as a batch leaves, in the windows
        // of the read-back and in the batch: under a limit, the first batch takes a few rows, which tell their width, and
        // each batch after it the rows whose values and the windows that read them back fit its share of the limit, an
        // eighth at most; without a limit, or without a tracker, as the batch factory runs on its own, the batches of the
        // window, which hold those of the scan whole: the 1_000 rows of each partition of the table
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sized AS (SELECT x a, (x % 7)::INT k, rnd_long() r, rpad(x::VARCHAR, 1_000 + (x % 50)::INT, 'v')::VARCHAR v,
                        timestamp_sequence('2024-01-01', 3_600_000) ts
                    FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final String sql = "SELECT a, v, sum(r) OVER (PARTITION BY k) s FROM sized";
            final long limit = 8L << 20;
            // a row takes 8 bytes of a, and the 16-byte aux entry of v and its value, of 1_000 bytes at the least
            final long maxSizedRows = limit / 8 / (2 * (Long.BYTES + 16 + 1_000));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int run = 0; run < 3; run++) {
                    final boolean isLimited = run == 0;
                    final boolean isTracked = run < 2;
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isLimited ? limit : 0);
                    final IntList batches = new IntList();
                    try (
                            BatchMetrics metrics = isLimited ? BatchMetrics.open() : null;
                            RecordCursor cursor = isTracked ? factory.getCursor(sqlExecutionContext) : factory.getBaseFactory().getCursor(sqlExecutionContext)
                    ) {
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertEquals(isTracked, tracker != null);
                        final long share = isLimited ? tracker.getBudget().getBatchByteLimit() > 0 ? tracker.getBudget().getBatchByteLimit() : tracker.getLimit() / 8 : 0;
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        while (result.poll() == ResultBatch.Status.READY) {
                            batches.add(result.remaining());
                            result.skip(result.remaining());
                        }
                        Assert.assertEquals(ResultBatch.Status.END, result.poll());
                        if (isLimited) {
                            // a batch with the windows that read it back takes its share, but for the capacity a window
                            // keeps: a buffer of a window shrinks only past twice what it reads, so the window of a batch
                            // that ends at a partition can keep the bytes of the batch before it, the windows' bytes again
                            final long emittedBytes = metrics.get(PlanAnalysis.Metric.EMITTED_BATCH_BYTES);
                            Assert.assertTrue("batch " + emittedBytes + ", share " + share,
                                    emittedBytes > 0 && emittedBytes <= share + share / 2);
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    long rows = 0;
                    for (int i = 0, n = batches.size(); i < n; i++) {
                        final int batchRows = batches.getQuick(i);
                        rows += batchRows;
                        if (!isLimited) {
                            Assert.assertEquals(batches.toString(), 0, batchRows % 1_000);
                        } else if (i == 0) {
                            Assert.assertEquals(batches.toString(), 32, batchRows);
                        } else {
                            Assert.assertTrue(batches.toString(), batchRows <= maxSizedRows);
                        }
                    }
                    Assert.assertEquals(12_000, rows);
                    if (isLimited) {
                        // the width the first batch told sizes the batches after it, past its few rows
                        Assert.assertTrue(batches.toString(), batches.getQuick(1) > 32);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowWhoseReadsCompleteAsItStartsIsServedAtOnce() throws Exception {
        // reads on the driver, which complete as the source starts each window
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            // a morsel an hour, whose first window the source starts and serves in one call
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x FROM long_sequence(10_000)");
            // under a memory limit, a LIMIT that keeps more rows than a tail holds counts the rows of the scan on this
            // thread, whose task wait a wait for a window of the count would join
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
            final String sql = "SELECT x FROM t WHERE x % 3 <> 0 LIMIT -5_000";
            final StringSink independentExpected = new StringSink();
            independentExpected.put("x\n");
            final IntList kept = new IntList(6_667);
            for (int x = 1; x <= 10_000; x++) {
                if (x % 3 != 0) {
                    kept.add(x);
                }
            }
            for (int i = kept.size() - 5_000; i < kept.size(); i++) {
                independentExpected.put(kept.getQuick(i)).put('\n');
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final StringSink expected = new StringSink();
                printMapped(compiler, sqlExecutionContext, sql, expected);
                TestUtils.assertEquals(sql, independentExpected, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final AtomicInteger waits = new AtomicInteger();
                final TaskWait.Sink previous = TaskWait.enter(wait -> waits.incrementAndGet());
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, actual);
                    }
                    Assert.assertEquals(0, waits.get());
                } finally {
                    TaskWait.enter(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowsAcrossMorselsMatchMapped() throws Exception {
        runParallel((engine, compiler, context) -> {
            createWideTable(engine, context, 300_000);
            assertMatchesMapped(compiler, context, "SELECT count(), sum(a), sum(length(v)), sum(length(s)), sum(length(b)), sum(array_count(arr)), max(v), min(s) FROM t");
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE a % 9_973 = 0");
            assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE a % 9_973 = 0 ORDER BY ts DESC");
            assertMatchesMappedAndExpected(compiler, context, "SELECT a, v FROM t LIMIT 131_070, 131_075", """
                    a\tv
                    131071\ta longer value that lives in the data file 131071
                    131072\ta longer value that lives in the data file 131072
                    131073\tv131073
                    131074\ta longer value that lives in the data file 131074
                    131075\ta longer value that lives in the data file 131075
                    """);
        });
    }

    @Test
    public void testWindowsAfterAbsentColumnsStayWithinQueryMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::INT FROM long_sequence(10_000)");
            // the first day has no file of v
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            // a morsel of 131_072 rows of 200-byte values, about 28 MiB with their entries
            execute("""
                    INSERT INTO t SELECT (86_400_000_000 + x * 100_000)::TIMESTAMP, x::INT, rpad(x::VARCHAR, 200, '.')
                    FROM long_sequence(131_072)
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the windows of the first day read no column, or a but not v: what they take of a row tells nothing of
                // the rows of the second day, whose windows stay within the window budget
                final String maxV = rpadChar("99999", 200, '.');
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT count(), sum(length(v)), max(v) FROM t",
                        "count\tsum\tmax\n141072\t26204400\t" + maxV + "\n");
                assertMatchesMappedAndExpected(compiler, sqlExecutionContext, "SELECT count(), sum(a), sum(length(v)), max(v) FROM t",
                        "count\tsum\tsum1\tmax\n141072\t8640005128\t26204400\t" + maxV + "\n");
            }
        });
    }

    @Test
    public void testWindowAheadOfTheHeadTakesNoMoreThanItsGrant() throws Exception {
        // the first read of the first day, which keeps the morsel at the head of the ordered gather from progressing, and
        // the first read of the data of v of the second day, which the second window of the driver ahead of the head reads
        final DayHolds ff = new DayHolds("v.d", 0);
        // a limit, without which the gather reserves nothing, that holds every window
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // the values of v of the first 2_048 rows of the second day lie in their entries, and those after take 1_024
            // bytes of data: the driver of the second day admits its second window by the bytes of a row of its first
            engine.execute("CREATE TABLE ahead (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO ahead SELECT x, CASE WHEN x <= 22_048 THEN 'v'::VARCHAR ELSE rpad(x::VARCHAR, 1_024, '.')::VARCHAR END,
                    ((x - 1) * 4_320_000)::TIMESTAMP FROM long_sequence(40_000)
                    """, context);
            // a morsel a day
            context.changePageFrameSizes(1_000_000, 1_000_000);
            try {
                ff.hold();
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile("SELECT x, v FROM ahead", context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    // the consumer polls on a thread of its own, as it may run a driver that a held read stops
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    final AtomicLong rows = new AtomicLong();
                    final AtomicReference<Throwable> failure = new AtomicReference<>();
                    final Thread consumer = new Thread(() -> {
                        final TaskWait.Sink previous = TaskWait.enter(wait -> {
                        });
                        try {
                            ResultBatch.Status status;
                            while ((status = result.poll()) != ResultBatch.Status.END) {
                                if (status == ResultBatch.Status.FAILED) {
                                    throw result.getFailure();
                                }
                                while (result.remaining() > 0) {
                                    Assert.assertEquals(rows.incrementAndGet(), result.nextRow().getLong(0));
                                }
                            }
                        } catch (Throwable th) {
                            failure.set(th);
                        } finally {
                            TaskWait.enter(previous);
                        }
                    });
                    consumer.start();
                    try {
                        ff.awaitEntered();
                        // the windows of the second day: the first, a batch of 2_048 rows, asks for 56 bytes a row, x
                        // and the 48 a value of v takes before a window measured it, and publishes the 24 bytes a row
                        // it reads of x and the entries of v, past the page cache with a block to align each; the
                        // second asks for the other 17_952 rows, and its byte limit holds their whole batches; the third
                        // asks for the 24 bytes the first measured of each of the rows the second gave up
                        final long firstLimit = 2_048 * 56;
                        final long firstStorage = 2_048 * 24 + (isDirect ? 2 * Files.DIRECT_IO_ALIGNMENT : 0);
                        final long secondAsk = 17_952 * 56;
                        final long secondLimit = 16_384 * 56;
                        // the second window holds the rows its byte limit holds the data of, and reads that data alone
                        Assert.assertEquals(secondLimit, ff.secondDaySize);
                        final long secondRows = secondLimit / 1_024;
                        // the driver of the second day asks for the second window before the first published, or after,
                        // and for the third once it served the first, while the read of the second is held: the gather
                        // keeps the share of each window that did not publish, its byte limit, until it does
                        final long afterThird = firstStorage + secondLimit + (17_952 - secondRows) * 24;
                        assertGatherAheadPath(context.getMemoryTracker(), firstLimit + secondAsk, firstStorage + secondAsk, afterThird);
                        // nothing else of the second day publishes or asks until the read of the second window returns
                        awaitDriversParked(pool);
                        Assert.assertEquals(afterThird, context.getMemoryTracker().getBudget().getGatherAheadBytes());
                    } finally {
                        ff.release();
                        consumer.join();
                    }
                    Assert.assertNull(failure.get());
                    Assert.assertEquals(40_000, rows.get());
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertFalse(ff.isGuardFired.get());
        }, configuration, LOG));
    }

    @Test
    public void testWindowsAheadOfTheHeadReserveTheirBytes() throws Exception {
        // the first read of the first day, which keeps the morsel at the head of the ordered gather from progressing,
        // and the read of the second window of the second day, which the driver ahead of the head reads past its first
        final DayHolds ff = new DayHolds();
        // a limit, without which the gather reserves nothing, that holds every window
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
        final TestWorkerPool pool = newPool();
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ahead AS (SELECT x, ((x - 1) * 4_320_000)::TIMESTAMP ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            // a morsel a day
            context.changePageFrameSizes(1_000_000, 1_000_000);
            try {
                // reads that the pool's threads complete while the driver goes on, and reads on the driver, whose window
                // is ready when the driver first checks it
                for (int workerCount : new int[]{2, 0}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workerCount);
                    // the read pool starts again with its worker count
                    engine.clear();
                    Assert.assertEquals(workerCount, engine.getFileReadPool().getWorkerCount());
                    ff.hold();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile("SELECT x FROM ahead", context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        // the consumer polls on a thread of its own, as it may run a driver that a held read stops
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        final AtomicLong rows = new AtomicLong();
                        final AtomicReference<Throwable> failure = new AtomicReference<>();
                        final Thread consumer = new Thread(() -> {
                            final TaskWait.Sink previous = TaskWait.enter(wait -> {
                            });
                            try {
                                ResultBatch.Status status;
                                while ((status = result.poll()) != ResultBatch.Status.END) {
                                    if (status == ResultBatch.Status.FAILED) {
                                        throw result.getFailure();
                                    }
                                    while (result.remaining() > 0) {
                                        Assert.assertEquals(rows.incrementAndGet(), result.nextRow().getLong(0));
                                    }
                                }
                            } catch (Throwable th) {
                                failure.set(th);
                            } finally {
                                TaskWait.enter(previous);
                            }
                        });
                        consumer.start();
                        try {
                            ff.awaitEntered();
                            // the driver of the second day reads its second window, the rest of the day from the offset of
                            // its read, while the head waits. The gather keeps the share of the first window, its byte
                            // limit, the offset, beside what the second asks for until the first publishes its storage,
                            // the bytes it read and, past the page cache, a block to align them; with reads on the
                            // driver, the first publishes before the driver asks for the second
                            final long dayBytes = 20_000L * Long.BYTES;
                            final long secondAsk = dayBytes - ff.secondDayOffset;
                            // the read of the second window ends at the end of the day, aligned up
                            Assert.assertEquals(((dayBytes + alignment() - 1) & -alignment()) - ff.secondDayOffset, ff.secondDaySize);
                            final long published = ff.secondDayOffset + (isDirect ? Files.DIRECT_IO_ALIGNMENT : 0) + secondAsk;
                            if (workerCount > 0) {
                                if (isDirect) {
                                    assertGatherAheadPath(context.getMemoryTracker(), dayBytes, published);
                                } else {
                                    // the first window publishes the bytes of its limit
                                    Assert.assertEquals(dayBytes, published);
                                }
                                // the later batches of the first window publish no storage of their own
                                awaitDriversParked(pool);
                                Assert.assertEquals(published, context.getMemoryTracker().getBudget().getGatherAheadBytes());
                            } else {
                                // the driver itself waits in the held read, past which it serves the first window
                                assertGatherAheadPath(context.getMemoryTracker(), published);
                            }
                        } finally {
                            ff.release();
                            consumer.join();
                        }
                        Assert.assertNull(failure.get());
                        Assert.assertEquals(40_000, rows.get());
                        Assert.assertEquals(0, context.getMemoryTracker().getBudget().getGatherAheadBytes());
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
            Assert.assertFalse(ff.isGuardFired.get());
        }, configuration, LOG));
    }

    @Test
    public void testWindowsBeyondTheWindowBudgetAllocateNoObjects() throws Exception {
        // reads on the driver, which runs on the test thread
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 2 << 20);
        assertMemoryLeak(() -> {
            // STRING values of 1.2 MB, more than the window budget of a driver, which is a quarter of the limit at
            // most: a window holds one, past its half of the budget, and keeps no memory for the next. The statements
            // that write the values hold more of them than the limit takes
            execute("CREATE TABLE t AS (SELECT rpad(x::STRING, " + WIDE_VALUE_CHARS + ", '.') v FROM long_sequence(10))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    RecordCursorFactory factory = select("SELECT count(), sum(length(v)) FROM t")
            ) {
                final long tenWindows = leastAllocatedBytes(scope.getBean(), factory, 10);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                execute("INSERT INTO t SELECT rpad(x::STRING, " + WIDE_VALUE_CHARS + ", '.') FROM long_sequence(20)");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
                final long thirtyWindows = leastAllocatedBytes(scope.getBean(), factory, 30);
                // the storages of the windows and their columns serve window after window, and execution after
                // execution: the 20 more windows allocate nothing
                Assert.assertTrue("10 windows " + tenWindows + ", 30 windows " + thirtyWindows, thirtyWindows <= tenWindows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowsCarryBoundaryBlocks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, i INT, l LONG, v VARCHAR, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            // values of one size: 20 bytes of VARCHAR data and 3 chars of STRING
            execute("""
                    INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::INT, x, rpad(x::VARCHAR, 20, '.'), rpad((x % 1_000)::STRING, 3, '0')
                    FROM long_sequence(4_101)
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // a first window of a batch, then the rest: rows [1, 2_049) and [2_049, 4_101), from the interval or the
                // limit; rows [2_053, 4_101) and [0, 2_053) backward, or [2_052, 4_100) and [0, 2_052) below the top row
                // the limit skips. Past the page cache, every file but the STRING offsets, whose boundary entry the
                // earlier window rebased, shares the block of the boundary; through it, the INT, VARCHAR data and
                // STRING data files share the long of an odd boundary row, and no file that of row 2_052
                final String columns = "SELECT ts, i, l, v, s FROM t";
                assertCarriedReads(compiler, columns + " WHERE ts > '1970-01-01T00:00:01'", isDirect ? 6 : 3, 1, 2_049, 4_101);
                assertCarriedReads(compiler, columns + " LIMIT 1, 4_101", isDirect ? 6 : 3, 1, 2_049, 4_101);
                assertCarriedReads(compiler, columns + " ORDER BY ts DESC", isDirect ? 6 : 3, 4_101, 2_053, 0);
                assertCarriedReads(compiler, columns + " ORDER BY ts DESC LIMIT 1, 4_101", isDirect ? 6 : 0, 4_100, 2_052, 0);
            }
        });
    }

    @Test
    public void testWindowsCarryBoundaryBlocksOfColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, i INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, x::INT, rpad(x::VARCHAR, 20, '.') FROM long_sequence(3)");
            // the file of the new column starts at row 3 of the partition
            execute("ALTER TABLE t ADD COLUMN l LONG");
            execute("INSERT INTO t SELECT ((x + 3) * 1_000_000)::TIMESTAMP, (x + 3)::INT, rpad((x + 3)::VARCHAR, 20, '.'), x FROM long_sequence(4_100)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // rows [5, 2_053) and [2_053, 4_103), rows [2, 2_050) and [2_050, 4_100) of the file of the new column:
                // past the page cache, every file shares a block at the boundary; through it, the INT and VARCHAR data
                PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT ts, i, v, l FROM t WHERE ts >= '1970-01-01T00:00:06'");
                varcharRanges(new FileRanges(), 5, 2_053, 4_103)
                        .add(Long.BYTES, 0, 2, 2_050, 4_100)
                        .assertReads(evidence, 2, isDirect ? 5 : 2);
                // backward, the morsel above the top, rows [2_055, 4_103) and [3, 2_055), then the morsel below it, whose
                // window shares no storage with those of the first: past the page cache, every file shares a block at
                // row 2_055, row 2_052 of the new column; through it, the INT and VARCHAR data
                evidence = readEvidence(compiler, sqlExecutionContext, "SELECT ts, i, v, l FROM t ORDER BY ts DESC");
                final FileRanges ranges = varcharRanges(new FileRanges(), 4_103, 2_055, 3);
                varcharRanges(ranges, 3, 0)
                        .add(Long.BYTES, 0, 4_100, 2_052, 0)
                        .assertReads(evidence, 3, isDirect ? 5 : 2);
            }
        });
    }

    @Test
    public void testWindowsNearTheMemoryLimitHoldOneBatch() throws Exception {
        // hours of 3_600 rows of 20 bytes: a batch takes 40 KiB, and the window of the 1_552 rows behind it 31 KiB. Where the
        // query has room for one of them, the scan reads the second after it served the first, into the same memory. It read
        // the whole hour at once, or the second window ahead of the batches of the first, and needed 80 KiB
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, x::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR");
            final int columns = 3;
            final long blockBytes = isDirect ? 3 * Files.DIRECT_IO_ALIGNMENT : 0;
            final long limit = 20 * BatchRuntime.BATCH_ROW_COUNT + columns * blockBytes + 1_024;
            for (String sql : new String[]{"SELECT id, k, ts FROM t", "SELECT id, k, ts FROM t ORDER BY ts DESC"}) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    limitedEvidence(compiler, sqlExecutionContext, sql, limit, null, false);
                }
            }
        });
    }

    @Test
    public void testWindowsStayWithinQueryMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 << 20);
        runParallel((engine, compiler, context) -> {
            // about 60 MiB of values that the scan reads within an 8 MiB limit
            engine.execute("""
                    CREATE TABLE t AS (SELECT x a, rpad('v' || x, 200, '.') v, timestamp_sequence('2024-01-01', 10_000_000) ts
                    FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final String expectedAll = "count\tsum\tsum1\tmax\n300000\t45000150000\t60000000\t" + rpadChar("v99999", 200, '.') + "\n";
            assertMatchesMappedAndExpected(compiler, context, "SELECT count(), sum(a), sum(length(v)), max(v) FROM t", expectedAll);

            // a day of p is one row group, whose uncompressed pages take the 1.8 MiB of its values, which the batches read
            // in place: 4 drivers that held one each would take the limit. The mapped baseline runs without the limit, as
            // it decodes whole row groups
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            engine.execute("CREATE TABLE p AS (SELECT a, v::VARCHAR v, ts FROM t) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2024-02-03'", context);
            final String[] queries = {
                    "SELECT count(), sum(a), sum(length(v)), max(v) FROM p",
                    "SELECT count(), sum(a), max(v) FROM p WHERE a % 3 = 1 AND ts > '2024-01-02T12'",
                    "SELECT a, v FROM p WHERE a % 50 = 1"
            };
            for (String sql : queries) {
                final StringSink expected = new StringSink();
                printMapped(compiler, context, sql, expected);
                if (sql.equals(queries[0])) {
                    TestUtils.assertEquals(sql, expectedAll, expected);
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 << 20);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    assertFactory(factory, context, expected.toString());
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testZeroReadWorkersReadOnTheDriver() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        runParallel((engine, compiler, context) -> {
            Assert.assertEquals(0, engine.getFileReadPool().getWorkerCount());
            createWideTable(engine, context, 50_000);
            overPartitionFormats(engine, compiler, context, "t", () -> {
                assertMatchesMapped(compiler, context, "SELECT * FROM t WHERE a % 997 = 0");
                assertMatchesMapped(compiler, context, "SELECT count(), max(v), min(s) FROM t WHERE ts IN '2024-01-01T03;4h'");
            });
        });
    }

    /**
     * Asserts that the batch engine returns {@code expected} for {@code sql}.
     */
    private static void assertBatchReturns(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            printSql(sql, sink);
            TestUtils.assertEquals(expected, sink);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that the batches of {@code sql} hold {@code expected} rows each and match the mapped scan.
     */
    private static void assertBatches(String sql, IntList expected) throws Exception {
        final StringSink mapped = new StringSink();
        printMapped(sql, mapped);
        final StringSink actual = new StringSink();
        TestUtils.assertEquals(sql, expected.toString(), pollBatches(sql, null, actual).toString());
        TestUtils.assertEquals(sql, mapped, actual);
    }

    /**
     * Asserts that the batches of {@code sql} hold {@code expectedBatches} rows each and return {@code expectedRows} on
     * both mapped and explicit scans.
     */
    private static void assertBatches(String sql, IntList expectedBatches, CharSequence expectedRows) throws Exception {
        final StringSink mapped = new StringSink();
        printMapped(sql, mapped);
        TestUtils.assertEquals(sql, expectedRows, mapped);
        final StringSink actual = new StringSink();
        TestUtils.assertEquals(sql, expectedBatches.toString(), pollBatches(sql, null, actual).toString());
        TestUtils.assertEquals(sql, expectedRows, actual);
    }

    /**
     * Creates the table of {@link #testCarriedBlocksMatchMapped}, whose windows odd widths, a column top, intervals and
     * limits leave inside blocks, and asserts that its shapes match mapped scans.
     */
    private static void assertCarriedBlockShapesMatchMapped(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        engine.execute("""
                CREATE TABLE t (ts TIMESTAMP, bo BOOLEAN, by BYTE, sh SHORT, i INT, l LONG, l256 LONG256, u UUID,
                vc VARCHAR, st STRING, bi BINARY, arr DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY
                """, context);
        engine.execute("""
                INSERT INTO t SELECT (x * 5_000_000 + 1)::TIMESTAMP, x % 3 = 0, x::BYTE, x::SHORT, x::INT, x, rnd_long256(), rnd_uuid4(),
                CASE WHEN x % 7 = 0 THEN NULL WHEN x % 3 = 0 THEN 'v' || x ELSE rpad('value ' || x, 11 + (x % 29)::INT, '.') END,
                CASE WHEN x % 5 = 0 THEN NULL ELSE rpad('s' || x, 1 + (x % 13)::INT, '-') END,
                rnd_bin(1, 33, 4), CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, 0.5] END
                FROM long_sequence(30_001)
                """, context);
        // the file of the new column starts in the middle of the second day
        engine.execute("ALTER TABLE t ADD COLUMN n LONG", context);
        engine.execute("""
                INSERT INTO t SELECT (150_005_000_001 + x * 3_000_000)::TIMESTAMP, x % 2 = 0, x::BYTE, x::SHORT, -x::INT, -x, rnd_long256(),
                rnd_uuid4(), rpad('later ' || x, 13 + (x % 5)::INT, '+'), 'later ' || x, rnd_bin(2, 9, 0), ARRAY[-x::DOUBLE], x * 3
                FROM long_sequence(9_999)
                """, context);
        final String[] shapes = {
                "SELECT * FROM t",
                "SELECT * FROM t ORDER BY ts DESC",
                "SELECT * FROM t WHERE ts IN '1970-01-01T05:33;7h'",
                "SELECT * FROM t WHERE ts IN '1970-01-01T05:33;7h' ORDER BY ts DESC",
                "SELECT * FROM t WHERE ts > '1970-01-02T17:40:01.5' ORDER BY ts DESC",
                "SELECT i, vc, n FROM t WHERE ts IN '1970-01-01T05:33;7h' OR ts > '1970-01-02T17:40:01.5'",
                "SELECT * FROM t WHERE i % 7 = 3",
                "SELECT * FROM t LIMIT 3_001, 35_000",
                "SELECT * FROM t ORDER BY ts DESC LIMIT 5, 30_000",
                "SELECT by, i, vc, n FROM t ORDER BY ts DESC LIMIT -9_000",
                "SELECT count(), sum(by), sum(i), sum(l), sum(n), max(vc), min(st), sum(length(bi)), sum(array_count(arr)) FROM t"
        };
        for (String sql : shapes) {
            assertMatchesMapped(compiler, context, sql);
        }
    }

    private static void assertExplain(String sql, String expected) throws Exception {
        TestUtils.assertEquals("QUERY PLAN\n" + expected, explain(sql));
    }

    /**
     * Asserts that a close of the cursor of {@code sql}, cancelled first or not, while the hold that {@code holder} arms
     * keeps an open or a search of the scan in flight on a thread of the read pool, does not wait for it: the close hands
     * the task what it holds, which the task lets go of as it completes. The next execution of the factory opens and
     * searches anew while the task is still held, and returns {@code expected}, as does a new query once it completed.
     */
    private static void assertCloseOrCancelWhileTaskIsHeld(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FileHolds ff,
                                                           String sql, String expected, Supplier<FileHold> holder) throws Exception {
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
        try (SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 4).with(context.getSecurityContext(), null, null, -1, breaker)) {
            for (boolean isCancelled : new boolean[]{false, true}) {
                final FileHold hold = holder.get();
                final QueryEngine previousEngine = cancellable.getQueryEngine();
                cancellable.setQueryEngine(QueryEngine.BATCH);
                final TaskWait.Sink previous = TaskWait.enter(wait -> {
                });
                final ReleasedTasks released = new ReleasedTasks(engine);
                try (RecordCursorFactory factory = compiler.compile(sql, cancellable).getRecordCursorFactory()) {
                    final RecordCursor cursor = factory.getCursor(cancellable);
                    try {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertEquals(sql, ResultBatch.Status.PENDING, result.poll());
                        hold.awaitEntered();
                        TestUtils.assertContains(hold.threadName, FileReadPool.WORKER_NAME_PREFIX);
                        Assert.assertEquals(sql, ResultBatch.Status.PENDING, result.poll());
                        if (isCancelled) {
                            // the cancellation wakes the driver that waits for the task, and the query fails with it
                            breaker.cancel();
                            ResultBatch.Status status;
                            do {
                                status = result.poll();
                            } while (status == ResultBatch.Status.PENDING);
                            Assert.assertEquals(sql, ResultBatch.Status.FAILED, status);
                            Assert.assertTrue(sql, result.getFailure() instanceof CairoException e && e.isCancellation());
                        }
                    } catch (Throwable th) {
                        ff.releaseAll();
                        Misc.free(cursor);
                        throw th;
                    }
                    // the close lets go of the task it finds in progress
                    cursor.close();
                    Assert.assertTrue(sql, hold.isHeld());
                    Assert.assertEquals(sql, 1, released.getHandOffs());
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                    breaker.reset();
                    try (RecordCursor again = factory.getCursor(cancellable)) {
                        final StringSink rows = new StringSink();
                        CursorPrinter.println(factory.getMetadata(), rows);
                        printRows(Objects.requireNonNull(ResultBatch.of(again)), factory.getMetadata(), rows);
                        TestUtils.assertEquals(sql, expected, rows);
                    }
                    Assert.assertTrue(sql, released.isInFlight());
                    hold.release();
                    released.awaitSettled();
                } finally {
                    released.close();
                    ff.releaseAll();
                    TaskWait.enter(previous);
                    cancellable.setQueryEngine(previousEngine);
                    breaker.reset();
                }
                Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                final StringSink sink = new StringSink();
                final QueryEngine previousEngine2 = cancellable.getQueryEngine();
                cancellable.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, cancellable, sql, sink);
                } finally {
                    cancellable.setQueryEngine(previousEngine2);
                }
                TestUtils.assertEquals(sql, expected, sink);
            }
        }
    }

    private static void assertExplainContains(String sql, String term) throws Exception {
        final String plan = explain(sql);
        Assert.assertTrue(plan, plan.contains(term));
    }

    private static void assertExplainLacks(String sql, String term) throws Exception {
        final String plan = explain(sql);
        Assert.assertFalse(plan, plan.contains(term));
    }

    private static void assertFactory(RecordCursorFactory factory, SqlExecutionContext context, String expected) throws Exception {
        for (int i = 0; i < 2; i++) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            }
        }
    }

    /**
     * Follows the bytes the gathers of the query hold ahead of their heads along {@code path}, from the value it finds
     * on, each value after the one before it, until the last, for 60 seconds at most: the drivers ahead of the head
     * change them on their own threads. Any value off the path fails.
     */
    private static void assertGatherAheadPath(MemoryTracker tracker, long... path) {
        long ahead = tracker.getBudget().getGatherAheadBytes();
        int step = indexOf(path, ahead);
        Assert.assertTrue("ahead " + ahead + " off " + Arrays.toString(path), step >= 0);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (step < path.length - 1 && System.nanoTime() < deadline) {
            final long next = tracker.getBudget().getGatherAheadBytes();
            if (next == ahead) {
                Thread.onSpinWait();
                continue;
            }
            final int nextStep = indexOf(path, next);
            Assert.assertTrue("ahead " + next + " after " + ahead + " off " + Arrays.toString(path), nextStep > step);
            ahead = next;
            step = nextStep;
        }
        Assert.assertEquals(path[path.length - 1], ahead);
    }

    /**
     * Runs each of {@code sqls}, which join table probe to next_build and the result to first_build, which
     * {@code firstBuild} creates, under each limit of {@code limits}, {memory limit, whether the builds overlap}:
     * next_build starts while first_build collects only where the memory limit leaves headroom for both builds and for
     * the windows their scans read; where it does, the build of first_build holds its first read of the second day
     * until the build of next_build reads its own file.
     */
    private static void assertHashBuildsOverlap(String firstBuild, long[][] limits, String... sqls) throws Exception {
        final AtomicBoolean isTracking = new AtomicBoolean();
        final AtomicBoolean isHolding = new AtomicBoolean();
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final AtomicReference<CountDownLatch> nextRead = new AtomicReference<>();
        final Set<Long> firstFds = ConcurrentHashMap.newKeySet();
        final Set<Long> nextFds = ConcurrentHashMap.newKeySet();
        final FilesFacade ff = new ColumnOpens() {
            @Override
            public boolean close(long fd) {
                firstFds.remove(fd);
                nextFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (nextFds.contains(fd)) {
                    nextRead.get().countDown();
                } else if (firstFds.contains(fd) && isHolding.compareAndSet(true, false)) {
                    try {
                        // a hold that no read of next_build ends fails the test rather than hang it
                        if (!nextRead.get().await(60, TimeUnit.SECONDS)) {
                            isGuardFired.set(true);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.read(fd, buf, size, offset);
            }

            @Override
            long track(long fd, LPSZ name) {
                if (isTracking.get()) {
                    if (Utf8s.containsAscii(name, "first_build~") && Utf8s.containsAscii(name, "1970-01-02") && Utf8s.endsWithAscii(name, "c.d")) {
                        firstFds.add(fd);
                    } else if (Utf8s.containsAscii(name, "next_build~") && Utf8s.endsWithAscii(name, ".d")) {
                        nextFds.add(fd);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE probe AS (SELECT x::INT id, (x % 4)::INT j FROM long_sequence(8))", context);
            engine.execute("CREATE TABLE next_build AS (SELECT x::INT j, x * 100 c FROM long_sequence(3))", context);
            engine.execute(firstBuild, context);
            try {
                for (String sql : sqls) {
                    final StringSink expected = new StringSink();
                    printMapped(compiler, context, sql, expected);
                    for (long[] limit : limits) {
                        final boolean isOverlapExpected = limit[1] == 1;
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit[0]);
                        nextRead.set(new CountDownLatch(1));
                        isGuardFired.set(false);
                        isHolding.set(isOverlapExpected);
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        isTracking.set(true);
                        try {
                            withQueryEngine(QueryEngine.BATCH, context, () -> {
                                try (
                                        BatchMetrics ignored = BatchMetrics.open(evidence);
                                        RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                        RecordCursor cursor = factory.getCursor(context)
                                ) {
                                    final StringSink actual = new StringSink();
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    TestUtils.assertEquals(sql, sortedLines(expected), sortedLines(actual));
                                }
                            });
                        } finally {
                            isTracking.set(false);
                        }
                        // a read of next_build ended the hold of first_build's read where the builds overlap, and the
                        // evidence counts the build that started before the one ahead of it completed
                        Assert.assertFalse(isHolding.get());
                        Assert.assertFalse(isGuardFired.get());
                        Assert.assertEquals(sql, isOverlapExpected ? 1 : 0, evidence.getMetric(PlanAnalysis.Metric.OVERLAPPED_PREPARATIONS));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    /**
     * Asserts that the batch engine returns {@code expected} for {@code sql}, whose scan reads the columns of its
     * filter first, as EXPLAIN shows, in every window it serves.
     */
    private static void assertLateMatchesExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        assertMatchesExpected(compiler, context, sql, expected, ScanRead.EXPLICIT);
        final StringSink plan = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        Assert.assertTrue(plan.toString(), Chars.contains(plan, "read after filter: "));
        final PlanAnalysis evidence = readEvidence(compiler, context, sql, expected);
        Assert.assertEquals(sql, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
    }

    /**
     * Asserts that explicit reads match mapped scans for {@code sql}, whose scan reads the columns of its filter first,
     * as EXPLAIN shows, in every window it serves.
     */
    private static void assertLateMatchesMapped(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink expected = new StringSink();
        printMapped(compiler, context, sql, expected);
        assertLateMatchesExpected(compiler, context, sql, expected);
    }

    /**
     * Asserts that both mapped and explicit late-materialized scans return {@code expected} for {@code sql}.
     */
    private static void assertLateMatchesMappedAndExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        final StringSink mapped = new StringSink();
        printMapped(compiler, context, sql, mapped);
        TestUtils.assertEquals(sql, expected, mapped);
        assertLateMatchesExpected(compiler, context, sql, expected);
    }

    /**
     * Asserts that the batch engine, with explicit reads, returns {@code expected}, on two executions of one factory,
     * whose scans read the column files explicitly, see {@link #assertMatchesExpected(SqlCompiler, SqlExecutionContext, String, CharSequence, ScanRead)}.
     */
    private static void assertMatchesExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        assertMatchesExpected(compiler, context, sql, expected, ScanRead.EXPLICIT);
    }

    /**
     * Asserts that the batch engine returns {@code expected}, on two executions of one factory, and that its scans
     * read the column files as {@code read} says, which EXPLAIN shows, and the evidence of each execution that returns
     * rows where the scans of its segments read them explicitly.
     */
    private static void assertMatchesExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected, ScanRead read) throws Exception {
        final boolean isExplicitRead = read != ScanRead.MAPPED;
        // the header and at least one row
        final boolean hasRows = Chars.indexOf(expected, '\n') < expected.length() - 1;
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            final String expectedRead = context.getCairoEngine().getConfiguration().getBatchReadMode().isDirectIo() ? "read: direct_io" : "read: io";
            Assert.assertEquals(plan.toString(), isExplicitRead, Chars.contains(plan, expectedRead));
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    final PlanAnalysis evidence;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                        evidence = metrics.metrics();
                    }
                    if (read == ScanRead.MAPPED) {
                        Assert.assertEquals("execution " + i + " reads no column file", 0, evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
                    } else if (read == ScanRead.EXPLICIT && hasRows) {
                        Assert.assertTrue("execution " + i + " reads the column files", evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0);
                    }
                }
            }
        } catch (AssertionError e) {
            throw new AssertionError(sql, e);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that explicit reads match mapped scans, on two executions of one factory, whose scans read the column
     * files explicitly.
     */
    private static void assertMatchesMapped(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        assertMatchesMapped(compiler, context, sql, ScanRead.EXPLICIT);
    }

    /**
     * Asserts that explicit reads match mapped scans, on two executions of one factory, and that its scans read the
     * column files as {@code read} says.
     */
    private static void assertMatchesMapped(SqlCompiler compiler, SqlExecutionContext context, String sql, ScanRead read) throws Exception {
        final StringSink expected = new StringSink();
        printMapped(compiler, context, sql, expected);
        assertMatchesExpected(compiler, context, sql, expected, read);
    }

    /**
     * Asserts that both mapped and explicit scans return {@code expected} for {@code sql}.
     */
    private static void assertMatchesMappedAndExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        final StringSink mapped = new StringSink();
        printMapped(compiler, context, sql, mapped);
        TestUtils.assertEquals(sql, expected, mapped);
        assertMatchesExpected(compiler, context, sql, expected, ScanRead.EXPLICIT);
    }

    /**
     * Asserts that an execution of {@code sql}, which waits for a transaction of table {@code waiting} as it opens,
     * suspends once for the WAL, which {@code onWalWait} applies, and matches the mapped scan's rows, while the reads
     * of its scans suspend it too: where {@code isHeld}, {@code ff} holds every read the pool runs until a poll waits
     * for one, so that an execution whose plan reads explicitly waits for a read.
     */
    private static void assertOpenWaitSuspends(String sql, HeldReads ff, boolean isHeld, TestUtils.LeakProneCode onWalWait) throws Exception {
        execute("INSERT INTO waiting VALUES (1)");
        drainWalQueue();
        final StringSink expected = new StringSink();
        printMapped(sql, expected);
        execute("INSERT INTO waiting VALUES (1)");
        if (isHeld) {
            ff.hold();
        }
        final StringSink actual = new StringSink();
        final IntList waits = pollWaits(sqlExecutionContext, sql, ff, actual, onWalWait);
        Assert.assertEquals(sql + " " + waits, 1, countWaits(waits, WAL_WAIT));
        if (isHeld) {
            assertReadWaited(sql, waits);
        }
        TestUtils.assertEquals(sql, expected, actual);
    }

    /**
     * Polls the batch rows of {@code sql} under a task-wait sink and asserts the mapped scan's rows, the rows of each
     * batch, unless {@code expectedBatches} is null, and that the scan of trades read its two windows in two phases;
     * returns how often {@code test_latched_counter()} ran. With {@code ff}, which holds the reads of the pool from the
     * call on, the first poll waits for the read of the first window, which the facade then releases; without it no
     * poll waits.
     */
    private static int assertPlannedWindows(String sql, @Nullable HeldReads ff, @Nullable String expectedBatches) throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        final StringSink expected = new StringSink();
        printMapped(sql, expected);
        TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        final StringSink actual = new StringSink();
        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
        final IntList batches = new IntList();
        boolean isReadHeld = false;
        int waits = 0;
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        if (ff != null) {
            ff.hold();
        }
        try (
                BatchMetrics ignored = BatchMetrics.open(evidence);
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
            CursorPrinter.println(factory.getMetadata(), actual);
            try {
                for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                    if (status == ResultBatch.Status.FAILED) {
                        throw result.getFailure();
                    }
                    if (status == ResultBatch.Status.PENDING) {
                        Assert.assertNotNull(sql, ff);
                        final TaskWait wait = registered.getAndSet(null);
                        Assert.assertNotNull(sql, wait);
                        final CountDownLatch fired = new CountDownLatch(1);
                        wait.arm(fired::countDown);
                        waits++;
                        if (!isReadHeld) {
                            // a wait that fires before the facade holds the read is that of the open of the partition's
                            // files, which a thread of the read pool runs first
                            if (!awaitEntered(ff.entered, fired)) {
                                continue;
                            }
                            isReadHeld = true;
                            Assert.assertEquals(0, batches.size());
                        }
                        ff.release();
                        Assert.assertTrue(sql + " wait did not fire", fired.await(60, TimeUnit.SECONDS));
                        continue;
                    }
                    batches.add(result.remaining());
                    while (result.remaining() > 0) {
                        CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                    }
                }
            } finally {
                // the cursor's close waits for a held read
                if (ff != null) {
                    ff.release();
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        Assert.assertEquals(sql, ff != null, waits > 0);
        TestUtils.assertEquals(sql, expected, actual);
        if (expectedBatches != null) {
            TestUtils.assertEquals(sql, expectedBatches, batches.toString());
        }
        Assert.assertEquals(sql, 2, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
        Assert.assertEquals(sql, 2, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
        Assert.assertEquals(sql, 2, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
        return TestLatchedCounterFunctionFactory.getCount();
    }

    /**
     * Asserts that the open cursor of an execution of a batch plan returns {@code rows} rows of one LONG column, whose
     * values sum to {@code sum}.
     */
    private static void assertReadRows(RecordCursor cursor, long rows, long sum) {
        long count = 0;
        long total = 0;
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            count++;
            total += record.getLong(0);
        }
        Assert.assertEquals(rows, count);
        Assert.assertEquals(sum, total);
    }

    private static RecordCursor openWithMetrics(RecordCursorFactory factory, SqlExecutionContext context, PlanAnalysis metrics) throws SqlException {
        try (BatchMetrics ignored = BatchMetrics.open(metrics)) {
            return factory.getCursor(context);
        }
    }

    /**
     * Asserts that an execution of {@code sql} whose plan reads explicitly waited for a read, which {@code waits}, as
     * {@link #pollWaits} lists them, shows, as its reads were held until a poll waited for one.
     */
    private static void assertReadWaited(String sql, IntList waits) throws Exception {
        final String expectedRead = configuration.getBatchReadMode().isDirectIo() ? "read: direct_io" : "read: io";
        if (explain(sql).contains(expectedRead)) {
            Assert.assertTrue(sql + " " + waits, countWaits(waits, READ_WAIT) > 0);
        }
    }

    private String expectedReadDetail() {
        return isDirect ? "read: direct_io" : "read: io";
    }

    /**
     * Asserts that the rows of {@code cursor} are those of x from {@code first} to {@code last}.
     */
    private static void assertRowsOfX(RecordCursor cursor, long first, long last) {
        long expected = first;
        while (cursor.hasNext()) {
            Assert.assertEquals(expected++, cursor.getRecord().getLong(0));
        }
        Assert.assertEquals(last + 1, expected);
    }

    /**
     * Asserts that a query whose read {@code ff} holds credits a tracker that cannot outlive its owner with the memory of
     * the read as it closes.
     */
    private static void assertTrackerCreditedAtTheHandOff(HeldRead ff) throws Exception {
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE waited AS (SELECT x, (x % 10)::INT k, x::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            if (ff.file.endsWith(".parquet")) {
                engine.execute("INSERT INTO waited VALUES (0, 0, '1970-01-02')", context);
                engine.execute("ALTER TABLE waited CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            final String sql = "SELECT sum(x) FROM waited WHERE k = 3";
            // a tracker of another workload, which the query keeps, and which cannot outlive its owner
            try (UnretainedTracker tracker = new UnretainedTracker()) {
                context.setMemoryTracker(tracker);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                final ReleasedWindows released = new ReleasedWindows(engine);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // x = 10 * i + 3 for i in [0, 1_000)
                    Assert.assertEquals(4_998_000, sumRows(factory.getCursor(context)));
                    Assert.assertEquals(0, tracker.getUsed());
                    final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                    ff.hold();
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    try {
                        final RecordCursor cursor = factory.getCursor(context);
                        try {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            ff.awaitEntered();
                            Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() >= ff.heldSize);
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        cursor.close();
                    } finally {
                        TaskWait.enter(previous);
                    }
                    // the hand-off credited the tracker with the payload window and its rows, which the read still holds
                    Assert.assertTrue(released.isInFlight());
                    Assert.assertEquals(0, tracker.getUsed());
                    final long held = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                    Assert.assertTrue("held " + (held - idle), held - idle >= ff.heldSize);
                    ff.release();
                    released.awaitSettled();
                    // the read freed them without the tracker
                    Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(4_998_000, sumRows(factory.getCursor(context)));
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    released.close();
                    ff.release();
                    context.setQueryEngine(previousEngine);
                    context.setMemoryTracker(null);
                }
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            engine.execute("DROP TABLE waited", context);
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    /**
     * Waits until no driver of {@code pool} runs or waits to run: each is parked or waits for an event. The runtime
     * frees the task slot of a driver as it parks, and the waker of a parked driver takes one in its launch, after the
     * event, so this holds only while no event can wake a driver, such as the completion of a read that the test does
     * not hold. The runtime's carrier tells the wait as it finishes the run that left no task outstanding.
     */
    private static void awaitDriversParked(TestWorkerPool pool) throws InterruptedException {
        final FiberRuntime runtime = pool.getFiberRuntime();
        final CountDownLatch parked = new CountDownLatch(1);
        runtime.setAfterProcessForTesting(() -> {
            if (runtime.getOutstandingTaskCount() == 0) {
                parked.countDown();
            }
        });
        try {
            if (runtime.getOutstandingTaskCount() > 0) {
                Assert.assertTrue("drivers did not park", parked.await(60, TimeUnit.SECONDS));
            }
        } finally {
            runtime.setAfterProcessForTesting(null);
        }
    }

    /**
     * Waits until {@code entered} counts down, or {@code fired} does first, for 60 seconds at most; whether
     * {@code entered} did.
     */
    private static boolean awaitEntered(CountDownLatch entered, CountDownLatch fired) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!entered.await(1, TimeUnit.MILLISECONDS)) {
            if (fired.getCount() == 0 || System.nanoTime() > deadline) {
                return false;
            }
        }
        return true;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Reads the rows of an execution of {@code factory} until it ends or fails with a cancellation, counting the checks
     * of the breaker before its first row in {@code scanChecks} and after it, once {@code isEmitting}, in
     * {@code emittingChecks}: the rows it read before the cancellation, or -1 when it read them all, and asserts that the
     * execution released the readers it held.
     */
    private static long cancelledRows(RecordCursorFactory factory, AtomicBoolean isEmitting, AtomicInteger scanChecks, AtomicInteger emittingChecks) throws Exception {
        isEmitting.set(false);
        scanChecks.set(0);
        emittingChecks.set(0);
        long rows = 0;
        boolean isCancelled = false;
        sqlExecutionContext.getCircuitBreaker().resetTimer();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
                if (rows++ == 0) {
                    isEmitting.set(true);
                }
            }
        } catch (CairoException e) {
            Assert.assertTrue(e.isInterruption());
            isCancelled = true;
        } finally {
            ((AtomicBooleanCircuitBreaker) sqlExecutionContext.getCircuitBreaker()).reset();
        }
        Assert.assertEquals(0, engine.getBusyReaderCount());
        return isCancelled ? rows : -1;
    }

    /**
     * Asserts that the batch engine returns {@code expected}, the rows of {@code sql}, and returns the evidence of the
     * execution.
     */
    private static PlanAnalysis batchEvidence(SqlCompiler compiler, String sql, CharSequence expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Closes {@code cursor} while {@code ff} holds a read of it, which the close does not wait for: the windows whose
     * reads are in flight belong to the reads, and stay charged to {@code tracker}, the query's, until they complete.
     * Then releases the read, and returns once the reads freed every window handed to them, which {@code released}
     * counts, and the tracker charges nothing.
     */
    private static void closeWhileReadIsHeld(RecordCursor cursor, HeldRead ff, ReleasedWindows released, MemoryTracker tracker)
            throws InterruptedException {
        cursor.close();
        // the read is still held, so a window waits for it, which the query's memory still charges
        Assert.assertTrue(released.isInFlight());
        Assert.assertTrue("used " + tracker.getUsed(), tracker.getUsed() >= ff.heldSize);
        ff.release();
        released.awaitSettled();
        Assert.assertEquals(0, tracker.getUsed());
    }

    /**
     * The bytes of the files of column {@code column} of {@code table} in every partition: its values, and the aux
     * entries of a column of variable size.
     */
    private static long columnFileBytes(CairoEngine engine, String table, String column) {
        long bytes = 0;
        try (TableReader reader = engine.getReader(table)) {
            final int columnIndex = reader.getMetadata().getColumnIndex(column);
            for (int partition = 0, n = reader.getPartitionCount(); partition < n; partition++) {
                reader.openPartition(partition);
                final int index = TableReader.getPrimaryColumnIndex(reader.getColumnBase(partition), columnIndex);
                bytes += reader.getColumn(index).size();
                if (ColumnType.isVarSize(reader.getMetadata().getColumnType(columnIndex))) {
                    bytes += reader.getColumn(index + 1).size();
                }
            }
        }
        return bytes;
    }

    private static int countOccurrences(String text, String term) {
        int count = 0;
        for (int i = text.indexOf(term); i >= 0; i = text.indexOf(term, i + term.length())) {
            count++;
        }
        return count;
    }

    /**
     * The sum of the LONG values of the first column of the rows of {@code cursor}, which the call closes.
     */
    /**
     * The lines of a printed result, the header first and the rows after it in sorted order.
     */
    private static String sortedLines(CharSequence text) {
        final String[] lines = text.toString().split("\n", -1);
        Arrays.sort(lines, 1, lines.length - 1);
        return String.join("\n", lines);
    }

    private static long sumRows(RecordCursor cursor) {
        try (cursor) {
            long sum = 0;
            while (cursor.hasNext()) {
                sum += cursor.getRecord().getLong(0);
            }
            return sum;
        }
    }

    private static long countRows(RecordCursor cursor) {
        long rows = 0;
        while (cursor.hasNext()) {
            rows++;
        }
        return rows;
    }

    /**
     * The waits of {@code waits}, as {@link #pollWaits} lists them, that are {@code mark}.
     */
    private static int countWaits(IntList waits, int mark) {
        int count = 0;
        for (int i = 0, n = waits.size(); i < n; i++) {
            if (waits.getQuick(i) == mark) {
                count++;
            }
        }
        return count;
    }

    /**
     * The windows of a morsel of {@code rows} rows whose first window holds {@code firstRows}, its second
     * {@code secondRows} and each after {@code laterRows}, and whose last holds the rows left when fewer than a batch
     * would follow it.
     */
    private static long countWindows(long rows, long firstRows, long secondRows, long laterRows) {
        long windows = 0;
        for (long unread = rows; unread > 0; windows++) {
            final long windowRows = windows == 0 ? firstRows : windows == 1 ? secondRows : laterRows;
            unread -= unread - windowRows < 2_048 ? unread : windowRows;
        }
        return windows;
    }

    /**
     * Creates tables a, of 100 rows over five days, and b, of 50 rows over three, anew, with {@code walMode}: a has keys
     * k0 to k3 and b keys k1 to k50, one a row.
     */
    private static void createConvertedTables(String walMode) throws Exception {
        execute("DROP TABLE IF EXISTS a");
        execute("DROP TABLE IF EXISTS b");
        execute("CREATE TABLE a AS (SELECT x, ('k' || (x % 4))::SYMBOL k, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(100))"
                + " TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        execute("CREATE TABLE b AS (SELECT ('k' || x)::SYMBOL k, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(50))"
                + " TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        drainWalQueue();
    }

    /**
     * Creates table {@code p} of three days of 4_000 rows, whose first two are Parquet, in row groups of 1_000 rows and pages
     * of few values. Its symbol is 'rare' in 100 rows in a row of the first day alone.
     */
    private static void createParquetTable(CairoEngine engine, SqlExecutionContext context) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024);
        engine.execute("""
                CREATE TABLE p AS (SELECT
                    x,
                    (x * 7_919 % 10_007)::INT i,
                    (CASE WHEN x > 2_100 AND x <= 2_200 THEN 'rare' ELSE 'k' || (x % 4) END)::SYMBOL k,
                    x / 4.0 d,
                    CASE WHEN x % 11 = 0 THEN NULL ELSE rpad('v' || x, 60 + (x % 50)::INT, 'v') END v,
                    's' || x s,
                    ((x - 1) * 21_600_000)::TIMESTAMP ts
                FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY""", context);
        engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-02'", context);
    }

    private static void createWideTable(CairoEngine engine, SqlExecutionContext context, int rows) throws Exception {
        engine.execute("CREATE TABLE t AS (SELECT x a, (x % 13)::INT k, CASE WHEN x % 10 = 0 THEN NULL WHEN x % 3 = 0 THEN 'v' || x "
                + "ELSE 'a longer value that lives in the data file ' || x END v, CASE WHEN x % 8 = 0 THEN NULL ELSE 's' || x END s, "
                + "rnd_bin(1, 40, 4) b, rnd_double_array(1, 3) arr, "
                + "timestamp_sequence('2024-01-01', 250_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR", context);
    }

    /**
     * Registers with {@code sink} a wait whose wake {@code wakes} receives, which the test runs, and returns the exception
     * that suspends the caller at it.
     */
    private static QueryPendingException deferredWait(TaskWait.Sink sink, ConcurrentLinkedQueue<Runnable> wakes) {
        sink.accept(new TaskWait() {
            @Override
            public void arm(Runnable wake) {
                wakes.add(wake);
            }

            @Override
            public void close() {
            }

            @Override
            public int getReason() {
                return FiberWaitCoordinator.REASON_PROGRESS;
            }
        });
        return QueryPendingException.INSTANCE;
    }

    /**
     * The batch plan of {@code sql} as EXPLAIN shows it.
     */
    private static String explain(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, sqlExecutionContext, "EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Calls {@code hasNext()} of {@code cursor}, which returns with saved state at each wait, until the read that
     * {@code entered} counts down for is held: the calls before it may wait for the open of the files of the partition,
     * which a thread of the read pool runs before the read.
     */
    private static void hasNextUntilEntered(String sql, RecordCursor cursor, CountDownLatch entered) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        do {
            Assert.assertThrows(sql, QueryPendingException.class, cursor::hasNext);
        } while (!entered.await(1, TimeUnit.MILLISECONDS) && System.nanoTime() < deadline);
        Assert.assertEquals(sql, 0, entered.getCount());
    }

    private static int indexOf(long[] values, long value) {
        for (int i = 0; i < values.length; i++) {
            if (values[i] == value) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows}, polled under a task-wait sink of the consumer, with a
     * wait injected before every other visit of each step of each pipeline, its open's steps included, which counts the
     * waits into {@code injected}; returns the evidence of the execution.
     */
    private static PlanAnalysis injectedRows(String sql, AtomicLong injected, StringSink rows) throws Exception {
        final IdentityHashMap<Object, IntHashSet> paused = new IdentityHashMap<>();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            synchronized (paused) {
                final IntHashSet stages = paused.computeIfAbsent(pipeline != null ? pipeline : sink, p -> new IntHashSet());
                if (stages.remove(stage + 1) >= 0) {
                    return;
                }
                stages.add(stage + 1);
            }
            injected.incrementAndGet();
            throw deferredWait(sink, wakes);
        });
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
            }));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw new AssertionError(sql, result.getFailure());
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
            return metrics.metrics();
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Has the Parquet files of the test store their values as they are, as wide as in the column files, so that consumers keep
     * them by locator where they do over column files, see IoRetainedRows.LOCATED_MIN_WIDTH.
     */
    private static void keepFileValuesWide() {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
    }

    /**
     * The first value of {@code v} from {@code v} on that the filter {@code v % 3 <> 0} keeps.
     */
    private static int keptRow(int v) {
        return v % 3 == 0 ? v + 1 : v;
    }

    /**
     * The rows the batch engine in {@code mmap} mode returns for {@code sql}.
     */
    private static long mappedRowCount(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final String previousReadMode = configuration.getBatchReadMode().getName();
        final boolean hasPreviousLimit = staticOverrides.isPropertySet(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES);
        final long previousLimit = configuration.getQueryMemoryLimitBytes();
        final QueryEngine previousEngine = context.getQueryEngine();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            return countRows(cursor);
        } finally {
            context.setQueryEngine(previousEngine);
            if (hasPreviousLimit) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, previousLimit);
            } else {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, (String) null);
            }
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
        }
    }

    /**
     * Prints {@code sql} on the batch engine in {@code mmap} mode without a query memory limit into {@code sink},
     * restoring the previous read mode, memory limit and query engine.
     */
    private static void printMapped(SqlCompiler compiler, SqlExecutionContext context, String sql, StringSink sink) throws Exception {
        final String previousReadMode = configuration.getBatchReadMode().getName();
        final boolean hasPreviousLimit = staticOverrides.isPropertySet(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES);
        final long previousLimit = configuration.getQueryMemoryLimitBytes();
        final QueryEngine previousEngine = context.getQueryEngine();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, sql, sink);
        } finally {
            context.setQueryEngine(previousEngine);
            if (hasPreviousLimit) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, previousLimit);
            } else {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, (String) null);
            }
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
        }
    }

    private static void printMapped(String sql, StringSink sink) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            printMapped(compiler, sqlExecutionContext, sql, sink);
        }
    }

    private static String rpadChar(String s, int len, char fill) {
        if (s.length() >= len) {
            return s.substring(0, len);
        }
        return s + String.valueOf(fill).repeat(len - s.length());
    }

    /**
     * The fewest bytes the test thread allocated to run {@code factory} to its row in one of a few executions, which
     * each read {@code windows} windows of the table of {@link #testWindowsBeyondTheWindowBudgetAllocateNoObjects}
     * into memory of their own.
     */
    private static long leastAllocatedBytes(com.sun.management.ThreadMXBean bean, RecordCursorFactory factory, int windows) throws Exception {
        long least = Long.MAX_VALUE;
        final BatchMetrics metrics = BatchMetrics.create();
        for (int i = 0; i < 4; i++) {
            metrics.attach();
            try {
                final long before = bean.getCurrentThreadAllocatedBytes();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    least = Math.min(least, bean.getCurrentThreadAllocatedBytes() - before);
                    Assert.assertEquals(windows, cursor.getRecord().getLong(0));
                    Assert.assertEquals(windows * WIDE_VALUE_CHARS, cursor.getRecord().getLong(1));
                }
            } finally {
                metrics.detach();
            }
            Assert.assertEquals(windows, metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS));
            Assert.assertEquals(windows, metrics.get(PlanAnalysis.Metric.FRESH_STORAGES));
        }
        return least;
    }

    /**
     * Asserts that the batch engine returns the rows of {@code sql} that the mapped scan prints without a limit under
     * query memory limit {@code limit}, 0 for none, as a consumer that polls its batches under a task wait reads them,
     * in order, or in any with {@code isUnordered}, and returns the evidence of the execution; adds the rows of each
     * batch it delivered to {@code batches} when given.
     */
    private static PlanAnalysis limitedEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql, long limit,
                                                @Nullable IntList batches, boolean isUnordered) throws Exception {
        final StringSink expected = new StringSink();
        printMapped(compiler, context, sql, expected);
        return limitedEvidence(compiler, context, sql, expected, limit, batches, isUnordered);
    }

    private static PlanAnalysis limitedEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected, long limit,
                                                @Nullable IntList batches, boolean isUnordered) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink actual = new StringSink();
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
            }));
            CursorPrinter.println(factory.getMetadata(), actual);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw new AssertionError(sql, result.getFailure());
                }
                if (status == ResultBatch.Status.READY && result.remaining() > 0) {
                    if (batches != null) {
                        batches.add(result.remaining());
                    }
                    while (result.remaining() > 0) {
                        CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                    }
                }
            }
            if (isUnordered) {
                TestUtils.assertEquals(sql, sortedLines(expected), sortedLines(actual));
            } else {
                TestUtils.assertEquals(sql, expected, actual);
            }
            return metrics.metrics();
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            context.setQueryEngine(previousEngine);
        }
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("explicit-read", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows} and returns the rows of each batch it delivers, with
     * {@link #READ_WAIT} for each run of polls that wait between two batches when {@code gate} holds reads, which those
     * polls grant, and {@link #WAL_WAIT} for each poll that waits for the WAL, whose queue the poll then applies.
     */
    private static IntList pollBatches(String sql, @Nullable ReadGate gate, StringSink rows) throws Exception {
        final IntList batches = new IntList();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        final TaskWait.Sink previous = TaskWait.enter(registered::set);
        if (gate != null) {
            gate.hold();
        }
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                if (status == ResultBatch.Status.PENDING) {
                    if (registered.getAndSet(null) instanceof TaskWalWait) {
                        batches.add(WAL_WAIT);
                        drainWalQueue();
                    } else if (gate != null && batches.size() > 0) {
                        gate.grant();
                        if (batches.getLast() != READ_WAIT) {
                            batches.add(READ_WAIT);
                        }
                    }
                    continue;
                }
                batches.add(result.remaining());
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
        } finally {
            if (gate != null) {
                gate.open();
            }
            TaskWait.enter(previous);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        return batches;
    }

    /**
     * Polls {@code result}, whose rows are 1, 2, 3 and so on, for its next batch, asserts its rows, and returns the last
     * row it read, {@code x} before it.
     */
    private static long pollRows(ResultBatch result, long x) {
        ResultBatch.Status status;
        while ((status = result.poll()) == ResultBatch.Status.PENDING) {
            Os.pause();
        }
        Assert.assertEquals(ResultBatch.Status.READY, status);
        while (result.remaining() > 0) {
            Assert.assertEquals(++x, result.nextRow().getLong(0));
        }
        return x;
    }

    /**
     * Prints the batch rows of {@code sql} into {@code rows} under query memory limit {@code limit} while {@code ff} holds
     * the only read worker during each poll, which then returns with saved state for the reads it started; returns the
     * failure that ended the query, or null when it read every row, once the reads in flight as the query ended freed
     * their windows.
     */
    private static @Nullable CairoException pollRowsWhileReadsWait(String sql, WorkerHold ff, long limit, StringSink rows) throws Exception {
        final ReleasedWindows released = new ReleasedWindows(engine);
        try {
            rows.clear();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                CursorPrinter.println(factory.getMetadata(), rows);
                while (true) {
                    ff.hold(engine.getFileReadPool());
                    final ResultBatch.Status status;
                    try {
                        status = result.poll();
                    } finally {
                        ff.release();
                        ff.awaitReleased();
                    }
                    switch (status) {
                        case END -> {
                            return null;
                        }
                        case FAILED -> {
                            if (result.getFailure() instanceof CairoException e) {
                                return e;
                            }
                            throw result.getFailure();
                        }
                        case READY -> {
                            while (result.remaining() > 0) {
                                CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                            }
                        }
                        default -> {
                            // the reads the poll started complete once the worker is free
                        }
                    }
                }
            } catch (CairoException e) {
                return e;
            } finally {
                TaskWait.enter(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        } finally {
            try {
                released.awaitSettled();
            } finally {
                released.close();
            }
        }
    }

    /**
     * Polls {@code result} until the read that {@code entered} counts down for is held: the polls before it may return
     * pending for the open of the files of the partition, which a thread of the read pool runs before the read.
     */
    private static void pollUntilEntered(ResultBatch result, CountDownLatch entered) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        do {
            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
        } while (!entered.await(1, TimeUnit.MILLISECONDS) && System.nanoTime() < deadline);
        Assert.assertEquals(0, entered.getCount());
    }

    /**
     * Prints the batch result of {@code sql} on {@code context} into {@code rows}, polled under a task-wait sink of the
     * consumer that arms each wait a poll returns pending with and requires it to fire, as a protocol consumer resumes on
     * it: a wait for the WAL runs {@code onWalWait}, and any other, a wait for a read, ends the hold of {@code ff}.
     * Returns the waits in the order the polls returned them, {@link #WAL_WAIT} and {@link #READ_WAIT}. A guard ends a
     * wait in place, which a poll never returns from, by applying the WAL and ending the hold, and fails the query.
     */
    private static IntList pollWaits(SqlExecutionContext context, String sql, HeldReads ff, StringSink rows, TestUtils.LeakProneCode onWalWait) throws Exception {
        final IntList waits = new IntList();
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        final AtomicBoolean isInPlace = new AtomicBoolean();
        final CountDownLatch done = new CountDownLatch(1);
        final Thread guard = new Thread(() -> {
            try {
                if (!done.await(60, TimeUnit.SECONDS)) {
                    isInPlace.set(true);
                    ff.release();
                    drainWalQueue();
                }
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            } finally {
                Path.clearThreadLocals();
            }
        });
        guard.start();
        final QueryEngine queryEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    final TaskWait wait = registered.getAndSet(null);
                    Assert.assertNotNull(sql, wait);
                    final CountDownLatch fired = new CountDownLatch(1);
                    wait.arm(fired::countDown);
                    if (wait instanceof TaskWalWait) {
                        waits.add(WAL_WAIT);
                        onWalWait.run();
                    } else {
                        waits.add(READ_WAIT);
                        ff.release();
                    }
                    Assert.assertTrue(sql + " wait did not fire", fired.await(60, TimeUnit.SECONDS));
                    continue;
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
        } finally {
            done.countDown();
            guard.join();
            ff.release();
            context.setQueryEngine(queryEngine);
        }
        Assert.assertFalse(sql + " waited in place", isInPlace.get());
        return waits;
    }

    /**
     * Prints into {@code rows} the rows of {@code result} the consumer has yet to read: those of the batch it polled
     * last, then those of the batches it polls until the end.
     */
    private static void printRows(ResultBatch result, RecordMetadata metadata, StringSink rows) {
        while (true) {
            while (result.remaining() > 0) {
                CursorPrinter.println(result.nextRow(), metadata, rows);
            }
            final ResultBatch.Status status = result.poll();
            if (status == ResultBatch.Status.END) {
                return;
            }
            if (status == ResultBatch.Status.FAILED) {
                throw result.getFailure();
            }
            if (status == ResultBatch.Status.PENDING) {
                Os.pause();
            }
        }
    }

    /**
     * Runs {@code sql} on the batch engine, asserts that it matches the mapped scan, and returns the evidence of its
     * execution.
     */
    private static PlanAnalysis readEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink expected = new StringSink();
        printMapped(compiler, context, sql, expected);
        return readEvidence(compiler, context, sql, expected);
    }

    /**
     * Runs {@code sql} on the batch engine, asserts that it returns {@code expected}, and returns the evidence of its
     * execution.
     */
    private static PlanAnalysis readEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } catch (AssertionError e) {
            throw new AssertionError(sql, e);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Runs {@code shapes} over {@code table} as it is, again with every second of its partitions converted to Parquet, and
     * again with every one but the last, which a table without WAL keeps native. The files have row groups of 500 rows, in
     * pages of few values.
     */
    private static void overPartitionFormats(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String table,
                                             TestUtils.LeakProneCode shapes) throws Exception {
        shapes.run();
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 500);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024);
        final StringSink names = new StringSink();
        TestUtils.printSql(compiler, context, "SELECT name FROM table_partitions('" + table + "')", names);
        // the names follow a header
        final String[] partitions = names.toString().split("\n");
        Assert.assertTrue("partitions: " + names, partitions.length > 2);
        for (int step = 2; step > 0; step--) {
            final StringSink converted = new StringSink();
            for (int i = 1; i < partitions.length - 1; i += step) {
                converted.put(i > 1 ? ", '" : "'").put(partitions[i]).put('\'');
            }
            engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST " + converted, context);
            shapes.run();
        }
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                newPool(),
                (engine, compiler, context) -> withQueryEngine(QueryEngine.BATCH, context, () -> runnable.run(engine, compiler, context)),
                configuration,
                LOG
        ));
    }

    /**
     * The alignment of the reads of the scan: a block past the page cache, a long through it.
     */
    private long alignment() {
        return isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
    }

    /**
     * Fails a read of the second window of a morsel, which carried the block at row 2_049 from the first, and asserts
     * that the query fails with {@code message}, and that the table then reads.
     */
    private void assertCarriedFailureThenRecovery(FilesFacade ff, String message) throws Exception {
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE failing (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO failing SELECT (x * 1_000_000)::TIMESTAMP, x::INT, rpad(x::VARCHAR, 20, '.') FROM long_sequence(5_000)", context);
            // a page frame that holds the rows of the interval whole, rather than a quarter of them for each of the 4
            // workers: one morsel, which a driver reads in windows of rows [1, 2_049) and [2_049, 5_000)
            context.changePageFrameSizes(5_000, 1_000_000);
            final String sql = "SELECT sum(a), max(v) FROM failing WHERE ts > '1970-01-01T00:00:01'";
            try {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, context, sql, new StringSink());
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read column file [table=failing, " + message);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                assertMatchesMappedAndExpected(compiler, context, sql, "sum\tmax\n12502499\t999.................\n");
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    /**
     * Asserts that {@code sql} reads windows of the VARCHAR table of {@link #testWindowsCarryBoundaryBlocks} between
     * consecutive {@code bounds}, which carry {@code carriedBlocks} blocks.
     */
    private void assertCarriedReads(SqlCompiler compiler, String sql, int carriedBlocks, long... bounds) throws Exception {
        final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, sql);
        new FileRanges()
                .add(Long.BYTES, 0, bounds)
                .add(Integer.BYTES, 0, bounds)
                .add(Long.BYTES, 0, bounds)
                .add(16, 0, bounds)
                .add(20, 0, bounds)
                .add(Long.BYTES, Long.BYTES, bounds)
                .add(Integer.BYTES + 3 * Character.BYTES, 0, bounds)
                .assertReads(evidence, bounds.length - 1, carriedBlocks);
    }

    /**
     * Asserts that {@code sql} over a table of two days, whose first is Parquet when {@code ff} holds a read of its file, lets
     * go of everything when it closes or is cancelled while the read is in flight.
     */
    private void assertCloseOrCancelWhileReadIsInFlight(HeldRead ff, String sql) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            // two days of rows
            engine.execute("CREATE TABLE waited AS (SELECT x * 7_919 % 10_007 r, x, rpad(x::VARCHAR, 300, 'v')::VARCHAR v, (x * 17_000_000)::TIMESTAMP ts"
                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            if (ff.file.endsWith(".parquet")) {
                engine.execute("ALTER TABLE waited CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 4).with(context.getSecurityContext(), null, null, -1, breaker)) {
                for (boolean isCancelled : new boolean[]{false, true}) {
                    ff.hold();
                    final QueryEngine previousEngine = cancellable.getQueryEngine();
                    cancellable.setQueryEngine(QueryEngine.BATCH);
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                    });
                    final ReleasedWindows released = new ReleasedWindows(engine);
                    try (RecordCursorFactory factory = compiler.compile(sql, cancellable).getRecordCursorFactory()) {
                        final RecordCursor cursor = factory.getCursor(cancellable);
                        final MemoryTracker tracker = cancellable.getMemoryTracker();
                        try {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            // the reads that the facade does not hold may complete first
                            while (!ff.isEntered()) {
                                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            }
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            if (isCancelled) {
                                // the cancellation wakes the driver that waits for the read, and the query fails with it
                                breaker.cancel();
                                ResultBatch.Status status;
                                do {
                                    status = result.poll();
                                } while (status == ResultBatch.Status.PENDING);
                                Assert.assertEquals(ResultBatch.Status.FAILED, status);
                                Assert.assertTrue(result.getFailure() instanceof CairoException e && e.isCancellation());
                            }
                        } catch (Throwable th) {
                            ff.release();
                            Misc.free(cursor);
                            throw th;
                        }
                        // the read still fills the window of a driver, which it frees as it completes, after the close
                        closeWhileReadIsHeld(cursor, ff, released, tracker);
                    } finally {
                        released.close();
                        ff.release();
                        TaskWait.enter(previous);
                        cancellable.setQueryEngine(previousEngine);
                        breaker.reset();
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(0, engine.getTimerShards().size());
                    assertMatchesMapped(compiler, cancellable, sql);
                }
            }
            Assert.assertFalse(ff.isGuardFired());
        }, configuration, LOG));
    }

    private void assertFailureThenRecovery(FilesFacade ff, String message) throws Exception {
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE failing (ts TIMESTAMP, a LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO failing SELECT (x * 60_000_000)::TIMESTAMP, x, 'a value long enough for the data file ' || x "
                    + "FROM long_sequence(1_000)", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                try {
                    TestUtils.printSql(compiler, context, "SELECT sum(a), max(v) FROM failing", new StringSink());
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), message);
                }
                final StringSink sink = new StringSink();
                TestUtils.printSql(compiler, context, "SELECT sum(a), max(v) FROM failing", sink);
                TestUtils.assertEquals("sum\tmax\n500500\ta value long enough for the data file 999\n", sink);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    /**
     * Asserts the windows of one driver's scan of the {@code rows} rows of fixed-size columns of {@code widths} bytes,
     * the 16 MiB window budget of a driver without a limit aside: the scan needed every byte of each column once, no
     * window but the last held less than a batch, none took more than half the budget, and each window read its bytes
     * from the aligned offset below them to the aligned offset above them, less the blocks it copied from the window
     * before it.
     */
    private void assertFixedWidthWindows(PlanAnalysis evidence, long rows, int... widths) {
        long rowBytes = 0;
        for (int width : widths) {
            rowBytes += width;
        }
        final long neededBytes = rows * rowBytes;
        Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
        Assert.assertEquals(neededBytes, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
        final long windows = evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
        Assert.assertTrue("windows " + windows, windows >= (neededBytes + (8L << 20) - 1) / (8L << 20));
        Assert.assertTrue("windows " + windows, windows <= (rows + 2_047) / 2_048);
        final long edgeBytes = windows * widths.length * alignment();
        Assert.assertTrue("read " + evidence.getMetric(PlanAnalysis.Metric.READ_BYTES), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) >= neededBytes - edgeBytes);
        Assert.assertTrue("read " + evidence.getMetric(PlanAnalysis.Metric.READ_BYTES), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) <= neededBytes + 2 * edgeBytes);
    }

    /**
     * Asserts that the query of table {@code failing} whose filter keeps row 400 fails with {@code message} as it reads
     * the other columns of the row, and that the table then reads.
     */
    private void assertLateFailureThenRecovery(FilesFacade ff, String message) throws Exception {
        assertMemoryLeak(ff, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE failing (ts TIMESTAMP, k INT, l LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
            // values of 20 bytes, which the data file holds: row r takes [r * 20, (r + 1) * 20) of it
            engine.execute("INSERT INTO failing SELECT (x * 60_000_000)::TIMESTAMP, x::INT, x, rpad(x::VARCHAR, 20, '.') FROM long_sequence(1_000)", context);
            final String sql = "SELECT k, l, v FROM failing WHERE k = 401";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                try {
                    TestUtils.printSql(compiler, context, sql, new StringSink());
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), message);
                }
                final StringSink sink = new StringSink();
                TestUtils.printSql(compiler, context, sql, sink);
                TestUtils.assertEquals("k\tl\tv\n401\t401\t401.................\n", sink);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            engine.execute("DROP TABLE failing", context);
        }, configuration, LOG));
    }

    /**
     * Asserts the windows and reads of {@code SELECT k, l, u, left(v, 8) FROM t WHERE predicate} over the table of
     * {@link #testLateReadCountersMatchTheirModel}: the windows of the scan, those of them that read k alone, and the
     * payload windows that read l, u and v of the rows the filter kept of those; the bytes of k the batches of sparse
     * windows copied; the scan needs k of every row and {@code payloadBytes} of the others, and its reads ask for k of
     * every row and {@code payloadReadBytes} of the others.
     */
    private void assertReadCounters(SqlCompiler compiler, String predicate, long windows, long lateWindows, long payloadWindows, long copiedBytes,
                                    long payloadBytes, long payloadReadBytes) throws Exception {
        final PlanAnalysis evidence = readEvidence(compiler, sqlExecutionContext, "SELECT k, l, u, left(v, 8) FROM t WHERE " + predicate);
        Assert.assertEquals(predicate, 1, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
        Assert.assertEquals(predicate, windows, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
        Assert.assertEquals(predicate, lateWindows, evidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
        Assert.assertEquals(predicate, payloadWindows, evidence.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS));
        Assert.assertEquals(predicate, copiedBytes, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
        Assert.assertEquals(predicate, 102_400L * Integer.BYTES + payloadBytes, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
        Assert.assertEquals(predicate, 102_400L * Integer.BYTES + payloadReadBytes, evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
    }

    /**
     * The bytes the payload windows of the table of {@link #testLateReadCountersMatchTheirModel} read of l, u and v, see
     * {@link #lateReadBytes(long, long, long, long, long)}.
     */
    private long lateReadBytes(long first, long stride, long count, long windows) {
        long bytes = 0;
        for (long width : PAYLOAD_WIDTHS) {
            bytes += lateReadBytes(first, stride, count, width, windows);
        }
        return bytes;
    }

    /**
     * The bytes the payload windows read of a file whose row r takes bytes {@code [r * width, (r + 1) * width)}, for
     * {@code count} rows {@code stride} rows apart from row {@code first} on, which {@code windows} windows serve: a
     * window reads the ranges of its rows that lie at most 16 KiB apart in one read of the aligned blocks around them,
     * and the others apart. Every window holds a row, every block of a file holds one when its rows lie at most 16 KiB
     * apart, and the windows start and end on blocks.
     */
    private long lateReadBytes(long first, long stride, long count, long width, long windows) {
        if (count == 0) {
            return 0;
        }
        final long last = first + (count - 1) * stride;
        final long alignment = alignment();
        if ((stride - 1) * width > 16_384) {
            long bytes = 0;
            for (long row = first; row <= last; row += stride) {
                bytes += (((row + 1) * width + alignment - 1) / alignment - row * width / alignment) * alignment;
            }
            return bytes;
        }
        if (isDirect) {
            return (((last + 1) * width + alignment - 1) / alignment - first * width / alignment) * alignment;
        }
        // a window reads from its first row to its last: the rows between those of two windows go unread
        return ((last - first + 1) - (windows - 1) * (stride - 1)) * width;
    }

    /**
     * The payload windows, and the bytes their reads ask for, of the rows of the table of
     * {@link #testLateReadCountersMatchTheirModel} that a filter keeps of a window, every other row from {@code first}
     * to {@code last}, of which a row takes {@code widths} bytes of the payload files: each payload window holds the
     * most of the rows left, from the first in the order of the scan, whose reads fit {@code budget}, see
     * {@link #spanReadBytes}, in whole batches when more than a batch of them fits but not every row left, and at
     * least one.
     */
    private long[] payloadReads(long first, long last, long budget, boolean isBackward, long[] widths) {
        long windows = 0;
        long bytes = 0;
        for (long lo = first, hi = last; lo <= hi; windows++) {
            if (isBackward) {
                long windowLo = hi;
                while (windowLo - 2 >= lo && spanReadBytes(windowLo - 2, hi + 1, widths) <= budget) {
                    windowLo -= 2;
                }
                if (windowLo - 2 >= lo) {
                    windowLo = hi - 2 * (wholeBatches((hi - windowLo) / 2 + 1) - 1);
                }
                bytes += spanReadBytes(windowLo, hi + 1, widths);
                hi = windowLo - 2;
            } else {
                long windowHi = lo;
                while (windowHi + 2 <= hi && spanReadBytes(lo, windowHi + 3, widths) <= budget) {
                    windowHi += 2;
                }
                if (windowHi + 2 <= hi) {
                    windowHi = lo + 2 * (wholeBatches((windowHi - lo) / 2 + 1) - 1);
                }
                bytes += spanReadBytes(lo, windowHi + 1, widths);
                lo = windowHi + 2;
            }
        }
        return new long[]{windows, bytes};
    }

    /**
     * The rows of a payload window of {@code rows} rows that fit its budget, when rows are left after them: whole
     * batches of them when they make more than a batch.
     */
    private static long wholeBatches(long rows) {
        return rows > BatchRuntime.BATCH_ROW_COUNT ? rows / BatchRuntime.BATCH_ROW_COUNT * BatchRuntime.BATCH_ROW_COUNT : rows;
    }

    /**
     * The rows a cursor of {@code factory} returns, and the error that ends them, if any.
     */
    private String rowsBeforeError(RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        final RecordMetadata metadata = factory.getMetadata();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), metadata, sink);
            }
        } catch (Throwable th) {
            sink.put("error: ").put(th instanceof FlyweightMessageContainer e ? e.getFlyweightMessage() : th.toString()).put('\n');
        }
        return sink.toString();
    }

    /**
     * The bytes that one read of the aligned blocks around rows {@code [lo, hi)} of each payload file of the table of
     * {@link #testLateReadCountersMatchTheirModel} asks for, of which a row takes {@code widths} bytes.
     */
    private long spanReadBytes(long lo, long hi, long[] widths) {
        final long alignment = alignment();
        long bytes = 0;
        for (long width : widths) {
            bytes += ((hi * width + alignment - 1) / alignment - lo * width / alignment) * alignment;
        }
        return bytes;
    }

    /**
     * Adds the files of the table of {@link #testWindowsCarryBoundaryBlocksOfColumnTop} but the new column, read in
     * windows between consecutive {@code bounds}, to {@code ranges}.
     */
    private FileRanges varcharRanges(FileRanges ranges, long... bounds) {
        return ranges
                .add(Long.BYTES, 0, bounds)
                .add(Integer.BYTES, 0, bounds)
                .add(16, 0, bounds)
                .add(20, 0, bounds);
    }

    /**
     * A files facade that counts the reads of the column files of table {@code t} that the explicit reads open, past
     * the page cache or through it, and those whose file offset, length or buffer address is not a multiple of
     * {@link #alignment()}, which a descriptor opened past the page cache refuses.
     */
    private final class AlignedReads extends TestFilesFacadeImpl {
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final AtomicReference<String> misaligned = new AtomicReference<>();
        private final AtomicInteger misalignedReads = new AtomicInteger();
        private final AtomicInteger reads = new AtomicInteger();

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            return isDirect ? fd : track(fd, name);
        }

        @Override
        public long openRODirect(LPSZ name) {
            return track(super.openRODirect(name), name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return track(super.openRONoCache(name), name);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (fds.contains(fd)) {
                reads.incrementAndGet();
                if (((offset | size | buf) & (alignment() - 1)) != 0) {
                    misalignedReads.incrementAndGet();
                    misaligned.compareAndSet(null, "offset=" + offset + ", size=" + size + ", address=" + buf);
                }
            }
            return super.read(fd, buf, size, offset);
        }

        private long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, Files.SEPARATOR + "t~")
                    && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i") || Utf8s.endsWithAscii(name, ".parquet"))) {
                fds.add(fd);
            }
            return fd;
        }
    }

    /**
     * A files facade that watches the column files a test opens, see {@link #track}: those the explicit reads open,
     * through the page cache outside the descriptor cache or past the page cache, and those the table readers open.
     */
    private abstract static class ColumnOpens extends TestFilesFacadeImpl {
        @Override
        public long openRO(LPSZ name) {
            return track(super.openRO(name), name);
        }

        @Override
        public long openRODirect(LPSZ name) {
            return track(super.openRODirect(name), name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return track(super.openRONoCache(name), name);
        }

        /**
         * Watches {@code fd}, which file {@code name} opened as, and returns it.
         */
        abstract long track(long fd, LPSZ name);
    }

    private final class FileRanges {
        private long alignedBytes;
        private long neededBytes;

        /**
         * Adds a file whose row r starts at byte {@code r * width}, read by windows of the rows between consecutive
         * {@code bounds}, in the order of the scan: a window of rows [lo, hi) needs its bytes up to
         * {@code hi * width + extra}.
         */
        FileRanges add(long width, long extra, long... bounds) {
            for (int i = 1; i < bounds.length; i++) {
                addBytes(Math.min(bounds[i - 1], bounds[i]) * width, Math.max(bounds[i - 1], bounds[i]) * width + extra);
            }
            return this;
        }

        /**
         * Adds bytes [lo, hi) of a file, which one window reads.
         */
        FileRanges addBytes(long lo, long hi) {
            final long alignment = alignment();
            neededBytes += hi - lo;
            alignedBytes += (hi + alignment - 1) / alignment * alignment - lo / alignment * alignment;
            return this;
        }

        /**
         * Asserts that the scan needed the bytes of the files, and read them but for the blocks that windows copied from
         * the windows before them.
         */
        void assertReads(PlanAnalysis evidence) {
            Assert.assertEquals(neededBytes, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
            Assert.assertEquals(alignedBytes, evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
        }

        /**
         * Asserts that one driver read {@code windows} windows that needed the bytes of the files, and read them but
         * for {@code carriedBlocks} blocks, which windows copied from the windows before them.
         */
        void assertReads(PlanAnalysis evidence, long windows, long carriedBlocks) {
            Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
            Assert.assertEquals(windows, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
            Assert.assertEquals(neededBytes, evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES));
            Assert.assertEquals(alignedBytes - carriedBlocks * alignment(), evidence.getMetric(PlanAnalysis.Metric.READ_BYTES));
        }
    }

    /**
     * A files facade that holds two reads of column {@code x} of table {@code ahead}, once {@link #hold()} armed it,
     * until {@link #release()}: the first read of the file of its first day, and the first read of the file of its
     * second day past its start, that of a window after the first. A guard releases them after 60 seconds and records
     * it, so a test whose release never comes fails rather than hangs.
     */
    private static final class DayHolds extends ColumnOpens {
        private final Set<Long> firstDayFds = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean isFirstDayHolding = new AtomicBoolean();
        private final AtomicBoolean isGuardFired = new AtomicBoolean();
        private final AtomicBoolean isSecondDayHolding = new AtomicBoolean();
        private final Set<Long> secondDayFds = ConcurrentHashMap.newKeySet();
        // the file of the second day whose first read at secondDayMinOffset or past it the facade holds
        private final String secondDayFile;
        private final long secondDayMinOffset;
        private volatile CountDownLatch entered = new CountDownLatch(2);
        private volatile CountDownLatch release = new CountDownLatch(1);
        // the offset and size of the read of the second day that the facade held
        private volatile long secondDayOffset;
        private volatile long secondDaySize;

        private DayHolds() {
            this("x.d", 1);
        }

        private DayHolds(String secondDayFile, long secondDayMinOffset) {
            this.secondDayFile = secondDayFile;
            this.secondDayMinOffset = secondDayMinOffset;
        }

        @Override
        public boolean close(long fd) {
            firstDayFds.remove(fd);
            secondDayFds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            final boolean isSecondDay = secondDayFds.contains(fd) && offset >= secondDayMinOffset && isSecondDayHolding.compareAndSet(true, false);
            if (isSecondDay) {
                secondDayOffset = offset;
                secondDaySize = size;
            }
            if (isSecondDay || firstDayFds.contains(fd) && isFirstDayHolding.compareAndSet(true, false)) {
                entered.countDown();
                try {
                    if (!release.await(60, TimeUnit.SECONDS)) {
                        isGuardFired.set(true);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(fd, buf, size, offset);
        }

        private void awaitEntered() throws InterruptedException {
            Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
        }

        private void hold() {
            entered = new CountDownLatch(2);
            release = new CountDownLatch(1);
            isFirstDayHolding.set(true);
            isSecondDayHolding.set(true);
        }

        private void release() {
            release.countDown();
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, "ahead~")) {
                if (Utf8s.containsAscii(name, "1970-01-01") && Utf8s.endsWithAscii(name, "x.d")) {
                    firstDayFds.add(fd);
                } else if (Utf8s.containsAscii(name, "1970-01-02") && Utf8s.endsWithAscii(name, secondDayFile)) {
                    secondDayFds.add(fd);
                }
            }
            return fd;
        }
    }

    /**
     * A hold of {@link FileHolds}: of an open of a column file, or of the first read of one, until {@link #release()};
     * a watch holds nothing and records that the read returned.
     */
    private static final class FileHold {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final String file;
        private final AtomicBoolean isArmed = new AtomicBoolean(true);
        private final String partition;
        private final CountDownLatch release;
        private final CountDownLatch returned = new CountDownLatch(1);
        private final String table;
        // the thread that took the hold
        private volatile String threadName;

        private FileHold(String table, String partition, String file, boolean isHolding) {
            this.table = table;
            this.partition = partition;
            this.file = file;
            this.release = new CountDownLatch(isHolding ? 1 : 0);
        }

        private void awaitEntered() throws InterruptedException {
            Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
        }

        private void awaitReturned() throws InterruptedException {
            Assert.assertTrue(returned.await(60, TimeUnit.SECONDS));
        }

        /**
         * Holds this thread until the release, or for 60 seconds, which {@code isGuardFired} records.
         */
        private void hold(AtomicBoolean isGuardFired) {
            threadName = Thread.currentThread().getName();
            entered.countDown();
            try {
                if (!release.await(60, TimeUnit.SECONDS)) {
                    isGuardFired.set(true);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private boolean isHeld() {
            return entered.getCount() == 0 && release.getCount() > 0;
        }

        private boolean matches(LPSZ name) {
            return Utf8s.containsAscii(name, table) && Utf8s.containsAscii(name, partition) && Utf8s.endsWithAscii(name, Files.SEPARATOR + file);
        }

        private void release() {
            release.countDown();
        }

        /**
         * Whether this thread takes the hold, which a thread takes once.
         */
        private boolean take() {
            return isArmed.compareAndSet(true, false);
        }
    }

    /**
     * A files facade that holds, once each, an explicit open of a column file of table {@code table} whose path holds
     * {@code partition} and ends with {@code file}, see {@link #holdOpen} and {@link #watchOpen}, or the first read of
     * one, see {@link #holdRead} and {@link #watchRead}, until the test releases the hold. A guard releases a hold after 60 seconds
     * and records it, so a test whose release never comes fails rather than hangs.
     */
    private static final class FileHolds extends ColumnOpens {
        // the watch of the close of each file that a close watch matched as it opened
        private final Map<Long, FileHold> closeFds = new ConcurrentHashMap<>();
        private final ConcurrentLinkedQueue<FileHold> closes = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean isGuardFired = new AtomicBoolean();
        private final ConcurrentLinkedQueue<FileHold> opens = new ConcurrentLinkedQueue<>();
        // the hold of the first read of each file that a read hold matched as it opened
        private final Map<Long, FileHold> readFds = new ConcurrentHashMap<>();
        private final ConcurrentLinkedQueue<FileHold> reads = new ConcurrentLinkedQueue<>();

        @Override
        public boolean close(long fd) {
            readFds.remove(fd);
            final FileHold watch = closeFds.remove(fd);
            final boolean isClosed = super.close(fd);
            if (watch != null) {
                watch.returned.countDown();
            }
            return isClosed;
        }

        @Override
        public long openRODirect(LPSZ name) {
            holdOpen(name);
            return super.openRODirect(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            holdOpen(name);
            return super.openRONoCache(name);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            final FileHold hold = readFds.get(fd);
            if (hold == null || !hold.take()) {
                return super.read(fd, buf, size, offset);
            }
            hold.hold(isGuardFired);
            final long bytes = super.read(fd, buf, size, offset);
            hold.returned.countDown();
            return bytes;
        }

        private FileHold holdOpen(String table, String partition, String file) {
            final FileHold hold = new FileHold(table, partition, file, true);
            opens.add(hold);
            return hold;
        }

        private void holdOpen(LPSZ name) {
            for (FileHold hold : opens) {
                if (hold.matches(name) && hold.take()) {
                    hold.hold(isGuardFired);
                    return;
                }
            }
        }

        private FileHold holdRead(String table, String partition, String file) {
            final FileHold hold = new FileHold(table, partition, file, true);
            reads.add(hold);
            return hold;
        }

        private boolean isGuardFired() {
            return isGuardFired.get();
        }

        private void releaseAll() {
            for (FileHold hold : opens) {
                hold.release();
            }
            for (FileHold hold : reads) {
                hold.release();
            }
            for (FileHold hold : readFds.values()) {
                hold.release();
            }
        }

        /**
         * Watches the first close of a file that matches, which counts down {@link FileHold#returned}.
         */
        private FileHold watchClose(String table, String partition, String file) {
            final FileHold hold = new FileHold(table, partition, file, false);
            closes.add(hold);
            return hold;
        }

        private FileHold watchOpen(String table, String partition, String file) {
            final FileHold hold = new FileHold(table, partition, file, false);
            opens.add(hold);
            return hold;
        }

        private FileHold watchRead(String table, String partition, String file) {
            final FileHold hold = new FileHold(table, partition, file, false);
            reads.add(hold);
            return hold;
        }

        @Override
        long track(long fd, LPSZ name) {
            for (FileHold hold : reads) {
                if (hold.matches(name)) {
                    readFds.put(fd, hold);
                }
            }
            for (FileHold hold : closes) {
                if (hold.matches(name) && hold.take()) {
                    closeFds.put(fd, hold);
                }
            }
            return fd;
        }
    }

    /**
     * A files facade that holds the first read of a column file whose path contains {@code table} and ends with
     * {@code file}, at an offset from {@code minOffset} to {@code maxOffset}, once {@link #hold()} armed it, until
     * {@link #release()}; the held
     * read fails when {@link #hold(boolean)} armed it to. Once {@link #holdFirstReadBelow()} armed it, it also holds the
     * first read of such a file below {@code minOffset} until {@link #releaseFirstReadBelow()} or {@link #release()}. A
     * guard releases a read after 60 seconds and records it, so a test whose release never comes fails rather than
     * hangs. The close of such a file reports a failure, though it closes the file, while {@link #failCloses} has it.
     */
    private static final class HeldRead extends ColumnOpens {
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final String file;
        private final AtomicBoolean isGatingFirstRead = new AtomicBoolean();
        private final AtomicBoolean isGuardFired = new AtomicBoolean();
        private final AtomicBoolean isHolding = new AtomicBoolean();
        private final long maxOffset;
        private final long minOffset;
        private final String table;
        private volatile CountDownLatch entered = new CountDownLatch(1);
        // the first read below minOffset counts this down as the facade holds it, see holdFirstReadBelow
        private volatile CountDownLatch firstReadEntered = new CountDownLatch(1);
        private volatile CountDownLatch firstReadRelease = new CountDownLatch(0);
        // the offset and size of the read the facade held last
        private volatile long heldOffset;
        private volatile long heldSize;
        private volatile boolean isFailing;
        private volatile boolean isFailingCloses;
        private volatile CountDownLatch release = new CountDownLatch(1);

        private HeldRead(String table, String file) {
            this(table, file, 0);
        }

        private HeldRead(String table, String file, long minOffset) {
            this(table, file, minOffset, Long.MAX_VALUE);
        }

        private HeldRead(String table, String file, long minOffset, long maxOffset) {
            this.table = table;
            this.file = file;
            this.minOffset = minOffset;
            this.maxOffset = maxOffset;
        }

        @Override
        public boolean close(long fd) {
            final boolean isTracked = fds.remove(fd);
            return super.close(fd) && !(isTracked && isFailingCloses);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (fds.contains(fd) && offset < minOffset && isGatingFirstRead.compareAndSet(true, false)) {
                firstReadEntered.countDown();
                awaitGuarded(firstReadRelease);
            }
            if (fds.contains(fd) && offset >= minOffset && offset <= maxOffset && isHolding.compareAndSet(true, false)) {
                heldOffset = offset;
                heldSize = size;
                entered.countDown();
                awaitGuarded(release);
                if (isFailing) {
                    return -1;
                }
            }
            return super.read(fd, buf, size, offset);
        }

        private void awaitEntered() throws InterruptedException {
            Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
        }

        private void awaitGuarded(CountDownLatch latch) {
            try {
                if (!latch.await(60, TimeUnit.SECONDS)) {
                    isGuardFired.set(true);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void failCloses(boolean isFailingCloses) {
            this.isFailingCloses = isFailingCloses;
        }

        private boolean isGuardFired() {
            return isGuardFired.get();
        }

        private void hold() {
            hold(false);
        }

        private void hold(boolean isFailing) {
            this.isFailing = isFailing;
            entered = new CountDownLatch(1);
            release = new CountDownLatch(1);
            isHolding.set(true);
        }

        /**
         * Holds the first read of the file below {@code minOffset} after the call, until {@link #releaseFirstReadBelow()}
         * or {@link #release()}, so that a test orders that read after an event of its own.
         */
        private void holdFirstReadBelow() {
            firstReadEntered = new CountDownLatch(1);
            firstReadRelease = new CountDownLatch(1);
            isGatingFirstRead.set(true);
        }

        /**
         * Whether the facade holds the read that {@link #holdFirstReadBelow()} armed it to hold.
         */
        private boolean isEntered() {
            return entered.getCount() == 0;
        }

        private boolean isFirstReadBelowHeld() {
            return firstReadEntered.getCount() == 0 && firstReadRelease.getCount() > 0;
        }

        private void release() {
            firstReadRelease.countDown();
            release.countDown();
        }

        private void releaseFirstReadBelow() {
            firstReadRelease.countDown();
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, table) && Utf8s.endsWithAscii(name, file)) {
                fds.add(fd);
            }
            return fd;
        }
    }

    /**
     * A files facade that holds every read the read pool runs of a column file whose path contains {@code table} and
     * ends with {@code file} from {@link #hold()} until {@link #release()}; a thread that reads in place reads on. A guard
     * releases the reads after 60 seconds and records it, so a test whose release never comes fails rather than hangs.
     */
    private static final class HeldReads extends ColumnOpens {
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final String file;
        private final AtomicBoolean isGuardFired = new AtomicBoolean();
        private final String table;
        private volatile CountDownLatch entered = new CountDownLatch(1);
        private volatile CountDownLatch release = new CountDownLatch(0);

        private HeldReads(String table, String file) {
            this.table = table;
            this.file = file;
        }

        @Override
        public boolean close(long fd) {
            fds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            final CountDownLatch held = release;
            // the reads the pool runs, which the scan waits for with saved state, and not those a thread runs in place
            if (fds.contains(fd) && held.getCount() > 0 && Thread.currentThread().getName().startsWith(FileReadPool.WORKER_NAME_PREFIX)) {
                entered.countDown();
                try {
                    if (!held.await(60, TimeUnit.SECONDS)) {
                        isGuardFired.set(true);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(fd, buf, size, offset);
        }

        private void awaitEntered() throws InterruptedException {
            Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
        }

        private void hold() {
            entered = new CountDownLatch(1);
            release = new CountDownLatch(1);
        }

        private void release() {
            release.countDown();
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, table) && Utf8s.endsWithAscii(name, file)) {
                fds.add(fd);
            }
            return fd;
        }
    }

    /**
     * A files facade that records the reads of the files of the Parquet partitions of a table.
     */
    private static final class ParquetReads extends ColumnOpens {
        // the end of the last bytes of each file that a read has ever returned
        private final Map<String, Long> ends = new ConcurrentHashMap<>();
        private final Map<Long, String> fileOfFd = new ConcurrentHashMap<>();
        // the ranges read of each file, two numbers each
        private final Map<String, ConcurrentLinkedQueue<long[]>> reads = new ConcurrentHashMap<>();
        private final String table;

        private ParquetReads(String table) {
            this.table = table;
        }

        @Override
        public boolean close(long fd) {
            fileOfFd.remove(fd);
            return super.close(fd);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            final String file = fileOfFd.get(fd);
            final long bytes = super.read(fd, buf, size, offset);
            if (file != null) {
                reads.computeIfAbsent(file, ignore -> new ConcurrentLinkedQueue<>()).add(new long[]{offset, offset + bytes});
                ends.merge(file, offset + bytes, Math::max);
            }
            return bytes;
        }

        /**
         * Asserts that no byte of a file was read twice since {@link #reset()}, and returns the bytes read. Direct IO reads
         * whole blocks, so chunks that meet within one both read it when different readers read them: two drivers their row
         * groups, or a scan and the read-back of the columns it left. A file of four row groups has at most three such
         * blocks of the first kind and, where one column a scan reads lies before one it leaves, four of the second. With
         * {@code isReadBack} a read of the one may also span what the other reads between two of its own ranges, where that
         * takes at most a tenth of it, see {@link io.questdb.cairo.read.ExtentPlan}: another read costs more. The blocks at
         * the ends of the other read come on top.
         */
        private long assertReadOnce(String message, boolean isDirect, boolean isReadBack) {
            long bytes = 0;
            for (Map.Entry<String, ConcurrentLinkedQueue<long[]>> entry : reads.entrySet()) {
                final long[][] ranges = entry.getValue().toArray(new long[0][]);
                Arrays.sort(ranges, (a, b) -> Long.compare(a[0], b[0]));
                final long edgeBytes = isDirect ? 2 * Files.DIRECT_IO_ALIGNMENT : 0;
                int sharedBlocks = 0;
                // the read before that reaches furthest
                long[] last = {0, 0};
                for (long[] range : ranges) {
                    final long shared = Math.min(last[1], range[1]) - range[0];
                    final boolean isSpanned = isReadBack && 10 * (shared - edgeBytes) <= Math.max(last[1] - last[0], range[1] - range[0]);
                    if (shared > 0 && !isSpanned && (!isDirect || shared > Files.DIRECT_IO_ALIGNMENT || ++sharedBlocks > 7)) {
                        Assert.fail(message + ": read " + Arrays.toString(last) + " and " + Arrays.toString(range) + " of " + entry.getKey());
                    }
                    bytes += range[1] - range[0];
                    last = range[1] > last[1] ? range : last;
                }
            }
            return bytes;
        }

        /**
         * The bytes between the magic number of each file and the end of the last read of it, which lies before the footer,
         * whose length precedes the magic number at the end, or within {@code blockBytes} of it.
         */
        private long getChunkBytes(long blockBytes) throws IOException {
            long bytes = 0;
            for (Map.Entry<String, Long> entry : ends.entrySet()) {
                try (RandomAccessFile opened = new RandomAccessFile(entry.getKey(), "r")) {
                    opened.seek(opened.length() - 2 * Integer.BYTES);
                    final long footerLo = opened.length() - 2 * Integer.BYTES - Integer.reverseBytes(opened.readInt());
                    Assert.assertTrue(entry + ", footer at " + footerLo, entry.getValue() <= footerLo + blockBytes);
                }
                bytes += entry.getValue() - Integer.BYTES;
            }
            return bytes;
        }

        private void reset() {
            reads.clear();
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, table) && Utf8s.endsWithAscii(name, "data.parquet")) {
                fileOfFd.put(fd, Utf8s.stringFromUtf8Bytes(name));
            }
            return fd;
        }
    }

    /**
     * Fails or holds the opens of a file of a table by the read-back of rows kept by locator, and the reads of the
     * descriptors those opens return. The scan opens the files of a partition before it reads any of them, and opens
     * none of a column its consumer reads back, and the read-back opens the files of the located columns of a partition
     * once the scan has read rows of it, see {@code IoRetainedRows}: an open of a file of a partition whose files a read
     * read before, from the last {@link #reset()} on, is a read-back's. Counts the opens of each file of the table by
     * name, and the bytes read from each file through a scan's descriptors and through a read-back's. A search of the
     * rows of an interval reads the designated timestamp before the scan opens the partition, so the facade suits no
     * scan of intervals.
     */
    private static final class ReadBackFiles extends TestFilesFacadeImpl {
        // the partition directory of each descriptor of a file of the table
        private final ConcurrentHashMap<Long, String> dirOfFd = new ConcurrentHashMap<>();
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final String file;
        // the file name of each descriptor of a file of the table, with "#back" for a descriptor of a read-back
        private final ConcurrentHashMap<Long, String> fileOfFd = new ConcurrentHashMap<>();
        private final AtomicBoolean isOpenHeld = new AtomicBoolean();
        private final AtomicBoolean isReadHeld = new AtomicBoolean();
        private final ConcurrentHashMap<String, AtomicInteger> opens = new ConcurrentHashMap<>();
        // the partition directories whose files a read read
        private final Set<String> readDirs = ConcurrentHashMap.newKeySet();
        private final ConcurrentHashMap<String, AtomicLong> reads = new ConcurrentHashMap<>();
        private final String table;
        private volatile CountDownLatch entered = new CountDownLatch(1);
        private volatile boolean isFailed;
        private volatile boolean isGuardFired;
        private volatile boolean isOpenFailing;
        private volatile boolean isReadFailing;
        private volatile CountDownLatch release = new CountDownLatch(1);

        private ReadBackFiles(String table, String file) {
            this.table = table;
            this.file = file;
        }

        @Override
        public boolean close(long fd) {
            fds.remove(fd);
            fileOfFd.remove(fd);
            dirOfFd.remove(fd);
            return super.close(fd);
        }

        @Override
        public long openRODirect(LPSZ name) {
            final boolean isReadBack = countOpen(name);
            return record(name, isReadBack, isTracked(name, isReadBack) ? track(super.openRODirect(name)) : super.openRODirect(name));
        }

        @Override
        public long openRONoCache(LPSZ name) {
            final boolean isReadBack = countOpen(name);
            return record(name, isReadBack, isTracked(name, isReadBack) ? track(super.openRONoCache(name)) : super.openRONoCache(name));
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (fds.contains(fd)) {
                if (isReadHeld.compareAndSet(true, false)) {
                    hold();
                }
                if (isReadFailing) {
                    isFailed = true;
                    return -1;
                }
            }
            final long result = super.read(fd, buf, size, offset);
            final String key = fileOfFd.get(fd);
            if (key != null && result > 0) {
                reads.computeIfAbsent(key, k -> new AtomicLong()).addAndGet(result);
            }
            final String dir = dirOfFd.get(fd);
            if (dir != null) {
                readDirs.add(dir);
            }
            return result;
        }

        private void awaitEntered() throws InterruptedException {
            Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
        }

        /**
         * Counts the open of a file of the table, and returns whether it is a read-back's: one of a file of a partition
         * whose files a read read before.
         */
        private boolean countOpen(LPSZ name) {
            if (!Utf8s.containsAscii(name, table)) {
                return false;
            }
            final String path = Utf8s.stringFromUtf8Bytes(name);
            opens.computeIfAbsent(path, p -> new AtomicInteger()).incrementAndGet();
            return readDirs.contains(path.substring(0, path.lastIndexOf(Files.SEPARATOR)));
        }

        /**
         * Fails the next opens of the file by a read-back, with {@code isOpenFailing}, or the reads of the files they
         * open.
         */
        private void failReadBack(boolean isOpenFailing) {
            reset();
            isFailed = false;
            this.isOpenFailing = isOpenFailing;
            isReadFailing = !isOpenFailing;
        }

        private void hold() {
            entered.countDown();
            try {
                if (!release.await(60, TimeUnit.SECONDS)) {
                    isGuardFired = true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        /**
         * Holds the next open of the file by a read-back, or the first read of the file it opens.
         */
        private void holdReadBack(boolean isOpen) {
            reset();
            entered = new CountDownLatch(1);
            release = new CountDownLatch(1);
            (isOpen ? isOpenHeld : isReadHeld).set(true);
        }

        private boolean isEntered() {
            return entered.getCount() == 0;
        }

        private boolean isFailed() {
            return isFailed;
        }

        private boolean isGuardFired() {
            return isGuardFired;
        }

        /**
         * Whether a read-back's open, {@code isReadBack}, opens the file the facade fails or holds, whose open it holds
         * first when asked to.
         */
        private boolean isTracked(LPSZ name, boolean isReadBack) {
            if (!isReadBack || !Utf8s.endsWithAscii(name, file)) {
                return false;
            }
            if (isOpenHeld.compareAndSet(true, false)) {
                hold();
            }
            return true;
        }

        /**
         * The bytes read from file {@code fileName} of the table through a scan's descriptors, or a read-back's.
         */
        private long readBytes(String fileName, boolean isReadBack) {
            final AtomicLong bytes = reads.get(isReadBack ? fileName + "#back" : fileName);
            return bytes != null ? bytes.get() : 0;
        }

        /**
         * The bytes read from the files of the table through a scan's descriptors, or a read-back's.
         */
        private long readBytes(boolean isReadBack) {
            long bytes = 0;
            for (Map.Entry<String, AtomicLong> entry : reads.entrySet()) {
                if (entry.getKey().endsWith("#back") == isReadBack) {
                    bytes += entry.getValue().get();
                }
            }
            return bytes;
        }

        private long record(LPSZ name, boolean isReadBack, long fd) {
            if (fd > -1 && Utf8s.containsAscii(name, table)) {
                final String path = Utf8s.stringFromUtf8Bytes(name);
                final int separator = path.lastIndexOf(Files.SEPARATOR);
                final String fileName = path.substring(separator + 1);
                fileOfFd.put(fd, isReadBack ? fileName + "#back" : fileName);
                dirOfFd.put(fd, path.substring(0, separator));
            }
            return fd;
        }

        private int opens(String fileName) {
            int count = 0;
            for (Map.Entry<String, AtomicInteger> entry : opens.entrySet()) {
                if (entry.getKey().endsWith(Files.SEPARATOR + fileName)) {
                    count += entry.getValue().get();
                }
            }
            return count;
        }

        private void releaseHold() {
            release.countDown();
        }

        private void reset() {
            opens.clear();
            reads.clear();
            readDirs.clear();
            isOpenFailing = false;
            isReadFailing = false;
            isOpenHeld.set(false);
            isReadHeld.set(false);
            release.countDown();
        }

        private long track(long fd) {
            if (isOpenFailing) {
                isFailed = true;
                if (fd > -1) {
                    super.close(fd);
                }
                return -1;
            }
            if (fd > -1) {
                fds.add(fd);
            }
            return fd;
        }
    }

    /**
     * Holds each read of a column file of table {@code waited} past the file's first window while a query polls, until a
     * poll that waits after the query delivered its first batch grants it: the driver waits for its second window with
     * saved state.
     */
    private static final class ReadGate extends ColumnOpens {
        private final Set<Long> gatedFds = ConcurrentHashMap.newKeySet();
        // the reads the gate held and polls granted
        private final AtomicInteger grantedReads = new AtomicInteger();
        private final Semaphore grants = new Semaphore(0);
        private final AtomicBoolean isTimedOut = new AtomicBoolean();
        private volatile boolean isHolding;

        @Override
        public boolean close(long fd) {
            gatedFds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (isHolding && offset > 0 && gatedFds.contains(fd)) {
                try {
                    // a read no poll grants fails the test rather than hang it
                    if (grants.tryAcquire(60, TimeUnit.SECONDS)) {
                        grantedReads.incrementAndGet();
                    } else {
                        isTimedOut.set(true);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(fd, buf, size, offset);
        }

        /**
         * Grants a read the gate holds, unless the read it granted last has yet to take its grant.
         */
        private void grant() {
            if (grants.availablePermits() == 0 && grants.hasQueuedThreads()) {
                grants.release();
            }
        }

        private void hold() {
            grants.drainPermits();
            isHolding = true;
        }

        private void open() {
            isHolding = false;
            grants.release(grants.getQueueLength());
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, "waited~") && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"))) {
                gatedFds.add(fd);
            }
            return fd;
        }
    }

    /**
     * The bytes of the column files that the windows of a scan need, and those that reads from the aligned offset below
     * each window's bytes to the aligned offset above them ask for.
     */
    /**
     * How the scans of a query read the column files, see {@link #assertMatchesExpected(SqlCompiler, SqlExecutionContext, String, CharSequence, ScanRead)}.
     */
    private enum ScanRead {
        // the scans of the execution's segments read them explicitly
        EXPLICIT,
        // the scan of the build of a hash join reads them explicitly, in a segment the execution's evidence leaves out
        EXPLICIT_BUILD,
        // every scan maps them
        MAPPED
    }

    /**
     * Fails read {@code failedRead}, from 1, of a file of table {@code failing}, or, when {@code isShort}, returns half
     * of what it read.
     */
    private static final class ReadFailure extends ColumnOpens {
        private final int failedRead;
        private final String file;
        private final boolean isShort;
        private final AtomicInteger reads = new AtomicInteger();
        private final Set<Long> targetFds = ConcurrentHashMap.newKeySet();

        private ReadFailure(String file, int failedRead, boolean isShort) {
            this.file = file;
            this.failedRead = failedRead;
            this.isShort = isShort;
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (!targetFds.contains(fd) || reads.incrementAndGet() != failedRead) {
                return super.read(fd, buf, size, offset);
            }
            return isShort ? super.read(fd, buf, size, offset) / 2 : -1;
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, "failing~") && Utf8s.endsWithAscii(name, file)) {
                targetFds.add(fd);
            }
            return fd;
        }
    }

    /**
     * Counts the opens and searches whose owner let go of them while they ran, and those of them that completed and let
     * go of what they held, see {@link FileReadPool#setTaskReleaseObserver}.
     */
    private static final class ReleasedTasks implements FileTask.ReleaseObserver, QuietCloseable {
        private final FileReadPool pool;
        private int handOffs;
        private int settles;

        private ReleasedTasks(CairoEngine engine) {
            pool = engine.getFileReadPool();
            pool.setTaskReleaseObserver(this);
        }

        @Override
        public void close() {
            pool.setTaskReleaseObserver(null);
        }

        @Override
        public synchronized void onHandOff(FileTask task) {
            handOffs++;
        }

        @Override
        public synchronized void onSettled(FileTask task) {
            settles++;
            notifyAll();
        }

        /**
         * Waits until every task released while it ran completed; a guard fails the wait after 60 seconds, so a test
         * whose task never completes fails rather than hangs.
         */
        private synchronized void awaitSettled() throws InterruptedException {
            final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
            while (settles < handOffs) {
                final long left = deadline - System.currentTimeMillis();
                Assert.assertTrue("released tasks still run [handOffs=" + handOffs + ", settles=" + settles + ']', left > 0);
                wait(left);
            }
        }

        private synchronized int getHandOffs() {
            return handOffs;
        }

        /**
         * Whether a task released while it ran has not completed yet.
         */
        private synchronized boolean isInFlight() {
            return settles < handOffs;
        }
    }

    /**
     * Counts the windows of the queries of an engine that a release handed to their reads in flight, and those whose
     * reads then settled and freed them, see {@link FileReadPool#setReleaseObserver}, from its creation to its close.
     */
    private static final class ReleasedWindows implements FileWindow.ReleaseObserver, QuietCloseable {
        private final FileReadPool pool;
        private int handOffs;
        private int settles;

        private ReleasedWindows(CairoEngine engine) {
            pool = engine.getFileReadPool();
            pool.setReleaseObserver(this);
        }

        @Override
        public void close() {
            pool.setReleaseObserver(null);
        }

        @Override
        public synchronized void onHandOff(FileWindow window) {
            handOffs++;
        }

        @Override
        public synchronized void onSettled(FileWindow window) {
            settles++;
            notifyAll();
        }

        /**
         * Waits until the reads of every window handed to them settled; a guard fails the wait after 60 seconds, so a
         * test whose read never completes fails rather than hangs.
         */
        private synchronized void awaitSettled() throws InterruptedException {
            final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
            while (settles < handOffs) {
                final long left = deadline - System.currentTimeMillis();
                Assert.assertTrue("released windows still read [handOffs=" + handOffs + ", settles=" + settles + ']', left > 0);
                wait(left);
            }
        }

        private synchronized int getHandOffs() {
            return handOffs;
        }

        /**
         * Whether a window handed to its reads has not settled yet.
         */
        private synchronized boolean isInFlight() {
            return settles < handOffs;
        }
    }

    /**
     * The wait of a driver, which the stop signal of the driver's segment ends, as it ends the waits of the scans: its arm
     * holds the driver's thread until the consumer stops the drivers, or for 60 seconds, and it records in order when it
     * fired, when the driver armed it and when the driver released it.
     */
    private static final class StopOrderWait extends TaskWaitRegistration {
        private final CountDownLatch arming;
        private final ConcurrentLinkedQueue<String> events;
        private final FiberCancellationSignal stop;
        private final long stopGeneration;

        /**
         * Registered by the step of a driver, which runs under the stop signal of its segment.
         */
        private StopOrderWait(CountDownLatch arming, ConcurrentLinkedQueue<String> events) {
            this(SuspensionScope.getSupplementalCancellationSignal(), SuspensionScope.getSupplementalCancellationSignalGeneration(), arming, events);
        }

        private StopOrderWait(FiberCancellationSignal stop, long stopGeneration, CountDownLatch arming, ConcurrentLinkedQueue<String> events) {
            super(StopOrderWait::registerIdle, null, null, 0, null, CancellationBinding.NO_GENERATION, stop, stopGeneration);
            this.stop = Objects.requireNonNull(stop);
            this.stopGeneration = stopGeneration;
            this.arming = arming;
            this.events = events;
        }

        @Override
        public void arm(Runnable wake) {
            final CountDownLatch stopped = new CountDownLatch(1);
            try (TaskWaitRegistration stopWait = new TaskWaitRegistration(StopOrderWait::registerIdle, null, null, 0, null,
                    CancellationBinding.NO_GENERATION, stop, stopGeneration)) {
                stopWait.arm(stopped::countDown);
                arming.countDown();
                if (!stopped.await(60, TimeUnit.SECONDS)) {
                    events.add("not stopped");
                }
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            super.arm(() -> {
                events.add("fired");
                wake.run();
            });
            events.add("armed");
        }

        @Override
        public void close() {
            events.add("closed");
            super.close();
        }

        private static boolean registerIdle(FiberWaitCoordinator coordinator, long token) {
            return coordinator.armEvent(token, new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS));
        }
    }

    /**
     * A tracker of a workload other than a query, which the registration of a query keeps rather than acquiring one of
     * its own, and which cannot outlive its owner's close, as {@link MemoryTracker#tryRetain()} tells by default.
     */
    private static final class UnretainedTracker extends MemoryTracker {
        @Override
        public void close() {
            if (nativeAddress() != 0) {
                destroyNativeBlock();
            }
        }

        @Override
        public long getQueryId() {
            return 1;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.MAT_VIEW_REFRESH;
        }
    }

    /**
     * A files facade that counts the reads of column {@code x} of table {@code waited}, and that holds the worker of a
     * pool of one with a read of no file once {@link #hold} submitted it, until {@link #release()}. A guard releases the
     * read after 60 seconds and records it, so a test whose release never comes fails rather than hangs.
     */
    private static final class WorkerHold extends ColumnOpens {
        // a descriptor of no file, whose reads the facade holds
        private static final long HELD_FD = Long.MAX_VALUE;
        private final AtomicInteger columnReads = new AtomicInteger();
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final FileRead held = new FileRead();
        private volatile CountDownLatch counted = new CountDownLatch(0);
        private final AtomicBoolean isGuardFired = new AtomicBoolean();
        private volatile CountDownLatch entered;
        private volatile CountDownLatch release = new CountDownLatch(0);
        private volatile CountDownLatch released;
        // the offset of the read of the column that counted second since countColumnReads
        private volatile long secondReadOffset;

        @Override
        public boolean close(long fd) {
            fds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (fd == HELD_FD) {
                entered.countDown();
                try {
                    if (!release.await(60, TimeUnit.SECONDS)) {
                        isGuardFired.set(true);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return size;
            }
            final long result = super.read(fd, buf, size, offset);
            if (fds.contains(fd)) {
                if (columnReads.incrementAndGet() == 2) {
                    secondReadOffset = offset;
                }
                counted.countDown();
            }
            return result;
        }

        /**
         * Waits until the reads of the column since {@link #countColumnReads} returned {@code reads} times.
         */
        private void awaitColumnReads(int reads) throws InterruptedException {
            Assert.assertTrue(counted.await(60, TimeUnit.SECONDS));
            Assert.assertEquals(reads, columnReads.get());
        }

        private void awaitReleased() throws InterruptedException {
            Assert.assertTrue(released.await(60, TimeUnit.SECONDS));
        }

        /**
         * Submits the read of no file to {@code pool} and waits until its worker holds it.
         */
        private void hold(FileReadPool pool) throws InterruptedException {
            entered = new CountDownLatch(1);
            release = new CountDownLatch(1);
            final CountDownLatch done = new CountDownLatch(1);
            released = done;
            pool.submit(held.of(HELD_FD, 0, 1, 0, read -> done.countDown()));
            Assert.assertTrue(entered.await(60, TimeUnit.SECONDS));
        }

        private void countColumnReads(int awaited) {
            columnReads.set(0);
            counted = new CountDownLatch(awaited);
        }

        /**
         * Whether the worker still holds the read of no file.
         */
        private boolean isHeld() {
            return released.getCount() > 0;
        }

        private void release() {
            release.countDown();
        }

        @Override
        long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, "waited~") && Utf8s.endsWithAscii(name, "x.d")) {
                fds.add(fd);
            }
            return fd;
        }
    }
}
