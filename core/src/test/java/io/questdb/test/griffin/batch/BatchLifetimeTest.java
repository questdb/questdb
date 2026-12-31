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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * How long batches keep the storage that they read, and what the queue between the drivers and their consumer counts of it.
 */
public class BatchLifetimeTest extends AbstractCairoTest {
    private static final int DAYS = 20;
    // the pages of a row group of 20_000 rows, and the window that a driver decodes of them
    private static final long MOST_ROW_GROUP_BYTES = 4_500_000;
    private static final long ROW_GROUP_TEXT_BYTES = 4_000_000;

    @Test
    public void testDriversReadTheirRowGroupsWhileTheConsumerWaits() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000_000);
        final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // the pages of two row groups are more than what the queue may keep for three drivers, 48 MB;
            // 8 days exceed the bound below so drivers must park before reading all row groups
            final int rowsPerDay = 130_000;
            createParquetTable(engine, context, 8, rowsPerDay);
            final QueryEngine previousEngine = context.getQueryEngine();
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile("SELECT n, v FROM t WHERE n < 100", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                ResultBatch.Status status = poll(result);
                Assert.assertEquals(ResultBatch.Status.READY, status);
                // a driver holds the pages of its row group until it has read it, so each reads its own to the end
                TestUtils.assertEventually(() -> {
                    Assert.assertEquals(3, metrics.get(PlanAnalysis.Metric.ACTIVE_DRIVERS));
                    final long morsels = metrics.get(PlanAnalysis.Metric.MORSELS);
                    Assert.assertTrue("morsels " + morsels, morsels >= 3);
                });
                // then only the pages that the queue keeps have them wait before they claim another one
                awaitDriversParked(pool);
                final long kept = metrics.get(PlanAnalysis.Metric.RETAINED_BYTES);
                Assert.assertTrue("kept " + kept, kept <= (48 << 20) + 4L * rowsPerDay * 230);
                int row = 0;
                while (status == ResultBatch.Status.READY) {
                    for (; result.remaining() > 0; row++) {
                        assertRow(row % 100, row / 100 * rowsPerDay + row % 100, result.nextRow());
                    }
                    status = poll(result);
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                Assert.assertEquals(800, row);
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testDriversReadOnWhileTheyWaitForTheTurnOfAWindow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final FirstDayHold ff = new FirstDayHold();
        final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(ff, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final int days = 6;
            final int rowsPerDay = 20_000;
            // under this limit three drivers read a row group each, of 7.6 MB, in three windows. The pages with the first two
            // windows are more than the 8 MB of batches that a driver may keep until it has the turn, and the windows are not
            final StringSink columns = new StringSink();
            for (int i = 0; i < 24; i++) {
                columns.put(", x + ").put(i).put(" l").put(i);
            }
            engine.execute("CREATE TABLE t AS (SELECT x" + columns + ", rpad(x::VARCHAR, 170, '.')::VARCHAR v, ((x - 1) * " + 86_400_000_000L / rowsPerDay +
                    ")::TIMESTAMP ts FROM long_sequence(" + days * rowsPerDay + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            context.changePageFrameSizes(1_000_000, 1_000_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 96 << 20);
            // no window of the first day is read, whose driver has the turn
            ff.hold();
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile("SELECT *, sum(x) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) s FROM t", context)
                            .getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                TestUtils.assertEventually(() -> {
                    // the first driver may lead for a few polls before the others join it
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    final long windows = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS);
                    Assert.assertTrue("windows " + windows, windows >= 6);
                });
                ff.release();
                final int sum = factory.getMetadata().getColumnIndex("s");
                final int text = factory.getMetadata().getColumnIndex("v");
                long x = 0;
                ResultBatch.Status status;
                while ((status = poll(result)) == ResultBatch.Status.READY) {
                    while (result.remaining() > 0) {
                        final Record record = result.nextRow();
                        Assert.assertEquals(++x, record.getLong(0));
                        Assert.assertEquals((double) (x * (x + 1) / 2), record.getDouble(sum), 0);
                        TestUtils.assertEquals(x + ".".repeat(170 - Long.toString(x).length()), record.getVarcharA(text));
                    }
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                Assert.assertEquals(days * rowsPerDay, x);
            } finally {
                ff.release();
                TaskWait.enter(previous);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testDriversWaitForTheMemoryOfThePagesThatQueuedBatchesKeep() throws Exception {
        final long limit = 64 << 20;
        // the consumer asks for more than a queue that filled the memory would leave it; 30% selectivity exceeds the
        // quarter-window copy rule so queued batches retain their pages
        testPagesOfQueuedBatches(limit, 24 << 20, 6_000, (used, metrics) -> {
            // the batches ahead of the consumer's may keep a quarter of the limit. Beside them the consumer's batch keeps a
            // row group, and each driver the one it reads
            final long most = limit / 4 + (1 + metrics.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS)) * MOST_ROW_GROUP_BYTES;
            Assert.assertTrue("used " + used + ", most " + most, used <= most);
        });
    }

    @Test
    public void testMorselsWithoutABoundReserveNoRowGroup() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final AtomicReference<PlanAnalysis> running = new AtomicReference<>();
        // the morsels of u wait until that of t is complete, whose pages are more than the queue may keep
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record record, int count) {
                final PlanAnalysis metrics = running.get();
                while (metrics != null && metrics.getMetric(PlanAnalysis.Metric.MORSELS) == 0) {
                    Os.pause();
                }
                return true;
            }
        });
        // more workers than drivers, so that none waits for the thread of one that waits
        final TestWorkerPool pool = new TestWorkerPool("batches", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final QueryEngine previousEngine = context.getQueryEngine();
            engine.execute("CREATE TABLE u AS (SELECT x n, (x % 200)::VARCHAR::SYMBOL s, 'u' || x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000_000)), INDEX(s) " +
                    "TIMESTAMP(ts) PARTITION BY DAY", context);
            createParquetTable(engine, context, 2, 40_000);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32 << 20);
            // the drivers cannot tell the bytes of the texts that they compute
            final String sql = "SELECT n, v FROM t WHERE ts < '1970-01-02' AND n < 100 UNION ALL " +
                    "SELECT n, upper(v)::VARCHAR v FROM u WHERE s IN ('1', '2', '3') AND test_latched_counter()";
            try (SqlExecutionContextImpl threeDrivers = new SqlExecutionContextImpl(engine, 2).with(context.getSecurityContext(), null, null)) {
                threeDrivers.changePageFrameSizes(1_000_000, 1_000_000);
                threeDrivers.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, threeDrivers, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "read: io");
                TestUtils.assertContains(plan, "Index Scan");
                try (
                        BatchMetrics metrics = BatchMetrics.open();
                        RecordCursorFactory factory = compiler.compile(sql, threeDrivers).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(threeDrivers)
                ) {
                    running.set(metrics.metrics());
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    ResultBatch.Status status = poll(result);
                    Assert.assertEquals(ResultBatch.Status.READY, status);
                    // the consumer holds the first batch, and the drivers go on through the days of u
                    TestUtils.assertEventually(() -> {
                        final long morsels = metrics.get(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue("morsels " + morsels, morsels >= 10);
                    });
                    int rows = 0;
                    while (status == ResultBatch.Status.READY) {
                        rows += result.remaining();
                        result.skip(result.remaining());
                        status = poll(result);
                    }
                    if (status == ResultBatch.Status.FAILED) {
                        throw result.getFailure();
                    }
                    Assert.assertEquals(100 + 3 * 5_000, rows);
                }
            } finally {
                running.set(null);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testQueriesThatEndEarlyLetGoOfThePages() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        // for %1$s, a value that may fail: the plan, the query, and whether its rows come one by one
        final Object[][] queries = {
                {"Ordered Gather", "SELECT x, v, %1$s d FROM t WHERE n %% 4 = 0", true},
                {"Window", "SELECT x, v, sum(n) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) s, %1$s d FROM t WHERE n %% 4 = 0", true},
                {"delivers ready batches", "SELECT count(), max(v), max(%1$s) FROM t WHERE n %% 4 = 0 AND x + rnd_long(0, 1, 0) > 0", false}
        };
        final int days = 6;
        final int rowsPerDay = 20_000;
        final int failingRow = 70_001;
        final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, days, rowsPerDay);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) context).with(breaker);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // under the limit, one row group is more than the queue may keep
                for (long limit : new long[]{0, 32 << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    for (Object[] query : queries) {
                        final boolean isStreamed = (boolean) query[2];
                        final String sql = String.format((String) query[1], "1::DECIMAL(3, 0)");
                        final StringSink plan = new StringSink();
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                        TestUtils.assertContains(plan, (String) query[0]);
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                // an aggregate has read every row before its first one
                                Assert.assertTrue(!isStreamed || cursor.hasNext());
                                breaker.cancel();
                                final CairoException error = Assert.assertThrows(sql, CairoException.class, () -> countRows(cursor));
                                Assert.assertTrue(error.isInterruption());
                            } finally {
                                breaker.reset();
                            }
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                // the consumer closes it with the first row
                                Assert.assertTrue(cursor.hasNext());
                            }
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                if (isStreamed) {
                                    Assert.assertEquals(sql, days * rowsPerDay / 4, countRows(cursor));
                                } else {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(sql, days * rowsPerDay / 4, cursor.getRecord().getLong(0));
                                }
                            }
                        }
                        final String failing = String.format((String) query[1], "(CASE WHEN x = " + failingRow + " THEN x ELSE 1 END)::DECIMAL(3, 0)");
                        try (RecordCursorFactory factory = compiler.compile(failing, context).getRecordCursorFactory()) {
                            for (int run = 0; run < 2; run++) {
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    int rows = 0;
                                    try {
                                        while (cursor.hasNext()) {
                                            cursor.getRecord().getDecimal64(factory.getMetadata().getColumnCount() - 1);
                                            rows++;
                                        }
                                        Assert.fail(failing);
                                    } catch (ImplicitCastException e) {
                                        TestUtils.assertContains(e.getFlyweightMessage(), "70001");
                                    }
                                    // the rows before it are out
                                    Assert.assertEquals(failing, isStreamed ? (failingRow - 1) / 4 : 0, rows);
                                }
                            }
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testQueueCountsThePageThatMorselsShare() throws Exception {
        // the drivers of the join take the rows that the LIMIT leaves batch by batch, each a morsel
        testSharedPage("SELECT /*+ leading(s u) */ s.n, s.v FROM (SELECT n, v FROM t LIMIT 40_000) s" +
                " JOIN (SELECT x - 1 id FROM long_sequence(40_000)) u ON s.n = u.id", 40_000, 2);
    }

    @Test
    public void testQueueCountsThePageThatTheWindowsOfItsBatchesShare() throws Exception {
        testSharedPage("SELECT n, v FROM t", 80_000, 1);
    }

    @Test
    public void testQueueCountsThePagesThatItsBatchesKeep() throws Exception {
        // 30% selectivity exceeds the quarter-window copy rule so queued batches retain their row-group pages
        testPagesOfQueuedBatches(1 << 30, 0, 6_000, (used, metrics) -> {
            final long counted = metrics.getMetric(PlanAnalysis.Metric.RETAINED_BYTES);
            Assert.assertTrue("used " + used, used > 8 * ROW_GROUP_TEXT_BYTES);
            // the rest is what the drivers keep for their next windows
            assertCounted("queued", used, counted, 1);
        });
    }

    @Test
    public void testQueueMovesSharedPageAcrossMorselsInIoMode() throws Exception {
        // In io mode, slicing a single Parquet row group into multiple morsels leaves the shared decoded page owned by
        // the next morsel when the head morsel retires (`OrderedGather.advance()` with `movedPages > 0`).
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        testSharedPage("SELECT /*+ leading(s u) */ s.n, s.v FROM (SELECT n, v FROM t LIMIT 40_000) s" +
                " JOIN (SELECT x - 1 id FROM long_sequence(40_000)) u ON s.n = u.id", 40_000, 2);
    }

    @Test
    public void testSecondExecutionReleasesOnlyTheStoragesItUsed() throws Exception {
        // First execution allocates multiple pooled storages across parallel drivers; a subsequent small-LIMIT execution
        // reuses the warm pool without building new storages and forgets only what it took, with zero leaked memory.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 30);
        final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, 6, 20_000);
            final String sql = "SELECT n, v FROM t LIMIT $1";
            final QueryEngine previousEngine = context.getQueryEngine();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                context.getBindVariableService().setLong(0, 120_000);
                final PlanAnalysis first;
                final MemoryTracker firstTracker;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    firstTracker = context.getMemoryTracker();
                    Assert.assertEquals(120_000, countRows(cursor));
                    first = metrics.metrics();
                }
                final long firstBuilt = first.getMetric(PlanAnalysis.Metric.BUILT_STORAGES);
                Assert.assertTrue("built " + firstBuilt, firstBuilt > 0);
                Assert.assertEquals(0, firstTracker.getUsed());

                // Second execution reads a single row: reuses spare storages without building any, and leaves 0 tracked bytes.
                context.getBindVariableService().setLong(0, 1);
                for (int i = 0; i < 3; i++) {
                    final PlanAnalysis later;
                    final MemoryTracker laterTracker;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        laterTracker = context.getMemoryTracker();
                        Assert.assertEquals(1, countRows(cursor));
                        later = metrics.metrics();
                    }
                    Assert.assertEquals(0, later.getMetric(PlanAnalysis.Metric.BUILT_STORAGES));
                    final long laterFresh = later.getMetric(PlanAnalysis.Metric.FRESH_STORAGES);
                    Assert.assertTrue("fresh " + laterFresh, laterFresh <= firstBuilt);
                    Assert.assertEquals(0, laterTracker.getUsed());
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    @Test
    public void testSelectiveFilterCopiesAndReleasesWindowPages() throws Exception {
        // 0.5% selectivity fits well inside the quarter-window copy rule: BatchLease.accept copies the small
        // window-owned columns and releases the 4 MB row groups instead of keeping > 32 MB pinned in the queue
        testPagesOfQueuedBatches(1 << 30, 0, 100, (used, evidence) -> {
            Assert.assertTrue("expected copied small batches to release queued row groups, used=" + used,
                    used < 5 * ROW_GROUP_TEXT_BYTES);
        });
    }

    @Test
    public void testSmallSecondExecutionReleasesOnlyWhatItUsed() throws Exception {
        // a large first execution builds many storages and leases; a small second execution on the same factory releases
        // no more storages and leases than it used itself, and a pinned batch from the first execution survives cleanly
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 8, 10_000);
                final String sql = "SELECT n, v FROM t LIMIT $1";
                final io.questdb.cairo.sql.BindVariableService binds = context.getBindVariableService();
                final QueryEngine previousEngine = context.getQueryEngine();
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // execution 1: read every day so drivers build multiple storages and leases; hold a slow consumer briefly
                    binds.clear();
                    binds.setLong(0, 80_000);
                    final PlanAnalysis large;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        ResultBatch.Status status = poll(result);
                        Assert.assertEquals(ResultBatch.Status.READY, status);
                        // let drivers queue ahead and build multiple storages and leases before draining
                        awaitDriversParked(pool);
                        int row = 0;
                        while (status == ResultBatch.Status.READY) {
                            for (; result.remaining() > 0; row++) {
                                assertRow(row % 10_000, row, result.nextRow());
                            }
                            status = poll(result);
                        }
                        if (status == ResultBatch.Status.FAILED) {
                            throw result.getFailure();
                        }
                        Assert.assertEquals(80_000, row);
                        large = metrics.metrics();
                    }
                    final long largeBuilt = large.getMetric(PlanAnalysis.Metric.BUILT_STORAGES);
                    final long largeReleased = large.getMetric(PlanAnalysis.Metric.RELEASED_STORAGES);
                    Assert.assertTrue(mode + " builtStorages=" + largeBuilt, largeBuilt >= 4);
                    Assert.assertTrue(mode + " releasedStorages=" + largeReleased, largeReleased >= 4);

                    // execution 2: tiny LIMIT 5 uses at most a couple storages and builds 0 new ones; release only touches
                    // what this execution took, not all storages/leases built by execution 1
                    binds.clear();
                    binds.setLong(0, 5);
                    final PlanAnalysis small;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        int row = 0;
                        while (cursor.hasNext()) {
                            assertRow(row, row, cursor.getRecord());
                            row++;
                        }
                        Assert.assertEquals(5, row);
                        small = metrics.metrics();
                    }
                    Assert.assertEquals(mode + " builtStorages", 0, small.getMetric(PlanAnalysis.Metric.BUILT_STORAGES));
                    final long smallReleased = small.getMetric(PlanAnalysis.Metric.RELEASED_STORAGES);
                    final long smallFresh = small.getMetric(PlanAnalysis.Metric.FRESH_STORAGES);
                    final long smallCollected = small.getMetric(PlanAnalysis.Metric.COLLECTED_LEASES);
                    Assert.assertTrue(mode + " releasedStorages=" + smallReleased + ", fresh=" + smallFresh,
                            smallReleased <= smallFresh);
                    Assert.assertTrue(mode + " releasedStorages=" + smallReleased + ", largeBuilt=" + largeBuilt,
                            smallReleased < largeBuilt);
                    Assert.assertTrue(mode + " collectedLeases=" + smallCollected,
                            smallCollected <= Math.max(1, small.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS)) * 2L);

                    // execution 3: hold a pinned batch open on cursor A while cursor B runs LIMIT 5 on the same factory
                    // to completion; cursor A's pinned batch and remaining rows survive untouched
                    binds.clear();
                    binds.setLong(0, 80_000);
                    try (RecordCursor pinned = factory.getCursor(context)) {
                        final ResultBatch pinnedBatch = Objects.requireNonNull(ResultBatch.of(pinned));
                        ResultBatch.Status status = poll(pinnedBatch);
                        Assert.assertEquals(ResultBatch.Status.READY, status);
                        Assert.assertTrue(pinnedBatch.remaining() > 0);
                        assertRow(0, 0, pinnedBatch.nextRow());

                        final BindVariableService secondBinds = new BindVariableServiceImpl(configuration);
                        secondBinds.setLong(0, 5);
                        try (SqlExecutionContextImpl second = new SqlExecutionContextImpl(engine, 2).with(context.getSecurityContext(), secondBinds, null)) {
                            second.setQueryEngine(QueryEngine.BATCH);
                            second.changePageFrameSizes(1_000_000, 1_000_000);
                            try (RecordCursor brief = factory.getCursor(second)) {
                                int briefRow = 0;
                                while (brief.hasNext()) {
                                    assertRow(briefRow, briefRow, brief.getRecord());
                                    briefRow++;
                                }
                                Assert.assertEquals(5, briefRow);
                            }
                        }

                        int row = 1;
                        while (status == ResultBatch.Status.READY) {
                            for (; pinnedBatch.remaining() > 0; row++) {
                                assertRow(row % 10_000, row, pinnedBatch.nextRow());
                            }
                            status = poll(pinnedBatch);
                        }
                        if (status == ResultBatch.Status.FAILED) {
                            throw pinnedBatch.getFailure();
                        }
                        Assert.assertEquals(80_000, row);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                    context.restoreToDefaultPageFrameSizes();
                    engine.execute("DROP TABLE IF EXISTS t", context);
                }
            }, configuration, LOG));
        }
    }

    /**
     * Each of {@code queueCount} queues counts what its batches keep in full, and nothing twice or after it is gone.
     */
    private static void assertCounted(String message, long used, long counted, int queueCount) {
        final long margin = configuration.getBatchReadMode() == ScanReadMode.MMAP ? (2 << 20) : (4 << 20);
        Assert.assertTrue(message + ", used " + used + ", counted " + counted, counted <= queueCount * used && used <= counted + margin);
    }

    private static void assertRow(int n, int row, Record record) {
        Assert.assertEquals(n, record.getLong(0));
        final String number = Integer.toString(row + 1);
        TestUtils.assertEquals(number + ".".repeat(200 - number.length()), record.getVarcharA(1));
    }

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

    private static int countRows(RecordCursor cursor) {
        int rows = 0;
        while (cursor.hasNext()) {
            rows++;
        }
        return rows;
    }

    /**
     * Creates a table of the row number x, of n, the row in its day, and of texts of 200 bytes, with a row group a day that
     * the scan reads as a morsel, and has the context run the batch engine.
     */
    private static void createParquetTable(CairoEngine engine, SqlExecutionContext context, int days, int rowsPerDay) throws SqlException {
        engine.execute("CREATE TABLE t AS (SELECT x, (x - 1) % " + rowsPerDay + " n, rpad(x::VARCHAR, 200, '.')::VARCHAR v, ((x - 1) * " +
                86_400_000_000L / rowsPerDay + ")::TIMESTAMP ts FROM long_sequence(" + days * rowsPerDay + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
        context.changePageFrameSizes(1_000_000, 1_000_000);
        context.setQueryEngine(QueryEngine.BATCH);
    }

    private static ResultBatch.Status poll(ResultBatch result) {
        ResultBatch.Status status;
        while ((status = result.poll()) == ResultBatch.Status.PENDING) {
            Thread.onSpinWait();
        }
        return status;
    }

    /**
     * Reads the first rows of each row group of a table, whose texts stay where an explicit read left them, with a consumer
     * that takes the first batch and nothing more until every driver waits. {@code check} then looks at the memory of the
     * query, and the consumer reads the rest with {@code consumerBytes} of that memory in use for itself.
     */
    private void testPagesOfQueuedBatches(long limit, long consumerBytes, int maxN, MemoryCheck check) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        // the drivers read themselves, so a driver that parks waits for the queue
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        engine.getBatchTestHooks().setSmallDataShared(true);
        final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, DAYS, 20_000);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            final QueryEngine previousEngine = context.getQueryEngine();
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile("SELECT n, v FROM t WHERE n < " + maxN, context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                ResultBatch.Status status = poll(result);
                Assert.assertEquals(ResultBatch.Status.READY, status);
                awaitDriversParked(pool);
                final MemoryTracker tracker = context.getMemoryTracker();
                check.check(tracker.getUsed(), metrics.metrics());
                final long consumerAddress = Unsafe.malloc(consumerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                try {
                    int row = 0;
                    while (status == ResultBatch.Status.READY) {
                        for (; result.remaining() > 0; row++) {
                            assertRow(row % maxN, row / maxN * 20_000 + row % maxN, result.nextRow());
                        }
                        status = poll(result);
                    }
                    if (status == ResultBatch.Status.FAILED) {
                        throw result.getFailure();
                    }
                    Assert.assertEquals(DAYS * maxN, row);
                } finally {
                    Unsafe.free(consumerAddress, consumerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    /**
     * Reads the {@code rowCount} rows of {@code query}, which pass {@code queueCount} queues, over a table whose first 40_000
     * texts lie in one page of 8 MB, which the first of their windows decompresses, and compares what the queues count with
     * the memory of the query after each batch.
     */
    private void testSharedPage(String query, int rowCount, int queueCount) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 64 << 20);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 30);
        final TestWorkerPool pool = new TestWorkerPool("batches", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // else the consumer may read the rows itself, without a queue
            engine.getBatchTestHooks().setSmallDataShared(true);
            // the last day stays native
            createParquetTable(engine, context, 2, 40_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                int row = 0;
                ResultBatch.Status status;
                while ((status = poll(result)) == ResultBatch.Status.READY) {
                    for (; result.remaining() > 0; row++) {
                        assertRow(row % 40_000, row, result.nextRow());
                    }
                    awaitDriversParked(pool);
                    // whatever windows the consumer has returned
                    final long used = context.getMemoryTracker().getUsed();
                    final long counted = metrics.get(PlanAnalysis.Metric.RETAINED_BYTES);
                    assertCounted("row " + row, used, counted, queueCount);
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                Assert.assertEquals(rowCount, row);
                // two Parquet windows, and a page of each column; explicit reads add windows for the native day
                final long decodeWindows = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS);
                if (configuration.getBatchReadMode() == ScanReadMode.MMAP) {
                    Assert.assertEquals(2, decodeWindows);
                } else {
                    Assert.assertTrue("decodeWindows=" + decodeWindows, decodeWindows >= 2);
                }
                Assert.assertEquals(2, metrics.get(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        }, configuration, LOG));
    }

    /**
     * Holds the first read of the file of the first day, and so the rows that need it, with one thread of the read pool.
     */
    private static class FirstDayHold extends TestFilesFacadeImpl {
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean isHolding = new AtomicBoolean();
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public boolean close(long fd) {
            fds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long openRO(LPSZ name) {
            return track(super.openRO(name), name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return track(super.openRONoCache(name), name);
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            if (fds.contains(fd) && isHolding.compareAndSet(true, false)) {
                TestUtils.await(released);
            }
            return super.read(fd, buf, size, offset);
        }

        private void hold() {
            isHolding.set(true);
        }

        private void release() {
            released.countDown();
        }

        private long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, "1970-01-01") && Utf8s.endsWithAscii(name, "data.parquet")) {
                fds.add(fd);
            }
            return fd;
        }
    }

    @FunctionalInterface
    private interface MemoryCheck {
        void check(long used, PlanAnalysis metrics);
    }
}
