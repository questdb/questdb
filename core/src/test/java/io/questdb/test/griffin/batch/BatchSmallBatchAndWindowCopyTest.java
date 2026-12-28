/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive tests for the Rust small-batch collector ({@code FewRows}) and the quarter-window
 * memory rule at {@code BatchLease.accept}.
 */
public class BatchSmallBatchAndWindowCopyTest extends AbstractCairoTest {

    @Test
    public void testAllColumnTypesWithNullsAcrossSelectiveFilterAndJoin() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("types", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createAllTypesParquetTable(engine, context);
                // 1) Selective Parquet filter forcing WindowCopier to copy every type (including NULLs, arrays, decimals, computed INTERVAL)
                assertMatchesLegacy(compiler, context,
                        "SELECT *, CASE WHEN id % 17 = 4 THEN NULL ELSE interval((id * 1_000_000L)::TIMESTAMP, ((id + 10) * 1_000_000L)::TIMESTAMP) END iv " +
                                "FROM all_types WHERE (id % 500 = 0 OR id % 500 = 1) AND length(v) >= 0");
                // 2) Selective join + post-join filter exercising BOTH FewRows (in Rust Pipeline) and WindowCopier
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(all_types dim) */ all_types.*, " +
                                "CASE WHEN all_types.id % 17 = 4 THEN NULL ELSE interval((all_types.id * 1_000_000L)::TIMESTAMP, ((all_types.id + 10) * 1_000_000L)::TIMESTAMP) END iv, " +
                                "dim.label, dim.w " +
                                "FROM all_types JOIN dim ON all_types.k = dim.id " +
                                "WHERE all_types.id % 400 = 0 OR (all_types.id % 400 = 1 AND dim.w < 50)");
                engine.execute("DROP TABLE all_types", context);
                engine.execute("DROP TABLE dim", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testCancelMidStreamAndReuse() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("cancel", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 10, 20_000);
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                final String sql = "SELECT n, v FROM t WHERE n + length(v) < 250";
                final QueryEngine previousEngine = context.getQueryEngine();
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
                    // Subsequent execution on the same factory succeeds cleanly with exact row count.
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        int rows = 0;
                        while (cursor.hasNext()) {
                            final Record r = cursor.getRecord();
                            Assert.assertEquals(rows % 50, r.getLong(0));
                            rows++;
                        }
                        Assert.assertEquals(10 * 50, rows);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                    context.restoreToDefaultPageFrameSizes();
                }
                engine.execute("DROP TABLE t", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testCellErrorsRaisedOnlyWhenRead() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("errs", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 6, 20_000);
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("CREATE TABLE dim AS (SELECT (x % 500)::INT id, x w FROM long_sequence(500))", context);
                context.setQueryEngine(QueryEngine.BATCH);

                // Both a selective join (FewRows) and a selective filter (WindowCopier) with a cell error on x = 60_001.
                final String[] queries = {
                        "SELECT x, v, (CASE WHEN x = 60_001 THEN x ELSE 1 END)::DECIMAL(3, 0) d " +
                                "FROM t WHERE n < 50",
                        "SELECT /*+ leading(t dim) */ t.x, t.v, (CASE WHEN t.x = 60_001 THEN t.x ELSE 1 END)::DECIMAL(3, 0) d " +
                                "FROM t JOIN dim ON (t.n % 500)::INT = dim.id WHERE t.n < 50"
                };
                for (String sql : queries) {
                    // LIMIT stopping before row x = 60_001 (day 3 row 0 is 60_001, preceded by 3 * 50 = 150 rows)
                    // must succeed without raising the cell error.
                    try (
                            RecordCursorFactory factory = compiler.compile(sql + " LIMIT 100", context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals((short) 1, cursor.getRecord().getDecimal16(2));
                            count++;
                        }
                        Assert.assertEquals(100, count);
                    }
                    // Full scan must deliver all 150 rows before x = 60_001 and fail only when cell 150 is read.
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        int count = 0;
                        try {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getDecimal16(2);
                                count++;
                            }
                            Assert.fail("expected ImplicitCastException for " + sql);
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "60001");
                        }
                        Assert.assertEquals(mode + " " + sql, 150, count);
                    }
                }
                context.setQueryEngine(QueryEngine.LEGACY);
                context.restoreToDefaultPageFrameSizes();
                engine.execute("DROP TABLE t", context);
                engine.execute("DROP TABLE dim", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testLimitEndsEarly() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("lim", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 8, 20_000);
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("CREATE TABLE dim AS (SELECT (x % 200)::INT id, x w FROM long_sequence(200))", context);
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(t dim) */ t.x, t.n, t.v, dim.w FROM t JOIN dim ON (t.n % 200)::INT = dim.id " +
                                "WHERE t.n < 30 LIMIT 5");
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(t dim) */ t.x, t.n, t.v, dim.w FROM t JOIN dim ON (t.n % 200)::INT = dim.id " +
                                "WHERE t.n < 30 LIMIT 120");
                engine.execute("DROP TABLE t", context);
                engine.execute("DROP TABLE dim", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testMixedOwnersMappedNativeAndParquetAndComputed() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("mixed", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                // Table with alternating Parquet (even days) and native (odd days) partitions, plus computed column.
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("CREATE TABLE mixed AS (" +
                        "SELECT x, (x - 1) % 10_000 n, (x % 17)::VARCHAR::SYMBOL s, " +
                        "x || rpad('', 180, '.') v, " +
                        "((x - 1) / 10_000 * 86_400_000_000L + (x - 1) % 10_000)::TIMESTAMP ts " +
                        "FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("ALTER TABLE mixed CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-03', '1970-01-05'", context);
                engine.execute("CREATE TABLE dim AS (SELECT (x % 100)::INT id, 'd' || x tag FROM long_sequence(100))", context);
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(mixed dim) */ mixed.x, mixed.s, mixed.v, dim.tag, mixed.x * 3 + length(mixed.v) calc " +
                                "FROM mixed JOIN dim ON (mixed.n % 100)::INT = dim.id WHERE mixed.n < 40");
                engine.execute("DROP TABLE mixed", context);
                engine.execute("DROP TABLE dim", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testPeakMemoryBoundOnAllColumnsSelectiveParquetFilter() throws Exception {
        // Non-late-materialized selective filter (reads all columns in WHERE) over 16 days x 4 MB uncompressed Parquet
        // row groups before a slow consumer: without the quarter-window memory rule at BatchLease.accept, queued batches
        // pin > 32 MB (up to 64 MB) of row groups; with the rule, copied rows take ~160 KB and memory stays < 24 MB.
        final int days = 16;
        final int rowsPerDay = 20_000;
        final long rowGroupTextBytes = 4_000_000L;
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("peak", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.getBatchTestHooks().setSmallDataShared(true);
                try {
                    createParquetTable(engine, context, days, rowsPerDay);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 30);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT n, v FROM t WHERE n + length(v) < 250", context).getRecordCursorFactory();
                         BatchMetrics ev = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        ResultBatch.Status status = poll(result);
                        Assert.assertEquals(ResultBatch.Status.READY, status);
                        awaitDriversParked(pool);
                        final long used = context.getMemoryTracker().getUsed();
                        Assert.assertTrue(mode + " peak used=" + used + " retained=" + ev.get(Metric.RETAINED_BYTES)
                                        + " builtStorages=" + ev.get(Metric.BUILT_STORAGES) + " freshCols=" + ev.get(Metric.FRESH_COLUMNS)
                                        + " should stay well below 8 row groups (32 MB)",
                                used < 5 * rowGroupTextBytes && ev.get(Metric.RETAINED_BYTES) < (2 << 20));
                        int row = 0;
                        while (status == ResultBatch.Status.READY) {
                            for (; result.remaining() > 0; row++) {
                                final Record r = result.nextRow();
                                Assert.assertEquals(row % 50, r.getLong(0));
                            }
                            status = poll(result);
                        }
                        if (status == ResultBatch.Status.FAILED) {
                            throw result.getFailure();
                        }
                        Assert.assertEquals(days * 50, row);
                    } finally {
                        context.setQueryEngine(previousEngine);
                        context.restoreToDefaultPageFrameSizes();
                    }
                    engine.execute("DROP TABLE t", context);
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testRowOrderPreservedAscendingAndDescending() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("order", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 8, 20_000);
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("CREATE TABLE dim AS (SELECT (x % 300)::INT id, x w FROM long_sequence(300))", context);
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(t dim) */ t.ts, t.x, t.n, t.v, dim.w FROM t JOIN dim ON (t.n % 300)::INT = dim.id " +
                                "WHERE t.n % 500 = 7 ORDER BY t.ts ASC");
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(t dim) */ t.ts, t.x, t.n, t.v, dim.w FROM t JOIN dim ON (t.n % 300)::INT = dim.id " +
                                "WHERE t.n % 500 = 7 ORDER BY t.ts DESC");
                engine.execute("DROP TABLE t", context);
                engine.execute("DROP TABLE dim", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testSecondExecutionAndZeroAllocationPerBatch() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("reuse", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 8, 20_000);
                final String sql = "SELECT n, v FROM t WHERE n + length(v) < $1 LIMIT $2";
                final BindVariableService binds = context.getBindVariableService();
                final QueryEngine previousEngine = context.getQueryEngine();
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Execution 1 (warm up 0.25% selective copy path)
                    binds.clear();
                    binds.setLong(0, 250);
                    binds.setLong(1, 100_000);
                    Assert.assertEquals(8 * 50, countRows(factory, context));

                    // Execution 2 (same 0.25% selective query on 1 worker so pool reuse is deterministic)
                    try (SqlExecutionContextImpl oneWorker = new SqlExecutionContextImpl(engine, 1).with(context.getSecurityContext(), binds, null)) {
                        oneWorker.setQueryEngine(QueryEngine.BATCH);
                        oneWorker.changePageFrameSizes(1_000_000, 1_000_000);
                        // First 1-worker pass warms the single-writer BufferPool shelves
                        Assert.assertEquals(8 * 50, countRows(factory, oneWorker));
                        // Second 1-worker pass must reuse spent buffers and only allocate if concurrent peak held exceeds them
                        try (BatchMetrics evidence = BatchMetrics.open()) {
                            Assert.assertEquals(8 * 50, countRows(factory, oneWorker));
                            Assert.assertTrue(mode + " spent buffers on warm pass", evidence.get(Metric.SPENT_BUFFERS) > 0);
                            Assert.assertEquals(
                                    mode + " fresh buffers beyond peak excess on warm pass",
                                    evidence.get(Metric.HELD_PEAK_EXCESS),
                                    evidence.get(Metric.FRESH_COLUMNS) + evidence.get(Metric.FRESH_MAPPINGS)
                            );
                        }
                    }

                    // Execution 3 (50% selectivity — skips copy, keeps window)
                    binds.clear();
                    binds.setLong(0, 10_200);
                    binds.setLong(1, 200_000);
                    Assert.assertEquals(8 * 10_000, countRows(factory, context));

                    // Execution 4 (back to 0.25% with LIMIT 5)
                    binds.clear();
                    binds.setLong(0, 250);
                    binds.setLong(1, 5);
                    Assert.assertEquals(5, countRows(factory, context));
                } finally {
                    context.setQueryEngine(previousEngine);
                    context.restoreToDefaultPageFrameSizes();
                }
                engine.execute("DROP TABLE t", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testTightMemoryLimitFallsBackToKeepingWindow() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("limit", 1, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 6, 20_000);
                // 20% selectivity (~4,000 rows x 200B = ~800 KB, <= 1/4 of a 4 MB window) tries to copy in WindowCopier;
                // under a tight memory limit near the single-window footprint, WindowCopier's allocation hits OOM and
                // falls back cleanly to keeping the window without failing the query.
                final String[] queries = {
                        "SELECT n, v FROM t WHERE n + length(v) < 4_200",
                        "SELECT n, v FROM t WHERE n < 2_000"
                };
                final long tightLimit = "io".equals(mode) ? (6L << 20) : (2L << 20);
                for (String sql : queries) {
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(compiler, context, sql, expected);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, context, sql, actual);
                    } finally {
                        context.setQueryEngine(previousEngine);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    TestUtils.assertEquals(mode + " " + sql, expected, actual);
                }
                engine.execute("DROP TABLE t", context);
            }, configuration, LOG));
        }
    }

    @Test(timeout = 60_000)
    public void testExternalPinOnTightMemoryLimitIoParquetDoesNotDeadlock() throws Exception {
        // Holding an external retainData() pin on a Parquet batch in io mode under a tight 6 MiB query limit must
        // release the row-group wait hold via BufferOwner.onPin() so advancing to the next row group fails with OOM
        // rather than deadlocking, leaks zero memory, and leaves the compiled factory reusable.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final TestWorkerPool pool = new TestWorkerPool("pin-limit", 1, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, 3, 20_000);
            final long tightLimit = 6L << 20;
            final String[] queries = {
                    "SELECT n, v FROM t",
                    "SELECT n, v FROM t WHERE n + length(v) >= 0"
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final boolean isCloseCursorFirst = (q == 0);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                    QuietCloseable externalPin = null;
                    MemoryTracker pinnedTracker = null;
                    try {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            pinnedTracker = context.getMemoryTracker();
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertTrue(result.ensureRows());
                            externalPin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                            // Keep externalPin held while draining past partition 0 (~4.16 MB) into partition 1 (~4.16 MB):
                            // total > 6 MiB must fail cleanly with OOM without deadlocking in awaitRowGroupMemory().
                            final CairoException oom = Assert.assertThrows(CairoException.class, () -> {
                                while (result.ensureRows()) {
                                    while (result.remaining() > 0) {
                                        result.nextRow();
                                    }
                                }
                            });
                            Assert.assertTrue(oom.getFlyweightMessage().toString(), oom.isOutOfMemory());
                            if (!isCloseCursorFirst) {
                                externalPin.close();
                                externalPin = null;
                            }
                        } finally {
                            if (externalPin != null) {
                                externalPin.close();
                                externalPin = null;
                            }
                        }
                        Assert.assertNotNull(pinnedTracker);
                        Assert.assertEquals(0L, pinnedTracker.getUsed());
                        // Without an external pin, the same factory completes all 3 partitions under the 6 MiB limit.
                        Assert.assertEquals(3 * 20_000, countRows(factory, context));
                    } finally {
                        if (externalPin != null) {
                            externalPin.close();
                        }
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            engine.execute("DROP TABLE t", context);
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testUnfilteredAndDenseParquetScanUnderTightMemoryLimit() throws Exception {
        // Multi-worker unfiltered and dense-filter Parquet scans keep every ChunkStorage pinned in OrderedGather
        // leases until the consumer drains each row group; in io mode under a tight 6 MiB limit, drivers must wait
        // until the consumer frees the previous ChunkStorage instead of allocating a second 4.16 MB window and OOMing.
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("dense-limit", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 6, 20_000);
                final long tightLimit = "io".equals(mode) ? (6L << 20) : (2L << 20);
                final AtomicInteger memoryWaits = new AtomicInteger();
                final String[] queries = {
                        "SELECT n, v FROM t",
                        "SELECT n, v FROM t WHERE n >= 100"
                };
                for (String sql : queries) {
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    context.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(compiler, context, sql, expected);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                    engine.getBatchTestHooks().setPageWaitObserver(memoryWaits::incrementAndGet);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, context, sql, actual);
                    } finally {
                        engine.getBatchTestHooks().setPageWaitObserver(null);
                        context.setQueryEngine(previousEngine);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    TestUtils.assertEquals(mode + " " + sql, expected, actual);
                }
                if ("io".equals(mode)) {
                    Assert.assertTrue("expected drivers to wait on held ChunkStorage bytes under 6 MiB limit", memoryWaits.get() > 0);
                }
                engine.execute("DROP TABLE t", context);
            }, configuration, LOG));
        }
    }

    @Test(timeout = 60_000)
    public void testExternalPinAfterFinishWakesWaitingWorkerUnderTightLimit() throws Exception {
        // Exercises ChunkStorage.onPin() when heldScanBytes > 0: workers finish RG 0, transfer heldScanBytes into
        // ChunkStorage, and park in awaitRowGroupMemory() before the consumer pins batch 0 via retainData().
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final TestWorkerPool pool = new TestWorkerPool("pin-after-fin", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, 3, 20_000);
            final long tightLimit = 6L << 20;
            final CountDownLatch waitEntered = new CountDownLatch(1);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT n, v FROM t", context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                engine.getBatchTestHooks().setPageWaitObserver(waitEntered::countDown);
                QuietCloseable externalPin = null;
                MemoryTracker pinnedTracker = null;
                try {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        pinnedTracker = context.getMemoryTracker();
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertEquals(ResultBatch.Status.READY, poll(result));
                        // Wait until all workers finish RG 0 (transferring heldScanBytes to ChunkStorage) and park
                        // waiting for row-group memory before claiming RG 1.
                        awaitDriversParked(pool);
                        Assert.assertTrue("expected a worker to wait in awaitRowGroupMemory()", waitEntered.await(10, TimeUnit.SECONDS));
                        // Now pin batch 0 while heldScanBytes > 0: onPin() releases the scan wait hold and wakes the
                        // waiting worker, which then allocates RG 1 and hits OOM rather than deadlocking.
                        externalPin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                        final CairoException oom = Assert.assertThrows(CairoException.class, () -> {
                            while (result.ensureRows()) {
                                while (result.remaining() > 0) {
                                    result.nextRow();
                                }
                            }
                        });
                        Assert.assertTrue(oom.getFlyweightMessage().toString(), oom.isOutOfMemory());
                    } finally {
                        if (externalPin != null) {
                            externalPin.close();
                            externalPin = null;
                        }
                    }
                    Assert.assertNotNull(pinnedTracker);
                    Assert.assertEquals(0L, pinnedTracker.getUsed());
                    Assert.assertEquals(3 * 20_000, countRows(factory, context));
                } finally {
                    if (externalPin != null) {
                        externalPin.close();
                    }
                    engine.getBatchTestHooks().setPageWaitObserver(null);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            engine.execute("DROP TABLE t", context);
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testShortLivedExternalPinRestoresTightMemoryWait() throws Exception {
        // Exercises HIGH-2: short-lived / nested external pins that unpin before ChunkReads.finish() must restore
        // ChunkStorage.heldScanBytes back to 0 so tight-memory waiting stays intact across the remaining partitions.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final TestWorkerPool pool = new TestWorkerPool("short-pin", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, 6, 20_000);
            final long tightLimit = 6L << 20;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT n, v FROM t", context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                try {
                    for (int run = 0; run < 3; run++) {
                        int rows = 0;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            int batches = 0;
                            while (result.ensureRows()) {
                                if (batches % 10 == 0) {
                                    // Take two nested pins and unpin both immediately (0 -> -1 -> -2 -> -1 -> 0).
                                    try (
                                            QuietCloseable pin1 = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                                            QuietCloseable pin2 = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData())
                                    ) {
                                        Assert.assertNotNull(pin1);
                                        Assert.assertNotNull(pin2);
                                    }
                                }
                                while (result.remaining() > 0) {
                                    result.nextRow();
                                    rows++;
                                }
                                batches++;
                            }
                        }
                        Assert.assertEquals(6 * 20_000, rows);
                    }
                    // Also verify a SYMBOL IN (SELECT ...) subquery reading the Parquet io table through
                    // NativeCursorReader under the same tight 6 MiB limit matches LEGACY.
                    final String subSql = "SELECT n, v FROM t WHERE (n % 50)::VARCHAR::SYMBOL IN (SELECT (n % 50)::VARCHAR::SYMBOL FROM t WHERE n < 10)";
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    context.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(compiler, context, subSql, expected);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.printSql(compiler, context, subSql, actual);
                    TestUtils.assertEquals(subSql, expected, actual);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            engine.execute("DROP TABLE t", context);
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testConcurrentPinCloseAndCursorCloseUnderMemoryLimit() throws Exception {
        // Exercises HIGH-1: racing external pin.close() (ChunkStorage.unpin -> MorselStoragePool.recycle ->
        // ChunkStorage.isParkable) concurrently against cursor.close() (IoTableScan.release clearing tracker).
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final TestWorkerPool pool = new TestWorkerPool("race-close", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, 3, 20_000);
            final long tightLimit = 6L << 20;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT n, v FROM t", context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                try {
                    for (int round = 0; round < 20; round++) {
                        try (
                                MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                                        context.getSecurityContext(), 1000L + round, MemoryTrackerWorkload.QUERY
                                );
                                SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, 2)
                        ) {
                            own.with(context.getSecurityContext(), null, null, -1, null);
                            own.setMemoryTracker(tracker);
                            own.setQueryEngine(QueryEngine.BATCH);
                            own.changePageFrameSizes(1_000_000, 1_000_000);
                            final RecordCursor cursor = factory.getCursor(own);
                            final QuietCloseable pin;
                            try {
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                                Assert.assertTrue(result.ensureRows());
                                pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                            } catch (Throwable th) {
                                cursor.close();
                                throw th;
                            }
                            final CyclicBarrier start = new CyclicBarrier(2);
                            final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
                            final Thread unpinner = new Thread(() -> {
                                try {
                                    start.await(10, TimeUnit.SECONDS);
                                    pin.close();
                                } catch (Throwable th) {
                                    workerFailure.set(th);
                                }
                            }, "pin-race-" + round);
                            unpinner.start();
                            try {
                                start.await(10, TimeUnit.SECONDS);
                                cursor.close();
                            } finally {
                                unpinner.join(20_000);
                            }
                            Assert.assertFalse("unpinner thread hung", unpinner.isAlive());
                            if (workerFailure.get() != null) {
                                throw new AssertionError("round " + round + " unpin failed", workerFailure.get());
                            }
                            Assert.assertEquals("round " + round + " tracker leak", 0L, tracker.getUsed());
                        }
                    }
                    Assert.assertEquals(3 * 20_000, countRows(factory, context));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            engine.execute("DROP TABLE t", context);
        }, configuration, LOG));
    }

    @Test(timeout = 60_000)
    public void testStaleChunkStorageReleaseDoesNotCorruptNextExecution() throws Exception {
        // Exercises IoTableScan.leaveRowGroup(bytes, staleGen): an async ChunkWindow read from Execution 1 settles
        // after Execution 1 closed and while Execution 2 holds its own 4.16 MB ChunkStorage under a 6 MiB limit.
        // The stale release must be ignored so Execution 2 neither trips an underflow assertion nor OOMs.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        final AtomicBoolean isGatingRead = new AtomicBoolean();
        final CountDownLatch readEntered = new CountDownLatch(1);
        final CountDownLatch allowReadFinish = new CountDownLatch(1);
        final FilesFacade gatedFf = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (len >= 65_536 && isGatingRead.compareAndSet(true, false)) {
                    readEntered.countDown();
                    try {
                        allowReadFinish.await(20, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.read(fd, buf, len, offset);
            }
        };
        final CairoConfiguration gatedConfig = new CairoConfigurationWrapper(configuration) {
            @Override
            public FilesFacade getFilesFacade() {
                return gatedFf;
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("stale-gen", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            createParquetTable(engine, context, 3, 20_000);
            final long tightLimit = 6L << 20;
            final CountDownLatch handOffLatch = new CountDownLatch(1);
            final CountDownLatch settledLatch = new CountDownLatch(1);
            engine.getFileReadPool().setReleaseObserver(new FileWindow.ReleaseObserver() {
                @Override
                public void onHandOff(FileWindow window) {
                    handOffLatch.countDown();
                }

                @Override
                public void onSettled(FileWindow window) {
                    settledLatch.countDown();
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT n, v FROM t", context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                try (
                        MemoryTracker tracker1 = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 2001, MemoryTrackerWorkload.QUERY);
                        SqlExecutionContextImpl own1 = new SqlExecutionContextImpl(engine, 2);
                        MemoryTracker tracker2 = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 2002, MemoryTrackerWorkload.QUERY);
                        SqlExecutionContextImpl own2 = new SqlExecutionContextImpl(engine, 2)
                ) {
                    own1.with(context.getSecurityContext(), null, null, -1, null);
                    own1.setMemoryTracker(tracker1);
                    own1.setQueryEngine(QueryEngine.BATCH);
                    own1.changePageFrameSizes(1_000_000, 1_000_000);

                    own2.with(context.getSecurityContext(), null, null, -1, null);
                    own2.setMemoryTracker(tracker2);
                    own2.setQueryEngine(QueryEngine.BATCH);
                    own2.changePageFrameSizes(1_000_000, 1_000_000);

                    // Execution 1: block on the first large ChunkWindow read, then close cursor1 to hand off the
                    // unsettled ChunkStorage (carrying generation G and heldScanBytes = 4.16 MB).
                    Assert.assertEquals(2, engine.getFileReadPool().getWorkerCount());
                    isGatingRead.set(true);
                    final TaskWait.Sink previousSink = TaskWait.enter(wait -> {
                    });
                    try (RecordCursor cursor1 = factory.getCursor(own1)) {
                        final ResultBatch result1 = Objects.requireNonNull(ResultBatch.of(cursor1));
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        while (readEntered.getCount() > 0) {
                            Assert.assertTrue("timed out waiting for gated read", System.nanoTime() < deadline);
                            final ResultBatch.Status st = result1.poll();
                            Assert.assertEquals(ResultBatch.Status.PENDING, st);
                            Os.pause();
                        }
                    } finally {
                        TaskWait.enter(previousSink);
                    }
                    tracker1.close();
                    Assert.assertTrue("expected async ChunkWindow hand-off", handOffLatch.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals("handed-off window must remain unsettled while read is gated", 1L, settledLatch.getCount());

                    // Execution 2 on the same factory (generation G + 2): start reading partition 0 and park workers
                    // waiting on Execution 2's heldRowGroupState, then release Execution 1's stale read.
                    try (RecordCursor cursor2 = factory.getCursor(own2)) {
                        final ResultBatch result2 = Objects.requireNonNull(ResultBatch.of(cursor2));
                        Assert.assertEquals(ResultBatch.Status.READY, poll(result2));
                        awaitDriversParked(pool);

                        allowReadFinish.countDown();
                        Assert.assertTrue("expected Execution 1 hand-off to settle", settledLatch.await(10, TimeUnit.SECONDS));

                        int rows = 0;
                        ResultBatch.Status status = ResultBatch.Status.READY;
                        while (status == ResultBatch.Status.READY) {
                            while (result2.remaining() > 0) {
                                result2.nextRow();
                                rows++;
                            }
                            status = poll(result2);
                        }
                        if (status == ResultBatch.Status.FAILED) {
                            throw result2.getFailure();
                        }
                        Assert.assertEquals(3 * 20_000, rows);
                    }
                    Assert.assertEquals(0L, tracker1.getUsed());
                    Assert.assertEquals(0L, tracker2.getUsed());
                } finally {
                    allowReadFinish.countDown();
                    engine.getFileReadPool().setReleaseObserver(null);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            engine.execute("DROP TABLE t", context);
        }, gatedConfig, LOG));
    }

    @Test
    public void testWindowOwnedMappingCopiedAndReleased() throws Exception {
        // Exercises WindowCopier when a column's mappingOwner is a PooledStorage (e.g. dictionary-listed rows over
        // compressed Parquet where WindowCopier copies window-owned mappings cleanly and releases the row group).
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
            final TestWorkerPool pool = new TestWorkerPool("map", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("""
                        CREATE TABLE wm (
                            x LONG,
                            k INT PARQUET(RLE_DICTIONARY),
                            v VARCHAR,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
                engine.execute("""
                        INSERT INTO wm
                        SELECT x, ((x - 1) / 200 % 200)::INT, rpad(x::VARCHAR, 180, '.'),
                            (((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000))::TIMESTAMP
                        FROM long_sequence(120_000)""", context);
                engine.execute("ALTER TABLE wm CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertMatchesLegacy(compiler, context,
                        "SELECT x, k, v FROM wm WHERE k = 7 AND x % 2 = 1 ORDER BY ts");
                assertMatchesLegacy(compiler, context,
                        "SELECT x, k, v FROM wm WHERE k IN (3, 7) AND length(v) >= 0 ORDER BY ts DESC");
                engine.execute("DROP TABLE wm", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testFanOutConcurrentWindowCopier() throws Exception {
        // Concurrent FanOutInput consumers sharing PooledStorage windows across 4 workers: verifies race-free
        // AtomicLong copyState budget accounting in WindowCopier and exact LEGACY results.
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("fanout", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 10, 10_000);
                final String[] queries = {
                        "WITH f AS (SELECT n, v FROM t WHERE n + length(v) < 250) " +
                                "SELECT count() c, sum(n) s FROM f UNION ALL SELECT count() c, max(n) s FROM f",
                        "WITH f AS (SELECT x, n, v FROM t WHERE n < 40) " +
                                "SELECT a.x, b.n, a.v FROM f a JOIN f b ON a.n = b.n WHERE a.x <= 50_000 ORDER BY a.x, b.n LIMIT 200"
                };
                for (String sql : queries) {
                    for (int run = 0; run < 3; run++) {
                        assertMatchesLegacy(compiler, context, sql);
                    }
                }
                engine.execute("DROP TABLE t", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testDenseWindowHeuristicConstantColumnAndNonMonotonicFanout() throws Exception {
        // Exercises WindowCopier's dense-window heuristic with:
        // (1) a constant leading projection column (must skip constant columns when picking sampleCol), and
        // (2) a join fan-out repeating the same input row multiple times (firstRow == lastRow && rowCount > 1,
        //     non-monotonic mapping — must not wrongly mark copyState stopped).
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final TestWorkerPool pool = new TestWorkerPool("heur", 2, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                createParquetTable(engine, context, 6, 20_000);
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("CREATE TABLE dup_dim AS (SELECT (x % 5)::INT id, x tag FROM long_sequence(50))", context);
                assertMatchesLegacy(compiler, context,
                        "SELECT 42 c, 'const' lbl, n, v FROM t WHERE n + length(v) < 250");
                assertMatchesLegacy(compiler, context,
                        "SELECT /*+ leading(t dup_dim) */ 7 c, t.x, t.n, t.v, dup_dim.tag " +
                                "FROM t JOIN dup_dim ON (t.n % 5)::INT = dup_dim.id WHERE t.n < 15 ORDER BY t.x, dup_dim.tag");
                engine.execute("DROP TABLE t", context);
                engine.execute("DROP TABLE dup_dim", context);
            }, configuration, LOG));
        }
    }

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, sql, actual);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, expected, actual);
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

    private static int countRows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        int rows = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getLong(0);
                rows++;
            }
        }
        return rows;
    }

    private static void createAllTypesParquetTable(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        context.setQueryEngine(QueryEngine.LEGACY);
        engine.execute("""
                CREATE TABLE all_types AS (
                    SELECT
                        x id,
                        (x % 50)::INT k,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 2 = 0) END b,
                        CASE WHEN x % 7 = 1 THEN NULL ELSE (x % 127)::BYTE END by,
                        CASE WHEN x % 7 = 2 THEN NULL ELSE (x % 1000)::SHORT END sh,
                        CASE WHEN x % 7 = 3 THEN NULL ELSE cast(65 + (x % 26) as CHAR) END ch,
                        CASE WHEN x % 7 = 4 THEN NULL ELSE (x - 5000)::INT END i,
                        CASE WHEN x % 7 = 5 THEN NULL ELSE (x * 1000000000L) END l,
                        CASE WHEN x % 7 = 6 THEN NULL ELSE (x::FLOAT / 3.0f) END f,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x::DOUBLE * 1.25 - 500.5) END d,
                        CASE WHEN x % 11 = 1 THEN NULL ELSE (x * 86_400_000L)::DATE END dt,
                        CASE WHEN x % 11 = 2 THEN NULL ELSE (x * 1_000L)::TIMESTAMP_NS END ts_ns,
                        CASE WHEN x % 11 = 3 THEN NULL ELSE ('sym_' || (x % 19))::SYMBOL END sym,
                        CASE WHEN x % 11 = 4 THEN NULL WHEN x % 11 = 5 THEN '' WHEN x % 11 = 9 THEN '😀_𝄞_' || x ELSE ('str_' || x || '_☃') END s,
                        CASE WHEN x % 11 = 6 THEN NULL WHEN x % 11 = 7 THEN ''::VARCHAR WHEN x % 11 = 10 THEN ('😀_𝄞_' || x || '_' || rpad('', 90, '.'))::VARCHAR ELSE ('vc_' || x || '_' || rpad('', 120, '.'))::VARCHAR END v,
                        CASE WHEN x % 11 = 8 THEN NULL ELSE rnd_bin(4, 24, 0) END bin,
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
                        ((x - 1) / 10_000 * 86_400_000_000L + (x - 1) % 10_000)::TIMESTAMP ts
                    FROM long_sequence(40_000)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """, context);
        engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
        engine.execute("CREATE TABLE dim AS (SELECT (x - 1)::INT id, 'lbl_' || x label, (x * 7) % 100 w FROM long_sequence(50))", context);
    }

    private static void createParquetTable(CairoEngine engine, SqlExecutionContext context, int days, int rowsPerDay) throws SqlException {
        context.setQueryEngine(QueryEngine.LEGACY);
        engine.execute("CREATE TABLE t AS (SELECT x, (x - 1) % " + rowsPerDay + " n, " +
                "rpad(x::VARCHAR, 200, '.')::VARCHAR v, " +
                "((x - 1) / " + rowsPerDay + " * 86_400_000_000L + (x - 1) % " + rowsPerDay + ")::TIMESTAMP ts " +
                "FROM long_sequence(" + (long) days * rowsPerDay + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
        context.changePageFrameSizes(1_000_000, 1_000_000);
        context.setQueryEngine(QueryEngine.BATCH);
    }

    private static ResultBatch.Status poll(ResultBatch result) {
        ResultBatch.Status status;
        while ((status = result.poll()) == ResultBatch.Status.PENDING) {
            Os.pause();
        }
        return status;
    }
}
