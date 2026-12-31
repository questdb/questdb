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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Decimals;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic tests covering small-LIMIT early-stop optimizations:
 * <ol>
 *     <li>Skipping {@code WindowCopier} sparse-column densification when {@code enoughRows <= BATCH_ROW_COUNT}.</li>
 *     <li>Capping morsel row limit, {@code OrderedGather} claim lookahead window, and progressive concurrency
 *     slow-start under small LIMIT, plus safe {@code Mode.LEADING} completion without infinite ramp loops.</li>
 *     <li>Clean early exit from {@code NativeRun.execute()} when {@code segment.isStopped()} becomes true,
 *     including cursor reuse, rewind, and small/large bind-variable transitions on the same compiled factory.</li>
 *     <li>Skipping dictionary descriptions for unused passthrough SYMBOL columns and non-dictionary SYMBOL reads.</li>
 *     <li>Edge cases: LIMIT 0/1/10/offset/boundaries/negative/backward, mixed native+Parquet partitions,
 *     empty/0-match tables, tight memory limit, and deferred row errors in discarded non-head morsels.</li>
 * </ol>
 */
public class BatchLimitEarlyStopTest extends AbstractCairoTest {

    private static final long BASE_2024_TS = 1_704_067_200_000_000L;

    @Test(timeout = 120_000)
    public void testModeLeadingDefaultSmallLimitDoesNotHang() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool("q24-leading", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("""
                    CREATE TABLE lead_wide AS (
                        SELECT
                            x id,
                            CASE WHEN x % 120 = 0 THEN ('https://www.google.com/search?q=' || x)::VARCHAR
                                 ELSE ('https://example.org/item/' || x)::VARCHAR END url,
                            ('sym_' || (x % 19))::SYMBOL sym0,
                            ('vc_' || (x % 2048))::VARCHAR vc0,
                            (x * 3)::LONG l0,
                            (x / 7.0)::DOUBLE d0,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);

            // Default smallDataShared=false enters Mode.LEADING on DriverSegment (launchedDriverCount==0, taskCount==0);
            // completing empty leading morsels must never spin in maybeRampUpSmallLimitDrivers() and must transition
            // cleanly to progressive Mode.PARALLEL when lead ends.
            final String[][] queryCases = {
                    {"SELECT * FROM lead_wide WHERE id > 170_000 AND url LIKE '%google%' ORDER BY ts LIMIT 10", expectedLeadWide(170_040, 120, 10)},
                    {"SELECT * FROM lead_wide WHERE id > 170_000 ORDER BY ts LIMIT 10", expectedLeadWide(170_001, 1, 10)},
                    {"SELECT * FROM lead_wide WHERE id = -1 ORDER BY ts LIMIT 10", expectedLeadWide(0, 1, 0)},
                    {"SELECT * FROM lead_wide WHERE url LIKE '%google%' ORDER BY ts LIMIT 10", expectedLeadWide(120, 120, 10)}
            };
            for (String[] qc : queryCases) {
                final String sql = qc[0];
                final String expected = qc[1];
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final StringSink actual = new StringSink();
                    long densifiedBytes = 0L;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final BatchExecution exec = bf.getOpenedExecutionForTesting();
                        final DriverSegment seg = exec.getSegmentForTesting(0);
                        Assert.assertNotNull(seg);
                        for (int i = 0, n = seg.getActiveDriverCount(); i < n; i++) {
                            densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                        }
                    }
                    TestUtils.assertEquals("Mode.LEADING default: " + sql, expected, actual);
                    Assert.assertEquals("small LIMIT must skip sparse densification: " + sql, 0L, densifiedBytes);
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testNativeRunEarlyStopExitsCleanlyAndReusesWithoutLeaks() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool("q24-early-stop", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            // 400_000 rows with 1% matches (4_000 matching rows) so bind-variable tests cross BATCH_ROW_COUNT (2048).
            db.execute("""
                    CREATE TABLE stop_t AS (
                        SELECT
                            x id,
                            CASE
                                WHEN x % 100 = 0 THEN ('https://www.google.com/search?q=' || x)::VARCHAR
                                ELSE ('https://example.org/page/' || x)::VARCHAR
                            END url,
                            ('sym_' || (x % 17))::SYMBOL s0,
                            ('cat_' || (x % 29))::SYMBOL s1,
                            (x * 1.5)::DOUBLE metric,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            // 1. Deterministic mid-batch early-stop test:
            // Under a 2 MiB query memory limit, a writing projection (`regexp_replace`) followed by a regex filter
            // runs inside a single NativeRun with small per-round slices (`FIRST_ROWS=32`, then `batch_bytes / row_bytes`).
            // Rows 1..10 match in round 1 (emitting all 10 rows to slot 0 on Step 1), whereas the 2 KiB non-matching rows
            // exceed NativePipelines' ROUNDS=64 budget per call and loop back to Step 2 inside NativeRun.execute().
            // Holding a peer worker ONLY on its 2nd step guarantees we never block morsel 0's 10 matching rows (even if
            // the peer claims morsel 0) and proves NativeRun breaks out cleanly on segment.stop() without timing out.
            final String pad = "x".repeat(2048);
            db.execute("CREATE TABLE stop_slow AS (SELECT x id, "
                    + "CASE WHEN x <= 10 THEN ('https://www.google.com/match/' || x)::VARCHAR "
                    + "ELSE ('https://other.invalid/" + pad + "/' || x)::VARCHAR END url, "
                    + "('sym_' || (x % 17))::SYMBOL s0, "
                    + "timestamp_sequence('2024-01-01', 100_000L) ts "
                    + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            final String slowRegexSql = "SELECT id, rewritten, s0, ts "
                    + "FROM (SELECT id, regexp_replace(url, 'x', 'y') rewritten, s0, ts FROM stop_slow) "
                    + "WHERE rewritten ~ 'google.*match' ORDER BY ts LIMIT 10";
            final String expectedSlow = expectedStopSlow();

            final AtomicInteger nativeSteps = new AtomicInteger();
            final AtomicBoolean isPeerHeld = new AtomicBoolean();
            final AtomicBoolean isPeerReleasedInTime = new AtomicBoolean();
            final AtomicReference<Thread> heldPeerThread = new AtomicReference<>();
            final AtomicInteger stepsOnHeldPeerAfterRelease = new AtomicInteger();
            final CountDownLatch peerMidBatch = new CountDownLatch(1);
            final CountDownLatch segmentStopped = new CountDownLatch(1);
            final Thread owner = Thread.currentThread();
            final ThreadLocal<int[]> peerStepCounts = ThreadLocal.withInitial(() -> new int[1]);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            db.getBatchTestHooks().setSmallDataShared(true);
            db.getBatchTestHooks().setNativeStepObserver(() -> {
                nativeSteps.incrementAndGet();
                final Thread current = Thread.currentThread();
                if (current == owner) {
                    try {
                        peerMidBatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return;
                }
                if (current == heldPeerThread.get() && segmentStopped.getCount() == 0) {
                    stepsOnHeldPeerAfterRelease.incrementAndGet();
                    return;
                }
                // Only hold on step >= 2 of a peer worker: morsel 0 finishes all 10 matches in step 1 (first 32 rows),
                // so step >= 2 is guaranteed to belong to a non-head ahead morsel.
                if (++peerStepCounts.get()[0] == 2 && isPeerHeld.compareAndSet(false, true)) {
                    heldPeerThread.set(current);
                    peerMidBatch.countDown();
                    try {
                        isPeerReleasedInTime.set(segmentStopped.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            try {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(slowRegexSql, ctx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals("mid-batch stop pass1", expectedSlow, pass1);
                        // BatchLimit(10) has already called DriverSegment.stop() before cursor.close().
                        // Release the held peer worker now so it hits NativeRun's isStopped check and exits cleanly.
                        Assert.assertTrue("expected peer worker mid-batch (step 2) inside NativeRun", peerMidBatch.await(5, TimeUnit.SECONDS));
                        segmentStopped.countDown();
                    }
                    Assert.assertTrue("held peer must be released by segment.stop(), not timeout", isPeerReleasedInTime.get());
                    Assert.assertEquals(
                            "held peer worker must break out of NativeRun immediately after segment.stop()",
                            0,
                            stepsOnHeldPeerAfterRelease.get()
                    );

                    // Reuse and rewind the same compiled factory after the forced mid-batch early stop.
                    db.getBatchTestHooks().setNativeStepObserver(null);
                    for (int iter = 0; iter < 2; iter++) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink pass1 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                            TestUtils.assertEquals("reuse iter=" + iter + " pass1", expectedSlow, pass1);

                            cursor.toTop();
                            final StringSink pass2 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                            TestUtils.assertEquals("reuse iter=" + iter + " pass2", expectedSlow, pass2);
                        }
                    }
                }
                Assert.assertTrue("expected NativeRun steps to execute", nativeSteps.get() > 0);
            } finally {
                segmentStopped.countDown();
                db.getBatchTestHooks().setNativeStepObserver(null);
                db.getBatchTestHooks().setSmallDataShared(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 2. Bind variable transitioning small <-> large LIMIT (> BATCH_ROW_COUNT = 2048) on the SAME compiled factory
            // in default production mode (smallDataShared = false, regex predicate enters Mode.PARALLEL immediately).
            // Verifies claimWindow (2 <-> full), morselRowLimit, and sparse densification all reset cleanly across executions.
            final String bindSql = "SELECT id, url, s0, s1, metric, ts FROM stop_t WHERE url ~ 'google' ORDER BY ts LIMIT $1";
            final int[] limits = {10, 2_500, 5, 3_000, 1};
            final String[] expectedByLimit = new String[limits.length];
            for (int i = 0; i < limits.length; i++) {
                expectedByLimit[i] = expectedStopT(limits[i]);
            }
            ctx.setQueryEngine(QueryEngine.BATCH);
            ctx.getBindVariableService().clear();
            ctx.getBindVariableService().setInt(0, limits[0]);
            try (RecordCursorFactory factory = compiler.compile(bindSql, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                for (int i = 0; i < limits.length; i++) {
                    final int limit = limits[i];
                    final boolean isSmallLimit = limit <= BatchRuntime.BATCH_ROW_COUNT;
                    ctx.getBindVariableService().setInt(0, limit);
                    final StringSink actual = new StringSink();
                    long densifiedBytes = 0L;
                    int activeDrivers;
                    int claimWindow;
                    int morselRowLimit;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final BatchExecution exec = bf.getOpenedExecutionForTesting();
                        final DriverSegment seg = exec.getSegmentForTesting(0);
                        Assert.assertNotNull(seg);
                        activeDrivers = seg.getActiveDriverCount();
                        claimWindow = BatchTestHooks.getSegmentClaimWindow(seg);
                        morselRowLimit = BatchTestHooks.getSegmentMorselRowLimit(seg);
                        for (int d = 0; d < activeDrivers; d++) {
                            densifiedBytes += seg.getDriverForTesting(d).getWindowDensifiedBytesForTesting();
                        }
                    }
                    TestUtils.assertEquals("bind limit=" + limit, expectedByLimit[i], actual);
                    if (isSmallLimit) {
                        Assert.assertEquals("small bind limit must skip densification [limit=" + limit + ']', 0L, densifiedBytes);
                        Assert.assertTrue(
                                "small bind limit must cap morselRowLimit [limit=" + limit + ", actual=" + morselRowLimit + ']',
                                morselRowLimit <= SegmentInput.MIN_MORSEL_ROWS
                        );
                        Assert.assertEquals(
                                "small bind limit must bound claimWindow [limit=" + limit + ']',
                                2,
                                claimWindow
                        );
                    } else {
                        Assert.assertTrue(
                                "large bind limit must restore full claimWindow [limit=" + limit + ", window=" + claimWindow + ", drivers=" + activeDrivers + ']',
                                claimWindow >= 2 * activeDrivers
                        );
                        Assert.assertTrue(
                                "large bind limit must restore unsliced morselRowLimit [limit=" + limit + ", actual=" + morselRowLimit + ']',
                                morselRowLimit > SegmentInput.MIN_MORSEL_ROWS
                        );
                        Assert.assertTrue(
                                "large bind limit must restore sparse densification [limit=" + limit + ']',
                                densifiedBytes > 0L
                        );
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testSmallLimitEdgeCasesAndDeferredRowErrors() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("q24-edges", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            // 120_000 rows * 100_000 us = 12_000 s = 3h20m -> 4 hourly partitions (00:00, 01:00, 02:00, 03:00).
            db.execute("""
                    CREATE TABLE edge_t AS (
                        SELECT
                            x id,
                            CASE
                                WHEN x % 97 = 0 THEN ('https://www.google.com/item/' || x)::VARCHAR
                                WHEN x % 13 = 0 THEN NULL
                                ELSE ('https://other.invalid/path/' || x)::VARCHAR
                            END url,
                            CASE WHEN x = 80_000 THEN 0 ELSE 1 END::DECIMAL(4, 0) denom_late,
                            CASE WHEN x = 97 * 5 THEN 0 ELSE 1 END::DECIMAL(4, 0) denom_early,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('sym_' || (x % 23))::SYMBOL END sym,
                            (x * 2)::LONG v,
                            timestamp_sequence('2024-01-01', 100_000L) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);

            db.execute("CREATE TABLE empty_t (id LONG, url VARCHAR, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", ctx);

            // Convert the first 2 hourly partitions to Parquet, leaving 2 native partitions so mixed execution is verified.
            db.execute("ALTER TABLE edge_t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02:00:00'", ctx);
            assertHasMixedNativeAndParquetPartitions(compiler, ctx, "edge_t");

            final int edgeMatches = 120_000 / 97; // 1237 rows: x = 97 * k, k = 1..1237
            final String expectedEdge10 = expectedEdgeRows(1, 10, false, false);
            final String expectedEdgeAll = expectedEdgeRows(1, edgeMatches, false, false);
            final String expectedEdgeLast10 = expectedEdgeRows(edgeMatches - 9, edgeMatches, false, false);
            final String expectedEdgeDesc10 = expectedEdgeRows(edgeMatches - 9, edgeMatches, true, false);
            final String expectedEdgeDeferred10 = expectedEdgeRows(1, 10, false, true);
            final String expectedEdgeIdUrl5 = expectedEdgeIdUrl(5);

            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                final String[][] queryCases = {
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 0", expectedEdgeRows(1, 0, false, false)},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 1", expectedEdgeRows(1, 1, false, false)},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 10", expectedEdge10},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 10, 20", expectedEdgeRows(11, 20, false, false)},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 2048", expectedEdgeAll},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 2049", expectedEdgeAll},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT -10", expectedEdgeLast10},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT -20, -10", expectedEdgeRows(edgeMatches - 19, edgeMatches - 10, false, false)},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts DESC LIMIT 10", expectedEdgeDesc10},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts DESC LIMIT 10, 20", expectedEdgeRows(edgeMatches - 19, edgeMatches - 10, true, false)},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%nonexistent_needle%' ORDER BY ts LIMIT 10", expectedEdgeRows(1, 0, false, false)},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' AND id <= 300 ORDER BY ts LIMIT 10", expectedEdgeRows(1, 3, false, false)},
                        {"SELECT id, url, sym, ts FROM empty_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 10", "id\turl\tsym\tts\n"},
                        // Deferred row error in a discarded non-head morsel (x = 80_000 is in native partition 2).
                        {"SELECT id, 10::DECIMAL(4, 0) / denom_late q, url, sym, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 10", expectedEdgeDeferred10},
                        {"SELECT id, 10::DECIMAL(4, 0) / denom_late q, url, sym, ts FROM edge_t WHERE url ~ 'google' ORDER BY ts LIMIT 10", expectedEdgeDeferred10}
                };
                for (String[] qc : queryCases) {
                    assertBatchResult(compiler, ctx, qc[0], qc[1], readMode);
                }

                // Error within the first 10 matching rows (x = 97 * 5 = 485) must raise division-by-zero,
                // and a subsequent query must continue cleanly with zero leaks.
                final String failingSql = "SELECT id, 10::DECIMAL(4, 0) / denom_early q, url FROM edge_t WHERE url ~ 'google' ORDER BY ts LIMIT 10";
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(failingSql, ctx).getRecordCursorFactory()) {
                    Assert.assertThrows(CairoException.class, () -> rows(factory, ctx));
                }
                assertBatchResult(compiler, ctx, "SELECT id, url FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 5", expectedEdgeIdUrl5, readMode);

                // Tight memory limit (6 MiB, below OrderedGather's 16 MiB default slot limit while fitting
                // Parquet row-group decode across the 5 projected columns) for BATCH under small, large, and
                // negative LIMIT across mixed Parquet + native partitions.
                final String[][] tightCases = {
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url ~ 'google' ORDER BY ts LIMIT 10", expectedEdge10},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 2049", expectedEdgeAll},
                        {"SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT -10", expectedEdgeLast10}
                };
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
                try {
                    for (String[] tc : tightCases) {
                        final String actual = rows(compiler, ctx, QueryEngine.BATCH, tc[0]);
                        TestUtils.assertEquals("tight 6MiB [" + readMode + "] " + tc[0], tc[1], actual);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }

            // Single-threaded execution parity as well.
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            try (SqlExecutionContextImpl oneThread = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                assertBatchResult(compiler, oneThread, "SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts LIMIT 10", expectedEdge10, "1T");
                assertBatchResult(compiler, oneThread, "SELECT id, url, sym, v, ts FROM edge_t WHERE url LIKE '%google%' ORDER BY ts DESC LIMIT 10", expectedEdgeDesc10, "1T");
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testUnusedPassthroughSymbolColumnsAndReusedNativeRun() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool("q24-symbols", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            // 80_000 rows * 200_000 us = 16_000 s = 4h26m -> 5 hourly partitions.
            db.execute("""
                    CREATE TABLE sym_wide AS (
                        SELECT
                            x id,
                            CASE WHEN x % 50 = 0 THEN ('https://google.com/r/' || x)::VARCHAR ELSE ('https://site.net/' || x)::VARCHAR END url,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('s0_' || (x % 13))::SYMBOL END s0,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE ('s1_☃_' || (x % 17))::SYMBOL END s1,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('s2_😀_' || (x % 19))::SYMBOL END s2,
                            ('s3_' || (x % 23))::SYMBOL s3,
                            ('s4_' || (x % 29))::SYMBOL s4,
                            ('s5_' || (x % 31))::SYMBOL s5,
                            ('s6_' || (x % 37))::SYMBOL s6,
                            ('s7_' || (x % 41))::SYMBOL s7,
                            ('s8_' || (x % 43))::SYMBOL s8,
                            ('s9_' || (x % 47))::SYMBOL s9,
                            timestamp_sequence('2024-01-01', 200_000L) ts
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", ctx);

            // Convert 2 hourly partitions to Parquet and leave 3 native partitions.
            db.execute("ALTER TABLE sym_wide CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02:00:00'", ctx);
            assertHasMixedNativeAndParquetPartitions(compiler, ctx, "sym_wide");

            final String[][] queryCases = {
                    // All 10 SYMBOL columns are passthrough (none read by filter) across Parquet (ASC) and native (DESC) partitions.
                    {"SELECT * FROM sym_wide WHERE url LIKE '%google%' ORDER BY ts LIMIT 10", expectedSymWideSelect(false, false, false, 10)},
                    {"SELECT * FROM sym_wide WHERE url LIKE '%google%' ORDER BY ts DESC LIMIT 10", expectedSymWideSelect(true, false, false, 10)},
                    {"SELECT * FROM sym_wide WHERE url ~ 'google' ORDER BY ts LIMIT 10", expectedSymWideSelect(false, false, false, 10)},
                    // One SYMBOL column read by filter, 9 SYMBOL columns passthrough.
                    {"SELECT * FROM sym_wide WHERE s0 = 's0_3' AND url LIKE '%google%' ORDER BY ts LIMIT 10", expectedSymWideSelect(false, true, false, 10)},
                    {"SELECT * FROM sym_wide WHERE s2 IS NOT NULL AND url LIKE '%google%' ORDER BY ts DESC LIMIT 15", expectedSymWideSelect(true, false, true, 15)},
                    // Fused GroupPush reading SYMBOL key without dictionary text access (isDictionaryNeeded = false) over mixed partitions.
                    {"SELECT s0, count() c FROM sym_wide WHERE url LIKE '%google%' GROUP BY s0 ORDER BY s0", expectedSymWideGroup(false)},
                    // Fused GroupPush reading SYMBOL with dictionary text access (min/max on SYMBOL) over mixed partitions.
                    {"SELECT s0, min(s1) m1, max(s2) m2 FROM sym_wide WHERE url LIKE '%google%' GROUP BY s0 ORDER BY s0", expectedSymWideGroup(true)}
            };
            // Compile each query once and reuse the factory across multiple getCursor() + toTop() executions.
            ctx.setQueryEngine(QueryEngine.BATCH);
            for (String[] qc : queryCases) {
                final String sql = qc[0];
                final String expected = qc[1];
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    for (int iter = 0; iter < 2; iter++) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink pass1 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                            TestUtils.assertEquals("reuse iter=" + iter + " pass1: " + sql, expected, pass1);

                            cursor.toTop();
                            final StringSink pass2 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                            TestUtils.assertEquals("reuse iter=" + iter + " pass2: " + sql, expected, pass2);
                        }
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testWideTableLikeOrderByLimit10SkipsDensificationAndBoundsLookahead() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final TestWorkerPool pool = new TestWorkerPool("q24-wide", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            final StringBuilder ddl = new StringBuilder();
            ddl.append("CREATE TABLE hits_wide AS (SELECT x id, ");
            ddl.append("CASE WHEN x % 120 = 0 THEN ('https://www.google.com/search?q=' || x)::VARCHAR ");
            ddl.append("WHEN x % 17 = 0 THEN NULL ELSE ('https://news.example.com/article/' || x)::VARCHAR END url, ");
            for (int i = 0; i < 6; i++) {
                ddl.append("CASE WHEN x % ").append(11 + i).append(" = 0 THEN NULL ELSE ('sym").append(i)
                        .append("_' || (x % ").append(13 + i * 2).append("))::SYMBOL END sym").append(i).append(", ");
            }
            for (int i = 0; i < 8; i++) {
                ddl.append("('vc").append(i).append("_payload_' || (x % 4096))::VARCHAR vc").append(i).append(", ");
            }
            for (int i = 0; i < 4; i++) {
                ddl.append("('str").append(i).append("_' || (x % 1024)) str").append(i).append(", ");
            }
            for (int i = 0; i < 12; i++) {
                ddl.append("(x * ").append(i + 1).append(")::LONG l").append(i).append(", ");
            }
            for (int i = 0; i < 8; i++) {
                ddl.append("(x / ").append(i + 2.0).append(")::DOUBLE d").append(i).append(", ");
            }
            ddl.append("(x % 2 = 0) flag, (x % 100)::INT code, (x / 100.0)::DECIMAL(18, 2) dec_col, ");
            ddl.append("ARRAY[x::DOUBLE, (x + 1)::DOUBLE] arr_col, ");
            ddl.append("timestamp_sequence('2024-01-01', 100_000L) ts ");
            ddl.append("FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            db.execute(ddl.toString(), ctx);

            // Add a column top on the wide native table.
            db.execute("ALTER TABLE hits_wide ADD COLUMN late_top LONG", ctx);

            // 1. Wide SELECT * WHERE url ~ 'google' ORDER BY ts LIMIT 10 (regex forces immediate Mode.PARALLEL + OrderedGather).
            final String q24Regex = "SELECT * FROM hits_wide WHERE url ~ 'google' ORDER BY ts LIMIT 10";
            final String q24Like = "SELECT * FROM hits_wide WHERE url LIKE '%google%' ORDER BY ts LIMIT 10";
            final String expectedTop10 = expectedHitsWideFull(120, 10);
            final String expectedRegex = expectedTop10;
            final String expectedLike = expectedTop10;

            // 1a. Default production mode (smallDataShared = false):
            // Regex filter (`hasCostlyRows = true`) enters Mode.PARALLEL immediately with progressive slow-start
            // (2 initial drivers, claimWindow = 2, morselRowLimit <= 16_384, zero sparse densification).
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(q24Regex, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actual = new StringSink();
                long densifiedBytes = 0L;
                int activeDrivers;
                int claimWindow;
                int launchedDrivers;
                int morselRowLimit;
                int claimedCount;
                final PlanAnalysis ev;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    final BatchExecution exec = bf.getOpenedExecutionForTesting();
                    final DriverSegment seg = exec.getSegmentForTesting(0);
                    Assert.assertNotNull(seg);
                    activeDrivers = seg.getActiveDriverCount();
                    Assert.assertTrue("expected parallel drivers for " + q24Regex, activeDrivers > 1);
                    Assert.assertTrue("expected OrderedGather for " + q24Regex, BatchTestHooks.isOrderedGather(seg));
                    claimWindow = BatchTestHooks.getSegmentClaimWindow(seg);
                    launchedDrivers = BatchTestHooks.getSegmentLaunchedDriverCount(seg);
                    morselRowLimit = BatchTestHooks.getSegmentMorselRowLimit(seg);
                    claimedCount = BatchTestHooks.getSegmentClaimedCount(seg);
                    for (int i = 0; i < activeDrivers; i++) {
                        densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                    }
                    ev = metrics.metrics();
                }
                TestUtils.assertEquals(q24Regex, expectedRegex, actual);
                Assert.assertEquals("small LIMIT must skip sparse densification: " + q24Regex, 0L, densifiedBytes);
                Assert.assertEquals("mmap small LIMIT must not write windowCopiedBytes: " + q24Regex, 0L, ev.getMetric(Metric.WINDOW_COPIED_BYTES));
                Assert.assertTrue(
                        "morselRowLimit must be capped at MIN_MORSEL_ROWS [actual=" + morselRowLimit + ']',
                        morselRowLimit <= SegmentInput.MIN_MORSEL_ROWS
                );
                Assert.assertEquals(
                        "progressive slow-start must probe with 2 drivers when first morsel fills LIMIT 10",
                        2,
                        launchedDrivers
                );
                Assert.assertEquals(
                        "OrderedGather claimWindow must start at 2 under progressive slow-start",
                        2,
                        claimWindow
                );
                Assert.assertTrue(
                        "claimed morsels must stay tightly bounded under slow-start LIMIT 10 [claimed=" + claimedCount + ']',
                        claimedCount <= 3
                );
            }

            // Verify progressive concurrency ramps up past initial 2 drivers when matches only appear deep in the table.
            final String lateMatchSql = "SELECT * FROM hits_wide WHERE id > 170_000 AND url ~ 'google' ORDER BY ts LIMIT 10";
            final String expectedLate = expectedHitsWideFull(170_040, 10);
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(lateMatchSql, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actual = new StringSink();
                long densifiedBytes = 0L;
                int activeDrivers;
                int launchedDrivers;
                int claimWindow;
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    final BatchExecution exec = bf.getOpenedExecutionForTesting();
                    final DriverSegment seg = exec.getSegmentForTesting(0);
                    Assert.assertNotNull(seg);
                    activeDrivers = seg.getActiveDriverCount();
                    launchedDrivers = BatchTestHooks.getSegmentLaunchedDriverCount(seg);
                    claimWindow = BatchTestHooks.getSegmentClaimWindow(seg);
                    for (int i = 0; i < activeDrivers; i++) {
                        densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                    }
                }
                TestUtils.assertEquals(lateMatchSql, expectedLate, actual);
                Assert.assertEquals("late-match small LIMIT must still skip sparse densification", 0L, densifiedBytes);
                Assert.assertTrue(
                        "progressive slow-start must ramp up past initial 2 drivers on deep scans [launched=" + launchedDrivers + ", active=" + activeDrivers + ']',
                        launchedDrivers > 2 && launchedDrivers <= activeDrivers
                );
                Assert.assertEquals("ramped OrderedGather claimWindow must match launchedDrivers", launchedDrivers, claimWindow);
            }

            // A 0-match deep scan over all partitions ramps all the way up to activeDriverCount.
            final String zeroMatchSql = "SELECT * FROM hits_wide WHERE url ~ 'nonexistent_deep_needle' ORDER BY ts LIMIT 10";
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(zeroMatchSql, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                int activeDrivers;
                int launchedDrivers;
                int claimWindow;
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertFalse(cursor.hasNext());
                    final BatchExecution exec = bf.getOpenedExecutionForTesting();
                    final DriverSegment seg = exec.getSegmentForTesting(0);
                    Assert.assertNotNull(seg);
                    activeDrivers = seg.getActiveDriverCount();
                    launchedDrivers = BatchTestHooks.getSegmentLaunchedDriverCount(seg);
                    claimWindow = BatchTestHooks.getSegmentClaimWindow(seg);
                }
                Assert.assertEquals("0-match deep scan must ramp up to all drivers", activeDrivers, launchedDrivers);
                Assert.assertEquals("0-match deep scan claimWindow must reach activeDriverCount", activeDrivers, claimWindow);
            }

            // 1b. With smallDataShared = true, all drivers launch immediately per BatchTestHooks contract while still
            // skipping sparse densification, capping morselRowLimit, and bounding claimWindow at activeDriverCount.
            db.getBatchTestHooks().setSmallDataShared(true);
            try {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(q24Like, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                    final StringSink actual = new StringSink();
                    long densifiedBytes = 0L;
                    int activeDrivers;
                    int claimWindow;
                    int launchedDrivers;
                    int morselRowLimit;
                    final PlanAnalysis ev;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final BatchExecution exec = bf.getOpenedExecutionForTesting();
                        final DriverSegment seg = exec.getSegmentForTesting(0);
                        Assert.assertNotNull(seg);
                        activeDrivers = seg.getActiveDriverCount();
                        Assert.assertTrue("expected parallel drivers for " + q24Like, activeDrivers > 1);
                        Assert.assertTrue("expected OrderedGather for " + q24Like, BatchTestHooks.isOrderedGather(seg));
                        claimWindow = BatchTestHooks.getSegmentClaimWindow(seg);
                        launchedDrivers = BatchTestHooks.getSegmentLaunchedDriverCount(seg);
                        morselRowLimit = BatchTestHooks.getSegmentMorselRowLimit(seg);
                        for (int i = 0; i < activeDrivers; i++) {
                            densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                        }
                        ev = metrics.metrics();
                    }
                    TestUtils.assertEquals(q24Like, expectedLike, actual);
                    Assert.assertEquals("small LIMIT must skip sparse densification: " + q24Like, 0L, densifiedBytes);
                    Assert.assertEquals("mmap small LIMIT must not write windowCopiedBytes: " + q24Like, 0L, ev.getMetric(Metric.WINDOW_COPIED_BYTES));
                    Assert.assertTrue(
                            "morselRowLimit must be capped at MIN_MORSEL_ROWS [actual=" + morselRowLimit + ']',
                            morselRowLimit <= SegmentInput.MIN_MORSEL_ROWS
                    );
                    Assert.assertEquals("smallDataShared must launch all drivers", activeDrivers, launchedDrivers);
                    Assert.assertEquals("small LIMIT claimWindow under smallDataShared must be bounded at activeDriverCount", activeDrivers, claimWindow);
                }
            } finally {
                db.getBatchTestHooks().setSmallDataShared(false);
            }

            // 2. Default path (without smallDataShared) also matches expected output and skips densification.
            assertBatchResult(compiler, ctx, q24Like, expectedLike, "mmap-default");
            assertBatchResult(compiler, ctx, q24Regex, expectedRegex, "mmap-default-regex");

            // 3. Large LIMIT (> BATCH_ROW_COUNT) keeps full OrderedGather lookahead and still densifies sparse narrow scans.
            final String largeLimitSql = "SELECT id, url, sym0, l0, d0, ts FROM hits_wide WHERE url LIKE '%google%' ORDER BY ts LIMIT "
                    + (BatchRuntime.BATCH_ROW_COUNT + 500);
            final String expectedLarge = expectedHitsWideNarrow(BatchRuntime.BATCH_ROW_COUNT + 500);
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(largeLimitSql, ctx).getRecordCursorFactory()) {
                final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                final StringSink actual = new StringSink();
                long densifiedBytes = 0L;
                int activeDrivers;
                int claimWindow;
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    final BatchExecution exec = bf.getOpenedExecutionForTesting();
                    final DriverSegment seg = exec.getSegmentForTesting(0);
                    Assert.assertNotNull(seg);
                    activeDrivers = seg.getActiveDriverCount();
                    Assert.assertTrue("expected parallel drivers for large LIMIT", activeDrivers > 1);
                    claimWindow = BatchTestHooks.getSegmentClaimWindow(seg);
                    for (int i = 0; i < activeDrivers; i++) {
                        densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                    }
                }
                TestUtils.assertEquals(largeLimitSql, expectedLarge, actual);
                Assert.assertTrue(
                        "large LIMIT (> BATCH_ROW_COUNT) should retain full OrderedGather lookahead [window=" + claimWindow + ", drivers=" + activeDrivers + ']',
                        claimWindow >= 2 * activeDrivers
                );
                Assert.assertTrue("large LIMIT sparse scan should still densify", densifiedBytes > 0L);
            }

            // 4. Unordered small LIMIT (ReadyGather, no ORDER BY) also skips densification and caps morselRowLimit.
            final String unorderedSql = "SELECT * FROM hits_wide WHERE url ~ 'google' LIMIT 10";
            db.getBatchTestHooks().setSmallDataShared(true);
            try {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(unorderedSql, ctx).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory bf = (BatchRecordCursorFactory) factory.getBaseFactory();
                    int rowCount = 0;
                    long densifiedBytes = 0L;
                    int morselRowLimit;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            rowCount++;
                        }
                        final BatchExecution exec = bf.getOpenedExecutionForTesting();
                        final DriverSegment seg = exec.getSegmentForTesting(0);
                        Assert.assertNotNull(seg);
                        morselRowLimit = BatchTestHooks.getSegmentMorselRowLimit(seg);
                        for (int i = 0, n = seg.getActiveDriverCount(); i < n; i++) {
                            densifiedBytes += seg.getDriverForTesting(i).getWindowDensifiedBytesForTesting();
                        }
                    }
                    Assert.assertEquals(10, rowCount);
                    Assert.assertEquals("unordered small LIMIT must skip sparse densification", 0L, densifiedBytes);
                    Assert.assertTrue(
                            "unordered small LIMIT must cap morselRowLimit [actual=" + morselRowLimit + ']',
                            morselRowLimit <= SegmentInput.MIN_MORSEL_ROWS
                    );
                }
            } finally {
                db.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    private static void assertHasMixedNativeAndParquetPartitions(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String tableName
    ) throws SqlException {
        final String out = rows(
                compiler,
                ctx,
                QueryEngine.BATCH,
                "SELECT isParquet, count() c FROM table_partitions('" + tableName + "') GROUP BY isParquet ORDER BY isParquet"
        );
        Assert.assertTrue("expected both native and Parquet partitions for " + tableName + ":\n" + out, out.contains("false\t") && out.contains("true\t"));
    }

    private static void assertBatchResult(SqlCompiler compiler, SqlExecutionContext ctx, String sql, String expected, String tag) throws SqlException {
        final String actual = rows(compiler, ctx, QueryEngine.BATCH, sql);
        TestUtils.assertEquals(tag + ": " + sql, expected, actual);
    }

    private static String expectedEdgeIdUrl(int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\turl\n");
        for (int k = 1; k <= limit; k++) {
            final long x = 97L * k;
            sink.put(x).put("\thttps://www.google.com/item/").put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedEdgeRows(int kLo, int kHi, boolean isDesc, boolean hasQuotient) {
        final StringSink sink = new StringSink();
        sink.put(hasQuotient ? "id\tq\turl\tsym\tts\n" : "id\turl\tsym\tv\tts\n");
        if (kLo <= kHi) {
            final int start = isDesc ? kHi : kLo;
            final int step = isDesc ? -1 : 1;
            for (int k = start; isDesc ? k >= kLo : k <= kHi; k += step) {
                final long x = 97L * k;
                sink.put(x).put('\t');
                if (hasQuotient) {
                    sink.put("10\t");
                }
                sink.put("https://www.google.com/item/").put(x).put('\t');
                if (x % 11 != 0) {
                    sink.put("sym_").put(x % 23);
                }
                sink.put('\t');
                if (!hasQuotient) {
                    sink.put(x * 2L).put('\t');
                }
                MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 100_000L);
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedHitsWideFull(int firstX, int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\turl");
        for (int i = 0; i < 6; i++) {
            sink.put("\tsym").put(i);
        }
        for (int i = 0; i < 8; i++) {
            sink.put("\tvc").put(i);
        }
        for (int i = 0; i < 4; i++) {
            sink.put("\tstr").put(i);
        }
        for (int i = 0; i < 12; i++) {
            sink.put("\tl").put(i);
        }
        for (int i = 0; i < 8; i++) {
            sink.put("\td").put(i);
        }
        sink.put("\tflag\tcode\tdec_col\tarr_col\tts\tlate_top\n");
        for (int r = 0; r < limit; r++) {
            final long x = firstX + r * 120L;
            sink.put(x).put("\thttps://www.google.com/search?q=").put(x);
            for (int i = 0; i < 6; i++) {
                sink.put('\t');
                if (x % (11 + i) != 0) {
                    sink.put("sym").put(i).put('_').put(x % (13 + i * 2));
                }
            }
            for (int i = 0; i < 8; i++) {
                sink.put("\tvc").put(i).put("_payload_").put(x % 4096);
            }
            for (int i = 0; i < 4; i++) {
                sink.put("\tstr").put(i).put('_').put(x % 1024);
            }
            for (int i = 0; i < 12; i++) {
                sink.put('\t').put(x * (i + 1));
            }
            for (int i = 0; i < 8; i++) {
                sink.put('\t').put(x / (i + 2.0));
            }
            sink.put('\t').put(x % 2 == 0);
            sink.put('\t').put((int) (x % 100));
            sink.put('\t');
            Decimals.append(x, 18, 2, sink);
            sink.put("\t[").put((double) x).put(',').put((double) (x + 1)).put("]\t");
            MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 100_000L);
            sink.put("\tnull\n");
        }
        return sink.toString();
    }

    private static String expectedHitsWideNarrow(int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\turl\tsym0\tl0\td0\tts\n");
        final int maxMatches = 200_000 / 120;
        final int count = Math.min(limit, maxMatches);
        for (int r = 1; r <= count; r++) {
            final long x = r * 120L;
            sink.put(x).put("\thttps://www.google.com/search?q=").put(x).put('\t');
            if (x % 11 != 0) {
                sink.put("sym0_").put(x % 13);
            }
            sink.put('\t').put(x).put('\t').put(x / 2.0).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 100_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedLeadWide(int firstX, int step, int count) {
        final StringSink sink = new StringSink();
        sink.put("id\turl\tsym0\tvc0\tl0\td0\tts\n");
        for (int i = 0; i < count; i++) {
            final long x = firstX + (long) i * step;
            sink.put(x).put('\t')
                    .put(x % 120 == 0 ? "https://www.google.com/search?q=" : "https://example.org/item/").put(x)
                    .put("\tsym_").put(x % 19)
                    .put("\tvc_").put(x % 2048)
                    .put('\t').put(x * 3L)
                    .put('\t').put(x / 7.0)
                    .put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 100_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedStopSlow() {
        final StringSink sink = new StringSink();
        sink.put("id\trewritten\ts0\tts\n");
        for (long x = 1; x <= 10; x++) {
            sink.put(x).put("\thttps://www.google.com/match/").put(x)
                    .put("\tsym_").put(x % 17).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 100_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedStopT(int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\turl\ts0\ts1\tmetric\tts\n");
        for (int k = 1; k <= limit; k++) {
            final long x = k * 100L;
            sink.put(x).put("\thttps://www.google.com/search?q=").put(x)
                    .put("\tsym_").put(x % 17)
                    .put("\tcat_").put(x % 29)
                    .put('\t').put(x * 1.5).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 100_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedSymWideGroup(boolean isMinMax) {
        long nullCount = 0;
        String nullMin1 = null;
        String nullMax2 = null;
        final TreeMap<String, long[]> counts = new TreeMap<>();
        final TreeMap<String, String[]> minMax = new TreeMap<>();
        for (long x = 50; x <= 80_000; x += 50) {
            final String s0 = x % 7 == 0 ? null : "s0_" + (x % 13);
            final String s1 = x % 9 == 0 ? null : "s1_☃_" + (x % 17);
            final String s2 = x % 11 == 0 ? null : "s2_😀_" + (x % 19);
            if (s0 == null) {
                nullCount++;
                if (s1 != null && (nullMin1 == null || s1.compareTo(nullMin1) < 0)) {
                    nullMin1 = s1;
                }
                if (s2 != null && (nullMax2 == null || s2.compareTo(nullMax2) > 0)) {
                    nullMax2 = s2;
                }
            } else {
                counts.computeIfAbsent(s0, _ -> new long[1])[0]++;
                final String[] mm = minMax.computeIfAbsent(s0, _ -> new String[2]);
                if (s1 != null && (mm[0] == null || s1.compareTo(mm[0]) < 0)) {
                    mm[0] = s1;
                }
                if (s2 != null && (mm[1] == null || s2.compareTo(mm[1]) > 0)) {
                    mm[1] = s2;
                }
            }
        }
        final StringSink sink = new StringSink();
        if (isMinMax) {
            sink.put("s0\tm1\tm2\n");
            if (nullCount > 0) {
                sink.put('\t').put(nullMin1).put('\t').put(nullMax2).put('\n');
            }
            for (Map.Entry<String, String[]> e : minMax.entrySet()) {
                sink.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
            }
        } else {
            sink.put("s0\tc\n");
            if (nullCount > 0) {
                sink.put('\t').put(nullCount).put('\n');
            }
            for (Map.Entry<String, long[]> e : counts.entrySet()) {
                sink.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedSymWideSelect(boolean isDesc, boolean onlyS0_3, boolean requireS2NotNull, int limit) {
        final List<Long> matched = new ArrayList<>(limit);
        if (isDesc) {
            for (long x = 80_000; x >= 50 && matched.size() < limit; x -= 50) {
                if (onlyS0_3 && (x % 7 == 0 || x % 13 != 3)) {
                    continue;
                }
                if (requireS2NotNull && x % 11 == 0) {
                    continue;
                }
                matched.add(x);
            }
        } else {
            for (long x = 50; x <= 80_000 && matched.size() < limit; x += 50) {
                if (onlyS0_3 && (x % 7 == 0 || x % 13 != 3)) {
                    continue;
                }
                if (requireS2NotNull && x % 11 == 0) {
                    continue;
                }
                matched.add(x);
            }
        }
        final StringSink sink = new StringSink();
        sink.put("id\turl\ts0\ts1\ts2\ts3\ts4\ts5\ts6\ts7\ts8\ts9\tts\n");
        for (long x : matched) {
            sink.put(x).put("\thttps://google.com/r/").put(x);
            sink.put('\t');
            if (x % 7 != 0) {
                sink.put("s0_").put(x % 13);
            }
            sink.put('\t');
            if (x % 9 != 0) {
                sink.put("s1_☃_").put(x % 17);
            }
            sink.put('\t');
            if (x % 11 != 0) {
                sink.put("s2_😀_").put(x % 19);
            }
            sink.put("\ts3_").put(x % 23)
                    .put("\ts4_").put(x % 29)
                    .put("\ts5_").put(x % 31)
                    .put("\ts6_").put(x % 37)
                    .put("\ts7_").put(x % 41)
                    .put("\ts8_").put(x % 43)
                    .put("\ts9_").put(x % 47)
                    .put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, BASE_2024_TS + (x - 1) * 200_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext ctx, QueryEngine mode, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(mode);
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            return rows(factory, ctx);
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
