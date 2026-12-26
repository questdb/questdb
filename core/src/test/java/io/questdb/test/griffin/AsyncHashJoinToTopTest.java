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

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinTupleRing;
import io.questdb.jit.JitUtil;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rows;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * Rewind ({@code toTop()}) behavior of {@code AsyncHashJoinRecordCursor}: draining in-flight and
 * cancelling queued probe tasks before releasing all {@link HashJoinTupleRing} entries and
 * rewinding owner filters. Covers tight query memory limits on multi-pass rewinding joins,
 * filter rewind ordering, filter {@code toTop()} exceptions, per-frame and caught task errors,
 * execution modes, SQL contexts, edge states, and concurrent in-flight workers.
 */
public class AsyncHashJoinToTopTest extends AbstractCairoTest {
    private static final Log LOG = LogFactory.getLog(AsyncHashJoinToTopTest.class);
    private static final int WORKER_COUNT = 4;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @After
    public void tearDownToTop() {
        TestLatchedCounterFunctionFactory.reset(null);
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        factoryProvider = null;
    }

    @Test
    public void testConcurrentInFlightWorkerDrainsBeforeFilterRewindAndRingReleaseOnFiberWorkers() throws Exception {
        assertConcurrentInFlightWorkerDrainsBeforeToTop(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testConcurrentInFlightWorkerDrainsBeforeFilterRewindAndRingReleaseOnThreadWorkers() throws Exception {
        assertConcurrentInFlightWorkerDrainsBeforeToTop(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testCrossJoinAndNestedLoopMemoryLimitOnFiberWorkers() throws Exception {
        assertMidScanRewindMemoryLimit(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testCrossJoinAndNestedLoopMemoryLimitOnOwnerAlone() throws Exception {
        assertMidScanRewindMemoryLimit(null);
    }

    @Test
    public void testCrossJoinAndNestedLoopMemoryLimitOnThreadWorkers() throws Exception {
        assertMidScanRewindMemoryLimit(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testFilterRewindOrderAndSkippedQueuedTasks() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 32);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 16)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(512)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE d AS (SELECT (x % 16)::INT k, x w FROM long_sequence(32))");
            sqlExecutionContext.changePageFrameSizes(16, 16);

            // All four filter positions that AsyncHashJoinAtom.toTop() rewinds:
            // 1. probe filter
            // 2. ON residual filter (no build-only conjunct)
            // 3. remaining ON filter with an active build ON filter
            // 4. post-join WHERE filter
            final String[][] cases = {
                    {
                            "probe filter",
                            "filter: (test_latched_counter() or v<0)",
                            "SELECT * FROM (SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE (test_latched_counter() OR t.v < 0)) LIMIT 1_000_000",
                    },
                    {
                            "on filter",
                            "onFilter: (test_latched_counter() or d.w<t.v)",
                            "SELECT * FROM (SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND (test_latched_counter() OR d.w < t.v)) LIMIT 1_000_000",
                    },
                    {
                            "remaining on filter",
                            "buildOnFilter: 0<w",
                            "SELECT * FROM (SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > 0 AND (test_latched_counter() OR d.w > t.v)) LIMIT 1_000_000",
                    },
                    {
                            "post filter",
                            "postJoinFilter: ",
                            // A WHERE that keeps the rows of t without a match keeps the LEFT join, and
                            // runs over the joined rows; every row of t meets d.
                            "SELECT * FROM (SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w IS NULL OR test_latched_counter() OR d.w < 0) LIMIT 1_000_000",
                    },
            };

            for (String[] c : cases) {
                final String label = c[0];
                final String expectedPlanSnippet = c[1];
                final String sql = c[2];
                final AtomicBoolean isInToTop = new AtomicBoolean();
                final AtomicBoolean hasToTopFired = new AtomicBoolean();
                final AtomicInteger toTopCalls = new AtomicInteger();
                final AtomicInteger evalsDuringToTop = new AtomicInteger();
                final AtomicInteger evalsAfterToTopFired = new AtomicInteger();

                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (isInToTop.get()) {
                            evalsDuringToTop.incrementAndGet();
                            if (hasToTopFired.get()) {
                                evalsAfterToTopFired.incrementAndGet();
                            }
                        }
                        return true;
                    }

                    @Override
                    public void onToTop() {
                        toTopCalls.incrementAndGet();
                        if (isInToTop.get()) {
                            hasToTopFired.set(true);
                        }
                    }
                });

                final String expected = ordinary(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(label, join);
                    final String planText = plan(factory, sqlExecutionContext);
                    TestUtils.assertContains(planText, expectedPlanSnippet);

                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // LIMIT 1_000_000 exceeds probe rows, so rampStart opens the full window (16 frames).
                        // Reading 1 row dispatches 16 frames while only frame 0 has been reduced on workers=0.
                        Assert.assertTrue(label, cursor.hasNext());
                        Assert.assertTrue(label + ", dispatched=" + join.getDispatchedFrameCount(), join.getDispatchedFrameCount() > 1);
                        final int countBeforeToTop = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertTrue(label, countBeforeToTop > 0);

                        toTopCalls.set(0);
                        evalsDuringToTop.set(0);
                        evalsAfterToTopFired.set(0);
                        hasToTopFired.set(false);
                        isInToTop.set(true);
                        try {
                            cursor.toTop();
                        } finally {
                            isInToTop.set(false);
                        }

                        // Filter toTop() fired, zero filter evaluations happened after toTop() during drain,
                        // queued unstarted frames were skipped (count did not advance), and ring bytes are 0.
                        Assert.assertTrue(label + ": filter toTop() did not fire", toTopCalls.get() > 0);
                        Assert.assertEquals(label + ": filter evaluated after toTop() during drain", 0, evalsAfterToTopFired.get());
                        Assert.assertEquals(label + ": queued unstarted frames ran filter during toTop()", 0, evalsDuringToTop.get());
                        Assert.assertEquals(label + ": counter advanced during toTop()", countBeforeToTop, TestLatchedCounterFunctionFactory.getCount());
                        Assert.assertEquals(label + ": ring bytes after toTop()", 0, join.getAtom().getRing().getAllocatedBytes());

                        // Pass 2 produces exact rows matching the serial oracle.
                        Assert.assertEquals(label, expected, readAllRows(cursor, factory));
                    }
                    assertJoinReleased(join, engine);
                }
            }
        });
    }

    @Test
    public void testFilterToTopExceptionReleasesRingBeforeThrowing() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 32);
        final WorkerPoolMode[] modes = {null, WorkerPoolMode.LEGACY, WorkerPoolMode.FIBER_HOST};
        for (WorkerPoolMode mode : modes) {
            assertMemoryLeak(() -> runInMode(mode, (db, context) -> {
                context.setParallelHashJoinEnabled(true);
                context.changePageFrameSizes(16, 16);
                final String suffix = mode == null ? "owner" : mode.name().toLowerCase();
                final String t = "t_ex_" + suffix;
                final String d = "d_ex_" + suffix;
                db.execute("CREATE TABLE " + t + " AS (SELECT (x % 16)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                        + " FROM long_sequence(512)) TIMESTAMP(ts) PARTITION BY DAY", context);
                db.execute("CREATE TABLE " + d + " AS (SELECT (x % 16)::INT k, x w FROM long_sequence(32))", context);

                final String[] queries = {
                        "SELECT * FROM (SELECT t.v, d.w FROM " + t + " t LEFT JOIN " + d + " d ON t.k = d.k WHERE (test_latched_counter() OR t.v < 0)) LIMIT 1_000_000",
                        "SELECT * FROM (SELECT t.v, d.w FROM " + t + " t LEFT JOIN " + d + " d ON t.k = d.k AND (test_latched_counter() OR d.w < 0)) LIMIT 1_000_000",
                        "SELECT * FROM (SELECT t.v, d.w FROM " + t + " t LEFT JOIN " + d + " d ON t.k = d.k WHERE d.w IS NULL OR test_latched_counter() OR d.w < 0) LIMIT 1_000_000",
                };

                for (String sql : queries) {
                    final AtomicBoolean isThrowArmed = new AtomicBoolean();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public void onToTop() {
                            if (isThrowArmed.get()) {
                                throw CairoException.nonCritical().put("injected filter toTop failure");
                            }
                        }
                    });
                    final String expected = ordinary(sql, context);
                    try (RecordCursorFactory factory = db.select(sql, context)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue("dispatched=" + join.getDispatchedFrameCount(), join.getDispatchedFrameCount() > 1);
                            if (mode != null) {
                                // Wait until workers have reduced at least one dispatched-ahead frame into the ring.
                                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                                while (join.getReducedFrameCount() < 2) {
                                    Assert.assertTrue("workers did not reduce ahead frames", System.nanoTime() < deadline);
                                    Os.pause();
                                }
                            }
                            isThrowArmed.set(true);
                            final CairoException thrown = Assert.assertThrows(CairoException.class, cursor::toTop);
                            TestUtils.assertContains(thrown.getFlyweightMessage(), "injected filter toTop failure");
                            // Ring memory and worker slots were already released BEFORE atom.toTop() threw.
                            Assert.assertEquals("ring bytes after failed toTop()", 0, join.getAtom().getRing().getAllocatedBytes());
                            Assert.assertEquals("acquired slots after failed toTop()", 0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        }
                        assertJoinReleased(join, db);

                        // Next execution of the same factory succeeds and returns exact serial-oracle rows.
                        isThrowArmed.set(false);
                        Assert.assertEquals(expected, result(factory, context));
                        assertJoinReleased(join, db);
                    } finally {
                        isThrowArmed.set(false);
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }));
        }
    }

    @Test
    public void testMemoryLimitSweepOnRewindingJoin() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 32);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer2 AS (SELECT x id FROM long_sequence(2))");
            execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 64)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(8_192)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE d AS (SELECT (x % 64)::INT k, x w FROM long_sequence(128))");
            sqlExecutionContext.changePageFrameSizes(256, 256);

            final String innerSql = "SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k LIMIT 2_100";
            final String crossSql = "SELECT o.id, s.v, s.w FROM outer2 o CROSS JOIN (" + innerSql + ") s";
            final String expected = ordinary(crossSql, sqlExecutionContext);

            try (RecordCursorFactory factory = select(crossSql)) {
                final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, sqlExecutionContext);
                Assert.assertEquals(1, joins.size());
                final AsyncHashJoinRecordCursorFactory join = joins.getQuick(0);
                final int failures = assertMemoryLimitSweep(
                        expected,
                        limit -> setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit),
                        () -> result(factory, sqlExecutionContext),
                        null,
                        () -> assertJoinReleased(join, engine)
                );
                Assert.assertTrue(failures > 0);
            }

            // Direct mid-scan rewind under the same query also releases all ring bytes immediately.
            try (RecordCursorFactory innerFactory = select(innerSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(innerFactory);
                Assert.assertNotNull(join);
                try (RecordCursor cursor = innerFactory.getCursor(sqlExecutionContext)) {
                    for (int i = 0; i < 2_100; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    cursor.toTop();
                    Assert.assertEquals("ring bytes after toTop()", 0, join.getAtom().getRing().getAllocatedBytes());
                }
                assertJoinReleased(join, engine);
            }
        });
    }

    @Test
    public void testNonCriticalErrorAndCaughtTaskErrorThenToTop() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 8);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        for (WorkerPoolMode mode : WorkerPoolMode.values()) {
            assertMemoryLeak(() -> executeOnWorkers(mode, 2, null, configuration, LOG, (db, context) -> {
                context.setParallelHashJoinEnabled(true);
                context.changePageFrameSizes(16, 16);
                final String suffix = mode.name().toLowerCase();
                final String t = "t_err_" + suffix;
                final String d = "d_err_" + suffix;
                db.execute("CREATE TABLE " + t + " AS (SELECT (x % 8)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                        + " FROM long_sequence(128)) TIMESTAMP(ts) PARTITION BY DAY", context);
                // Two rows per key so frame 0 (16 probe rows -> 32 joined rows) alone satisfies LIMIT 20.
                db.execute("CREATE TABLE " + d + " AS (SELECT (x % 8)::INT k, x w FROM long_sequence(16))", context);

                final String baseSql = "SELECT t.v, d.w FROM " + t + " t LEFT JOIN " + d
                        + " d ON t.k = d.k AND (test_latched_counter() OR t.v < 0)";
                final String limitSql = "SELECT * FROM (" + baseSql + ") LIMIT 20";

                final AtomicBoolean isFailureArmed = new AtomicBoolean(true);
                final AtomicReference<CountDownLatch> frame1FailedRef = new AtomicReference<>();
                final AtomicReference<AsyncHashJoinRecordCursorFactory> joinRef = new AtomicReference<>();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (!isFailureArmed.get()) {
                            return true;
                        }
                        // The joined record leads with t's columns that the query reads, k and v.
                        final long v = rec.getLong(1);
                        if (v > 16) {
                            final CountDownLatch latch = frame1FailedRef.get();
                            if (latch != null) {
                                latch.countDown();
                            }
                            throw CairoException.nonCritical().put("injected error at v=").put(v);
                        }
                        final CountDownLatch latch = frame1FailedRef.get();
                        final AsyncHashJoinRecordCursorFactory join = joinRef.get();
                        if (v == 16 && latch != null && join != null) {
                            try {
                                Assert.assertTrue("worker did not fail frame 1", latch.await(30, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                            while (join.getReducedFrameCount() < 1) {
                                Assert.assertTrue("frame 1 failure was not finalized", System.nanoTime() < deadline);
                                Os.pause();
                            }
                        }
                        return true;
                    }
                });
                try {
                    final String expectedLimit = ordinary(limitSql, context);
                    isFailureArmed.set(false);
                    final String expectedFull = ordinary(baseSql, context);

                    // (a) Per-frame non-critical error in dispatched-ahead frame 1 under LIMIT, then toTop() and Pass 2.
                    isFailureArmed.set(true);
                    final CountDownLatch latch = new CountDownLatch(1);
                    frame1FailedRef.set(latch);
                    try (RecordCursorFactory limitFactory = db.select(limitSql, context)) {
                        final AsyncHashJoinRecordCursorFactory join = find(limitFactory);
                        Assert.assertNotNull(join);
                        joinRef.set(join);
                        try (RecordCursor cursor = limitFactory.getCursor(context)) {
                            Assert.assertEquals(expectedLimit, readAllRows(cursor, limitFactory));
                            Assert.assertEquals(0, latch.getCount());
                            joinRef.set(null);
                            frame1FailedRef.set(null);
                            cursor.toTop();
                            Assert.assertEquals("ring bytes after toTop() with failed ahead frame", 0, join.getAtom().getRing().getAllocatedBytes());
                            // Pass 2 succeeds under LIMIT 20 even with frame 1 error still armed.
                            Assert.assertEquals(expectedLimit, readAllRows(cursor, limitFactory));
                        } finally {
                            joinRef.set(null);
                            frame1FailedRef.set(null);
                        }
                        assertJoinReleased(join, db);
                    }

                    // (b) Caught task error from fetchNextFrame(), disarm, toTop(), and clean Pass 2.
                    // Unwrap QueryProgress (which auto-closes its base cursor on exception) to drive
                    // AsyncHashJoinRecordCursor.toTop() directly after catching the task error.
                    isFailureArmed.set(true);
                    try (RecordCursorFactory fullFactory = db.select(baseSql, context)) {
                        final AsyncHashJoinRecordCursorFactory join = find(fullFactory);
                        Assert.assertNotNull(join);
                        final RecordCursorFactory unwrappedFactory = fullFactory.getBaseFactory();
                        Assert.assertNotNull(unwrappedFactory);
                        try (RecordCursor cursor = unwrappedFactory.getCursor(context)) {
                            final CairoException thrown = Assert.assertThrows(CairoException.class, () -> {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                            });
                            TestUtils.assertContains(thrown.getFlyweightMessage(), "injected error at v=17");
                            isFailureArmed.set(false);
                            cursor.toTop();
                            Assert.assertEquals("ring bytes after caught error and toTop()", 0, join.getAtom().getRing().getAllocatedBytes());
                            Assert.assertEquals(expectedFull, readAllRows(cursor, unwrappedFactory));
                        }
                        assertJoinReleased(join, db);
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }));
        }
    }

    @Test
    public void testToTopModesSqlContextsAndEdgeStates() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 8);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 8)::INT k, x v, timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(256)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE d AS (SELECT (x % 8)::INT k, x * 10 w FROM long_sequence(24))");
            execute("CREATE TABLE d_big AS (SELECT (x % 8)::INT k, x * 10 w FROM long_sequence(512))");
            execute("CREATE TABLE e AS (SELECT (x % 8)::INT k, x * 100 ew FROM long_sequence(16))");
            execute("""
                    CREATE TABLE t_single AS (
                        SELECT (x % 4)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(8)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE t_empty (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d_empty (k INT, w LONG)");
            sqlExecutionContext.changePageFrameSizes(16, 16);

            // 1. Edge states where frameLimit == -1: toTop() before first hasNext(), empty probe, empty INNER build.
            for (String sql : new String[]{
                    "SELECT t_empty.v, d.w FROM t_empty LEFT JOIN d ON t_empty.k = d.k",
                    "SELECT t.v, d_empty.w FROM t JOIN d_empty ON t.k = d_empty.k",
            }) {
                final String expected = ordinary(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // toTop() before build() (frameLimit == -1)
                        cursor.toTop();
                        Assert.assertEquals(0, join.getAtom().getRing().getAllocatedBytes());
                        Assert.assertEquals(expected, readAllRows(cursor, factory));
                        // toTop() after empty probe / empty INNER build (frameLimit == -1)
                        cursor.toTop();
                        cursor.toTop();
                        Assert.assertEquals(0, join.getAtom().getRing().getAllocatedBytes());
                        Assert.assertEquals(expected, readAllRows(cursor, factory));
                    }
                    assertJoinReleased(join, engine);
                }
            }

            // 2. Single-frame table, multi-stage star join, ASC/DESC, swapped/unswapped INNER join,
            //    JIT on/off probe filters, native & Parquet probe partitions.
            final int jitModeBefore = sqlExecutionContext.getJitMode();
            try {
                for (boolean isParquet : new boolean[]{false, true}) {
                    if (isParquet) {
                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                    }
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        final String[] queries = {
                                "SELECT t_single.v, d.w FROM t_single LEFT JOIN d ON t_single.k = d.k",
                                "SELECT t.v, d.w, e.ew FROM t LEFT JOIN d ON t.k = d.k LEFT JOIN e ON t.k = e.k",
                                "SELECT t.v, d.w FROM t JOIN d ON t.k = d.k WHERE t.v > 20",
                                "SELECT t.v, d.w FROM t JOIN d ON t.k = d.k WHERE t.v > 20 ORDER BY t.ts DESC",
                                // Swapped INNER join (d_big > t)
                                "SELECT t.v, d_big.w FROM t JOIN d_big ON t.k = d_big.k",
                        };
                        for (String sql : queries) {
                            final String expected = ordinary(sql, sqlExecutionContext);
                            final long expectedRowCount = ordinaryRowCount(sql, sqlExecutionContext);
                            try (RecordCursorFactory factory = select(sql)) {
                                final AsyncHashJoinRecordCursorFactory join = find(factory);
                                Assert.assertNotNull(sql, join);
                                if (!isParquet && sql.contains("WHERE t.v > 20")) {
                                    Assert.assertEquals(
                                            sql,
                                            jitMode == SqlJitMode.JIT_MODE_ENABLED && JitUtil.isJitSupported(),
                                            plan(factory, sqlExecutionContext).contains("Async JIT Hash Join")
                                    );
                                }
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    // toTop() before first hasNext() (frameLimit == -1)
                                    cursor.toTop();
                                    Assert.assertEquals(0, join.getAtom().getRing().getAllocatedBytes());

                                    // Mid-frame 0 rewind
                                    Assert.assertTrue(sql, cursor.hasNext());
                                    cursor.toTop();
                                    Assert.assertEquals(sql + ": ring bytes after mid-frame-0 toTop()", 0, join.getAtom().getRing().getAllocatedBytes());

                                    // Advance into full window, rewind, repeat toTop() twice
                                    for (int i = 0; i < 64 && cursor.hasNext(); i++) {
                                        // advance
                                    }
                                    cursor.toTop();
                                    Assert.assertEquals(sql + ": ring bytes after full-window toTop()", 0, join.getAtom().getRing().getAllocatedBytes());
                                    cursor.toTop();
                                    Assert.assertEquals(sql + ": ring bytes after repeated toTop()", 0, join.getAtom().getRing().getAllocatedBytes());

                                    // Full read, then toTop(), then calculateSize(), then toTop(), then full read
                                    Assert.assertEquals(sql, expected, readAllRows(cursor, factory));
                                    if (sql.contains("d_big")) {
                                        Assert.assertTrue(sql, join.getAtom().isSwapped());
                                    }
                                    if (isParquet && !sql.contains("t_single") && !sql.contains("d_big")) {
                                        Assert.assertTrue(sql, join.getAtom().getParquetProbeFrameCount() > 0);
                                    }
                                    cursor.toTop();
                                    Assert.assertEquals(sql + ": ring bytes after full-scan toTop()", 0, join.getAtom().getRing().getAllocatedBytes());

                                    // calculateSize() after reading 3 rows, then toTop()
                                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                                    int readBeforeCount = 0;
                                    while (readBeforeCount < 3 && cursor.hasNext()) {
                                        readBeforeCount++;
                                    }
                                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                                    Assert.assertEquals(sql, expectedRowCount - readBeforeCount, counter.get());
                                    cursor.toTop();
                                    Assert.assertEquals(sql + ": ring bytes after calculateSize() + toTop()", 0, join.getAtom().getRing().getAllocatedBytes());

                                    // Full read after count + toTop(), then toTop() immediately followed by close()
                                    Assert.assertEquals(sql, expected, readAllRows(cursor, factory));
                                    cursor.toTop();
                                    Assert.assertEquals(sql + ": ring bytes before close()", 0, join.getAtom().getRing().getAllocatedBytes());
                                }
                                assertJoinReleased(join, engine);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitModeBefore);
            }

            // 3. Fan-out continuation: continueFrame() dispatches ahead past firstWindow, rewind mid-continuation.
            execute("ALTER TABLE t CONVERT PARTITION TO NATIVE WHERE ts >= 0");
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 16);
            final String fanOutSql = "SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v";
            final String expectedFanOut = ordinary(fanOutSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(fanOutSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Each probe row matches up to 3 rows in d; taskOutputMaxRows=16 caps chunk 0 at 16 tuples,
                    // so reading 20 rows enters continueFrame() and dispatches ahead.
                    for (int i = 0; i < 20; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    Assert.assertTrue("expected continuation to run", join.getAtom().getContinuationCount() > 0);
                    Assert.assertTrue("expected frames dispatched ahead", join.getDispatchedFrameCount() > 1);
                    cursor.toTop();
                    Assert.assertEquals("ring bytes after mid-continuation toTop()", 0, join.getAtom().getRing().getAllocatedBytes());
                    Assert.assertEquals(expectedFanOut, readAllRows(cursor, factory));
                }
                assertJoinReleased(join, engine);
            }
        });
    }

    private static void assertJoinReleased(AsyncHashJoinRecordCursorFactory join, CairoEngine db) {
        Assert.assertEquals(0, join.getAtom().getRing().getAllocatedBytes());
        Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
        Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
        Assert.assertEquals(0, db.getBusyReaderCount());
    }

    private static boolean isAwaitingFrames(Thread thread) {
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().equals(PageFrameSequence.class.getName()) && frame.getMethodName().equals("await")) {
                return true;
            }
        }
        return false;
    }

    private static String readAllRows(RecordCursor cursor, RecordCursorFactory factory) {
        final RecordMetadata metadata = factory.getMetadata();
        final StringSink sink = new StringSink();
        sink.put("timestamp: ").put(metadata.getTimestampIndex()).put('\n');
        CursorPrinter.println(metadata, sink);
        final int columnCount = metadata.getColumnCount();
        final ObjList<SymbolTable> sharedTables = new ObjList<>();
        final ObjList<SymbolTable> freshTables = new ObjList<>();
        try {
            for (int c = 0; c < columnCount; c++) {
                if (ColumnType.isSymbol(metadata.getColumnType(c))) {
                    sharedTables.extendAndSet(c, cursor.getSymbolTable(c));
                    freshTables.extendAndSet(c, cursor.newSymbolTable(c));
                }
            }
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                CursorPrinter.println(record, metadata, sink, true);
                for (int c = 0; c < columnCount; c++) {
                    final int type = metadata.getColumnType(c);
                    if (ColumnType.isSymbol(type)) {
                        final CharSequence value = record.getSymA(c);
                        sink.put(" sym ").put(c).put(':');
                        if (value != null) {
                            final int key = record.getInt(c);
                            sink.put(sharedTables.getQuick(c).valueOf(key)).put('/').put(freshTables.getQuick(c).valueOf(key));
                        }
                        sink.put('/').put(record.getSymB(c));
                    } else if (ColumnType.isString(type)) {
                        sink.put(" strB ").put(c).put(':').put(record.getStrB(c)).put('/').put(record.getStrA(c));
                    } else if (ColumnType.isVarchar(type)) {
                        sink.put(" varcharB ").put(c).put(':').put(record.getVarcharB(c)).put('/').put(record.getVarcharA(c));
                    }
                }
                sink.put('\n');
            }
        } finally {
            Misc.freeObjListIfCloseable(freshTables);
        }
        return sink.toString();
    }

    private void assertConcurrentInFlightWorkerDrainsBeforeToTop(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 32);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 64);
        final AtomicReference<CountDownLatch> workersHeldRef = new AtomicReference<>();
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return new GatedStealingStrategy(workersHeldRef);
            }
        };
        try {
            assertMemoryLeak(() -> executeOnWorkers(mode, 2, null, configuration, LOG, (db, context) -> {
                context.setParallelHashJoinEnabled(true);
                context.changePageFrameSizes(16, 16);
                final String suffix = mode.name().toLowerCase();
                final String t = "t_conc_" + suffix;
                final String d = "d_conc_" + suffix;
                db.execute("CREATE TABLE " + t + " AS (SELECT (x % 50)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                        + " FROM long_sequence(1_024)) TIMESTAMP(ts) PARTITION BY DAY", context);
                db.execute("CREATE TABLE " + d + " AS (SELECT (x % 40)::INT k, x w FROM long_sequence(300))", context);
                final String sql = "SELECT * FROM (SELECT t.v, d.w FROM " + t + " t JOIN " + d
                        + " d ON t.k = d.k WHERE (test_latched_counter() OR t.v < 0)) LIMIT 1_000_000";

                final String expected = ordinary(sql, context);
                final Thread owner = Thread.currentThread();
                final Set<Integer> startedFrames = ConcurrentHashMap.newKeySet();
                final Set<Integer> heldFrames = ConcurrentHashMap.newKeySet();
                final AtomicBoolean isRewinding = new AtomicBoolean();
                final AtomicBoolean isInToTop = new AtomicBoolean();
                final AtomicBoolean isPass1 = new AtomicBoolean(true);
                final AtomicBoolean toTopFired = new AtomicBoolean();
                final AtomicBoolean workerSawToTop = new AtomicBoolean();
                final AtomicInteger inFlightWorkers = new AtomicInteger();
                final AtomicInteger inFlightAtToTop = new AtomicInteger(-1);
                final AtomicLong ringBytesAtToTop = new AtomicLong(-1);
                final AtomicReference<HashJoinTupleRing> ringRef = new AtomicReference<>();
                final CountDownLatch workersHeld = new CountDownLatch(2);
                workersHeldRef.set(workersHeld);

                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (!isPass1.get()) {
                            return true;
                        }
                        final int frame = Rows.toPartitionIndex(rec.getRowId());
                        startedFrames.add(frame);
                        if (toTopFired.get()) {
                            workerSawToTop.set(true);
                        }
                        if (frame > 0 && Thread.currentThread() != owner && !isRewinding.get() && heldFrames.add(frame)) {
                            inFlightWorkers.incrementAndGet();
                            workersHeld.countDown();
                            try {
                                while (!isRewinding.get()) {
                                    if (isAwaitingFrames(owner)) {
                                        isRewinding.set(true);
                                    } else {
                                        Thread.onSpinWait();
                                    }
                                }
                                if (toTopFired.get()) {
                                    workerSawToTop.set(true);
                                }
                            } finally {
                                inFlightWorkers.decrementAndGet();
                            }
                        }
                        return true;
                    }

                    @Override
                    public void onToTop() {
                        final HashJoinTupleRing ring = ringRef.get();
                        if (isInToTop.get() && ring != null) {
                            inFlightAtToTop.set(inFlightWorkers.get());
                            ringBytesAtToTop.set(ring.getAllocatedBytes());
                            toTopFired.set(true);
                        }
                    }
                });

                try (RecordCursorFactory factory = db.select(sql, context)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    ringRef.set(join.getAtom().getRing());
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(64, join.getProbeFrameCount());
                        Assert.assertTrue("workers did not hold frames", workersHeld.await(60, TimeUnit.SECONDS));

                        workersHeldRef.set(null);
                        isInToTop.set(true);
                        try {
                            cursor.toTop();
                        } finally {
                            isInToTop.set(false);
                        }
                        isPass1.set(false);

                        Assert.assertEquals("in-flight workers still active when atom.toTop() fired", 0, inFlightAtToTop.get());
                        Assert.assertEquals("ring bytes still allocated when atom.toTop() fired", 0, ringBytesAtToTop.get());
                        Assert.assertFalse("worker saw atom.toTop() while still in probeFrame", workerSawToTop.get());
                        Assert.assertEquals("ring bytes after toTop()", 0, join.getAtom().getRing().getAllocatedBytes());
                        Assert.assertTrue("queued unstarted frames were not skipped: started=" + startedFrames.size(), startedFrames.size() < 32);

                        // Pass 2 reads exact serial-oracle rows.
                        Assert.assertEquals(expected, readAllRows(cursor, factory));
                    }
                    assertJoinReleased(join, db);
                } finally {
                    workersHeldRef.set(null);
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }));
        } finally {
            factoryProvider = null;
        }
    }

    private void assertMidScanRewindMemoryLimit(@Nullable WorkerPoolMode mode) throws Exception {
        // 20 frames of 8_192 rows (narrow tuple = 2 * 4 = 8 bytes -> 65_536 bytes per frame).
        // dispatchLimit = 32, queueCapacity = 64 -> entryCount = 32.
        // d has 12_000 rows so the hash build uses ~450-820 KiB of tracked memory, giving
        // ringBudget = tightLimit / 4 < entryCount * frameBytes (dispatchLimit ~ 3..4 < 32).
        // LIMIT 42_000 > dispatchLimit * 8_192 leaves firstWindowEnd == -1 so Pass 1 dispatches
        // ahead into disjoint ring entries; without releaseAll(), Pass 2 exceeds tightLimit.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 32);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 64);
        assertMemoryLeak(() -> runInMode(mode, (db, context) -> {
            context.setParallelHashJoinEnabled(true);
            context.changePageFrameSizes(8_192, 8_192);
            final String suffix = mode == null ? "owner" : mode.name().toLowerCase();
            final String o1 = "outer1_" + suffix;
            final String o2 = "outer2_" + suffix;
            final String t = "t_mem_" + suffix;
            final String d = "d_mem_" + suffix;
            db.execute("CREATE TABLE " + o1 + " AS (SELECT x id FROM long_sequence(1))", context);
            db.execute("CREATE TABLE " + o2 + " AS (SELECT x id FROM long_sequence(2))", context);
            db.execute("CREATE TABLE " + t + " AS (SELECT (x % 12_000)::INT k, x v, timestamp_sequence('2024-01-01', 100_000) ts"
                    + " FROM long_sequence(163_840)) TIMESTAMP(ts) PARTITION BY DAY", context);
            db.execute("CREATE TABLE " + d + " AS (SELECT x::INT k, x * 2 w1, x * 3 w2, x * 4 w3 FROM long_sequence(12_000))", context);

            // LIMIT 42_000 exceeds dispatchLimit * 8_192 (so firstWindowEnd == -1) and ends in frame 5
            // (frame 10 for the 50%-selective INNER JOIN), dispatching ahead into entries disjoint from
            // Pass 2's frames 0..dispatchLimit-1.
            final String leftInner = "SELECT t.v, d.w1, d.w2, d.w3 FROM " + t + " t LEFT JOIN " + d + " d ON t.k = d.k LIMIT 42_000";
            final String innerSelective = "SELECT * FROM (SELECT t.v, d.w1, d.w2, d.w3 FROM " + t + " t JOIN " + d + " d ON t.k = d.k WHERE t.v % 2 = 0) LIMIT 42_000";
            final String innerNoFilter = "SELECT t.v, d.w1, d.w2, d.w3 FROM " + t + " t JOIN " + d + " d ON t.k = d.k LIMIT 42_000";

            final String cross1Sql = "SELECT o.id, s.v, s.w1, s.w2, s.w3 FROM " + o1 + " o CROSS JOIN (" + leftInner + ") s";
            final String crossSelective1Sql = "SELECT o.id, s.v, s.w1, s.w2, s.w3 FROM " + o1 + " o CROSS JOIN (" + innerSelective + ") s";
            final String cross2Sql = "SELECT o.id, s.v, s.w1, s.w2, s.w3 FROM " + o2 + " o CROSS JOIN (" + leftInner + ") s";
            final String countCross2Sql = "SELECT count(*) FROM " + o2 + " o CROSS JOIN (" + leftInner + ") s";
            final String nestedLoopSql = "SELECT o.id, s.v, s.w1, s.w2, s.w3 FROM " + o2 + " o LEFT JOIN (" + leftInner + ") s ON o.id = s.v % 3";
            final String crossSelectiveSql = "SELECT o.id, s.v, s.w1, s.w2, s.w3 FROM " + o2 + " o CROSS JOIN (" + innerSelective + ") s";
            final String crossInnerNoFilterSql = "SELECT o.id, s.v, s.w1, s.w2, s.w3 FROM " + o2 + " o CROSS JOIN (" + innerNoFilter + ") s";

            // Compute serial oracles before imposing tight limits.
            final String expectedCross1 = ordinary(cross1Sql, context);
            final String expectedCrossSelective1 = ordinary(crossSelective1Sql, context);
            final String expectedCross2 = ordinary(cross2Sql, context);
            final String expectedCountCross2 = ordinary(countCross2Sql, context);
            final String expectedNestedLoop = ordinary(nestedLoopSql, context);
            final String expectedCrossSelective = ordinary(crossSelectiveSql, context);
            final String expectedCrossInnerNoFilter = ordinary(crossInnerNoFilterSql, context);

            // 1. Direct inspection of ring bytes after toTop() and peak ring bytes across Pass 1 + Pass 2
            //    with ringBudget = 6 * 65_536 = 393_216 bytes (< entryCount * frameBytes = 32 * 65_536).
            final long frameBytes = 8_192L * 2 * Integer.BYTES;
            final long ringBudget = 6 * frameBytes;
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TUPLE_RING_MAX_SIZE, ringBudget);
            try {
                try (RecordCursorFactory factory = db.select(leftInner, context)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final HashJoinTupleRing ring = join.getAtom().getRing();
                    long maxRingPass1 = 0;
                    long maxRingPass2 = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        int rowsPass1 = 0;
                        while (cursor.hasNext()) {
                            rowsPass1++;
                            maxRingPass1 = Math.max(maxRingPass1, ring.getAllocatedBytes());
                        }
                        Assert.assertEquals(42_000, rowsPass1);
                        Assert.assertEquals(32, ring.getEntryCount());
                        Assert.assertEquals(6, ring.getDispatchLimit());

                        cursor.toTop();
                        Assert.assertEquals("ring bytes must be 0 immediately after toTop()", 0, ring.getAllocatedBytes());

                        int rowsPass2 = 0;
                        while (cursor.hasNext()) {
                            rowsPass2++;
                            maxRingPass2 = Math.max(maxRingPass2, ring.getAllocatedBytes());
                        }
                        Assert.assertEquals(42_000, rowsPass2);
                    }
                    Assert.assertTrue("Pass 1 peak ring bytes " + maxRingPass1 + " exceeded budget " + ringBudget, maxRingPass1 <= ringBudget);
                    Assert.assertTrue("Pass 2 peak ring bytes " + maxRingPass2 + " exceeded budget " + ringBudget, maxRingPass2 <= ringBudget);
                    assertJoinReleased(join, db);
                }

                // 2. Find the tightest memory limit (in 16 KiB steps) that admits outer1 (Pass 1) and
                //    verify outer2 CROSS JOIN, count(*), NestedLoopLeftJoin, selective INNER JOIN, and
                //    unfiltered INNER JOIN all succeed at the exact same limit with exact serial-oracle
                //    rows and narrowed dispatchLimit < entryCount.
                //    The probe-filtered INNER JOIN skips the build payload copy, so outer1 calibrates
                //    its tight limit separately so Pass 2 is equally tight.
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TUPLE_RING_MAX_SIZE, 64L * 1024 * 1024);
                final long tightLimit = findTightLimit(db, cross1Sql, expectedCross1, frameBytes, context);
                final long tightLimitSelective = findTightLimit(db, crossSelective1Sql, expectedCrossSelective1, frameBytes / 2, context);

                // outer2 rewinding queries must succeed at tightLimit (Pass 1 + Pass 2) with
                // dispatchLimit < entryCount. Without releaseAll(), Pass 2 retains uncollected Pass 1
                // ring entries and throws query memory limit exceeded.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                assertPlanAndResult(db, cross2Sql, "Cross Join", expectedCross2, context);
                assertPlanAndResult(db, countCross2Sql, "Cross Join", expectedCountCross2, context);
                assertPlanAndResult(db, nestedLoopSql, "Nested Loop", expectedNestedLoop, context);
                assertPlanAndResult(db, crossInnerNoFilterSql, "Cross Join", expectedCrossInnerNoFilter, context);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimitSelective);
                assertPlanAndResult(db, crossSelectiveSql, "Cross Join", expectedCrossSelective, context);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TUPLE_RING_MAX_SIZE, 64L * 1024 * 1024);
            }
        }));
    }

    private static void assertPlanAndResult(
            CairoEngine db,
            String sql,
            String expectedOuterPlan,
            String expected,
            SqlExecutionContext context
    ) throws Exception {
        try (RecordCursorFactory factory = db.select(sql, context)) {
            final String planText = plan(factory, context);
            TestUtils.assertContains(planText, expectedOuterPlan);
            TestUtils.assertContains(planText, "Hash Join workers:");
            final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, context);
            Assert.assertTrue(sql, joins.size() > 0);
            try (RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertEquals(sql, expected, readAllRows(cursor, factory));
                for (int i = 0, n = joins.size(); i < n; i++) {
                    final HashJoinTupleRing ring = joins.getQuick(i).getAtom().getRing();
                    final int dispatchLimit = ring.getDispatchLimit();
                    final int entryCount = ring.getEntryCount();
                    Assert.assertTrue(
                            sql + ": expected 1 < dispatchLimit < entryCount, got dispatchLimit="
                                    + dispatchLimit + ", entryCount=" + entryCount,
                            dispatchLimit > 1 && dispatchLimit < entryCount
                    );
                }
            }
            for (int i = 0, n = joins.size(); i < n; i++) {
                assertJoinReleased(joins.getQuick(i), db);
            }
        }
    }

    private long findTightLimit(
            CairoEngine db,
            String sql,
            String expected,
            long entryBytes,
            SqlExecutionContext context
    ) throws Exception {
        for (long limit = 128L * 1024; limit <= 8L * 1024 * 1024; limit += 16L * 1024) {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try {
                try (RecordCursorFactory factory = db.select(sql, context)) {
                    final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, context);
                    Assert.assertEquals(1, joins.size());
                    final AsyncHashJoinRecordCursorFactory join = joins.getQuick(0);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals(expected, readAllRows(cursor, factory));
                        final HashJoinTupleRing ring = join.getAtom().getRing();
                        final MemoryTracker tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        // Drain in-flight tasks and release ring entries so tracker.getUsed()
                        // reflects steady-state build memory alone. Under concurrent workers, a
                        // single Pass 1 run can succeed below buildBytes + dispatchLimit * entryBytes
                        // when fewer than dispatchLimit entries overlap; require limit to cover the
                        // full in-flight window so subsequent multi-pass queries are deterministic.
                        cursor.toTop();
                        Assert.assertEquals(0, ring.getAllocatedBytes());
                        final long buildBytes = tracker.getUsed();
                        final int dispatchLimit = ring.getDispatchLimit();
                        final long worstCasePeak = buildBytes + (long) dispatchLimit * entryBytes;
                        if (limit >= worstCasePeak) {
                            return limit;
                        }
                    }
                }
            } catch (CairoException e) {
                Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
            }
        }
        Assert.fail("failed to find admitting limit for " + sql);
        return 0;
    }

    private void runInMode(@Nullable WorkerPoolMode mode, ModeCode code) throws Exception {
        if (mode == null) {
            code.run(engine, sqlExecutionContext);
        } else {
            executeOnWorkers(mode, WORKER_COUNT, null, configuration, LOG, code::run);
        }
    }

    @FunctionalInterface
    private interface ModeCode {
        void run(CairoEngine db, SqlExecutionContext context) throws Exception;
    }

    private static final class GatedStealingStrategy implements WorkStealingStrategy {
        private final AtomicReference<CountDownLatch> latchRef;

        private GatedStealingStrategy(AtomicReference<CountDownLatch> latchRef) {
            this.latchRef = latchRef;
        }

        @Override
        public WorkStealingStrategy of(AtomicInteger startedCounter) {
            return this;
        }

        @Override
        public void onBeforeDirectSteal() {
            final CountDownLatch latch = latchRef.get();
            if (latch != null) {
                try {
                    Assert.assertTrue("workers did not hold frames before direct steal", latch.await(60, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
        }

        @Override
        public boolean shouldSteal(int finishedCount) {
            return false;
        }
    }
}
