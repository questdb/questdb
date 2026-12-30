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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests Pillar 3 adaptive unpartitioned window execution ({@code AdaptiveWindowInput}):
 * <ul>
 *     <li>{@code EXPLAIN} keeps the {@code Window} label rather than {@code Cached Window};</li>
 *     <li>small inputs, single-worker runs, {@code LIMIT} queries, and tight memory limits stay streamed;</li>
 *     <li>large non-limited multi-worker inputs switch to parallel {@code StoredWindow};</li>
 *     <li>a single compiled factory safely alternates between streamed and stored modes across executions.</li>
 * </ul>
 */
public class AdaptiveWindowTest extends AbstractCairoTest {
    private static final String PARALLEL_NOTE = "computed in parallel over all rows";
    private static final String STREAMED_NOTE = "computed one part of its input at a time";

    @Test
    public void testExplainAndAdaptiveCrossover() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-crossover", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "small_t", 3_000);
                // > TableScan.MORSEL_ROW_LIMIT (122_880) so mmap and explicit I/O both run multiple active drivers while staying below 262_144.
                createTable(engine, context, "medium_t", 130_000);
                createTable(engine, context, "large_t", 300_000);

                final String smallSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                        + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM small_t";
                final String mediumSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                        + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM medium_t";
                final String largeSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                        + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s, "
                        + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS 99 PRECEDING) f FROM large_t";
                final String runningGroupSql = "SELECT sum(s), max(r) FROM ("
                        + "SELECT sum(v) OVER (ORDER BY ts) s, row_number() OVER (ORDER BY ts) r FROM large_t)";

                // EXPLAIN shows "Window", not "Cached Window"
                final String plan = explain(compiler, context, "EXPLAIN " + largeSql);
                Assert.assertTrue(plan, plan.contains("Window"));
                Assert.assertFalse(plan, plan.contains("Cached Window"));

                // Below default threshold (3,000 rows, single active driver): stays streamed without parallel note
                assertMatchesLegacy(smallSql, compiler, context);
                final String smallAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + smallSql);
                Assert.assertFalse(smallAnalyze, smallAnalyze.contains(STREAMED_NOTE));
                Assert.assertFalse(smallAnalyze, smallAnalyze.contains(PARALLEL_NOTE));

                // Below default threshold with multiple active drivers (35,000 rows > MIN_MORSEL_ROWS): stays streamed with streamed note
                assertMatchesLegacy(mediumSql, compiler, context);
                final String mediumAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + mediumSql);
                Assert.assertTrue(mediumAnalyze, mediumAnalyze.contains(STREAMED_NOTE));
                Assert.assertFalse(mediumAnalyze, mediumAnalyze.contains(PARALLEL_NOTE));

                // Above default heavy threshold (300,000 > 262,144): switches to parallel stored on native and Parquet
                for (String mode : new String[]{"", "ALTER TABLE large_t CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                    if (!mode.isEmpty()) {
                        engine.execute(mode, context);
                    }
                    assertMatchesLegacy(largeSql, compiler, context);
                    final String largeAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + largeSql);
                    Assert.assertTrue(largeAnalyze, largeAnalyze.contains(PARALLEL_NOTE));
                }

                // Light running window under Group By stays on pure zero-materialization streaming
                // even on 300k rows and even when the adaptive threshold hook is lowered.
                final String runPlan = explain(compiler, context, "EXPLAIN " + runningGroupSql);
                Assert.assertFalse(runPlan, runPlan.contains("Cached Window"));
                assertMatchesLegacy(runningGroupSql, compiler, context);
                final String runStreamAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + runningGroupSql);
                Assert.assertTrue(runStreamAnalyze, runStreamAnalyze.contains(STREAMED_NOTE));
                Assert.assertFalse(runStreamAnalyze, runStreamAnalyze.contains(PARALLEL_NOTE));
            }, configuration, LOG);
        });
    }

    @Test
    public void testFactoryReuseSwitchingModesAndCancellation() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-reuse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "t", 20_000);
                final String sql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m, "
                        + "row_number() OVER (ORDER BY ts) r FROM t";
                final String plan = explain(compiler, context, "EXPLAIN " + sql);
                Assert.assertFalse(plan, plan.contains("Cached Window"));
                final StringSink expected = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);

                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Alternate streamed -> stored -> streamed -> stored on the same compiled factory
                    for (long threshold : new long[]{100_000, 1_000, 100_000, 1_000}) {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }

                    // Cancel in both streamed and stored modes; verify clean interruption and recovery
                    final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
                    for (long threshold : new long[]{100_000, 1_000}) {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                        ((SqlExecutionContextImpl) context).with(breaker);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            breaker.cancel();
                            final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                                while (cursor.hasNext()) {
                                    Assert.assertNotNull(cursor.getRecord());
                                }
                            });
                            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        } finally {
                            ((SqlExecutionContextImpl) context).with(previous);
                        }
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testLimitStaysStreamedWhileOrderByBelowLimitParallelizes() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-limit", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // > TableScan.MORSEL_ROW_LIMIT (122_880) so mmap and explicit I/O both run multiple active drivers.
                createTable(engine, context, "t", 130_000);
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(5_000);
                try {
                    // Large LIMIT (not isBrief) directly over unpartitioned window stays streamed
                    final String limitedSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m FROM t LIMIT 50_000";
                    assertMatchesLegacy(limitedSql, compiler, context);
                    final String limitedAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + limitedSql);
                    Assert.assertTrue(limitedAnalyze, limitedAnalyze.contains(STREAMED_NOTE));
                    Assert.assertFalse(limitedAnalyze, limitedAnalyze.contains(PARALLEL_NOTE));

                    // LIMIT above ORDER BY must read all rows before sorting -> switches to parallel stored
                    final String sortedLimitSql = "SELECT v, m FROM ("
                            + "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m FROM t) "
                            + "ORDER BY v DESC LIMIT 50_000";
                    assertMatchesLegacy(sortedLimitSql, compiler, context);
                    final String sortedAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + sortedLimitSql);
                    Assert.assertTrue(sortedAnalyze, sortedAnalyze.contains(PARALLEL_NOTE));
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testMixedWindowAndExactPeersParity() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-mixed", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "t", 20_000);
                engine.execute(
                        """
                                CREATE TABLE peers_t AS (
                                    SELECT
                                        x,
                                        CASE
                                            WHEN x % 5 = 0 THEN -0.0
                                            WHEN x % 5 = 1 THEN 0.0
                                            WHEN x % 5 = 2 THEN 0.0 / 0.0
                                            WHEN x % 5 = 3 THEN 1.0 / 0.0
                                            ELSE -1.0 / 0.0
                                        END d
                                    FROM long_sequence(5_000)
                                )
                                """,
                        context
                );

                final String mixedSql = "SELECT sum(x), max(y) FROM ("
                        + "SELECT max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) x, "
                        + "lag(v) OVER (PARTITION BY b ORDER BY ts) y FROM t)";
                final String exactPeersSql = "SELECT x, rank() OVER (ORDER BY d), dense_rank() OVER (ORDER BY d), "
                        + "max(x) OVER (ORDER BY d ROWS 9 PRECEDING) "
                        + "FROM (SELECT x, d FROM peers_t ORDER BY d, x) ORDER BY x";

                // Independent plain-Java oracle under SQL-standard -0.0 == +0.0 (matching batch sort/window
                // canonicalization; legacy ORDER BY compares -0.0 < +0.0 via Double.compare even though
                // legacy rank()/dense_rank() treat -0.0 and +0.0 as equal peers).
                final int n = 5_000;
                final int[] ordered = new int[n];
                int pos = 0;
                for (int x = 1; x <= n; x++) {
                    final int mod = x % 5;
                    if (mod == 2 || mod == 3 || mod == 4) {
                        ordered[pos++] = x;
                    }
                }
                final int nonFiniteCount = pos;
                for (int x = 1; x <= n; x++) {
                    final int mod = x % 5;
                    if (mod == 0 || mod == 1) {
                        ordered[pos++] = x;
                    }
                }
                final int[] maxByX = new int[n + 1];
                for (int i = 0; i < n; i++) {
                    int maxVal = ordered[i];
                    for (int j = Math.max(0, i - 9); j < i; j++) {
                        if (ordered[j] > maxVal) {
                            maxVal = ordered[j];
                        }
                    }
                    maxByX[ordered[i]] = maxVal;
                }
                final StringSink expectedExactPeers = new StringSink();
                expectedExactPeers.put("x\trank\tdense_rank\tmax\n");
                for (int x = 1; x <= n; x++) {
                    final boolean isZero = (x % 5 == 0 || x % 5 == 1);
                    expectedExactPeers
                            .put(x).put('\t')
                            .put(isZero ? nonFiniteCount + 1 : 1).put('\t')
                            .put(isZero ? 2 : 1).put('\t')
                            .put(maxByX[x]).put('\n');
                }
                // Cross-check the oracle against LEGACY with canonicalized +0.0.
                final String canonicalZeroSql = "SELECT x, rank() OVER (ORDER BY d), dense_rank() OVER (ORDER BY d), "
                        + "max(x) OVER (ORDER BY d ROWS 9 PRECEDING) "
                        + "FROM (SELECT x, CASE WHEN d = 0.0 THEN 0.0 ELSE d END d FROM peers_t ORDER BY d, x) ORDER BY x";
                final StringSink legacyCanonical = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, canonicalZeroSql, legacyCanonical);
                TestUtils.assertEquals(canonicalZeroSql, expectedExactPeers, legacyCanonical);

                for (long threshold : new long[]{100_000, 1_000}) {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                    try {
                        assertMatchesLegacy(mixedSql, compiler, context);
                        context.setQueryEngine(QueryEngine.BATCH);
                        final StringSink actual = new StringSink();
                        try (RecordCursorFactory factory = compiler.compile(exactPeersSql, context).getRecordCursorFactory()) {
                            for (int run = 0; run < 2; run++) {
                                actual.clear();
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    TestUtils.assertEquals(exactPeersSql + " threshold=" + threshold, expectedExactPeers, actual);
                                }
                            }
                        }
                    } finally {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                    }
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testSingleWorkerZeroTaxFastPath() throws Exception {
        // 1. Single-threaded server (pool == null, drivers == 1): AdaptiveWindowInput is not planned at all.
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, context) -> {
            engine.execute("DROP TABLE IF EXISTS t", context);
            createTable(engine, context, "t", 20_000);
            engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000);
            try {
                final String sql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                        + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t";
                final String plan = explain(compiler, context, "EXPLAIN " + sql);
                Assert.assertFalse(plan, plan.contains("Cached Window"));
                assertMatchesLegacy(sql, compiler, context);
                final String analyze = explain(compiler, context, "EXPLAIN ANALYZE " + sql);
                Assert.assertFalse(analyze, analyze.contains(PARALLEL_NOTE));
            } finally {
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
            }
        }, configuration, LOG));

        // 2. Multi-worker server executing with PARALLEL(1) hint or 0 shared query workers stays streamed.
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-1w-fallback", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("DROP TABLE IF EXISTS t", context);
                createTable(engine, context, "t", 20_000);
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000);
                try {
                    final String hintedSql = "SELECT /*+ PARALLEL(1) */ v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                            + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t";
                    assertMatchesLegacy(hintedSql, compiler, context);
                    final String hintedAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + hintedSql);
                    Assert.assertFalse(hintedAnalyze, hintedAnalyze.contains(PARALLEL_NOTE));

                    // Reusing a 4-worker compiled factory when runtime sharedQueryWorkerCount is 0 falls back to streamed.
                    final String sql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                            + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t";
                    final StringSink expected = new StringSink();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(compiler, context, sql, expected);

                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                            SqlExecutionContextImpl zeroWorkerCtx = TestUtils.createSqlExecutionCtx(engine, 0)
                    ) {
                        zeroWorkerCtx.setQueryEngine(QueryEngine.BATCH);
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(zeroWorkerCtx)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testTightMemoryLimitFallsBackToStreamed() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-mem", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "t", 300_000);
                final String sql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m, "
                        + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t";
                final String plan = explain(compiler, context, "EXPLAIN " + sql);
                Assert.assertFalse(plan, plan.contains("Cached Window"));
                final StringSink expected = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);

                // Tight limit: too small to safely buffer 300k stored rows (maxAllowed = limit/4 < stored bytes),
                // but plenty for zero-materialization streaming.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(compiler, context, sql, actual);
                    TestUtils.assertEquals(sql, expected, actual);

                    final String analyze = explain(compiler, context, "EXPLAIN ANALYZE " + sql);
                    Assert.assertTrue(analyze, analyze.contains(STREAMED_NOTE));
                    Assert.assertFalse(analyze, analyze.contains(PARALLEL_NOTE));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testToTopEarlyCloseAndOrganicInsertTruncateModeSwitch() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-organic", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // 1. toTop() and 1-row early close in both streamed and stored modes (zero leaks).
                createTable(engine, context, "t_top", 20_000);
                final String topSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m FROM t_top";
                final StringSink topExpected = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, topSql, topExpected);

                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(topSql, context).getRecordCursorFactory()) {
                    for (long threshold : new long[]{100_000, 1_000}) {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                        // Full read + toTop() + second full read.
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink first = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), first);
                            TestUtils.assertEquals(topSql, topExpected, first);
                            cursor.toTop();
                            final StringSink second = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), second);
                            TestUtils.assertEquals(topSql, topExpected, second);
                        }
                        // 1-row early close (must release all buffers & workers with zero leak).
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1L, cursor.getRecord().getLong(0));
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }

                // 2. Organic INSERT + TRUNCATE mode switch on ONE cached factory with NO hooks set.
                createTable(engine, context, "t_org", 2_000);
                final String orgSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m, "
                        + "sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t_org";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(orgSql, context).getRecordCursorFactory()) {
                    // Phase 1: 2,000 rows (< 262,144 default threshold, single active driver) -> streamed.
                    assertFactoryMatchesLegacy(orgSql, factory, compiler, context);
                    final String a1 = explain(compiler, context, "EXPLAIN ANALYZE " + orgSql);
                    Assert.assertFalse(a1, a1.contains(STREAMED_NOTE));
                    Assert.assertFalse(a1, a1.contains(PARALLEL_NOTE));

                    // Phase 2: INSERT 280,000 rows (total 282,000 > 262,144) -> parallel stored on SAME factory.
                    engine.execute(
                            "INSERT INTO t_org SELECT timestamp_sequence('2024-01-02', 700_000) ts, "
                                    + "x + 2_000 v, (x % 7)::INT b, (x % 97)::DOUBLE d FROM long_sequence(280_000)",
                            context
                    );
                    assertFactoryMatchesLegacy(orgSql, factory, compiler, context);
                    final String a2 = explain(compiler, context, "EXPLAIN ANALYZE " + orgSql);
                    Assert.assertTrue(a2, a2.contains(PARALLEL_NOTE));

                    // Phase 3: TRUNCATE + small INSERT (500 rows, single active driver) -> switches cleanly back to streamed.
                    engine.execute("TRUNCATE TABLE t_org", context);
                    engine.execute(
                            "INSERT INTO t_org SELECT timestamp_sequence('2024-01-05', 700_000) ts, "
                                    + "x v, (x % 7)::INT b, (x % 53)::DOUBLE d FROM long_sequence(500)",
                            context
                    );
                    assertFactoryMatchesLegacy(orgSql, factory, compiler, context);
                    final String a3 = explain(compiler, context, "EXPLAIN ANALYZE " + orgSql);
                    Assert.assertFalse(a3, a3.contains(STREAMED_NOTE));
                    Assert.assertFalse(a3, a3.contains(PARALLEL_NOTE));
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testWalSuspensionResumeAndCancelWhileSuspended() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-suspend", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "t_susp", 10_000);
                final String sql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 19 PRECEDING) m FROM t_susp";
                final StringSink expected = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);

                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long threshold : new long[]{100_000, 1_000}) {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);

                        // 1. Suspend at OPEN_STEP + pipeline stages and resume cleanly to completion.
                        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
                        final IdentityHashMap<Object, IntHashSet> paused = new IdentityHashMap<>();
                        final AtomicInteger openWaits = new AtomicInteger();
                        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                            synchronized (paused) {
                                final Object key = pipeline != null ? pipeline : sink;
                                if (!paused.computeIfAbsent(key, k -> new IntHashSet()).add(stage + 1)) {
                                    return;
                                }
                            }
                            if (stage == BatchTestHooks.OPEN_STEP) {
                                openWaits.incrementAndGet();
                            }
                            sink.accept(new InjectedWait(wakes));
                            throw QueryPendingException.INSTANCE;
                        });
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, w -> {
                            }));
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(factory.getMetadata(), actual);
                            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                                if (status == ResultBatch.Status.FAILED) {
                                    throw result.getFailure();
                                }
                                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                                    wake.run();
                                }
                                while (result.remaining() > 0) {
                                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                                }
                            }
                            TestUtils.assertEquals(sql, expected, actual);
                            Assert.assertTrue("expected OPEN_STEP suspension", openWaits.get() > 0);
                        } finally {
                            engine.getBatchTestHooks().setPendingInjection(null);
                        }

                        // 2. Suspend at OPEN_STEP, cancel circuit breaker while suspended, wake -> clean cancel + zero leak.
                        final ConcurrentLinkedQueue<Runnable> cancelWakes = new ConcurrentLinkedQueue<>();
                        final AtomicInteger openHit = new AtomicInteger();
                        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                            if (stage == BatchTestHooks.OPEN_STEP && openHit.incrementAndGet() == 1) {
                                sink.accept(new InjectedWait(cancelWakes));
                                throw QueryPendingException.INSTANCE;
                            }
                        });
                        final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
                        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                        ((SqlExecutionContextImpl) context).with(breaker);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, w -> {
                            }));
                            ResultBatch.Status status = result.poll();
                            if (status == ResultBatch.Status.PENDING) {
                                breaker.cancel();
                                for (Runnable wake; (wake = cancelWakes.poll()) != null; ) {
                                    wake.run();
                                }
                                while ((status = result.poll()) == ResultBatch.Status.PENDING || status == ResultBatch.Status.READY) {
                                    for (Runnable wake; (wake = cancelWakes.poll()) != null; ) {
                                        wake.run();
                                    }
                                    while (result.remaining() > 0) {
                                        result.nextRow();
                                    }
                                }
                            }
                            Assert.assertEquals(ResultBatch.Status.FAILED, status);
                            TestUtils.assertContains(result.getFailure().getMessage(), "cancelled by user");
                        } finally {
                            ((SqlExecutionContextImpl) context).with(previous);
                            engine.getBatchTestHooks().setPendingInjection(null);
                        }

                        // Verify clean recovery after cancelled suspension.
                        assertFactoryMatchesLegacy(sql, factory, compiler, context);
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testUpstreamVarietySymbolsOrderByDescAndDistinctLimit() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-variety", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE t_sym AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 700_000) ts,
                                        x v,
                                        (x % 50)::INT k,
                                        CASE WHEN x % 9 = 0 THEN NULL ELSE concat('s', x % 13) END::SYMBOL sym,
                                        CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 17 % 251) / 2.0 END d
                                    FROM long_sequence(8_000)
                                ) TIMESTAMP(ts) PARTITION BY HOUR
                                """,
                        context
                );
                engine.execute(
                        """
                                CREATE TABLE t_dim AS (
                                    SELECT (x % 50)::INT k, (x * 3) w FROM long_sequence(50)
                                )
                                """,
                        context
                );
                engine.execute(
                        """
                                CREATE TABLE t_single AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 1_000_000) ts,
                                        x v,
                                        CASE WHEN x % 5 = 0 THEN NULL ELSE concat('sym', x % 7) END::SYMBOL sym
                                    FROM long_sequence(6_000)
                                ) TIMESTAMP(ts)
                                """,
                        context
                );

                final String[] nativeAndParquetQueries = {
                        // UNION ALL upstream
                        "SELECT v, max(v) OVER (ROWS 19 PRECEDING) m FROM ("
                                + "SELECT v FROM t_sym UNION ALL SELECT v + 10_000 v FROM t_sym)",
                        // RIGHT JOIN upstream (exercises UpstreamHost / multi-phase upstream preparation)
                        "SELECT v, w, max(v) OVER (ROWS 19 PRECEDING) m FROM ("
                                + "SELECT a.v, b.w FROM t_sym a RIGHT JOIN t_dim b ON a.k = b.k ORDER BY b.k, a.v)",
                        // SAMPLE BY upstream
                        "SELECT ts, s, max(s) OVER (ORDER BY ts ROWS 9 PRECEDING) m FROM ("
                                + "SELECT ts, sum(v) s FROM t_sym SAMPLE BY 10s)",
                        // SYMBOL + lag + heavy sliding window over both partitioned and single-frame tables
                        "SELECT v, sym, lag(sym) OVER (ORDER BY ts) prev_s, "
                                + "max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m FROM t_sym",
                        "SELECT v, sym, lag(sym) OVER (ORDER BY ts) prev_s, "
                                + "max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m FROM t_single",
                        // ORDER BY ts DESC + query-level NULLS FIRST / NULLS LAST parity
                        "SELECT v, max(v) OVER (ORDER BY ts DESC ROWS 49 PRECEDING) m, "
                                + "sum(v) OVER (ORDER BY ts DESC RANGE '1' MINUTE PRECEDING) s FROM t_sym ORDER BY ts DESC NULLS FIRST",
                        "SELECT v, d, max(v) OVER (ORDER BY ts ROWS 29 PRECEDING) m FROM t_sym ORDER BY d ASC NULLS LAST, v ASC",
                        "SELECT v, d, max(v) OVER (ORDER BY ts ROWS 29 PRECEDING) m FROM t_sym ORDER BY d DESC NULLS FIRST, v ASC",
                };

                // UNNEST upstream
                final String unnestSql = "SELECT u, max(u) OVER (ROWS 19 PRECEDING) m "
                        + "FROM UNNEST(ARRAY[10.0, 2.0, 30.0, 5.0, 1.0, 99.0, 42.0, 7.0]) AS u(u)";

                for (String mode : new String[]{"", "ALTER TABLE t_sym CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                    if (!mode.isEmpty()) {
                        engine.execute(mode, context);
                    }
                    for (long threshold : new long[]{100_000, 1_000}) {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                        try {
                            for (String sql : nativeAndParquetQueries) {
                                assertMatchesLegacy(sql, compiler, context);
                            }
                            if (mode.isEmpty()) {
                                assertMatchesLegacy(unnestSql, compiler, context);
                            }
                        } finally {
                            engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                        }
                    }
                }

                // [B-M3] TIME_SERIES DISTINCT ... LIMIT must propagate isLimited and stay streamed.
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000);
                try {
                    final String distinctLimitSql = "SELECT DISTINCT ts, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m "
                            + "FROM t_sym LIMIT 5_000";
                    assertMatchesLegacy(distinctLimitSql, compiler, context);
                    final String dlAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + distinctLimitSql);
                    // Explicit I/O gives each Parquet partition its own morsel (2 active drivers -> streamed note),
                    // whereas mmap keeps the 8_000-row scan on 1 driver; neither mode may switch to parallel stored.
                    Assert.assertEquals(dlAnalyze, configuration.getBatchReadMode().isExplicit(), dlAnalyze.contains(STREAMED_NOTE));
                    Assert.assertFalse(dlAnalyze, dlAnalyze.contains(PARALLEL_NOTE));

                    // [B-L4] Mixed multi-step window (adaptive unpartitioned + streamed partitioned) keeps EXPLAIN ANALYZE note.
                    final String mixedSql = "SELECT max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) x, "
                            + "lag(v) OVER (PARTITION BY k ORDER BY ts) y FROM t_sym";
                    assertMatchesLegacy(mixedSql, compiler, context);
                    final String mixedAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + mixedSql);
                    Assert.assertTrue(mixedAnalyze, mixedAnalyze.contains(PARALLEL_NOTE));
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testParquetAndComputedVarcharMemoryGuardAndOomRecovery() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-varchar-mem", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                for (String readMode : new String[]{"mmap", "io"}) {
                    final String table = "t_vc_" + readMode;
                    engine.execute(
                            "CREATE TABLE " + table + " AS ("
                                    + "SELECT timestamp_sequence('2024-01-01', 1_000_000) ts,"
                                    + " x v,"
                                    + " concat('payload_value_', x)::VARCHAR s"
                                    + " FROM long_sequence(40_000)"
                                    + ") TIMESTAMP(ts) PARTITION BY HOUR",
                            context
                    );
                    // 1. Direct native VARCHAR pass-through: zero-copy under MMAP (parallelizes!)
                    //    vs non-zero-copy under IO (stays streamed!).
                    final String directVcSql = "SELECT v, s, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m FROM " + table;
                    // 2. Computed VARCHAR upstream of the window: non-direct-scan (-1) in BOTH MMAP and IO -> stays streamed!
                    final String computedVcSql = "SELECT v, s2, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m "
                            + "FROM (SELECT ts, v, concat(s, '_suffix') s2 FROM " + table + ")";

                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(5_000);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                    try {
                        assertMatchesLegacy(directVcSql, compiler, context);
                        final String directAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + directVcSql);
                        if ("mmap".equals(readMode)) {
                            Assert.assertTrue(directAnalyze, directAnalyze.contains(PARALLEL_NOTE));
                            Assert.assertFalse(directAnalyze, directAnalyze.contains(STREAMED_NOTE));
                        } else {
                            Assert.assertTrue(directAnalyze, directAnalyze.contains(STREAMED_NOTE));
                            Assert.assertFalse(directAnalyze, directAnalyze.contains(PARALLEL_NOTE));
                        }

                        assertMatchesLegacy(computedVcSql, compiler, context);
                        final String compAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + computedVcSql);
                        Assert.assertTrue(compAnalyze, compAnalyze.contains(STREAMED_NOTE));
                        Assert.assertFalse(compAnalyze, compAnalyze.contains(PARALLEL_NOTE));

                        // 3. Parquet table projecting VARCHAR under memory limit: must stay streamed in BOTH MMAP and IO!
                        engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET WHERE ts > 0", context);
                        try (io.questdb.cairo.TableReader reader = engine.getReader(table)) {
                            Assert.assertTrue(table + " must have converted Parquet partitions", reader.hasParquetPartitions());
                        }
                        assertMatchesLegacy(directVcSql, compiler, context);
                        final String pqAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + directVcSql);
                        Assert.assertTrue(pqAnalyze, pqAnalyze.contains(STREAMED_NOTE));
                        Assert.assertFalse(pqAnalyze, pqAnalyze.contains(PARALLEL_NOTE));
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    }
                }

                // 4. Ultra-tight OOM limit (64 KiB) fails cleanly with zero leaks and recovers on retry.
                final String simpleSql = "SELECT v, max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m FROM t_vc_mmap";
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(5_000);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 10);
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(simpleSql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        });
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
                assertMatchesLegacy(simpleSql, compiler, context);
            }, configuration, LOG);
        });
    }

    @Test
    public void testNestedAdaptiveAndUnionAllOverUnnestLeaveMorselAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-nested-unnest", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE t_arr AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 1_000_000) ts,
                                        ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE] a
                                    FROM long_sequence(200)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """,
                        context
                );
                // 1. Nested (chained) heavy adaptive windows over UNNEST (exercises DriverPipeline.leaveMorsel).
                final String nestedSql = """
                        SELECT
                            ts,
                            e,
                            max(m1) OVER (ORDER BY ts ROWS BETWEEN 7 PRECEDING AND CURRENT ROW) m2
                        FROM (
                            SELECT
                                ts,
                                e,
                                sum(e) OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) m1
                            FROM t_arr, UNNEST(a) u(e)
                        )""";
                // 2. UNION ALL over AdaptiveWindowInput over UNNEST (exercises PipelineSource.leaveMorsel).
                final String unionSql = """
                        SELECT 1 branch, ts, e, m FROM (
                            SELECT ts, e, max(e) OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) m
                            FROM t_arr, UNNEST(a) u(e)
                        )
                        UNION ALL
                        SELECT 2 branch, ts, e, m FROM (
                            SELECT ts, e, sum(e) OVER (ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) m
                            FROM t_arr, UNNEST(a) u(e)
                        )
                        ORDER BY branch, ts, e""";

                for (long threshold : new long[]{1_000_000, 100}) {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                    try {
                        assertMatchesLegacy(nestedSql, compiler, context);
                        assertMatchesLegacy(unionSql, compiler, context);
                        // Early close after 1 row must invoke leaveMorsel cleanly with zero leaks.
                        context.setQueryEngine(QueryEngine.BATCH);
                        for (String sql : new String[]{nestedSql, unionSql}) {
                            try (
                                    RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        }
                    } finally {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                    }
                }

                // 3. Tight memory limit failure during nested UNNEST adaptive execution cleans up with 0 leaks.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 10);
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(unionSql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        });
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // 4. Upstream rowError in streamed AdaptiveWindowInput propagates cleanly (never swallowed as 0 rows).
                final String errorSql = """
                        SELECT ts, max(v) OVER (ORDER BY ts ROWS 5 PRECEDING) m
                        FROM (
                            SELECT ts, CASE WHEN x = 50 THEN 'x' ELSE '1' END::INT v
                            FROM (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(100))
                        )""";
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000_000);
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(errorSql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final io.questdb.cairo.ImplicitCastException err = Assert.assertThrows(
                                io.questdb.cairo.ImplicitCastException.class,
                                () -> {
                                    while (cursor.hasNext()) {
                                        Assert.assertNotNull(cursor.getRecord());
                                    }
                                }
                        );
                        TestUtils.assertContains(err.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testConcurrentMultiQueryPoolStress() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-stress", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "t_native", 12_000);
                createTable(engine, context, "t_pq", 12_000);
                engine.execute("ALTER TABLE t_pq CONVERT PARTITION TO PARQUET WHERE ts > 0", context);

                final String[] sqls = {
                        "SELECT sum(m), max(s) FROM (SELECT max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m, sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t_native)",
                        "SELECT sum(m), max(s) FROM (SELECT max(v) OVER (ORDER BY ts ROWS 49 PRECEDING) m, sum(v) OVER (ORDER BY ts RANGE '1' MINUTE PRECEDING) s FROM t_pq)",
                        "SELECT count(f), min(f), max(f) FROM (SELECT last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS 99 PRECEDING) f FROM t_native)",
                        "SELECT count(f), min(f), max(f) FROM (SELECT first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS 99 PRECEDING) f FROM t_pq)",
                        "SELECT sum(m) FROM (SELECT max(v) OVER (ORDER BY ts ROWS 19 PRECEDING) m FROM t_native LIMIT 2_000)",
                        "SELECT sum(m) FROM (SELECT max(v) OVER (ORDER BY ts ROWS 19 PRECEDING) m FROM t_pq LIMIT 2_000)",
                };
                final String[] expected = new String[sqls.length];
                context.setQueryEngine(QueryEngine.LEGACY);
                for (int i = 0; i < sqls.length; i++) {
                    final StringSink sink = new StringSink();
                    TestUtils.printSql(compiler, context, sqls[i], sink);
                    expected[i] = sink.toString();
                }

                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(2_000);
                try {
                    final int threads = sqls.length;
                    final CyclicBarrier startBarrier = new CyclicBarrier(threads);
                    final AtomicReference<Throwable> firstFailure = new AtomicReference<>();
                    final Thread[] workers = new Thread[threads];
                    for (int i = 0; i < threads; i++) {
                        final int idx = i;
                        workers[i] = new Thread(() -> {
                            try (
                                    SqlCompiler c = engine.getSqlCompiler();
                                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 4)
                            ) {
                                ctx.setQueryEngine(QueryEngine.BATCH);
                                startBarrier.await();
                                for (int iter = 0; iter < 3; iter++) {
                                    final StringSink actual = new StringSink();
                                    TestUtils.printSql(c, ctx, sqls[idx], actual);
                                    TestUtils.assertEquals(sqls[idx], expected[idx], actual);
                                }
                            } catch (Throwable th) {
                                firstFailure.compareAndSet(null, th);
                            }
                        }, "adaptive-stress-" + i);
                        workers[i].start();
                    }
                    for (Thread t : workers) {
                        t.join();
                    }
                    if (firstFailure.get() != null) {
                        throw new AssertionError("Concurrent adaptive window stress failed", firstFailure.get());
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    private static void assertFactoryMatchesLegacy(
            String sql,
            RecordCursorFactory factory,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        final StringSink expected = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), actual);
            TestUtils.assertEquals(sql, expected, actual);
        }
    }

    private static final class InjectedWait extends TaskWait {
        private final ConcurrentLinkedQueue<Runnable> wakes;

        private InjectedWait(ConcurrentLinkedQueue<Runnable> wakes) {
            this.wakes = wakes;
        }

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
    }

    @Test
    public void testWindowDeadOutputPruningPreservesSubqueriesAndCtes() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("dead-prune", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE dp AS (
                                    SELECT
                                        x id,
                                        (x % 5)::INT k,
                                        concat('s', (x % 4)::INT)::SYMBOL sym,
                                        concat('t', (x % 9)::INT)::VARCHAR txt,
                                        (x * 7 % 53)::LONG v,
                                        CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 19) * 1.5 END d,
                                        timestamp_sequence('2024-01-01', 1_000_000) ts
                                    FROM long_sequence(400)
                                ) TIMESTAMP(ts) PARTITION BY HOUR""",
                        context
                );
                // 1) Single-step stored window dropping SYMBOL partition key, VARCHAR order key, and arg column.
                assertMatchesLegacy(
                        "SELECT id, sum(v) OVER (PARTITION BY sym ORDER BY txt ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) w FROM dp ORDER BY id",
                        compiler,
                        context
                );
                // 2) Multi-step window dropping partition/order/arg columns across steps.
                assertMatchesLegacy(
                        """
                                SELECT
                                    id,
                                    sum(v) OVER (PARTITION BY sym ORDER BY id) w1,
                                    avg(d) OVER (PARTITION BY k ORDER BY txt) w2
                                FROM dp
                                ORDER BY id""",
                        compiler,
                        context
                );
                // 3) Adaptive unpartitioned window dropping ts and d in both streamed and parallel stored modes.
                final String adaptiveSql =
                        "SELECT id, sum(d) OVER (ORDER BY ts RANGE BETWEEN 3_000_000 PRECEDING AND CURRENT ROW) s FROM dp";
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000_000);
                try {
                    assertMatchesLegacy(adaptiveSql, compiler, context);
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(100);
                try {
                    assertMatchesLegacy(adaptiveSql, compiler, context);
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
                // 4) Shared CTE result (sharedResults.isProducer == true) keeps all columns intact.
                assertMatchesLegacy(
                        """
                                WITH w AS (
                                    SELECT id, sym, k, sum(v) OVER (PARTITION BY k) s FROM dp
                                )
                                SELECT 1 tag, count(*) c, sum(s) t FROM w
                                UNION ALL
                                SELECT 2 tag, count(*) c, sum(id) t FROM w
                                ORDER BY tag""",
                        compiler,
                        context
                );
                // 5) Outer projection with CursorExpression subqueries (scalar timestamp & IN cursor bailout) stays intact.
                assertMatchesLegacy(
                        "SELECT id, sum(v) OVER (PARTITION BY k) s, ts = (SELECT max(ts) FROM dp) is_last, sym IN (SELECT sym FROM dp WHERE id <= 3) in_top FROM dp ORDER BY id",
                        compiler,
                        context
                );
                // 6) Sort payload projection directly above WindowPlan (SortedRows ingests ofAbsent() for dropped ts/v).
                assertMatchesLegacy(
                        "SELECT id, sum(v) OVER (ORDER BY ts) + 1 AS w FROM dp ORDER BY id DESC LIMIT 5",
                        compiler,
                        context
                );
                // 7) LateRead + dead pruning combined (unread id & sym go to LateRead while window-read k & v are pruned).
                for (String readMode : new String[]{"mmap", "io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    try {
                        assertMatchesLegacy(
                                "SELECT id, sym, sum(v) OVER (PARTITION BY k) w FROM dp ORDER BY id",
                                compiler,
                                context
                        );
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    }
                }
                // 8) Volatile/order-sensitive outer projection with LIMIT -5 (BatchLazyProjection + BatchLimit over dead SYMBOL).
                assertMatchesLegacy(
                        "SELECT id, sum(v) OVER (PARTITION BY sym ORDER BY ts) + rnd_int(1, 2, 0) * 0 w FROM dp LIMIT -5",
                        compiler,
                        context
                );
                // 9) Self-referencing outer projection (PhysicalProjection.addStages over dead ts & v).
                assertMatchesLegacy(
                        "SELECT id, sum(v) OVER (ORDER BY ts) w, w + 1 w2 FROM dp ORDER BY id",
                        compiler,
                        context
                );
            }, configuration, LOG);
        });
    }

    @Test
    public void testRangeFrameNullTimestampsParityStreamedVsStored() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("range-null-ts", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // Non-designated TIMESTAMP column holding NULL, values near i64::MIN + 5, 0, and far positives.
                engine.execute(
                        """
                                CREATE TABLE t_null_ts AS (
                                    SELECT
                                        x id,
                                        CASE
                                            WHEN x % 17 = 0 THEN NULL::TIMESTAMP
                                            WHEN x % 17 = 1 THEN (-9223372036854775803L)::TIMESTAMP
                                            WHEN x % 17 = 2 THEN (-9223372036854775798L)::TIMESTAMP
                                            WHEN x % 17 = 3 THEN (-9223372036854775780L)::TIMESTAMP
                                            ELSE ((x * 7) % 100)::TIMESTAMP
                                        END ts,
                                        CASE WHEN x % 5 = 0 THEN NULL::LONG ELSE x END v
                                    FROM long_sequence(1_200)
                                )""",
                        context
                );

                // Compare streamed (threshold=1_000_000) vs parallel StoredWindow (threshold=100)
                // across ASC (NULLS FIRST) and DESC (NULLS LAST), including max-distance RANGE and values frames.
                // Before [C1], WindowStream computed raw i64::abs_diff(NULL_TIME, i64::MIN + 5) == 5 <= 10,
                // leaking NULL rows into real-timestamp frames and diverging from StoredWindow.
                final String[] orders = {
                        "ORDER BY ts ASC",
                        "ORDER BY ts DESC",
                };
                for (String order : orders) {
                    final String sql = "SELECT id, ts, "
                            + "sum(v) OVER (" + order + " RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) s1, "
                            + "count(v) OVER (" + order + " RANGE BETWEEN UNBOUNDED PRECEDING AND 5 PRECEDING) c2, "
                            + "sum(v) OVER (" + order + " RANGE BETWEEN 9223372036854775807 PRECEDING AND CURRENT ROW) smax, "
                            + "first_value(v) OVER (" + order + " RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) fv, "
                            + "last_value(v) IGNORE NULLS OVER (" + order + " RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) lv "
                            + "FROM (SELECT id, ts, v FROM t_null_ts " + order + ", id)";

                    final StringSink streamedOut = new StringSink();
                    final StringSink storedOut = new StringSink();
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000_000);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.printSql(compiler, context, sql, streamedOut);
                    } finally {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                    }
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(100);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.printSql(compiler, context, sql, storedOut);
                        final String parallelAnalyze = explain(compiler, context, "EXPLAIN ANALYZE " + sql);
                        Assert.assertTrue(parallelAnalyze, parallelAnalyze.contains(PARALLEL_NOTE));
                    } finally {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                    }
                    TestUtils.assertEquals("Streamed vs Stored RANGE NULL_TIME parity failed for " + order, storedOut, streamedOut);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testAdaptiveStreamDrainBeforeErrorAndLeaveMorsel() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
            final TestWorkerPool pool = new TestWorkerPool("adaptive-c2", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                engine.execute("CREATE TABLE observed (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                final SeqTxnTracker commits = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("observed"));
                engine.execute(
                        """
                                CREATE TABLE t_err AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 360_000) ts,
                                        x
                                    FROM long_sequence(40_000)
                                ) TIMESTAMP(ts) PARTITION BY HOUR""",
                        context
                );
                // Force streamed execution on 4 drivers so sibling drivers buffer morsels ahead into WindowStream.kept
                // and coordinate via ProgressWait. 40,000 rows across 4 hour partitions (10,000 rows = 5 x 2048-row
                // batches per partition) gives 1 partition per driver morsel.
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000_000);
                try {
                    // 1. Deterministically pause morsel 0 (hour 0: rows 1..10_000) on x = 1 via wait_wal_table('observed')
                    //    while morsels 1..3 run ahead. Morsel 3 (hour 3: rows 30_001..40_000, 5 batches) buffers its
                    //    first 4 valid batches (30_001..38_192) into WindowStream.kept, then throws ImplicitCastException
                    //    at x = 39_000 in batch 4. AdaptiveWindowInput.Reader.next() must catch the thrown row error,
                    //    latch deferredError, drain all buffered valid batches via stream.drainBeforeError() (resuming
                    //    across QueryPendingException), and only then rethrow ImplicitCastException.
                    final String bufferedErrorSql = """
                            SELECT ts, x, max(v) OVER (ORDER BY ts ROWS 10 PRECEDING) m
                            FROM (
                                SELECT ts, x,
                                    CASE
                                        WHEN x = 1 AND wait_wal_table('observed') THEN '1'
                                        WHEN x = 39_000 THEN 'x'
                                        ELSE '1'
                                    END::INT v
                                FROM t_err
                            )""";
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(bufferedErrorSql, context).getRecordCursorFactory()) {
                        // Pass A: Full scan drains ALL valid rows from morsels 0..2 (30_000) + morsel 3's buffered batches
                        // (rows 30_001..38_192) before surfacing the deferred ImplicitCastException.
                        context.setQueryEngine(QueryEngine.LEGACY);
                        engine.execute("INSERT INTO observed VALUES (1)", context);
                        context.setQueryEngine(QueryEngine.BATCH);

                        final CountDownLatch aheadBuffered = new CountDownLatch(15);
                        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                            if (pipeline != null && stage == 0) {
                                aheadBuffered.countDown();
                            }
                        });
                        final long waitCountBefore = commits.getWaiterRegistrationCount();
                        final AtomicReference<TaskWait> pendingWait = new AtomicReference<>();
                        final TaskWait.Sink prevSink = TaskWait.enter(pendingWait::set);
                        int seen = 0;
                        Throwable failure = null;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                            boolean walDrained = false;
                            while (true) {
                                try {
                                    if (!cursor.hasNext()) {
                                        break;
                                    }
                                    Assert.assertEquals(++seen, cursor.getRecord().getLong(1));
                                } catch (QueryPendingException pending) {
                                    final CountDownLatch woken = new CountDownLatch(1);
                                    Objects.requireNonNull(pendingWait.getAndSet(null)).arm(woken::countDown);
                                    while (!woken.await(5, TimeUnit.MILLISECONDS)) {
                                        Assert.assertTrue(
                                                "Pass A timed out: walDrained=" + walDrained
                                                        + " waitCountBefore=" + waitCountBefore
                                                        + " waitCountNow=" + commits.getWaiterRegistrationCount()
                                                        + " aheadRemaining=" + aheadBuffered.getCount()
                                                        + " seen=" + seen,
                                                System.nanoTime() < deadline
                                        );
                                        if (!walDrained && commits.getWaiterRegistrationCount() > waitCountBefore) {
                                            Assert.assertTrue(
                                                    "timed out waiting for sibling drivers to buffer WindowStream.kept: remaining="
                                                            + aheadBuffered.getCount(),
                                                    aheadBuffered.await(15, TimeUnit.SECONDS)
                                            );
                                            walDrained = true;
                                            TestUtils.drainWalQueue(engine);
                                        }
                                    }
                                } catch (Throwable th) {
                                    failure = th;
                                    break;
                                }
                            }
                        } finally {
                            TaskWait.enter(prevSink);
                            engine.getBatchTestHooks().setPendingInjection(null);
                        }
                        Assert.assertTrue("Expected ImplicitCastException, got " + failure, failure instanceof ImplicitCastException);
                        TestUtils.assertContains(((ImplicitCastException) failure).getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                        Assert.assertTrue(
                                "Expected buffered batches before x=39_000 to drain (seen > 35_000, < 39_000), got " + seen,
                                seen > 35_000 && seen < 39_000
                        );

                        // Pass B: Stop early at 35_000 rows (inside morsel 3's drained WindowStream.kept batches) and close
                        // without error, exercising leaveMorsel() mid-drain across all 4 drivers.
                        context.setQueryEngine(QueryEngine.LEGACY);
                        engine.execute("INSERT INTO observed VALUES (2)", context);
                        context.setQueryEngine(QueryEngine.BATCH);

                        final CountDownLatch aheadBufferedB = new CountDownLatch(15);
                        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                            if (pipeline != null && stage == 0) {
                                aheadBufferedB.countDown();
                            }
                        });
                        final long waitCountBeforeB = commits.getWaiterRegistrationCount();
                        final AtomicReference<TaskWait> pendingWaitB = new AtomicReference<>();
                        final TaskWait.Sink prevSinkB = TaskWait.enter(pendingWaitB::set);
                        int seenB = 0;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final long deadlineB = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                            boolean walDrained = false;
                            while (seenB < 35_000) {
                                try {
                                    if (!cursor.hasNext()) {
                                        break;
                                    }
                                    Assert.assertEquals(++seenB, cursor.getRecord().getLong(1));
                                } catch (QueryPendingException pending) {
                                    final CountDownLatch woken = new CountDownLatch(1);
                                    Objects.requireNonNull(pendingWaitB.getAndSet(null)).arm(woken::countDown);
                                    while (!woken.await(5, TimeUnit.MILLISECONDS)) {
                                        Assert.assertTrue(
                                                "Pass B timed out: walDrained=" + walDrained
                                                        + " waitCountBefore=" + waitCountBeforeB
                                                        + " waitCountNow=" + commits.getWaiterRegistrationCount()
                                                        + " aheadRemaining=" + aheadBufferedB.getCount()
                                                        + " seen=" + seenB,
                                                System.nanoTime() < deadlineB
                                        );
                                        if (!walDrained && commits.getWaiterRegistrationCount() > waitCountBeforeB) {
                                            Assert.assertTrue("timed out waiting for sibling drivers to buffer WindowStream.kept",
                                                    aheadBufferedB.await(15, TimeUnit.SECONDS));
                                            walDrained = true;
                                            TestUtils.drainWalQueue(engine);
                                        }
                                    }
                                }
                            }
                        } finally {
                            TaskWait.enter(prevSinkB);
                            engine.getBatchTestHooks().setPendingInjection(null);
                        }
                        Assert.assertEquals(35_000, seenB);
                    }

                    // 2. Early failure in morsel 0 while drivers 1..3 run morsels ahead must wake all parked sibling drivers.
                    final String earlyErrorSql = """
                            SELECT ts, x, max(v) OVER (ORDER BY ts ROWS 10 PRECEDING) m
                            FROM (
                                SELECT ts, x, CASE WHEN x = 500 THEN 'x' ELSE '1' END::INT v
                                FROM t_err
                            )""";
                    try (
                            RecordCursorFactory factory = compiler.compile(earlyErrorSql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final ImplicitCastException err = Assert.assertThrows(
                                ImplicitCastException.class,
                                () -> {
                                    while (cursor.hasNext()) {
                                        Assert.assertNotNull(cursor.getRecord());
                                    }
                                }
                        );
                        TestUtils.assertContains(err.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                    }

                    // 3. Early close after 1 row on multi-driver streamed AdaptiveWindowInput releases kept leases cleanly.
                    final String cleanSql = "SELECT ts, x, max(x) OVER (ORDER BY ts ROWS 10 PRECEDING) m FROM t_err";
                    try (RecordCursorFactory factory = compiler.compile(cleanSql, context).getRecordCursorFactory()) {
                        for (int iter = 0; iter < 5; iter++) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1L, cursor.getRecord().getLong(1));
                            }
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testStoredWindowExecutionPinConcurrentUnpinAndMultiMorsel() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            try {
                final TestWorkerPool pool = new TestWorkerPool("h1-exec-pin", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute(
                            """
                                    CREATE TABLE w_pin_race AS (
                                        SELECT
                                            x v,
                                            (x % 32)::INT k,
                                            rpad((x % 13)::VARCHAR, 64, 'p')::VARCHAR w,
                                            timestamp_sequence('2024-01-01', 1_000_000) ts
                                        FROM long_sequence(24_000)
                                    ) TIMESTAMP(ts) PARTITION BY DAY""",
                            context
                    );
                    context.setQueryEngine(QueryEngine.BATCH);

                    // 1. Deterministic CyclicBarrier race between StoredWindow.Rows unpin (Rows.free -> ExecutionPin.detach)
                    //    and ExecutionMemory.end(isFailed=false/true) on clean and failing cursor closes.
                    final String cleanPinSql = "SELECT v, w || '_shared' s, row_number() OVER (ORDER BY v DESC) rn FROM w_pin_race WHERE v <= 80";
                    final String failingPinSql = """
                            SELECT v, s, rn, CASE WHEN rn = 1_500 THEN 'x' ELSE '1' END::INT err
                            FROM (
                                SELECT v, w || '_shared' s, row_number() OVER (ORDER BY v DESC) rn
                                FROM w_pin_race
                                WHERE v <= 2_200
                            )""";

                    for (boolean isFailedCase : new boolean[]{false, true}) {
                        final String sql = isFailedCase ? failingPinSql : cleanPinSql;
                        final int rounds = isFailedCase ? 120 : 300;
                        final CyclicBarrier startBarrier = new CyclicBarrier(2);
                        final CyclicBarrier endBarrier = new CyclicBarrier(2);
                        final AtomicReference<QuietCloseable> pinRef = new AtomicReference<>();
                        final AtomicBoolean abort = new AtomicBoolean();
                        final AtomicReference<Throwable> workerFailure = new AtomicReference<>();

                        final Thread unpinner = new Thread(() -> {
                            try {
                                for (int i = 0; i < rounds; i++) {
                                    startBarrier.await();
                                    if (abort.get()) {
                                        return;
                                    }
                                    final QuietCloseable pin = pinRef.getAndSet(null);
                                    if (pin != null) {
                                        pin.close();
                                    }
                                    endBarrier.await();
                                }
                            } catch (Throwable th) {
                                workerFailure.compareAndSet(null, th);
                            }
                        }, "stored-window-unpinner-" + isFailedCase);
                        unpinner.start();
                        try (RecordCursorFactory factory = engine.select(sql, context)) {
                            for (int i = 0; i < rounds; i++) {
                                final MemoryTracker tracker;
                                final RecordCursor cursor = factory.getCursor(context);
                                boolean closed = false;
                                try {
                                    tracker = Objects.requireNonNull(context.getMemoryTracker());
                                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                                    Assert.assertTrue(result.ensureRows());
                                    final ColumnView colS = Objects.requireNonNull(result.denseColumn(1));
                                    pinRef.set(Objects.requireNonNull(colS.retainData()));
                                    if (isFailedCase) {
                                        // Consume remaining batches to trigger the row error at rn = 1_500
                                        // so cursor.close() invokes ExecutionMemory.end(isFailed=true, ...).
                                        Assert.assertThrows(ImplicitCastException.class, () -> {
                                            while (result.remaining() > 0) {
                                                result.nextRow().getInt(3);
                                            }
                                            while (result.ensureRows()) {
                                                while (result.remaining() > 0) {
                                                    result.nextRow().getInt(3);
                                                }
                                            }
                                        });
                                    }
                                    // Release worker thread and close cursor simultaneously at the barrier.
                                    startBarrier.await();
                                    cursor.close();
                                    closed = true;
                                    endBarrier.await();
                                } finally {
                                    if (!closed) {
                                        cursor.close();
                                    }
                                }
                                Assert.assertEquals("round " + i + " leaked memory", 0, tracker.getUsed());
                            }
                        } catch (Throwable th) {
                            abort.set(true);
                            startBarrier.reset();
                            endBarrier.reset();
                            throw th;
                        } finally {
                            unpinner.join();
                        }
                        if (workerFailure.get() != null) {
                            throw new AssertionError("Concurrent ExecutionPin unpin worker failed", workerFailure.get());
                        }
                    }

                    // 2. Multi-morsel BlockingWindow (HashGroups -> Projection -> BlockingWindow on the same
                    //    driver segment) pinning multiple distinct Rows morsels simultaneously on one ExecutionPin
                    //    across ExecutionMemory.end() -> leavePinned(), plus a second execution while execution #1's
                    //    pins remain live and an unpinned multi-morsel execution exercising Rows recycling.
                    final String multiMorselSql = """
                            SELECT k, g, s, sum(c) OVER (PARTITION BY k, g ORDER BY c DESC) w2
                            FROM (
                                SELECT k, g, x || '_shared' s, c
                                FROM (
                                    SELECT k, v g, first(rpad(w, 200, 'x')) x, count(*) c
                                    FROM w_pin_race
                                    GROUP BY k, v
                                )
                            )""";
                    final StringSink planSink = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + multiMorselSql, planSink);
                    Assert.assertTrue(
                            "Expected per-morsel BlockingWindow in plan:\n" + planSink,
                            planSink.toString().contains("finds each partition in one part of its input")
                    );
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try (RecordCursorFactory factory = engine.select(multiMorselSql, context)) {
                        final MemoryTracker tracker;
                        final ObjList<QuietCloseable> pins = new ObjList<>();
                        final ObjList<BufferOwner> owners = new ObjList<>();
                        try {
                            long rowsRead = 0;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                tracker = Objects.requireNonNull(context.getMemoryTracker());
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                                while (result.ensureRows()) {
                                    final ColumnView colS = Objects.requireNonNull(result.denseColumn(2));
                                    final BufferOwner owner = colS.getDataOwner();
                                    if (owner != null && owners.indexOf(owner) < 0) {
                                        owners.add(owner);
                                        pins.add(Objects.requireNonNull(colS.retainData()));
                                    }
                                    while (result.remaining() > 0) {
                                        result.nextRow();
                                        rowsRead++;
                                    }
                                }
                            }
                            Assert.assertEquals(24_000L, rowsRead);
                            // With 2 workers and > PARALLEL_GROUPS (16_384) groups, >= 4 distinct owners
                            // guarantees at least one BlockingWindow driver pinned multiple distinct
                            // StoredWindow.Rows morsels on the same ExecutionPin.
                            Assert.assertTrue(
                                    "Expected >= 4 distinct StoredWindow.Rows morsels, got " + owners.size(),
                                    owners.size() >= 4
                            );
                            // All pins outlive cursor.close() -> ExecutionMemory.end() leaves PinnedMemory alive.
                            final long usedWithAll = tracker.getUsed();
                            Assert.assertTrue("Expected pinned memory while all pins are live, got " + usedWithAll, usedWithAll > 0);

                            // Run a second unpinned execution on the same factory while execution #1's pins are still live;
                            // verifies fresh ExecutionPin isolation and multi-morsel Rows recycling on clean release.
                            long secondRows = 0;
                            try (RecordCursor cursor2 = factory.getCursor(context)) {
                                final ResultBatch result2 = Objects.requireNonNull(ResultBatch.of(cursor2));
                                while (result2.ensureRows()) {
                                    while (result2.remaining() > 0) {
                                        result2.nextRow();
                                        secondRows++;
                                    }
                                }
                            }
                            Assert.assertEquals(24_000L, secondRows);
                            Assert.assertTrue("Expected execution #1 pins still tracked after execution #2", tracker.getUsed() > 0);

                            // Release pins one by one; pinned memory must remain live until the very last pin closes.
                            for (int i = 0, n = pins.size(); i < n; i++) {
                                pins.getQuick(i).close();
                                pins.setQuick(i, null);
                                if (i + 1 < n) {
                                    Assert.assertTrue(
                                            "Expected memory still tracked with " + (n - 1 - i) + " pins live",
                                            tracker.getUsed() > 0
                                    );
                                }
                            }
                            Assert.assertEquals(0, tracker.getUsed());
                        } finally {
                            for (int i = 0, n = pins.size(); i < n; i++) {
                                final QuietCloseable pin = pins.getQuick(i);
                                if (pin != null) {
                                    pin.close();
                                }
                            }
                        }
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }, configuration, LOG);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testBlockingWindowRowsRecyclingAndAdaptiveDriverMemory() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("m1-rows-recycle", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE t_recycle AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 1_000_000) ts,
                                        (x % 64)::INT k,
                                        x v
                                    FROM long_sequence(12_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                // Chained non-streamable window over the same PARTITION BY key with computed VARCHAR pass-through:
                // step 2 runs BlockingWindow across many morsels with shareMode == 2 (registerMemory -> free -> recycle).
                final String chainedBlockingSql = """
                        SELECT k, s, v,
                            sum(v) OVER (PARTITION BY k ORDER BY v DESC) w1,
                            sum(v) OVER (PARTITION BY k ORDER BY ts DESC) w2
                        FROM (
                            SELECT k, ts, v, concat('payload_', v::VARCHAR) s
                            FROM t_recycle
                        )
                        ORDER BY v""";
                assertMatchesLegacy(chainedBlockingSql, compiler, context);

                // Multi-driver streamed AdaptiveWindowInput re-execution verifies per-driver ExecutionMemory isolation
                // (only driver 0 binds scope.getDriverMemory()).
                final String streamedSql = "SELECT ts, v, max(v) OVER (ORDER BY ts ROWS 31 PRECEDING) m FROM t_recycle";
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(1_000_000);
                try {
                    assertMatchesLegacy(streamedSql, compiler, context);
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testCountCharOverWindowExcludesZeroNulls() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("m2-count-char", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE t_char AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 1_000_000) ts,
                                        x,
                                        (x % 5)::INT k,
                                        CASE
                                            WHEN x % 3 = 0 THEN NULL::CHAR
                                            WHEN x % 3 = 1 THEN 'a'
                                            ELSE 'z'
                                        END c
                                    FROM long_sequence(1_500)
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                final String[] sqls = {
                        "SELECT x, count(c) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) cnt FROM t_char",
                        "SELECT x, count(c) OVER (ORDER BY ts ROWS 7 PRECEDING) cnt FROM t_char",
                        "SELECT x, count(c) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) cnt FROM t_char",
                        "SELECT x, count(c) OVER (PARTITION BY k ORDER BY ts ROWS 5 PRECEDING) cnt FROM t_char ORDER BY x",
                        "SELECT x, count(c) OVER (PARTITION BY k) cnt FROM t_char ORDER BY x",
                        "SELECT x, count(c) OVER (ORDER BY ts RANGE BETWEEN 4_000_000 PRECEDING AND CURRENT ROW) cnt FROM t_char",
                };
                for (long threshold : new long[]{1_000_000, 100}) {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                    try {
                        for (String sql : sqls) {
                            assertMatchesLegacy(sql, compiler, context);
                        }
                    } finally {
                        engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                    }
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testStreamedAdaptiveWindowUnderBlockingConsumersAboveBatchLimit() throws Exception {
        // Blocking consumers (GROUP BY / ORDER BY) call serveLongBatches(); AdaptiveWindowInput's streamed
        // branch must keep its upstream pipeline on normal batches so WindowStream never receives > 4,096 rows.
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("aw-blocking", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                createTable(engine, context, "aw_block", 35_000);
                final String inner = "SELECT v, b, stddev_samp(d) OVER (ORDER BY ts) sd, "
                        + "last_value(d) IGNORE NULLS OVER (ORDER BY ts) lv FROM aw_block";
                final String[] queries = {
                        "SELECT b, count(), round(sum(sd), 2), round(sum(lv), 2) FROM (" + inner + ") GROUP BY b ORDER BY b",
                        "SELECT v, b, round(sd, 4), lv FROM (" + inner + ") ORDER BY sd DESC, v ASC LIMIT 50",
                        "SELECT v, b, round(sd, 4), lv FROM (" + inner + ") ORDER BY b ASC, v DESC"
                };
                engine.getBatchTestHooks().setSmallDataShared(true);
                try {
                    for (String sql : queries) {
                        final String plan = explain(compiler, context, "EXPLAIN " + sql);
                        Assert.assertTrue(sql + "\n" + plan, plan.contains("Window"));
                        Assert.assertFalse(sql + "\n" + plan, plan.contains("Cached Window"));
                        assertMatchesLegacy(sql, compiler, context);
                        final String analyze = explain(compiler, context, "EXPLAIN ANALYZE " + sql);
                        Assert.assertTrue(sql + "\n" + analyze, analyze.contains(STREAMED_NOTE));
                        Assert.assertFalse(sql + "\n" + analyze, analyze.contains(PARALLEL_NOTE));
                    }
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }, configuration, LOG);
        });
    }

    private static void assertMatchesLegacy(
            String sql,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        final StringSink expected = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                actual.clear();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    TestUtils.assertEquals(sql, expected, actual);
                }
            }
        }
    }

    private static void createTable(
            io.questdb.cairo.CairoEngine engine,
            SqlExecutionContext context,
            String name,
            int rows
    ) throws Exception {
        engine.execute(
                "CREATE TABLE " + name + " AS ("
                        + "SELECT timestamp_sequence('2024-01-01', 700_000) ts,"
                        + " x v,"
                        + " (x % 7)::INT b,"
                        + " CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 31 % 301) / 2.0 END d"
                        + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY",
                context
        );
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink sink = new StringSink();
        context.setQueryEngine(QueryEngine.BATCH);
        TestUtils.printSql(compiler, context, sql, sink);
        return sink.toString();
    }
}
