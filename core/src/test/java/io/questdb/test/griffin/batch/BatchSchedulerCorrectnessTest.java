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
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentScheduler;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic regression tests for batch scheduler ownership, decode-page budget,
 * shared-work release on dropped morsels, and runtime filter correctness.
 */
public class BatchSchedulerCorrectnessTest extends AbstractCairoTest {

    // G3: BuildRowNumbers omitted columns read only by a Level-4 runtime filter between JOIN and GROUP BY.
    @Test(timeout = 30_000)
    public void testBuildRowNumbersWithLevel4RuntimeFilter() throws Exception {
        assertOnWorkers(3, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE t1 AS (SELECT (x * 4 % 53)::INT a, (x % 5)::INT b, x c FROM long_sequence(7))",
                    context
            );
            final String[] queries = {
                    """
                    SELECT count() n, sum(a) a, sum(b) b, sum(c) c, min(a)::LONG d, max(c) e
                    FROM (
                        SELECT /*+ runtime_filter */ x2.a a, x3.b b, x2.c c
                        FROM (SELECT x1.a, x1.b, sum(x0.c) c FROM t1 x0 LEFT JOIN t1 x1 ON x0.a = x1.a GROUP BY x1.a, x1.b) x2
                        JOIN t1 x3 ON x2.a = x3.a
                    )
                    """,
                    """
                    SELECT /*+ runtime_filter */ count()
                    FROM (SELECT x1.a, x1.b, sum(x0.c) c FROM t1 x0 LEFT JOIN t1 x1 ON x0.a = x1.a GROUP BY x1.a, x1.b) x2
                    JOIN t1 x3 ON x2.a = x3.a
                    """,
                    // Intervening projection renaming the join output column before GROUP BY
                    """
                    SELECT /*+ runtime_filter */ count(), sum(x2.c)
                    FROM (
                        SELECT k, b, sum(c) c
                        FROM (SELECT x1.a AS k, x1.b AS b, x0.c AS c FROM t1 x0 LEFT JOIN t1 x1 ON x0.a = x1.a)
                        GROUP BY k, b
                    ) x2
                    JOIN t1 x3 ON x2.k = x3.a
                    """,
                    // Composite-key runtime filter above LEFT JOIN + GROUP BY
                    """
                    SELECT /*+ runtime_filter */ count(), sum(x2.c)
                    FROM (SELECT x1.a, x1.b, sum(x0.c) c FROM t1 x0 LEFT JOIN t1 x1 ON x0.a = x1.a AND x0.b = x1.b GROUP BY x1.a, x1.b) x2
                    JOIN t1 x3 ON x2.a = x3.a AND x2.b = x3.b
                    """,
                    // Intervening FilterPlan between LEFT JOIN and GROUP BY
                    """
                    SELECT /*+ runtime_filter */ count(), sum(x2.c)
                    FROM (
                        SELECT a, b, sum(c) c
                        FROM (SELECT x1.a, x1.b, x0.c FROM t1 x0 LEFT JOIN t1 x1 ON x0.a = x1.a)
                        WHERE b >= 0
                        GROUP BY a, b
                    ) x2
                    JOIN t1 x3 ON x2.a = x3.a
                    """,
                    // 3-way join with BuildRowNumbers and runtime_filter
                    """
                    SELECT /*+ runtime_filter */ count(), sum(x2.c)
                    FROM (
                        SELECT x1.a, x2i.b, sum(x0.c) c
                        FROM t1 x0
                        LEFT JOIN t1 x1 ON x0.a = x1.a
                        LEFT JOIN t1 x2i ON x1.a = x2i.a
                        GROUP BY x1.a, x2i.b
                    ) x2
                    JOIN t1 x3 ON x2.a = x3.a
                    """,
            };
            final String[] expectedResults = {
                    "n\ta\tb\tc\td\te\n7\t112\t13\t28\t4\t7\n",
                    "count\n7\n",
                    "count\tsum\n7\t28\n",
                    "count\tsum\n7\t28\n",
                    "count\tsum\n7\t28\n",
                    "count\tsum\n7\t28\n",
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedResults[q];
                final QueryEngine prev = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 2; run++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink sink = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            Assert.assertEquals("run " + run + ": " + sql, expected, sink.toString());
                        }
                    }
                } finally {
                    context.setQueryEngine(prev);
                }
            }
        });
    }

    // G1: Nested shared CTE where an empty join side stops the outer shared reader while it owns the inner shared producer.
    @Test(timeout = 30_000)
    public void testNestedSharedCteHangOnEmptyLeftJoin() throws Exception {
        assertOnWorkers(2, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE t4 AS (SELECT (x % 53)::INT a, (x % 5)::INT b, x c FROM long_sequence(180_000))",
                    context
            );
            engine.execute(
                    "CREATE TABLE t3 AS (SELECT (x % 53)::INT a, (x % 5)::INT b, x c FROM long_sequence(60_000))",
                    context
            );
            final String[] queries = {
                    """
                    WITH s1 AS (SELECT a, max(b) b, sum(c) c FROM t4 GROUP BY a),
                         s2 AS (SELECT a, max(b) b, sum(c) c FROM s1 GROUP BY a)
                    SELECT count() FROM (
                        SELECT e.a FROM (SELECT a, max(b) b FROM t4 WHERE c < 0 GROUP BY a) e LEFT JOIN s2 ON e.a = s2.a
                        UNION ALL SELECT a FROM s1
                        UNION ALL SELECT a FROM s2
                    )
                    """,
                    """
                    WITH per_a AS (SELECT a, max(b) b, sum(c) c FROM t4 GROUP BY a),
                         per_b AS (SELECT b, count() n, sum(c) c FROM per_a GROUP BY b)
                    SELECT count() FROM (
                        SELECT f.a, f.c - p.c d FROM (SELECT a, b, sum(c) c FROM t3 WHERE c < 0 GROUP BY a, b) f LEFT JOIN per_b p ON f.b = p.b
                        UNION ALL SELECT a, c FROM per_a
                        UNION ALL SELECT b, c FROM per_b
                    )
                    """,
            };
            // t4 has 53 distinct a (0..52), each with max(b) = 4, so s1=53, s2=53, per_a=53, per_b=1.
            final String[] expectedCounts = {
                    "count\n106\n",
                    "count\n54\n",
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedCounts[q];
                for (int run = 0; run < 4; run++) {
                    final String actual = runBatchWithWatchdog(engine, compiler, context, sql, 5_000L);
                    Assert.assertEquals("run " + run + ": " + sql, expected, actual);
                }
            }
        });
    }

    // C1a & C1b: Lone driver stop and paused fan-out holding Parquet decode pages under any memory limit (including 64 GB).
    @Test(timeout = 60_000)
    public void testParquetDecodePageBudgetAloneAndFanOut() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            createParquetTestTables(engine, context);
            final String[] queries = {
                    // C1a: stopped lone driver behind LIMIT 3000
                    "SELECT count(), sum(length(a.s)) FROM p a ASOF JOIN p b WHERE a.k IN (SELECT k FROM p WHERE length(s) > 5 LIMIT 3000)",
                    // C1b: paused lone driver feeding fan-out into ASOF/LT join
                    "SELECT b.k, count(), sum(length(a.s)) FROM (SELECT * FROM p WHERE length(s) > 5 LIMIT 3000) a ASOF JOIN p b GROUP BY b.k ORDER BY b.k",
                    "SELECT count(), sum(length(a.s)) FROM (SELECT * FROM p WHERE length(s) > 5 LIMIT 3000) a LT JOIN p b JOIN d ON a.k = d.k AND b.k = d.k",
            };
            final long[] generousLimits = {64L << 30, 64L << 20};
            final long[] tightLimits = {8L << 20, 4L << 20, 2L << 20};

            for (String sql : queries) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final String expected = runQuery(compiler, context, QueryEngine.BATCH, sql);
                for (long limit : generousLimits) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    for (int run = 0; run < 3; run++) {
                        final String actual = runBatchWithWatchdog(engine, compiler, context, sql, 5_000L);
                        Assert.assertEquals("limit=" + limit + " run=" + run + " " + sql, expected, actual);
                    }
                }
                for (long limit : tightLimits) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    for (int run = 0; run < 2; run++) {
                        runBatchAllowOomWithWatchdog(engine, compiler, context, sql, expected, 5_000L);
                    }
                }
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        });
    }

    // C1 (parallel stopped segment): LIMIT stops a parallel segment while one driver is running and holds decode pages.
    @Test(timeout = 60_000)
    public void testParquetDecodePageBudgetParallelStoppedSegment() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            createParquetTestTables(engine, context);
            final String[] queries = {
                    "SELECT count(), sum(length(a.s)) FROM p a ASOF JOIN p b WHERE a.k IN (SELECT k FROM p WHERE length(s) > 5 LIMIT 3000)",
                    "SELECT count() c, sum(k) k, sum(length(s)) l FROM (SELECT k, v, s FROM (SELECT a.k, b.v, a.s FROM p a ASOF JOIN p b) WHERE k IN (SELECT k FROM (SELECT k, v, s FROM (SELECT k, v, s FROM (SELECT k, v, s FROM p WHERE k <> 7) UNION ALL SELECT k, v, s FROM (SELECT k, v, s FROM p WHERE length(s) > 5)) LIMIT 3000)))",
            };
            final long[] limits = {64L << 30, 64L << 20};
            final long[] tightLimits = {8L << 20, 4L << 20, 2L << 20};
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                for (String sql : queries) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final String expected = runQuery(compiler, context, QueryEngine.BATCH, sql);
                    for (long limit : limits) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        for (int run = 0; run < 15; run++) {
                            final String actual = runBatchWithWatchdog(engine, compiler, context, sql, 5_000L);
                            Assert.assertEquals("limit=" + limit + " run=" + run + " " + sql, expected, actual);
                        }
                    }
                    for (long limit : tightLimits) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        for (int run = 0; run < 2; run++) {
                            runBatchAllowOomWithWatchdog(engine, compiler, context, sql, expected, 5_000L);
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    // G2: Valid runtime_filter queries with cyclic dependencies across sibling preparations must succeed with exact rows.
    @Test(timeout = 30_000)
    public void testRuntimeFilterCycleDoesNotFail() throws Exception {
        assertOnWorkers(3, (engine, compiler, context) -> {
            final int[] rows = {0, 7, 40, 60, 90, 1};
            for (int i = 0; i < rows.length; i++) {
                engine.execute(
                        "CREATE TABLE t" + i + " AS (SELECT (x * " + (3 + i) + " % 53)::INT a, (x % 5)::INT b, x c FROM long_sequence(" + rows[i] + "))",
                        context
                );
            }
            final String[] queries = {
                    // probes/cycle.sql line 1
                    "WITH w0 AS (SELECT /*+ runtime_filter */ x1.a a, x0.b b, x1.c c FROM t5 x0 FULL JOIN t3 x1 ON x0.a = x1.a), "
                            + "w1 AS (SELECT /*+ runtime_filter */ x3.a a, x2.b b, x2.c c FROM (SELECT DISTINCT a, b, c FROM w0) x2 JOIN t3 x3 ON x2.a = x3.a), "
                            + "w2 AS (SELECT a, max(b) b, sum(c) c FROM (SELECT DISTINCT a, b, c FROM w1) GROUP BY a) "
                            + "SELECT /*+ runtime_filter */ count() n, sum(a) a, sum(b) b, sum(c) c, min(a)::LONG d, max(c) e FROM ("
                            + "SELECT /*+ runtime_filter */ x4.a a, x5.b b, x4.c c FROM w0 x4 "
                            + "JOIN w0 x5 ON x4.a = x5.a AND x4.b = x5.b "
                            + "JOIN (SELECT /*+ runtime_filter */ x8.a a, x7.b b, x7.c c FROM (SELECT DISTINCT a, b, c FROM w1) x7 "
                            + "FULL JOIN (SELECT a, max(b) b, sum(c) c FROM t4 GROUP BY a) x8 ON x7.a = x8.a AND x7.b = x8.b "
                            + "JOIN (SELECT /*+ runtime_filter */ x12.a a, x11.b b, x12.c c FROM t4 x10 JOIN w1 x11 ON x10.a = x11.a AND x10.b = x11.b JOIN t4 x12 ON x10.a = x12.a) x9 ON x7.a = x9.a) x6 ON x4.a = x6.a "
                            + "WHERE x4.a IN (SELECT a FROM (SELECT /*+ runtime_filter */ x15.a a, x15.b b, x15.c c FROM w1 x13 JOIN t1 x14 ON x13.a = x14.a AND x13.b = x14.b RIGHT JOIN t2 x15 ON x13.a = x15.a WHERE x13.a IN (SELECT a FROM t4))))",
                    // probes/cycle.sql line 2
                    "WITH w0 AS (SELECT a, b, c FROM (SELECT /*+ runtime_filter */ x2.a a, x2.b b, x2.c c FROM t2 x0 JOIN t0 x1 ON x0.a = x1.a AND x0.b = x1.b JOIN t3 x2 ON x0.a = x2.a) WHERE c > 17), "
                            + "w1 AS (SELECT x4.a a, x3.b b, x3.c c FROM (SELECT DISTINCT a, b, c FROM t2) x3 JOIN (SELECT a, max(b) b, sum(c) c FROM t1 GROUP BY a) x4 ON x3.a = x4.a AND x3.b = x4.b), "
                            + "w2 AS (SELECT /*+ runtime_filter */ x5.a a, x5.b b, x5.c c FROM (SELECT DISTINCT a, b, c FROM t0) x5 JOIN (SELECT x8.a a, x9.b b, x8.c c FROM w0 x7 JOIN t1 x8 ON x7.a = x8.a AND x7.b = x8.b JOIN w1 x9 ON x7.a = x9.a) x6 ON x5.a = x6.a) "
                            + "SELECT /*+ runtime_filter */ count() n, sum(a) a, sum(b) b, sum(c) c, min(a)::LONG d, max(c) e FROM ("
                            + "SELECT /*+ runtime_filter */ x16.a a, x16.b b, x16.c c FROM ("
                            + "SELECT /*+ runtime_filter */ x12.a a, x12.b b, x11.c c FROM t3 x11 "
                            + "JOIN (SELECT /*+ runtime_filter */ x13.a a, x13.b b, x15.c c FROM w2 x13 JOIN t1 x14 ON x13.a = x14.a RIGHT JOIN t4 x15 ON x13.a = x15.a AND x13.b = x15.b) x12 ON x11.a = x12.a "
                            + "WHERE x11.a IN (SELECT a FROM t2)) x10 JOIN w1 x16 ON x10.a = x16.a AND x10.b = x16.b)",
            };
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                for (String sql : queries) {
                    final String plainSql = sql.replace("/*+ runtime_filter */ ", "");
                    final String expected = runBatchWithWatchdog(engine, compiler, context, plainSql, 5_000L);
                    final String actual = runBatchWithWatchdog(engine, compiler, context, sql, 5_000L);
                    Assert.assertEquals(sql, expected, actual);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    // C2: Driver holding SharedWork.worker drops its morsel after an earlier morsel fails; head morsel must not hang.
    @Test(timeout = 30_000)
    public void testSharedWorkLeaveOnDroppedMorsel() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("shared-work-c2", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                engine.execute(
                        "CREATE TABLE seq AS (SELECT x n, timestamp_sequence(0, 3_600_000_000L) ts FROM long_sequence(512)) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                context.setQueryEngine(QueryEngine.BATCH);

                final String predicate = "test_latched_counter() AND n > (SELECT 0L FROM long_sequence(1) WHERE wait_wal_table('foo'))";
                final String[] queries = {
                        "SELECT ts, count() FROM seq WHERE " + predicate + " SAMPLE BY 1d",
                        "SELECT count(), sum(a.n) FROM (SELECT * FROM seq WHERE " + predicate + ") a ASOF JOIN seq b",
                };

                for (String sql : queries) {
                    for (int run = 0; run < 3; run++) {
                        breaker.reset();
                        engine.execute("INSERT INTO foo VALUES (42)", context);
                        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo"));
                        final long prevRegistrations = tracker.getWaiterRegistrationCount();
                        final CountDownLatch headWaitingOnSharedWork = new CountDownLatch(1);
                        final CountDownLatch middleFailed = new CountDownLatch(1);
                        final CountDownLatch queryFinished = new CountDownLatch(1);
                        final AtomicBoolean hasHung = new AtomicBoolean();
                        engine.getBatchTestHooks().setSharedWorkWaitObserver(headWaitingOnSharedWork::countDown);

                        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                            @Override
                            public boolean canReadAhead() {
                                return true;
                            }

                            @Override
                            public boolean onGet(Record rec, int count) {
                                final long n = rec.getLong(0);
                                if (n != 1 && n != 30 && n != 60) {
                                    return false;
                                }
                                if (n == 60) {
                                    // Later morsel enters wait_wal_table first and claims SharedWork.worker.
                                    return true;
                                }
                                // Wait until the later morsel has registered its WAL waiter on SeqTxnTracker.
                                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                                while (tracker.getWaiterRegistrationCount() <= prevRegistrations && System.nanoTime() < deadline) {
                                    Thread.onSpinWait();
                                }
                                if (n == 1) {
                                    // Head morsel proceeds into SharedWork.claim() and parks waiting on the later morsel.
                                    return true;
                                }
                                // Middle morsel (n == 30) waits until head morsel observes SharedWork progress, then fails.
                                try {
                                    headWaitingOnSharedWork.await(5, TimeUnit.SECONDS);
                                } catch (InterruptedException ignore) {
                                    Thread.currentThread().interrupt();
                                }
                                middleFailed.countDown();
                                throw CairoException.nonCritical().put("boom");
                            }
                        });

                        final Thread applier = new Thread(() -> {
                            try {
                                middleFailed.await(5, TimeUnit.SECONDS);
                                TestUtils.drainWalQueue(engine);
                                if (!queryFinished.await(5, TimeUnit.SECONDS)) {
                                    hasHung.set(true);
                                    breaker.cancel();
                                }
                            } catch (InterruptedException ignore) {
                                Thread.currentThread().interrupt();
                            } finally {
                                Path.clearThreadLocals();
                                Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                            }
                        }, "c2-wal-applier");

                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            applier.start();
                            boolean hasThrownBoom = false;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final StringSink sink = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            } catch (CairoException ex) {
                                Assert.assertFalse("query hung instead of reporting boom [" + sql + "]", hasHung.get());
                                TestUtils.assertContains(ex.getFlyweightMessage(), "boom");
                                hasThrownBoom = true;
                            } finally {
                                engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                                queryFinished.countDown();
                                applier.join();
                                TestLatchedCounterFunctionFactory.reset(null);
                            }
                            Assert.assertTrue("expected boom error [" + sql + "]", hasThrownBoom);
                            Assert.assertFalse("query hung [" + sql + "]", hasHung.get());
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    // G1 edge cases: 3-level nested shared CTEs, early LIMIT stop, factory reuse, row errors, and cancellation.
    @Test(timeout = 60_000)
    public void testNestedSharedCteEdgeCases() throws Exception {
        assertOnWorkers(3, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE t4 AS (SELECT (x % 53)::INT a, (x % 5)::INT b, x c FROM long_sequence(80_000))",
                    context
            );
            // 1. 3-level nested shared CTEs (s1 -> s2 -> s3) where an empty left join stops s3 while s1, s2, s3 are read.
            final String deepSql = """
                    WITH s1 AS (SELECT a, max(b) b, sum(c) c FROM t4 GROUP BY a),
                         s2 AS (SELECT a, max(b) b, sum(c) c FROM s1 GROUP BY a),
                         s3 AS (SELECT b, count() n, sum(c) c FROM s2 GROUP BY b)
                    SELECT count(), sum(v) FROM (
                        SELECT e.a v FROM (SELECT a FROM t4 WHERE c < 0 GROUP BY a) e LEFT JOIN s3 ON e.a = s3.b
                        UNION ALL SELECT a v FROM s1
                        UNION ALL SELECT a v FROM s2
                        UNION ALL SELECT b v FROM s3
                    )
                    """;
            // 53 distinct a (0..52, sum=1378), s3 has 1 row (b=4): count = 53 + 53 + 1 = 107, sum = 1378*2 + 4 = 2760.
            final String deepExpected = "count\tsum\n107\t2760\n";
            for (int run = 0; run < 4; run++) {
                Assert.assertEquals("deep run " + run, deepExpected, runBatchWithWatchdog(engine, compiler, context, deepSql, 5_000L));
            }

            // 2. Early LIMIT stop over nested shared CTEs + repeated factory reuse (full, partial close, cancel, full).
            final String limitSql = """
                    WITH s1 AS (SELECT a, max(b) b, sum(c) c FROM t4 GROUP BY a),
                         s2 AS (SELECT a, max(b) b, sum(c) c FROM s1 GROUP BY a)
                    SELECT count() FROM (
                        SELECT a FROM (SELECT a FROM s2 ORDER BY a LIMIT 5)
                        UNION ALL SELECT a FROM (SELECT a FROM s1 ORDER BY a LIMIT 7)
                        UNION ALL SELECT a FROM s2
                    )
                    """;
            final String limitExpected = "count\n65\n";
            final QueryEngine prevEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(limitSql, context).getRecordCursorFactory()) {
                for (int run = 0; run < 4; run++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        if (run == 1) {
                            // Early close without draining
                            cursor.hasNext();
                            continue;
                        }
                        final StringSink sink = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        Assert.assertEquals("reuse run " + run, limitExpected, sink.toString());
                    }
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }

            // 3. Row error inside nested shared CTE (s1) while s2 and outer UNION ALL read both.
            final String errSql = """
                    WITH s1 AS (SELECT a, sum(c) c FROM t4 WHERE test_latched_counter() GROUP BY a),
                         s2 AS (SELECT a, sum(c) c FROM s1 GROUP BY a)
                    SELECT count() FROM (
                        SELECT e.a FROM (SELECT a FROM t4 WHERE c < 0 GROUP BY a) e LEFT JOIN s2 ON e.a = s2.a
                        UNION ALL SELECT a FROM s1
                        UNION ALL SELECT a FROM s2
                    )
                    """;
            final AtomicInteger errCounter = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (errCounter.incrementAndGet() == 250) {
                        throw CairoException.nonCritical().put("nested_cte_boom");
                    }
                    return true;
                }
            });
            try {
                boolean hasThrown = false;
                try {
                    runBatchWithWatchdog(engine, compiler, context, errSql, 5_000L);
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "nested_cte_boom");
                    hasThrown = true;
                }
                Assert.assertTrue("expected nested_cte_boom", hasThrown);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }

            // 4. Mid-execution cancellation inside nested shared CTE must terminate cleanly with zero leaks.
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) context;
            final var prevBreaker = ctx.getCircuitBreaker();
            final AtomicInteger cancelCounter = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (cancelCounter.incrementAndGet() == 200) {
                        breaker.cancel();
                    }
                    return true;
                }
            });
            ctx.with(breaker);
            try {
                boolean isCancelled = false;
                try {
                    runQuery(compiler, context, QueryEngine.BATCH, errSql);
                } catch (CairoException ex) {
                    Assert.assertTrue("expected interruption, got: " + ex.getMessage(), ex.isInterruption());
                    isCancelled = true;
                }
                Assert.assertTrue("expected query cancellation", isCancelled);
            } finally {
                ctx.with(prevBreaker);
                TestLatchedCounterFunctionFactory.reset(null);
            }

            // Engine remains completely healthy after row error and cancellation.
            Assert.assertEquals(deepExpected, runBatchWithWatchdog(engine, compiler, context, deepSql, 5_000L));
        });
    }

    // C1 unit invariants: QueryBudget unmeasured decode admission, single-unmeasured exclusivity, markDecodeMeasured, and reset.
    @Test(timeout = 30_000)
    public void testQueryBudgetUnmeasuredAndMarkMeasured() throws Exception {
        assertMemoryLeak(() -> {
            final MemoryTracker tracker = newLimitedTracker(4L << 20);
            final QueryBudget budget = tracker.getBudget();
            final QueryBudget.Handle h1 = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
            final QueryBudget.Handle h2 = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
            final QueryBudget.Handle h3 = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
            final AtomicInteger wakes = new AtomicInteger();
            final QueryBudget.CapacityWaiter waiter = () -> {
                wakes.incrementAndGet();
                return !budget.canAdmitDecodePages(1_000L, true, false);
            };
            try {
                budget.register(h1);
                budget.register(h2);
                budget.register(h3);

                // h1 holds 64 KB measured out of 4 MB -> h2 unmeasured with isSoleAllowed=true admits,
                // while h3 with isSoleAllowed=false refuses.
                Assert.assertTrue(budget.reserveDecodePages(h1, 64_000L, true, true, true, null));
                Assert.assertFalse(budget.reserveDecodePages(h3, 1_000L, false, false, false, null));
                Assert.assertTrue(budget.canAdmitDecodePages(1_000L, true, false));
                Assert.assertTrue(budget.reserveDecodePages(h2, 1_000L, false, true, false, null));

                // Second concurrent unmeasured lookup (h3) blocks while h2 is still unmeasured.
                Assert.assertFalse(budget.canAdmitDecodePages(1_000L, true, false));
                Assert.assertFalse(budget.reserveDecodePages(h3, 1_000L, false, true, false, waiter));

                // Marking h2 measured (e.g. lookup matched 0 rows) clears unmeasured state and wakes h3.
                Assert.assertTrue(budget.markDecodeMeasured(h2));
                Assert.assertFalse(budget.markDecodeMeasured(h2));
                Assert.assertTrue(budget.canAdmitDecodePages(1_000L, true, false));
                budget.wakeCapacityWaiters();
                Assert.assertTrue("expected waiter wake after markDecodeMeasured", wakes.get() > 0);
                Assert.assertTrue(budget.reserveDecodePages(h3, 1_000L, false, true, false, null));

                // Releasing all bytes of h3 clears its unmeasured flag cleanly.
                budget.releaseDecodePages(h3, 1_000L);
                budget.releaseDecodePages(h2, 1_000L);
                budget.releaseDecodePages(h1, 64_000L);

                // Unlimited mode clears unmeasured cleanly.
                Assert.assertTrue(budget.reserveDecodePages(h1, 1_000L, false, true, false, null));
                Unsafe.putLongVolatile(tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 0L);
                Assert.assertTrue(budget.reserveDecodePages(h1, 1_000L, false, true, false, null));
                budget.releaseDecodePages(h1, 1_000L);

                // Tiny limit smaller than 2 * decodePageUnit must not underflow signed subtraction.
                Unsafe.putLongVolatile(tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 1024L);
                Assert.assertTrue(budget.reserveDecodePages(h1, 512L, true, true, true, null));
                Assert.assertFalse(budget.canAdmitDecodePages(1L, true, true));
                Assert.assertFalse(budget.canAdmitDecodePages(1L, true, false));
                Assert.assertFalse(budget.reserveDecodePages(h2, 1L, false, true, true, null));
                Assert.assertFalse(budget.reserveDecodePages(h2, 1L, false, true, false, null));
                budget.releaseDecodePages(h1, 512L);
                Unsafe.putLongVolatile(tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 4L << 20);

                budget.unregister(h3);
                budget.unregister(h2);
                budget.unregister(h1);
                budget.reset();
            } finally {
                Misc.free(tracker);
            }
        });
    }

    // G2 defensive scheduler cycle-breaker: 2-node and 3-node runtime filter cycles bypass only the minimal blocking filter(s).
    @Test(timeout = 30_000)
    public void testSegmentSchedulerBreaksRuntimeFilterCycles() throws Exception {
        assertMemoryLeak(() -> {
            final SegmentPreparation.Host host = new SegmentPreparation.Host() {
                @Override
                public boolean canPrepareAhead() {
                    return false;
                }

                @Override
                public int getActiveDriverCount() {
                    return 1;
                }

                @Override
                public @Nullable MorselScan getDriverScan() {
                    return null;
                }

                @Override
                public void useOneDriver() {
                }

                @Override
                public void useOwner() {
                }
            };

            // 1. 2-node cycle: P0 produces rf0 & consumes rf1; P1 produces rf1 & consumes rf0.
            final RuntimeFilter rf0 = newTestRuntimeFilter("rf#1");
            final RuntimeFilter rf1 = newTestRuntimeFilter("rf#2");
            final ObjList<String> order2 = new ObjList<>();
            try {
                final SegmentScheduler scheduler = new SegmentScheduler();
                scheduler.add(new CyclicPreparation("P0", rf0, rf1, order2), 0);
                scheduler.add(new CyclicPreparation("P1", rf1, rf0, order2), 1);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    BatchTestHooks.openSegmentScheduler(scheduler, open);
                    open.finish();
                }
                Assert.assertEquals(-1, BatchTestHooks.runSegmentScheduler(scheduler, host));
                Assert.assertEquals(2, order2.size());
                Assert.assertEquals("P0", order2.getQuick(0));
                Assert.assertEquals("P1", order2.getQuick(1));
                Assert.assertEquals(NativeRuntimeFilters.STATE_BYPASSED, rf1.getState());
                Assert.assertTrue("rf0 should remain unbypassed for P0 to build", rf0.isUnbuilt());
                final StringSink stats = new StringSink();
                rf1.formatBuildStats(stats);
                TestUtils.assertContains(stats, "bypassed: dependency cycle");
                Assert.assertFalse("bypassForCycle on already-bypassed filter returns false", rf1.bypassForCycle());
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(scheduler, null));
            } finally {
                Misc.free(rf0);
                Misc.free(rf1);
            }

            // 2. 3-node cycle: P0 (produces f0, consumes f2) -> P1 (produces f1, consumes f0) -> P2 (produces f2, consumes f1).
            final RuntimeFilter f0 = newTestRuntimeFilter("rf#10");
            final RuntimeFilter f1 = newTestRuntimeFilter("rf#11");
            final RuntimeFilter f2 = newTestRuntimeFilter("rf#12");
            final ObjList<String> order3 = new ObjList<>();
            try {
                final SegmentScheduler scheduler = new SegmentScheduler();
                scheduler.add(new CyclicPreparation("P0", f0, f2, order3), 0);
                scheduler.add(new CyclicPreparation("P1", f1, f0, order3), 1);
                scheduler.add(new CyclicPreparation("P2", f2, f1, order3), 2);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    BatchTestHooks.openSegmentScheduler(scheduler, open);
                    open.finish();
                }
                Assert.assertEquals(-1, BatchTestHooks.runSegmentScheduler(scheduler, host));
                Assert.assertEquals(3, order3.size());
                Assert.assertEquals("P0", order3.getQuick(0));
                Assert.assertEquals("P1", order3.getQuick(1));
                Assert.assertEquals("P2", order3.getQuick(2));
                Assert.assertEquals(NativeRuntimeFilters.STATE_BYPASSED, f2.getState());
                Assert.assertTrue("f0 must not be bypassed", f0.isUnbuilt());
                Assert.assertTrue("f1 must not be bypassed", f1.isUnbuilt());
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(scheduler, null));
            } finally {
                Misc.free(f0);
                Misc.free(f1);
                Misc.free(f2);
            }

            // 3. HeldWork LIFO release, identity deduplication, and error folding unit invariant.
            BatchWhiteBoxVerifiers.verifyHeldWorkLifo();

            // 4. RuntimeFilter terminal state guards (markEmpty / markBypassedIfUnbuilt cannot overwrite CYCLE/EMPTY).
            BatchOperatorWhiteBoxVerifiers.verifyRuntimeFilterTerminalGuards();

            // 5. SharedRows waits while isLettingGo is releasing nested held work outside the monitor.
            BatchWhiteBoxVerifiers.verifySharedRowsLettingGoWaits(sqlExecutionContext);

            // 6. BatchDriver.stopAlone() atomic guard against concurrent nextAlone() and half-opened drivers.
            try (MemoryTracker limitedTracker = newLimitedTracker(4L << 20)) {
                BatchWhiteBoxVerifiers.verifyBatchDriverStopAloneRace(engine, sqlExecutionContext, limitedTracker);
                BatchOperatorWhiteBoxVerifiers.verifySpliceSingleDriverBudgetGroup(limitedTracker);
            }
        });
    }

    // Regression tests for:
    // (a) Parallel scalar subquery inside DeferredScalarPredicate with dropped outer morsel (no race/hang on inner workers).
    // (b) Two scalar subqueries in one DeferredScalarPredicate (BETWEEN) where the second has BatchOpen wait_wal_table
    //     and the first suspends then drops morsel (D2 completes cleanly without arming a closed savedWait).
    // (c) Nested SharedRows lone-driver producer suspending on wait_wal_table under an early-stopping outer branch
    //     and resumed cleanly by a surviving branch (HeldWork clears isSavedWaitPending; no spurious queryCancelled).
    // (d) Standalone Parquet SPLICE JOIN under tight memory limit (streaming fallback without self-eviction deadlock).
    @Test(timeout = 60_000)
    public void testReviewRegressionEdgeCases() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("s1-review-reg", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        final AtomicLong queryMemoryLimit = new AtomicLong();
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) context;
            final var prevBreaker = ctx.getCircuitBreaker();
            ctx.with(breaker);
            ctx.setQueryEngine(QueryEngine.BATCH);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE foo_a (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                engine.execute("CREATE TABLE foo_b (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                engine.execute(
                        "CREATE TABLE seq_reg AS (SELECT x n, timestamp_sequence(0, 3_600_000_000L) ts2, timestamp_sequence(0, 3_600_000_000L) ts FROM long_sequence(256)) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE inner_reg AS (SELECT x n, timestamp_sequence(0, 3_600_000_000L) ts FROM long_sequence(256)) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                final SeqTxnTracker trackerA = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo_a"));
                final SeqTxnTracker trackerB = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo_b"));

                // (a) Parallel scalar subquery inside DeferredScalarPredicate with dropped outer morsel.
                final String parallelScalarSql = "SELECT ts, count(), sum(n) FROM seq_reg "
                        + "WHERE test_latched_counter() "
                        + "AND n > (SELECT count() - 256L FROM inner_reg WHERE wait_wal_table('foo_a')) "
                        + "SAMPLE BY 1d";
                final AtomicBoolean isParErrorRun = new AtomicBoolean(true);
                final AtomicLong parPrevRegs = new AtomicLong();
                final AtomicReference<CountDownLatch> parHeadWaitingRef = new AtomicReference<>();
                final AtomicReference<CountDownLatch> parFailedRef = new AtomicReference<>();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (!isParErrorRun.get()) {
                            return true;
                        }
                        final long n = rec.getLong(0);
                        if (n != 1 && n != 30 && n != 60) {
                            return false;
                        }
                        if (n == 60) {
                            return true;
                        }
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (trackerA.getWaiterRegistrationCount() <= parPrevRegs.get() && System.nanoTime() < deadline) {
                            Thread.onSpinWait();
                        }
                        if (n == 1) {
                            return true;
                        }
                        try {
                            parHeadWaitingRef.get().await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        }
                        parFailedRef.get().countDown();
                        throw CairoException.nonCritical().put("par_scalar_boom");
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(parallelScalarSql, context).getRecordCursorFactory()) {
                    breaker.reset();
                    isParErrorRun.set(true);
                    engine.execute("INSERT INTO foo_a VALUES (10)", context);
                    parPrevRegs.set(trackerA.getWaiterRegistrationCount());
                    final CountDownLatch parHeadWaiting = new CountDownLatch(1);
                    final CountDownLatch parFailed = new CountDownLatch(1);
                    parHeadWaitingRef.set(parHeadWaiting);
                    parFailedRef.set(parFailed);
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(parHeadWaiting::countDown);
                    final CountDownLatch parDone = new CountDownLatch(1);
                    final AtomicBoolean hasParHung = new AtomicBoolean();
                    final Thread parApplier = new Thread(() -> {
                        try {
                            parFailed.await(5, TimeUnit.SECONDS);
                            TestUtils.drainWalQueue(engine);
                            if (!parDone.await(5, TimeUnit.SECONDS)) {
                                hasParHung.set(true);
                                breaker.cancel();
                            }
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "reg-par-scalar-applier");
                    parApplier.start();
                    boolean hasThrownParBoom = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    } catch (CairoException ex) {
                        Assert.assertFalse("parallel scalar subquery hung", hasParHung.get());
                        TestUtils.assertContains(ex.getFlyweightMessage(), "par_scalar_boom");
                        hasThrownParBoom = true;
                    } finally {
                        engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                        parDone.countDown();
                        parApplier.join();
                    }
                    Assert.assertTrue("expected par_scalar_boom", hasThrownParBoom);

                    // Reuse compiled factory cleanly after dropped morsel.
                    breaker.reset();
                    isParErrorRun.set(false);
                    long totalCount = 0;
                    long totalSum = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            totalCount += rec.getLong(1);
                            totalSum += rec.getLong(2);
                        }
                    }
                    Assert.assertEquals(256L, totalCount);
                    Assert.assertEquals(32_896L, totalSum);
                } finally {
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // (b) Two scalar subqueries in one DeferredScalarPredicate (BETWEEN on non-designated ts2) where the
                // first suspends on wait_wal_table('foo_a') and drops morsel while the second has a BatchOpen
                // wait_wal_table('foo_b') captured during eager SharedRead.open().
                final String twoScalarSql = "SELECT ts, count(), sum(n) FROM seq_reg "
                        + "WHERE test_latched_counter() "
                        + "AND ts2 BETWEEN (SELECT min(ts) FROM seq_reg WHERE wait_wal_table('foo_a')) "
                        + "            AND (SELECT (x * 1_000_000_000_000L)::TIMESTAMP FROM long_sequence(CASE WHEN wait_wal_table('foo_b') THEN 1 ELSE 1 END)) "
                        + "SAMPLE BY 1d";
                final AtomicBoolean isTwoErrorRun = new AtomicBoolean(true);
                final AtomicLong twoPrevRegsA = new AtomicLong();
                final AtomicLong twoPrevRegsB = new AtomicLong();
                final AtomicReference<CountDownLatch> twoHeadWaitingRef = new AtomicReference<>();
                final AtomicReference<CountDownLatch> twoFailedRef = new AtomicReference<>();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (!isTwoErrorRun.get()) {
                            return true;
                        }
                        final long n = rec.getLong(0);
                        if (n != 1 && n != 30 && n != 60) {
                            return false;
                        }
                        if (n == 60) {
                            return true;
                        }
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (trackerA.getWaiterRegistrationCount() <= twoPrevRegsA.get() && System.nanoTime() < deadline) {
                            Thread.onSpinWait();
                        }
                        if (n == 1) {
                            return true;
                        }
                        try {
                            twoHeadWaitingRef.get().await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        }
                        twoFailedRef.get().countDown();
                        throw CairoException.nonCritical().put("two_scalar_boom");
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(twoScalarSql, context).getRecordCursorFactory()) {
                    breaker.reset();
                    isTwoErrorRun.set(true);
                    engine.execute("INSERT INTO foo_a VALUES (20)", context);
                    engine.execute("INSERT INTO foo_b VALUES (20)", context);
                    twoPrevRegsA.set(trackerA.getWaiterRegistrationCount());
                    twoPrevRegsB.set(trackerB.getWaiterRegistrationCount());
                    final TableToken fooBToken = engine.verifyTableName("foo_b");
                    final CountDownLatch twoHeadWaiting = new CountDownLatch(1);
                    final CountDownLatch twoFailed = new CountDownLatch(1);
                    twoHeadWaitingRef.set(twoHeadWaiting);
                    twoFailedRef.set(twoFailed);
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(twoHeadWaiting::countDown);
                    final CountDownLatch twoDone = new CountDownLatch(1);
                    final AtomicBoolean hasTwoHung = new AtomicBoolean();
                    final Thread twoApplier = new Thread(() -> {
                        try {
                            twoFailed.await(5, TimeUnit.SECONDS);
                            // Drain foo_a while holding foo_b's writer so D2 resumes scalar 1 and arms its
                            // BatchOpen-captured wait on foo_b before foo_b is applied.
                            try (TableWriter ignore = engine.getWriter(fooBToken, "hold-foo-b")) {
                                TestUtils.drainWalQueue(engine);
                                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                                while (trackerB.getWaiterRegistrationCount() <= twoPrevRegsB.get() && System.nanoTime() < deadline) {
                                    Thread.onSpinWait();
                                }
                            }
                            TestUtils.drainWalQueue(engine);
                            if (!twoDone.await(5, TimeUnit.SECONDS)) {
                                hasTwoHung.set(true);
                                breaker.cancel();
                            }
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "reg-two-scalar-applier");
                    twoApplier.start();
                    boolean hasThrownTwoBoom = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    } catch (CairoException ex) {
                        Assert.assertFalse("two-scalar BETWEEN query hung", hasTwoHung.get());
                        TestUtils.assertContains(ex.getFlyweightMessage(), "two_scalar_boom");
                        hasThrownTwoBoom = true;
                    } finally {
                        engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                        twoDone.countDown();
                        twoApplier.join();
                    }
                    Assert.assertTrue("expected two_scalar_boom", hasThrownTwoBoom);
                    Assert.assertTrue(
                            "expected second scalar subquery to register wait_wal_table('foo_b')",
                            trackerB.getWaiterRegistrationCount() > twoPrevRegsB.get()
                    );

                    // Reuse compiled two-scalar factory without error -> must return all 256 rows.
                    breaker.reset();
                    isTwoErrorRun.set(false);
                    long twoCount = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            twoCount += rec.getLong(1);
                        }
                    }
                    Assert.assertEquals(256L, twoCount);
                } finally {
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // (c) Nested SharedRows lone-driver producer suspending on wait_wal_table under an early-stopping outer
                // branch and resumed cleanly by a surviving branch without spurious CairoException.queryCancelled().
                engine.getBatchTestHooks().setSmallDataShared(false);
                engine.execute(
                        "CREATE TABLE t_cte_wal AS (SELECT (x % 7)::INT a, x c FROM long_sequence(100))",
                        context
                );
                final String nestedWalCteSql = """
                        WITH s1 AS (SELECT a, sum(c) c FROM t_cte_wal WHERE wait_wal_table('foo_b') GROUP BY a),
                             s2 AS (SELECT a, sum(c) c FROM s1 GROUP BY a)
                        SELECT count() FROM (
                            SELECT e.a FROM (SELECT a FROM t_cte_wal WHERE test_latched_counter() GROUP BY a) e LEFT JOIN s2 ON e.a = s2.a
                            UNION ALL SELECT b2.a FROM (SELECT a FROM t_cte_wal GROUP BY a) d2 LEFT JOIN s1 b2 ON d2.a = b2.a
                            UNION ALL SELECT a FROM s2
                        )
                        """;
                // Branch 1 is empty (test_latched_counter returns false), branch 2 has 7 rows, branch 3 has 7 rows.
                final String expectedCteWal = "count\n14\n";

                breaker.reset();
                engine.execute("INSERT INTO foo_b VALUES (30)", context);
                final long ctePrevRegsB = trackerB.getWaiterRegistrationCount();
                final CountDownLatch cteStopTriggered = new CountDownLatch(1);
                final CountDownLatch cteDone = new CountDownLatch(1);
                final AtomicBoolean hasCteHung = new AtomicBoolean();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        // Let branch 1 suspend nested s1 on wait_wal_table('foo_b') under branch 1's stopSignal,
                        // then return false so e is empty and branch 1 stops s2/s1 while surviving branches resume s1.
                        if (count == 1) {
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (trackerB.getWaiterRegistrationCount() <= ctePrevRegsB && System.nanoTime() < deadline) {
                                Thread.onSpinWait();
                            }
                        } else if (count == 100) {
                            cteStopTriggered.countDown();
                        }
                        return false;
                    }
                });
                final Thread cteApplier = new Thread(() -> {
                    try {
                        cteStopTriggered.await(5, TimeUnit.SECONDS);
                        // Wait until branch 2/3 takes over s1 and re-registers wait_wal_table('foo_b') after branch 1
                        // stops s2/s1 and yields the nested SharedRows producer.
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (trackerB.getWaiterRegistrationCount() < ctePrevRegsB + 2 && System.nanoTime() < deadline) {
                            Thread.onSpinWait();
                        }
                        TestUtils.drainWalQueue(engine);
                        if (!cteDone.await(5, TimeUnit.SECONDS)) {
                            hasCteHung.set(true);
                            breaker.cancel();
                        }
                    } catch (InterruptedException ignore) {
                        Thread.currentThread().interrupt();
                    } finally {
                        Path.clearThreadLocals();
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    }
                }, "reg-cte-wal-applier");
                try (RecordCursorFactory factory = compiler.compile(nestedWalCteSql, context).getRecordCursorFactory()) {
                    cteApplier.start();
                    final StringSink sink = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                    } finally {
                        cteDone.countDown();
                        cteApplier.join();
                    }
                    Assert.assertFalse("nested SharedRows WAL query hung", hasCteHung.get());
                    Assert.assertTrue(
                            "expected nested s1 to register wait_wal_table('foo_b') twice across producer handoff",
                            trackerB.getWaiterRegistrationCount() >= ctePrevRegsB + 2
                    );
                    Assert.assertEquals(expectedCteWal, sink.toString());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                // Also verify WaitWalFunction held under a stopped outer segment's supplemental cancellation signal.
                breaker.reset();
                engine.execute("INSERT INTO foo_b VALUES (40)", context);
                BatchWhiteBoxVerifiers.verifySharedRowsYieldReleasesWaitWal(context, "foo_b", () -> TestUtils.drainWalQueue(engine));

                // (d) Standalone Parquet SPLICE JOIN under memory limit (streaming fallback with shared SpliceInput budget owner).
                createParquetTestTables(engine, context);
                final String spliceSql = "SELECT count(), sum(l.v), sum(r.v) FROM "
                        + "(SELECT ts, v, s FROM p WHERE v > 0) l "
                        + "SPLICE JOIN "
                        + "(SELECT ts, v, s FROM p WHERE v > 0) r";
                queryMemoryLimit.set(0L);
                final String spliceExpected = runQuery(compiler, context, QueryEngine.BATCH, spliceSql);
                for (long limit : new long[]{64L << 20, 8L << 20, 4L << 20}) {
                    queryMemoryLimit.set(limit);
                    breaker.reset();
                    final String actual = runBatchWithWatchdog(engine, compiler, context, spliceSql, 10_000L);
                    Assert.assertEquals("Parquet SPLICE JOIN mismatch at limit=" + limit, spliceExpected, actual);
                }
            } finally {
                queryMemoryLimit.set(0L);
                engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                TestLatchedCounterFunctionFactory.reset(null);
                ctx.with(prevBreaker);
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public long getQueryMemoryLimitBytes() {
                return queryMemoryLimit.get();
            }
        }, LOG));
    }

    // C2 additional edge case: factory reuse after dropped-morsel failure and lazy projection over waiting predicate.
    @Test(timeout = 30_000)
    public void testSharedWorkFactoryReuseAndLazyProjection() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("shared-work-reuse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE foo2 (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                engine.execute(
                        "CREATE TABLE seq2 AS (SELECT x n, timestamp_sequence(0, 3_600_000_000L) ts FROM long_sequence(256)) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                context.setQueryEngine(QueryEngine.BATCH);

                // 1. Multi-driver SAMPLE BY reusing one compiled factory: Run 1 drops a morsel holding SharedWork;
                //    Run 2 reuses the exact same factory without error and must return exact rows.
                final String sampleBySql = "SELECT ts, count(), sum(n) FROM seq2 "
                        + "WHERE test_latched_counter() AND n > (SELECT 0L FROM long_sequence(1) WHERE wait_wal_table('foo2')) "
                        + "SAMPLE BY 1d";
                final AtomicBoolean isErrorRun = new AtomicBoolean(true);
                final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo2"));
                final AtomicLong prevRegs = new AtomicLong();
                final AtomicReference<CountDownLatch> headWaitingRef = new AtomicReference<>();
                final AtomicReference<CountDownLatch> failedRef = new AtomicReference<>();

                // Install callback BEFORE compile because TestLatchFunction captures CALLBACK at construction time.
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (!isErrorRun.get()) {
                            return true;
                        }
                        final long n = rec.getLong(0);
                        if (n != 1 && n != 30 && n != 60) {
                            return false;
                        }
                        if (n == 60) {
                            return true;
                        }
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (tracker.getWaiterRegistrationCount() <= prevRegs.get() && System.nanoTime() < deadline) {
                            Thread.onSpinWait();
                        }
                        if (n == 1) {
                            return true;
                        }
                        try {
                            headWaitingRef.get().await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        }
                        failedRef.get().countDown();
                        throw CairoException.nonCritical().put("reuse_boom");
                    }
                });

                try (RecordCursorFactory factory = compiler.compile(sampleBySql, context).getRecordCursorFactory()) {
                    // Run 1: middle morsel fails while later morsel holds SharedWork.worker.
                    breaker.reset();
                    isErrorRun.set(true);
                    engine.execute("INSERT INTO foo2 VALUES (10)", context);
                    prevRegs.set(tracker.getWaiterRegistrationCount());
                    final CountDownLatch headWaiting = new CountDownLatch(1);
                    final CountDownLatch failedLatch = new CountDownLatch(1);
                    headWaitingRef.set(headWaiting);
                    failedRef.set(failedLatch);
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(headWaiting::countDown);
                    final CountDownLatch doneLatch = new CountDownLatch(1);
                    final AtomicBoolean hasHung = new AtomicBoolean();
                    final Thread applier = new Thread(() -> {
                        try {
                            failedLatch.await(5, TimeUnit.SECONDS);
                            TestUtils.drainWalQueue(engine);
                            if (!doneLatch.await(5, TimeUnit.SECONDS)) {
                                hasHung.set(true);
                                breaker.cancel();
                            }
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "c2-reuse-applier");
                    applier.start();
                    boolean hasThrownBoom = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    } catch (CairoException ex) {
                        Assert.assertFalse("run 1 hung", hasHung.get());
                        TestUtils.assertContains(ex.getFlyweightMessage(), "reuse_boom");
                        hasThrownBoom = true;
                    } finally {
                        engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                        doneLatch.countDown();
                        applier.join();
                    }
                    Assert.assertTrue("expected reuse_boom on run 1", hasThrownBoom);

                    // Run 2: reuse the exact same compiled factory without error -> must return exact rows.
                    breaker.reset();
                    isErrorRun.set(false);
                    long totalCount = 0;
                    long totalSum = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            totalCount += rec.getLong(1);
                            totalSum += rec.getLong(2);
                        }
                    }
                    Assert.assertEquals(256L, totalCount);
                    Assert.assertEquals(32_896L, totalSum);
                } finally {
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // 2. Order-sensitive BatchLazyProjection with waiting scalar predicate: row error then factory reuse.
                final String lazySql = "SELECT count(), sum(n) FROM ("
                        + "SELECT n, rnd_int(0, 10, 0) r FROM seq2"
                        + ") WHERE r >= 0 AND test_latched_counter() AND n > (SELECT 0L FROM long_sequence(1) WHERE wait_wal_table('foo2'))";
                final AtomicBoolean isLazyFail = new AtomicBoolean(true);
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (isLazyFail.get() && count == 10) {
                            throw CairoException.nonCritical().put("lazy_boom");
                        }
                        return true;
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(lazySql, context).getRecordCursorFactory()) {
                    breaker.reset();
                    boolean hasThrownLazy = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    } catch (CairoException ex) {
                        TestUtils.assertContains(ex.getFlyweightMessage(), "lazy_boom");
                        hasThrownLazy = true;
                    }
                    Assert.assertTrue("expected lazy_boom", hasThrownLazy);

                    breaker.reset();
                    isLazyFail.set(false);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink sink = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        Assert.assertEquals("count\tsum\n256\t32896\n", sink.toString());
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // 3. Parallel hash join with waiting scalar predicate on probe + LEFT JOIN ON residual inside JoinProbe.testPairs():
                // dropped probe morsel resets JoinProbe state and releases SharedWork / WaitWalFunction cleanly.
                engine.execute("CREATE TABLE dim2 AS (SELECT (x % 8) k, x v FROM long_sequence(8))", context);
                final String joinResidualSql = "SELECT s.ts, count(), sum(s.n) FROM ("
                        + "SELECT n, ts FROM seq2 WHERE test_latched_counter() "
                        + "AND n > (SELECT 0L FROM long_sequence(1) WHERE wait_wal_table('foo2'))"
                        + ") s JOIN dim2 d ON (s.n % 8) = d.k SAMPLE BY 1d";
                final AtomicBoolean isJoinErrorRun = new AtomicBoolean(true);
                final AtomicLong joinPrevRegs = new AtomicLong();
                final AtomicReference<CountDownLatch> joinHeadWaitingRef = new AtomicReference<>();
                final AtomicReference<CountDownLatch> joinFailedRef = new AtomicReference<>();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (!isJoinErrorRun.get()) {
                            return true;
                        }
                        final long n = rec.getLong(0);
                        if (n != 1 && n != 30 && n != 60) {
                            return false;
                        }
                        if (n == 60) {
                            return true;
                        }
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (tracker.getWaiterRegistrationCount() <= joinPrevRegs.get() && System.nanoTime() < deadline) {
                            Thread.onSpinWait();
                        }
                        if (n == 1) {
                            return true;
                        }
                        try {
                            joinHeadWaitingRef.get().await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        }
                        joinFailedRef.get().countDown();
                        throw CairoException.nonCritical().put("join_boom");
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(joinResidualSql, context).getRecordCursorFactory()) {
                    breaker.reset();
                    isJoinErrorRun.set(true);
                    engine.execute("INSERT INTO foo2 VALUES (20)", context);
                    joinPrevRegs.set(tracker.getWaiterRegistrationCount());
                    final CountDownLatch joinHeadWaiting = new CountDownLatch(1);
                    final CountDownLatch joinFailed = new CountDownLatch(1);
                    joinHeadWaitingRef.set(joinHeadWaiting);
                    joinFailedRef.set(joinFailed);
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(joinHeadWaiting::countDown);
                    final CountDownLatch joinDone = new CountDownLatch(1);
                    final AtomicBoolean hasJoinHung = new AtomicBoolean();
                    final Thread joinApplier = new Thread(() -> {
                        try {
                            joinFailed.await(5, TimeUnit.SECONDS);
                            TestUtils.drainWalQueue(engine);
                            if (!joinDone.await(5, TimeUnit.SECONDS)) {
                                hasJoinHung.set(true);
                                breaker.cancel();
                            }
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "c2-join-applier");
                    joinApplier.start();
                    boolean hasThrownJoinBoom = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    } catch (CairoException ex) {
                        Assert.assertFalse("join residual query hung", hasJoinHung.get());
                        TestUtils.assertContains(ex.getFlyweightMessage(), "join_boom");
                        hasThrownJoinBoom = true;
                    } finally {
                        engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                        joinDone.countDown();
                        joinApplier.join();
                    }
                    Assert.assertTrue("expected join_boom", hasThrownJoinBoom);

                    // Reuse the exact same compiled hash join factory without error -> must return exact rows.
                    breaker.reset();
                    isJoinErrorRun.set(false);
                    long joinCount = 0;
                    long joinSum = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            joinCount += rec.getLong(1);
                            joinSum += rec.getLong(2);
                        }
                    }
                    Assert.assertEquals(256L, joinCount);
                    Assert.assertEquals(32_896L, joinSum);
                } finally {
                    engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // 4. LEFT JOIN ON residual directly inside JoinProbe.testPairs() with wait_wal_table():
                // suspends in JoinProbe.testPairs(), fails mid-morsel, calls JoinProbe.leaveMorsel(), and reuses cleanly.
                final String leftJoinOnSql = "SELECT s.ts, count(), sum(d.v) FROM seq2 s LEFT JOIN dim2 d "
                        + "ON (s.n % 8) = d.k AND s.n > 0 AND test_latched_counter() AND wait_wal_table('foo2') "
                        + "SAMPLE BY 1d";
                final AtomicBoolean isLeftJoinError = new AtomicBoolean(true);
                final AtomicLong leftPrevRegs = new AtomicLong();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (isLeftJoinError.get() && count == 10) {
                            throw CairoException.nonCritical().put("left_join_boom");
                        }
                        return true;
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(leftJoinOnSql, context).getRecordCursorFactory()) {
                    breaker.reset();
                    isLeftJoinError.set(true);
                    engine.execute("INSERT INTO foo2 VALUES (30)", context);
                    leftPrevRegs.set(tracker.getWaiterRegistrationCount());
                    final CountDownLatch leftDone = new CountDownLatch(1);
                    final AtomicBoolean hasLeftHung = new AtomicBoolean();
                    final Thread leftApplier = new Thread(() -> {
                        try {
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (tracker.getWaiterRegistrationCount() <= leftPrevRegs.get() && System.nanoTime() < deadline) {
                                Thread.onSpinWait();
                            }
                            TestUtils.drainWalQueue(engine);
                            if (!leftDone.await(5, TimeUnit.SECONDS)) {
                                hasLeftHung.set(true);
                                breaker.cancel();
                            }
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "c2-left-join-applier");
                    leftApplier.start();
                    boolean hasThrownLeftBoom = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    } catch (CairoException ex) {
                        Assert.assertFalse("left join ON residual hung", hasLeftHung.get());
                        TestUtils.assertContains(ex.getFlyweightMessage(), "left_join_boom");
                        hasThrownLeftBoom = true;
                    } finally {
                        leftDone.countDown();
                        leftApplier.join();
                    }
                    Assert.assertTrue("expected left_join_boom", hasThrownLeftBoom);

                    // Reuse compiled LEFT JOIN factory -> JoinProbe.leaveMorsel() reset state cleanly.
                    breaker.reset();
                    isLeftJoinError.set(false);
                    long leftCount = 0;
                    long leftSum = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            leftCount += rec.getLong(1);
                            leftSum += rec.getLong(2);
                        }
                    }
                    Assert.assertEquals(256L, leftCount);
                    Assert.assertEquals(1_152L, leftSum);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            } finally {
                engine.getBatchTestHooks().setSharedWorkWaitObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    // Deterministic seeded randomized stress test exercising nested CTEs, LIMIT, Parquet ASOF/LT under memory limits,
    // runtime_filter, cancellation, row errors, early close, and repeated factory reuse.
    @Test(timeout = 120_000)
    public void testRandomizedSchedulerCorrectnessStress() throws Exception {
        final long seed1 = 0x51C0_DE28_2026L;
        final long seed2 = 0x1337_BEEF_9001L;
        final Rnd rnd = new Rnd(seed1, seed2);
        assertOnWorkers(4, (engine, compiler, context) -> {
            createParquetTestTables(engine, context);
            engine.execute(
                    "CREATE TABLE s_big AS (SELECT (x % 37)::INT a, (x % 5)::INT b, x c FROM long_sequence(25_000))",
                    context
            );
            engine.execute(
                    "CREATE TABLE s_small AS (SELECT (x * 3 % 37)::INT a, (x % 5)::INT b, x c FROM long_sequence(30))",
                    context
            );

            final String[] cteQueries = {
                    """
                    WITH s1 AS (SELECT a, max(b) b, sum(c) c FROM s_big GROUP BY a),
                         s2 AS (SELECT a, max(b) b, sum(c) c FROM s1 GROUP BY a)
                    SELECT count() FROM (
                        SELECT e.a FROM (SELECT a FROM s_big WHERE c < 0 GROUP BY a) e LEFT JOIN s2 ON e.a = s2.a
                        UNION ALL SELECT a FROM s1
                        UNION ALL SELECT a FROM s2
                    )
                    """,
                    """
                    WITH s1 AS (SELECT a, max(b) b, sum(c) c FROM s_big GROUP BY a),
                         s2 AS (SELECT a, max(b) b, sum(c) c FROM s1 GROUP BY a),
                         s3 AS (SELECT b, count() n, sum(c) c FROM s2 GROUP BY b)
                    SELECT count(), sum(v) FROM (
                        SELECT e.a v FROM (SELECT a FROM s_small WHERE c < 0 GROUP BY a) e LEFT JOIN s3 ON e.a = s3.b
                        UNION ALL SELECT a v FROM s1
                        UNION ALL SELECT a v FROM s2
                        UNION ALL SELECT b v FROM s3
                    )
                    """,
                    """
                    WITH s1 AS (SELECT a, max(b) b, sum(c) c FROM s_big GROUP BY a),
                         s2 AS (SELECT a, max(b) b, sum(c) c FROM s1 GROUP BY a)
                    SELECT count() FROM (
                        SELECT a FROM (SELECT a FROM s2 ORDER BY a LIMIT 4)
                        UNION ALL SELECT a FROM s1
                        UNION ALL SELECT a FROM s2
                    )
                    """,
            };
            final String[] parquetQueries = {
                    "SELECT count(), sum(length(a.s)) FROM p a ASOF JOIN p b WHERE a.k IN (SELECT k FROM p WHERE length(s) > 5 LIMIT 1500)",
                    "SELECT b.k, count(), sum(length(a.s)) FROM (SELECT * FROM p WHERE length(s) > 5 LIMIT 1500) a ASOF JOIN p b GROUP BY b.k ORDER BY b.k",
                    "SELECT count(), sum(length(a.s)) FROM (SELECT * FROM p WHERE length(s) > 5 LIMIT 1500) a LT JOIN p b JOIN d ON a.k = d.k AND b.k = d.k",
            };
            final String[] rfQueries = {
                    """
                    SELECT /*+ runtime_filter */ count(), sum(x2.c)
                    FROM (SELECT x1.a, x1.b, sum(x0.c) c FROM s_small x0 LEFT JOIN s_small x1 ON x0.a = x1.a GROUP BY x1.a, x1.b) x2
                    JOIN s_small x3 ON x2.a = x3.a
                    """,
                    """
                    WITH w0 AS (SELECT /*+ runtime_filter */ x1.a a, x0.b b, x1.c c FROM s_small x0 FULL JOIN s_small x1 ON x0.a = x1.a),
                         w1 AS (SELECT /*+ runtime_filter */ x3.a a, x2.b b, x2.c c FROM (SELECT DISTINCT a, b, c FROM w0) x2 JOIN s_small x3 ON x2.a = x3.a)
                    SELECT /*+ runtime_filter */ count(), sum(a) FROM (
                        SELECT /*+ runtime_filter */ x4.a a, x5.b b FROM w0 x4
                        JOIN w0 x5 ON x4.a = x5.a AND x4.b = x5.b
                        JOIN (SELECT /*+ runtime_filter */ x8.a a FROM (SELECT DISTINCT a, b, c FROM w1) x7 JOIN s_small x8 ON x7.a = x8.a) x6 ON x4.a = x6.a
                    )
                    """,
            };

            // Precompute baselines with unlimited memory and default smallDataShared=false.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            // s_big has 37 distinct a (0..36, sum=666), each with max(b)=4 (s3 has 1 row b=4).
            final String[] cteExpected = {
                    "count\n74\n",
                    "count\tsum\n75\t1336\n",
                    "count\n78\n",
            };
            final String[] parquetExpected = new String[parquetQueries.length];
            for (int i = 0; i < parquetQueries.length; i++) {
                parquetExpected[i] = runQuery(compiler, context, QueryEngine.BATCH, parquetQueries[i]);
            }
            final String[] rfExpected = new String[rfQueries.length];
            for (int i = 0; i < rfQueries.length; i++) {
                rfExpected[i] = runQuery(compiler, context, QueryEngine.BATCH, rfQueries[i].replace("/*+ runtime_filter */ ", ""));
            }

            final long[] memLimits = {0L, 64L << 20, 8L << 20, 4L << 20, 2L << 20};
            final int iterations = 24;
            try {
                for (int iter = 0; iter < iterations; iter++) {
                    final boolean isSmallDataShared = rnd.nextBoolean();
                    engine.getBatchTestHooks().setSmallDataShared(isSmallDataShared);
                    final int kind = rnd.nextInt(3);
                    final String sql;
                    final String expected;
                    final long limit;
                    if (kind == 0) {
                        final int idx = rnd.nextInt(cteQueries.length);
                        sql = cteQueries[idx];
                        expected = cteExpected[idx];
                        limit = rnd.nextBoolean() ? 0L : 64L << 20;
                    } else if (kind == 1) {
                        final int idx = rnd.nextInt(parquetQueries.length);
                        sql = parquetQueries[idx];
                        expected = parquetExpected[idx];
                        limit = memLimits[rnd.nextInt(memLimits.length)];
                    } else {
                        final int idx = rnd.nextInt(rfQueries.length);
                        sql = rfQueries[idx];
                        expected = rfExpected[idx];
                        limit = rnd.nextBoolean() ? 0L : 64L << 20;
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);

                    final boolean isEarlyClose = rnd.nextInt(4) == 0;
                    final boolean isTight = limit > 0 && limit <= (8L << 20);
                    final String tag = "seed=(" + seed1 + "," + seed2 + ") iter=" + iter + " kind=" + kind
                            + " isSmallDataShared=" + isSmallDataShared + " limit=" + limit + " earlyClose=" + isEarlyClose;

                    final QueryEngine prevEngine = context.getQueryEngine();
                    final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) context;
                    final var prevBreaker = ctx.getCircuitBreaker();
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                    ctx.with(breaker);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        // Reuse each compiled factory twice (run 0 may early-close; run 1 drains fully).
                        for (int reuse = 0; reuse < 2; reuse++) {
                            breaker.reset();
                            final CountDownLatch done = new CountDownLatch(1);
                            final AtomicBoolean hasHung = new AtomicBoolean();
                            final Thread watchdog = new Thread(() -> {
                                try {
                                    if (!done.await(5_000L, TimeUnit.MILLISECONDS)) {
                                        hasHung.set(true);
                                        breaker.cancel();
                                    }
                                } catch (InterruptedException ignore) {
                                    Thread.currentThread().interrupt();
                                }
                            }, "s1-stress-watchdog");
                            watchdog.start();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                if (reuse == 0 && isEarlyClose) {
                                    final int take = rnd.nextInt(3);
                                    for (int r = 0; r < take && cursor.hasNext(); r++) {
                                        // intentionally read a few rows and close early
                                        cursor.getRecord();
                                    }
                                } else {
                                    final StringSink sink = new StringSink();
                                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                                    Assert.assertFalse("hung: " + tag, hasHung.get());
                                    Assert.assertEquals(tag + " reuse=" + reuse, expected, sink.toString());
                                }
                            } catch (CairoException ex) {
                                Assert.assertFalse("hung (cancelled by watchdog): " + tag, hasHung.get());
                                Assert.assertTrue(
                                        "unexpected error on " + tag + ": " + ex.getMessage(),
                                        isTight && ex.isOutOfMemory()
                                );
                            } finally {
                                done.countDown();
                                watchdog.join();
                            }
                        }
                    } finally {
                        ctx.with(prevBreaker);
                        ctx.setQueryEngine(prevEngine);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    private static MemoryTracker newLimitedTracker(long limitBytes) {
        return new MemoryTracker() {
            {
                Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
            }

            @Override
            public void close() {
                if (nativeAddress() != 0) {
                    destroyNativeBlock();
                }
            }

            @Override
            public long getQueryId() {
                return 0;
            }

            @Override
            public MemoryTrackerWorkload getWorkload() {
                return MemoryTrackerWorkload.QUERY;
            }
        };
    }

    private static RuntimeFilter newTestRuntimeFilter(String label) {
        return new RuntimeFilter(RuntimeFilterSpec.forTesting(label, ColumnType.INT), null);
    }

    private static final class CyclicPreparation implements SegmentPreparation {
        private final RuntimeFilter consumed;
        private final String name;
        private final ObjList<String> order;
        private final RuntimeFilter produced;

        private CyclicPreparation(String name, RuntimeFilter produced, RuntimeFilter consumed, ObjList<String> order) {
            this.name = name;
            this.produced = produced;
            this.consumed = consumed;
            this.order = order;
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            if (produced.isUnbuilt()) {
                out.add(produced);
            }
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return consumed.isUnbuilt() && RuntimeFilter.contains(candidates, consumed);
        }

        @Override
        public boolean prepare(Host host) {
            order.add(name);
            return true;
        }
    }

    private static void assertOnWorkers(int workers, WorkerAction action) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("s1-correctness", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, action::run, configuration, LOG);
        });
    }

    private static void createParquetTestTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute(
                "CREATE TABLE p AS (SELECT (x % 53)::INT k, x v, rpad('p' || x, 1_200, 'y')::VARCHAR s, timestamp_sequence('2024-01-01', 216_000_000L) ts FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY",
                context
        );
        engine.execute("INSERT INTO p SELECT 1, 1, 'z', '2025-01-01' FROM long_sequence(1)", context);
        engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);
        engine.execute(
                "CREATE TABLE d AS (SELECT x::INT k, x v, ('d' || x)::VARCHAR s FROM long_sequence(60))",
                context
        );
    }

    private static void runBatchAllowOomWithWatchdog(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            long timeoutMs
    ) throws Exception {
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
        final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) context;
        final var prevBreaker = ctx.getCircuitBreaker();
        final QueryEngine prevEngine = ctx.getQueryEngine();
        final CountDownLatch done = new CountDownLatch(1);
        final AtomicBoolean hasHung = new AtomicBoolean();
        final Thread watchdog = new Thread(() -> {
            try {
                if (!done.await(timeoutMs, TimeUnit.MILLISECONDS)) {
                    hasHung.set(true);
                    breaker.cancel();
                }
            } catch (InterruptedException ignore) {
                Thread.currentThread().interrupt();
            }
        }, "s1-watchdog");
        ctx.with(breaker);
        ctx.setQueryEngine(QueryEngine.BATCH);
        watchdog.start();
        try {
            final String actual = runQuery(compiler, context, QueryEngine.BATCH, sql);
            Assert.assertFalse("query hung: " + sql, hasHung.get());
            Assert.assertEquals(sql, expected, actual);
        } catch (CairoException ex) {
            Assert.assertFalse("query hung (cancelled by watchdog): " + sql, hasHung.get());
            Assert.assertTrue("expected OOM under tight memory limit, got: " + ex.getMessage(), ex.isOutOfMemory());
        } finally {
            done.countDown();
            watchdog.join();
            ctx.with(prevBreaker);
            ctx.setQueryEngine(prevEngine);
        }
    }

    private static String runBatchWithWatchdog(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            long timeoutMs
    ) throws Exception {
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
        final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) context;
        final var prevBreaker = ctx.getCircuitBreaker();
        final QueryEngine prevEngine = ctx.getQueryEngine();
        final CountDownLatch done = new CountDownLatch(1);
        final AtomicBoolean hasHung = new AtomicBoolean();
        final Thread watchdog = new Thread(() -> {
            try {
                if (!done.await(timeoutMs, TimeUnit.MILLISECONDS)) {
                    hasHung.set(true);
                    breaker.cancel();
                }
            } catch (InterruptedException ignore) {
                Thread.currentThread().interrupt();
            }
        }, "s1-watchdog");
        ctx.with(breaker);
        ctx.setQueryEngine(QueryEngine.BATCH);
        watchdog.start();
        try {
            final String actual = runQuery(compiler, context, QueryEngine.BATCH, sql);
            Assert.assertFalse("query hung: " + sql, hasHung.get());
            return actual;
        } catch (Throwable th) {
            if (hasHung.get()) {
                throw new AssertionError("query hung for >" + timeoutMs + "ms: " + sql, th);
            }
            throw th;
        } finally {
            done.countDown();
            watchdog.join();
            ctx.with(prevBreaker);
            ctx.setQueryEngine(prevEngine);
        }
    }

    private static String runQuery(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    @FunctionalInterface
    private interface WorkerAction {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
