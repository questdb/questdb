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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchController;
import io.questdb.mp.continuation.FiberDispatchRequest;
import io.questdb.mp.continuation.FiberDispatchSession;
import io.questdb.mp.continuation.FiberDispatchTicket;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The owner of a query, on a fiber of the server's network workers, yields to the other connections of its worker. The
 * clock moves on with each read, by a slice where a test does not say otherwise, and tasks hold the query
 * workers, so the owner runs each driver itself and never waits: another fiber of its worker runs before the query
 * returns a row only as the owner yields.
 */
public class OwnerYieldTest extends AbstractCairoTest {
    private static final int QUERY_WORKERS = 2;
    private static final long SLICE_NANOS = 10_000_000L;

    @Test
    public void testCancelledWhileYielded() throws Exception {
        runOnHeldWorkers((engine, network, context, held) -> {
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            context.with(breaker);
            try (RecordCursorFactory factory = engine.select("SELECT sum(v) FROM t WHERE k < 5", context)) {
                final AtomicReference<CairoException> error = new AtomicReference<>();
                runOnFiber(engine, network, () -> {
                    // the owner publishes the cancellation behind itself, so it runs as the owner yields
                    launch(network, breaker::cancel);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        error.set(Assert.assertThrows(CairoException.class, cursor::hasNext));
                    }
                });
                Assert.assertTrue(error.get().getFlyweightMessage().toString(), error.get().isInterruption());
                breaker.reset();
                // the execution that the cancellation ended left nothing behind that the next one could trip over
                runOnFiber(engine, network, () -> {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(sumBelow(5), cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                });
            }
        });
    }

    @Test
    public void testCreateTableAsThatKeepsItsLock() throws Exception {
        // the statement opens its query where the fiber may suspend, and reads the rows under a lock that forbids it: an
        // owner that is due must not yield then, whether it runs a lone driver, helps several or helps to read an index
        runOnHeldWorkers((engine, network, context, held) -> {
            createSmallTable(engine, context);
            final String distinct = "SELECT DISTINCT s FROM small";
            assertWorkers(engine, context, distinct, "Distinct Index Scan", QUERY_WORKERS);
            for (String query : new String[]{"SELECT v FROM small", "SELECT v FROM t WHERE k < 5", "SELECT s::LONG v FROM (" + distinct + ")"}) {
                runOnFiber(engine, network, () -> engine.execute("CREATE TABLE copy AS (" + query + ")", context));
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                TestUtils.printSql(engine, context, "SELECT count(*), sum(v) FROM (" + query + ")", expected);
                TestUtils.printSql(engine, context, "SELECT count(*), sum(v) FROM copy", actual);
                TestUtils.assertEquals(query, expected, actual);
                engine.execute("DROP TABLE copy", context);
            }
        });
    }

    @Test
    public void testNestedOwnersShareOneSlice() throws Exception {
        // the owner helps a driver of the GROUP BY, whose claim reads the filter, whose owner on the same fiber helps the
        // drivers of the scan: the fiber yields once in a slice at most, not once for each owner
        final AtomicLong ticks = new AtomicLong();
        runOnHeldWorkers(() -> ticks.addAndGet(SLICE_NANOS / 8), 0, ScanReadMode.MMAP, (engine, network, context, held) -> {
            final String sql = "SELECT k, count(*) FROM (SELECT * FROM t WHERE v + rnd_long(0, 1, 0) > 0) GROUP BY k";
            assertWorkers(engine, context, sql, "Partial Group By", QUERY_WORKERS);
            assertWorkers(engine, context, sql, "Filter", 1);
            assertWorkers(engine, context, sql, "Table Scan", QUERY_WORKERS);
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                runOnFiber(engine, network, () -> {
                    final long start = ticks.get();
                    final long mounts = network.getFiberRuntime().getMountCount();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(40_000, cursor.getRecord().getLong(1));
                    }
                    final long yields = network.getFiberRuntime().getMountCount() - mounts;
                    assertYields(yields, (ticks.get() - start) / SLICE_NANOS);
                });
            }
        });
    }

    @Test
    public void testHandOverKeepsTheFramesOfALookup() throws Exception {
        // under a memory limit, a driver keeps the frames that its ASOF JOIN decoded from one morsel to the next. It keeps them
        // as well when the owner of the filter, which it reads as it claims, returns to it at the end of each slice
        final AtomicLong ticks = new AtomicLong();
        final AtomicLong step = new AtomicLong();
        runOnHeldWorkers(() -> ticks.addAndGet(step.get()), 64L << 20, ScanReadMode.MMAP, (engine, network, context, held) -> {
            engine.execute("CREATE TABLE q AS (SELECT x, (x % 10)::INT k, (x * 10)::TIMESTAMP ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO q VALUES (0, 0, '1970-01-02')", context);
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT sum(q.x) FROM (SELECT * FROM t WHERE v + rnd_long(0, 1, 0) > 0) t ASOF JOIN q ON (k)";
            assertWorkers(engine, context, sql, "Partial Group By", QUERY_WORKERS);
            assertWorkers(engine, context, sql, "Filter", 1);
            final long[] decodes = new long[2];
            final long[] yields = new long[2];
            for (int run = 0; run < 2; run++) {
                final int index = run;
                step.set(run * SLICE_NANOS);
                try (RecordCursorFactory factory = engine.select(sql, context)) {
                    runOnFiber(engine, network, () -> {
                        final long mounts = network.getFiberRuntime().getMountCount();
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            evidence = metrics.metrics();
                        }
                        decodes[index] = evidence.getMetric(Metric.FRAME_DECODES);
                        yields[index] = network.getFiberRuntime().getMountCount() - mounts;
                    });
                }
            }
            Assert.assertEquals(0, yields[0]);
            Assert.assertTrue("yields " + yields[1], yields[1] > 10);
            Assert.assertTrue("decodes " + decodes[0], decodes[0] >= 10);
            Assert.assertEquals(decodes[0], decodes[1]);
        });
    }

    @Test
    public void testNestedOwnerTakesAStepInEachSlice() throws Exception {
        // every read of the clock ends a slice, so a nested owner is due whenever it looks: it must take a step of the filter,
        // which passes no row, before it returns to the driver of the GROUP BY again. A query that takes none is cancelled
        final AtomicLong ticks = new AtomicLong();
        final AtomicReference<AtomicBooleanCircuitBreaker> breaker = new AtomicReference<>();
        final NanosecondClock clock = () -> {
            final long now = ticks.addAndGet(SLICE_NANOS);
            if (now > 100_000 * SLICE_NANOS && breaker.get() != null) {
                breaker.get().cancel();
            }
            return now;
        };
        runOnHeldWorkers(clock, (engine, network, context, held) -> {
            breaker.set(new AtomicBooleanCircuitBreaker(engine));
            context.with(breaker.get());
            final String sql = "SELECT k, count(*) FROM (SELECT * FROM t WHERE v + rnd_long(0, 1, 0) < 0) GROUP BY k";
            assertWorkers(engine, context, sql, "Partial Group By", QUERY_WORKERS);
            assertWorkers(engine, context, sql, "Filter", 1);
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                runOnFiber(engine, network, () -> {
                    final long start = ticks.get();
                    final long mounts = network.getFiberRuntime().getMountCount();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                    // the owners and the drivers they run read the clock about five times in each turn
                    final long yields = network.getFiberRuntime().getMountCount() - mounts;
                    final long slices = (ticks.get() - start) / SLICE_NANOS;
                    Assert.assertTrue("yields " + yields + ", slices " + slices, yields >= slices / 8 && yields <= slices);
                });
            }
        });
    }

    @Test
    public void testOwnerDoesNotDoubleYieldAcrossDispatchPreemption() throws Exception {
        // Exercises both halves of Fiber.carrySliceAcrossPreemption() through QueryTaskGroup.yieldIfDue()
        // with a sibling fiber queued on the network worker (1 ms owner slice):
        // 1. Partial slice carry: 0.6 ms before preemption + 20 ms off-carrier suspension leaves 0.4 ms
        //    remaining, so +0.3 ms after remount does not yield while +0.4 ms yields cooperatively.
        // 2. RG grant preemption (>= sliceNanos): 2.0 ms before preemption + 20 ms off-carrier suspension
        //    starts a fresh 1 ms slice at remount, so remount does not double-yield, +0.9 ms does not
        //    yield, and +1.0 ms yields cooperatively.
        final AtomicLong ticks = new AtomicLong(1_000_000L);
        final AtomicLong prePreemptStepNanos = new AtomicLong();
        final AtomicLong offCarrierJumpNanos = new AtomicLong(20_000_000L);
        final AtomicLong postRemountSubSliceNanos = new AtomicLong();
        final AtomicLong postRemountFinishNanos = new AtomicLong();
        final AtomicLong pollCount = new AtomicLong();
        final AtomicLong preemptCount = new AtomicLong();
        final AtomicLong siblingTurns = new AtomicLong();
        final AtomicLong siblingTurnsAtPoll3 = new AtomicLong(-1);
        final AtomicLong siblingTurnsAtPoll4 = new AtomicLong(-1);
        final AtomicLong siblingTurnsAtPoll5 = new AtomicLong(-1);
        final AtomicLong siblingTurnsAtPoll6 = new AtomicLong(-1);
        final FiberDispatchController controller = new FiberDispatchController() {
            private final FiberDispatchTicket ticket = new FiberDispatchTicket() {
                @Override
                public void onCooperativePoll() {
                    final long n = pollCount.incrementAndGet();
                    if (n == 1) {
                        // Poll #1 already read now = T and will start the slice at T.
                        ticks.addAndGet(prePreemptStepNanos.get());
                    } else if (n == 2) {
                        // Poll #2 already read now = T + prePreemptStepNanos; simulate off-carrier preemption.
                        preemptCount.incrementAndGet();
                        ticks.addAndGet(offCarrierJumpNanos.get());
                        Fiber.yieldForPreemption();
                    } else if (n == 3) {
                        siblingTurnsAtPoll3.set(siblingTurns.get());
                        ticks.addAndGet(postRemountSubSliceNanos.get());
                    } else if (n == 4) {
                        siblingTurnsAtPoll4.set(siblingTurns.get());
                        ticks.addAndGet(postRemountFinishNanos.get());
                    } else if (n == 5) {
                        siblingTurnsAtPoll5.set(siblingTurns.get());
                    } else if (n == 6) {
                        siblingTurnsAtPoll6.set(siblingTurns.get());
                    }
                }

                @Override
                public void onMount(FiberDispatchRequest request) {
                }

                @Override
                public void onUnmount(FiberDispatchRequest request, boolean wasMounted) {
                }
            };
            private final FiberDispatchSession session = new FiberDispatchSession() {
                private boolean isQuiescing;

                @Override
                public void beginQuiesce() {
                    isQuiescing = true;
                }

                @Override
                public boolean isQuiesced() {
                    return isQuiescing;
                }

                @Override
                public void progressQuiesce() {
                }

                @Override
                public void requestDispatch(FiberDispatchRequest request) {
                    request.grant(request.getDispatchEpoch(), ticket);
                }

                @Override
                public FiberDispatchTicket tryDispatchDirect(FiberDispatchRequest request) {
                    return null;
                }
            };

            @Override
            public FiberDispatchSession openSession(FiberRuntime runtime) {
                return session;
            }
        };
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public ScanReadMode getBatchReadMode() {
                return ScanReadMode.MMAP;
            }

            @Override
            public @NotNull NanosecondClock getNanosecondClock() {
                return ticks::get;
            }
        };
        final TestWorkerPool query = new TestWorkerPool("preempt-query", QUERY_WORKERS, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        final TestWorkerPool network = new TestWorkerPool(new WorkerPoolConfiguration() {
            @Override
            public FiberDispatchController getFiberDispatchController() {
                return controller;
            }

            @Override
            public Metrics getMetrics() {
                return Metrics.DISABLED;
            }

            @Override
            public String getPoolName() {
                return "preempt-network";
            }

            @Override
            public int getWorkerCount() {
                return 1;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }
        });
        assertMemoryLeak(() -> TestUtils.execute(query, (engine, compiler, ignored) -> {
            engine.execute("CREATE TABLE t AS (SELECT x v, (x % 10)::INT k FROM long_sequence(40_000))", ignored);
            final CountDownLatch held = new CountDownLatch(QUERY_WORKERS);
            final CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < QUERY_WORKERS; i++) {
                launch(query, () -> {
                    held.countDown();
                    release.await();
                });
            }
            network.start(LOG);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try (
                    SqlExecutionContextImpl context = newContext(engine);
                    RecordCursorFactory factory = engine.select("SELECT v FROM t", context)
            ) {
                Assert.assertTrue(held.await(10, TimeUnit.SECONDS));
                final long[][] scenarios = {
                        // Part 1: partial slice carry (0.6 ms + 0.3 ms < 1 ms, then +0.1 ms reaches 1 ms).
                        {600_000L, 300_000L, 100_000L},
                        // Part 2: RG preemption at 2.0 ms (>= 1 ms) starts fresh 1 ms slice (+0.9 ms < 1 ms, +0.1 ms = 1 ms).
                        {2_000_000L, 900_000L, 100_000L},
                };
                for (long[] scenario : scenarios) {
                    pollCount.set(0);
                    preemptCount.set(0);
                    siblingTurns.set(0);
                    siblingTurnsAtPoll3.set(-1);
                    siblingTurnsAtPoll4.set(-1);
                    siblingTurnsAtPoll5.set(-1);
                    siblingTurnsAtPoll6.set(-1);
                    prePreemptStepNanos.set(scenario[0]);
                    postRemountSubSliceNanos.set(scenario[1]);
                    postRemountFinishNanos.set(scenario[2]);
                    final AtomicBoolean isSiblingStopped = new AtomicBoolean();
                    final CountDownLatch siblingFinished = new CountDownLatch(1);
                    runOnFiber(engine, network, () -> {
                        Assert.assertSame(LaunchResult.LAUNCHED, network.getFiberRuntime().launch(new FiberTask() {
                            @Override
                            protected void onDone() {
                                siblingFinished.countDown();
                            }

                            @Override
                            protected boolean runStep() {
                                while (!isSiblingStopped.get()) {
                                    siblingTurns.incrementAndGet();
                                    Fiber.yieldCooperatively();
                                }
                                return true;
                            }
                        }));
                        try {
                            long rows = 0;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                            }
                            Assert.assertEquals(40_000L, rows);
                        } finally {
                            isSiblingStopped.set(true);
                        }
                    });
                    Assert.assertTrue(siblingFinished.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals("expected exactly one dispatch preemption", 1L, preemptCount.get());
                    Assert.assertTrue("expected at least 6 cooperative polls, got " + pollCount.get(), pollCount.get() >= 6L);
                    Assert.assertEquals("remount must not immediately double-yield", 1L, siblingTurnsAtPoll3.get());
                    Assert.assertEquals("remaining slice must still be active at poll #4", 1L, siblingTurnsAtPoll4.get());
                    Assert.assertEquals("poll #5 observes pre-yield turn count before cooperative yield", 1L, siblingTurnsAtPoll5.get());
                    Assert.assertEquals("cooperative yield must fire once remaining slice completes at poll #5", 2L, siblingTurnsAtPoll6.get());
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                release.countDown();
                network.halt();
            }
        }, cfg, LOG));
    }

    @Test
    public void testOwnerHandsItsClaimToAWorker() throws Exception {
        assertClaimHandedOver("SELECT * FROM t WHERE rnd_long(0, 1, 0) < 2 AND test_latched_counter()", "Filter");
    }

    @Test
    public void testOwnerHandsItsClaimToAWorkerAsItBuildsJoins() throws Exception {
        // the slice ends as the owner helps to build the tables of two joins beside each other
        assertClaimHandedOver("SELECT a.k FROM t a JOIN t b ON a.v = b.v JOIN t c ON a.v = c.v WHERE rnd_long(0, 1, 0) < 2 AND test_latched_counter()", "Hash Build");
    }

    @Test
    public void testOwnerHandsItsClaimToAWorkerAsItBuildsAJoin() throws Exception {
        // a lone build, whose wait the join hands on to the driver that reads the LIMIT
        assertClaimHandedOver("SELECT a.k FROM t a JOIN t b ON a.v = b.v WHERE rnd_long(0, 1, 0) < 2 AND test_latched_counter() LIMIT 1_000_000", "Hash Build");
    }

    @Test
    public void testOwnerHandsItsClaimToAWorkerAsItBuildsAUnion() throws Exception {
        // the branches of the UNION ALL build the tables of their joins beside each other
        final String branch = "SELECT a.k FROM t a JOIN t b ON a.v = b.v";
        assertClaimHandedOver("SELECT * FROM (" + branch + " UNION ALL " + branch + ") WHERE rnd_long(0, 1, 0) < 2 AND test_latched_counter()", "Hash Build");
    }

    @Test
    public void testOwnerYieldsAtOneMillisecondWhenSiblingWorkIsQueued() throws Exception {
        // Each clock read advances 0.25 ms. Without sibling work on the network worker, the owner keeps its
        // full 10 ms slice; with a sibling fiber queued on the same worker, the owner yields at 1 ms.
        final AtomicLong ticks = new AtomicLong();
        final long stepNanos = 250_000L;
        runOnHeldWorkers(() -> ticks.addAndGet(stepNanos), 0, ScanReadMode.MMAP, (engine, network, context, held) -> {
            final String sql = "SELECT sum(v) FROM t";
            assertWorkers(engine, context, sql, "Partial Group By", QUERY_WORKERS);
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                // Run 1: no sibling fiber queued -> stays on 10 ms slice.
                runOnFiber(engine, network, () -> {
                    final long start = ticks.get();
                    final long mountsBefore = network.getFiberRuntime().getMountCount();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(80_000_200_000L, cursor.getRecord().getLong(0));
                    }
                    final long elapsed = ticks.get() - start;
                    final long yields = network.getFiberRuntime().getMountCount() - mountsBefore;
                    Assert.assertTrue("expected elapsed >= 2ms for comparison, got " + elapsed, elapsed >= 2_000_000L);
                    Assert.assertTrue("without sibling work owner must not yield at 1 ms [yields=" + yields + ", elapsed=" + elapsed + ']',
                            yields <= elapsed / SLICE_NANOS + 1);
                });

                // Run 2: sibling fiber queued on the same network worker -> yields at 1 ms.
                runOnFiber(engine, network, () -> {
                    final long start = ticks.get();
                    final AtomicLong siblingObservedElapsed = new AtomicLong(-1);
                    launch(network, () -> siblingObservedElapsed.set(ticks.get() - start));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(80_000_200_000L, cursor.getRecord().getLong(0));
                    }
                    Assert.assertTrue(
                            "sibling fiber must run well before 10 ms slice [elapsed=" + siblingObservedElapsed.get() + ']',
                            siblingObservedElapsed.get() >= 0 && siblingObservedElapsed.get() < SLICE_NANOS / 2
                    );
                });
            }
        });
    }

    @Test
    public void testQueryEndsAsItsRuntimeQuiesces() throws Exception {
        // a runtime that drains its fibers takes no more waits, so an owner on it yields in place
        runOnHeldWorkers((engine, network, context, held) -> {
            final String sql = "SELECT k, count(*) FROM (SELECT * FROM t WHERE v + rnd_long(0, 1, 0) > 0) GROUP BY k";
            assertWorkers(engine, context, sql, "Partial Group By", QUERY_WORKERS);
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                runOnFiber(engine, network, () -> {
                    network.getFiberRuntime().beginQuiesce();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (int i = 0; i < 10; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(40_000, cursor.getRecord().getLong(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                });
            }
        });
    }

    @Test
    public void testRequestRunsBesideAnalyzedQuery() throws Exception {
        assertRequestRunsFirst("EXPLAIN ANALYZE SELECT k, sum(v) FROM t GROUP BY k", "Group By");
    }

    @Test
    public void testRequestRunsBesideHashJoin() throws Exception {
        // the owner opens the build, whose drivers it helps, before it helps those of the probe
        assertRequestRunsFirst("SELECT count(*) FROM t a JOIN t b ON a.v = b.v", "Hash Build");
    }

    @Test
    public void testRequestRunsBesideOwnerThatHelps() throws Exception {
        assertRequestRunsFirst("SELECT sum(v) FROM t", "Partial Group By");
    }

    @Test
    public void testRequestRunsBesideOwnerThatReads() throws Exception {
        // the owner evaluates the filter over the batches it gathers, and no row passes
        assertRequestRunsFirst("SELECT v FROM t WHERE v + rnd_long(0, 1, 0) < 0", "Table Scan");
    }

    @Test
    public void testRequestRunsOnceTheClockStepsBack() throws Exception {
        final AtomicLong ticks = new AtomicLong(TimeUnit.HOURS.toNanos(1));
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                if (count == 1) {
                    ticks.set(0);
                }
                return true;
            }
        });
        try {
            assertRequestRunsFirst(ticks, "SELECT sum(v) FROM t WHERE test_latched_counter()", "Partial Group By");
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    @Test
    public void testShortExecutionsShareOneSlice() throws Exception {
        // the owner reads the branches of a UNION ALL in turn, each in less than a slice;
        // step SLICE_NANOS / 200 ensures 1 branch stays under a slice and 16 branches exceed one under both -ea and -da
        // (pinned to mmap because explicit IO suspends on async file reads, incrementing mountCount even at slices == 0)
        final AtomicLong ticks = new AtomicLong();
        runOnHeldWorkers(() -> ticks.addAndGet(SLICE_NANOS / 200), 0, ScanReadMode.MMAP, (engine, network, context, held) -> {
            final String branch = "SELECT v FROM t WHERE v + rnd_long(0, 1, 0) < 0";
            assertWorkers(engine, context, branch, "Table Scan", QUERY_WORKERS);
            for (int branches = 1; branches <= 16; branches *= 16) {
                final boolean isShort = branches == 1;
                try (RecordCursorFactory factory = engine.select(branch + (" UNION ALL " + branch).repeat(branches - 1), context)) {
                    runOnFiber(engine, network, () -> {
                        final long start = ticks.get();
                        final long mounts = network.getFiberRuntime().getMountCount();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                        final long yields = network.getFiberRuntime().getMountCount() - mounts;
                        final long slices = (ticks.get() - start) / SLICE_NANOS;
                        Assert.assertEquals(isShort, slices == 0);
                        assertYields(yields, slices);
                    });
                }
            }
        });
    }

    @Test
    public void testYieldWhileOneDriverLeads() throws Exception {
        // One driver runs alone for the first 50 us of a query whose consumer reads few rows, here through morsels without
        // a row. The slice of the owner ends at each read of the clock in turn, so also within these: over a scan the
        // owner yields in place, and below a GROUP BY, whose driver claims the rows of the LIMIT, a worker goes on with
        // the claim.
        final AtomicLong ticks = new AtomicLong();
        final long step = 5_000;
        runOnHeldWorkers(ticks, step, (engine, network, context, held) -> {
            final String limited = "SELECT v, k FROM t WHERE v > 300_000 AND v % 1_000 = 7 LIMIT 5";
            final String grouped = "SELECT k, count(*) c, sum(v) s FROM (" + limited + ") GROUP BY k";
            assertWorkers(engine, context, limited, "Table Scan", QUERY_WORKERS);
            assertWorkers(engine, context, grouped, "Partial Group By", QUERY_WORKERS);
            final String[][] queries = {
                    {limited, "v\tk\n300007\t7\n301007\t7\n302007\t7\n303007\t7\n304007\t7\n"},
                    {grouped, "k\tc\ts\n7\t5\t1510035\n"},
            };
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            context.with(breaker);
            held.countDown();
            for (String[] query : queries) {
                try (RecordCursorFactory factory = engine.select(query[0], context)) {
                    long yields = 0;
                    int cancelled = 0;
                    for (int reads = 0; reads < 40; reads++) {
                        final long slice = SLICE_NANOS - reads * step;
                        final StringSink rows = new StringSink();
                        final long mounts = network.getFiberRuntime().getMountCount();
                        runOnFiber(engine, network, () -> {
                            Fiber.current().beginSlice(ticks.get());
                            ticks.addAndGet(slice);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), rows);
                            }
                        });
                        yields += network.getFiberRuntime().getMountCount() - mounts - 1;
                        TestUtils.assertEquals("slice ends after " + reads + " reads", query[1], rows);
                        // the cancellation runs as the owner yields, or once the query is over
                        final AtomicReference<CairoException> error = new AtomicReference<>();
                        runOnFiber(engine, network, () -> {
                            launch(network, breaker::cancel);
                            Fiber.current().beginSlice(ticks.get());
                            ticks.addAndGet(slice);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    Assert.assertEquals(7, cursor.getRecord().getInt(query[0].equals(limited) ? 1 : 0));
                                }
                            } catch (CairoException e) {
                                error.set(e);
                            }
                        });
                        if (error.get() != null) {
                            Assert.assertTrue(error.get().getFlyweightMessage().toString(), error.get().isInterruption());
                            cancelled++;
                        }
                        // the cancellation of a query that ended first may still be on its way
                        runOnFiber(engine, network, breaker::reset);
                    }
                    Assert.assertTrue("no slice ended within the query", yields > 0);
                    Assert.assertTrue("no cancellation met the query", cancelled > 0);
                }
            }
        });
    }

    /**
     * Groups the rows of {@code input}, a step of one thread that a driver of the GROUP BY reads as it claims its rows. The
     * owner, which helps the driver, keeps no row, so its slice ends within the claim. The owner's worker then goes to a
     * fiber that lets the query workers go and waits until one of them goes on with the claim. The fiber has its turn
     * after a few reads of the clock, each of which ends a slice.
     */
    private static void assertClaimHandedOver(String input, String step) throws Exception {
        final AtomicReference<Thread> networkThread = new AtomicReference<>();
        final CountDownLatch handedOver = new CountDownLatch(1);
        final AtomicLong keptCount = new AtomicLong();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                if (Thread.currentThread() == networkThread.get()) {
                    return false;
                }
                handedOver.countDown();
                keptCount.incrementAndGet();
                return true;
            }
        });
        try {
            final AtomicLong ticks = new AtomicLong();
            runOnHeldWorkers(ticks, SLICE_NANOS, (engine, network, context, held) -> {
                final String sql = "SELECT k, count(*) c FROM (" + input + ") GROUP BY k";
                assertWorkers(engine, context, sql, "Partial Group By", QUERY_WORKERS);
                assertWorkers(engine, context, sql, "Filter", 1);
                assertPlanContains(engine, context, sql, step);
                try (RecordCursorFactory factory = engine.select(sql, context)) {
                    final AtomicBoolean isHandedOver = new AtomicBoolean();
                    runOnFiber(engine, network, () -> {
                        networkThread.set(Thread.currentThread());
                        final long start = ticks.get();
                        final AtomicLong slices = new AtomicLong();
                        launch(network, () -> {
                            slices.set((ticks.get() - start) / SLICE_NANOS);
                            held.countDown();
                            isHandedOver.set(handedOver.await(10, TimeUnit.SECONDS));
                        });
                        long total = 0;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                total += cursor.getRecord().getLong(1);
                            }
                        }
                        Assert.assertTrue("the claim waits for the owner", isHandedOver.get());
                        Assert.assertTrue("slices before the turn: " + slices.get(), slices.get() <= 16);
                        Assert.assertEquals(keptCount.get(), total);
                    });
                }
            });
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private static void assertPlanContains(CairoEngine engine, SqlExecutionContextImpl context, String sql, String step) throws Exception {
        final StringSink plan = new StringSink();
        TestUtils.printSql(engine, context, "EXPLAIN " + sql, plan);
        TestUtils.assertContains(plan, step);
    }

    private static void assertRequestRunsFirst(String sql, String step) throws Exception {
        assertRequestRunsFirst(new AtomicLong(), sql, step);
    }

    private static void assertRequestRunsFirst(AtomicLong ticks, String sql, String step) throws Exception {
        runOnHeldWorkers(ticks, SLICE_NANOS, (engine, network, context, held) -> {
            assertWorkers(engine, context, sql.replace("EXPLAIN ANALYZE ", ""), step, QUERY_WORKERS);
            try (
                    SqlExecutionContextImpl requestContext = newContext(engine);
                    RecordCursorFactory factory = engine.select(sql, context);
                    RecordCursorFactory request = engine.select("SELECT v FROM t WHERE v = 7", requestContext)
            ) {
                for (int run = 0; run < 2; run++) {
                    final AtomicLong answer = new AtomicLong();
                    runOnFiber(engine, network, () -> {
                        launch(network, () -> {
                            try (RecordCursor cursor = request.getCursor(requestContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                answer.set(cursor.getRecord().getLong(0));
                            }
                        });
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            cursor.hasNext();
                            Assert.assertEquals("the request waits for the whole query", 7, answer.get());
                        }
                    });
                }
            }
        });
    }

    /**
     * Checks that {@code workers} query workers run step {@code step} of {@code sql}, beside the owner.
     */
    private static void assertWorkers(CairoEngine engine, SqlExecutionContextImpl context, String sql, String step, int workers) throws Exception {
        final StringSink plan = new StringSink();
        TestUtils.printSql(engine, context, "EXPLAIN " + sql, plan);
        Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains(step) && line.endsWith(" " + workers + " |")));
    }

    /**
     * Checks that the owner yielded about once in a slice, and no more: the step it takes between two checks comes on top
     * of a slice.
     */
    private static void assertYields(long yields, long slices) {
        Assert.assertTrue("yields " + yields + ", slices " + slices, yields >= slices / 2 && yields <= slices);
    }

    /**
     * Creates a table of few rows in several partitions, which a lone driver reads one after another.
     */
    private static void createSmallTable(CairoEngine engine, SqlExecutionContextImpl context) throws Exception {
        engine.execute("CREATE TABLE small (v LONG, s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("INSERT INTO small SELECT x, x::SYMBOL, (x * 3_600_000_000)::TIMESTAMP FROM long_sequence(72)", context);
    }

    private static void launch(TestWorkerPool pool, Body body) {
        final FiberTask task = new FiberTask() {
            @Override
            protected boolean runStep() {
                run(body);
                return true;
            }
        };
        Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(task));
    }

    private static SqlExecutionContextImpl newContext(CairoEngine engine) {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, QUERY_WORKERS).with(sqlExecutionContext.getSecurityContext());
        context.setQueryEngine(QueryEngine.BATCH);
        return context;
    }

    private static void run(Body body) {
        try {
            body.run();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static void runOnFiber(CairoEngine engine, TestWorkerPool pool, Body body) throws Exception {
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final CountDownLatch finished = new CountDownLatch(1);
        Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
            @Override
            protected void onDone() {
                finished.countDown();
            }

            @Override
            protected void onError(Throwable th) {
                error.set(th);
                finished.countDown();
            }

            @Override
            protected boolean runStep() {
                SuspensionScope.enterTimerShards(engine.getTimerShards());
                OwnerYieldTest.run(body);
                return true;
            }
        }));
        Assert.assertTrue(finished.await(60, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }

    /**
     * Runs {@code scenario} with a network pool of one worker over an engine whose query workers tasks hold until the
     * scenario, or its end, counts its latch down.
     */
    private static void runOnHeldWorkers(Scenario scenario) throws Exception {
        runOnHeldWorkers(new AtomicLong(), SLICE_NANOS, scenario);
    }

    /**
     * As above. The clock of the engine is {@code ticks}, which each read moves on by {@code step}.
     */
    private static void runOnHeldWorkers(AtomicLong ticks, long step, Scenario scenario) throws Exception {
        runOnHeldWorkers(() -> ticks.addAndGet(step), scenario);
    }

    private static void runOnHeldWorkers(NanosecondClock clock, Scenario scenario) throws Exception {
        runOnHeldWorkers(clock, 0, scenario);
    }

    /**
     * As above, with {@code memoryLimit} bytes for each query, or 0 for no limit.
     */
    private static void runOnHeldWorkers(NanosecondClock clock, long memoryLimit, Scenario scenario) throws Exception {
        runOnHeldWorkers(clock, memoryLimit, null, scenario);
    }

    private static void runOnHeldWorkers(NanosecondClock clock, long memoryLimit, @Nullable ScanReadMode readMode, Scenario scenario) throws Exception {
        final DefaultTestCairoConfiguration slowConfiguration = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public ScanReadMode getBatchReadMode() {
                return readMode != null ? readMode : super.getBatchReadMode();
            }

            @Override
            public @NotNull NanosecondClock getNanosecondClock() {
                return clock;
            }

            @Override
            public int getPartitionEncoderParquetRowGroupSize() {
                return 4_096;
            }

            @Override
            public long getQueryMemoryLimitBytes() {
                return memoryLimit;
            }
        };
        final TestWorkerPool query = new TestWorkerPool("held-query", QUERY_WORKERS, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        final TestWorkerPool network = new TestWorkerPool("yield-network", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(query, (engine, compiler, ignored) -> {
            engine.execute("CREATE TABLE t AS (SELECT x v, (x % 10)::INT k, x::TIMESTAMP ts FROM long_sequence(400_000)) TIMESTAMP(ts)", ignored);
            final CountDownLatch held = new CountDownLatch(QUERY_WORKERS);
            final CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < QUERY_WORKERS; i++) {
                launch(query, () -> {
                    held.countDown();
                    release.await();
                });
            }
            network.start(LOG);
            try (SqlExecutionContextImpl context = newContext(engine)) {
                Assert.assertTrue(held.await(10, TimeUnit.SECONDS));
                scenario.run(engine, network, context, release);
            } finally {
                release.countDown();
                network.halt();
            }
        }, slowConfiguration, LOG));
    }

    private static long sumBelow(int k) {
        long sum = 0;
        for (long v = 1; v <= 400_000; v++) {
            sum += v % 10 < k ? v : 0;
        }
        return sum;
    }

    @FunctionalInterface
    private interface Body {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface Scenario {
        void run(CairoEngine engine, TestWorkerPool network, SqlExecutionContextImpl context, CountDownLatch held) throws Exception;
    }
}
