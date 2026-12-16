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

package io.questdb.test.griffin.model;

import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolPatternIndexRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * Verifies that {@code EqTimestampStrFunction} never invokes an owner's non-thread-safe
 * {@link SqlExecutionCircuitBreaker} from parallel worker threads while preserving
 * cancellation, query-wide timeout, and disconnect checks across all parallel operators.
 */
public class EqTimestampStrParallelCircuitBreakerTest extends AbstractCairoTest {
    private static final int DAYS = 32;
    private static final int ROWS_PER_DAY = 3;
    private static final int TOTAL_ROWS = DAYS * ROWS_PER_DAY;
    private static final int WORKERS = 4;

    @Test
    public void testAllParallelOperatorsDoNotShareThreadUnsafeBreaker() throws Exception {
        assertAllParallelOperators(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testAllParallelOperatorsFiberMode() throws Exception {
        assertAllParallelOperators(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testCachedFactoryReuseAcrossBreakerTypes() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> WORKERS),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    final String sql = "SELECT * FROM t WHERE ts IN s";

                    // Compile once; reuse the same RecordCursorFactory across all breaker modes.
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        // 1. Strict !isThreadSafe() breaker
                        final StrictOwnerOnlyCircuitBreaker strictCb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 1_000_000L);
                        try (SqlExecutionContextImpl c1 = new SqlExecutionContextImpl(engine, WORKERS)) {
                            c1.with(AllowAllSecurityContext.INSTANCE, null, null, -1, strictCb);
                            Assert.assertEquals(TOTAL_ROWS, countCursor(factory, c1));
                            Assert.assertEquals(0, strictCb.workerCalls.get());
                            Assert.assertTrue(strictCb.maxConcurrent.get() <= 1);
                        }

                        // 2. Thread-safe breaker (cancelled mid-flight -> must trip)
                        final AtomicBooleanCircuitBreaker atomicCb = new AtomicBooleanCircuitBreaker(engine);
                        try (SqlExecutionContextImpl c2 = new SqlExecutionContextImpl(engine, WORKERS)) {
                            c2.with(AllowAllSecurityContext.INSTANCE, null, null, -1, atomicCb);
                            try (RecordCursor cursor = factory.getCursor(c2)) {
                                atomicCb.cancel();
                                assertCancelled(() -> {
                                    long n = 0;
                                    while (cursor.hasNext()) {
                                        n++;
                                    }
                                    return n;
                                });
                            }
                        }

                        // 3. Uninterruptible execution (ordered filter + unordered group by) with mid-flight
                        // cancelled !isThreadSafe() breaker -> must succeed without tripping
                        final StrictOwnerOnlyCircuitBreaker cancelledCb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 0L);
                        try (SqlExecutionContextImpl c3 = new UninterruptibleSqlExecutionContext(engine, WORKERS)) {
                            c3.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cancelledCb);
                            try (RecordCursor cursor = factory.getCursor(c3)) {
                                cancelledCb.cancel();
                                long rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(TOTAL_ROWS, rows);
                            }
                            Assert.assertEquals(0, cancelledCb.workerCalls.get());
                        }
                        final StrictOwnerOnlyCircuitBreaker unordUnintCb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 0L);
                        try (SqlExecutionContextImpl c3u = new UninterruptibleSqlExecutionContext(engine, WORKERS)) {
                            c3u.with(AllowAllSecurityContext.INSTANCE, null, null, -1, unordUnintCb);
                            try (RecordCursorFactory gbFactory = compiler.compile("SELECT sym, count() FROM t WHERE ts IN s GROUP BY sym", c3u).getRecordCursorFactory()) {
                                Assert.assertEquals(4L, countCursor(gbFactory, c3u));
                            }
                            Assert.assertEquals(0, unordUnintCb.workerCalls.get());
                            Assert.assertTrue(unordUnintCb.maxConcurrent.get() <= 1);
                        }

                        // 4. Back to strict !isThreadSafe() breaker -> still isolated on workers
                        strictCb.resetStats();
                        try (SqlExecutionContextImpl c4 = new SqlExecutionContextImpl(engine, WORKERS)) {
                            c4.with(AllowAllSecurityContext.INSTANCE, null, null, -1, strictCb);
                            Assert.assertEquals(TOTAL_ROWS, countCursor(factory, c4));
                            Assert.assertEquals(0, strictCb.workerCalls.get());
                            Assert.assertTrue(strictCb.maxConcurrent.get() <= 1);
                        }
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testConcurrentQueriesCrossStealingStayIsolated() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> 2),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    final int iterations = 8;
                    final CyclicBarrier startBarrier = new CyclicBarrier(2);
                    final AtomicReference<Throwable> failure = new AtomicReference<>();

                    final Runnable runOwner = () -> {
                        final Thread ownerThread = Thread.currentThread();
                        final StrictOwnerOnlyCircuitBreaker ownerCb = new StrictOwnerOnlyCircuitBreaker(ownerThread, 200_000L);
                        try (SqlCompiler localCompiler = engine.getSqlCompiler();
                             SqlExecutionContextImpl localCtx = new SqlExecutionContextImpl(engine, 2)) {
                            localCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, ownerCb);
                            for (int i = 0; i < iterations; i++) {
                                startBarrier.await();
                                Assert.assertEquals(TOTAL_ROWS, countRows(localCompiler, localCtx, "SELECT * FROM t WHERE ts IN s"));
                                startBarrier.await();
                                Assert.assertEquals(4L, countRows(localCompiler, localCtx, "SELECT sym, count() FROM t WHERE ts IN s GROUP BY sym"));
                            }
                            Assert.assertEquals(0, ownerCb.workerCalls.get());
                            Assert.assertTrue(ownerCb.maxConcurrent.get() <= 1);
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        }
                    };

                    final Thread t1 = new Thread(runOwner, "eq-ts-owner-1");
                    final Thread t2 = new Thread(runOwner, "eq-ts-owner-2");
                    t1.start();
                    t2.start();
                    t1.join(30_000L);
                    t2.join(30_000L);
                    Assert.assertFalse("owner thread 1 did not finish in time", t1.isAlive());
                    Assert.assertFalse("owner thread 2 did not finish in time", t2.isAlive());
                    if (failure.get() != null) {
                        throw new AssertionError("concurrent query failed", failure.get());
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testLargeBracketAndLongStringThresholdsStayIsolated() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> WORKERS),
                (engine, compiler, ctx) -> {
                    engine.execute(
                            "CREATE TABLE t_thresh (s_bracket STRING, s_long STRING, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY",
                            ctx
                    );
                    final String longBracket = "2020-01-[01" + " ".repeat(16_400) + "]";
                    for (int day = 0; day < DAYS; day++) {
                        for (int r = 0; r < ROWS_PER_DAY; r++) {
                            final String tsLit = dayTimestamp(day, r);
                            engine.execute(
                                    "INSERT INTO t_thresh VALUES ('2020-01-01T[00..23]:[00..59]', '" + longBracket + "', '" + tsLit + "')",
                                    ctx
                            );
                        }
                    }

                    for (String col : new String[]{"s_bracket", "s_long"}) {
                        final StrictOwnerOnlyCircuitBreaker cb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 1_000_000L);
                        try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                            probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
                            final long rows = countRows(compiler, probeCtx, "SELECT * FROM t_thresh WHERE ts IN " + col);
                            Assert.assertEquals("col=" + col, ROWS_PER_DAY, rows);
                            Assert.assertEquals("workerCalls for " + col, 0, cb.workerCalls.get());
                            Assert.assertTrue("maxConcurrent for " + col, cb.maxConcurrent.get() <= 1);
                        }
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testNetworkCircuitBreakerCancellationAndDisconnectOnWorkers() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicLong clockMillis = new AtomicLong(10_000L);
            final MillisecondClock testClock = clockMillis::get;
            final AtomicBoolean forceDisconnect = new AtomicBoolean(false);
            final AtomicInteger facadeCalls = new AtomicInteger();
            final NetworkFacade testFacade = new NetworkFacadeImpl() {
                @Override
                public boolean testConnection(long fd, long buffer, int bufferSize) {
                    facadeCalls.incrementAndGet();
                    return forceDisconnect.get();
                }
            };
            final SqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public boolean checkConnection() {
                    return true;
                }

                @Override
                public long getCircuitBreakerConnectionCheckThrottle() {
                    return 0;
                }

                @Override
                public @NotNull MillisecondClock getClock() {
                    return testClock;
                }

                @Override
                public @NotNull NetworkFacade getNetworkFacade() {
                    return testFacade;
                }

                @Override
                public long getQueryTimeout() {
                    return 5_000L;
                }
            };
            final CairoConfigurationWrapper engineConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
                    return cbConfig;
                }

                @Override
                public @NotNull MillisecondClock getMillisecondClock() {
                    return testClock;
                }
            };

            TestUtils.execute(
                    new WorkerPool(() -> WORKERS),
                    (engine, compiler, ctx) -> {
                        createTables(engine, ctx);
                        final Thread ownerThread = Thread.currentThread();

                        // 1. Cancellation via cancelledFlag propagates to worker wrappers without touching owner breaker
                        final AtomicBoolean cancelled = new AtomicBoolean(false);
                        final AtomicInteger ownerWorkerTestConnCalls = new AtomicInteger();
                        try (NetworkSqlExecutionCircuitBreaker ownerCb = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig) {
                            @Override
                            protected boolean testConnection(long fd) {
                                if (Thread.currentThread() != ownerThread) {
                                    ownerWorkerTestConnCalls.incrementAndGet();
                                }
                                return super.testConnection(fd);
                            }
                        }) {
                            ownerCb.of(42L);
                            ownerCb.setCancelledFlag(cancelled);
                            ownerCb.resetTimer();

                            // Happy path first: verify workers do not call ownerCb.testConnection()
                            try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                                probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 42L, ownerCb);
                                Assert.assertEquals(TOTAL_ROWS, countRows(compiler, probeCtx, "SELECT * FROM t WHERE ts IN s"));
                                Assert.assertEquals(0, ownerWorkerTestConnCalls.get());
                                Assert.assertTrue("worker wrappers should have polled disconnect", facadeCalls.get() > 0);
                            }

                            // Cancellation path (ordered filter + unordered group by)
                            try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                                probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 42L, ownerCb);
                                try (RecordCursorFactory f = compiler.compile("SELECT * FROM t WHERE ts IN s", probeCtx).getRecordCursorFactory();
                                     RecordCursor c = f.getCursor(probeCtx)) {
                                    ownerCb.cancel();
                                    assertCancelled(() -> {
                                        long n = 0;
                                        while (c.hasNext()) {
                                            n++;
                                        }
                                        return n;
                                    });
                                }
                                ownerCb.resetTimer();
                                try (RecordCursorFactory f = compiler.compile("SELECT sym, count() FROM t WHERE ts IN s GROUP BY sym", probeCtx).getRecordCursorFactory();
                                     RecordCursor c = f.getCursor(probeCtx)) {
                                    ownerCb.cancel();
                                    assertCancelled(() -> {
                                        long n = 0;
                                        while (c.hasNext()) {
                                            n++;
                                        }
                                        return n;
                                    });
                                }
                            }

                            // Disconnect path via worker wrapper
                            ownerCb.resetTimer();
                            forceDisconnect.set(true);
                            try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                                probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 42L, ownerCb);
                                assertInterrupted(() -> countRows(compiler, probeCtx, "SELECT * FROM t WHERE ts IN s"), SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION);
                            }
                            forceDisconnect.set(false);
                            Assert.assertEquals(0, ownerWorkerTestConnCalls.get());
                        }
                    },
                    engineConfig,
                    LOG
            );
        });
    }

    @Test
    public void testNetworkCircuitBreakerEnforcesQueryWideTimeoutOnWorkers() throws Exception {
        assertMemoryLeak(() -> {
            // Start query at t=10_000 (timeout=5_000 -> query deadline=15_000).
            // First worker clock reads (wrapper.rearmTimer() + frame-entry getState()) see 14_500 (< 15_000),
            // so the wrapper's own per-frame timer has 5_000ms remaining (until 19_500).
            // Subsequent worker reads inside EqTimestampStrFunction see 15_100 (> 15_000 query deadline,
            // but only 600ms after rearmTimer). WorkerReducerCircuitBreaker must still trip STATE_TIMEOUT
            // against the query's startTime rather than the wrapper's rearmed timer.
            final Thread ownerThread = Thread.currentThread();
            final AtomicLong clockMillis = new AtomicLong(10_000L);
            final AtomicInteger workerClockReads = new AtomicInteger();
            final MillisecondClock midFrameAdvancingClock = () -> {
                if (Thread.currentThread() != ownerThread) {
                    final int n = workerClockReads.incrementAndGet();
                    return n <= 2 ? 14_500L : 15_100L;
                }
                return clockMillis.get();
            };
            final SqlExecutionCircuitBreakerConfiguration timeoutCbCfg = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public boolean checkConnection() {
                    return false;
                }

                @Override
                public @NotNull MillisecondClock getClock() {
                    return midFrameAdvancingClock;
                }

                @Override
                public long getQueryTimeout() {
                    return 5_000L;
                }
            };
            final CairoConfigurationWrapper timeoutEngineCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
                    return timeoutCbCfg;
                }

                @Override
                public @NotNull MillisecondClock getMillisecondClock() {
                    return clockMillis::get;
                }
            };

            TestUtils.execute(
                    new WorkerPool(() -> WORKERS),
                    (tEngine, tCompiler, tCtx) -> {
                        createTables(tEngine, tCtx);
                        try (NetworkSqlExecutionCircuitBreaker tOwnerCb = new NetworkSqlExecutionCircuitBreaker(tEngine, timeoutCbCfg)) {
                            tOwnerCb.resetTimer();
                            try (SqlExecutionContextImpl tProbeCtx = new SqlExecutionContextImpl(tEngine, WORKERS)) {
                                tProbeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, tOwnerCb);
                                assertInterrupted(
                                        () -> countRows(tCompiler, tProbeCtx, "SELECT * FROM t WHERE ts IN s"),
                                        SqlExecutionCircuitBreaker.STATE_TIMEOUT
                                );
                            }
                        }
                    },
                    timeoutEngineCfg,
                    LOG
            );
            Assert.assertTrue("expected worker clock reads past frame entry", workerClockReads.get() > 2);
        });
    }

    @Test
    public void testNetworkCircuitBreakerRealSocketAndUnsafeClockIsolation() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> WORKERS),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    final Thread ownerThread = Thread.currentThread();

                    // Part 1: Real loopback socket + NetworkSqlExecutionCircuitBreaker stress
                    try (ServerSocketChannel server = ServerSocketChannel.open()) {
                        server.bind(new InetSocketAddress("127.0.0.1", 0));
                        server.socket().setSoTimeout(5_000);
                        final int port = ((InetSocketAddress) server.getLocalAddress()).getPort();
                        final long clientFd = Net.socketTcp(true);
                        final long sockAddr = Net.sockaddr("127.0.0.1", port);
                        try {
                            Assert.assertEquals(0, Net.connect(clientFd, sockAddr));
                            try (SocketChannel accepted = server.accept()) {
                                final AtomicInteger workerTestConnCalls = new AtomicInteger();
                                final SqlExecutionCircuitBreakerConfiguration cbCfg = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                                    @Override
                                    public boolean checkConnection() {
                                        return true;
                                    }

                                    @Override
                                    public long getCircuitBreakerConnectionCheckThrottle() {
                                        return 0;
                                    }

                                    @Override
                                    public @NotNull MillisecondClock getClock() {
                                        return MillisecondClockImpl.INSTANCE;
                                    }

                                    @Override
                                    public @NotNull NetworkFacade getNetworkFacade() {
                                        return NetworkFacadeImpl.INSTANCE;
                                    }
                                };
                                try (NetworkSqlExecutionCircuitBreaker ncb = new NetworkSqlExecutionCircuitBreaker(engine, cbCfg) {
                                    @Override
                                    protected boolean testConnection(long fd) {
                                        if (Thread.currentThread() != ownerThread) {
                                            workerTestConnCalls.incrementAndGet();
                                        }
                                        return super.testConnection(fd);
                                    }
                                }) {
                                    ncb.of(clientFd);
                                    try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                                        probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, clientFd, ncb);
                                        long total = 0;
                                        for (int iter = 0; iter < 25; iter++) {
                                            ncb.resetTimer();
                                            total += countRows(compiler, probeCtx, "SELECT * FROM t WHERE ts IN s");
                                        }
                                        Assert.assertEquals(25L * TOTAL_ROWS, total);
                                        Assert.assertEquals(0, workerTestConnCalls.get());
                                    }
                                }
                                Assert.assertTrue(accepted.isOpen());
                            }
                        } finally {
                            Net.freeSockAddr(sockAddr);
                            Net.close(clientFd);
                        }
                    }

                    // Part 2: Non-thread-safe MillisecondClock on owner's NetworkSqlExecutionCircuitBreaker
                    final AtomicInteger clockInFlight = new AtomicInteger();
                    final AtomicInteger clockWorkerCalls = new AtomicInteger();
                    final AtomicInteger clockMaxConcurrent = new AtomicInteger();
                    final MillisecondClock ownerOnlyClock = () -> {
                        if (Thread.currentThread() != ownerThread) {
                            clockWorkerCalls.incrementAndGet();
                        }
                        final int c = clockInFlight.incrementAndGet();
                        clockMaxConcurrent.accumulateAndGet(c, Math::max);
                        try {
                            LockSupport.parkNanos(500_000L);
                            return System.currentTimeMillis();
                        } finally {
                            clockInFlight.decrementAndGet();
                        }
                    };
                    final SqlExecutionCircuitBreakerConfiguration unsafeClockCfg = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                        @Override
                        public boolean checkConnection() {
                            return false;
                        }

                        @Override
                        public @NotNull MillisecondClock getClock() {
                            return ownerOnlyClock;
                        }
                    };
                    try (NetworkSqlExecutionCircuitBreaker ncb = new NetworkSqlExecutionCircuitBreaker(engine, unsafeClockCfg)) {
                        ncb.resetTimer();
                        try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                            probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, ncb);
                            Assert.assertEquals(TOTAL_ROWS, countRows(compiler, probeCtx, "SELECT * FROM t WHERE ts IN s"));
                            Assert.assertEquals(0, clockWorkerCalls.get());
                            Assert.assertTrue(clockMaxConcurrent.get() <= 1);
                        }
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testSingleThreadedAndSharedCtePreserveOwnerBreakerChecks() throws Exception {
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext);

            // Single-threaded (sharedQueryWorkerCount = 0) with !isThreadSafe() breaker must still invoke owner breaker per >=1024-repeat row
            final StrictOwnerOnlyCircuitBreaker cb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 0L);
            try (SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 1)) {
                singleCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
                // Disable parallel filter so execution stays single-threaded
                singleCtx.setParallelFilterEnabled(false);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final long rows = countRows(compiler, singleCtx, "SELECT * FROM t WHERE ts IN s");
                    Assert.assertEquals(TOTAL_ROWS, rows);
                    Assert.assertEquals(0, cb.workerCalls.get());
                    Assert.assertTrue(
                            "single-threaded !isThreadSafe() breaker must still be checked per 1024-repeat row, got " + cb.totalCalls.get(),
                            cb.totalCalls.get() >= TOTAL_ROWS
                    );

                    // Shared CTE cursor (single-threaded owner clones via offerStateTo) must still check owner breaker
                    cb.resetStats();
                    final String cteSql = "WITH c AS (SELECT count() cnt FROM t WHERE ts IN s) " +
                            "SELECT a.cnt + b.cnt FROM c a CROSS JOIN c b";
                    Assert.assertEquals(1L, countRows(compiler, singleCtx, cteSql));
                    Assert.assertEquals(0, cb.workerCalls.get());
                    Assert.assertTrue(
                            "shared CTE cursor must still check owner breaker, got " + cb.totalCalls.get(),
                            cb.totalCalls.get() >= TOTAL_ROWS
                    );
                }
            }

            // Uninterruptible single-threaded context: verify EqTimestampStrFunction.init() selects NOOP_CIRCUIT_BREAKER
            // even on a non-worker clone when executionContext.isUninterruptible() is true.
            final StrictOwnerOnlyCircuitBreaker unintCb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 0L);
            try (SqlExecutionContextImpl unintCtx = new UninterruptibleSqlExecutionContext(engine, 1)) {
                unintCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, unintCb);
                unintCtx.setParallelFilterEnabled(false);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    // SELECT ts IN s FROM t evaluates EqTimestampStrFunction directly without FilterRecordCursor
                    final long rows = countRows(compiler, unintCtx, "SELECT ts IN s FROM t");
                    Assert.assertEquals(TOTAL_ROWS, rows);
                    // Only cursor open may consult the breaker; EqTimestampStrFunction itself must not call it per row.
                    Assert.assertTrue(
                            "uninterruptible EqTimestampStrFunction must use NOOP_CIRCUIT_BREAKER, got calls=" + unintCb.totalCalls.get(),
                            unintCb.totalCalls.get() < TOTAL_ROWS
                    );
                }
            }
        });
    }

    @Test
    public void testWorkerReducerCircuitBreakerContractOutsideAndInsideReduce() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionCircuitBreaker wb = PageFrameReduceJob.WORKER_REDUCER_CIRCUIT_BREAKER;
            final CancellationBinding binding = new CancellationBinding();

            // 1. Outside any reduce scope (fresh thread with slot == null)
            Assert.assertTrue(wb.isThreadSafe());
            Assert.assertTrue(wb.isTimerSet());
            Assert.assertFalse(wb.checkIfTripped());
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState());
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState(0L, -1L));
            Assert.assertEquals(-1L, wb.getFd());
            Assert.assertEquals(-1L, wb.getTimeout());
            Assert.assertNull(wb.getCancelledFlag());
            binding.set(new AtomicBoolean(true));
            wb.copyCancelledFlagTo(binding);
            Assert.assertNull(binding.getFlag());
            wb.statefulThrowExceptionIfTripped();
            wb.statefulThrowExceptionIfTrippedNoThrottle();
            wb.statefulThrowExceptionIfTrippedTimeThrottled();

            // Read-only mutators must throw UnsupportedOperationException
            assertUnsupported(wb::cancel);
            assertUnsupported(wb::resetTimer);
            assertUnsupported(wb::unsetTimer);
            assertUnsupported(() -> wb.setCancelledFlag(new AtomicBoolean()));
            assertUnsupported(() -> wb.clearCancelledFlag(new AtomicBoolean()));

            // 2. Inside an active reduce scope (both when bound to a non-thread-safe breaker and after finally restores null)
            final AtomicBoolean observedInsideReduce = new AtomicBoolean(false);
            final AtomicBoolean cancelled = new AtomicBoolean(false);
            final AtomicLong clockMillis = new AtomicLong(1_000L);
            final AtomicBoolean forceDisconnect = new AtomicBoolean(false);
            final SqlExecutionCircuitBreakerConfiguration cbCfg = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public boolean checkConnection() {
                    return true;
                }

                @Override
                public long getCircuitBreakerConnectionCheckThrottle() {
                    return 0;
                }

                @Override
                public @NotNull MillisecondClock getClock() {
                    return clockMillis::get;
                }

                @Override
                public @NotNull NetworkFacade getNetworkFacade() {
                    return new NetworkFacadeImpl() {
                        @Override
                        public boolean testConnection(long fd, long buffer, int bufferSize) {
                            return forceDisconnect.get();
                        }
                    };
                }

                @Override
                public long getQueryTimeout() {
                    return 500L;
                }
            };
            final CairoConfigurationWrapper engineCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
                    return cbCfg;
                }

                @Override
                public @NotNull MillisecondClock getMillisecondClock() {
                    return clockMillis::get;
                }
            };

            TestUtils.execute(
                    new WorkerPool(() -> 0),
                    (e, compiler, ctx) -> {
                        e.execute("CREATE TABLE t_unit (x INT, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY", ctx);
                        e.execute("INSERT INTO t_unit VALUES (1, '2020-01-01T00:00:00.000000Z')", ctx);
                        try (NetworkSqlExecutionCircuitBreaker ownerCb = new NetworkSqlExecutionCircuitBreaker(e, cbCfg)) {
                            ownerCb.of(77L);
                            ownerCb.setCancelledFlag(cancelled);
                            ownerCb.resetTimer();

                            try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(e, 1)) {
                                probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 77L, ownerCb);
                                try (UnorderedPageFrameSequence<StatefulAtom> seq =
                                             new UnorderedPageFrameSequence<>(
                                                     e,
                                                     engineCfg,
                                                     e.getMessageBus(),
                                                     new StatefulAtom() {
                                                     },
                                                     (workerId, record, frameIndex, cb, reducedSeq, stealingSeq) -> {
                                                         if (observedInsideReduce.compareAndSet(false, true)) {
                                                             Assert.assertEquals(77L, wb.getFd());
                                                             Assert.assertEquals(500L, wb.getTimeout());
                                                             Assert.assertSame(cancelled, wb.getCancelledFlag());
                                                             wb.copyCancelledFlagTo(binding);
                                                             Assert.assertSame(cancelled, binding.getFlag());
                                                             Assert.assertFalse(wb.checkIfTripped());
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState());
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState(1_000L, 77L));
                                                             wb.statefulThrowExceptionIfTripped();
                                                             wb.statefulThrowExceptionIfTrippedNoThrottle();
                                                             wb.statefulThrowExceptionIfTrippedTimeThrottled();

                                                             // Exercise STATE_CANCELLED
                                                             cancelled.set(true);
                                                             Assert.assertTrue(wb.checkIfTripped());
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, wb.getState());
                                                             assertInterrupted(() -> {
                                                                 wb.statefulThrowExceptionIfTripped();
                                                                 return 0L;
                                                             }, SqlExecutionCircuitBreaker.STATE_CANCELLED);
                                                             cancelled.set(false);

                                                             // Exercise STATE_BROKEN_CONNECTION
                                                             forceDisconnect.set(true);
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION, wb.getState());
                                                             assertInterrupted(() -> {
                                                                 wb.statefulThrowExceptionIfTrippedTimeThrottled();
                                                                 return 0L;
                                                             }, SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION);
                                                             forceDisconnect.set(false);

                                                             // Exercise STATE_TIMEOUT
                                                             clockMillis.set(2_000L);
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, wb.getState());
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, wb.getState(1_000L, 77L));
                                                             assertInterrupted(() -> {
                                                                 wb.statefulThrowExceptionIfTrippedNoThrottle();
                                                                 return 0L;
                                                             }, SqlExecutionCircuitBreaker.STATE_TIMEOUT);
                                                             clockMillis.set(1_000L);
                                                         }
                                                     },
                                                     0
                                             );
                                     RecordCursorFactory baseFactory = compiler.compile("t_unit", ctx).getRecordCursorFactory()) {
                                    seq.of(baseFactory, probeCtx, PartitionFrameCursorFactory.ORDER_ASC);
                                    // Re-attach cancelled flag after seq.of(), because QueryProgress.getPageFrameCursor
                                    // registers with QueryRegistry and replaces the breaker's cancelledFlag.
                                    ownerCb.setCancelledFlag(cancelled);
                                    seq.prepareForDispatch();
                                    seq.dispatchAndAwait();
                                }
                            }

                            // 3. Uninterruptible unordered reduce must bind NOOP_CIRCUIT_BREAKER even when ownerCb is cancelled
                            final AtomicBoolean observedUninterruptible = new AtomicBoolean(false);
                            cancelled.set(true);
                            try (SqlExecutionContextImpl unintCtx = new UninterruptibleSqlExecutionContext(e, 1)) {
                                unintCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 77L, ownerCb);
                                try (UnorderedPageFrameSequence<StatefulAtom> seq =
                                             new UnorderedPageFrameSequence<>(
                                                     e,
                                                     engineCfg,
                                                     e.getMessageBus(),
                                                     new StatefulAtom() {
                                                     },
                                                     (workerId, record, frameIndex, cb, reducedSeq, stealingSeq) -> {
                                                         if (observedUninterruptible.compareAndSet(false, true)) {
                                                             Assert.assertEquals(-1L, wb.getFd());
                                                             Assert.assertNull(wb.getCancelledFlag());
                                                             Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState());
                                                             Assert.assertFalse(wb.checkIfTripped());
                                                             wb.statefulThrowExceptionIfTrippedTimeThrottled();
                                                         }
                                                     },
                                                     0
                                             );
                                     RecordCursorFactory baseFactory = compiler.compile("t_unit", ctx).getRecordCursorFactory()) {
                                    seq.of(baseFactory, unintCtx, PartitionFrameCursorFactory.ORDER_ASC);
                                    ownerCb.setCancelledFlag(cancelled);
                                    seq.prepareForDispatch();
                                    seq.dispatchAndAwait();
                                }
                            }
                            Assert.assertTrue("uninterruptible unordered reducer should have run", observedUninterruptible.get());
                        }
                    },
                    engineCfg,
                    LOG
            );

            Assert.assertTrue("reducer should have run and verified WORKER_REDUCER_CIRCUIT_BREAKER", observedInsideReduce.get());
            // After local reduce finishes on this thread, slot exists with slot.circuitBreaker == null
            Assert.assertFalse(wb.checkIfTripped());
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState());
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, wb.getState(0L, -1L));
            Assert.assertEquals(-1L, wb.getFd());
            Assert.assertEquals(-1L, wb.getTimeout());
            Assert.assertNull(wb.getCancelledFlag());
            binding.set(new AtomicBoolean(true));
            wb.copyCancelledFlagTo(binding);
            Assert.assertNull(binding.getFlag());
            wb.statefulThrowExceptionIfTrippedTimeThrottled();
        });
    }

    @Test
    public void testThreadSafeBreakerStillObservedDirectlyByWorkers() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> WORKERS),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    final AtomicInteger workerCalls = new AtomicInteger();
                    final AtomicInteger totalCalls = new AtomicInteger();
                    final Thread ownerThread = Thread.currentThread();
                    final SqlExecutionCircuitBreaker threadSafeCb = new SqlExecutionCircuitBreaker() {
                        @Override
                        public void cancel() {
                        }

                        @Override
                        public boolean checkIfTripped() {
                            return false;
                        }

                        @Override
                        public AtomicBoolean getCancelledFlag() {
                            return null;
                        }

                        @Override
                        public long getFd() {
                            return -1L;
                        }

                        @Override
                        public int getState() {
                            return STATE_OK;
                        }

                        @Override
                        public int getState(long millis, long fd) {
                            return STATE_OK;
                        }

                        @Override
                        public long getTimeout() {
                            return Long.MAX_VALUE;
                        }

                        @Override
                        public boolean isThreadSafe() {
                            return true;
                        }

                        @Override
                        public boolean isTimerSet() {
                            return true;
                        }

                        @Override
                        public void resetTimer() {
                        }

                        @Override
                        public void setCancelledFlag(AtomicBoolean cancelled) {
                        }

                        @Override
                        public void statefulThrowExceptionIfTripped() {
                            record();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            record();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedTimeThrottled() {
                            record();
                        }

                        @Override
                        public void unsetTimer() {
                        }

                        private void record() {
                            totalCalls.incrementAndGet();
                            if (Thread.currentThread() != ownerThread) {
                                workerCalls.incrementAndGet();
                            }
                            LockSupport.parkNanos(500_000L);
                        }
                    };

                    try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                        probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, threadSafeCb);
                        // Ordered reduce (PageFrameReduceJob)
                        Assert.assertEquals(TOTAL_ROWS, countRows(compiler, probeCtx, "SELECT * FROM t WHERE ts IN s"));
                        Assert.assertTrue("thread-safe breaker should be called for every row (ordered)", totalCalls.get() >= TOTAL_ROWS);
                        Assert.assertTrue("thread-safe breaker should be invoked on workers too (ordered)", workerCalls.get() > 0);

                        // Unordered reduce (UnorderedPageFrameReduceJob)
                        totalCalls.set(0);
                        workerCalls.set(0);
                        Assert.assertEquals(4L, countRows(compiler, probeCtx, "SELECT sym, count() FROM t WHERE ts IN s GROUP BY sym"));
                        Assert.assertTrue("thread-safe breaker should be called for every row (unordered)", totalCalls.get() >= TOTAL_ROWS);
                        Assert.assertTrue("thread-safe breaker should be invoked on workers too (unordered)", workerCalls.get() > 0);
                    }
                },
                configuration,
                LOG
        ));
    }

    private static void assertCancelled(ThrowingLongSupplier action) {
        assertInterrupted(action, SqlExecutionCircuitBreaker.STATE_CANCELLED);
    }

    private static void assertInterrupted(ThrowingLongSupplier action, int expectedReason) {
        try {
            action.getAsLong();
            Assert.fail("expected CairoException with interruption reason " + expectedReason);
        } catch (CairoException e) {
            Assert.assertTrue("expected interruption exception, got: " + e.getFlyweightMessage(), e.isInterruption());
            Assert.assertEquals("unexpected interruption reason: " + e.getFlyweightMessage(), expectedReason, e.getInterruptionReason());
        } catch (Exception e) {
            throw new AssertionError("unexpected non-CairoException", e);
        }
    }

    private static void assertUnsupported(Runnable action) {
        try {
            action.run();
            Assert.fail("expected UnsupportedOperationException");
        } catch (UnsupportedOperationException expected) {
            // expected
        }
    }

    private static long countCursor(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        long count = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                count++;
            }
        }
        return count;
    }

    private static long countRows(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            return countCursor(factory, ctx);
        }
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext ctx) throws Exception {
        engine.execute("CREATE TABLE t (id INT, sym SYMBOL, s STRING, v VARCHAR, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY", ctx);
        engine.execute("CREATE TABLE q (sym SYMBOL, price DOUBLE, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY", ctx);
        int id = 0;
        for (int day = 0; day < DAYS; day++) {
            for (int r = 0; r < ROWS_PER_DAY; r++) {
                final String tsLit = dayTimestamp(day, r);
                final String sym = "S" + (id % 4);
                engine.execute(
                        "INSERT INTO t VALUES (" + id + ", '" + sym + "', '2020-01-01;1d;1d;1024', '2020-01-01;1d;1d;1024', '" + tsLit + "')",
                        ctx
                );
                engine.execute(
                        "INSERT INTO q VALUES ('" + sym + "', " + (10.0 + id) + ", '" + tsLit + "')",
                        ctx
                );
                id++;
            }
        }
    }

    private static String dayTimestamp(int day, int hour) {
        return day < 28
                ? String.format("2020-01-%02dT%02d:00:00.000000Z", day + 1, hour)
                : String.format("2020-02-%02dT%02d:00:00.000000Z", (day - 28) + 1, hour);
    }

    private void assertAllParallelOperators(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(WORKERS, mode);
            TestUtils.setupWorkerPool(pool, engine);
            final boolean prevRouteCounterEnabled = SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled;
            SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled = true;
            pool.start();
            try {
                createTables(engine, sqlExecutionContext);
                engine.execute(
                        "CREATE TABLE t_cov (sym SYMBOL INDEX TYPE POSTING INCLUDE (s, v, ts), s STRING, v VARCHAR, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY",
                        sqlExecutionContext
                );
                engine.execute("INSERT INTO t_cov SELECT sym, s, v, ts FROM t", sqlExecutionContext);
                engine.execute(
                        "CREATE TABLE t_cov_sel (sym SYMBOL INDEX TYPE POSTING INCLUDE (s, ts), s STRING, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY",
                        sqlExecutionContext
                );
                engine.execute(
                        "INSERT INTO t_cov_sel " +
                                "SELECT ('K' || ((x - 1) % 64))::SYMBOL, " +
                                "'2020-01-01;1d;1d;1024', " +
                                "dateadd('s', ((x - 1) % 64)::INT, dateadd('d', ((x - 1) / 64)::INT, '2020-01-01T00:00:00.000000Z'::TIMESTAMP)) " +
                                "FROM long_sequence(" + (DAYS * 64) + ")",
                        sqlExecutionContext
                );
                final Object[][] cases = new Object[][]{
                        {"Filter IN STRING", "SELECT * FROM t WHERE ts IN s", "Async Filter", (long) TOTAL_ROWS},
                        {"Filter NOT IN VARCHAR", "SELECT * FROM t WHERE ts NOT IN v", "Async Filter", 0L},
                        {"AdaptiveSymbolPattern scan route IN STRING",
                                "SELECT sym, ts FROM t_cov WHERE sym ~ '^S' AND ts IN s",
                                new String[]{"Async Filter", "AdaptiveSymbolPattern", "CoveringIndex"}, (long) TOTAL_ROWS},
                        {"AdaptiveSymbolPattern scan route NOT IN VARCHAR",
                                "SELECT sym, ts FROM t_cov WHERE sym ~ '^S' AND ts NOT IN v",
                                new String[]{"Async Filter", "AdaptiveSymbolPattern", "CoveringIndex"}, 0L},
                        {"AdaptiveSymbolPattern covering route IN STRING",
                                "SELECT sym, ts FROM t_cov_sel WHERE sym ~ '^K0$' AND ts IN s",
                                new String[]{"Async Filter", "AdaptiveSymbolPattern", "CoveringIndex"}, (long) DAYS},
                        {"GroupBy WHERE", "SELECT sym, count() FROM t WHERE ts IN s GROUP BY sym", "Async Group By", 4L},
                        {"GroupBy key expr", "SELECT ts IN s AS m, count() FROM t", "Async Group By", 1L},
                        {"TopK WHERE", "SELECT * FROM t WHERE ts IN s ORDER BY id DESC LIMIT 10", "Async Top K", 10L},
                        {"WindowJoin master WHERE",
                                "SELECT t.sym, t.ts, count(q.price) FROM t " +
                                        "WINDOW JOIN q RANGE BETWEEN 1 second preceding AND 1 second following " +
                                        "WHERE t.ts IN t.s",
                                "Async Window Join", (long) TOTAL_ROWS},
                        {"WindowJoin ON filter",
                                "SELECT t.sym, t.ts, count(q.price) FROM t " +
                                        "WINDOW JOIN q ON (t.sym = q.sym AND t.ts IN t.s) " +
                                        "RANGE BETWEEN 1 second preceding AND 1 second following",
                                "Async Window Fast Join", (long) TOTAL_ROWS},
                        {"WindowJoin agg arg",
                                "SELECT t.sym, t.ts, count(CASE WHEN t.ts IN t.s THEN q.price END) FROM t " +
                                        "WINDOW JOIN q RANGE BETWEEN 1 second preceding AND 1 second following",
                                "Async Window Join", (long) TOTAL_ROWS},
                        {"WindowJoin dynamic RANGE bounds",
                                "SELECT t.sym, t.ts, count(q.price) FROM t " +
                                        "WINDOW JOIN q " +
                                        "RANGE BETWEEN (CASE WHEN t.ts IN t.s THEN 1 ELSE 2 END) second preceding " +
                                        "AND (CASE WHEN t.ts IN t.v THEN 1 ELSE 2 END) second following",
                                "Async Window Join", (long) TOTAL_ROWS},
                        {"WindowJoin dynamic RANGE bounds ON sym",
                                "SELECT t.sym, t.ts, count(q.price) FROM t " +
                                        "WINDOW JOIN q ON (t.sym = q.sym) " +
                                        "RANGE BETWEEN (CASE WHEN t.ts IN t.s THEN 1 ELSE 2 END) second preceding " +
                                        "AND (CASE WHEN t.ts IN t.v THEN 1 ELSE 2 END) second following",
                                "Async Window Join", (long) TOTAL_ROWS},
                        {"HorizonJoin WHERE",
                                "SELECT t.sym, count(q.price) FROM t " +
                                        "HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h " +
                                        "WHERE t.ts IN t.s",
                                "Async Horizon Join", 4L},
                        {"HorizonJoin key expr",
                                "SELECT (t.ts IN t.s) AS m, count(q.price) FROM t " +
                                        "HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h",
                                "Async Horizon Join", 1L},
                        {"HorizonJoin agg arg",
                                "SELECT t.sym, count(CASE WHEN t.ts IN t.s THEN q.price END) FROM t " +
                                        "HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h",
                                "Async Horizon Join", 4L},
                };

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (Object[] tc : cases) {
                        final String label = (String) tc[0];
                        final String sql = (String) tc[1];
                        final long expectedRows = (Long) tc[3];
                        final StrictOwnerOnlyCircuitBreaker cb = new StrictOwnerOnlyCircuitBreaker(Thread.currentThread(), 1_000_000L);
                        try (SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, WORKERS)) {
                            probeCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
                            final StringSink plan = new StringSink();
                            TestUtils.printSql(compiler, probeCtx, "EXPLAIN " + sql, plan);
                            if (tc[2] instanceof String expectedPlan) {
                                TestUtils.assertContains(label + " [" + mode + "]", plan, expectedPlan);
                            } else {
                                for (String expectedPlan : (String[]) tc[2]) {
                                    TestUtils.assertContains(label + " [" + mode + "]", plan, expectedPlan);
                                }
                            }
                            Assert.assertFalse(label + " [" + mode + "] isCompilingWorkerClone", probeCtx.isCompilingWorkerClone());

                            cb.resetStats();
                            AdaptiveSymbolPatternRecordCursorFactory.resetTestCounters();
                            final long rows = countRows(compiler, probeCtx, sql);
                            Assert.assertFalse(label + " [" + mode + "] isCompilingWorkerClone after compile", probeCtx.isCompilingWorkerClone());
                            Assert.assertEquals(label + " [" + mode + "] rows", expectedRows, rows);
                            Assert.assertEquals(label + " [" + mode + "] workerCalls", 0, cb.workerCalls.get());
                            Assert.assertTrue(label + " [" + mode + "] maxConcurrent=" + cb.maxConcurrent.get(), cb.maxConcurrent.get() <= 1);
                            if (label.startsWith("AdaptiveSymbolPattern scan route")) {
                                Assert.assertTrue(label + " [" + mode + "] expected scan route", AdaptiveSymbolPatternRecordCursorFactory.testScanInvocations.get() > 0);
                            } else if (label.startsWith("AdaptiveSymbolPattern covering route")) {
                                Assert.assertTrue(label + " [" + mode + "] expected covering route", AdaptiveSymbolPatternRecordCursorFactory.testCoveringInvocations.get() > 0);
                            }
                        }
                    }
                }
            } finally {
                SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled = prevRouteCounterEnabled;
                pool.halt();
            }
        });
    }

    @FunctionalInterface
    private interface ThrowingLongSupplier {
        long getAsLong() throws Exception;
    }

    /**
     * Custom non-thread-safe circuit breaker that throws {@link CairoException} if any
     * non-owner thread or concurrent caller invokes a stateful check.
     */
    private static final class StrictOwnerOnlyCircuitBreaker implements SqlExecutionCircuitBreaker {
        final AtomicInteger inFlight = new AtomicInteger();
        final AtomicInteger maxConcurrent = new AtomicInteger();
        final AtomicInteger totalCalls = new AtomicInteger();
        final AtomicInteger workerCalls = new AtomicInteger();
        private final AtomicBoolean cancelledFlag = new AtomicBoolean(false);
        private final Thread ownerThread;
        private final long parkNanos;

        StrictOwnerOnlyCircuitBreaker(Thread ownerThread, long parkNanos) {
            this.ownerThread = ownerThread;
            this.parkNanos = parkNanos;
        }

        @Override
        public void cancel() {
            cancelledFlag.set(true);
        }

        @Override
        public boolean checkIfTripped() {
            return cancelledFlag.get();
        }

        @Override
        public AtomicBoolean getCancelledFlag() {
            return cancelledFlag;
        }

        @Override
        public long getFd() {
            return -1L;
        }

        @Override
        public int getState() {
            return cancelledFlag.get() ? STATE_CANCELLED : STATE_OK;
        }

        @Override
        public int getState(long millis, long fd) {
            return getState();
        }

        @Override
        public long getTimeout() {
            return Long.MAX_VALUE;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public boolean isTimerSet() {
            return true;
        }

        void resetStats() {
            totalCalls.set(0);
            workerCalls.set(0);
            maxConcurrent.set(0);
            inFlight.set(0);
        }

        @Override
        public void resetTimer() {
        }

        @Override
        public void setCancelledFlag(AtomicBoolean cancelled) {
        }

        @Override
        public void statefulThrowExceptionIfTripped() {
            checkOwnerOnly();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            checkOwnerOnly();
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            checkOwnerOnly();
        }

        @Override
        public void unsetTimer() {
        }

        private void checkOwnerOnly() {
            totalCalls.incrementAndGet();
            final Thread t = Thread.currentThread();
            if (t != ownerThread) {
                workerCalls.incrementAndGet();
                throw CairoException.nonCritical().put("non-owner worker called !isThreadSafe() circuit breaker: ").put(t.getName());
            }
            final int c = inFlight.incrementAndGet();
            maxConcurrent.accumulateAndGet(c, Math::max);
            try {
                if (parkNanos > 0) {
                    LockSupport.parkNanos(parkNanos);
                }
                if (c > 1) {
                    throw CairoException.nonCritical().put("concurrent access to !isThreadSafe() circuit breaker: inFlight=").put(c);
                }
                if (cancelledFlag.get()) {
                    throw CairoException.queryCancelled();
                }
            } finally {
                inFlight.decrementAndGet();
            }
        }
    }

    private static final class UninterruptibleSqlExecutionContext extends SqlExecutionContextImpl {
        UninterruptibleSqlExecutionContext(CairoEngine engine, int workerCount) {
            super(engine, workerCount);
        }

        @Override
        public boolean isUninterruptible() {
            return true;
        }
    }
}
