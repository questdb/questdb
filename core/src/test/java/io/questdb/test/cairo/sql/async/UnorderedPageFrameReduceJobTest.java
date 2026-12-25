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

package io.questdb.test.cairo.sql.async;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.UnorderedPageFrameReduceJob;
import io.questdb.cairo.sql.async.UnorderedPageFrameReduceTask;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.IntList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

public class UnorderedPageFrameReduceJobTest extends AbstractCairoTest {
    @Test
    public void testContendedClaimThenCancellation() throws Exception {
        for (int contendedClaimCount = 0; contendedClaimCount <= 2; contendedClaimCount++) {
            assertContendedClaim(contendedClaimCount, true, true, false);
            assertContendedClaim(contendedClaimCount, true, true, true);
        }
    }

    @Test
    public void testContendedClaimThenEmptyQueue() throws Exception {
        for (int contendedClaimCount = 0; contendedClaimCount <= 2; contendedClaimCount++) {
            assertContendedClaim(contendedClaimCount, false, false, false);
            assertContendedClaim(contendedClaimCount, false, false, true);
        }
    }

    @Test
    public void testContendedClaimThenTask() throws Exception {
        for (int contendedClaimCount = 0; contendedClaimCount <= 2; contendedClaimCount++) {
            assertContendedClaim(contendedClaimCount, true, false, false);
            assertContendedClaim(contendedClaimCount, true, false, true);
        }
    }

    @Test
    public void testLaneChainingExecutesStrictlyInOrderPerLaneFiberHost() throws Exception {
        assertLaneChainingOrder(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testLaneChainingExecutesStrictlyInOrderPerLaneLegacy() throws Exception {
        assertLaneChainingOrder(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testLanedReduceLocallyAndHelperPermits() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool("lanePermits", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 2)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                ctx.initNow();
                engine.execute("CREATE TABLE lane_perm_t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                engine.execute(
                        "INSERT INTO lane_perm_t SELECT timestamp_sequence('2025-01-01', 3_600_000_000L), x::INT FROM long_sequence(120)",
                        ctx
                );
                final int laneCount = 5;
                // Case 1: 0 permits -> every lane runs via reduceLocally() with hasLanes() == true.
                // Case 2: 2 permits -> lanes 0..1 take helper permits (helperPermitFrameLo == 0 < laneCount)
                // and release them on lane end, while lanes 2..4 run via reduceLocally().
                for (int maxPermits : new int[]{0, 2}) {
                    final AtomicInteger acquired = new AtomicInteger();
                    final AtomicInteger released = new AtomicInteger();
                    final FiberDispatchContext limitedContext = new FiberDispatchContext() {
                        @Override
                        public boolean isParallelWorkLimited() {
                            return true;
                        }

                        @Override
                        public void releaseHelperPermit() {
                            released.incrementAndGet();
                        }

                        @Override
                        public boolean tryAcquireHelperPermit() {
                            while (true) {
                                final int cur = acquired.get();
                                if (cur >= maxPermits) {
                                    return false;
                                }
                                if (acquired.compareAndSet(cur, cur + 1)) {
                                    return true;
                                }
                            }
                        }
                    };
                    final IntList[] laneHistory = new IntList[laneCount];
                    for (int i = 0; i < laneCount; i++) {
                        laneHistory[i] = new IntList();
                    }
                    try (
                            RecordCursorFactory base = engine.select("SELECT * FROM lane_perm_t", ctx);
                            UnorderedPageFrameSequence<StatefulAtom> sequence = new UnorderedPageFrameSequence<>(
                                    engine,
                                    configuration,
                                    engine.getMessageBus(),
                                    new StatefulAtom() {
                                    },
                                    (_, _, frameIndex, _, _, _) -> laneHistory[frameIndex % laneCount].add(frameIndex),
                                    2
                            ) {
                                @Override
                                public FiberDispatchContext getDispatchContext() {
                                    return limitedContext;
                                }
                            }
                    ) {
                        sequence.setLaneCount(laneCount);
                        sequence.of(base, ctx, ORDER_ASC);
                        sequence.prepareForDispatch();
                        final int totalFrames = sequence.getFrameCount();
                        Assert.assertTrue(totalFrames > laneCount * 3);
                        sequence.dispatchAndAwait();
                        sequence.reset();

                        Assert.assertEquals(maxPermits, acquired.get());
                        Assert.assertEquals(acquired.get(), released.get());
                        int seen = 0;
                        for (int lane = 0; lane < laneCount; lane++) {
                            int expectedFrame = lane;
                            for (int j = 0, n = laneHistory[lane].size(); j < n; j++) {
                                Assert.assertEquals(expectedFrame, laneHistory[lane].getQuick(j));
                                expectedFrame += laneCount;
                                seen++;
                            }
                            Assert.assertTrue(expectedFrame >= totalFrames);
                        }
                        Assert.assertEquals(totalFrames, seen);
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testOwnerKeepsOwnLaneAcrossFramesInFiberHostMode() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> {
            final int workers = 2;
            final int laneCount = workers + 1;
            final WorkerPool pool = new TestWorkerPool("ownerLane", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, workers)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                ctx.initNow();
                engine.execute("CREATE TABLE owner_lane_t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                engine.execute(
                        "INSERT INTO owner_lane_t SELECT timestamp_sequence('2025-01-01', 60_000_000L), x::INT FROM long_sequence(300)",
                        ctx
                );
                final CountDownLatch ownerClaimedFirstFrame = new CountDownLatch(1);
                final AtomicInteger ownerFrames = new AtomicInteger();
                final IntList[] laneHistory = new IntList[laneCount];
                for (int i = 0; i < laneCount; i++) {
                    laneHistory[i] = new IntList();
                }

                try (
                        RecordCursorFactory base = engine.select("SELECT * FROM owner_lane_t", ctx);
                        UnorderedPageFrameSequence<StatefulAtom> sequence = new UnorderedPageFrameSequence<>(
                                engine,
                                configuration,
                                engine.getMessageBus(),
                                new StatefulAtom() {
                                },
                                (workerId, _, frameIndex, _, _, _) -> {
                                    if (workerId == -1) {
                                        ownerFrames.incrementAndGet();
                                        ownerClaimedFirstFrame.countDown();
                                    } else if (frameIndex < laneCount) {
                                        try {
                                            ownerClaimedFirstFrame.await(5, TimeUnit.SECONDS);
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                        }
                                    }
                                    laneHistory[frameIndex % laneCount].add(frameIndex);
                                },
                                workers
                        )
                ) {
                    sequence.setLaneCount(laneCount);
                    sequence.of(base, ctx, ORDER_ASC);
                    sequence.prepareForDispatch();
                    final int totalFrames = sequence.getFrameCount();
                    Assert.assertEquals(30, totalFrames);
                    sequence.dispatchAndAwait();
                    sequence.reset();

                    // Each lane has 10 full-budget frames. Owner must keep reducing every lane it claims
                    // across all 10 frames instead of handing off after 1 frame and parking (which would
                    // cap ownerFrames at <= laneCount = 3).
                    final int framesPerLane = totalFrames / laneCount;
                    Assert.assertTrue(
                            "expected owner to reduce at least one full lane (" + framesPerLane + " frames), got " + ownerFrames.get(),
                            ownerFrames.get() >= framesPerLane
                    );
                    Assert.assertEquals(
                            "expected owner to finish every lane it claimed without mid-lane handoff, got " + ownerFrames.get(),
                            0,
                            ownerFrames.get() % framesPerLane
                    );
                    for (int lane = 0; lane < laneCount; lane++) {
                        int expectedFrame = lane;
                        for (int j = 0, n = laneHistory[lane].size(); j < n; j++) {
                            Assert.assertEquals(expectedFrame, laneHistory[lane].getQuick(j));
                            expectedFrame += laneCount;
                        }
                        Assert.assertTrue(expectedFrame >= totalFrames);
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    private void assertLaneChainingOrder(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool("laneOrder", 4, Metrics.DISABLED, mode);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                ctx.initNow();
                engine.execute("CREATE TABLE lane_t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                engine.execute(
                        "INSERT INTO lane_t SELECT timestamp_sequence('2025-01-01', 3_600_000_000L), x::INT FROM long_sequence(200)",
                        ctx
                );
                final int laneCount = 5;
                final AtomicInteger[] laneActive = new AtomicInteger[laneCount];
                final IntList[] laneHistory = new IntList[laneCount];
                final AtomicBoolean concurrencyViolation = new AtomicBoolean(false);
                for (int i = 0; i < laneCount; i++) {
                    laneActive[i] = new AtomicInteger();
                    laneHistory[i] = new IntList();
                }

                try (
                        RecordCursorFactory base = engine.select("SELECT * FROM lane_t", ctx);
                        UnorderedPageFrameSequence<StatefulAtom> sequence = new UnorderedPageFrameSequence<>(
                                engine,
                                configuration,
                                engine.getMessageBus(),
                                new StatefulAtom() {
                                },
                                (_, _, frameIndex, _, _, _) -> {
                                    final int lane = frameIndex % laneCount;
                                    if (!laneActive[lane].compareAndSet(0, 1)) {
                                        concurrencyViolation.set(true);
                                    }
                                    try {
                                        laneHistory[lane].add(frameIndex);
                                    } finally {
                                        laneActive[lane].set(0);
                                    }
                                },
                                4
                        )
                ) {
                    sequence.setLaneCount(laneCount);
                    sequence.of(base, ctx, ORDER_ASC);
                    sequence.prepareForDispatch();
                    final int totalFrames = sequence.getFrameCount();
                    Assert.assertTrue("expected multiple frames per lane, got " + totalFrames, totalFrames > laneCount * 3);
                    sequence.dispatchAndAwait();
                    sequence.reset();

                    Assert.assertFalse("concurrent execution within a lane detected", concurrencyViolation.get());
                    int seen = 0;
                    for (int lane = 0; lane < laneCount; lane++) {
                        int expectedFrame = lane;
                        for (int j = 0, n = laneHistory[lane].size(); j < n; j++) {
                            Assert.assertEquals(expectedFrame, laneHistory[lane].getQuick(j));
                            expectedFrame += laneCount;
                            seen++;
                        }
                        Assert.assertTrue(expectedFrame >= totalFrames);
                    }
                    Assert.assertEquals(totalFrames, seen);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testOnReducerErrorCancelsBeforeSlotRelease() throws Exception {
        assertMemoryLeak(() -> {
            final PerWorkerLocks locks = new PerWorkerLocks(configuration, 1);
            final CountDownLatch slotAcquiredByFirst = new CountDownLatch(1);
            final CountDownLatch secondWaiting = new CountDownLatch(1);
            final AtomicBoolean secondSawActive = new AtomicBoolean(true);
            final AtomicReference<Throwable> threadError = new AtomicReference<>();

            try (
                    UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, _, _, _, _) -> {
                            },
                            1
                    ) {
                        @Override
                        public SqlExecutionCircuitBreaker getCircuitBreaker() {
                            return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                        }
                    }
            ) {
                Assert.assertTrue(frameSequence.isActive());

                // First thread holds slot 0, records a reducer error, then releases slot 0.
                // Second thread waits for slot 0 and must observe !isActive() upon acquisition.
                final Thread waiter = new Thread(() -> {
                    try {
                        Assert.assertTrue(slotAcquiredByFirst.await(10, TimeUnit.SECONDS));
                        secondWaiting.countDown();
                        int slot = locks.acquireSlot(0, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        try {
                            secondSawActive.set(frameSequence.isActive());
                        } finally {
                            locks.releaseSlot(slot);
                        }
                    } catch (Throwable th) {
                        threadError.set(th);
                    }
                });
                waiter.start();

                try {
                    int slot = locks.acquireSlot(0, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                    try {
                        slotAcquiredByFirst.countDown();
                        Assert.assertTrue(secondWaiting.await(10, TimeUnit.SECONDS));
                        final ImplicitCastException err = ImplicitCastException.instance().put("inconvertible value: `s1`");
                        frameSequence.onReducerError(err);
                        Assert.assertFalse(frameSequence.isActive());
                    } finally {
                        locks.releaseSlot(slot);
                    }
                } finally {
                    slotAcquiredByFirst.countDown();
                    waiter.join(10_000);
                }
                Assert.assertFalse("waiter thread did not finish", waiter.isAlive());
                Assert.assertNull(threadError.get());
                Assert.assertFalse("waiter acquiring slot after reducer error must see inactive sequence", secondSawActive.get());

                // A collateral interruption after the reducer error must not overwrite the first error.
                frameSequence.onReducerError(CairoException.queryCancelled());
                RuntimeException built = frameSequence.buildError();
                Assert.assertTrue(built instanceof ImplicitCastException);
                Assert.assertTrue(built.getMessage().contains("inconvertible value: `s1`"));
            }
        });
    }

    @Test
    public void testOnReducerErrorIgnoresCollateralInterruptionAfterTimeout() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, _, _, _, _) -> {
                            },
                            1
                    ) {
                        @Override
                        public SqlExecutionCircuitBreaker getCircuitBreaker() {
                            return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                        }
                    }
            ) {
                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_TIMEOUT);
                Assert.assertFalse(frameSequence.isActive());
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, frameSequence.getCancelReason());

                // A collateral cancellation after a timeout must not record an error that would
                // mask the timeout when Phase 3 builds the failure exception.
                frameSequence.onReducerError(CairoException.queryCancelled());
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, frameSequence.getCancelReason());
                try {
                    frameSequence.buildError();
                    Assert.fail("expected no error to be recorded for collateral interruption");
                } catch (IllegalStateException expected) {
                    Assert.assertEquals("async query error is not set", expected.getMessage());
                }
            }
        });
    }

    @Test
    public void testSetErrorAlwaysCancelsOnConcurrentFailure() throws Exception {
        assertMemoryLeak(() -> {
            final CountDownLatch firstEnteredCancel = new CountDownLatch(1);
            final CountDownLatch allowFirstCancelToFinish = new CountDownLatch(1);
            final AtomicBoolean firstCancelHeld = new AtomicBoolean(false);
            final AtomicReference<Throwable> threadError = new AtomicReference<>();

            try (
                    UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, _, _, _, _) -> {
                            },
                            1
                    ) {
                        @Override
                        public void cancel(int reason) {
                            if (firstCancelHeld.compareAndSet(false, true)) {
                                firstEnteredCancel.countDown();
                                try {
                                    Assert.assertTrue(allowFirstCancelToFinish.await(10, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(e);
                                }
                            }
                            super.cancel(reason);
                        }

                        @Override
                        public SqlExecutionCircuitBreaker getCircuitBreaker() {
                            return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                        }
                    }
            ) {
                final Thread firstFailing = new Thread(() -> {
                    try {
                        frameSequence.setError(ImplicitCastException.instance().put("first"));
                    } catch (Throwable th) {
                        threadError.set(th);
                    }
                });
                firstFailing.start();

                try {
                    // Wait until the first failing thread has recorded the first error in
                    // errorState and entered cancel(), before super.cancel() marks the sequence
                    // inactive.
                    Assert.assertTrue(firstEnteredCancel.await(10, TimeUnit.SECONDS));
                    Assert.assertTrue(frameSequence.isActive());

                    // A second concurrent failure sees errorState already populated, yet setError()
                    // must still cancel the sequence before returning so this thread cannot release
                    // its slot while the sequence still appears active.
                    frameSequence.setError(ImplicitCastException.instance().put("second"));
                    Assert.assertFalse(frameSequence.isActive());
                } finally {
                    allowFirstCancelToFinish.countDown();
                    firstFailing.join(10_000);
                }

                Assert.assertFalse("first failing thread did not finish", firstFailing.isAlive());
                Assert.assertNull(threadError.get());

                RuntimeException built = frameSequence.buildError();
                Assert.assertTrue(built instanceof ImplicitCastException);
                Assert.assertEquals("first", built.getMessage());
            }
        });
    }

    private void assertContendedClaim(
            int contendedClaimCount,
            boolean hasTask,
            boolean isCancelled,
            boolean isManaged
    ) throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger claimCalls = new AtomicInteger();
            final AtomicInteger doneCalls = new AtomicInteger();
            final AtomicInteger reduceCalls = new AtomicInteger();
            final FiberDispatchContext dispatchContext = isManaged ? new FiberDispatchContext() {
            } : null;
            try (
                    RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(UnorderedPageFrameReduceTask::new, 1);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                    SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                            engine,
                            configuration.getCircuitBreakerConfiguration()
                    );
                    UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (workerId, _, frameIndex, _, reducedSequence, stealingSequence) -> {
                                Assert.assertEquals(-1, workerId);
                                Assert.assertEquals(0, frameIndex);
                                Assert.assertSame(reducedSequence, stealingSequence);
                                reduceCalls.incrementAndGet();
                            },
                            1
                    ) {
                        @Override
                        public SqlExecutionCircuitBreaker getCircuitBreaker() {
                            return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                        }

                        @Override
                        public FiberDispatchContext getDispatchContext() {
                            return dispatchContext;
                        }
                    }
            ) {
                final MPSequence pubSeq = new MPSequence(queue.getCycle());
                final MCSequence subSeq = new MCSequence(queue.getCycle()) {
                    @Override
                    public void done(long cursor) {
                        doneCalls.incrementAndGet();
                        super.done(cursor);
                    }

                    @Override
                    public long next() {
                        final int call = claimCalls.getAndIncrement();
                        if (call < contendedClaimCount) {
                            if (isCancelled && call == 0) {
                                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                            }
                            return -2;
                        }
                        return super.next();
                    }
                };
                pubSeq.then(subSeq).then(pubSeq);
                if (hasTask) {
                    final long cursor = pubSeq.next();
                    Assert.assertEquals(0, cursor);
                    queue.get(cursor).of(frameSequence, 0);
                    pubSeq.done(cursor);
                }
                if (isCancelled && contendedClaimCount == 0) {
                    frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                }
                Assert.assertEquals(!hasTask, UnorderedPageFrameReduceJob.consumeQueue(
                        queue, subSeq, record, circuitBreaker, frameSequence
                ));
                Assert.assertEquals(contendedClaimCount + 1, claimCalls.get());
                Assert.assertEquals(hasTask ? 1 : 0, doneCalls.get());
                Assert.assertEquals(hasTask && !isCancelled ? 1 : 0, reduceCalls.get());
                Assert.assertEquals(hasTask ? -1 : 0, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(!isCancelled, frameSequence.isActive());
                Assert.assertEquals(
                        isCancelled ? SqlExecutionCircuitBreaker.STATE_CANCELLED : SqlExecutionCircuitBreaker.STATE_OK,
                        frameSequence.getCancelReason()
                );
                Assert.assertTrue(UnorderedPageFrameReduceJob.consumeQueue(
                        queue, subSeq, record, circuitBreaker, frameSequence
                ));
                Assert.assertEquals(hasTask ? 1 : 0, doneCalls.get());
                Assert.assertEquals(hasTask && !isCancelled ? 1 : 0, reduceCalls.get());
                Assert.assertEquals(contendedClaimCount + 2, claimCalls.get());
            }
        });
    }
}
