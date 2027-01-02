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

package io.questdb.test.cairo;

import io.questdb.MessageBus;
import io.questdb.Metrics;
import io.questdb.cairo.BulkParallelRunner;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.cutlass.text.CopyImportContext;
import io.questdb.cutlass.text.CopyImportJob;
import io.questdb.cutlass.text.CopyImportParallelRunner;
import io.questdb.cutlass.text.CopyImportTask;
import io.questdb.griffin.batch.QueryFiberParallelRunner;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive unit tests for {@link BulkParallelRunner} implementations:
 * {@link QueryFiberParallelRunner} (on {@link QueryParallelFiberDispatcher}) and
 * {@link CopyImportParallelRunner} (on {@code CopyImportQueue} / {@link CopyImportJob}).
 */
public class BulkParallelRunnerTest extends AbstractCairoTest {

    @Test
    public void testCopyImportRunnerFourWorkersParallelExceptionCancelAndDrain() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("copy-runner-4w", 4, Metrics.DISABLED, WorkerPoolMode.LEGACY);
            try (CairoEngine localEngine = new CairoEngine(configuration)) {
                final MessageBus bus = localEngine.getMessageBus();
                CopyImportJob.assignToPool(bus, pool);
                pool.start(LOG);
                final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                try (CopyImportJob localImportJob = new CopyImportJob(bus)) {
                    final CopyImportContext importCtx = localEngine.getCopyImportContext();
                    final CopyImportParallelRunner runner = new CopyImportParallelRunner(bus, localImportJob, importCtx, 4);
                    Assert.assertEquals(4, runner.getMaxWorkers());

                    // 1. Multi-worker parallel execution visits every item once and engages background workers
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    final int items = 64;
                    final Thread callerThread = Thread.currentThread();
                    final CountDownLatch helperStarted = new CountDownLatch(1);
                    final AtomicBoolean callerWaitedForHelper = new AtomicBoolean();
                    final AtomicIntegerArray seen = new AtomicIntegerArray(items);
                    final AtomicInteger helperItems = new AtomicInteger();

                    runner.run(items, 4, idx -> {
                        seen.incrementAndGet(idx);
                        if (Thread.currentThread() != callerThread) {
                            helperItems.incrementAndGet();
                            helperStarted.countDown();
                        } else if (callerWaitedForHelper.compareAndSet(false, true)) {
                            awaitLatch(helperStarted);
                        }
                    }, importCtx.getCircuitBreaker(), cancelFlagAddr);

                    Assert.assertTrue("background CopyImportJob worker must participate", helperItems.get() > 0);
                    Assert.assertEquals((byte) 0, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
                    for (int i = 0; i < items; i++) {
                        Assert.assertEquals("item " + i, 1, seen.get(i));
                    }
                    assertCopyQueueEmpty(bus);

                    // 2. Teardown barrier + exception propagation: helper stays active after caller throws;
                    //    run() must NOT return until activeWorkers == 0, and cancelFlagAddr must be set to 1.
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    final CountDownLatch workerInside = new CountDownLatch(1);
                    final AtomicInteger activeWorkers = new AtomicInteger();
                    final AtomicBoolean workerObservedCancelFlag = new AtomicBoolean();
                    final IllegalStateException boom = new IllegalStateException("copy-worker-boom");

                    try {
                        runner.run(32, 4, idx -> {
                            activeWorkers.incrementAndGet();
                            try {
                                if (Thread.currentThread() != callerThread) {
                                    workerInside.countDown();
                                    awaitCancelFlag(cancelFlagAddr);
                                    workerObservedCancelFlag.set(true);
                                } else {
                                    awaitLatch(workerInside);
                                    throw boom;
                                }
                            } finally {
                                activeWorkers.decrementAndGet();
                            }
                        }, importCtx.getCircuitBreaker(), cancelFlagAddr);
                        Assert.fail("expected IllegalStateException");
                    } catch (IllegalStateException expected) {
                        Assert.assertSame(boom, expected);
                    }
                    Assert.assertEquals("all helpers must exit before run() rethrows", 0, activeWorkers.get());
                    Assert.assertTrue("helper must observe cancelFlagAddr=1", workerObservedCancelFlag.get());
                    Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
                    assertCopyQueueEmpty(bus);

                    // 3. Non-cancellation Throwable beats an earlier cancellation Throwable
                    //    (itemCount = 2 -> exactly 1 helper + caller, so neither can exhaust all items alone)
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    final CountDownLatch realFailEntered = new CountDownLatch(1);
                    final CountDownLatch cancelThrown = new CountDownLatch(1);
                    final IllegalArgumentException realError = new IllegalArgumentException("real-copy-error");
                    try {
                        runner.run(2, 4, idx -> {
                            if (Thread.currentThread() != callerThread) {
                                realFailEntered.countDown();
                                awaitLatch(cancelThrown);
                                throw realError;
                            } else {
                                awaitLatch(realFailEntered);
                                cancelThrown.countDown();
                                throw CairoException.queryCancelled();
                            }
                        }, null, cancelFlagAddr);
                        Assert.fail("expected real non-cancellation error to win");
                    } catch (IllegalArgumentException expected) {
                        Assert.assertSame(realError, expected);
                    }
                    assertCopyQueueEmpty(bus);

                    // 4. Mid-run cancellation via CopyImportContext circuit breaker while helper is running
                    //    and caller enters drain barrier: sets cancelFlagAddr=1, waits for activeWorkers==0,
                    //    drains queue completely, and throws cancellation CairoException.
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    final AtomicBooleanCircuitBreaker breaker = importCtx.getCircuitBreaker();
                    breaker.reset();
                    final CountDownLatch helperInFlight = new CountDownLatch(1);
                    final CountDownLatch callerEnteringDrain = new CountDownLatch(1);
                    final AtomicInteger cancelActiveWorkers = new AtomicInteger();
                    final AtomicBoolean helperSawCancel = new AtomicBoolean();
                    final Thread canceller = new Thread(() -> {
                        awaitLatch(callerEnteringDrain);
                        breaker.cancel();
                    }, "copy-runner-canceller");
                    canceller.start();
                    try {
                        runner.run(2, 4, idx -> {
                            cancelActiveWorkers.incrementAndGet();
                            try {
                                if (Thread.currentThread() != callerThread) {
                                    helperInFlight.countDown();
                                    awaitCancelFlag(cancelFlagAddr);
                                    helperSawCancel.set(true);
                                } else {
                                    awaitLatch(helperInFlight);
                                    callerEnteringDrain.countDown();
                                }
                            } finally {
                                cancelActiveWorkers.decrementAndGet();
                            }
                        }, breaker, cancelFlagAddr);
                        Assert.fail("expected cancellation CairoException");
                    } catch (CairoException expected) {
                        Assert.assertTrue("expected cancellation flag", expected.isCancellation());
                    } finally {
                        callerEnteringDrain.countDown();
                        canceller.join(10_000L);
                        breaker.reset();
                    }
                    Assert.assertEquals("all workers must exit before cancellation throws", 0, cancelActiveWorkers.get());
                    Assert.assertTrue("helper must observe cancelFlagAddr=1", helperSawCancel.get());
                    Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
                    assertCopyQueueEmpty(bus);

                    // 5. Queue remains completely reusable after failure and cancellation
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    final AtomicIntegerArray reuseSeen = new AtomicIntegerArray(24);
                    runner.run(24, 4, reuseSeen::incrementAndGet, breaker, cancelFlagAddr);
                    for (int i = 0; i < 24; i++) {
                        Assert.assertEquals("reuse item " + i, 1, reuseSeen.get(i));
                    }
                    assertCopyQueueEmpty(bus);
                } finally {
                    Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    @Test
    public void testCopyImportRunnerZeroWorkerLocalStealAndSmallQueueCap() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertEquals("simd_work", CopyImportTask.getPhaseName(CopyImportTask.PHASE_SIMD_WORK));

            final CairoConfiguration smallQueueConfig = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getSqlCopyQueueCapacity() {
                    return 2;
                }
            };
            try (CairoEngine localEngine = new CairoEngine(smallQueueConfig)) {
                final MessageBus bus = localEngine.getMessageBus();
                final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                try (CopyImportJob localImportJob = new CopyImportJob(bus)) {
                    final CopyImportContext importCtx = localEngine.getCopyImportContext();
                    // Requested 8 workers, queue capacity is 2 -> getMaxWorkers() capped at 3 (caller + 2 queue slots).
                    // NO WorkerPool started: caller processes all items and steals published slots via localImportJob!
                    final CopyImportParallelRunner runner = new CopyImportParallelRunner(bus, localImportJob, importCtx, 8);
                    Assert.assertEquals(3, runner.getMaxWorkers());

                    // 0-item and 1-item fast paths
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    runner.run(0, 8, idx -> Assert.fail("unexpected"), importCtx.getCircuitBreaker(), cancelFlagAddr);
                    final AtomicInteger singleHit = new AtomicInteger();
                    runner.run(1, 8, idx -> singleHit.incrementAndGet(), importCtx.getCircuitBreaker(), cancelFlagAddr);
                    Assert.assertEquals(1, singleHit.get());

                    // Multi-item 0-worker mode: zero deadlock, all items visited once, queue fully drained
                    final int items = 32;
                    final AtomicIntegerArray seen = new AtomicIntegerArray(items);
                    runner.run(items, 8, seen::incrementAndGet, importCtx.getCircuitBreaker(), cancelFlagAddr);
                    for (int i = 0; i < items; i++) {
                        Assert.assertEquals("item " + i, 1, seen.get(i));
                    }
                    assertCopyQueueEmpty(bus);

                    // Second run reuses drained queue cleanly, and failure still drains queue cleanly
                    final IllegalStateException err = new IllegalStateException("zero-worker-boom");
                    try {
                        runner.run(16, 8, idx -> {
                            if (idx == 5) {
                                throw err;
                            }
                        }, importCtx.getCircuitBreaker(), cancelFlagAddr);
                        Assert.fail("expected IllegalStateException");
                    } catch (IllegalStateException expected) {
                        Assert.assertSame(err, expected);
                    }
                    Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
                    assertCopyQueueEmpty(bus);

                    // Serial fast path (maxWorkers == 1) with pre-cancelled breaker
                    Unsafe.putLong(cancelFlagAddr, 0L);
                    final AtomicBoolean tripped = new AtomicBoolean(true);
                    final ExecutionCircuitBreaker plainBreaker = tripped::get;
                    try {
                        runner.run(8, 1, idx -> Assert.fail("should not run when tripped"), plainBreaker, cancelFlagAddr);
                        Assert.fail("expected cancellation CairoException");
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isCancellation());
                    }
                    Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
                    assertCopyQueueEmpty(bus);
                } finally {
                    Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testQueryFiberRunnerFourWorkersParallelCancelExceptionAndBarrier() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("qf-runner-4w", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (localEngine, compiler, context) -> {
            final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                final QueryFiberParallelRunner runner = new QueryFiberParallelRunner(localEngine, context);
                Assert.assertTrue("expected >1 workers on 4-worker fiber pool", runner.getMaxWorkers() > 1);

                // 1. 1-worker cap stays serial on caller thread
                Unsafe.putLong(cancelFlagAddr, 0L);
                final Thread callerThread = Thread.currentThread();
                final AtomicIntegerArray serialSeen = new AtomicIntegerArray(16);
                runner.run(16, 1, idx -> {
                    Assert.assertSame(callerThread, Thread.currentThread());
                    serialSeen.incrementAndGet(idx);
                }, context.getCircuitBreaker(), cancelFlagAddr);
                for (int i = 0; i < 16; i++) {
                    Assert.assertEquals(1, serialSeen.get(i));
                }

                // 2. 4-worker parallel execution visits every item once and engages helper fiber workers
                Unsafe.putLong(cancelFlagAddr, 0L);
                final int items = 128;
                final AtomicIntegerArray seen = new AtomicIntegerArray(items);
                final CountDownLatch helperEntered = new CountDownLatch(1);
                final AtomicBoolean callerWaitedForHelper = new AtomicBoolean();
                final AtomicInteger helperCount = new AtomicInteger();

                runner.run(items, 4, idx -> {
                    seen.incrementAndGet(idx);
                    if (Thread.currentThread() != callerThread) {
                        helperCount.incrementAndGet();
                        helperEntered.countDown();
                    } else if (callerWaitedForHelper.compareAndSet(false, true)) {
                        awaitLatch(helperEntered);
                    }
                }, context.getCircuitBreaker(), cancelFlagAddr);

                Assert.assertTrue("expected at least one helper fiber to run", helperCount.get() > 0);
                Assert.assertEquals((byte) 0, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
                for (int i = 0; i < items; i++) {
                    Assert.assertEquals("item " + i, 1, seen.get(i));
                }

                // 3. Teardown barrier + exception propagation: helper stays inside work until cancelFlagAddr == 1;
                //    run() must NOT return/rethrow until activeWorkers == 0!
                Unsafe.putLong(cancelFlagAddr, 0L);
                final CountDownLatch workerInside = new CountDownLatch(1);
                final AtomicInteger activeWorkers = new AtomicInteger();
                final AtomicBoolean workerSawCancel = new AtomicBoolean();
                final IllegalStateException boom = new IllegalStateException("fiber-worker-boom");

                try {
                    runner.run(32, 4, idx -> {
                        activeWorkers.incrementAndGet();
                        try {
                            if (Thread.currentThread() != callerThread) {
                                workerInside.countDown();
                                awaitCancelFlag(cancelFlagAddr);
                                workerSawCancel.set(true);
                            } else {
                                awaitLatch(workerInside);
                                throw boom;
                            }
                        } finally {
                            activeWorkers.decrementAndGet();
                        }
                    }, context.getCircuitBreaker(), cancelFlagAddr);
                    Assert.fail("expected IllegalStateException");
                } catch (IllegalStateException expected) {
                    Assert.assertSame(boom, expected);
                }
                Assert.assertEquals("all helper fibers must exit before run() rethrows", 0, activeWorkers.get());
                Assert.assertTrue("helper fiber must observe cancelFlagAddr=1", workerSawCancel.get());
                Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));

                // 4. Non-cancellation Throwable beats earlier cancellation exception
                //    (itemCount = 2 -> exactly 1 helper + caller, so neither can exhaust all items alone)
                Unsafe.putLong(cancelFlagAddr, 0L);
                final CountDownLatch workerReady = new CountDownLatch(1);
                final CountDownLatch cancelTriggered = new CountDownLatch(1);
                final IllegalArgumentException primaryErr = new IllegalArgumentException("primary-non-cancel");

                try {
                    runner.run(2, 4, idx -> {
                        if (Thread.currentThread() != callerThread) {
                            workerReady.countDown();
                            awaitLatch(cancelTriggered);
                            throw primaryErr;
                        } else {
                            awaitLatch(workerReady);
                            cancelTriggered.countDown();
                            throw CairoException.queryCancelled();
                        }
                    }, null, cancelFlagAddr);
                    Assert.fail("expected primary non-cancellation exception");
                } catch (IllegalArgumentException expected) {
                    Assert.assertSame(primaryErr, expected);
                }

                // 5. Mid-run cancellation via circuit breaker while helper is running and caller enters
                //    drain barrier: sets cancelFlagAddr=1, waits for activeWorkers==0, then throws cancellation.
                Unsafe.putLong(cancelFlagAddr, 0L);
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(localEngine);
                final CountDownLatch helperInFlight = new CountDownLatch(1);
                final CountDownLatch callerEnteringDrain = new CountDownLatch(1);
                final AtomicInteger cancelActive = new AtomicInteger();
                final AtomicBoolean helperSawCancel = new AtomicBoolean();
                final Thread canceller = new Thread(() -> {
                    awaitLatch(callerEnteringDrain);
                    breaker.cancel();
                }, "qf-runner-canceller");
                canceller.start();
                try {
                    runner.run(2, 4, idx -> {
                        cancelActive.incrementAndGet();
                        try {
                            if (Thread.currentThread() != callerThread) {
                                helperInFlight.countDown();
                                awaitCancelFlag(cancelFlagAddr);
                                helperSawCancel.set(true);
                            } else {
                                awaitLatch(helperInFlight);
                                callerEnteringDrain.countDown();
                            }
                        } finally {
                            cancelActive.decrementAndGet();
                        }
                    }, breaker, cancelFlagAddr);
                    Assert.fail("expected cancellation CairoException");
                } catch (CairoException expected) {
                    Assert.assertTrue("expected cancellation CairoException", expected.isCancellation());
                } finally {
                    callerEnteringDrain.countDown();
                    canceller.join(10_000L);
                }
                Assert.assertEquals("all helpers must exit before cancellation rethrows", 0, cancelActive.get());
                Assert.assertTrue("helper fiber must observe cancelFlagAddr=1", helperSawCancel.get());
                Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
            } finally {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }, configuration, LOG));
    }

    @Test
    public void testQueryFiberRunnerMountedFiberOwnerParksWhileDraining() throws Exception {
        final TestWorkerPool queryPool = new TestWorkerPool("qf-park-workers", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(queryPool, (localEngine, compiler, context) -> {
            final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            final CountDownLatch ownerFinished = new CountDownLatch(1);
            final AtomicBoolean launched = new AtomicBoolean();
            try (TestWorkerPool ownerPool = new TestWorkerPool("qf-park-owner", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST)) {
                final FiberRuntime ownerRuntime = ownerPool.getFiberRuntime();
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onDone() {
                        ownerFinished.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        ownerFailure.compareAndSet(null, th);
                        ownerFinished.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterTimerShards(localEngine.getTimerShards());
                        final QueryParallelFiberDispatcher dispatcher =
                                localEngine.getMessageBus().getQueryParallelFiberDispatcher();
                        Assert.assertNotNull(dispatcher);
                        Assert.assertTrue("owner fiber must be parkable", dispatcher.isOwnerParkable());

                        final QueryFiberParallelRunner runner = new QueryFiberParallelRunner(localEngine, context);
                        final Thread ownerThread = Thread.currentThread();
                        final AtomicBoolean ownerWaited = new AtomicBoolean();
                        final AtomicBoolean helperHeld = new AtomicBoolean();
                        final CountDownLatch helperStarted = new CountDownLatch(1);
                        final CountDownLatch ownerDoneWork = new CountDownLatch(1);
                        final CountDownLatch releaseHelper = new CountDownLatch(1);
                        final AtomicInteger activeHelpers = new AtomicInteger();
                        final AtomicIntegerArray seen = new AtomicIntegerArray(2);

                        // Wait until the mounted owner finishes its own item and enters the drain barrier,
                        // then release the helper so awaitProgressWhileDraining parks and wakes cleanly.
                        final Thread releaser = new Thread(() -> {
                            awaitLatch(ownerDoneWork);
                            releaseHelper.countDown();
                        }, "qf-park-releaser");
                        releaser.start();
                        try {
                            Unsafe.putLong(cancelFlagAddr, 0L);
                            runner.run(2, 4, idx -> {
                                seen.incrementAndGet(idx);
                                if (Thread.currentThread() != ownerThread) {
                                    activeHelpers.incrementAndGet();
                                    try {
                                        if (helperHeld.compareAndSet(false, true)) {
                                            helperStarted.countDown();
                                            awaitLatch(releaseHelper);
                                        }
                                    } finally {
                                        activeHelpers.decrementAndGet();
                                    }
                                } else if (ownerWaited.compareAndSet(false, true)) {
                                    awaitLatch(helperStarted);
                                    ownerDoneWork.countDown();
                                }
                            }, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, cancelFlagAddr);
                        } finally {
                            ownerDoneWork.countDown();
                            releaseHelper.countDown();
                            try {
                                releaser.join(10_000L);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                        }

                        Assert.assertEquals(0, activeHelpers.get());
                        Assert.assertEquals(1, seen.get(0));
                        Assert.assertEquals(1, seen.get(1));
                        return true;
                    }
                };
                ownerPool.assign(_ -> {
                    if (launched.compareAndSet(false, true)) {
                        final LaunchResult res = ownerRuntime.launch(ownerTask);
                        if (res != LaunchResult.LAUNCHED) {
                            ownerFailure.compareAndSet(null, new AssertionError("owner launch failed: " + res));
                            ownerFinished.countDown();
                        }
                        return true;
                    }
                    return false;
                });
                ownerPool.start(LOG);
                Assert.assertTrue("owner fiber timed out", ownerFinished.await(15, TimeUnit.SECONDS));
                ownerPool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                if (ownerFailure.get() != null) {
                    throw new AssertionError("mounted owner fiber failed", ownerFailure.get());
                }
            } finally {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }, configuration, LOG));
    }

    @Test
    public void testQueryFiberRunnerSaturatedQuiescingAndMidLaunchFailure() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("qf-runner-edge", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (localEngine, compiler, context) -> {
            final QueryParallelFiberDispatcher dispatcher =
                    localEngine.getMessageBus().getQueryParallelFiberDispatcher();
            Assert.assertNotNull(dispatcher);
            final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                // 1. Saturated launch: stops launching after 1st rejection and drains all items on caller
                Unsafe.putLong(cancelFlagAddr, 0L);
                final AtomicInteger launchAttempts = new AtomicInteger();
                final QueryFiberParallelRunner saturatedRunner = new QueryFiberParallelRunner(
                        dispatcher,
                        4,
                        (d, task, ctx) -> {
                            launchAttempts.incrementAndGet();
                            return LaunchResult.SATURATED;
                        }
                );
                final AtomicIntegerArray satSeen = new AtomicIntegerArray(32);
                saturatedRunner.run(32, 4, satSeen::incrementAndGet, null, cancelFlagAddr);
                Assert.assertEquals(1, launchAttempts.get());
                for (int i = 0; i < 32; i++) {
                    Assert.assertEquals(1, satSeen.get(i));
                }

                // 2. Mid-launch exception after task 0 already entered work: sets cancelFlagAddr=1,
                //    waits for task 0 to exit (activeWorkers == 0), then rethrows launch exception.
                Unsafe.putLong(cancelFlagAddr, 0L);
                final CountDownLatch task0Entered = new CountDownLatch(1);
                final AtomicInteger activeWorkers = new AtomicInteger();
                final AtomicBoolean task0SawCancel = new AtomicBoolean();
                final AtomicInteger launchIdx = new AtomicInteger();
                final IllegalStateException launchBoom = new IllegalStateException("mid-launch-boom");

                final QueryFiberParallelRunner midFailRunner = new QueryFiberParallelRunner(
                        dispatcher,
                        4,
                        (d, task, ctx) -> {
                            if (launchIdx.getAndIncrement() == 0) {
                                return d.launchQueryTask(task, ctx);
                            }
                            awaitLatch(task0Entered);
                            throw launchBoom;
                        }
                );
                try {
                    midFailRunner.run(16, 4, idx -> {
                        activeWorkers.incrementAndGet();
                        try {
                            task0Entered.countDown();
                            awaitCancelFlag(cancelFlagAddr);
                            task0SawCancel.set(true);
                        } finally {
                            activeWorkers.decrementAndGet();
                        }
                    }, null, cancelFlagAddr);
                    Assert.fail("expected mid-launch exception");
                } catch (IllegalStateException expected) {
                    Assert.assertSame(launchBoom, expected);
                }
                Assert.assertEquals(0, activeWorkers.get());
                Assert.assertTrue(task0SawCancel.get());
                Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));

                // 3. Quiescing dispatcher falls back cleanly to serial execution without launching
                Unsafe.putLong(cancelFlagAddr, 0L);
                dispatcher.beginQuiesce();
                Assert.assertTrue(dispatcher.isQuiescing());
                final QueryFiberParallelRunner quiesceRunner = new QueryFiberParallelRunner(
                        dispatcher,
                        4,
                        (d, task, ctx) -> {
                            Assert.fail("must not launch helpers while dispatcher is quiescing");
                            return LaunchResult.QUIESCING;
                        }
                );
                Assert.assertEquals(1, quiesceRunner.getMaxWorkers());
                final AtomicIntegerArray quiesceSeen = new AtomicIntegerArray(20);
                quiesceRunner.run(20, 4, quiesceSeen::incrementAndGet, null, cancelFlagAddr);
                for (int i = 0; i < 20; i++) {
                    Assert.assertEquals(1, quiesceSeen.get(i));
                }
            } finally {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }, configuration, LOG));
    }

    @Test
    public void testQueryFiberRunnerZeroWorkerMode() throws Exception {
        assertMemoryLeak(() -> {
            // Default AbstractCairoTest engine has no fiber worker pool (dispatcher == null)
            final QueryFiberParallelRunner runner = new QueryFiberParallelRunner(engine, sqlExecutionContext);
            Assert.assertEquals(1, runner.getMaxWorkers());

            final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                // 0-item no-op
                Unsafe.putLong(cancelFlagAddr, 0L);
                runner.run(0, 4, idx -> Assert.fail("unexpected"), null, cancelFlagAddr);

                // Multi-item serial execution on caller thread
                final Thread caller = Thread.currentThread();
                final AtomicIntegerArray seen = new AtomicIntegerArray(24);
                runner.run(24, 4, idx -> {
                    Assert.assertSame(caller, Thread.currentThread());
                    seen.incrementAndGet(idx);
                }, sqlExecutionContext.getCircuitBreaker(), cancelFlagAddr);
                for (int i = 0; i < 24; i++) {
                    Assert.assertEquals(1, seen.get(i));
                }
                Assert.assertEquals((byte) 0, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));

                // Failure in serial mode sets cancelFlagAddr=1 and rethrows exact exception
                final IllegalStateException serialErr = new IllegalStateException("serial-boom");
                try {
                    runner.run(10, 4, idx -> {
                        if (idx == 3) {
                            throw serialErr;
                        }
                    }, null, cancelFlagAddr);
                    Assert.fail("expected IllegalStateException");
                } catch (IllegalStateException expected) {
                    Assert.assertSame(serialErr, expected);
                }
                Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));

                // Circuit breaker trip in serial mode sets cancelFlagAddr=1 and throws cancellation
                Unsafe.putLong(cancelFlagAddr, 0L);
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                final AtomicInteger visited = new AtomicInteger();
                try {
                    runner.run(10, 4, idx -> {
                        visited.incrementAndGet();
                        if (idx == 2) {
                            breaker.cancel();
                        }
                    }, breaker, cancelFlagAddr);
                    Assert.fail("expected cancellation CairoException");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.isCancellation());
                }
                Assert.assertEquals(3, visited.get());
                Assert.assertEquals((byte) 1, Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr));
            } finally {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testQueryFiberRunnerYieldsBetweenItemsOnlyWhenQueuedWorkExists() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("qf-yield-fair", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (localEngine, compiler, context) -> {
            final FiberRuntime runtime = pool.getFiberRuntime();
            Assert.assertNotNull(runtime);
            final long cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                final CountDownLatch finished = new CountDownLatch(1);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final AtomicBoolean peerRan = new AtomicBoolean();
                final AtomicBoolean peerRanBeforeItem1 = new AtomicBoolean();
                final AtomicIntegerArray soloSeen = new AtomicIntegerArray(8);
                final AtomicIntegerArray contendedSeen = new AtomicIntegerArray(8);

                final FiberTask peerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.compareAndSet(null, th);
                    }

                    @Override
                    protected boolean runStep() {
                        peerRan.set(true);
                        return true;
                    }
                };

                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onDone() {
                        finished.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        failure.compareAndSet(null, th);
                        finished.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterTimerShards(localEngine.getTimerShards());
                        final QueryFiberParallelRunner runner = new QueryFiberParallelRunner(localEngine, context);

                        // 1. Solo execution: no queued work exists, every item runs cleanly once
                        Unsafe.putLong(cancelFlagAddr, 0L);
                        runner.run(8, 1, idx -> {
                            Assert.assertFalse("solo run should observe no queued work", runtime.hasQueuedWork());
                            soloSeen.incrementAndGet(idx);
                        }, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, cancelFlagAddr);

                        // 2. Contended execution on a 1-worker pool: item 0 enqueues a peer task;
                        //    waiter-aware yield between items must let the peer run before item 1 starts.
                        Unsafe.putLong(cancelFlagAddr, 0L);
                        runner.run(8, 1, idx -> {
                            contendedSeen.incrementAndGet(idx);
                            if (idx == 0) {
                                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(peerTask));
                            } else if (idx == 1) {
                                peerRanBeforeItem1.set(peerRan.get());
                            }
                        }, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, cancelFlagAddr);
                        return true;
                    }
                };

                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertTrue("owner fiber timed out", finished.await(15, TimeUnit.SECONDS));
                if (failure.get() != null) {
                    throw new AssertionError("fiber failed", failure.get());
                }
                for (int i = 0; i < 8; i++) {
                    Assert.assertEquals("solo item " + i, 1, soloSeen.get(i));
                    Assert.assertEquals("contended item " + i, 1, contendedSeen.get(i));
                }
                Assert.assertTrue("queued peer fiber must execute on yield before bulk item 1", peerRanBeforeItem1.get());
            } finally {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }, configuration, LOG));
    }

    private static void assertCopyQueueEmpty(MessageBus bus) {
        final long pub = bus.getCopyImportPubSeq().current();
        final long sub = bus.getCopyImportSubSeq().current();
        final long col = bus.getCopyImportColSeq().current();
        Assert.assertEquals("copyImportSubSeq must catch up to pubSeq", pub, sub);
        Assert.assertEquals("copyImportColSeq must catch up to pubSeq", pub, col);
    }

    private static void awaitCancelFlag(long cancelFlagAddr) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) == 0) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for cancelFlagAddr to become 1");
            }
            Thread.onSpinWait();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting for latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for latch", e);
        }
    }
}
