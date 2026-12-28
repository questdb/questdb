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

package io.questdb.test.mp;

import io.questdb.Metrics;
import io.questdb.metrics.FiberMetrics;
import io.questdb.mp.Job;
import io.questdb.mp.Worker;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchController;
import io.questdb.mp.continuation.FiberDispatchRequest;
import io.questdb.mp.continuation.FiberDispatchRoute;
import io.questdb.mp.continuation.FiberDispatchSession;
import io.questdb.mp.continuation.FiberDispatchTicket;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeQuiesceListener;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.FiberWakeSink;
import io.questdb.mp.continuation.FiberWalWaitQueue;
import io.questdb.mp.continuation.FiberWalWaitRegistration;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SourceRegistrationResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.LongList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

public class FiberAffinitySchedulingTest {
    private static final long AWAIT_SECONDS = 10;
    private static final long NAP_THRESHOLD = Long.MAX_VALUE / 2;

    @Test
    public void testCooperativeYieldFollowsStealingWorker() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-cooperative-owner-transfer", 2));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch ownerPublished = new CountDownLatch(1);
            final CountDownLatch releaseOwner = new CountDownLatch(1);
            final CountDownLatch thiefChecked = new CountDownLatch(1);
            final AtomicBoolean isOwnerPending = new AtomicBoolean(true);
            final AtomicBoolean isThiefPending = new AtomicBoolean(true);
            final AtomicInteger doneCount = new AtomicInteger();
            final AtomicInteger runCount = new AtomicInteger();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onDone() {
                    doneCount.incrementAndGet();
                }

                @Override
                protected void onError(Throwable th) {
                    error.compareAndSet(null, th);
                }

                @Override
                protected boolean runStep() {
                    runCount.incrementAndGet();
                    final Fiber fiber = Objects.requireNonNull(Fiber.current());
                    Assert.assertEquals(0, Objects.requireNonNull(Worker.current()).getWorkerId());
                    Assert.assertEquals(0, fiber.getLastMountWorkerIdForTesting());
                    Assert.assertTrue(Fiber.yieldCooperatively());
                    Assert.assertEquals(1, Objects.requireNonNull(Worker.current()).getWorkerId());
                    Assert.assertEquals(1, fiber.getLastMountWorkerIdForTesting());
                    Assert.assertTrue(Fiber.yieldCooperatively());
                    Assert.assertEquals(1, Objects.requireNonNull(Worker.current()).getWorkerId());
                    Assert.assertEquals(1, fiber.getLastMountWorkerIdForTesting());
                    return true;
                }
            };
            pool.assign(0, workerContext -> {
                if (isOwnerPending.compareAndSet(true, false)) {
                    try {
                        final FiberRuntime.OwnerContext owner = Objects.requireNonNull(
                                Objects.requireNonNull(Worker.current()).getFiberOwnerContext()
                        );
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
                        Assert.assertEquals(1, runtime.drainOwned(owner, 1));
                        rethrow(error);
                        Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(0));
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        ownerPublished.countDown();
                    }
                    // Keep the publishing Worker inside its Job so only the peer can resume the
                    // continuation. Both drains retain real Worker identity for local publication.
                    awaitRelease(releaseOwner, error);
                }
                return false;
            });
            pool.assign(1, workerContext -> {
                if (isThiefPending.compareAndSet(true, false)) {
                    try {
                        Assert.assertTrue(ownerPublished.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        rethrow(error);
                        final FiberRuntime.OwnerContext owner = Objects.requireNonNull(
                                Objects.requireNonNull(Worker.current()).getFiberOwnerContext()
                        );
                        Assert.assertEquals(1, runtime.drainOwned(owner, 1));
                        rethrow(error);
                        Assert.assertEquals(0, runtime.getLocalQueueDepthForTesting(0));
                        Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(1));
                        Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                        Assert.assertEquals(0, runtime.getParkedFiberCount());
                        Assert.assertEquals(0, doneCount.get());
                        Assert.assertEquals(1, runtime.drainOwned(owner, 1));
                        rethrow(error);
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        thiefChecked.countDown();
                    }
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(thiefChecked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(error);
                awaitOutstanding(runtime, 0);
                Assert.assertEquals(1, runCount.get());
                Assert.assertEquals(1, doneCount.get());
                Assert.assertEquals(3, runtime.getMountCount());
                Assert.assertEquals(3, runtime.getLocalPublicationCount());
                Assert.assertEquals(1, runtime.getStolenSelectionCount());
                Assert.assertEquals(0, runtime.getGlobalPublicationCount());
                Assert.assertEquals(0, runtime.getQueuedCount());
            } finally {
                releaseOwner.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testExternalPublicationRacesIdleRegistrationStress() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int roundCount = 10_000;
            final Rnd rnd = TestUtils.generateRandom(null);
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-pre-ready-stress", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final AtomicInteger taskRunCount = new AtomicInteger();
            final AtomicReference<Throwable> taskError = new AtomicReference<>();
            pool.start();
            try {
                for (int round = 0; round < roundCount; round++) {
                    awaitReadyCount(pool, 1);
                    final int currentRound = round;
                    final CountDownLatch triggerStarted = new CountDownLatch(1);
                    final CountDownLatch victimRan = new CountDownLatch(1);
                    final AtomicBoolean isTriggerReleased = new AtomicBoolean();
                    final AtomicBoolean isVictimExecuted = new AtomicBoolean();
                    try {
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                            @Override
                            protected boolean runStep() {
                                taskRunCount.incrementAndGet();
                                triggerStarted.countDown();
                                while (!isTriggerReleased.get()) {
                                    Os.pause();
                                }
                                return true;
                            }
                        }));
                        if (!triggerStarted.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            Assert.fail("trigger did not run [round=" + currentRound + ']');
                        }

                        final int pauseCount = rnd.nextInt(1_024);
                        isTriggerReleased.set(true);
                        for (int i = 0; i < pauseCount; i++) {
                            Os.pause();
                        }
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                            @Override
                            protected boolean runStep() {
                                if (!isVictimExecuted.compareAndSet(false, true)) {
                                    taskError.compareAndSet(
                                            null,
                                            new AssertionError("victim ran more than once [round=" + currentRound + ']')
                                    );
                                }
                                taskRunCount.incrementAndGet();
                                victimRan.countDown();
                                return true;
                            }
                        }));
                        if (!victimRan.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            Assert.fail("victim made no progress [round=" + currentRound
                                    + ", pauses=" + pauseCount
                                    + ", ready=" + pool.getReadyWorkerCountForTesting()
                                    + ", queued=" + runtime.getQueuedCount() + ']');
                        }
                        rethrow(taskError);
                        Assert.assertTrue(isVictimExecuted.get());
                    } finally {
                        isTriggerReleased.set(true);
                    }
                }
                awaitOutstanding(runtime, 0);
                Assert.assertEquals(2 * roundCount, taskRunCount.get());
                Assert.assertEquals(0, runtime.getQueuedCount());
                Assert.assertEquals(0, runtime.getMountedCount());
            } finally {
                pool.halt();
            }
            rethrow(taskError);
        });
    }

    @Test
    public void testExternalPublicationWakesLongParkedWorkerAfterEmptyDrainFastPath() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-external-wake", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch ran = new CountDownLatch(1);
            final AtomicInteger mountedWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            pool.start();
            try {
                // The Worker has observed an empty OPEN runtime through drainOwned(), set its
                // ready bit, found no work in its last check and blocked in its 60-second park.
                // The ready bit alone is not enough: the Worker sets it before that check, so a
                // publication landing in between is found by the Worker itself and no wake is
                // claimed. Publishing now must claim the bit and unpark the Worker; otherwise
                // the task waits for the 60-second timeout.
                awaitWorkerParked(pool, 0);
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                final long start = System.nanoTime();
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        mountedWorkerId.set(Worker.current().getWorkerId());
                        ran.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(ran.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                Assert.assertTrue(
                        "external publication waited for the configured 60-second park timeout",
                        System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5)
                );
                Assert.assertEquals(0, mountedWorkerId.get());
                awaitOutstanding(runtime, 0);
                Assert.assertEquals(1, runtime.getWakeClaimCount());
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testExternalPublicationWakesOverflowSizedPark() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration(
                    "fiber-overflow-park-wake",
                    1,
                    64,
                    false,
                    Long.MAX_VALUE
            ));
            final CountDownLatch ran = new CountDownLatch(1);
            pool.start();
            try {
                // If millisecond-to-nanosecond conversion wraps, the Worker never registers as
                // park-ready and this assertion fails instead of accepting a hot idle loop.
                awaitReadyCount(pool, 1);
                Assert.assertEquals(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        ran.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(ran.await(AWAIT_SECONDS, TimeUnit.SECONDS));
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testNapAdviceDoesNotPutWorkerWithoutNapPhaseToSleep() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final NapAdvisingSession session = new NapAdvisingSession();
            // The sleep phase starts where the nap phase would, so this Worker never naps, and its idle spin reaches neither.
            final WorkerPool pool = new WorkerPool(napAdviceConfiguration(runtime -> session, 1, NAP_THRESHOLD));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final DispatchYieldTask task = new DispatchYieldTask();
            final CountDownLatch spins = new CountDownLatch(10);
            pool.assign(0, workerContext -> {
                if (session.isHolding()) {
                    spins.countDown();
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertTrue("the Worker went to sleep", spins.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                Assert.assertTrue(session.grantHeld());
                awaitOutstanding(runtime, 0);
                Assert.assertTrue(task.isResumed);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testNapAdviceEndsWhenLaterFiberRuns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final NapAdvisingSession session = new NapAdvisingSession();
            final FiberRuntime runtime = new FiberRuntime(4, 4, 64, 0, controller -> session, FiberWakeSink.NO_OP);
            final SuspensionScope.CarrierScope carrier = SuspensionScope.scope();
            SuspensionScope.takeCarrierNapAdvice(carrier);
            final DispatchYieldTask held = new DispatchYieldTask();
            final OneShotTask later = new OneShotTask();
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(held));
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(later));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(session.isHolding());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(later.isDone());
                Assert.assertTrue(session.isHolding());
                Assert.assertFalse(SuspensionScope.takeCarrierNapAdvice(carrier));

                Assert.assertTrue(session.grantHeld());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(held.isResumed);
            } finally {
                closeDetached(runtime);
            }
        });
    }

    @Test
    public void testNapAdviceEndsWhenLaterJobFindsWork() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicBoolean isAdvised = new AtomicBoolean();
            // A Worker that takes the advice naps once, then sleeps for a minute.
            final WorkerPool pool = new WorkerPool(napAdviceConfiguration(runtime -> new NapAdvisingSession(), 1, NAP_THRESHOLD + 1));
            final CountDownLatch spins = new CountDownLatch(10);
            pool.assign(0, workerContext -> adviseNapOnce(isAdvised));
            pool.assign(0, new Job() {
                private boolean isWorkFound;

                @Override
                public boolean run(WorkerContext workerContext) {
                    if (isWorkFound) {
                        spins.countDown();
                        return false;
                    }
                    isWorkFound = isAdvised.get();
                    return isWorkFound;
                }
            });
            pool.start();
            try {
                Assert.assertTrue("the Worker went to sleep", spins.await(AWAIT_SECONDS, TimeUnit.SECONDS));
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testNapAdviceFromFiberMountedBeforeNapParksWorker() throws Exception {
        assertNapAdviceFromFiberMountedBeforeParkParksWorker(false);
    }

    @Test
    public void testNapAdviceFromFiberMountedBeforeSleepParksWorker() throws Exception {
        assertNapAdviceFromFiberMountedBeforeParkParksWorker(true);
    }

    @Test
    public void testNapAdviceOutlivesLaterJobsWithoutWork() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicBoolean isAdvised = new AtomicBoolean();
            // This pool's idle spin never reaches its nap or sleep phase, so only the advice can park the Worker.
            final WorkerPool pool = new WorkerPool(napAdviceConfiguration(runtime -> new NapAdvisingSession(), 1, NAP_THRESHOLD + 1));
            pool.assign(0, workerContext -> adviseNapOnce(isAdvised));
            pool.assign(0, workerContext -> false);
            pool.start();
            try {
                awaitWorkerParked(pool, 0);
                Assert.assertTrue(isAdvised.get());
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testNapAdviceParksWorkerUntilGrantWakesIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final NapAdvisingSession session = new NapAdvisingSession();
            // This pool's idle spin never reaches its nap or sleep phase, so only the advice can park the Worker.
            final WorkerPool pool = new WorkerPool(napAdviceConfiguration(runtime -> session, 1, Long.MAX_VALUE));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final DispatchYieldTask task = new DispatchYieldTask();
            pool.start();
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
                awaitWorkerParked(pool, 0);
                Assert.assertFalse(task.isResumed);
                Assert.assertTrue(session.grantHeld());
                awaitOutstanding(runtime, 0);
                Assert.assertTrue(task.isResumed);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testParkInterruptIsPreservedWithoutBusySpin() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-park-interrupt", 1));
            final CountDownLatch interruptObserved = new CountDownLatch(1);
            final AtomicInteger jobRunCount = new AtomicInteger();
            final AtomicReference<Thread> workerThread = new AtomicReference<>();
            pool.assign(workerContext -> {
                workerThread.compareAndSet(null, Thread.currentThread());
                jobRunCount.incrementAndGet();
                if (Thread.currentThread().isInterrupted()) {
                    interruptObserved.countDown();
                }
                return false;
            });
            pool.start();
            try {
                awaitReadyCount(pool, 1);
                Objects.requireNonNull(workerThread.get()).interrupt();
                Assert.assertTrue(interruptObserved.await(AWAIT_SECONDS, TimeUnit.SECONDS));

                // The helper restores the status for user code, then consumes/remembers it on the
                // next timed park. Leaving it set must not turn the idle Worker into a hot loop.
                // An interrupt and a stale LockSupport permit may each cause one immediate return,
                // so let those bounded returns settle before sampling the steady idle state.
                Thread.sleep(20L);
                awaitReadyCount(pool, 1);
                final int countAfterRepark = jobRunCount.get();
                Thread.sleep(50L);
                final int extraRuns = jobRunCount.get() - countAfterRepark;
                Assert.assertTrue("interrupted idle Worker remained hot [extraRuns=" + extraRuns + ']', extraRuns <= 2);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testExternalResumePrefersLastMountWorkerAndReservationResetsHint() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-last-mounter-wake", 2));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final CountDownLatch directLaunchReturned = new CountDownLatch(1);
            final CountDownLatch releaseWorkerZero = new CountDownLatch(1);
            final CountDownLatch releaseWorkerOne = new CountDownLatch(1);
            final CountDownLatch resumed = new CountDownLatch(1);
            final CountDownLatch workerZeroBlocked = new CountDownLatch(1);
            final CountDownLatch workerOneBlocked = new CountDownLatch(1);
            final AtomicBoolean isDirectLaunchPending = new AtomicBoolean(true);
            final AtomicBoolean isWorkerZeroBlockArmed = new AtomicBoolean();
            final AtomicBoolean isWorkerOneBlockArmed = new AtomicBoolean();
            final AtomicInteger firstMountWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            final AtomicInteger resumedMountWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            final AtomicReference<Fiber> mountedFiber = new AtomicReference<>();
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            // Runs on a carrier, where the runtime swallows Throwable.
            final FiberTask task = new FiberTask() {
                @Override
                protected boolean runStep() {
                    final Fiber fiber = Objects.requireNonNull(Fiber.current());
                    mountedFiber.set(fiber);
                    firstMountWorkerId.set(Worker.current().getWorkerId());
                    final int lastMountWorkerId = fiber.getLastMountWorkerIdForTesting();
                    if (lastMountWorkerId != firstMountWorkerId.get()) {
                        recordFailure(jobError, "last mounter was not recorded before continuation code [expected="
                                + firstMountWorkerId.get() + ", actual=" + lastMountWorkerId + ']');
                        resumed.countDown();
                        return true;
                    }
                    final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
                    final long token = fiber.beginWaitBuild(1);
                    final FiberWalWaitRegistration registration = coordinator.acquireWal(token, 1);
                    try {
                        final SourceRegistrationResult registrationResult = registration.register(waitQueue);
                        if (registrationResult != SourceRegistrationResult.ACCEPTED) {
                            recordFailure(jobError, "WAL wait registration was rejected [result="
                                    + registrationResult + ']');
                            resumed.countDown();
                            return true;
                        }
                        final int reason = fiber.suspendWait(token);
                        if (reason != FiberWaitCoordinator.REASON_WAL) {
                            recordFailure(jobError, "unexpected wait resume reason [reason=" + reason + ']');
                            resumed.countDown();
                            return true;
                        }
                        resumedMountWorkerId.set(Worker.current().getWorkerId());
                        resumed.countDown();
                        return true;
                    } finally {
                        registration.cancel();
                        coordinator.abort(token);
                        coordinator.consume(token);
                    }
                }
            };
            pool.assign(0, workerContext -> {
                if (isDirectLaunchPending.compareAndSet(true, false)) {
                    final Fiber fiber = runtime.tryReserveFiber();
                    if (fiber == null) {
                        jobError.compareAndSet(null, new AssertionError("could not reserve direct Fiber"));
                    } else {
                        try {
                            Assert.assertEquals(
                                    LaunchResult.LAUNCHED,
                                    runtime.launchReservedDirect(
                                            fiber,
                                            fiber.getReservationEpoch(),
                                            task,
                                            task.getIncarnation()
                                    )
                            );
                        } catch (Throwable th) {
                            jobError.compareAndSet(null, th);
                        }
                    }
                    directLaunchReturned.countDown();
                }
                if (isWorkerZeroBlockArmed.compareAndSet(true, false)) {
                    workerZeroBlocked.countDown();
                    awaitRelease(releaseWorkerZero, jobError);
                }
                return false;
            });
            pool.assign(1, workerContext -> {
                if (isWorkerOneBlockArmed.compareAndSet(true, false)) {
                    workerOneBlocked.countDown();
                    awaitRelease(releaseWorkerOne, jobError);
                }
                return false;
            });
            pool.start();
            Fiber recycled = null;
            boolean isWorkerZeroReadyRegisteredByTest = false;
            boolean isWorkerOneReadyRegisteredByTest = false;
            try {
                Assert.assertTrue(directLaunchReturned.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                awaitWaitQueueSize(waitQueue, 1);
                isWorkerZeroBlockArmed.set(true);
                isWorkerOneBlockArmed.set(true);
                final long blockDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
                while ((workerZeroBlocked.getCount() != 0 || workerOneBlocked.getCount() != 0)
                        && System.nanoTime() < blockDeadline) {
                    pool.wakeAllForTesting();
                    Os.pause();
                }
                Assert.assertEquals("Worker 0 did not reach the test-owned block", 0L, workerZeroBlocked.getCount());
                Assert.assertEquals("Worker 1 did not reach the test-owned block", 0L, workerOneBlocked.getCount());
                rethrow(jobError);
                Assert.assertTrue(pool.registerReadyWorkerForTesting(0));
                isWorkerZeroReadyRegisteredByTest = true;
                Assert.assertTrue(pool.registerReadyWorkerForTesting(1));
                isWorkerOneReadyRegisteredByTest = true;
                Assert.assertEquals(0, firstMountWorkerId.get());
                // Cursor points at the peer: a preference-blind claim would take Worker one.
                pool.setWakeCursorForTesting(1);

                waitQueue.fire(1, false);
                Assert.assertFalse(
                        "last mounter was not claimed",
                        pool.isWorkerReadyForTesting(0)
                );
                Assert.assertTrue(
                        "generic peer was claimed instead of the last mounter",
                        pool.isWorkerReadyForTesting(1)
                );
                pool.unregisterReadyWorkerForTesting(0);
                isWorkerZeroReadyRegisteredByTest = false;
                pool.unregisterReadyWorkerForTesting(1);
                isWorkerOneReadyRegisteredByTest = false;
                releaseWorkerZero.countDown();
                Assert.assertTrue(resumed.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(0, resumedMountWorkerId.get());
                awaitOutstanding(runtime, 0);
                Assert.assertEquals(1, runtime.getWakeClaimCount());

                recycled = runtime.tryReserveFiber();
                Assert.assertSame(mountedFiber.get(), recycled);
                Assert.assertEquals(FiberRuntime.NO_WORKER, recycled.getLastMountWorkerIdForTesting());
            } finally {
                if (isWorkerZeroReadyRegisteredByTest) {
                    pool.unregisterReadyWorkerForTesting(0);
                }
                if (isWorkerOneReadyRegisteredByTest) {
                    pool.unregisterReadyWorkerForTesting(1);
                }
                releaseWorkerZero.countDown();
                releaseWorkerOne.countDown();
                if (recycled != null) {
                    runtime.releaseReservedFiber(recycled, recycled.getReservationEpoch());
                }
                pool.halt();
            }
        });
    }

    @Test
    public void testPostCommitWakeFailureDoesNotRollBackPublication() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicInteger wakeAttempts = new AtomicInteger();
            final FiberRuntime runtime = new FiberRuntime(1, 1, 1, 0, new FiberWakeSink() {
                @Override
                public void wakeAll() {
                    throw new IllegalStateException("injected wake-all failure");
                }

                @Override
                public boolean wakeOne(int preferredWorkerId) {
                    wakeAttempts.incrementAndGet();
                    throw new IllegalStateException("injected wake failure");
                }
            });
            final AtomicBoolean hasRun = new AtomicBoolean();
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        hasRun.set(true);
                        return true;
                    }
                }));
                Assert.assertEquals(1, wakeAttempts.get());
                Assert.assertEquals(1, runtime.getQueuedCount());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(hasRun.get());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                closeDetached(runtime);
            }
        });
    }

    @Test
    public void testUnboundedHaltDrainsOwnerLocalQueueWithDetachedContext() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-detached-halt", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch localCommitted = new CountDownLatch(1);
            final CountDownLatch releaseOwnerJob = new CountDownLatch(1);
            final CountDownLatch detachedTaskAbandoned = new CountDownLatch(1);
            final AtomicBoolean isLaunchPending = new AtomicBoolean(true);
            final AtomicReference<Fiber> queuedFiber = new AtomicReference<>();
            final AtomicReference<Throwable> haltFailure = new AtomicReference<>();
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            pool.assign(workerContext -> {
                if (isLaunchPending.compareAndSet(true, false)) {
                    final Fiber fiber = runtime.tryReserveFiber();
                    if (fiber == null) {
                        recordFailure(jobError, "could not reserve a Fiber for the owner-local queue");
                        localCommitted.countDown();
                        detachedTaskAbandoned.countDown();
                        return false;
                    }
                    queuedFiber.set(fiber);
                    final FiberTask task = new FiberTask() {
                        @Override
                        protected void onAbandoned() {
                            final Worker carrier = Worker.current();
                            if (carrier != null) {
                                recordFailure(jobError, "abandoned callback ran on a Worker carrier [workerId="
                                        + carrier.getWorkerId() + ']');
                            }
                            detachedTaskAbandoned.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            recordFailure(jobError, "quiescing Fiber should have been abandoned");
                            return true;
                        }
                    };
                    final LaunchResult launchResult = runtime.launchReserved(
                            fiber,
                            fiber.getReservationEpoch(),
                            task,
                            task.getIncarnation()
                    );
                    if (launchResult != LaunchResult.LAUNCHED) {
                        recordFailure(jobError, "reserved launch was rejected [result=" + launchResult + ']');
                        detachedTaskAbandoned.countDown();
                    }
                    localCommitted.countDown();
                    try {
                        Assert.assertTrue(releaseOwnerJob.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    } catch (Throwable th) {
                        if (th instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }
                        jobError.compareAndSet(null, th);
                    }
                }
                return false;
            });
            pool.start();
            final Thread halter = new Thread(() -> {
                try {
                    pool.halt();
                } catch (Throwable th) {
                    haltFailure.compareAndSet(null, th);
                }
            }, "fiber-detached-halter");
            try {
                Assert.assertTrue(localCommitted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(0));
                halter.start();
                Assert.assertTrue(detachedTaskAbandoned.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(
                        FiberRuntime.NO_WORKER,
                        queuedFiber.get().getLastMountWorkerIdForTesting()
                );
            } finally {
                releaseOwnerJob.countDown();
                if (halter.getState() != Thread.State.NEW) {
                    halter.join(TimeUnit.SECONDS.toMillis(AWAIT_SECONDS));
                    Assert.assertFalse("halter did not stop", halter.isAlive());
                } else {
                    pool.halt();
                }
            }
            rethrow(jobError);
            rethrow(haltFailure);
            Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
        });
    }

    @Test
    public void testSingleSameRuntimePublicationDoesNotClaimReadyPeer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-same-runtime-no-wake", 2));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch peerBlocked = new CountDownLatch(1);
            final CountDownLatch publicationCommitted = new CountDownLatch(1);
            final CountDownLatch releasePeer = new CountDownLatch(1);
            final CountDownLatch releasePublisher = new CountDownLatch(1);
            final CountDownLatch taskRan = new CountDownLatch(1);
            final AtomicBoolean isLaunched = new AtomicBoolean();
            final AtomicBoolean isPeerBlocked = new AtomicBoolean();
            final AtomicBoolean isSyntheticReadyRegistered = new AtomicBoolean();
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            pool.assign(0, workerContext -> {
                if (isLaunched.compareAndSet(false, true)) {
                    try {
                        Assert.assertTrue(peerBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        // Keep Worker 1 out of the final pre-park steal scan while exposing a
                        // claimable ready bit. An accidental wake must consume this bit.
                        Assert.assertTrue(pool.registerReadyWorkerForTesting(1));
                        isSyntheticReadyRegistered.set(true);
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                            @Override
                            protected boolean runStep() {
                                taskRan.countDown();
                                return true;
                            }
                        }));
                        publicationCommitted.countDown();
                        if (!releasePublisher.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to release publishing Worker");
                        }
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                        publicationCommitted.countDown();
                    }
                }
                return false;
            });
            pool.assign(1, workerContext -> {
                if (isPeerBlocked.compareAndSet(false, true)) {
                    peerBlocked.countDown();
                    try {
                        Assert.assertTrue(releasePeer.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    }
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(publicationCommitted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(1, runtime.getLocalPublicationCount());
                Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(0));
                Assert.assertEquals(1, runtime.getQueuedCount());
                Assert.assertEquals(0, runtime.getWakeClaimCount());
                Assert.assertTrue("same-runtime publication claimed the ready peer",
                        pool.isWorkerReadyForTesting(1));
                Assert.assertEquals(1, taskRan.getCount());

                pool.unregisterReadyWorkerForTesting(1);
                isSyntheticReadyRegistered.set(false);
                Assert.assertEquals(0, pool.getReadyWorkerCountForTesting());
                Assert.assertFalse(pool.isWorkerReadyForTesting(1));
                releasePeer.countDown();
                Assert.assertTrue(taskRan.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                awaitOutstanding(runtime, 0);
            } finally {
                if (isSyntheticReadyRegistered.getAndSet(false)) {
                    pool.unregisterReadyWorkerForTesting(1);
                }
                releasePublisher.countDown();
                releasePeer.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testSchedOwnerFiberControlSubmissionWakesReadyPeer() throws Exception {
        // a control task goes to the global queue behind older injected work, and its owner keeps running the Fiber
        assertOwnerFiberPublicationWakesReadyPeer(true);
    }

    @Test
    public void testSchedOwnerFiberLaunchWakesReadyPeer() throws Exception {
        // a single local task waits behind the Fiber that launched it, which keeps its owner's carrier
        assertOwnerFiberPublicationWakesReadyPeer(false);
    }

    @Test
    public void testSchedOwnerLocalBacklogWakesOneReadyPeerPerQueuedTask() throws Exception {
        // the owner keeps its first local task and wakes a ready peer for each task queued behind it, while peers last
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-same-runtime-backlog-wake", 3));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final int taskCount = 4;
            final CountDownLatch peersBlocked = new CountDownLatch(2);
            final CountDownLatch publicationCommitted = new CountDownLatch(1);
            final CountDownLatch releasePeers = new CountDownLatch(1);
            final CountDownLatch releasePublisher = new CountDownLatch(1);
            final CountDownLatch tasksRan = new CountDownLatch(taskCount);
            final AtomicBoolean isLaunched = new AtomicBoolean();
            final AtomicBoolean isSyntheticReadyRegistered = new AtomicBoolean();
            // the wake claims after the first task, after the second and after the last
            final LongList claims = new LongList();
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            pool.assign(0, workerContext -> {
                if (isLaunched.compareAndSet(false, true)) {
                    try {
                        Assert.assertTrue(peersBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        // the peers stay out of the steal scans while each exposes a claimable ready bit
                        Assert.assertTrue(pool.registerReadyWorkerForTesting(1));
                        Assert.assertTrue(pool.registerReadyWorkerForTesting(2));
                        isSyntheticReadyRegistered.set(true);
                        for (int i = 0; i < taskCount; i++) {
                            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                                @Override
                                protected boolean runStep() {
                                    tasksRan.countDown();
                                    return true;
                                }
                            }));
                            if (i < 2) {
                                claims.add(runtime.getWakeClaimCount());
                            }
                        }
                        claims.add(runtime.getWakeClaimCount());
                        publicationCommitted.countDown();
                        if (!releasePublisher.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to release publishing Worker");
                        }
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                        publicationCommitted.countDown();
                    }
                }
                return false;
            });
            for (int workerId = 1; workerId < 3; workerId++) {
                final AtomicBoolean isPeerBlocked = new AtomicBoolean();
                pool.assign(workerId, workerContext -> {
                    if (isPeerBlocked.compareAndSet(false, true)) {
                        peersBlocked.countDown();
                        try {
                            Assert.assertTrue(releasePeers.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        } catch (Throwable th) {
                            jobError.compareAndSet(null, th);
                        }
                    }
                    return false;
                });
            }
            pool.start();
            try {
                Assert.assertTrue(publicationCommitted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(taskCount, runtime.getLocalPublicationCount());
                Assert.assertEquals(0, runtime.getLocalFallbackPublicationCount());
                Assert.assertEquals(taskCount, runtime.getLocalQueueDepthForTesting(0));
                // the first task claims no peer, the second and third each claim one, the fourth finds none left
                Assert.assertEquals("[0,1,2]", claims.toString());
                Assert.assertEquals(0, pool.getReadyWorkerCountForTesting());
                isSyntheticReadyRegistered.set(false);
                Assert.assertEquals(taskCount, tasksRan.getCount());
                releasePeers.countDown();
                releasePublisher.countDown();
                Assert.assertTrue(tasksRan.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                awaitOutstanding(runtime, 0);
            } finally {
                if (isSyntheticReadyRegistered.getAndSet(false)) {
                    pool.unregisterReadyWorkerForTesting(1);
                    pool.unregisterReadyWorkerForTesting(2);
                }
                releasePublisher.countDown();
                releasePeers.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testSameRuntimeOverflowWakesParkedPeer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-same-runtime-overflow-wake", 8));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final int taskCount = runtime.getLocalQueueCapacityForTesting(0) + 1;
            final CountDownLatch allTasksRan = new CountDownLatch(taskCount);
            final CountDownLatch peersBlocked = new CountDownLatch(pool.getWorkerCount() - 1);
            final CountDownLatch publicationCommitted = new CountDownLatch(1);
            final CountDownLatch releasePeers = new CountDownLatch(1);
            final CountDownLatch releasePublisher = new CountDownLatch(1);
            final AtomicBoolean isLaunched = new AtomicBoolean();
            final AtomicBoolean isSyntheticReadyRegistered = new AtomicBoolean();
            final AtomicInteger firstMountedWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            pool.assign(0, workerContext -> {
                if (isLaunched.compareAndSet(false, true)) {
                    try {
                        // A local backlog wakes a ready peer too, so the peers stay out of the steal scans and expose no
                        // ready bit until the overflowing publication: its wake must claim the bit exposed for it.
                        Assert.assertTrue(peersBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        for (int i = 0; i < taskCount; i++) {
                            if (i == taskCount - 1) {
                                Assert.assertTrue(pool.registerReadyWorkerForTesting(1));
                                isSyntheticReadyRegistered.set(true);
                            }
                            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                                @Override
                                protected boolean runStep() {
                                    firstMountedWorkerId.compareAndSet(
                                            FiberRuntime.NO_WORKER,
                                            Worker.current().getWorkerId()
                                    );
                                    allTasksRan.countDown();
                                    return true;
                                }
                            }));
                        }
                        publicationCommitted.countDown();
                        if (!releasePublisher.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to release publishing Worker");
                        }
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                        publicationCommitted.countDown();
                    }
                }
                return false;
            });
            for (int workerId = 1; workerId < pool.getWorkerCount(); workerId++) {
                final AtomicBoolean isPeerBlocked = new AtomicBoolean();
                pool.assign(workerId, workerContext -> {
                    if (isPeerBlocked.compareAndSet(false, true)) {
                        peersBlocked.countDown();
                        try {
                            Assert.assertTrue(releasePeers.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        } catch (Throwable th) {
                            jobError.compareAndSet(null, th);
                        }
                    }
                    return false;
                });
            }
            pool.start();
            try {
                Assert.assertTrue(publicationCommitted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(taskCount - 1L, runtime.getLocalPublicationCount());
                Assert.assertEquals(1, runtime.getLocalFallbackPublicationCount());
                Assert.assertEquals(1, runtime.getWakeClaimCount());
                Assert.assertFalse(pool.isWorkerReadyForTesting(1));
                isSyntheticReadyRegistered.set(false);
                releasePeers.countDown();
                Assert.assertTrue(allTasksRan.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                Assert.assertNotEquals(0, firstMountedWorkerId.get());
                awaitOutstanding(runtime, 0);
            } finally {
                if (isSyntheticReadyRegistered.getAndSet(false)) {
                    pool.unregisterReadyWorkerForTesting(1);
                }
                releasePeers.countDown();
                releasePublisher.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testSingleWorkerProcessingResignalStaysOwnerLocalWithoutWake() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-single-worker-resignal", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final FiberMetrics metrics = new FiberMetrics();
            metrics.register("test", runtime);
            final CountDownLatch done = new CountDownLatch(1);
            final AtomicBoolean isLaunched = new AtomicBoolean();
            final AtomicInteger firstMountWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            final AtomicInteger resumedMountWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            final AtomicInteger runCount = new AtomicInteger();
            final AtomicReference<LaunchResult> resignalResult = new AtomicReference<>();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onDone() {
                    done.countDown();
                }

                @Override
                protected void onError(Throwable th) {
                    error.compareAndSet(null, th);
                    done.countDown();
                }

                @Override
                protected void onParked() {
                    resignalResult.set(runtime.launch(this));
                }

                @Override
                protected boolean runStep() {
                    final int workerId = Worker.current().getWorkerId();
                    final Fiber fiber = Objects.requireNonNull(Fiber.current());
                    if (fiber.getLastMountWorkerIdForTesting() != workerId) {
                        error.compareAndSet(
                                null,
                                new AssertionError("last mounter was not recorded before continuation code")
                        );
                    }
                    if (runCount.incrementAndGet() == 1) {
                        firstMountWorkerId.set(workerId);
                        return false;
                    }
                    resumedMountWorkerId.set(workerId);
                    return true;
                }
            };
            pool.assign(0, workerContext -> {
                if (isLaunched.compareAndSet(false, true)) {
                    try {
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                        done.countDown();
                    }
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(done.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(error);
                awaitOutstanding(runtime, 0);
                Assert.assertEquals(2, runCount.get());
                Assert.assertSame(LaunchResult.ALREADY_OWNED, resignalResult.get());
                Assert.assertEquals(0, firstMountWorkerId.get());
                Assert.assertEquals(0, resumedMountWorkerId.get());
                Assert.assertEquals(2, runtime.getLocalPublicationCount());
                Assert.assertEquals(2, runtime.getLocalSelectionCount());
                Assert.assertEquals(0, runtime.getGlobalPublicationCount());
                Assert.assertEquals(0, runtime.getGlobalSelectionCount());
                Assert.assertEquals(0, runtime.getWakeClaimCount());

                try (DirectUtf8Sink sink = new DirectUtf8Sink(2048)) {
                    metrics.scrapeIntoPrometheus(sink);
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_scheduler_publication_total{worker_pool=\"test\",route=\"owner_local\"} 2\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_scheduler_selection_total{worker_pool=\"test\",source=\"owner_local\"} 2\n"
                    );

                    metrics.clear();
                    sink.clear();
                    metrics.scrapeIntoPrometheus(sink);
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_scheduler_publication_total{worker_pool=\"test\",route=\"owner_local\"} 0\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_scheduler_selection_total{worker_pool=\"test\",source=\"owner_local\"} 0\n"
                    );
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testOwnerShutdownCleanupPublicationStaysGlobalWithoutWake() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-owner-cleanup-no-wake", 2));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch peerBlocked = new CountDownLatch(1);
            final CountDownLatch quiesceRequested = new CountDownLatch(1);
            final CountDownLatch releasePeer = new CountDownLatch(1);
            final AtomicBoolean isListenerQuiesced = new AtomicBoolean();
            final AtomicBoolean isPeerBlocked = new AtomicBoolean();
            final AtomicBoolean isQuiesceRequested = new AtomicBoolean();
            final AtomicBoolean isSyntheticReadyRegistered = new AtomicBoolean();
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            // A retained Fiber is the cleanup work: the pool quiesce retires it through
            // prepareShutdown() on whichever thread advances the quiesce.
            final Fiber retained = runtime.tryReserveFiber();
            Assert.assertNotNull(retained);
            runtime.releaseReservedFiber(retained, retained.getReservationEpoch());
            Assert.assertEquals(1, runtime.getRetainedFiberCount());
            runtime.registerQuiesceListener(new FiberRuntimeQuiesceListener() {
                @Override
                public void beginQuiesce() {
                }

                @Override
                public boolean isQuiesced() {
                    return isListenerQuiesced.get();
                }

                @Override
                public void progressQuiesce() {
                }
            });
            pool.assign(0, workerContext -> {
                if (isQuiesceRequested.compareAndSet(false, true)) {
                    try {
                        Assert.assertTrue(peerBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        // beginQuiesce() claims every ready bit, so the claimable peer bit is
                        // registered after it. The listener holds the pool quiesce back until
                        // then; Worker 0's next drainOwned() advances it and publishes the
                        // retirement from the owner thread.
                        runtime.beginQuiesce();
                        Assert.assertTrue(pool.registerReadyWorkerForTesting(1));
                        isSyntheticReadyRegistered.set(true);
                        isListenerQuiesced.set(true);
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    } finally {
                        quiesceRequested.countDown();
                    }
                }
                return false;
            });
            pool.assign(1, workerContext -> {
                if (isPeerBlocked.compareAndSet(false, true)) {
                    peerBlocked.countDown();
                    try {
                        Assert.assertTrue(releasePeer.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    }
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(quiesceRequested.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                // Only Worker 0 may drive closure: a tryClose() from this thread could win the
                // quiesce pass and publish the cleanup as an external publication instead.
                awaitState(runtime, FiberRuntimeState.CLOSED);
                rethrow(jobError);
                Assert.assertEquals(1, runtime.getGlobalPublicationCount());
                Assert.assertEquals(0, runtime.getLocalPublicationCount());
                Assert.assertEquals(0, runtime.getLocalFallbackPublicationCount());
                Assert.assertEquals(1, runtime.getGlobalSelectionCount());
                Assert.assertEquals(0, runtime.getWakeClaimCount());
                Assert.assertTrue("owner cleanup publication claimed the ready peer",
                        pool.isWorkerReadyForTesting(1));
            } finally {
                if (isSyntheticReadyRegistered.getAndSet(false)) {
                    pool.unregisterReadyWorkerForTesting(1);
                }
                releasePeer.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testPeriodicGlobalProbeServicesExternalPublicationUnderContinuousLocalLoad() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Assert.assertTrue(
                    "global probe interval exceeds its supported maximum [interval="
                            + FiberRuntime.getGlobalProbeIntervalForTesting() + ']',
                    FiberRuntime.getGlobalProbeIntervalForTesting() <= 61
            );
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-global-probe", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch externalRan = new CountDownLatch(1);
            final CountDownLatch localDone = new CountDownLatch(1);
            final AtomicBoolean isLocalLaunchPending = new AtomicBoolean(true);
            final AtomicBoolean isLocalStopped = new AtomicBoolean();
            final AtomicInteger localMountsAfterExternalPublication = new AtomicInteger();
            final AtomicInteger localMountCount = new AtomicInteger();
            final AtomicLong externalObservedAt = new AtomicLong(-1);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final FiberTask localTask = new FiberTask() {
                @Override
                protected void onDone() {
                    localDone.countDown();
                }

                @Override
                protected void onError(Throwable th) {
                    error.compareAndSet(null, th);
                    localDone.countDown();
                }

                @Override
                protected void onParked() {
                    runtime.launch(this);
                }

                @Override
                protected boolean runStep() {
                    localMountCount.incrementAndGet();
                    if (runtime.getGlobalPublicationCount() != 0) {
                        localMountsAfterExternalPublication.incrementAndGet();
                    }
                    return isLocalStopped.get();
                }
            };
            pool.assign(0, workerContext -> {
                if (isLocalLaunchPending.compareAndSet(true, false)) {
                    try {
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(localTask));
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                        localDone.countDown();
                    }
                }
                return false;
            });
            pool.start();
            try {
                awaitAtLeast(localMountCount, FiberRuntime.getGlobalProbeIntervalForTesting() * 2);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        externalObservedAt.set(localMountsAfterExternalPublication.get());
                        externalRan.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(externalRan.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                Assert.assertTrue(
                        "periodic global probe exceeded its selection bound [localMounts="
                                + externalObservedAt.get() + ']',
                        externalObservedAt.get() <= 62L
                );
                Assert.assertEquals(1, runtime.getGlobalPublicationCount());
                Assert.assertEquals(1, runtime.getGlobalSelectionCount());
            } finally {
                isLocalStopped.set(true);
                Assert.assertTrue(localDone.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                pool.halt();
            }
            rethrow(error);
        });
    }

    @Test
    public void testLongRunsShareTheWorkerBetweenGlobalAndLocalQueue() throws Exception {
        // Each run lasts as long as the global probe allows local runs to add up to: one local run makes the probe due, and
        // no run of an injected Fiber does. So the Worker takes turns between the two queues while both hold work.
        TestUtils.assertMemoryLeak(() -> {
            final int injectedCount = 5;
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-long-runs", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final StringBuffer order = new StringBuffer();
            final CountDownLatch done = new CountDownLatch(injectedCount + 1);
            final CountDownLatch localStarted = new CountDownLatch(1);
            final CountDownLatch injected = new CountDownLatch(1);
            final AtomicBoolean isLaunchPending = new AtomicBoolean(true);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final FiberTask localTask = new FiberTask() {
                private int runs;

                @Override
                protected void onDone() {
                    done.countDown();
                }

                @Override
                protected void onError(Throwable th) {
                    error.compareAndSet(null, th);
                    done.countDown();
                }

                @Override
                protected void onParked() {
                    runtime.launch(this);
                }

                @Override
                protected boolean runStep() {
                    if (runs++ == 0) {
                        // the first run keeps the Worker until the global queue holds every injected Fiber
                        localStarted.countDown();
                        await(injected);
                    } else {
                        order.append('L');
                    }
                    runForOneProbe();
                    return runs > injectedCount + 1;
                }
            };
            pool.assign(0, workerContext -> {
                if (isLaunchPending.compareAndSet(true, false)) {
                    runtime.launch(localTask);
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(localStarted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                for (int i = 0; i < injectedCount; i++) {
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            done.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            order.append('G');
                            runForOneProbe();
                            return true;
                        }
                    }));
                }
                injected.countDown();
                Assert.assertTrue(done.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(error);
                Assert.assertEquals("GL".repeat(injectedCount) + 'L', order.toString());
                Assert.assertEquals(injectedCount, runtime.getGlobalSelectionCount());
            } finally {
                injected.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testGlobalProbeTurnBudgetSkipsNoOpGlobalTasksUnderLocalLoad() throws Exception {
        // Dead or no-op global tasks consume virtually zero CPU time and must not forfeit the
        // global queue's 1 ms turn budget to the local queue; once a global task uses the budget,
        // the worker hands control back to the local queue. Retry up to 4 rounds so a single OS
        // scheduling pause >= 1 ms during the no-op batch cannot flake CI.
        TestUtils.assertMemoryLeak(() -> {
            final int noOpGlobalCount = 4;
            final String expected = "ggggGL";
            String lastObserved = "";
            for (int attempt = 0; attempt < 4; attempt++) {
                final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-global-turn-budget-" + attempt, 1));
                final FiberRuntime runtime = pool.getFiberRuntime();
                final StringBuffer order = new StringBuffer();
                final CountDownLatch done = new CountDownLatch(noOpGlobalCount + 2);
                final CountDownLatch localStarted = new CountDownLatch(1);
                final CountDownLatch injected = new CountDownLatch(1);
                final AtomicBoolean isLaunchPending = new AtomicBoolean(true);
                final AtomicReference<Throwable> error = new AtomicReference<>();
                final FiberTask localTask = new FiberTask() {
                    private int runs;

                    @Override
                    protected void onDone() {
                        done.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        error.compareAndSet(null, th);
                        done.countDown();
                    }

                    @Override
                    protected void onParked() {
                        runtime.launch(this);
                    }

                    @Override
                    protected boolean runStep() {
                        if (runs++ == 0) {
                            localStarted.countDown();
                            await(injected);
                        } else {
                            order.append('L');
                        }
                        runForOneProbe();
                        return runs >= 2;
                    }
                };
                pool.assign(0, workerContext -> {
                    if (isLaunchPending.compareAndSet(true, false)) {
                        runtime.launch(localTask);
                    }
                    return false;
                });
                pool.start();
                try {
                    Assert.assertTrue(localStarted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    for (int i = 0; i < noOpGlobalCount; i++) {
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                            @Override
                            protected void onDone() {
                                done.countDown();
                            }

                            @Override
                            protected boolean runStep() {
                                order.append('g');
                                return true;
                            }
                        }));
                    }
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            done.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            order.append('G');
                            runForOneProbe();
                            return true;
                        }
                    }));
                    injected.countDown();
                    Assert.assertTrue(done.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    rethrow(error);
                    Assert.assertEquals(noOpGlobalCount + 1, runtime.getGlobalSelectionCount());
                    lastObserved = order.toString();
                    if (expected.equals(lastObserved)) {
                        return;
                    }
                } finally {
                    injected.countDown();
                    pool.halt();
                }
            }
            Assert.assertEquals(expected, lastObserved);
        });
    }

    @Test
    public void testGlobalProbeTurnBudgetResetsAfterExpiredGlobalTurn() throws Exception {
        // A global task selected via fallback (empty local queue) that runs for >= 1 ms exhausts the
        // global turn budget and must reset globalRunNanos to 0 so the next fallback global task
        // followed by no-op global tasks starts with a fresh 1 ms turn budget instead of forfeiting
        // immediately to newly queued local work.
        TestUtils.assertMemoryLeak(() -> {
            final int noOpGlobalCount = 4;
            final String expected = "ggggGL";
            String lastObserved = "";
            for (int attempt = 0; attempt < 4; attempt++) {
                final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-global-turn-reset-" + attempt, 1));
                final FiberRuntime runtime = pool.getFiberRuntime();
                final StringBuffer order = new StringBuffer();
                final CountDownLatch g0Started = new CountDownLatch(1);
                final CountDownLatch globalBatchQueued = new CountDownLatch(1);
                final CountDownLatch done = new CountDownLatch(noOpGlobalCount + 3);
                final AtomicReference<Throwable> error = new AtomicReference<>();
                final FiberTask localTask = new FiberTask() {
                    @Override
                    protected void onDone() {
                        done.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        error.compareAndSet(null, th);
                        done.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        order.append('L');
                        return true;
                    }
                };
                pool.start();
                try {
                    // Launch G0 onto the empty worker; it runs via fallback global selection and exhausts 1 ms.
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            done.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            error.compareAndSet(null, th);
                            done.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            g0Started.countDown();
                            await(globalBatchQueued);
                            runForOneProbe();
                            return true;
                        }
                    }));
                    Assert.assertTrue(g0Started.await(AWAIT_SECONDS, TimeUnit.SECONDS));

                    // Queue a fast global starter that launches localTask onto the local queue, followed by
                    // no-op global tasks and one full global task. Without resetting globalRunNanos when G0's
                    // budget expired, the starter inherits G0's stale >= 1 ms total and hands the worker to
                    // localTask before running the remaining global tasks.
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            done.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            error.compareAndSet(null, th);
                            done.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            order.append('g');
                            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(localTask));
                            return true;
                        }
                    }));
                    for (int i = 1; i < noOpGlobalCount; i++) {
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                            @Override
                            protected void onDone() {
                                done.countDown();
                            }

                            @Override
                            protected boolean runStep() {
                                order.append('g');
                                return true;
                            }
                        }));
                    }
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            done.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            order.append('G');
                            runForOneProbe();
                            return true;
                        }
                    }));
                    globalBatchQueued.countDown();
                    Assert.assertTrue(done.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    rethrow(error);
                    lastObserved = order.toString();
                    if (expected.equals(lastObserved)) {
                        return;
                    }
                } finally {
                    globalBatchQueued.countDown();
                    pool.halt();
                }
            }
            Assert.assertEquals(expected, lastObserved);
        });
    }

    @Test
    public void testBusyWorkerWithEmptyLocalQueueServicesExternalPublication() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-busy-job-global-check", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch externalRan = new CountDownLatch(1);
            final AtomicInteger jobRunCount = new AtomicInteger();
            pool.assign(workerContext -> {
                jobRunCount.incrementAndGet();
                return true;
            });
            pool.start();
            try {
                awaitAtLeast(jobRunCount, 1_000);
                Assert.assertEquals(0, pool.getReadyWorkerCountForTesting());
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        externalRan.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(
                        "external publication starved on a busy Worker with an empty local queue [queued="
                                + runtime.getQueuedCount() + ']',
                        externalRan.await(AWAIT_SECONDS, TimeUnit.SECONDS)
                );
                Assert.assertEquals(1, runtime.getGlobalSelectionCount());
                Assert.assertEquals(0, runtime.getWakeClaimCount());
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testOwnedDrainReturnsToHostAfterCooperativeYieldTimeBudget() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1, 1, 64, 1, FiberWakeSink.NO_OP);
            runtime.initializeCarrier();
            final FiberRuntime.OwnerContext owner = runtime.getOwnerContext(0);
            final CooperativeYieldTask task = new CooperativeYieldTask();
            try {
                runtime.activateOwner(owner);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
                exhaustDrainTimeBudgetAfterProcess(runtime);

                Assert.assertEquals(1, runtime.drainOwned(owner, 64));
                Assert.assertNull(task.error);
                Assert.assertFalse(task.isResumed);
                Assert.assertFalse(task.isDone());
                Assert.assertEquals(1, runtime.getMountCount());
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertEquals(1, runtime.getQueuedCount());
                // This carrier is not a Worker, so the continuation uses the global queue.
                Assert.assertEquals(0, runtime.getLocalQueueDepthForTesting(0));
                Assert.assertEquals(2, runtime.getGlobalPublicationCount());
                Assert.assertEquals(0, runtime.getBudgetExhaustionCount());
                Assert.assertEquals(1, runtime.getOwnedDrainTimeoutCount());
                Assert.assertEquals(LaunchResult.SATURATED, runtime.launch(new OneShotTask()));

                Assert.assertEquals(1, runtime.drainOwned(owner, 64));
                Assert.assertNull(task.error);
                Assert.assertTrue(task.isResumed);
                Assert.assertTrue(task.isDone());
                Assert.assertEquals(2, runtime.getMountCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertEquals(0, runtime.getQueuedCount());
                Assert.assertEquals(0, runtime.getLocalQueueDepthForTesting(0));
            } finally {
                closeDetached(runtime);
            }
        });
    }

    @Test
    public void testOwnedDrainReturnsToHostAfterTimeBudget() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(2, 2, 64, 1, FiberWakeSink.NO_OP);
            runtime.initializeCarrier();
            final FiberRuntime.OwnerContext owner = runtime.getOwnerContext(0);
            try {
                runtime.activateOwner(owner);
                final OneShotTask first = new OneShotTask();
                final OneShotTask second = new OneShotTask();
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(first));
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(second));
                exhaustDrainTimeBudgetAfterProcess(runtime);

                // The first mount exhausts the time budget, so the host gets control back
                // with the second task still queued and no mount-budget exhaustion recorded.
                Assert.assertEquals(1, runtime.drainOwned(owner, 64));
                Assert.assertTrue(first.isDone());
                Assert.assertFalse(second.isDone());
                Assert.assertEquals(1, runtime.getMountCount());
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, runtime.getQueuedCount());
                Assert.assertEquals(0, runtime.getBudgetExhaustionCount());
                Assert.assertEquals(1, runtime.getOwnedDrainTimeoutCount());

                Assert.assertEquals(1, runtime.drainOwned(owner, 64));
                Assert.assertTrue(second.isDone());
                Assert.assertEquals(2, runtime.getMountCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getQueuedCount());
            } finally {
                closeDetached(runtime);
            }
        });
    }

    @Test
    public void testRecoveredOrphanDoesNotRepinPeerStealCursor() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(4, 4, 64, 4, FiberWakeSink.NO_OP);
            runtime.initializeCarrier();
            final FiberRuntime.OwnerContext owner0 = runtime.getOwnerContext(0);
            final FiberRuntime.OwnerContext owner1 = runtime.getOwnerContext(1);
            final FiberRuntime.OwnerContext owner2 = runtime.getOwnerContext(2);
            final FiberRuntime.OwnerContext owner3 = runtime.getOwnerContext(3);
            try {
                runtime.activateOwner(owner0);
                runtime.activateOwner(owner1);
                runtime.activateOwner(owner2);
                runtime.activateOwner(owner3);

                // Move owner 1's steal cursor past shard 2 first. A recovery that leaves the
                // cursor there, or repins it onto the orphan, then mis-orders the later steals.
                final ResignalOnceTask cursorTask = new ResignalOnceTask(runtime);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(cursorTask));
                Assert.assertEquals(1, runtime.drainOwned(owner2, 1));
                Assert.assertSame(LaunchResult.ALREADY_OWNED, cursorTask.resignalResult);
                // This detached harness has no Worker identity, so a resignal correctly publishes
                // globally. The test moves it explicitly to owner 2's queue to establish the steal
                // scenario without pretending that the JUnit thread owns the SPSC queue.
                Assert.assertTrue(runtime.offerLocalForTesting(
                        2,
                        Objects.requireNonNull(runtime.tryDequeueGlobalForTesting())
                ));
                Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(2));
                Assert.assertEquals(1, runtime.drainOwned(owner1, 1));
                Assert.assertTrue(cursorTask.isDone());
                Assert.assertEquals(1, runtime.getStolenSelectionCount());

                final ResignalOnceTask orphanTask = new ResignalOnceTask(runtime);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(orphanTask));
                Assert.assertEquals(1, runtime.drainOwned(owner0, 1));
                Assert.assertSame(LaunchResult.ALREADY_OWNED, orphanTask.resignalResult);
                Assert.assertTrue(runtime.offerLocalForTesting(
                        0,
                        Objects.requireNonNull(runtime.tryDequeueGlobalForTesting())
                ));
                Assert.assertFalse(orphanTask.isDone());
                Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(0));

                runtime.onOwnerExit(owner0);
                Assert.assertEquals(1, runtime.getOrphanedShardTransitionCount());
                Assert.assertEquals(1, runtime.drainOwned(owner1, 1));
                Assert.assertTrue(orphanTask.isDone());
                Assert.assertEquals(0, runtime.getLocalQueueDepthForTesting(0));
                Assert.assertEquals(1, runtime.getOrphanedEntryRecoveryCount());
                Assert.assertEquals(2, runtime.getStolenSelectionCount());

                final ResignalOnceTask peer2Task = new ResignalOnceTask(runtime);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(peer2Task));
                Assert.assertEquals(1, runtime.drainOwned(owner2, 1));
                Assert.assertSame(LaunchResult.ALREADY_OWNED, peer2Task.resignalResult);
                Assert.assertTrue(runtime.offerLocalForTesting(
                        2,
                        Objects.requireNonNull(runtime.tryDequeueGlobalForTesting())
                ));
                final ResignalOnceTask peer3Task = new ResignalOnceTask(runtime);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(peer3Task));
                Assert.assertEquals(1, runtime.drainOwned(owner3, 1));
                Assert.assertSame(LaunchResult.ALREADY_OWNED, peer3Task.resignalResult);
                Assert.assertTrue(runtime.offerLocalForTesting(
                        3,
                        Objects.requireNonNull(runtime.tryDequeueGlobalForTesting())
                ));
                Assert.assertFalse(peer2Task.isDone());
                Assert.assertFalse(peer3Task.isDone());
                Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(2));
                Assert.assertEquals(1, runtime.getLocalQueueDepthForTesting(3));

                // Recovering shard 0 must leave the cursor on owner 1's successor, so the
                // rotation resumes at shard 2 rather than at shard 3 or the empty orphan.
                Assert.assertEquals(1, runtime.drainOwned(owner1, 1));
                Assert.assertTrue(peer2Task.isDone());
                Assert.assertFalse(peer3Task.isDone());
                Assert.assertEquals(1, runtime.drainOwned(owner1, 1));
                Assert.assertTrue(peer3Task.isDone());
                Assert.assertEquals(0, runtime.getLocalQueueDepthForTesting(2));
                Assert.assertEquals(0, runtime.getLocalQueueDepthForTesting(3));
                Assert.assertEquals(4, runtime.getStolenSelectionCount());
            } finally {
                closeDetached(runtime);
            }
        });
    }

    @Test
    public void testWorkerExitAdvertisesAndRecoversOwnerLocalWork() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration(
                    "fiber-orphan-recovery",
                    2,
                    64,
                    true
            ));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final FiberMetrics metrics = new FiberMetrics();
            metrics.register("test", runtime);
            final CountDownLatch recovered = new CountDownLatch(2);
            final CountDownLatch peerBlocked = new CountDownLatch(1);
            final CountDownLatch releasePeer = new CountDownLatch(1);
            final AtomicBoolean isFailurePending = new AtomicBoolean(true);
            final AtomicBoolean isPeerBlocked = new AtomicBoolean();
            final AtomicBoolean isSyntheticReadyRegistered = new AtomicBoolean();
            final AtomicInteger mountedWorkerId = new AtomicInteger(FiberRuntime.NO_WORKER);
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            pool.assign(0, workerContext -> {
                if (isFailurePending.compareAndSet(true, false)) {
                    // haltOnError: a thrown setup failure is indistinguishable from the
                    // deterministic failure injected below.
                    try {
                        // A parked peer would be woken by the second task queued behind the first
                        // and steal both fibers from this still-active owner, bypassing the orphan
                        // path under test. The peer stays out of the steal scans instead, and
                        // exposes a ready bit only for the exit's wake to claim.
                        Assert.assertTrue(peerBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        for (int i = 0; i < 2; i++) {
                            final LaunchResult launchResult = runtime.launch(new FiberTask() {
                                @Override
                                protected boolean runStep() {
                                    mountedWorkerId.set(Worker.current().getWorkerId());
                                    recovered.countDown();
                                    return true;
                                }
                            });
                            if (launchResult != LaunchResult.LAUNCHED) {
                                recordFailure(jobError, "launch was rejected [result=" + launchResult + ']');
                            }
                        }
                        if (runtime.getWakeClaimCount() != 0) {
                            recordFailure(jobError, "the local backlog claimed a peer that was not ready");
                        }
                        if (!pool.registerReadyWorkerForTesting(1)) {
                            recordFailure(jobError, "the blocked peer was already ready");
                        }
                        isSyntheticReadyRegistered.set(true);
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    }
                    if (jobError.get() != null) {
                        while (recovered.getCount() > 0) {
                            recovered.countDown();
                        }
                        releasePeer.countDown();
                        return false;
                    }
                    throw new RuntimeException("deterministic owner failure");
                }
                return false;
            });
            pool.assign(1, workerContext -> {
                if (isPeerBlocked.compareAndSet(false, true)) {
                    peerBlocked.countDown();
                    try {
                        Assert.assertTrue(releasePeer.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    }
                }
                return false;
            });
            pool.start();
            try {
                // the exiting owner wakes a ready peer for the work it leaves behind
                awaitWakeClaimCount(runtime, 1);
                Assert.assertFalse(pool.isWorkerReadyForTesting(1));
                isSyntheticReadyRegistered.set(false);
                releasePeer.countDown();
                Assert.assertTrue(recovered.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(1, mountedWorkerId.get());
                Assert.assertEquals(1, runtime.getOrphanedShardTransitionCount());
                Assert.assertEquals(2, runtime.getOrphanedEntryRecoveryCount());
                Assert.assertEquals(2, runtime.getStolenSelectionCount());
                Assert.assertEquals(1, runtime.getWakeClaimCount());
                awaitOutstanding(runtime, 0);

                try (DirectUtf8Sink sink = new DirectUtf8Sink(2048)) {
                    metrics.scrapeIntoPrometheus(sink);
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_orphaned_shard_total{worker_pool=\"test\"} 1\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_orphan_recovery_total{worker_pool=\"test\"} 2\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_scheduler_selection_total{worker_pool=\"test\",source=\"stolen_local\"} 2\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_wake_total{worker_pool=\"test\"} 1\n"
                    );

                    metrics.clear();
                    sink.clear();
                    metrics.scrapeIntoPrometheus(sink);
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_orphaned_shard_total{worker_pool=\"test\"} 0\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_orphan_recovery_total{worker_pool=\"test\"} 0\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_scheduler_selection_total{worker_pool=\"test\",source=\"stolen_local\"} 0\n"
                    );
                    TestUtils.assertContains(
                            sink.toString(),
                            "questdb_worker_pool_fiber_wake_total{worker_pool=\"test\"} 0\n"
                    );
                }
            } finally {
                if (isSyntheticReadyRegistered.getAndSet(false)) {
                    pool.unregisterReadyWorkerForTesting(1);
                }
                releasePeer.countDown();
                pool.halt();
            }
            Assert.assertEquals(1, runtime.getOrphanedShardTransitionCount());
        });
    }

    @Test
    public void testWorkerExitTransfersWakeResponsibilityForVisibleGlobalWork() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicInteger wakeAttempts = new AtomicInteger();
            final FiberRuntime runtime = new FiberRuntime(1, 1, 64, 1, new FiberWakeSink() {
                @Override
                public void wakeAll() {
                }

                @Override
                public boolean wakeOne(int preferredWorkerId) {
                    wakeAttempts.incrementAndGet();
                    return true;
                }
            });
            final FiberMetrics metrics = new FiberMetrics();
            metrics.register("test", runtime);
            final FiberRuntime.OwnerContext ownerContext = runtime.getOwnerContext(0);
            runtime.activateOwner(ownerContext);
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        return true;
                    }
                }));
                Assert.assertEquals(1, wakeAttempts.get());
                Assert.assertEquals(1, runtime.getQueuedCount());

                // The first wake models a global commit whose claim selected the exiting owner.
                // onOwnerExit() must re-signal still-visible global work so another ready Worker can take
                // responsibility after producer revocation.
                runtime.onOwnerExit(ownerContext);
                Assert.assertEquals(2, wakeAttempts.get());
                Assert.assertEquals(2, runtime.getWakeClaimCount());
                Assert.assertEquals(1, runtime.getOrphanedShardTransitionCount());
            } finally {
                closeDetached(runtime);
            }
            try (DirectUtf8Sink sink = new DirectUtf8Sink(2048)) {
                metrics.scrapeIntoPrometheus(sink);
                TestUtils.assertContains(
                        sink.toString(),
                        "questdb_worker_pool_fiber_wake_total{worker_pool=\"test\"} 2\n"
                );
            }
        });
    }

    @Test
    public void testPreferredWakeClaimsExactReadyWorkerBeforeFallback() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-preferred-wake", 2));
            final CountDownLatch workerZeroBlocked = new CountDownLatch(1);
            final CountDownLatch releaseWorkerZero = new CountDownLatch(1);
            final AtomicBoolean isBlockArmed = new AtomicBoolean();
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            pool.assign(0, workerContext -> {
                if (isBlockArmed.compareAndSet(true, false)) {
                    workerZeroBlocked.countDown();
                    try {
                        if (!releaseWorkerZero.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to release preferred Worker");
                        }
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    }
                }
                return false;
            });
            pool.start();
            try {
                awaitReadyCount(pool, 2);
                Assert.assertTrue(pool.isWorkerReadyForTesting(0));
                Assert.assertTrue(pool.isWorkerReadyForTesting(1));
                pool.setWakeCursorForTesting(1);
                isBlockArmed.set(true);
                Assert.assertTrue(pool.wakeOneForTesting(0));
                Assert.assertTrue(workerZeroBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                Assert.assertFalse(pool.isWorkerReadyForTesting(0));
                Assert.assertTrue(pool.isWorkerReadyForTesting(1));
            } finally {
                releaseWorkerZero.countDown();
                pool.halt();
            }
            rethrow(jobError);
        });
    }

    @Test
    public void testOpenOwnerfulRuntimeRejectsDetachedDrain() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-open-detached-drain", 1));
            pool.start();
            try {
                awaitReadyCount(pool, 1);
                Assert.assertThrows(IllegalStateException.class, () -> pool.getFiberRuntime().drain(1));
                Assert.assertEquals(FiberRuntimeState.OPEN, pool.getFiberRuntime().state());
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testOpenUnstartedOwnerfulRuntimeAllowsDetachedDrain() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-open-unstarted-drain", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final AtomicBoolean isTaskRun = new AtomicBoolean();
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        isTaskRun.set(true);
                        return true;
                    }
                }));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(isTaskRun.get());
                Assert.assertEquals(FiberRuntimeState.OPEN, runtime.state());
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testQuiescingOwnerfulRuntimeRejectsDetachedDrainFromForeignWorker() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool targetPool = new WorkerPool(fiberConfiguration("fiber-foreign-drain-target", 1));
            final WorkerPool foreignPool = new WorkerPool(legacyConfiguration("fiber-foreign-drain-caller"));
            final FiberRuntime runtime = targetPool.getFiberRuntime();
            final CountDownLatch rejected = new CountDownLatch(1);
            final AtomicBoolean isAttempted = new AtomicBoolean();
            final AtomicReference<Throwable> unexpected = new AtomicReference<>();
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        throw new AssertionError("foreign Worker must not mount the target Fiber");
                    }
                }));
                runtime.beginQuiesce();
                foreignPool.assign(workerContext -> {
                    if (isAttempted.compareAndSet(false, true)) {
                        try {
                            runtime.drain(1);
                            unexpected.set(new AssertionError("foreign Worker detached drain was accepted"));
                        } catch (IllegalStateException expected) {
                            rejected.countDown();
                        } catch (Throwable th) {
                            unexpected.set(th);
                        }
                    }
                    return false;
                });
                foreignPool.start();
                Assert.assertTrue(rejected.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(unexpected);
                Assert.assertEquals(FiberRuntimeState.QUIESCING, runtime.state());
                Assert.assertEquals(1, runtime.getQueuedCount());
            } finally {
                foreignPool.halt();
                targetPool.halt();
            }
        });
    }

    @Test
    public void testCompletedFiberHostHaltIsIdempotentFromForeignWorker() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool targetPool = new WorkerPool(fiberConfiguration("fiber-completed-halt-target", 1));
            final WorkerPool foreignPool = new WorkerPool(legacyConfiguration("fiber-completed-halt-caller"));
            final CountDownLatch completed = new CountDownLatch(1);
            final AtomicBoolean isAttempted = new AtomicBoolean();
            final AtomicReference<Throwable> unexpected = new AtomicReference<>();
            targetPool.halt();
            Assert.assertEquals(FiberRuntimeState.CLOSED, targetPool.getFiberRuntime().state());
            foreignPool.assign(workerContext -> {
                if (isAttempted.compareAndSet(false, true)) {
                    try {
                        targetPool.halt();
                        if (!targetPool.haltWithin(TimeUnit.MILLISECONDS.toNanos(1))) {
                            unexpected.set(new AssertionError("completed Fiber-host halt was not idempotent"));
                        }
                    } catch (Throwable th) {
                        unexpected.set(th);
                    } finally {
                        completed.countDown();
                    }
                }
                return false;
            });
            foreignPool.start();
            try {
                Assert.assertTrue(completed.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(unexpected);
            } finally {
                foreignPool.halt();
                targetPool.halt();
            }
        });
    }

    @Test
    public void testTerminalHaltFromWorkerIsRejectedWithoutMutation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-worker-halt-preflight", 1));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch rejected = new CountDownLatch(1);
            final CountDownLatch taskRan = new CountDownLatch(1);
            final AtomicBoolean isAttempted = new AtomicBoolean();
            final AtomicReference<Throwable> unexpected = new AtomicReference<>();
            pool.assign(workerContext -> {
                if (isAttempted.compareAndSet(false, true)) {
                    try {
                        pool.haltWithin(TimeUnit.MILLISECONDS.toNanos(1));
                        unexpected.set(new AssertionError("bounded Worker terminal halt was accepted"));
                    } catch (IllegalStateException boundedExpected) {
                        try {
                            pool.halt();
                            unexpected.set(new AssertionError("Worker terminal halt was accepted"));
                        } catch (IllegalStateException expected) {
                            rejected.countDown();
                        }
                    } catch (Throwable th) {
                        unexpected.set(th);
                    }
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(rejected.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(unexpected);
                Assert.assertEquals(FiberRuntimeState.OPEN, runtime.state());
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        taskRan.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(taskRan.await(AWAIT_SECONDS, TimeUnit.SECONDS));
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testZeroOwnerMountedFiberCannotTerminallyHaltPool() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-zero-owner-halt-preflight", 0));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final AtomicBoolean isResourceClosed = new AtomicBoolean();
            final AtomicReference<Throwable> haltFailure = new AtomicReference<>();
            pool.freeResourceOnExit(() -> isResourceClosed.set(true));
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        try {
                            pool.haltWithin(TimeUnit.MILLISECONDS.toNanos(1));
                            haltFailure.set(new AssertionError("bounded mounted Fiber terminal halt was accepted"));
                        } catch (IllegalStateException boundedExpected) {
                            try {
                                pool.halt();
                                haltFailure.set(new AssertionError("mounted Fiber terminal halt was accepted"));
                            } catch (IllegalStateException expected) {
                                haltFailure.set(expected);
                            }
                        }
                        return true;
                    }
                }));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(haltFailure.get() instanceof IllegalStateException);
                Assert.assertEquals(FiberRuntimeState.OPEN, runtime.state());
                Assert.assertFalse(isResourceClosed.get());
            } finally {
                pool.halt();
            }
            Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
            Assert.assertTrue(isResourceClosed.get());
        });
    }

    @Test
    public void testTerminalHaltRejectsRoleSwitchLockBeforeLifecycleMutation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-role-halt-preflight", 1));
            final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
            SuspensionScope.enterRoleSwitchWriteLock(scope);
            try {
                Assert.assertThrows(IllegalStateException.class, pool::halt);
                Assert.assertEquals(FiberRuntimeState.OPEN, pool.getFiberRuntime().state());
            } finally {
                SuspensionScope.leaveRoleSwitchWriteLock(scope);
                pool.halt();
            }
        });
    }

    private static final class CooperativeYieldTask extends FiberTask {
        private Throwable error;
        private boolean isResumed;

        @Override
        protected void onError(Throwable th) {
            error = th;
        }

        @Override
        protected boolean runStep() {
            Assert.assertTrue(Fiber.yieldCooperatively());
            isResumed = true;
            return true;
        }
    }

    private static final class DispatchYieldTask extends FiberTask {
        private volatile boolean isResumed;

        @Override
        protected boolean runStep() {
            Assert.assertTrue(Fiber.yieldForDispatch());
            isResumed = true;
            return true;
        }
    }

    // Grants each dispatch at once but holds a dispatch yield's redispatch until the test grants it, and advises
    // the carrier to nap meanwhile, as a CPU limit's session does while the Fiber waits for its budget.
    private static final class NapAdvisingSession implements FiberDispatchSession, FiberDispatchTicket {
        private long heldEpoch;
        private FiberDispatchRequest heldRequest;
        private boolean isQuiescing;

        @Override
        public synchronized void beginQuiesce() {
            isQuiescing = true;
            grantHeld();
        }

        @Override
        public void completeDispatch(
                FiberDispatchRequest request,
                FiberDispatchTicket ticket,
                long completedEpoch,
                boolean wasMounted,
                boolean isRedispatch
        ) {
            if (isRedispatch) {
                SuspensionScope.adviseCarrierNap();
            }
            FiberDispatchSession.super.completeDispatch(request, ticket, completedEpoch, wasMounted, isRedispatch);
        }

        @Override
        public synchronized boolean isQuiesced() {
            return heldRequest == null;
        }

        @Override
        public void onMount(FiberDispatchRequest request) {
        }

        @Override
        public void onUnmount(FiberDispatchRequest request, boolean wasMounted) {
        }

        @Override
        public synchronized void progressQuiesce() {
            grantHeld();
        }

        @Override
        public synchronized void requestDispatch(FiberDispatchRequest request) {
            if (request.getRoute() == FiberDispatchRoute.DISPATCH_YIELD && !isQuiescing) {
                heldRequest = request;
                heldEpoch = request.getDispatchEpoch();
            } else {
                Assert.assertTrue(request.grant(request.getDispatchEpoch(), this));
            }
        }

        @Override
        public FiberDispatchTicket tryDispatchDirect(FiberDispatchRequest request) {
            return null;
        }

        private synchronized boolean grantHeld() {
            final FiberDispatchRequest request = heldRequest;
            if (request == null) {
                return false;
            }
            heldRequest = null;
            Assert.assertTrue(request.grant(heldEpoch, this));
            return true;
        }

        private synchronized boolean isHolding() {
            return heldRequest != null;
        }
    }

    private static final class OneShotTask extends FiberTask {
        @Override
        protected boolean runStep() {
            return true;
        }
    }

    private static final class ResignalOnceTask extends FiberTask {
        private final FiberRuntime runtime;
        private LaunchResult resignalResult;
        private int runCount;

        private ResignalOnceTask(FiberRuntime runtime) {
            this.runtime = runtime;
        }

        @Override
        protected void onParked() {
            resignalResult = runtime.launch(this);
        }

        @Override
        protected boolean runStep() {
            return ++runCount == 2;
        }
    }

    private static boolean adviseNapOnce(AtomicBoolean isAdvised) {
        if (!isAdvised.compareAndSet(false, true)) {
            return false;
        }
        SuspensionScope.adviseCarrierNap();
        return true;
    }

    private static void assertNapAdviceFromFiberMountedBeforeParkParksWorker(boolean isSleep) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final NapAdvisingSession session = new NapAdvisingSession();
            // This pool's idle spin never reaches its nap or sleep phase, so only an advice brings a Worker there. The
            // advice starts the nap phase, which either lasts or gives way to the sleep phase after one idle iteration.
            final WorkerPool pool = new WorkerPool(napAdviceConfiguration(runtime -> session, 3, isSleep ? NAP_THRESHOLD + 1 : Long.MAX_VALUE));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final AtomicBoolean isMountedBeforePark = new AtomicBoolean();
            final CountDownLatch blockedSiblings = new CountDownLatch(2);
            final CountDownLatch release = new CountDownLatch(1);
            final FiberTask task = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    error.compareAndSet(null, th);
                }

                @Override
                protected boolean runStep() {
                    // Only the drain before a park mounts a Fiber without any mount budget left.
                    do {
                        Assert.assertTrue(Fiber.yieldForDispatch());
                    } while (runtime.consumeCurrentMountBudget() >= 0);
                    isMountedBeforePark.set(true);
                    Assert.assertTrue(Fiber.yieldForDispatch());
                    return true;
                }
            };
            pool.assign(0, new Job() {
                private int grantCount;
                private int heldIterations;
                private boolean isLaunched;

                @Override
                public boolean run(WorkerContext workerContext) {
                    try {
                        if (!isLaunched) {
                            isLaunched = true;
                            Assert.assertTrue(blockedSiblings.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
                        } else if (!isMountedBeforePark.get() && session.isHolding() && ++heldIterations > (isSleep ? 1 : 0)) {
                            heldIterations = 0;
                            Assert.assertTrue(session.grantHeld());
                            // The regular drain looks into one sibling's queue at a time, the drain before a park into
                            // both. Each sibling gets the Fiber twice in a row, so the regular drain soon looks into the
                            // wrong queue, whether it comes back to the same sibling each time or alternates.
                            final Fiber fiber = Objects.requireNonNull(runtime.tryDequeueLocalForTesting(0));
                            Assert.assertTrue(runtime.offerLocalForTesting(1 + (grantCount++ >> 1 & 1), fiber));
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    }
                    return false;
                }
            });
            for (int workerId = 1; workerId < 3; workerId++) {
                pool.assign(workerId, workerContext -> {
                    blockedSiblings.countDown();
                    awaitRelease(release, error);
                    return false;
                });
            }
            pool.start();
            try {
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
                while (!isMountedBeforePark.get() || !pool.isWorkerReadyForTesting(0)) {
                    rethrow(error);
                    Assert.assertTrue(
                            "the Worker did not park [isMountedBeforePark=" + isMountedBeforePark.get() + ']',
                            System.nanoTime() < deadline
                    );
                    Os.pause();
                }
                Assert.assertTrue(session.grantHeld());
                awaitOutstanding(runtime, 0);
                rethrow(error);
            } finally {
                release.countDown();
                pool.halt();
            }
        });
    }

    private static void awaitOutstanding(FiberRuntime runtime, int expected) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (runtime.getOutstandingTaskCount() != expected && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertEquals(expected, runtime.getOutstandingTaskCount());
    }

    private static void awaitRelease(CountDownLatch release, AtomicReference<Throwable> error) {
        boolean isInterrupted = false;
        while (release.getCount() != 0) {
            try {
                release.await();
            } catch (InterruptedException e) {
                error.compareAndSet(null, e);
                isInterrupted = true;
            } catch (Throwable th) {
                error.compareAndSet(null, th);
                while (release.getCount() != 0) {
                    Os.pause();
                }
            }
        }
        if (isInterrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitAtLeast(AtomicInteger value, int expected) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (value.get() < expected && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertTrue("value did not reach target [value=" + value.get() + ", target=" + expected + ']',
                value.get() >= expected);
    }

    private static void awaitReadyCount(WorkerPool pool, int expected) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            if (areWorkersReady(pool, expected)) {
                return;
            }
            Os.pause();
        }
        Assert.fail("workers did not become ready [expected=" + expected
                + ", ready=" + pool.getReadyWorkerCountForTesting() + ']');
    }

    private static void awaitState(FiberRuntime runtime, FiberRuntimeState expected) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (runtime.state() != expected && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertEquals(expected, runtime.state());
    }

    private static void awaitWaitQueueSize(FiberWalWaitQueue queue, int expected) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (queue.size() != expected && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertEquals(expected, queue.size());
    }

    private static void awaitWakeClaimCount(FiberRuntime runtime, long expected) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (runtime.getWakeClaimCount() != expected && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertEquals(expected, runtime.getWakeClaimCount());
    }

    private static void awaitWorkerParked(WorkerPool pool, int workerId) {
        final String threadName = pool.getPoolName() + '_' + workerId;
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        Thread worker = null;
        // One look at the parked Worker is enough. It may only nap, so a second look could find it awake.
        while (worker == null || !isParkedReady(pool, workerId, worker)) {
            Assert.assertTrue("the Worker did not park [name=" + threadName + ", thread=" + worker + ']', System.nanoTime() < deadline);
            Os.pause();
            // WorkerPool.start() spawns workers one by one, so a lower-id worker can run its job before this worker's
            // thread is alive and listed by Thread.getAllStackTraces(). An earlier test's pool of the same name may
            // still be listed instead, because halt() returns just before its worker threads end.
            if (worker == null || !worker.isAlive()) {
                worker = findLiveThread(threadName);
            }
        }
    }

    private static void awaitWorkerReady(WorkerPool pool, int workerId) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (!pool.isWorkerReadyForTesting(workerId) && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertTrue(pool.isWorkerReadyForTesting(workerId));
    }

    private static void closeDetached(FiberRuntime runtime) {
        runtime.beginQuiesce();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() - deadline < 0) {
            runtime.drain(64);
        }
        Assert.assertTrue(runtime.awaitClosed(deadline));
        runtime.closeAfterDrained();
    }

    private static void exhaustDrainTimeBudgetAfterProcess(FiberRuntime runtime) {
        runtime.setAfterProcessForTesting(() -> {
            runtime.setAfterProcessForTesting(null);
            final long startNanos = System.nanoTime();
            while (System.nanoTime() - startNanos < TimeUnit.MILLISECONDS.toNanos(20)) {
                Thread.onSpinWait();
            }
        });
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue(latch.await(AWAIT_SECONDS, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static void runForOneProbe() {
        final long startNanos = System.nanoTime();
        while (System.nanoTime() - startNanos < FiberRuntime.getGlobalProbeRunNanosForTesting()) {
            Thread.onSpinWait();
        }
    }

    /**
     * A Fiber mounted on Worker 0 launches one task, or submits one control task, while Worker 1 stays out of the steal
     * scans and exposes a claimable ready bit: the publication must claim it, since Worker 0 runs the publishing Fiber
     * until the test releases it.
     */
    private static void assertOwnerFiberPublicationWakesReadyPeer(boolean isControl) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(fiberConfiguration("fiber-owner-fiber-publication-wake", 2));
            final FiberRuntime runtime = pool.getFiberRuntime();
            final CountDownLatch peerBlocked = new CountDownLatch(1);
            final CountDownLatch publicationCommitted = new CountDownLatch(1);
            final CountDownLatch releasePeer = new CountDownLatch(1);
            final CountDownLatch releasePublisher = new CountDownLatch(1);
            final CountDownLatch published = new CountDownLatch(1);
            final AtomicBoolean isLaunched = new AtomicBoolean();
            final AtomicBoolean isPeerBlocked = new AtomicBoolean();
            final AtomicBoolean isSyntheticReadyRegistered = new AtomicBoolean();
            final AtomicLong claims = new AtomicLong(-1);
            final AtomicReference<Throwable> jobError = new AtomicReference<>();
            final FiberTask publisher = new FiberTask() {
                @Override
                protected boolean runStep() {
                    try {
                        Assert.assertTrue(Fiber.isMounted());
                        Assert.assertTrue(pool.registerReadyWorkerForTesting(1));
                        isSyntheticReadyRegistered.set(true);
                        if (isControl) {
                            Assert.assertTrue(runtime.submitControl(published::countDown));
                        } else {
                            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                                @Override
                                protected boolean runStep() {
                                    published.countDown();
                                    return true;
                                }
                            }));
                        }
                        claims.set(runtime.getWakeClaimCount());
                        publicationCommitted.countDown();
                        if (!releasePublisher.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to release publishing Fiber");
                        }
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                        publicationCommitted.countDown();
                    }
                    return true;
                }
            };
            pool.assign(0, workerContext -> {
                if (isLaunched.compareAndSet(false, true)) {
                    try {
                        Assert.assertTrue(peerBlocked.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                        // a launch from the worker loop with nothing queued keeps the task for this Worker
                        Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(publisher));
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                        publicationCommitted.countDown();
                    }
                }
                return false;
            });
            pool.assign(1, workerContext -> {
                if (isPeerBlocked.compareAndSet(false, true)) {
                    peerBlocked.countDown();
                    try {
                        Assert.assertTrue(releasePeer.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                    } catch (Throwable th) {
                        jobError.compareAndSet(null, th);
                    }
                }
                return false;
            });
            pool.start();
            try {
                Assert.assertTrue(publicationCommitted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                rethrow(jobError);
                Assert.assertEquals(isControl ? 1 : 2, runtime.getLocalPublicationCount());
                Assert.assertEquals(isControl ? 1 : 0, runtime.getGlobalPublicationCount());
                Assert.assertEquals(1, claims.get());
                Assert.assertFalse("the publication left the ready peer parked", pool.isWorkerReadyForTesting(1));
                isSyntheticReadyRegistered.set(false);
                Assert.assertEquals(1, published.getCount());
                releasePeer.countDown();
                Assert.assertTrue(published.await(AWAIT_SECONDS, TimeUnit.SECONDS));
                releasePublisher.countDown();
                rethrow(jobError);
                awaitOutstanding(runtime, 0);
            } finally {
                if (isSyntheticReadyRegistered.getAndSet(false)) {
                    pool.unregisterReadyWorkerForTesting(1);
                }
                releasePublisher.countDown();
                releasePeer.countDown();
                pool.halt();
            }
        });
    }

    private static WorkerPoolConfiguration fiberConfiguration(String poolName, int workerCount) {
        return fiberConfiguration(poolName, workerCount, 64, false);
    }

    private static WorkerPoolConfiguration fiberConfiguration(
            String poolName,
            int workerCount,
            int mountBudget,
            boolean haltOnError
    ) {
        return fiberConfiguration(
                poolName,
                workerCount,
                mountBudget,
                haltOnError,
                TimeUnit.SECONDS.toMillis(60)
        );
    }

    private static WorkerPoolConfiguration fiberConfiguration(
            String poolName,
            int workerCount,
            int mountBudget,
            boolean haltOnError,
            long sleepTimeoutMillis
    ) {
        return new WorkerPoolConfiguration() {
            @Override
            public int getFiberMaxLiveCount() {
                return 64;
            }

            @Override
            public int getFiberMountBudget() {
                return mountBudget;
            }

            @Override
            public int getFiberRetainedCount() {
                return 16;
            }

            @Override
            public Metrics getMetrics() {
                return Metrics.DISABLED;
            }

            @Override
            public long getNapThreshold() {
                return 2;
            }

            @Override
            public String getPoolName() {
                return poolName;
            }

            @Override
            public long getSleepThreshold() {
                // Wake tests must observe the wakeable long-park path, never the preceding
                // one-millisecond nap which may expire without a publication claim.
                return 0;
            }

            @Override
            public long getSleepTimeout() {
                return sleepTimeoutMillis;
            }

            @Override
            public int getWorkerCount() {
                return workerCount;
            }

            @Override
            public boolean haltOnError() {
                return haltOnError;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }

            @Override
            public long getYieldThreshold() {
                return 1;
            }

            @Override
            public boolean isDaemonPool() {
                return true;
            }
        };
    }

    private static Thread findLiveThread(String threadName) {
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if (threadName.equals(thread.getName())) {
                return thread;
            }
        }
        return null;
    }

    private static boolean areWorkersReady(WorkerPool pool, int expected) {
        if (pool.getReadyWorkerCountForTesting() != expected) {
            return false;
        }
        for (int workerId = 0; workerId < expected; workerId++) {
            if (!pool.isWorkerReadyForTesting(workerId)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isParkedReady(WorkerPool pool, int workerId, Thread worker) {
        // Worker.parkFiberHost parks with the Worker itself as the blocker, so a non-null
        // blocker while TIMED_WAITING means it is inside that park, past the work re-check.
        return pool.isWorkerReadyForTesting(workerId)
                && worker.getState() == Thread.State.TIMED_WAITING
                && LockSupport.getBlocker(worker) == worker;
    }

    private static void recordFailure(AtomicReference<Throwable> sink, String message) {
        sink.compareAndSet(null, new AssertionError(message));
    }

    private static void rethrow(AtomicReference<Throwable> error) {
        final Throwable th = error.get();
        if (th != null) {
            throw new AssertionError(th);
        }
    }

    private static WorkerPoolConfiguration napAdviceConfiguration(
            FiberDispatchController controller,
            int workerCount,
            long sleepThreshold
    ) {
        return new WorkerPoolConfiguration() {
            @Override
            public FiberDispatchController getFiberDispatchController() {
                return controller;
            }

            @Override
            public Metrics getMetrics() {
                return Metrics.DISABLED;
            }

            @Override
            public long getNapThreshold() {
                return NAP_THRESHOLD;
            }

            @Override
            public String getPoolName() {
                return "fiber-nap-advice";
            }

            @Override
            public long getSleepThreshold() {
                return sleepThreshold;
            }

            @Override
            public long getSleepTimeout() {
                return TimeUnit.SECONDS.toMillis(60);
            }

            @Override
            public int getWorkerCount() {
                return workerCount;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }

            @Override
            public long getYieldThreshold() {
                return 1;
            }

            @Override
            public boolean isDaemonPool() {
                return true;
            }
        };
    }

    private static WorkerPoolConfiguration legacyConfiguration(String poolName) {
        return new WorkerPoolConfiguration() {
            @Override
            public Metrics getMetrics() {
                return Metrics.DISABLED;
            }

            @Override
            public String getPoolName() {
                return poolName;
            }

            @Override
            public int getWorkerCount() {
                return 1;
            }

            @Override
            public boolean isDaemonPool() {
                return true;
            }
        };
    }
}
