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

import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberDispatchController;
import io.questdb.mp.continuation.FiberDispatchRequest;
import io.questdb.mp.continuation.FiberDispatchRoute;
import io.questdb.mp.continuation.FiberDispatchSession;
import io.questdb.mp.continuation.FiberDispatchTicket;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.FiberWakeSink;
import io.questdb.mp.continuation.FiberWalWaitQueue;
import io.questdb.mp.continuation.FiberWalWaitRegistration;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SourceRegistrationResult;
import io.questdb.test.tools.TestUtils;
import jdk.internal.vm.Continuation;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class FiberDispatchControllerTest {

    @Test
    public void testPendingChildAndCancellationAtOrdinaryCapacity() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = new FiberRuntime(1, 1, 64, 1, controller, FiberWakeSink.NO_OP);
            final Fiber held = Objects.requireNonNull(runtime.tryReserveFiber());
            final long epoch = held.getReservationEpoch();
            try (var cancelled = runtime.awaitOrdinaryCapacity(); var ready = runtime.awaitOrdinaryCapacity()) {
                final AtomicInteger cancelWake = new AtomicInteger();
                final AtomicInteger readyWake = new AtomicInteger();
                final CountingTask child = new CountingTask();
                cancelled.arm(cancelWake::incrementAndGet);
                ready.arm(readyWake::incrementAndGet);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(child));
                controller.session.grantNext();
                final int requests = controller.session.routes.size();
                for (int i = 0; i < 64; i++) {
                    Assert.assertEquals(0, runtime.drain(1));
                }
                Assert.assertEquals(requests, controller.session.routes.size());
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertEquals(0, cancelWake.get());
                Assert.assertEquals(0, readyWake.get());
                Assert.assertTrue(runtime.submitControl(() -> {
                    cancelled.close();
                    runtime.releaseReservedFiber(held, epoch);
                }));
                controller.session.grantNext();
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(0, cancelWake.get());
                Assert.assertEquals(1, readyWake.get());
                Assert.assertEquals(0, child.runCount);
                controller.session.grantNextMatching(child);
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(1, child.runCount);
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                runtime.releaseReservedFiber(held, epoch);
                close(runtime);
            }
        });
    }

    @Test
    public void testControlProgressWhileAllOrdinarySlotsAreReserved() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1, 1, 64, 1, null, FiberWakeSink.NO_OP);
            final Fiber ordinary = runtime.tryReserveFiber();
            Assert.assertNotNull(ordinary);
            try {
                final Fiber secondOrdinary = runtime.tryReserveFiber();
                if (secondOrdinary != null) {
                    runtime.releaseReservedFiber(secondOrdinary, secondOrdinary.getReservationEpoch());
                }
                Assert.assertNull(secondOrdinary);
                final AtomicInteger completed = new AtomicInteger();
                Assert.assertTrue(runtime.submitControl(completed::incrementAndGet));
                Assert.assertTrue(runtime.submitControl(completed::incrementAndGet));
                Assert.assertEquals(2, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(1, completed.get());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(2, completed.get());
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
            } finally {
                runtime.releaseReservedFiber(ordinary, ordinary.getReservationEpoch());
                close(runtime);
            }
        });
    }

    @Test
    public void testConcurrentExternalGrantsPublishEveryFiber() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int count = 64;
            final TestController controller = new TestController();
            final FiberRuntime runtime = new FiberRuntime(count, count, 64, 1, controller, FiberWakeSink.NO_OP);
            final FiberRuntime.OwnerContext owner = runtime.getOwnerContext(0);
            runtime.activateOwner(owner);
            final List<DispatchYieldTask> tasks = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                final DispatchYieldTask task = new DispatchYieldTask();
                tasks.add(task);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            }
            controller.session.grantAll();
            // drainOwned() stops once its owned-drain time budget expires, but every call processes
            // at least one queued Fiber, so a slow runner needs more calls rather than more time.
            // A call may return short only after the budget has expired. Each call's wall time
            // contains the runtime's own measurement, so a slow runner cannot fail that check.
            // The accessor follows the budget constant, so the floor catches a constant written
            // in the wrong unit.
            final long budgetNanos = FiberRuntime.getOwnedDrainTimeBudgetNanosForTesting();
            Assert.assertTrue(
                    "owned drain time budget is below its supported minimum [budgetNanos=" + budgetNanos + ']',
                    budgetNanos >= TimeUnit.MILLISECONDS.toNanos(1)
            );
            int drained = 0;
            while (drained < count) {
                final int requested = count - drained;
                final long startNanos = System.nanoTime();
                final int attempts = runtime.drainOwned(owner, requested);
                final long elapsedNanos = System.nanoTime() - startNanos;
                Assert.assertTrue("owned drain must process a queued Fiber on every call", attempts > 0);
                Assert.assertTrue(
                        "owned drain stopped before its time budget expired [attempts=" + attempts
                                + ", requested=" + requested + ", elapsedNanos=" + elapsedNanos + ']',
                        attempts == requested || elapsedNanos >= budgetNanos
                );
                drained += attempts;
            }
            Assert.assertEquals(count, drained);

            final List<Pending> requests = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                final Pending pending = controller.session.removeNext();
                requests.add(pending);
            }
            final CyclicBarrier barrier = new CyclicBarrier(count);
            runtime.setBeforeGrantedDispatchPublicationForTesting(() -> {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            final AtomicInteger granted = new AtomicInteger();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final List<Thread> threads = new ArrayList<>();
            for (Pending pending : requests) {
                final Thread thread = new Thread(() -> {
                    try {
                        if (pending.request.grant(pending.dispatchEpoch, controller.ticket)) {
                            granted.incrementAndGet();
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    }
                });
                thread.start();
                threads.add(thread);
            }
            for (Thread thread : threads) {
                thread.join(15_000);
                Assert.assertFalse(thread.isAlive());
            }
            runtime.setBeforeGrantedDispatchPublicationForTesting(null);
            Assert.assertNull(error.get());
            Assert.assertEquals(count, granted.get());
            Assert.assertEquals("every externally granted Fiber must be queued", count, runtime.getQueuedCount());

            final long deadline = System.nanoTime() + 5_000_000_000L;
            int resumed = 0;
            while (resumed < count && System.nanoTime() < deadline) {
                runtime.drainOwned(owner, 64);
                resumed = 0;
                for (int i = 0; i < count; i++) {
                    resumed += tasks.get(i).resumeCount;
                }
            }
            Assert.assertEquals(count, resumed);
            close(runtime);
        });
    }

    @Test
    public void testHandoffPreservesContextAndWaitsForDestinationGrant() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController sender = new TestController();
            final TestController receiver = new TestController();
            final FiberRuntime source = newRuntime(1, sender);
            final FiberRuntime destination = newRuntime(1, receiver);
            final AtomicInteger steps = new AtomicInteger();
            final FiberTask task = new FiberTask() {
                private Fiber reservation;

                @Override
                protected boolean runStep() {
                    if (steps.incrementAndGet() == 1) {
                        reservation = destination.tryReserveHandoff();
                        return false;
                    }
                    return true;
                }

                @Override
                protected Fiber takeHandoffReservation() {
                    return reservation;
                }

                @Override
                protected FiberRuntime takeHandoffTarget() {
                    return destination;
                }
            };
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, source.launch(task, TestDispatchContext.INSTANCE));
                sender.session.grantNext();
                Assert.assertEquals(1, source.drain(1));
                Assert.assertEquals(1, sender.ticket.completionCount);
                Assert.assertEquals(0, source.getOutstandingTaskCount());
                Assert.assertEquals(0, destination.getOutstandingTaskCount());
                Assert.assertEquals(0, destination.drain(1));
                Assert.assertEquals(1, steps.get());
                Assert.assertSame(TestDispatchContext.INSTANCE, receiver.session.pending.element().request.getDispatchContext());
                receiver.session.grantNext();
                Assert.assertEquals(1, destination.drain(1));
                Assert.assertEquals(2, steps.get());
                Assert.assertSame(TestDispatchContext.INSTANCE, receiver.ticket.mountContexts.get(0));
                Assert.assertEquals(1, receiver.ticket.completionCount);
                Assert.assertEquals(0, destination.getOutstandingTaskCount());
            } finally {
                close(source);
                close(destination);
            }
        });
    }

    @Test
    public void testCooperativePollReportsOnlyActualRemount() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CooperativePollYieldTicket ticket = new CooperativePollYieldTicket();
            final TestController controller = new TestController(ticket);
            final FiberRuntime runtime = newRuntime(1, controller);
            final CooperativePollTask task = new CooperativePollTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertFalse(task.isDone());
            Assert.assertEquals(FiberDispatchRoute.DISPATCH_YIELD, controller.session.peekRoute());

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.isRemountReported);
            Assert.assertTrue(task.isDone());
            Assert.assertEquals(1, ticket.pollCount);
            Assert.assertEquals(2, ticket.mountCount);
            Assert.assertEquals(2, ticket.unmountCount);

            close(runtime);
        });
    }

    @Test
    public void testCooperativeYieldPreservesNullContextAndRequiresGrant() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CooperativeYieldTask task = new CooperativeYieldTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertFalse(task.isResumed);
            Assert.assertFalse(task.isDone());
            Assert.assertEquals(FiberDispatchRoute.DISPATCH_YIELD, controller.session.peekRoute());
            Assert.assertNull(controller.session.pending.element().request.getDispatchContext());
            Assert.assertEquals(1, controller.ticket.mountCount);
            Assert.assertEquals(1, controller.ticket.unmountCount);

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.isResumed);
            Assert.assertTrue(task.isDone());
            Assert.assertEquals(2, controller.ticket.mountCount);
            Assert.assertEquals(2, controller.ticket.unmountCount);

            close(runtime);
        });
    }

    @Test
    public void testCurrentMountBudgetIncludesVirtualMountsAndConfigurationDecrease() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = new FiberRuntime(2, 2, 4, 1, controller, FiberWakeSink.NO_OP);
            final FiberRuntime.OwnerContext owner = runtime.getOwnerContext(0);
            final BudgetConsumingTask firstTask = new BudgetConsumingTask(runtime, true);
            final BudgetConsumingTask secondTask = new BudgetConsumingTask(runtime, false);
            runtime.activateOwner(owner);

            Assert.assertEquals(-1, runtime.consumeCurrentMountBudget());
            Assert.assertTrue(runtime.hasQueuedWorkForCurrentOwner());
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(firstTask));
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(secondTask));
            controller.session.grantAll();

            Assert.assertEquals(1, runtime.drainOwned(owner, 4));
            Assert.assertEquals(2, firstTask.remainingAfterFirstConsume);
            Assert.assertEquals(-1, firstTask.remainingAfterSecondConsume);
            Assert.assertTrue(firstTask.isQueuedWorkObserved);
            Assert.assertEquals(0, secondTask.runCount);

            Assert.assertEquals(1, runtime.drainOwned(owner, 4));
            Assert.assertEquals(0, secondTask.remainingAfterFirstConsume);
            Assert.assertEquals(-1, secondTask.remainingAfterSecondConsume);
            Assert.assertFalse(secondTask.isQueuedWorkObserved);
            Assert.assertEquals(1, secondTask.runCount);
            Assert.assertEquals(-1, runtime.consumeCurrentMountBudget());

            close(runtime);
        });
    }

    @Test
    public void testControllerFailureCannotRunTask() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask task = new CountingTask();
            final RuntimeException failure = new RuntimeException("dispatch failed");
            controller.session.requestFailure = failure;

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            Assert.assertEquals(1, runtime.getQueuedCount());
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(0, task.runCount);
            Assert.assertSame(failure, task.error);

            close(runtime);
        });
    }

    @Test
    public void testControllerFailureUsesFallbackPublication() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask task = new CountingTask();
            final RuntimeException controllerFailure = new RuntimeException("dispatch failed");
            controller.session.requestFailure = controllerFailure;
            runtime.setBeforeGrantedDispatchPublicationForTesting(() -> {
                throw new RuntimeException("injected publication failure");
            });

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            Assert.assertEquals(1, runtime.getQueuedCount());
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(0, task.runCount);
            Assert.assertSame(controllerFailure, task.error);

            runtime.setBeforeGrantedDispatchPublicationForTesting(null);
            close(runtime);
        });
    }

    @Test
    public void testDispatchYieldUnmountsBeforeRedispatch() throws Exception {
        assertDispatchYieldUnmountsBeforeRedispatch(false);
    }

    @Test
    public void testDriverFailureAfterDispatchYieldCompletesWithoutRedispatch() throws Exception {
        assertDriverFailureAfterDispatchYieldCompletesWithoutRedispatch(false);
    }

    @Test
    public void testDriverFailureAfterPreemptionCompletesWithoutRedispatch() throws Exception {
        assertDriverFailureAfterDispatchYieldCompletesWithoutRedispatch(true);
    }

    @Test
    public void testDispatchContextChangesOnlyAcrossAuthorizedMounts() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final ContextYieldTask task = new ContextYieldTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            Assert.assertNull(controller.session.pending.element().request.getDispatchContext());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertSame(TestDispatchContext.INSTANCE, controller.session.pending.element().request.getDispatchContext());
            Assert.assertFalse(task.observedNewContext);
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertNull(controller.session.pending.element().request.getDispatchContext());
            Assert.assertTrue(task.observedNewContext);
            Assert.assertFalse(task.observedRestoredContext);
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertTrue(task.observedRestoredContext);
            Assert.assertEquals(3, controller.ticket.mountContexts.size());
            Assert.assertNull(controller.ticket.mountContexts.get(0));
            Assert.assertSame(TestDispatchContext.INSTANCE, controller.ticket.mountContexts.get(1));
            Assert.assertNull(controller.ticket.mountContexts.get(2));
            close(runtime);
        });
    }

    @Test
    public void testDeniedDirectMountBecomesPendingDemand() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask pendingTask = new CountingTask();

            final Fiber pendingFiber = Objects.requireNonNull(runtime.tryReserveFiber());
            Assert.assertEquals(
                    LaunchResult.LAUNCHED,
                    runtime.launchReservedDirect(
                            pendingFiber,
                            pendingFiber.getReservationEpoch(),
                            pendingTask,
                            pendingTask.getIncarnation()
                    )
            );
            Assert.assertEquals(0, pendingTask.runCount);
            Assert.assertEquals(0, runtime.getQueuedCount());
            Assert.assertEquals(FiberDispatchRoute.DIRECT_PENDING, controller.session.peekRoute());

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.getQueuedCount());
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, pendingTask.runCount);

            controller.session.allowDirect = true;
            final CountingTask inlineTask = new CountingTask();
            final Fiber inlineFiber = Objects.requireNonNull(runtime.tryReserveFiber());
            Assert.assertEquals(
                    LaunchResult.LAUNCHED,
                    runtime.launchReservedDirect(
                            inlineFiber,
                            inlineFiber.getReservationEpoch(),
                            inlineTask,
                            inlineTask.getIncarnation()
                    )
            );
            Assert.assertEquals(1, inlineTask.runCount);
            Assert.assertEquals(0, runtime.getQueuedCount());
            Assert.assertEquals(2, controller.ticket.mountCount);
            Assert.assertEquals(2, controller.ticket.unmountCount);

            close(runtime);
        });
    }

    @Test
    public void testGrantPublicationFailureFailsOnlyTheCurrentDispatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask task = new CountingTask();
            final RuntimeException publicationFailure = new RuntimeException("injected publication failure");

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            final Pending pending = controller.session.removeNext();
            runtime.setBeforeGrantedDispatchPublicationForTesting(() -> {
                throw publicationFailure;
            });
            Assert.assertTrue(pending.request.grant(pending.dispatchEpoch, controller.ticket));
            Assert.assertFalse(pending.request.isPending(pending.dispatchEpoch));
            Assert.assertEquals(1, runtime.getQueuedCount());
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(0, task.runCount);
            Assert.assertSame(publicationFailure, task.error);
            Assert.assertEquals(1, controller.ticket.mountCount);
            Assert.assertEquals(1, controller.ticket.unmountCount);
            Assert.assertFalse(controller.ticket.wasMounted);

            runtime.setBeforeGrantedDispatchPublicationForTesting(null);
            close(runtime);
        });
    }

    @Test
    public void testGrantPublicationFallbackFailureRestoresTheRequest() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask task = new CountingTask();
            final RuntimeException publicationFailure = new RuntimeException("injected publication failure");

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            final Pending pending = controller.session.removeNext();
            runtime.setBeforeGrantedDispatchPublicationForTesting(() -> {
                throw publicationFailure;
            });
            runtime.setRunQueueDepthForTesting(runtime.getRunQueueCapacity());
            final IllegalStateException fallbackFailure = Assert.assertThrows(
                    IllegalStateException.class,
                    () -> pending.request.grant(pending.dispatchEpoch, controller.ticket)
            );
            Assert.assertEquals("fiber ring is full", fallbackFailure.getMessage());
            Assert.assertArrayEquals(new Throwable[]{publicationFailure}, fallbackFailure.getSuppressed());
            Assert.assertTrue(pending.request.isPending(pending.dispatchEpoch));

            runtime.setRunQueueDepthForTesting(0);
            runtime.setBeforeGrantedDispatchPublicationForTesting(null);
            Assert.assertTrue(pending.request.grant(pending.dispatchEpoch, controller.ticket));
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, task.runCount);
            Assert.assertNull(task.error);
            Assert.assertEquals(1, controller.ticket.mountCount);
            Assert.assertEquals(1, controller.ticket.unmountCount);

            close(runtime);
        });
    }

    @Test
    public void testSavedStateSignalReturnsFiberBeforeRedispatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final AtomicInteger steps = new AtomicInteger();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onParked() {
                    signalAxisA(SIGNAL_READY);
                }

                @Override
                protected boolean runStep() {
                    return steps.incrementAndGet() == 2;
                }
            };
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, steps.get());
            Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            Assert.assertEquals(0, runtime.getQueuedCount());
            final Fiber reservation = runtime.tryReserveFiber();
            Assert.assertNotNull(reservation);
            controller.session.grantNext();
            Assert.assertEquals(0, runtime.getQueuedCount());
            runtime.releaseReservedFiber(reservation, reservation.getReservationEpoch());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(2, steps.get());
            Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            close(runtime);
        });
    }

    @Test
    public void testWithheldGrantDoesNotReserveFiber() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask first = new CountingTask();
            final CountingTask second = new CountingTask();
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(first));
            Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            Assert.assertEquals(LaunchResult.ALREADY_OWNED, runtime.launch(first));
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(second));
            controller.session.grantNextMatching(second);
            Assert.assertEquals(1, runtime.getOutstandingTaskCount());
            controller.session.grantNextMatching(first);
            Assert.assertEquals(1, runtime.getOutstandingTaskCount());
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, second.runCount);
            Assert.assertEquals(0, first.runCount);
            Assert.assertEquals(1, controller.session.pending.size());
            Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            controller.session.grantNextMatching(first);
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, first.runCount);
            Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            close(runtime);
        });
    }

    @Test
    public void testInitialWakeAndPostProcessResignalRequireGrant() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(2, controller);

            final CountingTask initialTask = new CountingTask();
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(initialTask));
            Assert.assertEquals(FiberDispatchRoute.REQUEST_RUN, controller.session.peekRoute());
            Assert.assertEquals(0, runtime.getQueuedCount());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, initialTask.runCount);

            final FiberWalWaitQueue wakeQueue = new FiberWalWaitQueue();
            final WaitingTask wakeTask = new WaitingTask(wakeQueue);
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(wakeTask));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, runtime.getParkedFiberCount());
            wakeQueue.fire(1, false);
            Assert.assertEquals(FiberDispatchRoute.REQUEST_RUN, controller.session.peekRoute());
            Assert.assertEquals(0, runtime.getQueuedCount());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(wakeTask.isDone());

            final FiberWalWaitQueue resignalQueue = new FiberWalWaitQueue();
            final WaitingTask resignalTask = new WaitingTask(resignalQueue);
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(resignalTask));
            controller.session.grantNext();
            runtime.setAfterProcessForTesting(() -> {
                runtime.setAfterProcessForTesting(null);
                resignalQueue.fire(1, false);
            });
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(FiberDispatchRoute.POST_PROCESS_RESIGNAL, controller.session.peekRoute());
            Assert.assertEquals(0, runtime.getQueuedCount());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(resignalTask.isDone());

            Assert.assertEquals(5, controller.ticket.mountCount);
            Assert.assertEquals(5, controller.ticket.unmountCount);
            close(runtime);
        });
    }

    @Test
    public void testLaunchCapturesInitialDispatchContext() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final InitialContextTask task = new InitialContextTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task, TestDispatchContext.INSTANCE));
            Assert.assertSame(
                    TestDispatchContext.INSTANCE,
                    controller.session.pending.element().request.getDispatchContext()
            );
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.observedInitialContext);
            Assert.assertSame(TestDispatchContext.INSTANCE, controller.ticket.mountContexts.get(0));

            close(runtime);
        });
    }

    @Test
    public void testMountedTaskYieldsThroughDispatchController() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final DispatchYieldTask task = new DispatchYieldTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(0, runtime.getQueuedCount());
            Assert.assertEquals(FiberDispatchRoute.DISPATCH_YIELD, controller.session.peekRoute());
            Assert.assertEquals(1, task.runCount);
            Assert.assertEquals(0, task.resumeCount);
            Assert.assertFalse(task.isDone());
            Assert.assertEquals(1, controller.ticket.mountCount);
            Assert.assertEquals(1, controller.ticket.unmountCount);

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, task.runCount);
            Assert.assertEquals(1, task.resumeCount);
            Assert.assertTrue(task.isDone());
            Assert.assertEquals(2, controller.ticket.mountCount);
            Assert.assertEquals(2, controller.ticket.unmountCount);

            close(runtime);
        });
    }

    @Test
    public void testMountFailureReleasesTicketWithoutRunningTask() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final RuntimeException failure = new RuntimeException("pre-mount failure");
            final FailingTicket ticket = new FailingTicket(failure);
            final TestController controller = new TestController(ticket);
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask task = new CountingTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(0, task.runCount);
            Assert.assertSame(failure, task.error);
            Assert.assertEquals(1, ticket.mountCount);
            Assert.assertEquals(1, ticket.unmountCount);
            Assert.assertFalse(ticket.wasMounted);

            close(runtime);
        });
    }

    @Test
    public void testParallelCaptureUsesContextSelectedLane() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final ParallelContextTask task = new ParallelContextTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task, ParallelDispatchContext.CONTROL));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertSame(ParallelDispatchContext.PARALLEL, task.capturedContext);

            close(runtime);
        });
    }

    @Test
    public void testOwnedDrainTimeBudgetPreservesDispatchTickets() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = new FiberRuntime(2, 2, 64, 1, controller, FiberWakeSink.NO_OP);
            final FiberRuntime.OwnerContext owner = runtime.getOwnerContext(0);
            final CountingTask first = new CountingTask();
            final CountingTask second = new CountingTask();
            try {
                runtime.activateOwner(owner);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(first));
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(second));
                controller.session.grantAll();
                runtime.setAfterProcessForTesting(() -> {
                    runtime.setAfterProcessForTesting(null);
                    final long startNanos = System.nanoTime();
                    while (System.nanoTime() - startNanos < TimeUnit.MILLISECONDS.toNanos(20)) {
                        Thread.onSpinWait();
                    }
                });

                Assert.assertEquals(1, runtime.drainOwned(owner, 64));
                Assert.assertEquals(1, first.runCount);
                Assert.assertTrue(first.isDone());
                Assert.assertEquals(0, second.runCount);
                Assert.assertFalse(second.isDone());
                Assert.assertEquals(1, controller.ticket.mountCount);
                Assert.assertEquals(1, controller.ticket.unmountCount);
                Assert.assertEquals(1, runtime.getQueuedCount());
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, runtime.getOwnedDrainTimeoutCount());
                Assert.assertEquals(0, runtime.getBudgetExhaustionCount());

                Assert.assertEquals(1, runtime.drainOwned(owner, 64));
                Assert.assertEquals(1, second.runCount);
                Assert.assertTrue(second.isDone());
                Assert.assertEquals(2, controller.ticket.mountCount);
                Assert.assertEquals(2, controller.ticket.unmountCount);
                Assert.assertEquals(0, runtime.getQueuedCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                runtime.setAfterProcessForTesting(null);
                close(runtime);
            }
        });
    }

    @Test
    public void testPinnedCooperativeYieldRestoresMountedStateAndContext() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CooperativePinnedYieldTask task = new CooperativePinnedYieldTask();

            try {
                Assert.assertEquals(
                        LaunchResult.LAUNCHED,
                        runtime.launch(task, TestDispatchContext.INSTANCE)
                );
                controller.session.grantNext();
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertNull(task.error);
                Assert.assertTrue(task.isRefusalObserved);
                Assert.assertTrue(task.isDone());
                Assert.assertTrue(controller.session.pending.isEmpty());
                Assert.assertEquals(1, controller.ticket.mountCount);
                Assert.assertEquals(1, controller.ticket.unmountCount);
                Assert.assertSame(TestDispatchContext.INSTANCE, controller.ticket.mountContexts.get(0));
            } finally {
                close(runtime, 1);
            }
        });
    }

    @Test
    public void testPinnedDispatchYieldRestoresMountedStateAndContext() throws Exception {
        assertPinnedDispatchYieldRestoresMountedStateAndContext(false);
    }

    @Test
    public void testPinnedPreemptionRestoresMountedStateAndContext() throws Exception {
        assertPinnedDispatchYieldRestoresMountedStateAndContext(true);
    }

    @Test
    public void testPreemptionUnmountsBeforeRedispatch() throws Exception {
        assertDispatchYieldUnmountsBeforeRedispatch(true);
    }

    @Test
    public void testQuiesceDrainsPendingAndGatesShutdownCleanup() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(2, controller);
            final CountingTask pendingTask = new CountingTask();
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(pendingTask));
            Assert.assertEquals(1, controller.session.pending.size());

            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final WaitingTask waitingTask = new WaitingTask(waitQueue);
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(waitingTask));
            controller.session.grantNextMatching(waitingTask);
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, runtime.getParkedFiberCount());

            runtime.beginQuiesce();
            Assert.assertEquals(1, controller.session.beginQuiesceCount);
            Assert.assertTrue(controller.session.pending.isEmpty());
            Assert.assertTrue(controller.session.routes.contains(FiberDispatchRoute.SHUTDOWN_CLEANUP));
            drainUntilClosed(runtime);
            runtime.closeAfterDrained();

            Assert.assertEquals(0, pendingTask.runCount);
            Assert.assertTrue(pendingTask.isCancelled());
            Assert.assertTrue(waitingTask.isDone());
        });
    }

    @Test
    public void testRequestEpochRejectsDuplicateAndLateGrant() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final CountingTask task = new CountingTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            final Pending first = controller.session.removeNext();
            Assert.assertTrue(first.request.grant(first.dispatchEpoch, controller.ticket));
            Assert.assertFalse(first.request.grant(first.dispatchEpoch, controller.ticket));
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertNull(first.request.getRoute());
            Assert.assertNull(first.request.getTask());

            task.reopen();
            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            final Pending second = controller.session.removeNext();
            Assert.assertSame(first.request, second.request);
            Assert.assertNotEquals(first.dispatchEpoch, second.dispatchEpoch);
            Assert.assertFalse(first.request.grant(first.dispatchEpoch, controller.ticket));
            Assert.assertTrue(second.request.grant(second.dispatchEpoch, controller.ticket));
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(2, task.runCount);

            close(runtime);
        });
    }

    @Test
    public void testSwitchDispatchContextFallsBackToYieldWhenDirectGrantIsDenied() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final ContextSwitchTask task = new ContextSwitchTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertFalse(task.hasObservedNewContext);
            Assert.assertEquals(1, controller.ticket.unmountCount);
            Assert.assertEquals(FiberDispatchRoute.DIRECT_PENDING, controller.session.peekRoute());
            Assert.assertSame(TestDispatchContext.INSTANCE, controller.session.pending.element().request.getDispatchContext());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertTrue(task.hasObservedNewContext);
            Assert.assertFalse(task.hasObservedRestoredContext);
            Assert.assertEquals(FiberDispatchRoute.DIRECT_PENDING, controller.session.peekRoute());
            Assert.assertNull(controller.session.pending.element().request.getDispatchContext());
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertTrue(task.isDone());
            Assert.assertNull(task.error);
            Assert.assertTrue(task.hasObservedRestoredContext);
            Assert.assertEquals(3, controller.ticket.mountCount);
            Assert.assertEquals(3, controller.ticket.unmountCount);
            Assert.assertNull(controller.ticket.mountContexts.get(0));
            Assert.assertSame(TestDispatchContext.INSTANCE, controller.ticket.mountContexts.get(1));
            Assert.assertNull(controller.ticket.mountContexts.get(2));
            close(runtime);
        });
    }

    @Test
    public void testSwitchDispatchContextInPlaceWhenDirectGrantIsAvailable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final ContextSwitchTask task = new ContextSwitchTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.allowDirect = true;
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));

            Assert.assertTrue(task.isDone());
            Assert.assertNull(task.error);
            Assert.assertTrue(task.hasObservedNewContext);
            Assert.assertTrue(task.hasObservedRestoredContext);
            Assert.assertTrue(controller.session.pending.isEmpty());
            Assert.assertEquals(0, runtime.getQueuedCount());
            Assert.assertEquals(3, controller.ticket.mountCount);
            Assert.assertEquals(3, controller.ticket.unmountCount);
            Assert.assertEquals(3, controller.ticket.mountContexts.size());
            Assert.assertNull(controller.ticket.mountContexts.get(0));
            Assert.assertSame(TestDispatchContext.INSTANCE, controller.ticket.mountContexts.get(1));
            Assert.assertNull(controller.ticket.mountContexts.get(2));
            Assert.assertEquals(3, runtime.getMountCount());
            close(runtime);
        });
    }

    @Test
    public void testSwitchDispatchContextRefusedWhilePinnedRestoresContext() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final PinnedContextSwitchTask task = new PinnedContextSwitchTask();

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.hasObservedRefusal);
            Assert.assertEquals(1, controller.ticket.unmountCount);
            Assert.assertEquals(FiberDispatchRoute.DISPATCH_YIELD, controller.session.peekRoute());
            Assert.assertNull(controller.session.pending.element().request.getDispatchContext());

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.hasResumedAfterRefusal);
            Assert.assertEquals(2, controller.ticket.mountCount);
            Assert.assertEquals(2, controller.ticket.unmountCount);
            close(runtime, 1);
        });
    }

    private static void assertDispatchYieldUnmountsBeforeRedispatch(boolean isPreemption) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final DispatchYieldTask task = new DispatchYieldTask(isPreemption);

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(isPreemption ? FiberDispatchRoute.PREEMPTED : FiberDispatchRoute.DISPATCH_YIELD, controller.session.peekRoute());
            Assert.assertEquals(1, controller.ticket.redispatchCount);
            Assert.assertEquals(1, controller.ticket.completionCount);
            Assert.assertEquals(1, controller.ticket.unmountCount);

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.isDone());
            Assert.assertEquals(1, controller.ticket.redispatchCount);
            Assert.assertEquals(2, controller.ticket.completionCount);
            Assert.assertEquals(2, controller.ticket.unmountCount);

            close(runtime);
        });
    }

    private static void assertDriverFailureAfterDispatchYieldCompletesWithoutRedispatch(boolean isPreemption) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final RuntimeException failure = new RuntimeException("driver failure after dispatch yield");
            final DispatchYieldTask task = new DispatchYieldTask(isPreemption);

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            runtime.setAfterProcessForTesting(() -> {
                runtime.setAfterProcessForTesting(null);
                Assert.assertEquals(1, controller.ticket.unmountCount);
                Assert.assertEquals(0, controller.ticket.completionCount);
                throw failure;
            });
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertEquals(1, task.runCount);
            Assert.assertEquals(0, task.resumeCount);
            Assert.assertSame(failure, task.error);
            Assert.assertEquals(0, controller.ticket.redispatchCount);
            Assert.assertEquals(1, controller.ticket.completionCount);
            Assert.assertEquals(1, controller.ticket.unmountCount);
            Assert.assertTrue(controller.session.pending.isEmpty());
            Assert.assertEquals(0, runtime.getQueuedCount());

            close(runtime);
        });
    }

    private static void assertPinnedDispatchYieldRestoresMountedStateAndContext(boolean isPreemption) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestController controller = new TestController();
            final FiberRuntime runtime = newRuntime(1, controller);
            final PinnedDispatchYieldTask task = new PinnedDispatchYieldTask(isPreemption);

            Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(task));
            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.refusalObserved);
            Assert.assertEquals(FiberDispatchRoute.DISPATCH_YIELD, controller.session.peekRoute());
            Assert.assertNull(controller.session.pending.element().request.getDispatchContext());

            controller.session.grantNext();
            Assert.assertEquals(1, runtime.drain(1));
            Assert.assertTrue(task.resumedAfterRefusal);
            close(runtime, 1);
        });
    }

    private static void close(FiberRuntime runtime) {
        close(runtime, 0);
    }

    private static void close(FiberRuntime runtime, long expectedInlineSuspendViolationCount) {
        runtime.beginQuiesce();
        drainUntilClosed(runtime, expectedInlineSuspendViolationCount);
        runtime.closeAfterDrained();
    }

    private static void drainUntilClosed(FiberRuntime runtime) {
        drainUntilClosed(runtime, 0);
    }

    private static void drainUntilClosed(FiberRuntime runtime, long expectedInlineSuspendViolationCount) {
        final long deadline = System.nanoTime() + 5_000_000_000L;
        while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
            runtime.drain(64);
        }
        Assert.assertTrue(runtime.awaitClosed(deadline));
        Assert.assertEquals(expectedInlineSuspendViolationCount, runtime.getInlineSuspendViolationCount());
    }

    private static FiberRuntime newRuntime(int maxLiveFiberCount, FiberDispatchController controller) {
        return new FiberRuntime(
                maxLiveFiberCount,
                maxLiveFiberCount,
                64,
                0,
                controller,
                FiberWakeSink.NO_OP
        );
    }

    private static class BudgetConsumingTask extends FiberTask {
        private final boolean isBudgetReduced;
        private boolean isQueuedWorkObserved;
        private int remainingAfterFirstConsume;
        private int remainingAfterSecondConsume;
        private int runCount;
        private final FiberRuntime runtime;

        private BudgetConsumingTask(FiberRuntime runtime, boolean isBudgetReduced) {
            this.isBudgetReduced = isBudgetReduced;
            this.runtime = runtime;
        }

        @Override
        protected boolean runStep() {
            runCount++;
            isQueuedWorkObserved = runtime.hasQueuedWorkForCurrentOwner();
            remainingAfterFirstConsume = runtime.consumeCurrentMountBudget();
            if (isBudgetReduced) {
                runtime.updateConfiguration(2, 2, 2);
            }
            remainingAfterSecondConsume = runtime.consumeCurrentMountBudget();
            return true;
        }
    }

    private static class CooperativePinnedYieldTask extends FiberTask {
        private Throwable error;
        private boolean isRefusalObserved;

        @Override
        protected void onError(Throwable th) {
            error = th;
        }

        @Override
        protected boolean runStep() {
            Assert.assertSame(TestDispatchContext.INSTANCE, Fiber.getDispatchContext());
            Continuation.pin();
            try {
                Assert.assertFalse(Fiber.yieldCooperatively());
                Assert.assertSame(TestDispatchContext.INSTANCE, Fiber.getDispatchContext());
            } finally {
                Continuation.unpin();
            }
            isRefusalObserved = true;
            return true;
        }
    }

    private static class CooperativePollTask extends FiberTask {
        private boolean isRemountReported;

        @Override
        protected boolean runStep() {
            isRemountReported = Fiber.pollMountedDispatchTicketAndCheckYield();
            return true;
        }
    }

    private static class CooperativePollYieldTicket extends TestTicket {
        private boolean isFirstPoll = true;
        private int pollCount;

        @Override
        public void onCooperativePoll() {
            pollCount++;
            if (isFirstPoll) {
                isFirstPoll = false;
                Assert.assertTrue(Fiber.yieldForDispatch());
            }
        }
    }

    private static class CooperativeYieldTask extends FiberTask {
        private boolean isResumed;

        @Override
        protected boolean runStep() {
            Assert.assertNull(Fiber.getDispatchContext());
            Assert.assertFalse(Fiber.pollMountedDispatchTicketAndCheckYield());
            Assert.assertTrue(Fiber.yieldCooperatively());
            Assert.assertNull(Fiber.getDispatchContext());
            isResumed = true;
            return true;
        }
    }

    private static class CountingTask extends FiberTask {
        private Throwable error;
        private int runCount;

        @Override
        protected void onError(Throwable th) {
            error = th;
        }

        @Override
        protected boolean runStep() {
            runCount++;
            return true;
        }
    }

    private static class ContextSwitchTask extends FiberTask {
        private Throwable error;
        private boolean hasObservedNewContext;
        private boolean hasObservedRestoredContext;

        @Override
        protected void onError(Throwable th) {
            error = th;
        }

        @Override
        protected boolean runStep() {
            Assert.assertNull(Fiber.getDispatchContext());
            Assert.assertTrue(Fiber.switchDispatchContext(TestDispatchContext.INSTANCE));
            hasObservedNewContext = Fiber.getDispatchContext() == TestDispatchContext.INSTANCE;
            Assert.assertTrue(Fiber.switchDispatchContext(null));
            hasObservedRestoredContext = Fiber.getDispatchContext() == null;
            return true;
        }
    }

    private static class ContextYieldTask extends FiberTask {
        private boolean observedNewContext;
        private boolean observedRestoredContext;

        @Override
        protected boolean runStep() {
            Assert.assertNull(Fiber.getDispatchContext());
            Assert.assertTrue(Fiber.yieldForDispatch(TestDispatchContext.INSTANCE));
            observedNewContext = Fiber.getDispatchContext() == TestDispatchContext.INSTANCE;
            Assert.assertTrue(Fiber.yieldForDispatch(null));
            observedRestoredContext = Fiber.getDispatchContext() == null;
            return true;
        }
    }

    private static class DispatchYieldTask extends FiberTask {
        private final boolean isPreemption;
        private Throwable error;
        private int resumeCount;
        private int runCount;

        private DispatchYieldTask() {
            this(false);
        }

        private DispatchYieldTask(boolean isPreemption) {
            this.isPreemption = isPreemption;
        }

        @Override
        protected void onError(Throwable th) {
            error = th;
        }

        @Override
        protected boolean runStep() {
            runCount++;
            Assert.assertTrue(isPreemption ? Fiber.yieldForPreemption() : Fiber.yieldForDispatch());
            resumeCount++;
            return true;
        }
    }

    private static class FailingTicket extends TestTicket {
        private final RuntimeException failure;

        private FailingTicket(RuntimeException failure) {
            this.failure = failure;
        }

        @Override
        public void onMount(FiberDispatchRequest request) {
            super.onMount(request);
            throw failure;
        }
    }

    private static class InitialContextTask extends FiberTask {
        private boolean observedInitialContext;

        @Override
        protected boolean runStep() {
            observedInitialContext = Fiber.getDispatchContext() == TestDispatchContext.INSTANCE;
            return true;
        }
    }

    private static class Pending {
        private final long dispatchEpoch;
        private final FiberDispatchRequest request;
        private final FiberDispatchRoute route;
        private final FiberTask task;

        private Pending(FiberDispatchRequest request) {
            this.dispatchEpoch = request.getDispatchEpoch();
            this.request = request;
            this.route = Objects.requireNonNull(request.getRoute());
            this.task = request.getTask();
        }
    }

    private enum ParallelDispatchContext implements FiberDispatchContext {
        CONTROL {
            @Override
            public FiberDispatchContext getParallelDispatchContext() {
                return PARALLEL;
            }
        },
        PARALLEL
    }

    private static class ParallelContextTask extends FiberTask {
        private FiberDispatchContext capturedContext;

        @Override
        protected boolean runStep() {
            capturedContext = Fiber.captureParallelDispatchContext();
            return true;
        }
    }

    private static class PinnedContextSwitchTask extends FiberTask {
        private boolean hasObservedRefusal;
        private boolean hasResumedAfterRefusal;

        @Override
        protected boolean runStep() {
            Continuation.pin();
            try {
                Assert.assertFalse(Fiber.switchDispatchContext(TestDispatchContext.INSTANCE));
                hasObservedRefusal = true;
                Assert.assertNull(Fiber.getDispatchContext());
            } finally {
                Continuation.unpin();
            }
            Assert.assertTrue(Fiber.yieldForDispatch());
            hasResumedAfterRefusal = true;
            return true;
        }
    }

    private static class PinnedDispatchYieldTask extends FiberTask {
        private final boolean isPreemption;
        private boolean refusalObserved;
        private boolean resumedAfterRefusal;

        private PinnedDispatchYieldTask(boolean isPreemption) {
            this.isPreemption = isPreemption;
        }

        @Override
        protected boolean runStep() {
            Continuation.pin();
            try {
                Assert.assertFalse(isPreemption ? Fiber.yieldForPreemption() : Fiber.yieldForDispatch(TestDispatchContext.INSTANCE));
                refusalObserved = true;
                Assert.assertNull(Fiber.getDispatchContext());
            } finally {
                Continuation.unpin();
            }
            Assert.assertTrue(Fiber.yieldForDispatch());
            resumedAfterRefusal = true;
            return true;
        }
    }

    private enum TestDispatchContext implements FiberDispatchContext {
        INSTANCE
    }

    private static class TestController implements FiberDispatchController {
        private TestSession session;
        private final TestTicket ticket;

        private TestController() {
            this(new TestTicket());
        }

        private TestController(TestTicket ticket) {
            this.ticket = ticket;
        }

        @Override
        public FiberDispatchSession openSession(FiberRuntime runtime) {
            if (session != null) {
                throw new IllegalStateException("test controller supports one runtime");
            }
            return session = new TestSession(ticket);
        }
    }

    private static class TestSession implements FiberDispatchSession {
        private boolean allowDirect;
        private int beginQuiesceCount;
        private boolean isDraining;
        private final ArrayDeque<Pending> pending = new ArrayDeque<>();
        private RuntimeException requestFailure;
        private final List<FiberDispatchRoute> routes = new ArrayList<>();
        private final TestTicket ticket;

        private TestSession(TestTicket ticket) {
            this.ticket = ticket;
        }

        @Override
        public synchronized void beginQuiesce() {
            beginQuiesceCount++;
            isDraining = true;
            grantAll();
        }

        @Override
        public synchronized void completeDispatch(
                FiberDispatchRequest request,
                FiberDispatchTicket ticket,
                long completedEpoch,
                boolean wasMounted,
                boolean isRedispatch
        ) {
            if (ticket == this.ticket) {
                Assert.assertTrue(this.ticket.unmountCount > this.ticket.completionCount);
                this.ticket.completionCount++;
                if (isRedispatch) {
                    Assert.assertTrue(wasMounted);
                    Assert.assertTrue(request.getDispatchEpoch() > completedEpoch);
                    this.ticket.redispatchCount++;
                }
            }
            FiberDispatchSession.super.completeDispatch(request, ticket, completedEpoch, wasMounted, isRedispatch);
        }

        private void grantAll() {
            Pending pending;
            while ((pending = this.pending.poll()) != null) {
                Assert.assertTrue(pending.request.grant(pending.dispatchEpoch, ticket));
            }
        }

        private synchronized void grantNext() {
            final Pending pending = removeNext();
            Assert.assertTrue(pending.request.grant(pending.dispatchEpoch, ticket));
        }

        private synchronized void grantNextMatching(FiberTask task) {
            final int pendingCount = pending.size();
            for (int i = 0; i < pendingCount; i++) {
                final Pending candidate = pending.remove();
                if (candidate.task == task) {
                    Assert.assertTrue(candidate.request.grant(candidate.dispatchEpoch, ticket));
                    return;
                }
                pending.add(candidate);
            }
            Assert.fail("matching dispatch request not found");
        }

        @Override
        public synchronized boolean isQuiesced() {
            return isDraining && pending.isEmpty();
        }

        private synchronized FiberDispatchRoute peekRoute() {
            return pending.element().route;
        }

        @Override
        public synchronized void progressQuiesce() {
            grantAll();
        }

        private synchronized Pending removeNext() {
            return pending.remove();
        }

        @Override
        public synchronized void requestDispatch(FiberDispatchRequest request) {
            routes.add(Objects.requireNonNull(request.getRoute()));
            if (requestFailure != null) {
                throw requestFailure;
            }
            final Pending pending = new Pending(request);
            if (isDraining) {
                Assert.assertTrue(request.grant(pending.dispatchEpoch, ticket));
            } else {
                this.pending.add(pending);
            }
        }

        @Override
        public synchronized FiberDispatchTicket tryDispatchDirect(FiberDispatchRequest request) {
            return allowDirect ? ticket : null;
        }
    }

    private static class TestTicket implements FiberDispatchTicket {
        private int completionCount;
        private final List<FiberDispatchContext> mountContexts = new ArrayList<>();
        protected int mountCount;
        private int redispatchCount;
        protected int unmountCount;
        protected boolean wasMounted;

        @Override
        public void onMount(FiberDispatchRequest request) {
            mountCount++;
            mountContexts.add(request.getDispatchContext());
        }

        @Override
        public void onUnmount(FiberDispatchRequest request, boolean wasMounted) {
            unmountCount++;
            this.wasMounted = wasMounted;
        }

    }

    private static class WaitingTask extends FiberTask {
        private final FiberWalWaitQueue waitQueue;

        private WaitingTask(FiberWalWaitQueue waitQueue) {
            this.waitQueue = waitQueue;
        }

        @Override
        protected boolean runStep() {
            final Fiber fiber = Objects.requireNonNull(Fiber.current());
            final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
            final long token = fiber.beginWaitBuild(1);
            FiberWalWaitRegistration registration = null;
            try {
                registration = coordinator.acquireWal(token, 1);
                if (registration.register(waitQueue) != SourceRegistrationResult.ACCEPTED) {
                    throw new IllegalStateException("wait registration failed");
                }
                final int reason = fiber.suspendWait(token);
                registration.cancel();
                if (reason != FiberWaitCoordinator.REASON_WAL) {
                    throw new IllegalStateException("unexpected wait reason");
                }
                return true;
            } catch (RuntimeException | Error th) {
                if (registration != null) {
                    registration.cancel();
                }
                coordinator.abort(token);
                coordinator.consume(token);
                throw th;
            }
        }
    }
}
