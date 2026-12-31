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

package io.questdb.test.cairo.wal.seq;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.wal.seq.WalTxnFiberWait;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class WalTxnFiberWaitTest extends AbstractCairoTest {

    @Test
    public void testParkEventCheckCancellationFalseIgnoresPreAndInFlightCancel() throws Exception {
        assertMemoryLeak(() -> {
            final FiberEventWaitQueue queue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
            final AtomicLong wakeSeq = new AtomicLong();
            final FiberCancellationSignal signal = new FiberCancellationSignal();
            final long generation = signal.getGeneration();
            final CancellationBinding.Source preCancelledSource = new TestCancellationSource(signal, generation);
            signal.cancel();

            final AtomicBoolean parkedResult = new AtomicBoolean();
            final AtomicReference<Throwable> thrown = new AtomicReference<>();
            final FiberRuntime runtime = new FiberRuntime(4, 4);
            try {
                final FiberTask task = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterCancellationSource(preCancelledSource);
                        SuspensionScope.enterCancellationSignal(signal, generation);
                        try {
                            parkedResult.set(WalTxnFiberWait.parkEvent(engine, queue, wakeSeq::get, 0L, 5_000L, false));
                        } catch (Throwable th) {
                            thrown.set(th);
                        } finally {
                            SuspensionScope.enterCancellationSource(null);
                            SuspensionScope.restoreCancellationSignal(null, CancellationBinding.NO_GENERATION);
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertNull("checkCancellation=false must ignore pre-cancelled signal", thrown.get());
                Assert.assertEquals("fiber must park despite pre-cancelled signal", 1, runtime.getParkedFiberCount());

                // Triggering cancel again while parked must not wake or abort the fiber.
                signal.cancel();
                Assert.assertEquals(0, runtime.drain(1));
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                // Firing the event queue wakes the fiber cleanly with no exception.
                wakeSeq.incrementAndGet();
                queue.fireAll();
                drainFiberTask(runtime, task);
                Assert.assertNull(thrown.get());
                Assert.assertTrue(parkedResult.get());
            } finally {
                closeFiberRuntime(runtime);
            }
        });
    }

    @Test
    public void testParkEventCheckCancellationTrueThrowsOnPreCancelInFlightCancelAndRaceWithWakeSeq() throws Exception {
        assertMemoryLeak(() -> {
            final FiberEventWaitQueue queue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
            final FiberRuntime runtime = new FiberRuntime(4, 4);
            try {
                // 1. Pre-cancelled signal throws immediately without parking.
                final FiberCancellationSignal preSignal = new FiberCancellationSignal();
                final long preGen = preSignal.getGeneration();
                preSignal.cancel();
                final AtomicReference<Throwable> preThrown = new AtomicReference<>();
                final FiberTask preTask = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterCancellationSignal(preSignal, preGen);
                        try {
                            WalTxnFiberWait.parkEvent(engine, queue, () -> 0L, 0L, 5_000L, true);
                        } catch (Throwable th) {
                            preThrown.set(th);
                        } finally {
                            SuspensionScope.restoreCancellationSignal(null, CancellationBinding.NO_GENERATION);
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(preTask));
                drainFiberTask(runtime, preTask);
                Assert.assertTrue("pre-cancel must throw CairoException.queryCancelled",
                        preThrown.get() instanceof CairoException ce && ce.isInterruption());

                // 2. In-flight cancel wakes parked fiber and throws queryCancelled.
                final FiberCancellationSignal liveSignal = new FiberCancellationSignal();
                final long liveGen = liveSignal.getGeneration();
                final AtomicReference<Throwable> liveThrown = new AtomicReference<>();
                final FiberTask liveTask = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterCancellationSignal(liveSignal, liveGen);
                        try {
                            WalTxnFiberWait.parkEvent(engine, queue, () -> 0L, 0L, 5_000L, true);
                        } catch (Throwable th) {
                            liveThrown.set(th);
                        } finally {
                            SuspensionScope.restoreCancellationSignal(null, CancellationBinding.NO_GENERATION);
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(liveTask));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(1, runtime.getParkedFiberCount());
                liveSignal.cancel();
                drainFiberTask(runtime, liveTask);
                Assert.assertTrue("in-flight cancel must throw CairoException.queryCancelled",
                        liveThrown.get() instanceof CairoException ce && ce.isInterruption());

                // 3. Cancel trips between armCancellation and wakeSeqSupplier != observedSeq re-check:
                //    preferPendingCancel must surface cancellation rather than silently returning true.
                final FiberCancellationSignal raceSignal = new FiberCancellationSignal();
                final long raceGen = raceSignal.getGeneration();
                final AtomicReference<Throwable> raceThrown = new AtomicReference<>();
                final FiberTask raceTask = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        SuspensionScope.enterCancellationSignal(raceSignal, raceGen);
                        try {
                            WalTxnFiberWait.parkEvent(engine, queue, () -> {
                                raceSignal.cancel();
                                return 1L;
                            }, 0L, 5_000L, true);
                        } catch (Throwable th) {
                            raceThrown.set(th);
                        } finally {
                            SuspensionScope.restoreCancellationSignal(null, CancellationBinding.NO_GENERATION);
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(raceTask));
                drainFiberTask(runtime, raceTask);
                Assert.assertTrue("cancel racing with wakeSeq advance must throw CairoException.queryCancelled",
                        raceThrown.get() instanceof CairoException ce && ce.isInterruption());
            } finally {
                closeFiberRuntime(runtime);
            }
        });
    }

    @Test
    public void testParkEventReturnsImmediatelyWhenWakeSeqAlreadyAdvancedAndFalseOffFiber() throws Exception {
        assertMemoryLeak(() -> {
            final FiberEventWaitQueue queue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
            // Off-fiber returns false immediately.
            Assert.assertFalse(WalTxnFiberWait.parkEvent(engine, queue, () -> 0L, 0L, 50L, false));
            Assert.assertFalse(WalTxnFiberWait.parkTimer(engine, 1L));

            final AtomicBoolean earlyResult = new AtomicBoolean();
            final AtomicBoolean checkFalseResult = new AtomicBoolean();
            final FiberRuntime runtime = new FiberRuntime(4, 4);
            try {
                final FiberTask task = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        earlyResult.set(WalTxnFiberWait.parkEvent(engine, queue, () -> 7L, 6L, 5_000L, true));
                        checkFalseResult.set(WalTxnFiberWait.parkEvent(engine, queue, () -> 9L, 8L, 5_000L, false));
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertEquals("wakeSeq != observedSeq must return without suspending", 1, runtime.drain(1));
                Assert.assertTrue(task.isDone());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertTrue(earlyResult.get());
                Assert.assertTrue(checkFalseResult.get());
            } finally {
                closeFiberRuntime(runtime);
            }
        });
    }

    private static void closeFiberRuntime(FiberRuntime runtime) {
        runtime.beginQuiesce();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
            runtime.drain(16);
            Thread.onSpinWait();
        }
        Assert.assertTrue(runtime.awaitClosed(deadline));
        runtime.closeAfterDrained();
    }

    private static void drainFiberTask(FiberRuntime runtime, FiberTask task) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!task.isDone() && System.nanoTime() < deadline) {
            if (runtime.drain(16) == 0) {
                Thread.onSpinWait();
            }
        }
        Assert.assertTrue("fiber task did not complete within timeout", task.isDone());
    }

    private static final class TestCancellationSource implements CancellationBinding.Source {
        private final long generation;
        private final FiberCancellationSignal signal;

        private TestCancellationSource(FiberCancellationSignal signal, long generation) {
            this.signal = signal;
            this.generation = generation;
        }

        @Override
        public void copyCancelledFlagTo(CancellationBinding binding) {
            binding.set(signal, generation);
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            if (signal.isCancelled(generation)) {
                throw CairoException.queryCancelled();
            }
        }
    }
}
