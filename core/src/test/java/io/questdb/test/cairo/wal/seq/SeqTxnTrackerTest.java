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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableWriterPressureControlImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.FiberWalWaitRegistration;
import io.questdb.mp.continuation.SourceRegistrationResult;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class SeqTxnTrackerTest {
    private static final Log LOG = LogFactory.getLog(SeqTxnTrackerTest.class);
    private static final int PRIOR_FRESH = 2;
    private static final int PRIOR_RUNNING = 1;
    private static final int PRIOR_SUSPENDED = 0;
    private static final int PROGRESS_DIRTY_ONLY = 1;
    private static final int PROGRESS_NONE = 2;
    private static final int PROGRESS_RESET = 3;
    private static final int PROGRESS_WRITER = 0;

    @Test
    public void testApplyProgressKeepsOperatorSuspension() throws Exception {
        // SUSPEND WAL sets the hard flag, then the suspended state, and only RESUME WAL lifts them. An
        // apply that passed the hard-suspension check before SUSPEND landed still reports its progress
        // through updateWriterTxns, which must not take the table out of the suspended state while the
        // hard flag stands. Progress still clears a suspension a failed apply left (no hard flag): that
        // is how a table that auto-resumed on restart stops reporting itself suspended.
        TestUtils.assertMemoryLeak(() -> {
            final String[] priorNames = {"suspended", "running", "fresh"};
            final String[] progressNames = {"writerTxn advances", "only dirtyWriterTxn advances", "none", "reset to UNINITIALIZED"};
            for (int hard = 0; hard < 2; hard++) {
                final boolean isHard = hard == 1;
                for (int progress = PROGRESS_WRITER; progress <= PROGRESS_RESET; progress++) {
                    for (int prior = PRIOR_SUSPENDED; prior <= PRIOR_FRESH; prior++) {
                        final String row = "[hard=" + isHard + ", progress=" + progressNames[progress] + ", prior=" + priorNames[prior] + ']';
                        final SeqTxnTracker tracker = createSeqTracker();
                        if (prior != PRIOR_FRESH) {
                            tracker.initTxns(1, 5, false);
                        }
                        if (prior == PRIOR_SUSPENDED) {
                            tracker.setSuspended(ErrorTag.DISK_FULL, "manual halt");
                        }
                        tracker.setHardSuspended(isHard);
                        final long prevWriterTxn = tracker.getWriterTxn();
                        // initTxns does not set dirtyWriterTxn, so every tracker starts it at 0.
                        final long prevDirtyWriterTxn = 0;
                        final long writerTxn;
                        final long dirtyWriterTxn;
                        switch (progress) {
                            case PROGRESS_WRITER -> {
                                writerTxn = 3;
                                dirtyWriterTxn = 3;
                            }
                            case PROGRESS_DIRTY_ONLY -> {
                                writerTxn = prevWriterTxn;
                                dirtyWriterTxn = prevDirtyWriterTxn + 2;
                            }
                            case PROGRESS_NONE -> {
                                writerTxn = prevWriterTxn;
                                dirtyWriterTxn = prevDirtyWriterTxn;
                            }
                            default -> {
                                writerTxn = SeqTxnTracker.UNINITIALIZED_TXN;
                                dirtyWriterTxn = SeqTxnTracker.UNINITIALIZED_TXN;
                            }
                        }
                        final boolean isAdvanced = writerTxn > prevWriterTxn || dirtyWriterTxn > prevDirtyWriterTxn;
                        final boolean wasSuspended = tracker.isSuspended();
                        final long seqTxn = tracker.getSeqTxn();

                        assertEquals(row + " notify the apply job", writerTxn < seqTxn, tracker.updateWriterTxns(writerTxn, dirtyWriterTxn));

                        final boolean isSuspendedExpected = wasSuspended && (isHard || !isAdvanced);
                        assertEquals(row + " suspended", isSuspendedExpected, tracker.isSuspended());
                        assertEquals(row + " hard flag", isHard, tracker.isHardSuspended());
                        assertEquals(row + " writerTxn", writerTxn, tracker.getWriterTxn());
                        if (isSuspendedExpected) {
                            assertEquals(row + " tag", ErrorTag.DISK_FULL, tracker.getErrorTag());
                            assertEquals(row + " message", "manual halt", tracker.getErrorMessage());
                        }

                        // A waiter for a txn no apply reaches ends at once on a suspended table, and keeps
                        // waiting on a running one.
                        final FiberTarget target = new FiberTarget();
                        final FiberWaitCoordinator coordinator = new FiberWaitCoordinator(target);
                        final long token = coordinator.beginBuild(1);
                        final FiberWalWaitRegistration registration = coordinator.acquireWal(token, 100);
                        assertSame(row, SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
                        assertTrue(row, coordinator.seal(token));
                        assertEquals(row + " waiter fired", isSuspendedExpected, coordinator.isFired(token));
                        if (!isSuspendedExpected) {
                            assertTrue(row, registration.cancel());
                            assertTrue(row, coordinator.abort(token));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testConcurrentInitTxns() throws Exception {
        LOG.info().$("testConcurrentInitTxns").$();
        TestUtils.assertMemoryLeak(() -> {
            final int threads = 4;

            final SeqTxnTracker tracker = createSeqTracker();
            assertFalse(tracker.isInitialised());

            final CyclicBarrier startBarrier = new CyclicBarrier(threads);
            final SOCountDownLatch doneLatch = new SOCountDownLatch(threads);
            final AtomicInteger successes = new AtomicInteger();
            final AtomicInteger errors = new AtomicInteger();

            for (int i = 0; i < threads; i++) {
                int finalI = i;
                new Thread(() -> {
                    try {
                        startBarrier.await();
                        if (tracker.initTxns(1, 2 + finalI, false)) {
                            successes.incrementAndGet();
                        }
                        doneLatch.countDown();
                    } catch (Throwable th) {
                        th.printStackTrace(System.out);
                        errors.incrementAndGet();
                    }
                }).start();
            }

            doneLatch.await();

            assertEquals(0, errors.get());
            assertEquals(threads, successes.get());

            assertEquals(1, tracker.getWriterTxn());
            assertEquals(1 + threads, tracker.getSeqTxn());
            assertFalse(tracker.isSuspended());
        });
    }

    @Test
    public void testConcurrentNotifyOnCheck() throws Exception {
        LOG.info().$("testConcurrentNotifyOnCheck").$();
        TestUtils.assertMemoryLeak(() -> {
            final int threads = 4;

            final SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(1, 1, false);
            assertTrue(tracker.isInitialised());

            final CyclicBarrier startBarrier = new CyclicBarrier(threads);
            final SOCountDownLatch doneLatch = new SOCountDownLatch(threads);
            final AtomicInteger successes = new AtomicInteger();
            final AtomicInteger errors = new AtomicInteger();

            for (int i = 0; i < threads; i++) {
                int finalI = i;
                new Thread(() -> {
                    try {
                        startBarrier.await();
                        if (tracker.notifyOnCheck(2 + finalI)) {
                            successes.incrementAndGet();
                        }
                        doneLatch.countDown();
                    } catch (Throwable th) {
                        th.printStackTrace(System.out);
                        errors.incrementAndGet();
                    }
                }).start();
            }

            doneLatch.await();

            assertEquals(0, errors.get());
            assertEquals(threads, successes.get());

            assertEquals(1, tracker.getWriterTxn());
            assertEquals(1 + threads, tracker.getSeqTxn());
            assertFalse(tracker.isSuspended());
        });
    }

    @Test
    public void testConcurrentNotifyOnCommit() throws Exception {
        LOG.info().$("testConcurrentNotifyOnCommit").$();
        TestUtils.assertMemoryLeak(() -> {
            final int threads = 4;

            final SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(1, 1, false);
            assertTrue(tracker.isInitialised());

            final CyclicBarrier startBarrier = new CyclicBarrier(threads);
            final SOCountDownLatch doneLatch = new SOCountDownLatch(threads);
            final AtomicInteger successes = new AtomicInteger();
            final AtomicInteger errors = new AtomicInteger();

            for (int i = 0; i < threads; i++) {
                int finalI = i;
                new Thread(() -> {
                    try {
                        startBarrier.await();
                        if (tracker.notifyOnCommit(2 + finalI)) {
                            successes.incrementAndGet();
                        }
                        doneLatch.countDown();
                    } catch (Throwable th) {
                        th.printStackTrace(System.out);
                        errors.incrementAndGet();
                    }
                }).start();
            }

            doneLatch.await();

            assertEquals(0, errors.get());
            assertEquals(1, successes.get());

            assertEquals(1, tracker.getWriterTxn());
            assertEquals(1 + threads, tracker.getSeqTxn());
            assertFalse(tracker.isSuspended());
        });
    }

    @Test
    public void testMemoryPressureLevels() {
        final var pressureControl = createPressureControl();
        assertEquals("initial memory pressure level", 0, pressureControl.getMemoryPressureLevel());
        pressureControl.updateInflightPartitions(2);
        pressureControl.onOutOfMemory();
        assertEquals("memory pressure level after one OOM", 1, pressureControl.getMemoryPressureLevel());
        pressureControl.onOutOfMemory();
        assertEquals("memory pressure level after two OOMs", 2, pressureControl.getMemoryPressureLevel());
    }

    @Test
    public void testMemoryPressureRegulationEasesOffOnSuccess() {
        final var pressureControl = createPressureControl();
        pressureControl.updateInflightPartitions(16);
        pressureControl.onOutOfMemory();
        assertEquals(4, pressureControl.getMemoryPressureRegulationValue());
        pressureControl.onEnoughMemory();
        assertEquals(16, pressureControl.getMemoryPressureRegulationValue());
    }

    @Test
    public void testMemoryPressureRegulationGivesUpEventually() {
        final var pressureControl = createPressureControl();
        int maxFailuresToGiveUp = 10;

        for (int i = 0; i < maxFailuresToGiveUp; i++) {
            pressureControl.onOutOfMemory();
            if (!pressureControl.isReadyToProcess()) {
                return;
            }
        }
        fail("Did not signal to give up even after " + maxFailuresToGiveUp + " failures");
    }

    @Test
    public void testMemoryPressureRegulationIntroducesBackoff() {
        var fixedClock = new MillisecondClock() {
            private long time = 0;

            public void advanceTimeBy(long millis) {
                time += millis;
            }

            @Override
            public long getTicks() {
                return time;
            }
        };

        CairoConfiguration configuration = getConfiguration(fixedClock);

        final var pressureControl = new TableWriterPressureControlImpl(configuration);

        pressureControl.onOutOfMemory();
        assertFalse(pressureControl.isReadyToProcess());

        fixedClock.advanceTimeBy(4000);
        assertTrue(pressureControl.isReadyToProcess());
    }

    @Test
    public void testMemoryPressureRegulationKeepsBackingOff() {
        var fixedClock = new MillisecondClock() {
            private long time = 0;

            @Override
            public long getTicks() {
                return time;
            }
        };
        CairoConfiguration configuration = getConfiguration(fixedClock);
        final var pressureControl = new TableWriterPressureControlImpl(configuration);
        // Each apply of one partition and one transaction fails, more times than the five backoffs after
        // which the control used to report the table ready at once
        for (int failure = 1; failure <= 10; failure++) {
            pressureControl.onOutOfMemory();
            assertFalse("failure " + failure, pressureControl.isReadyToProcess());
            assertEquals(2, pressureControl.getMemoryPressureLevel());
            fixedClock.time += configuration.getWriteBackOffTimeoutOnMemPressureMs();
            assertTrue("failure " + failure, pressureControl.isReadyToProcess());
        }
        assertTrue(pressureControl.onEnoughMemory());
        assertEquals(1, pressureControl.getMemoryPressureLevel());
        assertEquals(1, pressureControl.getMemoryPressureRegulationValue());
    }

    @Test
    public void testMemoryPressureRegulationRecoversWithFewPartitions() {
        for (int partitions = 1; partitions <= 3; partitions++) {
            final var pressureControl = createPressureControl();
            pressureControl.updateInflightPartitions(partitions);
            pressureControl.updateInflightTxnBlockLength(2, 518);
            pressureControl.onOutOfMemory();
            assertEquals(1, pressureControl.getMemoryPressureLevel());
            for (long limit = 4; limit < Integer.MAX_VALUE; limit *= 4) {
                assertTrue(pressureControl.onEnoughMemory());
                assertEquals(limit, pressureControl.getMemoryPressureRegulationValue());
            }
            assertTrue(pressureControl.onEnoughMemory());
            assertEquals("partitions=" + partitions, 0, pressureControl.getMemoryPressureLevel());
        }
    }

    @Test
    public void testMemoryPressureRegulationReducesParallelism() {
        final var tracker = createPressureControl();
        int expectedParallelism = 16;
        tracker.updateInflightPartitions(expectedParallelism);
        while (true) {
            tracker.onOutOfMemory();
            expectedParallelism /= 4;
            if (expectedParallelism < 1) {
                break;
            }
            tracker.updateInflightPartitions(expectedParallelism);
            assertEquals(expectedParallelism, tracker.getMemoryPressureRegulationValue());
        }
    }

    @Test
    public void testStickySuspensionSurvivesApplyProgressAndPreservesNonStickySuspensions() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1. Fresh tracker: sticky suspension fires waiters and survives initTxns, no-op apply,
            //    writerTxn progress, dirtyWriterTxn progress, and republisher reset to UNINITIALIZED_TXN.
            final SeqTxnTracker tracker = createSeqTracker();
            final FiberTarget target = new FiberTarget();
            final FiberWaitCoordinator coordinator = new FiberWaitCoordinator(target);
            final long waitToken = coordinator.beginBuild(1);
            final FiberWalWaitRegistration registration = coordinator.acquireWal(waitToken, 100);
            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
            assertTrue(coordinator.seal(waitToken));
            assertFalse(coordinator.isFired(waitToken));

            assertTrue(tracker.trySetSuspendedSticky(false, ErrorTag.NONE, "external guard"));
            assertTrue(coordinator.isFired(waitToken));
            assertEquals(FiberWaitCoordinator.REASON_WAL, target.reason);
            assertTrue(tracker.isSuspended());
            assertTrue(tracker.isStickySuspended());
            assertFalse(tracker.isHardSuspended());
            assertEquals("external guard", tracker.getErrorMessage());

            // initTxns + no-op apply (dirtyWriterTxn 0 -> 1)
            tracker.initTxns(1, 5, false);
            assertTrue(tracker.isSuspended());
            assertTrue(tracker.updateWriterTxns(1, 1));
            assertTrue(tracker.isSuspended());
            assertTrue(tracker.isStickySuspended());

            // Real progress (writerTxn 1 -> 3, dirtyWriterTxn 1 -> 4)
            assertTrue(tracker.updateWriterTxns(3, 4));
            assertTrue(tracker.isSuspended());
            assertEquals(3, tracker.getWriterTxn());
            assertEquals("external guard", tracker.getErrorMessage());

            // Republisher reset (-1, -1) followed by re-init and progress
            assertTrue(tracker.updateWriterTxns(SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN));
            assertTrue(tracker.isSuspended());
            assertFalse(tracker.updateWriterTxns(5, 5));
            assertTrue(tracker.isSuspended());
            assertEquals(5, tracker.getWriterTxn());

            // Updating an existing sticky suspension succeeds without bouncing suspended state
            assertTrue(tracker.trySetSuspendedSticky(false, ErrorTag.NONE, "external guard updated"));
            assertTrue(tracker.isSuspended());
            assertTrue(tracker.isStickySuspended());
            assertEquals("external guard updated", tracker.getErrorMessage());

            // setUnsuspended clears both suspendedState and stickySuspended
            tracker.setUnsuspended();
            assertFalse(tracker.isSuspended());
            assertFalse(tracker.isStickySuspended());
            assertEquals("", tracker.getErrorMessage());

            // 2. Auto-recovered non-hard apply failure (ErrorTag != NONE cleared by updateWriterTxns)
            //    must not block a subsequent sticky suspension on the now-running table.
            tracker.setSuspended(ErrorTag.DISK_FULL, "transient disk full");
            assertTrue(tracker.isSuspended());
            assertFalse(tracker.isStickySuspended());
            assertFalse(tracker.trySetSuspendedSticky(false, ErrorTag.NONE, "must preserve active error"));
            assertEquals(ErrorTag.DISK_FULL, tracker.getErrorTag());
            assertEquals("transient disk full", tracker.getErrorMessage());

            assertFalse(tracker.updateWriterTxns(6, 6));
            assertFalse(tracker.isSuspended());
            assertEquals(ErrorTag.NONE, tracker.getErrorTag());
            assertEquals("", tracker.getErrorMessage());

            assertTrue(tracker.trySetSuspendedSticky(false, ErrorTag.NONE, "sticky after auto-recovery"));
            assertTrue(tracker.isSuspended());
            assertTrue(tracker.isStickySuspended());
            assertEquals("sticky after auto-recovery", tracker.getErrorMessage());

            // 3. Non-sticky setSuspended overrides stickySuspended (e.g. SUSPEND WAL or apply failure)
            tracker.setSuspended(ErrorTag.DISK_FULL, "disk full");
            assertTrue(tracker.isSuspended());
            assertFalse(tracker.isStickySuspended());
            assertEquals(ErrorTag.DISK_FULL, tracker.getErrorTag());
            assertEquals("disk full", tracker.getErrorMessage());

            // Sticky suspension preserves existing error-tagged suspension
            assertFalse(tracker.trySetSuspendedSticky(false, ErrorTag.NONE, "should not overwrite"));
            assertEquals(ErrorTag.DISK_FULL, tracker.getErrorTag());
            assertEquals("disk full", tracker.getErrorMessage());

            // 4. Sticky suspension preserves non-sticky ErrorTag.NONE suspension
            final SeqTxnTracker nonSticky = createSeqTracker();
            nonSticky.setSuspended(ErrorTag.NONE, "apply failure");
            assertFalse(nonSticky.trySetSuspendedSticky(false, ErrorTag.NONE, "should not overwrite"));
            assertEquals("apply failure", nonSticky.getErrorMessage());
            assertFalse(nonSticky.isStickySuspended());

            // 5. Sticky suspension preserves hardSuspended and externallyHardSuspended
            final SeqTxnTracker hard = createSeqTracker();
            hard.setHardSuspended(true);
            assertFalse(hard.trySetSuspendedSticky(false, ErrorTag.NONE, "should not overwrite"));
            assertFalse(hard.isSuspended());
            assertFalse(hard.isStickySuspended());

            final SeqTxnTracker externalHard = createSeqTracker();
            assertFalse(externalHard.trySetSuspendedSticky(true, ErrorTag.NONE, "should not overwrite"));
            assertFalse(externalHard.isSuspended());
            assertFalse(externalHard.isStickySuspended());

            // 6. Sticky suspension does nothing on a dropped tracker
            final SeqTxnTracker dropped = createSeqTracker();
            dropped.notifyOnDrop();
            assertFalse(dropped.trySetSuspendedSticky(false, ErrorTag.NONE, "dropped"));
            assertFalse(dropped.isSuspended());
            assertFalse(dropped.isStickySuspended());
        });
    }

    @Test
    public void testWaiterFiberFiresImmediatelyIfAlreadyMet() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(10, 10, false);
            FiberTarget target = new FiberTarget();
            FiberWaitCoordinator coordinator = new FiberWaitCoordinator(target);
            long token = coordinator.beginBuild(1);
            FiberWalWaitRegistration registration = coordinator.acquireWal(token, 5);

            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
            assertTrue(coordinator.seal(token));

            assertTrue(coordinator.isFired(token));
            assertEquals(FiberWaitCoordinator.REASON_WAL, target.reason);
        });
    }

    @Test
    public void testWaiterFiberUnlinksOnCancel() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(1, 5, false);
            FiberWaitCoordinator coordinator = new FiberWaitCoordinator(new FiberTarget());
            long token = coordinator.beginBuild(1);
            FiberWalWaitRegistration registration = coordinator.acquireWal(token, 10);

            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
            assertTrue(registration.cancel());
            assertTrue(coordinator.abort(token));
            tracker.updateWriterTxns(10, 10);
            assertEquals(FiberWaitCoordinator.REASON_NONE, coordinator.consume(token));
        });
    }

    @Test
    public void testWaiterFiresOnDrop() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(1, 5, false);
            FiberTarget target = new FiberTarget();
            FiberWaitCoordinator coordinator = new FiberWaitCoordinator(target);
            long token = coordinator.beginBuild(1);
            FiberWalWaitRegistration registration = coordinator.acquireWal(token, 100);
            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
            assertTrue(coordinator.seal(token));
            assertFalse(coordinator.isFired(token));

            tracker.notifyOnDrop();

            assertTrue(coordinator.isFired(token));
            assertEquals(FiberWaitCoordinator.REASON_WAL, target.reason);
        });
    }

    @Test
    public void testWaiterFiresOnInitTxns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SeqTxnTracker tracker = createSeqTracker();
            FiberTarget target = new FiberTarget();
            FiberWaitCoordinator coordinator = new FiberWaitCoordinator(target);
            long token = coordinator.beginBuild(1);
            FiberWalWaitRegistration registration = coordinator.acquireWal(token, 5);
            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
            assertTrue(coordinator.seal(token));
            assertFalse(coordinator.isFired(token));

            assertFalse(tracker.initTxns(5, 5, false));

            assertTrue(coordinator.isFired(token));
            assertEquals(FiberWaitCoordinator.REASON_WAL, target.reason);
        });
    }

    @Test
    public void testWaiterFiresOnSuspend() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(1, 5, false);
            FiberTarget target = new FiberTarget();
            FiberWaitCoordinator coordinator = new FiberWaitCoordinator(target);
            long token = coordinator.beginBuild(1);
            FiberWalWaitRegistration registration = coordinator.acquireWal(token, 100);
            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration));
            assertTrue(coordinator.seal(token));
            assertFalse(coordinator.isFired(token));

            tracker.setSuspended(ErrorTag.NONE, "test");

            assertTrue(coordinator.isFired(token));
            assertEquals(FiberWaitCoordinator.REASON_WAL, target.reason);
        });
    }

    @Test
    public void testWaiterFiresOnWriterTxnAdvance() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SeqTxnTracker tracker = createSeqTracker();
            tracker.initTxns(1, 5, false);
            FiberTarget target1 = new FiberTarget();
            FiberWaitCoordinator coordinator1 = new FiberWaitCoordinator(target1);
            long token1 = coordinator1.beginBuild(1);
            FiberWalWaitRegistration registration1 = coordinator1.acquireWal(token1, 3);
            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration1));
            assertTrue(coordinator1.seal(token1));

            FiberTarget target2 = new FiberTarget();
            FiberWaitCoordinator coordinator2 = new FiberWaitCoordinator(target2);
            long token2 = coordinator2.beginBuild(1);
            FiberWalWaitRegistration registration2 = coordinator2.acquireWal(token2, 7);
            assertSame(SourceRegistrationResult.ACCEPTED, tracker.registerWaiter(registration2));
            assertTrue(coordinator2.seal(token2));

            assertFalse(coordinator1.isFired(token1));
            assertFalse(coordinator2.isFired(token2));

            tracker.updateWriterTxns(3, 3);
            assertTrue(coordinator1.isFired(token1));
            assertFalse(coordinator2.isFired(token2));

            tracker.updateWriterTxns(7, 7);
            assertTrue(coordinator2.isFired(token2));
            assertEquals(FiberWaitCoordinator.REASON_WAL, target1.reason);
            assertEquals(FiberWaitCoordinator.REASON_WAL, target2.reason);
        });
    }

    private static final class FiberTarget implements FiberWaitCoordinator.Target {
        private int reason;

        @Override
        public void abortWait(long token) {
        }

        @Override
        public boolean fireWait(long token, int reason) {
            this.reason = reason;
            return true;
        }
    }

    @NotNull
    private static TableWriterPressureControlImpl createPressureControl() {
        CairoConfiguration configuration = getConfiguration(MillisecondClockImpl.INSTANCE);
        return new TableWriterPressureControlImpl(configuration);
    }

    @NotNull
    private static SeqTxnTracker createSeqTracker() {
        return new SeqTxnTracker(getConfiguration(MillisecondClockImpl.INSTANCE));
    }

    @NotNull
    private static CairoConfiguration getConfiguration(MillisecondClock instance) {
        return new DefaultCairoConfiguration(null) {
            private final Rnd random = new Rnd() {
                @Override
                public int nextInt(int boundary) {
                    // Exercise the recovery branch on every successful apply.
                    return 0;
                }
            };

            @Override
            public @NotNull Rnd getRandom() {
                return random;
            }

            @Override
            public @NotNull MillisecondClock getMillisecondClock() {
                return instance;
            }
        };
    }
}
