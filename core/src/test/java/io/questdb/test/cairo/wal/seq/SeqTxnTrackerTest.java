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
    public void testReadOnlyPartitionRecord() {
        // A partition of a view can be read-only unless a refresh found a _txn without a read-only partition at or past
        // the newest downstream event. The writer's progress, a reset of its txns and a suspension say nothing about
        // it, and move the event no more than what a refresh found does.
        final SeqTxnTracker tracker = createSeqTracker();
        assertReadOnlyPartitionRecord(tracker, "nothing recorded", 0, true);
        tracker.recordNoReadOnlyPartition(0);
        assertReadOnlyPartitionRecord(tracker, "none at 0, no event", 0, false);
        tracker.recordDownstreamEvent(3);
        assertReadOnlyPartitionRecord(tracker, "none at 0, event 3", 3, true);
        tracker.recordNoReadOnlyPartition(2);
        assertReadOnlyPartitionRecord(tracker, "none at 2, event 3", 3, true);
        tracker.recordNoReadOnlyPartition(3);
        assertReadOnlyPartitionRecord(tracker, "none at 3, event 3", 3, false);
        tracker.recordNoReadOnlyPartition(5);
        assertReadOnlyPartitionRecord(tracker, "none at 5, event 3", 3, false);
        tracker.recordDownstreamEvent(6);
        assertReadOnlyPartitionRecord(tracker, "none at 5, event 6", 6, true);
        tracker.recordNoReadOnlyPartition(6);
        assertReadOnlyPartitionRecord(tracker, "none at 6, event 6", 6, false);
        // a slower caller, whose reader is at an older _txn, overwrites the record
        tracker.recordNoReadOnlyPartition(4);
        assertReadOnlyPartitionRecord(tracker, "none at 4 after none at 6, event 6", 6, true);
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

    // Asserts the tracker's newest downstream event and whether a partition can be read-only.
    private static void assertReadOnlyPartitionPossible(SeqTxnTracker tracker, String record, long eventSeqTxn, boolean isPossible) {
        assertEquals(record, eventSeqTxn, tracker.getDownstreamEventSeqTxn());
        assertEquals(record, isPossible, tracker.isReadOnlyPartitionPossible());
    }

    // As assertReadOnlyPartitionPossible(), also after each kind of change of the table's txns and of its suspension.
    private static void assertReadOnlyPartitionRecord(SeqTxnTracker tracker, String record, long eventSeqTxn, boolean isPossible) {
        assertReadOnlyPartitionPossible(tracker, record, eventSeqTxn, isPossible);
        tracker.initTxns(7, 9, false);
        assertReadOnlyPartitionPossible(tracker, record + ", txns initialised", eventSeqTxn, isPossible);
        tracker.setSuspended(ErrorTag.NONE, "test");
        assertReadOnlyPartitionPossible(tracker, record + ", suspended", eventSeqTxn, isPossible);
        tracker.setUnsuspended();
        tracker.updateWriterTxns(8, 8);
        assertReadOnlyPartitionPossible(tracker, record + ", writer moved", eventSeqTxn, isPossible);
        tracker.updateWriterTxns(SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
        assertReadOnlyPartitionPossible(tracker, record + ", txns reset", eventSeqTxn, isPossible);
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
