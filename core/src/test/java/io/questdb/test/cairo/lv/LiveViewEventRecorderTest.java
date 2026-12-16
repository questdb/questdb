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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogLevel;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@link LiveViewEventRecorder}: what each assertion passes and what it reports, and the checks
 * {@link LiveViewFuzzTest} runs over the events of a run.
 */
public class LiveViewEventRecorderTest {
    private static final Log LOG = LogFactory.getLog(LiveViewEventRecorderTest.class);
    // The kept-marker line of a view over a nanosecond base, with its timestamps printed as
    // microseconds, and as nanoseconds.
    private static final String NANOS_AS_MICROS_LINE = "live view O3 repair kept its repair marker, no root at the frontier "
            + "[view=lv, frontier=57971-02-27T18:40:00.000000Z, spliceHeadRootMaxTs=57971-02-26T09:20:00.000000Z]";
    private static final String NANOS_LINE = "live view O3 repair kept its repair marker, no root at the frontier "
            + "[view=lv, frontier=2026-01-01T00:04:00.000000000Z, spliceHeadRootMaxTs=2026-01-01T00:02:00.000000000Z]";

    @After
    public void tearDown() {
        LiveViewEventRecorder.stopAll();
    }

    @Test
    public void testAssertionsOverOneEvent() {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            LiveViewEvent.REFRESH_FAILED.error(LOG).$("live view refresh failed [view=").$("lv").$(", retryCount=").$(3).I$();

            events.assertLogged(LiveViewEvent.REFRESH_FAILED);
            events.assertLogged(LiveViewEvent.REFRESH_FAILED, "retryCount=3");
            events.assertLogged("[view=lv, retryCount=3]");
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, "retryCount=\\d]");
            events.assertLoggedRE("view=l.,");
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, LogLevel.ERROR, "retryCount=3");
            events.assertLoggedAtLevel(LiveViewEvent.REFRESH_FAILED, LogLevel.ERROR, "retryCount=3");
            events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LiveViewEvent.TIMELINE_RESTORED);
            events.assertNotLogged(LiveViewEvent.REFRESH_FAILED, "retryCount=4");
            events.assertNotLogged("retryCount=4");
            events.assertNotLoggedRE("retryCount=[4-9]");
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
            events.assertOnlyOnce(LiveViewEvent.REFRESH_FAILED);
            events.assertOnlyOnce(LiveViewEvent.REFRESH_FAILED, "retryCount=\\d");
            Assert.assertEquals(1, events.count(LiveViewEvent.REFRESH_FAILED));
            Assert.assertEquals(0, events.count(LiveViewEvent.REFRESH_FAILED, "retryCount=4"));
            Assert.assertEquals(1, events.count("[view=lv"));
            Assert.assertEquals("[live view refresh failed [view=lv, retryCount=3]]", events.messages(LiveViewEvent.REFRESH_FAILED).toString());

            final String recorded = "ERROR REFRESH_FAILED live view refresh failed [view=lv, retryCount=3]";
            assertFails(() -> events.assertLogged(LiveViewEvent.TIMELINE_RESTORED), "TIMELINE_RESTORED was not logged, recorded events:\n" + recorded + '\n');
            assertFails(() -> events.assertLogged(LiveViewEvent.REFRESH_FAILED, "retryCount=4"), "REFRESH_FAILED containing 'retryCount=4' was not logged");
            assertFails(() -> events.assertLogged("retryCount=4"), "no event containing 'retryCount=4' was logged");
            assertFails(() -> events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, "retryCount=4"), "REFRESH_FAILED matching 'retryCount=4' was not logged");
            assertFails(() -> events.assertLoggedRE("retryCount=4"), "no event matching 'retryCount=4' was logged");
            assertFails(() -> events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, LogLevel.CRITICAL, "retryCount=3"), "REFRESH_FAILED at level CRITICAL matching 'retryCount=3' was not logged");
            assertFails(() -> events.assertLoggedAtLevel(LiveViewEvent.REFRESH_FAILED, LogLevel.INFO, "retryCount=3"), "REFRESH_FAILED at level INFO containing 'retryCount=3' was not logged");
            assertFails(() -> events.assertNotLogged(LiveViewEvent.TIMELINE_RESTORED, LiveViewEvent.REFRESH_FAILED), "REFRESH_FAILED was logged: " + recorded);
            assertFails(() -> events.assertNotLogged(LiveViewEvent.REFRESH_FAILED, "retryCount=3"), "REFRESH_FAILED containing 'retryCount=3' was logged: " + recorded);
            assertFails(() -> events.assertNotLogged("retryCount=3"), "an event containing 'retryCount=3' was logged: " + recorded);
            assertFails(() -> events.assertNotLoggedRE("retryCount=3"), "an event matching 'retryCount=3' was logged: " + recorded);
            assertFails(() -> events.assertNotLoggedAtLevel(LogLevel.ERROR), "an event was logged at level ERROR: " + recorded);
            assertFails(() -> events.assertOnlyOnce(LiveViewEvent.TIMELINE_RESTORED), "TIMELINE_RESTORED count");
            assertFails(() -> events.assertOnlyOnce(LiveViewEvent.REFRESH_FAILED, "[a-z]+="), "REFRESH_FAILED matching '[a-z]+='");
        }
    }

    @Test
    public void testAwaitsAnEventAnotherThreadLogs() throws Exception {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            final CountDownLatch isAwaiting = new CountDownLatch(1);
            final Thread thread = new Thread(() -> {
                try {
                    isAwaiting.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$("lv").I$();
            });
            thread.start();
            isAwaiting.countDown();
            events.awaitLogged(LiveViewEvent.TIMELINE_RESTORED, "[view=lv]", TimeUnit.MINUTES.toMillis(1));
            thread.join();
            assertFails(
                    () -> events.awaitLogged(LiveViewEvent.TIMELINE_RESTORED, "[view=lv2]", 0),
                    "timed out waiting for TIMELINE_RESTORED containing '[view=lv2]'"
            );
        }
    }

    @Test
    public void testCriticalLineCheckReadsTheRunOnly() {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            LiveViewEvent.REFRESH_BUDGET_EXHAUSTED.critical(LOG).$("ahead of the run [view=lv").I$();
            final int runMark = events.mark();
            LiveViewEvent.REFRESH_FAILED.error(LOG).$("an error line of the run [view=lv").I$();
            LiveViewFuzzTest.assertNoLiveViewCriticalLineSince(events, runMark);
            LiveViewEvent.REFRESH_BUDGET_EXHAUSTED.critical(LOG).$("in the run [view=lv").I$();
            assertFails(
                    () -> LiveViewFuzzTest.assertNoLiveViewCriticalLineSince(events, runMark),
                    "an event was logged at level CRITICAL: CRITICAL REFRESH_BUDGET_EXHAUSTED in the run [view=lv]"
            );
        }
    }

    @Test
    public void testHoldsADeliveryUntilAThreadAwaitsIt() throws Exception {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            events.holdDeliveries(LiveViewEvent.TIMELINE_RESTORED, TimeUnit.MINUTES.toMillis(1));
            final Thread thread = new Thread(() -> LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$("lv").I$());
            thread.start();
            // Whether the other thread logs before or after this one waits, its line reaches the
            // recorder only once this one waits for it.
            events.awaitLogged(LiveViewEvent.TIMELINE_RESTORED, "[view=lv]", TimeUnit.MINUTES.toMillis(1));
            thread.join();
            Assert.assertEquals(1, events.getHoldCount());
            Assert.assertEquals(1, events.getHoldsReleasedByAwait());

            // Other events go through unheld; held on this thread, one would wait out the minute.
            LiveViewEvent.REFRESH_FAILED.error(LOG).$("refresh failed [view=").$("lv").I$();
            events.assertLogged(LiveViewEvent.REFRESH_FAILED, "[view=lv]");
            Assert.assertEquals(1, events.getHoldCount());

            // A hold no thread waits for ends at its timeout, and the recorder records the line.
            events.holdDeliveries(LiveViewEvent.TIMELINE_RESTORED, 0);
            Assert.assertEquals(0, events.getHoldCount());
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$("lv2").I$();
            events.assertLogged(LiveViewEvent.TIMELINE_RESTORED, "[view=lv2]");
            Assert.assertEquals(1, events.getHoldCount());
            Assert.assertEquals(0, events.getHoldsReleasedByAwait());

            // An interrupt ends a hold: the recorder records the line, and the logging thread
            // keeps the interrupt.
            events.holdDeliveries(LiveViewEvent.TIMELINE_RESTORED, TimeUnit.MINUTES.toMillis(1));
            final AtomicBoolean isInterruptKept = new AtomicBoolean();
            final Thread interrupted = new Thread(() -> {
                LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$("lv3").I$();
                isInterruptKept.set(Thread.currentThread().isInterrupted());
            });
            interrupted.start();
            // The hold counts itself under the monitor it then waits on, so the count reads 1
            // only once the thread waits there.
            TestUtils.assertEventually(() -> Assert.assertEquals(1, events.getHoldCount()));
            interrupted.interrupt();
            interrupted.join();
            events.assertLogged(LiveViewEvent.TIMELINE_RESTORED, "[view=lv3]");
            Assert.assertEquals(0, events.getHoldsReleasedByAwait());
            Assert.assertTrue("the logging thread must keep the interrupt", isInterruptKept.get());

            // start() turns the hold off.
            events.holdDeliveries(LiveViewEvent.TIMELINE_RESTORED, TimeUnit.MINUTES.toMillis(1));
            events.start();
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$("lv4").I$();
            Assert.assertEquals("[restored [view=lv4]]", events.messages(LiveViewEvent.TIMELINE_RESTORED).toString());
            Assert.assertEquals(0, events.getHoldCount());
        }
    }

    @Test
    public void testNanosCheckReportsALineReadingNanosAsMicrosInTheRunOnly() {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            LiveViewEvent.O3_REPAIR_MARKER_KEPT.info(LOG).$(NANOS_AS_MICROS_LINE).$();
            final int runMark = events.mark();
            LiveViewEvent.O3_REPAIR_MARKER_KEPT.info(LOG).$(NANOS_LINE).$();
            LiveViewEvent.REFRESH_FAILED.error(LOG).$("live view refresh failed [view=lv, rows=12345, error=-]").$();
            LiveViewFuzzTest.assertNoLiveViewLineReadsNanosAsMicrosSince(events, runMark);
            LiveViewEvent.O3_REPAIR_MARKER_KEPT.info(LOG).$(NANOS_AS_MICROS_LINE).$();
            assertFails(
                    () -> LiveViewFuzzTest.assertNoLiveViewLineReadsNanosAsMicrosSince(events, runMark),
                    "an event matching '\\d{5}-\\d\\d-\\d\\dT' was logged: INFO O3_REPAIR_MARKER_KEPT " + NANOS_AS_MICROS_LINE
            );
        }
    }

    @Test
    public void testOrderOfEvents() {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            LiveViewEvent.O3_REPAIR_YIELDED.info(LOG).$("yielded [view=lv").I$();
            LiveViewEvent.O3_RESUME_CHAIN_DECLINED.info(LOG).$("declined [view=lv2").I$();
            LiveViewEvent.O3_REPAIR_YIELDED.info(LOG).$("yielded [view=lv3").I$();

            events.assertLoggedAfter(LiveViewEvent.O3_RESUME_CHAIN_DECLINED, "[view=lv2", LiveViewEvent.O3_REPAIR_YIELDED, "[view=lv3");
            events.assertNotLoggedAfter(LiveViewEvent.O3_RESUME_CHAIN_DECLINED, "[view=lv2", LiveViewEvent.O3_REPAIR_YIELDED, "[view=lv]");
            // no marker: nothing comes after it
            events.assertNotLoggedAfter(LiveViewEvent.TIMELINE_RESTORED, "", LiveViewEvent.O3_REPAIR_YIELDED, "");
            assertFails(
                    () -> events.assertLoggedAfter(LiveViewEvent.O3_RESUME_CHAIN_DECLINED, "[view=lv2", LiveViewEvent.O3_REPAIR_YIELDED, "[view=lv]"),
                    "O3_REPAIR_YIELDED containing '[view=lv]' was not logged after O3_RESUME_CHAIN_DECLINED containing '[view=lv2'"
            );
            assertFails(
                    () -> events.assertNotLoggedAfter(LiveViewEvent.O3_RESUME_CHAIN_DECLINED, "[view=lv2", LiveViewEvent.O3_REPAIR_YIELDED, "[view=lv3"),
                    "O3_REPAIR_YIELDED containing '[view=lv3' was logged after O3_RESUME_CHAIN_DECLINED: INFO O3_REPAIR_YIELDED yielded [view=lv3]"
            );

            final int mark = events.mark();
            Assert.assertEquals(3, mark);
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored").$();
            final LiveViewEventRecorder since = events.since(mark);
            since.assertOnlyOnce(LiveViewEvent.TIMELINE_RESTORED);
            since.assertNotLogged(LiveViewEvent.O3_REPAIR_YIELDED, LiveViewEvent.O3_RESUME_CHAIN_DECLINED);
            assertFails(() -> events.since(5), "mark 5 is past the 4 recorded events");
        }
    }

    @Test
    public void testRecordsBetweenStartAndStop() {
        final LiveViewEventRecorder first = new LiveViewEventRecorder();
        final LiveViewEventRecorder second = new LiveViewEventRecorder();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("before any recorder").$();
        first.start();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("first only").$();
        second.start();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("both").$();
        first.stop();
        first.stop();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("second only").$();
        Assert.assertEquals("[first only,both]", first.messages(LiveViewEvent.TIMELINE_RESTORED).toString());
        Assert.assertEquals("[both,second only]", second.messages(LiveViewEvent.TIMELINE_RESTORED).toString());

        // start() drops what the recorder held
        first.start();
        Assert.assertEquals(0, first.count(LiveViewEvent.TIMELINE_RESTORED));
        LiveViewEventRecorder.stopAll();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("after stopAll").$();
        Assert.assertEquals(0, first.count(LiveViewEvent.TIMELINE_RESTORED));
        Assert.assertEquals("[both,second only]", second.messages(LiveViewEvent.TIMELINE_RESTORED).toString());
        second.clear();
        Assert.assertEquals(0, second.count(LiveViewEvent.TIMELINE_RESTORED));
    }

    @Test
    public void testRestoreCheckReadsTheRunOnly() {
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            final LiveViewEvent[] failedRestores = {
                    LiveViewEvent.TIMELINE_RESTORE_FAILED,
                    LiveViewEvent.TIMELINE_RESTORE_RETRYING,
                    LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK
            };
            for (LiveViewEvent event : failedRestores) {
                event.error(LOG).$("ahead of the run [view=lv").I$();
            }
            LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED.critical(LOG).$("ahead of the run [view=lv").I$();
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("ahead of the run [view=lv").I$();
            final int runMark = events.mark();
            LiveViewFuzzTest.assertEveryRestartRestoredSince(events, runMark, 0);

            // Two restarts restored the timeline.
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("first restart [view=lv").I$();
            LiveViewEvent.REFRESH_FAILED.error(LOG).$("an error line of the run [view=lv").I$();
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("second restart [view=lv").I$();
            LiveViewFuzzTest.assertEveryRestartRestoredSince(events, runMark, 2);
            assertFails(
                    () -> LiveViewFuzzTest.assertEveryRestartRestoredSince(events, runMark, 1),
                    "restarts over a non-empty view that restored its timeline expected:<1> but was:<2>"
            );
            assertFails(
                    () -> LiveViewFuzzTest.assertEveryRestartRestoredSince(events, runMark, 3),
                    "restarts over a non-empty view that restored its timeline expected:<3> but was:<2>"
            );

            // The count is right in each run below, so only the failure event fails the check.
            for (LiveViewEvent event : failedRestores) {
                final int failedRunMark = events.mark();
                LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("in the run [view=lv").I$();
                event.error(LOG).$("in the run [view=lv").I$();
                assertFails(
                        () -> LiveViewFuzzTest.assertEveryRestartRestoredSince(events, failedRunMark, 1),
                        event + " was logged: ERROR " + event + " in the run [view=lv]"
                );
            }
            final int failedRunMark = events.mark();
            LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("in the run [view=lv").I$();
            LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED.critical(LOG).$("in the run [view=lv").I$();
            assertFails(
                    () -> LiveViewFuzzTest.assertEveryRestartRestoredSince(events, failedRunMark, 1),
                    "an event was logged at level CRITICAL: CRITICAL O3_RESUME_ANCHOR_RESTORE_FAILED in the run [view=lv]"
            );
        }
    }

    private static void assertFails(ThrowingRunnable assertion, String expectedMessageStart) {
        final AssertionError error = Assert.assertThrows(AssertionError.class, assertion);
        final String message = error.getMessage();
        Assert.assertTrue(
                "expected a message starting with: " + expectedMessageStart + ", actual: " + message,
                message != null && message.startsWith(expectedMessageStart)
        );
    }
}
