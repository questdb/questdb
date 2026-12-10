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

package io.questdb.test.tools;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecordUtf8Sink;
import io.questdb.std.Os;
import io.questdb.std.str.CharSink;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.regex.Pattern;

public class LogCaptureTest extends AbstractCairoTest {
    // Not final: guaranteed-logging reflection re-fetches this field, the same constraint that
    // keeps EntCairoEngine.LOG non-final.
    private static Log LOG = LogFactory.getLog(LogCaptureTest.class);
    // Mirrors the budget LogCapture.waitForRegex(String) applies internally; it takes no timeout
    // argument, so the fake clock has to jump by exactly this much to land on its deadline.
    private static final long WAIT_FOR_REGEX_MAX_WAIT_MS = 120_000;
    private static final LogCapture capture = new LogCapture();

    @Before
    @Override
    public void setUp() {
        LogFactory.enableGuaranteedLogging(LogCaptureTest.class);
        super.setUp();
        capture.start();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        capture.stop();
        super.tearDown();
        LogFactory.disableGuaranteedLogging(LogCaptureTest.class);
    }

    @Test
    public void testAssertNotLoggedAcceptsAbsentMessage() {
        LogCapture.assertNotLogged("forbidden", "");
        LogCapture.assertNotLogged("forbidden", "before\nafter\n");
    }

    @Test
    public void testAssertNotLoggedAfterIgnoresLinesBeforeTheMarker() {
        final String forbidden = "log-capture-forbidden-" + System.nanoTime();
        final String marker = "log-capture-marker-" + System.nanoTime();
        LOG.info().$(forbidden).$();
        LOG.info().$(marker).$();
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);

        capture.assertLogged(forbidden);
        capture.assertNotLoggedAfter(marker, forbidden);
    }

    @Test
    public void testAssertNotLoggedAfterPassesWithoutTheMarker() {
        final String forbidden = "log-capture-forbidden-" + System.nanoTime();
        LOG.info().$(forbidden).$();
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);

        capture.assertLogged(forbidden);
        capture.assertNotLoggedAfter("log-capture-marker-never-logged-" + System.nanoTime(), forbidden);
    }

    @Test
    public void testAssertNotLoggedAfterRejectsLinesAfterTheMarker() {
        final String marker = "log-capture-marker-" + System.nanoTime();
        final String forbidden = "log-capture-forbidden-" + System.nanoTime();
        LOG.info().$(marker).$();
        LOG.info().$(forbidden).$();
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);

        final AssertionError error = Assert.assertThrows(AssertionError.class, () -> capture.assertNotLoggedAfter(marker, forbidden));
        // The whole line: the log timestamp, which no test can predict, then the level, the logger
        // and the text, up to the '\n' of the record's "\r\n" (Misc.EOL).
        final String prefix = "Message '" + forbidden + "' was logged: ";
        final String lineAfterTimestamp = " I i.q.t.t.LogCaptureTest " + forbidden + "\r";
        Assert.assertTrue(
                "expected: " + prefix + "<timestamp>" + lineAfterTimestamp + ", actual: " + error.getMessage(),
                Pattern.matches(Pattern.quote(prefix) + "\\S+" + Pattern.quote(lineAfterTimestamp), error.getMessage())
        );
    }

    @Test
    public void testAssertNotLoggedREAfterIgnoresMatchesBeforeTheMarker() {
        final String forbidden = "log-capture-forbidden-" + System.nanoTime();
        final String marker = "log-capture-marker-" + System.nanoTime();
        LOG.info().$(forbidden).$(" year=57971-02-27T18:40").$();
        LOG.info().$(marker).$();
        LOG.info().$(forbidden).$(" year=2026-01-01T00:04").$();
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);

        capture.assertLoggedRE(forbidden + " year=\\d{5}-");
        capture.assertNotLoggedREAfter(marker, forbidden + " year=\\d{5}-");
    }

    @Test
    public void testAssertNotLoggedREAfterPassesWithoutTheMarker() {
        final String forbidden = "log-capture-forbidden-" + System.nanoTime();
        LOG.info().$(forbidden).$(" year=57971-02-27T18:40").$();
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);

        capture.assertLoggedRE(forbidden + " year=\\d{5}-");
        capture.assertNotLoggedREAfter("log-capture-marker-never-logged-" + System.nanoTime(), forbidden + " year=\\d{5}-");
    }

    @Test
    public void testAssertNotLoggedREAfterRejectsAMatchAfterTheMarker() {
        final String marker = "log-capture-marker-" + System.nanoTime();
        final String forbidden = "log-capture-forbidden-" + System.nanoTime();
        LOG.info().$(marker).$();
        LOG.info().$(forbidden).$(" year=2026-01-01T00:04").$();
        LOG.info().$(forbidden).$(" year=57971-02-27T18:40").$();
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);

        final String regex = forbidden + " year=\\d{5}-";
        final AssertionError error = Assert.assertThrows(AssertionError.class, () -> capture.assertNotLoggedREAfter(marker, regex));
        // The whole line of the first match: the log timestamp, which no test can predict, then the
        // level, the logger and the text, up to the '\n' of the record's "\r\n" (Misc.EOL).
        final String prefix = "Message '" + regex + "' was logged: ";
        final String lineAfterTimestamp = " I i.q.t.t.LogCaptureTest " + forbidden + " year=57971-02-27T18:40\r";
        Assert.assertTrue(
                "expected: " + prefix + "<timestamp>" + lineAfterTimestamp + ", actual: " + error.getMessage(),
                Pattern.matches(Pattern.quote(prefix) + "\\S+" + Pattern.quote(lineAfterTimestamp), error.getMessage())
        );
    }

    @Test
    public void testAssertNotLoggedFromIndexAcceptsMatchesAheadOfIt() {
        LogCapture.assertNotLogged("forbidden", "forbidden early\nafter\n", "forbidden early\n".length());
        // a match that starts ahead of fromIndex and ends past it is ahead of it too
        LogCapture.assertNotLogged("forbidden", "before forbidden\n", "before forb".length());
    }

    @Test
    public void testAssertNotLoggedFromIndexQuotesTheWholeLineOfTheFirstMatchAfterIt() {
        // The whole-log cases behind a head whose match lies ahead of fromIndex.
        final String head = "forbidden early\n";
        assertNotLoggedFromIndexFailure(head, "forbidden first\nafter\n", "forbidden first");
        assertNotLoggedFromIndexFailure(head, "before\nprefix forbidden suffix\nafter\n", "prefix forbidden suffix");
        assertNotLoggedFromIndexFailure(head, "before\nforbidden last\n", "forbidden last");
        assertNotLoggedFromIndexFailure(head, "prefix forbidden suffix", "prefix forbidden suffix");
        assertNotLoggedFromIndexFailure(head, "before\nprefix forbidden suffix", "prefix forbidden suffix");
        // a match on the line fromIndex falls inside: the quote starts where that line does
        assertNotLoggedFromIndexFailure(head + "marker", " forbidden\nafter\n", "marker forbidden");
    }

    @Test
    public void testAssertNotLoggedRejectsFirstLine() {
        assertNotLoggedFailure("forbidden first\nafter\n", "forbidden first");
    }

    @Test
    public void testAssertNotLoggedRejectsLastLine() {
        assertNotLoggedFailure("before\nforbidden last\n", "forbidden last");
    }

    @Test
    public void testAssertNotLoggedRejectsLoggedMessage() throws Exception {
        assertMemoryLeak(() -> {
            final String marker = "log-capture-forbidden-" + System.nanoTime();
            capture.start();
            LOG.info().$(marker).$();
            capture.drain();

            final AssertionError error = Assert.assertThrows(AssertionError.class, () -> capture.assertNotLogged(marker));
            final String prefix = "Message '" + marker + "' was logged: ";
            Assert.assertTrue(error.getMessage().startsWith(prefix));
            TestUtils.assertContains(error.getMessage().substring(prefix.length()), marker);
            capture.assertNotLogged(marker + "-absent");
        });
    }

    @Test
    public void testAssertNotLoggedRejectsMiddleLine() {
        assertNotLoggedFailure("before\nprefix forbidden suffix\nafter\n", "prefix forbidden suffix");
    }

    @Test
    public void testAssertNotLoggedRejectsNewlineMatch() {
        final AssertionError error = Assert.assertThrows(AssertionError.class, () -> LogCapture.assertNotLogged("\n", "\n"));
        Assert.assertEquals("Message '\n' was logged: ", error.getMessage());
    }

    @Test
    public void testAssertNotLoggedRejectsUnterminatedFirstLine() {
        assertNotLoggedFailure("prefix forbidden suffix", "prefix forbidden suffix");
    }

    @Test
    public void testAssertNotLoggedRejectsUnterminatedLastLine() {
        assertNotLoggedFailure("before\nprefix forbidden suffix", "prefix forbidden suffix");
    }

    @Test
    public void testAssertOnlyOnceAcceptsARegexWithCapturingGroups() {
        final String marker = "log-capture-one-group-" + System.nanoTime();
        final String barrier = "log-capture-barrier-" + System.nanoTime();
        LOG.info().$(marker).$();
        LOG.info().$(barrier).$();
        capture.waitFor(barrier, 5_000);

        capture.assertOnlyOnce("(" + marker + ")");
    }

    @Test
    public void testAssertOnlyOnceRejectsASecondMatch() {
        final String marker = "log-capture-duplicate-" + System.nanoTime();
        final String barrier = "log-capture-barrier-" + System.nanoTime();
        LOG.info().$(marker).$();
        LOG.info().$(marker).$();
        LOG.info().$(barrier).$();
        capture.waitFor(barrier, 5_000);

        Assert.assertThrows(AssertionError.class, () -> capture.assertOnlyOnce(marker));
    }

    @Test
    public void testWaitForBoundedOverloadThrowsOnAbsentLine() {
        final String marker = "log-capture-witness-absent-" + System.nanoTime();
        AssertionError error = Assert.assertThrows(AssertionError.class, () -> capture.waitFor(marker, 50));
        Assert.assertTrue(
                "expected the AssertionError message to name the awaited string, got: " + error.getMessage(),
                error.getMessage().contains(marker)
        );
    }

    @Test
    public void testWaitForBoundedOverloadThrowsOnExactDeadline() {
        // Real wall-clock sleeps always overshoot the deadline by some margin, so a real-time test
        // can never pin the EXACT elapsed==timeoutMs boundary -- a fake clock/sleeper does. The
        // sleeper jumps the clock straight to start+timeoutMs on its first call; the marker is
        // never logged, so waitFor must treat elapsed==timeoutMs as timed out (the `>=` check), not
        // let it slip through (an old `<` loop / `>` post-check shape treats exact equality as
        // neither "still waiting" nor "timed out" and returns silently instead of throwing).
        final String marker = "log-capture-witness-exact-deadline-" + System.nanoTime();
        final long timeoutMs = 50;
        final long[] clockValue = {1_000_000L};
        capture.setClockForTest(() -> clockValue[0]);
        capture.setSleeperForTest(ms -> clockValue[0] = 1_000_000L + timeoutMs);
        try {
            AssertionError error = Assert.assertThrows(AssertionError.class, () -> capture.waitFor(marker, timeoutMs));
            Assert.assertTrue(
                    "expected the AssertionError message to name the awaited string, got: " + error.getMessage(),
                    error.getMessage().contains(marker)
            );
        } finally {
            capture.setClockForTest(System::currentTimeMillis);
            capture.setSleeperForTest(Os::sleep);
        }
    }

    @Test
    public void testWaitForRegexReturnsOnAMatchEvenPastTheDeadline() {
        // The deadline check must never pre-empt a match that is already in the log: the loop
        // tests find() first and only then the clock. Pinned with a clock frozen past the
        // deadline, so moving the timeout check ahead of find() turns this RED.
        final String marker = "log-capture-regex-present-" + System.nanoTime();
        LOG.info().$(marker).$();
        capture.waitFor(marker, 5_000);

        capture.setClockForTest(() -> 1_000_000L + WAIT_FOR_REGEX_MAX_WAIT_MS);
        capture.setSleeperForTest(ms -> Assert.fail("waitForRegex must not sleep when the regex already matches"));
        try {
            capture.waitForRegex(marker);
        } finally {
            capture.setClockForTest(System::currentTimeMillis);
            capture.setSleeperForTest(Os::sleep);
        }
    }

    @Test
    public void testWaitForRegexSeesWholeRecordsOnly() throws Exception {
        assertReaderSeesWholeRecordOnly(prefix -> capture.waitForRegex(Pattern.quote(prefix)));
    }

    @Test
    public void testWaitForRegexThrowsOnExactDeadline() {
        // The waitFor(CharSequence, long) boundary case, for the regex overload: the sleeper jumps
        // the clock straight to start + the built-in 120s budget and the regex never matches, so
        // waitForRegex must treat elapsed == maxWait as timed out. The old shape looped on
        // `elapsed < maxWait` but threw only on `elapsed > maxWait`, returning silently at exactly
        // the deadline -- a timed-out wait indistinguishable from a matched one.
        final String marker = "log-capture-regex-exact-deadline-" + System.nanoTime();
        final long[] clockValue = {1_000_000L};
        capture.setClockForTest(() -> clockValue[0]);
        capture.setSleeperForTest(ms -> clockValue[0] = 1_000_000L + WAIT_FOR_REGEX_MAX_WAIT_MS);
        try {
            AssertionError error = Assert.assertThrows(AssertionError.class, () -> capture.waitForRegex(marker));
            Assert.assertTrue(
                    "expected the AssertionError message to name the awaited regex, got: " + error.getMessage(),
                    error.getMessage().contains(marker)
            );
        } finally {
            capture.setClockForTest(System::currentTimeMillis);
            capture.setSleeperForTest(Os::sleep);
        }
    }

    @Test
    public void testWaitForSeesWholeRecordsOnly() throws Exception {
        assertReaderSeesWholeRecordOnly(prefix -> capture.waitFor(prefix, 30_000));
    }

    private static void assertNotLoggedFailure(String capturedLog, String expectedLine) {
        final AssertionError error = Assert.assertThrows(
                AssertionError.class,
                () -> LogCapture.assertNotLogged("forbidden", capturedLog)
        );
        Assert.assertEquals("Message 'forbidden' was logged: " + expectedLine, error.getMessage());
    }

    private static void assertNotLoggedFromIndexFailure(String head, String tail, String expectedLine) {
        final AssertionError error = Assert.assertThrows(
                AssertionError.class,
                () -> LogCapture.assertNotLogged("forbidden", head + tail, head.length())
        );
        Assert.assertEquals("Message 'forbidden' was logged: " + expectedLine, error.getMessage());
    }

    private static void assertReaderSeesWholeRecordOnly(Consumer<String> waitForPrefix) throws Exception {
        final String prefix = "log-capture-atomic-prefix-" + System.nanoTime();
        final String suffix = "-\u00fcser\u4e2d\ud83d\ude00]";
        final String fullLine = prefix + suffix;
        final CountDownLatch prefixWritten = new CountDownLatch(1);
        final CountDownLatch allowSuffix = new CountDownLatch(1);
        final CountDownLatch readerReady = new CountDownLatch(1);
        final AtomicBoolean sawPrefixEarly = new AtomicBoolean();
        final AtomicReference<Throwable> writerError = new AtomicReference<>();
        final AtomicReference<Throwable> readerError = new AtomicReference<>();

        final LogRecordUtf8Sink slowRecord = new LogRecordUtf8Sink(0, 0) {
            @Override
            public void toSink(@NotNull CharSink<?> sink) {
                for (int i = 0; i < prefix.length(); i++) {
                    sink.put(prefix.charAt(i));
                }
                prefixWritten.countDown();
                try {
                    if (!allowSuffix.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to finish writing record");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                for (int i = 0; i < suffix.length(); i++) {
                    sink.put(suffix.charAt(i));
                }
                sink.put('\n');
            }
        };

        final Thread writer = new Thread(() -> {
            try {
                capture.onLog(slowRecord);
            } catch (Throwable t) {
                writerError.set(t);
            }
        }, "log-capture-test-writer");
        writer.start();

        Thread reader = null;
        try {
            Assert.assertTrue(
                    "test setup: writer must pause after writing the prefix",
                    prefixWritten.await(30, TimeUnit.SECONDS)
            );

            reader = new Thread(() -> {
                try {
                    readerReady.countDown();
                    waitForPrefix.accept(prefix);
                    if (allowSuffix.getCount() > 0) {
                        sawPrefixEarly.set(true);
                    }
                    capture.assertLogged(fullLine);
                } catch (Throwable t) {
                    readerError.set(t);
                }
            }, "log-capture-test-reader");
            reader.start();

            Assert.assertTrue(
                    "test setup: reader must reach the wait call",
                    readerReady.await(30, TimeUnit.SECONDS)
            );
            // Wait until the reader either blocks on sink's monitor (atomic record append) or
            // finishes early after seeing the partial record.
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (reader.getState() != Thread.State.BLOCKED && reader.isAlive() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }

            allowSuffix.countDown();
            reader.join(30_000);
            Assert.assertFalse("reader thread timed out", reader.isAlive());
            writer.join(30_000);
            Assert.assertFalse("writer thread timed out", writer.isAlive());

            if (writerError.get() != null) {
                throw new AssertionError("writer failed", writerError.get());
            }
            if (readerError.get() != null) {
                throw new AssertionError("reader failed", readerError.get());
            }
            Assert.assertFalse(
                    "reader observed the prefix before the writer finished appending the record",
                    sawPrefixEarly.get()
            );
        } finally {
            allowSuffix.countDown();
            if (reader != null) {
                reader.join(30_000);
            }
            writer.join(30_000);
        }
    }
}
