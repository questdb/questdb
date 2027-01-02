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

import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewEventListener;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogLevel;
import io.questdb.log.LogRecord;
import io.questdb.log.LogRecordUtf8Sink;
import io.questdb.log.LogWriter;
import io.questdb.log.LogWriterConfig;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.log.LogParanoiaTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link LiveViewEvent}'s level methods: what a {@link LiveViewEventListener} receives, that a log
 * line is what it would be without one, and that each method writes its line at its own level.
 * Each case logs through a {@link LogFactory} of its own whose only writer takes the levels the
 * case gives it, INFO alone in all cases but one, and never consumes its ring, so a case reads the
 * lines the logger wrote straight off the ring, and fills it to have the logger drop one.
 */
public class LiveViewEventTest {
    private static final String LOGGER_NAME = "lv-event-test";
    private final ObjList<String> received = new ObjList<>();
    private final LiveViewEventListener listener = (event, level, message) -> received.add(
            event + " " + level + " " + Utf8s.toString(message)
    );

    @After
    public void tearDown() {
        LiveViewEvent.setListener(null);
    }

    @Test
    public void testEachLevelMethodWritesAtItsOwnLevel() throws Exception {
        // The factory's writer takes every level, so the ring holds each line with the header the
        // logger wrote for it: a level method that called another level's logger method shows there,
        // while the listener still receives the method's own level. The case logs the five lines
        // without a listener, as production does, then with one.
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.ALL)) {
                logALineAtEachLevelAndAssertItsHeader(log);
                Assert.assertEquals(0, received.size());

                LiveViewEvent.setListener(listener);
                logALineAtEachLevelAndAssertItsHeader(log);
                Assert.assertEquals(
                        "[UPGRADE_REBUILD_RESTATES_ROWS " + LogLevel.ADVISORY + " advisory [view=lv]"
                                + ",REFRESH_BUDGET_EXHAUSTED " + LogLevel.CRITICAL + " critical [view=lv]"
                                + ",SEGMENTS_SWEPT " + LogLevel.DEBUG + " debug [view=lv]"
                                + ",REFRESH_FAILED " + LogLevel.ERROR + " error [view=lv]"
                                + ",TIMELINE_RESTORED " + LogLevel.INFO + " info [view=lv]]",
                        received.toString()
                );
            }
        });
    }

    @Test
    public void testEventTextHoldsTheLowByteOfEachCharPassedToDollar() throws Exception {
        // The log writes the low byte of each char $(CharSequence) gets, and the event's text holds
        // the same bytes: U+00F8 -> F8, U+4E2D -> 2D, U+6587 -> 87, then the ']' of I$(). F8 and 87 are
        // no UTF-8 on their own, so the line is at DEBUG, which the writer does not take: the logger
        // writes nothing, and JUnit's log paranoia does not refuse the line. The listener copies the
        // bytes, which do not decode, and whether the text calls itself ASCII.
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.INFO)) {
                final ObjList<String> deliveries = new ObjList<>();
                LiveViewEvent.setListener((event, level, message) -> {
                    final StringBuilder delivery = new StringBuilder();
                    delivery.append(event).append(' ').append(level).append(" isAscii=").append(message.isAscii()).append(':');
                    for (int i = 0, n = message.size(); i < n; i++) {
                        delivery.append(' ').append(String.format("%02X", message.byteAt(i) & 0xFF));
                    }
                    deliveries.add(delivery.toString());
                });
                LiveViewEvent.SEGMENTS_SWEPT.debug(log.log).$("v").$("\u00f8\u4e2d\u6587").I$();
                Assert.assertEquals("[SEGMENTS_SWEPT " + LogLevel.DEBUG + " isAscii=false: 76 F8 2D 87 5D]", deliveries.toString());
                Assert.assertNull("the logger wrote no line", log.takeLineOrNull());
            }
        });
    }

    @Test
    public void testEventTextIsTheLogLinesMessage() throws Exception {
        // Every LogRecord method the event's record forwards, once, and $(CharSequence) with an empty
        // sequence and with chars that are not ASCII: the event's text is the line the logger wrote,
        // without its timestamp, level and logger prefix.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    DirectUtf8Sink direct = new DirectUtf8Sink(16);
                    TestLog log = new TestLog(LogLevel.INFO)
            ) {
                direct.put("d\u00e9");
                LiveViewEvent.setListener(listener);
                final LogRecord record = LiveViewEvent.TIMELINE_RESTORED.info(log.log);
                record.$("ascii [view=").$((CharSequence) null)
                        .$(", empty=").$("").$(", notAscii=").$("\u0436 \u4e2d \uD83D\uDE00")
                        .$(", utf8=").$(new Utf8String("\u00e9\u20ac\uD83D\uDE00")).$(", nullUtf8=").$((Utf8Sequence) null)
                        .$(", direct=").$((DirectUtf8Sequence) direct)
                        .$(", int=").$(Integer.MIN_VALUE).$(", double=").$(-0.5).$(", long=").$(Long.MAX_VALUE)
                        .$(", bool=").$(true).$(", char=").$('x')
                        .$(", file=").$(new File("lv")).$(", object=").$((Object) new StringBuilder("sb"))
                        .$(", sinkable=").$((Sinkable) sink -> sink.putAscii("sinkable"))
                        .$(", long256=").$256(1, 2, 3, 4).$(", hex=").$hex(255).$(", hexPadded=").$hexPadded(255)
                        .$(", ip=").$ip(2_130_706_433L)
                        .$(", safeRange=").$safe("abcdef", 1, 3).$(", safeDirect=").$safe((DirectUtf8Sequence) direct)
                        .$(", safeUtf8=").$safe(new Utf8String("s\u00e9")).$(", safeAddr=").$safe(direct.lo(), direct.hi())
                        .$(", safeChars=").$safe("\u00e9t\u00e9")
                        .$(", size=").$size(3 * 1024 * 1024).$(", substr=").$substr(1, direct)
                        .$(", ts=").$ts(-1).$(", nanos=").$ts(NanosTimestampDriver.INSTANCE, 1_700_000_000_000_000_001L)
                        .$(", uuid=").$uuid(1, 2).$(", micro=").microTime(1_000_001)
                        .put('<');
                // the two bytes of U+00E9
                record.put((byte) 0xC3);
                record.put((byte) 0xA9);
                record.put(new Utf8String("put"));
                record.putNonAscii(direct.lo(), direct.hi());
                record.putAscii("ascii");
                record.I$();
                Assert.assertEquals(1, received.size());
                final String line = log.takeLine();
                // $(CharSequence) writes the low byte of each char: U+0436 -> '6', U+4E2D -> '-', and
                // the surrogate pair of U+1F600, U+D83D U+DE00 -> '=' NUL.
                TestUtils.assertContains(line, "ascii [view=null, empty=, notAscii=6 - =\u0000, utf8=");
                final String prefix = " " + LOGGER_NAME + " ";
                final int messageStart = line.indexOf(prefix) + prefix.length();
                Assert.assertEquals(
                        "TIMELINE_RESTORED " + LogLevel.INFO + " " + line.substring(messageStart, line.length() - Misc.EOL.length()),
                        received.getQuick(0)
                );
            }
        });
    }

    @Test
    public void testEventTextOfNullsOutOfRangeSubstringsAndRecordSinkCalls() throws Exception {
        // The null form of each argument that has one, a substring past the sequence's end, a
        // double the record formats as a Utf8Sink, and a ts() a caller adds: the event's text is
        // still the log line's message, and ts() adds to the line alone.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    DirectUtf8Sink direct = new DirectUtf8Sink(16);
                    TestLog log = new TestLog(LogLevel.INFO)
            ) {
                direct.put("ab");
                LiveViewEvent.setListener(listener);
                final LogRecord record = LiveViewEvent.TIMELINE_RESTORED.info(log.log);
                record.$("nulls [direct=").$((DirectUtf8Sequence) null)
                        .$(", file=").$((File) null).$(", object=").$((Object) null).$(", sinkable=").$((Sinkable) null)
                        .$(", safeDirect=").$safe((DirectUtf8Sequence) null).$(", safeUtf8=").$safe((Utf8Sequence) null)
                        .$(", safeChars=").$safe((CharSequence) null)
                        .$(", substrNull=").$substr(0, null).$(", substrPast=").$substr(5, direct)
                        .$(", substrNegative=").$substr(-1, direct)
                        .$(", double=");
                record.put(1.25);
                record.$(", secondDouble=");
                record.put(-2.5);
                record.$(", ts=");
                record.ts();
                record.I$();
                Assert.assertEquals(1, received.size());
                final String line = log.takeLine();
                final String prefix = " " + LOGGER_NAME + " ";
                final String message = line.substring(line.indexOf(prefix) + prefix.length(), line.length() - Misc.EOL.length());
                final int tsAt = message.indexOf(", ts=") + ", ts=".length();
                Assert.assertTrue("the line holds the caller's timestamp: " + message, message.length() > tsAt + 1);
                Assert.assertEquals(
                        "TIMELINE_RESTORED " + LogLevel.INFO + " " + message.substring(0, tsAt) + "]",
                        received.getQuick(0)
                );
                Assert.assertEquals(
                        "TIMELINE_RESTORED " + LogLevel.INFO + " nulls [direct=null, file=null, object=null, sinkable=null"
                                + ", safeDirect=null, safeUtf8=null, safeChars=null, substrNull=null"
                                + ", substrPast=WTF? substr? [from:5, sequence=ab, size=2]"
                                + ", substrNegative=WTF? substr? [from:-1, sequence=ab, size=2], double=1.25, secondDouble=-2.5, ts=]",
                        received.getQuick(0)
                );
            }
        });
    }

    @Test
    public void testListenerReceivesALineOfADisabledLevel() throws Exception {
        // The factory's writer takes INFO alone, so every other level is switched off and the logger
        // writes nothing for it; the listener still receives each event, with its level.
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.INFO)) {
                LiveViewEvent.setListener(listener);
                final LogRecord debug = LiveViewEvent.SEGMENTS_SWEPT.debug(log.log);
                Assert.assertTrue("the listener wants the line", debug.isEnabled());
                debug.$("debug [view=lv").I$();
                LiveViewEvent.REFRESH_FAILED.error(log.log).$("error [view=lv").I$();
                LiveViewEvent.REFRESH_BUDGET_EXHAUSTED.critical(log.log).$("critical [view=lv").I$();
                LiveViewEvent.UPGRADE_REBUILD_RESTATES_ROWS.advisory(log.log).$("advisory [view=lv").I$();
                Assert.assertEquals(
                        "[SEGMENTS_SWEPT " + LogLevel.DEBUG + " debug [view=lv]"
                                + ",REFRESH_FAILED " + LogLevel.ERROR + " error [view=lv]"
                                + ",REFRESH_BUDGET_EXHAUSTED " + LogLevel.CRITICAL + " critical [view=lv]"
                                + ",UPGRADE_REBUILD_RESTATES_ROWS " + LogLevel.ADVISORY + " advisory [view=lv]]",
                        received.toString()
                );
                Assert.assertNull("the logger wrote no line", log.takeLineOrNull());
            }
        });
    }

    @Test
    public void testListenerReceivesALineTheLoggerDrops() throws Exception {
        // A full ring drops a line that does not wait for a slot. The listener receives it all the
        // same, on the logging thread, before the line's $() returns.
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.INFO)) {
                for (int i = 0, n = log.factory.getQueueDepth(); i < n; i++) {
                    log.log.info().$("fill ").$(i).$();
                }
                LiveViewEvent.setListener(listener);
                LiveViewEvent.REFRESH_FAILED.info(log.log).$("live view refresh failed [view=").$("lv").$(", retryCount=").$(2).I$();
                Assert.assertEquals("[REFRESH_FAILED " + LogLevel.INFO + " live view refresh failed [view=lv, retryCount=2]]", received.toString());
                String line;
                int lines = 0;
                while ((line = log.takeLineOrNull()) != null) {
                    Assert.assertFalse("the ring was full: " + line, line.contains("live view refresh failed"));
                    lines++;
                }
                Assert.assertEquals(log.factory.getQueueDepth(), lines);
            }
        });
    }

    @Test
    public void testListenerReceivesEachLineOnce() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.INFO)) {
                LiveViewEvent.setListener(listener);
                LiveViewEvent.TIMELINE_RESTORED.info(log.log).$("a").$();
                LiveViewEvent.TIMELINE_RESTORED.info(log.log).$("b").I$();
                final LogRecord twice = LiveViewEvent.RUNTIME_RESTORED.info(log.log);
                twice.$();
                twice.$();
                Assert.assertEquals(
                        "[TIMELINE_RESTORED " + LogLevel.INFO + " a,TIMELINE_RESTORED " + LogLevel.INFO + " b],RUNTIME_RESTORED " + LogLevel.INFO + " ]",
                        received.toString()
                );
            }
        });
    }

    @Test
    public void testThrowableTextHoldsItsSuppressedAndCausesWithoutFrames() throws Exception {
        // The log writes a throwable's frames; the event's text keeps the class and message of the
        // throwable, of each suppressed one and of each cause, and stops at a circular reference.
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.INFO)) {
                final IOException cause = new IOException("cause");
                final IllegalStateException failure = new IllegalStateException("failure", cause);
                failure.addSuppressed(new RuntimeException("suppressed"));
                cause.initCause(new IllegalArgumentException("root"));
                final RuntimeException circular = new RuntimeException("circular");
                final RuntimeException loop = new RuntimeException((String) null, circular);
                circular.addSuppressed(loop);
                LiveViewEvent.setListener(listener);
                LiveViewEvent.REFRESH_FAILED.error(log.log).$("failed [error=").$(failure)
                        .$(", circular=").$(circular).$(", none=").$((Throwable) null).I$();
                Assert.assertEquals(
                        "[REFRESH_FAILED " + LogLevel.ERROR + " failed [error=java.lang.IllegalStateException: failure"
                                + "\n\tSuppressed: java.lang.RuntimeException: suppressed"
                                + "\nCaused by: java.io.IOException: cause"
                                + "\nCaused by: java.lang.IllegalArgumentException: root"
                                + ", circular=java.lang.RuntimeException: circular"
                                + "\n\tSuppressed: java.lang.RuntimeException"
                                + "\nCaused by: [CIRCULAR REFERENCE:java.lang.RuntimeException]"
                                + ", none=]]",
                        received.toString()
                );
            }
        });
    }

    @Test
    public void testThrowableWithNonAsciiClassNameEncodesUtf8() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.ERROR)) {
                final RuntimeException primary = LogParanoiaTest.newNonAsciiException(
                        "io/questdb/test/cairo/lv/T\u00e4bleException",
                        "boom-ascii"
                );
                final RuntimeException suppressed = LogParanoiaTest.newNonAsciiException(
                        "io/questdb/test/cairo/lv/S\u00fcppressedException",
                        "sup-\u00fc"
                );
                final RuntimeException cause = LogParanoiaTest.newNonAsciiException(
                        "io/questdb/test/cairo/lv/C\u00e4useException",
                        "cause-\u00f6"
                );
                primary.addSuppressed(suppressed);
                suppressed.initCause(primary);
                primary.initCause(cause);

                final AtomicBoolean isEventAscii = new AtomicBoolean(true);
                LiveViewEvent.setListener((event, level, message) -> {
                    isEventAscii.set(message.isAscii());
                    received.add(event + " " + level + " " + Utf8s.toString(message));
                });

                // First verify a non-ASCII class name with a pure-ASCII message marks the sink non-ASCII.
                final RuntimeException asciiMsgOnly = LogParanoiaTest.newNonAsciiException(
                        "io/questdb/test/cairo/lv/T\u00e4bleOnlyException",
                        "ascii-only"
                );
                LiveViewEvent.REFRESH_FAILED.error(log.log).$("failed ").$(asciiMsgOnly).$();
                Assert.assertFalse("non-ASCII class name must mark event text non-ASCII", isEventAscii.get());
                TestUtils.assertContains(received.getQuick(0), "io.questdb.test.cairo.lv.T\u00e4bleOnlyException: ascii-only");
                TestUtils.assertContains(log.takeLine(), "io.questdb.test.cairo.lv.T\u00e4bleOnlyException: ascii-only");

                LiveViewEvent.REFRESH_FAILED.error(log.log).$("failed ").$(primary).$();
                Assert.assertEquals(2, received.size());
                final String eventText = received.getQuick(1);
                TestUtils.assertContains(eventText, "io.questdb.test.cairo.lv.T\u00e4bleException: boom-ascii");
                TestUtils.assertContains(eventText, "\n\tSuppressed: io.questdb.test.cairo.lv.S\u00fcppressedException: sup-\u00fc");
                TestUtils.assertContains(eventText, "\nCaused by: [CIRCULAR REFERENCE:io.questdb.test.cairo.lv.T\u00e4bleException]");
                TestUtils.assertContains(eventText, "\nCaused by: io.questdb.test.cairo.lv.C\u00e4useException: cause-\u00f6");

                final String ringLine = log.takeLine();
                TestUtils.assertContains(ringLine, "io.questdb.test.cairo.lv.T\u00e4bleException: boom-ascii");
                TestUtils.assertContains(ringLine, "[CIRCULAR REFERENCE:io.questdb.test.cairo.lv.T\u00e4bleException: boom-ascii]");
                TestUtils.assertContains(ringLine, "Caused by: io.questdb.test.cairo.lv.C\u00e4useException: cause-\u00f6");
            }
        });
    }

    @Test
    public void testWithoutListenerReturnsTheLoggersOwnRecord() throws Exception {
        // No listener, as in production: the level method hands out the record the logger itself
        // hands out, so the event adds no record and no copy of the line.
        TestUtils.assertMemoryLeak(() -> {
            try (TestLog log = new TestLog(LogLevel.INFO)) {
                final LogRecord viaEvent = LiveViewEvent.TIMELINE_RESTORED.info(log.log);
                viaEvent.$("via event").$();
                final LogRecord direct = log.log.info();
                direct.$("direct").$();
                Assert.assertSame(direct, viaEvent);
                final LogRecord disabledViaEvent = LiveViewEvent.SEGMENTS_SWEPT.debug(log.log);
                disabledViaEvent.$();
                final LogRecord disabledDirect = log.log.debug();
                disabledDirect.$();
                Assert.assertSame(disabledDirect, disabledViaEvent);
                Assert.assertFalse(disabledViaEvent.isEnabled());
                TestUtils.assertContains(log.takeLine(), "via event");
                TestUtils.assertContains(log.takeLine(), "direct");
                Assert.assertNull(log.takeLineOrNull());
                Assert.assertEquals(0, received.size());

                LiveViewEvent.setListener(listener);
                LiveViewEvent.setListener(null);
                LiveViewEvent.TIMELINE_RESTORED.info(log.log).$("after the listener left").$();
                Assert.assertEquals(0, received.size());
            }
        });
    }

    // Logs one line through each level method, then takes the five lines off the ring in that order
    // and checks that each ends with the header the logger writes for its method's level. LogLevel
    // supplies the headers, not literals: LogLevel.init() switches them to their verbose form for
    // the whole JVM.
    private static void logALineAtEachLevelAndAssertItsHeader(TestLog log) {
        LiveViewEvent.UPGRADE_REBUILD_RESTATES_ROWS.advisory(log.log).$("advisory [view=lv").I$();
        LiveViewEvent.REFRESH_BUDGET_EXHAUSTED.critical(log.log).$("critical [view=lv").I$();
        LiveViewEvent.SEGMENTS_SWEPT.debug(log.log).$("debug [view=lv").I$();
        LiveViewEvent.REFRESH_FAILED.error(log.log).$("error [view=lv").I$();
        LiveViewEvent.TIMELINE_RESTORED.info(log.log).$("info [view=lv").I$();
        final String[] lineEnds = {
                LogLevel.ADVISORY_HEADER + LOGGER_NAME + " advisory [view=lv]" + Misc.EOL,
                LogLevel.CRITICAL_HEADER + LOGGER_NAME + " critical [view=lv]" + Misc.EOL,
                LogLevel.DEBUG_HEADER + LOGGER_NAME + " debug [view=lv]" + Misc.EOL,
                LogLevel.ERROR_HEADER + LOGGER_NAME + " error [view=lv]" + Misc.EOL,
                LogLevel.INFO_HEADER + LOGGER_NAME + " info [view=lv]" + Misc.EOL
        };
        for (String lineEnd : lineEnds) {
            final String line = log.takeLine();
            Assert.assertTrue("the line ends with [" + lineEnd + "]: [" + line + ']', line.endsWith(lineEnd));
        }
        Assert.assertNull("each level method writes one line", log.takeLineOrNull());
    }

    // A logger of a factory of its own: its one writer takes the levels the case gives it and never
    // consumes, so the case reads the lines off the ring itself, and the ring fills after
    // getQueueDepth() lines. The writer's levels share its one ring, so the lines of every level
    // come off it in the order the case logged them.
    private static class TestLog implements AutoCloseable {
        private final LogFactory factory = new LogFactory();
        private final Log log;
        private final AtomicReference<RingQueue<LogRecordUtf8Sink>> ring = new AtomicReference<>();
        private final AtomicReference<SCSequence> sequence = new AtomicReference<>();

        private TestLog(int writerLevels) {
            factory.add(new LogWriterConfig(writerLevels, (ring, seq, level) -> {
                this.ring.set(ring);
                this.sequence.set(seq);
                return new LogWriter() {
                    @Override
                    public void bindProperties(LogFactory factory) {
                    }

                    @Override
                    public boolean run(@NotNull WorkerContext workerContext) {
                        return false;
                    }
                };
            }));
            factory.bind();
            log = factory.create(LOGGER_NAME, false);
        }

        @Override
        public void close() {
            factory.close();
        }

        String takeLine() {
            final String line = takeLineOrNull();
            Assert.assertNotNull("the logger wrote no line", line);
            return line;
        }

        String takeLineOrNull() {
            final SCSequence seq = sequence.get();
            final long cursor = seq.next();
            if (cursor < 0) {
                return null;
            }
            final String line = ring.get().get(cursor).toString();
            seq.done(cursor);
            return line;
        }
    }
}
