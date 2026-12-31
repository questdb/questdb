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
import io.questdb.cairo.lv.LiveViewEventListener;
import io.questdb.log.LogLevel;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Records the {@link LiveViewEvent}s live view code logs, for a test to assert on instead of
 * the captured log. A live view line reaches the recorder on the thread that logs it, before
 * that thread's log call returns, whether or not the asynchronous log keeps the line: when the
 * code under test returns, every line it logged is here, with nothing to drain.
 * <p>
 * Each event's text is the line's message without the log's timestamp, level and logger
 * prefix, and a throwable in it shows its class and message without the stack frames. An
 * assertion names the event it expects, so a line that is not logged fails it whatever the
 * line says. A fragment, where an assertion takes one, has to occur in the text of an event
 * the assertion names; the forms that take a fragment and no event read every recorded event,
 * for text such as an exception message that more than one event can carry.
 * <p>
 * The recorder holds what it recorded between {@link #start()} and {@link #stop()}; a stopped
 * recorder still answers assertions. Several recorders can record at once.
 */
public final class LiveViewEventRecorder implements QuietCloseable {
    private static final LiveViewEventListener DISPATCHER = LiveViewEventRecorder::dispatch;
    private static final CopyOnWriteArrayList<LiveViewEventRecorder> RECORDING = new CopyOnWriteArrayList<>();
    private final ObjList<Event> events = new ObjList<>();
    // The hold holdDeliveries() puts on the deliveries of one event, null for none. The monitor
    // of events guards it and the four fields that follow.
    private LiveViewEvent heldEvent;
    // The threads waiting in awaitLogged() for heldEvent. A held delivery ends once there is one.
    private int heldEventAwaiterCount;
    private int holdCount;
    private long holdTimeoutMs;
    private int holdsReleasedByAwait;
    private boolean isRecording;

    /**
     * Stops every recorder still recording. A test's cleanup calls it, so that a test that
     * failed before it stopped its recorder does not leave it recording into the next test.
     */
    public static void stopAll() {
        for (LiveViewEventRecorder recorder : RECORDING) {
            recorder.stop();
        }
    }

    public void assertLogged(LiveViewEvent event) {
        if (count(event) == 0) {
            Assert.fail(event + " was not logged, recorded events:\n" + dump());
        }
    }

    public void assertLogged(LiveViewEvent event, CharSequence fragment) {
        final String needle = fragment.toString();
        if (count(e -> e.event == event && e.message.contains(needle)) == 0) {
            Assert.fail(event + " containing '" + needle + "' was not logged, recorded events:\n" + dump());
        }
    }

    /**
     * Passes when some recorded event's text holds {@code fragment}. For text more than one
     * event can carry, such as an exception message; name the event where there is one.
     */
    public void assertLogged(CharSequence fragment) {
        final String needle = fragment.toString();
        if (count(e -> e.message.contains(needle)) == 0) {
            Assert.fail("no event containing '" + needle + "' was logged, recorded events:\n" + dump());
        }
    }

    /**
     * Passes when an event of {@code event} whose text holds {@code fragment} was recorded after
     * the first event of {@code marker} whose text holds {@code markerFragment}.
     */
    public void assertLoggedAfter(
            LiveViewEvent marker,
            CharSequence markerFragment,
            LiveViewEvent event,
            CharSequence fragment
    ) {
        final String markerNeedle = markerFragment.toString();
        final String needle = fragment.toString();
        synchronized (events) {
            int i = 0;
            final int n = events.size();
            while (i < n && !(events.getQuick(i).event == marker && events.getQuick(i).message.contains(markerNeedle))) {
                i++;
            }
            for (i++; i < n; i++) {
                final Event e = events.getQuick(i);
                if (e.event == event && e.message.contains(needle)) {
                    return;
                }
            }
        }
        Assert.fail(event + " containing '" + needle + "' was not logged after " + marker + " containing '"
                + markerNeedle + "', recorded events:\n" + dump());
    }

    public void assertLoggedAtLevel(LiveViewEvent event, int level, CharSequence fragment) {
        final String needle = fragment.toString();
        if (count(e -> e.event == event && e.level == level && e.message.contains(needle)) == 0) {
            Assert.fail(event + " at level " + levelName(level) + " containing '" + needle
                    + "' was not logged, recorded events:\n" + dump());
        }
    }

    public void assertLoggedRE(LiveViewEvent event, String regex) {
        final Pattern pattern = Pattern.compile(regex);
        if (count(e -> e.event == event && pattern.matcher(e.message).find()) == 0) {
            Assert.fail(event + " matching '" + regex + "' was not logged, recorded events:\n" + dump());
        }
    }

    /**
     * Passes when an event of {@code event} logged at {@code level} matches {@code regex}: for a
     * test that pins the level an operator's alerting keys on.
     */
    public void assertLoggedRE(LiveViewEvent event, int level, String regex) {
        final Pattern pattern = Pattern.compile(regex);
        if (count(e -> e.event == event && e.level == level && pattern.matcher(e.message).find()) == 0) {
            Assert.fail(event + " at level " + levelName(level) + " matching '" + regex
                    + "' was not logged, recorded events:\n" + dump());
        }
    }

    /**
     * Passes when some recorded event's text matches {@code regex}. For text more than one event
     * can carry, such as an exception message; name the event where there is one.
     */
    public void assertLoggedRE(String regex) {
        final Pattern pattern = Pattern.compile(regex);
        if (count(e -> pattern.matcher(e.message).find()) == 0) {
            Assert.fail("no event matching '" + regex + "' was logged, recorded events:\n" + dump());
        }
    }

    public void assertNotLogged(LiveViewEvent... events) {
        for (LiveViewEvent event : events) {
            final Event logged = first(e -> e.event == event);
            if (logged != null) {
                Assert.fail(event + " was logged: " + logged);
            }
        }
    }

    public void assertNotLogged(LiveViewEvent event, CharSequence fragment) {
        final String needle = fragment.toString();
        final Event logged = first(e -> e.event == event && e.message.contains(needle));
        if (logged != null) {
            Assert.fail(event + " containing '" + needle + "' was logged: " + logged);
        }
    }

    /**
     * Fails when some recorded event's text holds {@code fragment}. For text more than one
     * event can carry, such as an exception message; name the events where there are some.
     */
    public void assertNotLogged(CharSequence fragment) {
        final String needle = fragment.toString();
        final Event logged = first(e -> e.message.contains(needle));
        if (logged != null) {
            Assert.fail("an event containing '" + needle + "' was logged: " + logged);
        }
    }

    /**
     * Fails when an event of {@code event} whose text holds {@code fragment} was recorded after
     * the first event of {@code marker} whose text holds {@code markerFragment}. Passes when no
     * such marker was recorded.
     */
    public void assertNotLoggedAfter(
            LiveViewEvent marker,
            CharSequence markerFragment,
            LiveViewEvent event,
            CharSequence fragment
    ) {
        final String markerNeedle = markerFragment.toString();
        final String needle = fragment.toString();
        synchronized (events) {
            int i = 0;
            final int n = events.size();
            while (i < n && !(events.getQuick(i).event == marker && events.getQuick(i).message.contains(markerNeedle))) {
                i++;
            }
            for (i++; i < n; i++) {
                final Event e = events.getQuick(i);
                if (e.event == event && e.message.contains(needle)) {
                    Assert.fail(event + " containing '" + needle + "' was logged after " + marker + ": " + e);
                }
            }
        }
    }

    public void assertNotLoggedAtLevel(int level) {
        final Event logged = first(e -> e.level == level);
        if (logged != null) {
            Assert.fail("an event was logged at level " + levelName(level) + ": " + logged);
        }
    }

    public void assertNotLoggedRE(String regex) {
        final Pattern pattern = Pattern.compile(regex);
        final Event logged = first(e -> pattern.matcher(e.message).find());
        if (logged != null) {
            Assert.fail("an event matching '" + regex + "' was logged: " + logged);
        }
    }

    public void assertOnlyOnce(LiveViewEvent event) {
        Assert.assertEquals(event + " count, recorded events:\n" + dump(), 1, count(event));
    }

    /**
     * Passes when {@code regex} matches exactly once across the texts of the recorded events
     * of {@code event}.
     */
    public void assertOnlyOnce(LiveViewEvent event, String regex) {
        final Pattern pattern = Pattern.compile(regex);
        int matches = 0;
        synchronized (events) {
            for (int i = 0, n = events.size(); i < n; i++) {
                final Event e = events.getQuick(i);
                if (e.event == event) {
                    final Matcher matcher = pattern.matcher(e.message);
                    while (matcher.find()) {
                        matches++;
                    }
                }
            }
        }
        Assert.assertEquals(event + " matching '" + regex + "', recorded events:\n" + dump(), 1, matches);
    }

    /**
     * Waits until an event of {@code event} whose text holds {@code fragment} is recorded, for
     * a line a thread other than the test's logs. Its wait ends the holds
     * {@link #holdDeliveries} puts on the deliveries of {@code event}.
     */
    public void awaitLogged(LiveViewEvent event, CharSequence fragment, long timeoutMs) throws InterruptedException {
        final String needle = fragment.toString();
        final long deadlineNanos = System.nanoTime() + timeoutMs * 1_000_000L;
        synchronized (events) {
            while (count(e -> e.event == event && e.message.contains(needle)) == 0) {
                final long remainingMs = (deadlineNanos - System.nanoTime()) / 1_000_000L;
                if (remainingMs <= 0) {
                    Assert.fail("timed out waiting for " + event + " containing '" + needle + "', recorded events:\n" + dump());
                }
                final boolean isAwaitingHeldEvent = event == heldEvent;
                if (isAwaitingHeldEvent) {
                    heldEventAwaiterCount++;
                    events.notifyAll();
                }
                try {
                    events.wait(remainingMs);
                } finally {
                    if (isAwaitingHeldEvent) {
                        heldEventAwaiterCount--;
                    }
                }
            }
        }
    }

    public void clear() {
        synchronized (events) {
            events.clear();
        }
    }

    @Override
    public void close() {
        stop();
    }

    public int count(LiveViewEvent event) {
        return count(e -> e.event == event);
    }

    public int count(LiveViewEvent event, CharSequence fragment) {
        final String needle = fragment.toString();
        return count(e -> e.event == event && e.message.contains(needle));
    }

    /**
     * The recorded events whose text holds {@code fragment}, whatever their event. For text more
     * than one event can carry, such as an exception message.
     */
    public int count(CharSequence fragment) {
        final String needle = fragment.toString();
        return count(e -> e.message.contains(needle));
    }

    /**
     * The deliveries the recorder held since {@link #holdDeliveries} named their event.
     */
    public int getHoldCount() {
        synchronized (events) {
            return holdCount;
        }
    }

    /**
     * The held deliveries a thread waiting in {@link #awaitLogged} released, rather than the
     * hold's timeout.
     */
    public int getHoldsReleasedByAwait() {
        synchronized (events) {
            return holdsReleasedByAwait;
        }
    }

    /**
     * Holds each later delivery of {@code event} on the thread that logs it, before the recorder
     * records it, until a thread waits for {@code event} in {@link #awaitLogged} or
     * {@code timeoutMs} passes. A test turns it on to force the order in which a line another
     * thread logs reaches the recorder only once the test waits for it, the order a logging
     * thread descheduled just ahead of its log call leaves: an assertion that reads the recorder
     * without waiting for the line misses it. The call starts {@link #getHoldCount()} and
     * {@link #getHoldsReleasedByAwait()} from zero; {@link #start()} turns the hold off.
     */
    public void holdDeliveries(LiveViewEvent event, long timeoutMs) {
        synchronized (events) {
            heldEvent = event;
            holdTimeoutMs = timeoutMs;
            holdCount = 0;
            holdsReleasedByAwait = 0;
        }
    }

    /**
     * The position the next recorded event takes, for {@link #since(int)} to read from. A
     * {@link #clear()} or {@link #start()} invalidates it.
     */
    public int mark() {
        synchronized (events) {
            return events.size();
        }
    }

    /**
     * The texts of the recorded events of {@code event}, in the order they were logged.
     */
    public ObjList<String> messages(LiveViewEvent event) {
        final ObjList<String> messages = new ObjList<>();
        synchronized (events) {
            for (int i = 0, n = events.size(); i < n; i++) {
                final Event e = events.getQuick(i);
                if (e.event == event) {
                    messages.add(e.message);
                }
            }
        }
        return messages;
    }

    /**
     * A stopped recorder holding the events recorded from {@code mark} on, which {@link #mark()}
     * returned, for assertions over the part of a test that followed the mark.
     */
    public LiveViewEventRecorder since(int mark) {
        final LiveViewEventRecorder since = new LiveViewEventRecorder();
        synchronized (events) {
            Assert.assertTrue("mark " + mark + " is past the " + events.size() + " recorded events", mark <= events.size());
            for (int i = mark, n = events.size(); i < n; i++) {
                since.events.add(events.getQuick(i));
            }
        }
        return since;
    }

    /**
     * Drops the recorded events, turns off {@link #holdDeliveries}, and records from now on.
     */
    public void start() {
        clear();
        synchronized (events) {
            heldEvent = null;
            holdCount = 0;
            holdsReleasedByAwait = 0;
        }
        synchronized (RECORDING) {
            if (!isRecording) {
                isRecording = true;
                RECORDING.add(this);
                LiveViewEvent.setListener(DISPATCHER);
            }
        }
    }

    /**
     * Stops recording and keeps what was recorded. A second call does nothing.
     */
    public void stop() {
        synchronized (RECORDING) {
            if (isRecording) {
                isRecording = false;
                RECORDING.remove(this);
                if (RECORDING.isEmpty()) {
                    LiveViewEvent.setListener(null);
                }
            }
        }
    }

    private static void dispatch(LiveViewEvent event, int level, Utf8Sequence message) {
        final Event recorded = new Event(event, level, Utf8s.toString(message));
        for (LiveViewEventRecorder recorder : RECORDING) {
            recorder.record(recorded);
        }
    }

    private static String levelName(int level) {
        if (level == LogLevel.DEBUG) {
            return "DEBUG";
        }
        if (level == LogLevel.INFO) {
            return "INFO";
        }
        if (level == LogLevel.ERROR) {
            return "ERROR";
        }
        if (level == LogLevel.CRITICAL) {
            return "CRITICAL";
        }
        if (level == LogLevel.ADVISORY) {
            return "ADVISORY";
        }
        return Integer.toString(level);
    }

    private int count(Predicate<Event> predicate) {
        int count = 0;
        synchronized (events) {
            for (int i = 0, n = events.size(); i < n; i++) {
                if (predicate.test(events.getQuick(i))) {
                    count++;
                }
            }
        }
        return count;
    }

    private String dump() {
        final StringBuilder sb = new StringBuilder();
        synchronized (events) {
            for (int i = 0, n = events.size(); i < n; i++) {
                sb.append(events.getQuick(i)).append('\n');
            }
        }
        return sb.toString();
    }

    private @Nullable Event first(Predicate<Event> predicate) {
        synchronized (events) {
            for (int i = 0, n = events.size(); i < n; i++) {
                final Event e = events.getQuick(i);
                if (predicate.test(e)) {
                    return e;
                }
            }
        }
        return null;
    }

    // Waits on the monitor of events, which the wait leaves free for awaitLogged(), until a thread
    // waits there for the held event or the hold times out. An interrupt ends the hold and stays
    // set for the logging thread.
    private void hold() {
        holdCount++;
        final long deadlineNanos = System.nanoTime() + holdTimeoutMs * 1_000_000L;
        while (heldEventAwaiterCount == 0) {
            final long remainingMs = (deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remainingMs <= 0) {
                return;
            }
            try {
                events.wait(remainingMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        holdsReleasedByAwait++;
    }

    private void record(Event event) {
        synchronized (events) {
            if (event.event == heldEvent) {
                hold();
            }
            events.add(event);
            events.notifyAll();
        }
    }

    private record Event(LiveViewEvent event, int level, String message) {
        @Override
        public String toString() {
            return levelName(level) + ' ' + event + ' ' + message;
        }
    }
}
