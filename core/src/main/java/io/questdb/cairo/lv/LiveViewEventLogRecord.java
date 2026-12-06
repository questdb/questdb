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

package io.questdb.cairo.lv;

import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.log.LogRecord;
import io.questdb.network.Net;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.File;

/**
 * The record {@link LiveViewEvent} hands out while a {@link LiveViewEventListener} is installed.
 * It forwards every call to the logger's own record, so the log line is exactly what it would be
 * without a listener, and renders the same message into its own heap sink. On {@code $()} it
 * hands that text to the listener on the logging thread: the listener sees the line even when
 * the logger's ring is full and drops it, or when the line's level is switched off.
 * <p>
 * The text omits the timestamp, level and logger prefix the logger writes before the message,
 * and a throwable's stack frames: it holds the throwable's class and message, and those of its
 * suppressed throwables and causes.
 * <p>
 * Production never creates one: {@link LiveViewEvent} returns the logger's own record when no
 * listener is installed, so this class allocates only under a test.
 */
final class LiveViewEventLogRecord implements LogRecord {
    private final LogRecord delegate;
    private final LiveViewEvent event;
    private final int level;
    private final LiveViewEventListener listener;
    private final Utf8StringSink text = new Utf8StringSink();
    private boolean isDelivered;
    private int[] ryuScratch;

    LiveViewEventLogRecord(LogRecord delegate, LiveViewEvent event, int level, LiveViewEventListener listener) {
        this.delegate = delegate;
        this.event = event;
        this.level = level;
        this.listener = listener;
    }

    @Override
    public void $() {
        try {
            delegate.$();
        } finally {
            deliver();
        }
    }

    // The log writes the low byte of each char (HeapLogRecordUtf8Sink.putAscii()), which is the char
    // itself only for ASCII. The text takes the same bytes, so a name a site passes to $ instead of
    // $safe shows in the event as the log writes it; putAny() keeps isAscii() true to those bytes,
    // where putAscii() would not.
    @Override
    public LogRecord $(@Nullable CharSequence sequence) {
        delegate.$(sequence);
        if (sequence == null) {
            text.putAscii("null");
        } else {
            for (int i = 0, n = sequence.length(); i < n; i++) {
                text.putAny((byte) sequence.charAt(i));
            }
        }
        return this;
    }

    @Override
    public LogRecord $(@Nullable Utf8Sequence sequence) {
        delegate.$(sequence);
        if (sequence == null) {
            text.putAscii("null");
        } else {
            text.put(sequence);
        }
        return this;
    }

    @Override
    public LogRecord $(@Nullable DirectUtf8Sequence sequence) {
        delegate.$(sequence);
        if (sequence == null) {
            text.putAscii("null");
        } else {
            text.put(sequence);
        }
        return this;
    }

    @Override
    public LogRecord $(int x) {
        delegate.$(x);
        text.put(x);
        return this;
    }

    @Override
    public LogRecord $(double x) {
        delegate.$(x);
        text.put(x);
        return this;
    }

    @Override
    public LogRecord $(long l) {
        delegate.$(l);
        text.put(l);
        return this;
    }

    @Override
    public LogRecord $(boolean x) {
        delegate.$(x);
        text.put(x);
        return this;
    }

    @Override
    public LogRecord $(char c) {
        delegate.$(c);
        text.put(c);
        return this;
    }

    @Override
    public LogRecord $(@Nullable Throwable e) {
        delegate.$(e);
        if (e != null) {
            putThrowable(e, "", new ObjHashSet<>());
        }
        return this;
    }

    @Override
    public LogRecord $(@Nullable File x) {
        delegate.$(x);
        putNullable(x == null ? null : x.getAbsolutePath());
        return this;
    }

    @Override
    public LogRecord $(@Nullable Object x) {
        delegate.$(x);
        putNullable(x == null ? null : x.toString());
        return this;
    }

    @Override
    public LogRecord $(@Nullable Sinkable x) {
        delegate.$(x);
        if (x == null) {
            text.putAscii("null");
        } else {
            x.toSink(text);
        }
        return this;
    }

    @Override
    public LogRecord $256(long a, long b, long c, long d) {
        delegate.$256(a, b, c, d);
        Numbers.appendLong256(a, b, c, d, text);
        return this;
    }

    @Override
    public LogRecord $hex(long value) {
        delegate.$hex(value);
        Numbers.appendHex(text, value, false);
        return this;
    }

    @Override
    public LogRecord $hexPadded(long value) {
        delegate.$hexPadded(value);
        Numbers.appendHex(text, value, true);
        return this;
    }

    @Override
    public LogRecord $ip(long ip) {
        delegate.$ip(ip);
        Net.appendIP4(text, ip);
        return this;
    }

    @Override
    public LogRecord $safe(@NotNull CharSequence sequence, int lo, int hi) {
        delegate.$safe(sequence, lo, hi);
        text.put(sequence, lo, hi);
        return this;
    }

    @Override
    public LogRecord $safe(@Nullable DirectUtf8Sequence sequence) {
        delegate.$safe(sequence);
        if (sequence == null) {
            text.putAscii("null");
        } else {
            Utf8s.putSafe(sequence.lo(), sequence.hi(), text);
        }
        return this;
    }

    @Override
    public LogRecord $safe(@Nullable Utf8Sequence sequence) {
        delegate.$safe(sequence);
        if (sequence == null) {
            text.putAscii("null");
        } else {
            Utf8s.putSafe(sequence, text);
        }
        return this;
    }

    @Override
    public LogRecord $safe(long lo, long hi) {
        delegate.$safe(lo, hi);
        Utf8s.putSafe(lo, hi, text);
        return this;
    }

    @Override
    public LogRecord $safe(@Nullable CharSequence sequence) {
        delegate.$safe(sequence);
        putNullable(sequence);
        return this;
    }

    @Override
    public LogRecord $size(long memoryBytes) {
        delegate.$size(memoryBytes);
        text.putSize(memoryBytes);
        return this;
    }

    @Override
    public LogRecord $substr(int from, @Nullable DirectUtf8Sequence sequence) {
        delegate.$substr(from, sequence);
        if (sequence == null) {
            text.putAscii("null");
        } else if (from > -1 && sequence.size() > from) {
            text.putNonAscii(sequence.lo() + from, sequence.hi());
        } else {
            // the logger's own report of an out-of-range substring
            text.putAscii("WTF? substr? [from:").put(from)
                    .putAscii(", sequence=").put(sequence)
                    .putAscii(", size=").put(sequence.size())
                    .putAscii(']');
        }
        return this;
    }

    @Override
    public LogRecord $ts(long x) {
        delegate.$ts(x);
        text.putISODate(x);
        return this;
    }

    @Override
    public LogRecord $ts(TimestampDriver driver, long x) {
        delegate.$ts(driver, x);
        text.putISODate(driver, x);
        return this;
    }

    @Override
    public LogRecord $uuid(long lo, long hi) {
        delegate.$uuid(lo, hi);
        Numbers.appendUuid(lo, hi, text);
        return this;
    }

    @Override
    public void I$() {
        try {
            delegate.I$();
        } finally {
            text.putAscii(']');
            deliver();
        }
    }

    // The listener wants the line whether or not the logger writes it.
    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public LogRecord microTime(long x) {
        delegate.microTime(x);
        MicrosTimestampDriver.INSTANCE.append(text, x);
        return this;
    }

    @Override
    public Utf8Sink put(@Nullable Utf8Sequence us) {
        delegate.put(us);
        text.put(us);
        return this;
    }

    // Utf8Sink's putAscii() writes ASCII through put(byte), which the log's sink takes whatever the
    // byte is; the text sink's put(byte) takes only non-ASCII bytes, and putAny(byte) takes either.
    @Override
    public Utf8Sink put(byte b) {
        delegate.put(b);
        text.putAny(b);
        return this;
    }

    @Override
    public LogRecord put(char c) {
        delegate.put(c);
        text.put(c);
        return this;
    }

    @Override
    public Utf8Sink putNonAscii(long lo, long hi) {
        delegate.putNonAscii(lo, hi);
        text.putNonAscii(lo, hi);
        return this;
    }

    @Override
    public int[] ryuScratch() {
        if (ryuScratch == null) {
            ryuScratch = new int[1];
        }
        return ryuScratch;
    }

    // The prefix the logger wrote before handing out this record is not part of the event's text.
    @Override
    public LogRecord ts() {
        delegate.ts();
        return this;
    }

    private void deliver() {
        if (!isDelivered) {
            isDelivered = true;
            listener.onEvent(event, level, text);
        }
    }

    private void putNullable(@Nullable CharSequence sequence) {
        if (sequence == null) {
            text.putAscii("null");
        } else {
            text.put(sequence);
        }
    }

    // The log writes the class and message, then the stack frames, then each suppressed throwable
    // and the cause the same way; this keeps everything but the frames. The set of throwables
    // already written is the kind the log keeps, so both stop at the same circular reference.
    private void putThrowable(Throwable e, String caption, ObjHashSet<Throwable> seen) {
        if (!seen.add(e)) {
            text.putAscii(caption).putAscii("[CIRCULAR REFERENCE:").putAscii(e.getClass().getName()).putAscii(']');
            return;
        }
        text.putAscii(caption).putAscii(e.getClass().getName());
        if (e.getMessage() != null) {
            text.putAscii(": ").put(e.getMessage());
        }
        for (Throwable suppressed : e.getSuppressed()) {
            putThrowable(suppressed, "\n\tSuppressed: ", seen);
        }
        final Throwable cause = e.getCause();
        if (cause != null) {
            putThrowable(cause, "\nCaused by: ", seen);
        }
    }
}
