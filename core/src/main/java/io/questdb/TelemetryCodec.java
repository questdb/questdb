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

package io.questdb;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cutlass.json.JsonException;
import io.questdb.cutlass.json.JsonLexer;
import io.questdb.cutlass.json.JsonParser;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public final class TelemetryCodec implements QuietCloseable {
    // Matches the legacy /exec column schema expected by the telemetry collector.
    private static final String ADD_BODY_PREFIX = "{\"columns\":[{\"name\":\"cast\",\"type\":\"LONG\"},{\"name\":\"cast1\",\"type\":\"SHORT\"},{\"name\":\"cast2\",\"type\":\"SHORT\"}],\"dataset\":[";
    private static final String LAST_UPDATED = "lastUpdated";
    private static final long MAX_RETRY_AFTER_SECONDS = Long.MAX_VALUE / 1_000L;

    private final DirectUtf8Sink bodySink;
    private final ConfigReplyParser configReplyParser = new ConfigReplyParser();
    private final JsonLexer jsonLexer;
    private final int maxRequestBodyBytes;
    private final TelemetryReader.UsageRowSink usageRowSink = this::appendUsageRow;
    private boolean hasParsedCursor;
    private boolean isAddBodyOverflowed;
    private int lastPreparedRowCount;
    private long parsedCursorMicros = Long.MIN_VALUE;

    public TelemetryCodec(int maxRequestBodyBytes) {
        this.maxRequestBodyBytes = maxRequestBodyBytes;
        DirectUtf8Sink localBodySink = null;
        JsonLexer localJsonLexer = null;
        try {
            localBodySink = new DirectUtf8Sink(Math.min(4096, Math.max(256, maxRequestBodyBytes)));
            localJsonLexer = new JsonLexer(0, 0);
        } catch (Throwable th) {
            Throwable cleanup = Misc.freeBestEffort(th, localJsonLexer);
            Misc.freeBestEffort(cleanup, localBodySink);
            throw th;
        }
        this.bodySink = localBodySink;
        this.jsonLexer = localJsonLexer;
    }

    public static long parseRetryAfterMillis(@Nullable Utf8Sequence value) {
        if (value == null || value.size() <= 0) {
            return -1L;
        }
        int lo = 0;
        int hi = value.size();
        while (lo < hi && (value.byteAt(lo) == ' ' || value.byteAt(lo) == '\t')) {
            lo++;
        }
        while (hi > lo && (value.byteAt(hi - 1) == ' ' || value.byteAt(hi - 1) == '\t')) {
            hi--;
        }
        if (lo == hi) {
            return -1L;
        }
        long seconds = 0L;
        boolean isOverflowed = false;
        for (int i = lo; i < hi; i++) {
            final byte b = value.byteAt(i);
            if (b < '0' || b > '9') {
                return -1L;
            }
            if (!isOverflowed) {
                if (seconds > (MAX_RETRY_AFTER_SECONDS - (b - '0')) / 10L) {
                    isOverflowed = true;
                } else {
                    seconds = seconds * 10L + (b - '0');
                }
            }
        }
        return isOverflowed ? Long.MAX_VALUE : seconds * 1_000L;
    }

    public static int parseStatusCode(@NotNull Utf8Sequence protocolLine, @Nullable Utf8Sequence statusCode) {
        if (statusCode == null || statusCode.size() != 3
                || !(Utf8s.startsWithAscii(protocolLine, "HTTP/1.1 ") || Utf8s.startsWithAscii(protocolLine, "HTTP/1.0 "))) {
            return -1;
        }
        int code = 0;
        for (int i = 0; i < 3; i++) {
            final byte b = statusCode.byteAt(i);
            if (b < '0' || b > '9') {
                return -1;
            }
            code = code * 10 + (b - '0');
        }
        return code >= 100 ? code : -1;
    }

    public void beginAddBody() {
        bodySink.clear();
        bodySink.putAscii(ADD_BODY_PREFIX);
        lastPreparedRowCount = 0;
        isAddBodyOverflowed = bodySink.size() > maxRequestBodyBytes;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, jsonLexer);
        failure = Misc.freeBestEffort(failure, bodySink);
        CairoException.rethrowCleanupFailure(failure);
    }

    public boolean encodeAddEnt(@NotNull TelemetryReader.InstanceRow row, @NotNull CharSequence releaseType) {
        bodySink.clear();
        bodySink.putAscii('{');
        putInstanceRow(bodySink, row);
        bodySink.putAscii(",\"releaseType\":");
        putNullableString(bodySink, releaseType);
        bodySink.putAscii(",\"sender\":\"server\"}");
        return bodySink.size() <= maxRequestBodyBytes;
    }

    public boolean encodeConfig(@NotNull TelemetryReader.InstanceRow row) {
        bodySink.clear();
        bodySink.putAscii('{');
        putInstanceRow(bodySink, row);
        bodySink.putAscii('}');
        return bodySink.size() <= maxRequestBodyBytes;
    }

    public boolean finishAddBody(@NotNull TelemetryReader.InstanceRow row) {
        if (isAddBodyOverflowed || lastPreparedRowCount == 0) {
            return false;
        }
        bodySink.putAscii("],\"id\":\"");
        Numbers.appendLong256(row.id, bodySink);
        bodySink.putAscii("\",\"version\":");
        putNullableString(bodySink, row.getVersion());
        bodySink.putAscii(",\"os\":");
        putNullableString(bodySink, row.getOs());
        bodySink.putAscii(",\"package\":");
        putNullableString(bodySink, row.getPackageName());
        bodySink.putAscii(",\"sender\":\"server\"}");
        if (bodySink.size() > maxRequestBodyBytes) {
            isAddBodyOverflowed = true;
            return false;
        }
        return true;
    }

    public @NotNull DirectUtf8Sequence getBody() {
        return bodySink;
    }

    public long getParsedCursorMicros() {
        return parsedCursorMicros;
    }

    public @NotNull TelemetryReader.UsageRowSink getUsageRowSink() {
        return usageRowSink;
    }

    public boolean hasParsedCursor() {
        return hasParsedCursor;
    }

    public boolean parseConfigReply(@NotNull DirectUtf8Sequence body) {
        hasParsedCursor = false;
        parsedCursorMicros = Long.MIN_VALUE;
        if (!configReplyParser.parse(body)) {
            return false;
        }
        hasParsedCursor = configReplyParser.hasCursor;
        parsedCursorMicros = configReplyParser.cursorMicros;
        return true;
    }

    public void resetCapacity() {
        bodySink.resetCapacity();
    }

    private static boolean isDigits(CharSequence s, int lo, int hi) {
        for (int i = lo; i < hi; i++) {
            if (Numbers.notDigit(s.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static long parseIsoUtcTimestamp(CharSequence s) {
        final int len = s.length();
        if (len < 20
                || !isDigits(s, 0, 4) || s.charAt(4) != '-'
                || !isDigits(s, 5, 7) || s.charAt(7) != '-'
                || !isDigits(s, 8, 10) || s.charAt(10) != 'T'
                || !isDigits(s, 11, 13) || s.charAt(13) != ':'
                || !isDigits(s, 14, 16) || s.charAt(16) != ':'
                || !isDigits(s, 17, 19)) {
            return Numbers.LONG_NULL;
        }
        int p = 19;
        if (s.charAt(p) == '.') {
            final int fractionLo = ++p;
            while (p < len && !Numbers.notDigit(s.charAt(p))) {
                p++;
            }
            final int fractionDigits = p - fractionLo;
            if (fractionDigits < 1 || fractionDigits > 9 || p >= len) {
                return Numbers.LONG_NULL;
            }
        }
        final char tz = s.charAt(p);
        final int tailLen = len - p;
        final boolean isValidTail;
        if (tz == 'Z') {
            isValidTail = tailLen == 1;
        } else if (tz == '+' || tz == '-') {
            isValidTail = (tailLen == 6 && isDigits(s, p + 1, p + 3) && s.charAt(p + 3) == ':' && isDigits(s, p + 4, p + 6))
                    || (tailLen == 5 && isDigits(s, p + 1, p + 5));
        } else {
            isValidTail = false;
        }
        if (!isValidTail) {
            return Numbers.LONG_NULL;
        }
        try {
            return MicrosTimestampDriver.INSTANCE.parseFloor(s, 0, len);
        } catch (NumericException e) {
            return Numbers.LONG_NULL;
        }
    }

    private static void putInstanceRow(DirectUtf8Sink sink, TelemetryReader.InstanceRow row) {
        sink.putAscii("\"id\":\"");
        Numbers.appendLong256(row.id, sink);
        sink.putAscii("\",\"enabled\":");
        sink.put(row.isEnabled);
        sink.putAscii(",\"version\":");
        putNullableString(sink, row.getVersion());
        sink.putAscii(",\"os\":");
        putNullableString(sink, row.getOs());
        sink.putAscii(",\"package\":");
        putNullableString(sink, row.getPackageName());
        sink.putAscii(",\"instance_name\":");
        putNullableString(sink, row.getInstanceName());
        sink.putAscii(",\"instance_type\":");
        putNullableString(sink, row.getInstanceType());
        sink.putAscii(",\"instance_desc\":");
        putNullableString(sink, row.getInstanceDesc());
    }

    private static void putNullableString(DirectUtf8Sink sink, @Nullable CharSequence value) {
        if (value == null) {
            sink.putAscii("null");
        } else {
            sink.putQuotedEscapedStr(value);
        }
    }

    private boolean appendUsageRow(long createdMicros, short code, short value) {
        if (isAddBodyOverflowed) {
            return false;
        }
        if (lastPreparedRowCount > 0) {
            bodySink.putAscii(',');
        }
        bodySink.putAscii("[\"").put(createdMicros).putAscii("\",").put((int) code).putAscii(',').put((int) value).putAscii(']');
        lastPreparedRowCount++;
        if (bodySink.size() > maxRequestBodyBytes) {
            isAddBodyOverflowed = true;
            return false;
        }
        return true;
    }

    private final class ConfigReplyParser implements JsonParser {
        private DirectUtf8Sequence buf;
        private long cursorMicros;
        private int depth;
        private boolean hasCursor;
        private boolean hasRootObject;
        private boolean isExpectingLastUpdated;
        private boolean isExpectingValue;
        private boolean isMalformed;
        private int rootObjectEndPosition;

        @Override
        public void onEvent(int code, CharSequence tag, int position) {
            switch (code) {
                case JsonLexer.EVT_OBJ_START -> {
                    if (depth == 0) {
                        if (hasRootObject || rootObjectEndPosition != -1) {
                            isMalformed = true;
                        }
                        hasRootObject = true;
                    }
                    if (isExpectingLastUpdated) {
                        isMalformed = true;
                        isExpectingLastUpdated = false;
                    }
                    isExpectingValue = false;
                    depth++;
                }
                case JsonLexer.EVT_OBJ_END -> {
                    if (isExpectingValue) {
                        isMalformed = true;
                    }
                    if (--depth == 0 && rootObjectEndPosition == -1) {
                        rootObjectEndPosition = position;
                    }
                }
                case JsonLexer.EVT_ARRAY_START -> {
                    if (depth == 0) {
                        isMalformed = true;
                    }
                    if (isExpectingLastUpdated) {
                        isMalformed = true;
                        isExpectingLastUpdated = false;
                    }
                    isExpectingValue = false;
                    depth++;
                }
                case JsonLexer.EVT_ARRAY_END -> depth--;
                case JsonLexer.EVT_NAME -> {
                    if (depth == 0) {
                        isMalformed = true;
                    }
                    isExpectingValue = true;
                    if (depth == 1) {
                        isExpectingLastUpdated = Chars.equals(LAST_UPDATED, tag);
                    }
                }
                case JsonLexer.EVT_VALUE -> {
                    if (depth == 0) {
                        isMalformed = true;
                    }
                    isExpectingValue = false;
                    if (isExpectingLastUpdated) {
                        isExpectingLastUpdated = false;
                        // JsonLexer emits EVT_VALUE for both strings and literals with position = valueStart + 1; position - 2 is the opening quote.
                        if (buf.byteAt(position - 2) != '"') {
                            if (Chars.equals("null", tag)) {
                                hasCursor = false;
                                cursorMicros = Long.MIN_VALUE;
                            } else {
                                isMalformed = true;
                            }
                        } else {
                            final long micros = parseIsoUtcTimestamp(tag);
                            if (micros == Numbers.LONG_NULL) {
                                isMalformed = true;
                            } else {
                                hasCursor = true;
                                cursorMicros = micros;
                            }
                        }
                    }
                }
                default -> {
                }
            }
        }

        boolean parse(DirectUtf8Sequence buf) {
            this.buf = buf;
            depth = 0;
            hasRootObject = false;
            rootObjectEndPosition = -1;
            isExpectingLastUpdated = false;
            isExpectingValue = false;
            isMalformed = false;
            hasCursor = false;
            cursorMicros = Long.MIN_VALUE;
            jsonLexer.clear();
            final int size = buf.size();
            try {
                jsonLexer.parse(buf.ptr(), buf.ptr() + size, this);
                jsonLexer.parseLast();
            } catch (JsonException e) {
                return false;
            }
            if (isMalformed || !hasRootObject) {
                return false;
            }
            for (int i = rootObjectEndPosition; i < size; i++) {
                final byte b = buf.byteAt(i);
                if (b != ' ' && b != '\t' && b != '\n' && b != '\r') {
                    return false;
                }
            }
            return true;
        }
    }
}
