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
import io.questdb.cutlass.http.HttpConstants;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.client.Response;
import io.questdb.cutlass.json.JsonException;
import io.questdb.cutlass.json.JsonLexer;
import io.questdb.cutlass.json.JsonParser;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.BooleanSupplier;

/**
 * Sends the server's own telemetry to the collector: the instance row to /add-ent, the cursor
 * request to /config and the usage rows to /add. One instance lives for the life of the process
 * and runs on the single telemetry-send worker; it allocates nothing on the heap per cycle.
 */
public class TelemetryUploader implements QuietCloseable {
    private static final String ADD_BODY_PREFIX = "{\"columns\":[{\"name\":\"cast\",\"type\":\"LONG\"},{\"name\":\"cast1\",\"type\":\"SHORT\"},{\"name\":\"cast2\",\"type\":\"SHORT\"}],\"dataset\":[";
    // the collector contract asks for the bare media type, without the charset HttpConstants adds
    private static final String CONTENT_TYPE_JSON = "application/json";
    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final Utf8String HEADER_RETRY_AFTER = new Utf8String("Retry-After");
    private static final String HEADER_USER_AGENT = "User-Agent";
    private static final String LAST_UPDATED = "lastUpdated";
    private static final long MAX_RETRY_AFTER_SECONDS = Long.MAX_VALUE / 1_000L;
    private static final String METHOD_POST = "POST";
    private static final int REQUEST_HEADER_HEADROOM = 4096;
    private static Log LOG = LogFactory.getLog(TelemetryUploader.class);
    private final String addEntPath;
    private final String addPath;
    private final DirectUtf8Sink bodySink;
    private final String configPath;
    private final ConfigReplyParser configReplyParser = new ConfigReplyParser();
    private final int connectTimeoutMillis;
    private final String host;
    private final HttpClient httpClient;
    private final JsonLexer jsonLexer;
    private final int maxRequestBodyBytes;
    private final int maxResponseBodyBytes;
    private final DirectUtf8Sink pendingHour;
    private final int port;
    private final Reply reply;
    private final int requestTimeoutMillis;
    private final BooleanSupplier stopCheck;
    private final int tlsTimeoutMillis;
    private final TelemetryReader.UsageRowSink usageRowSink = this::appendUsageRow;
    private final String userAgent;
    private long batchEndMicros = Long.MIN_VALUE;
    private boolean hasMoreUsage;
    private boolean hasParsedCursor;
    private boolean isAddBodyReady;
    private boolean isClosed;
    private long lastRetryAfterMillis = -1L;
    private int maxDatasetEnd;
    private long parsedCursorMicros = Long.MIN_VALUE;
    private long pendingHourMicros;
    private int usageRowCount;
    private int walRowCount;

    public TelemetryUploader(
            @NotNull TelemetryEndpoint endpoint,
            @NotNull TelemetryConfiguration configuration,
            @NotNull CharSequence swVersion,
            @NotNull BooleanSupplier stopCheck
    ) {
        this.host = endpoint.getHost();
        this.port = endpoint.getPort();
        final String basePath = endpoint.getBasePath();
        this.addEntPath = basePath + "/add-ent";
        this.configPath = basePath + "/config";
        this.addPath = basePath + "/add";
        this.userAgent = "questdb-server/" + swVersion;
        this.stopCheck = stopCheck;
        this.connectTimeoutMillis = configuration.getSendConnectTimeoutMillis();
        this.tlsTimeoutMillis = configuration.getSendTlsTimeoutMillis();
        this.requestTimeoutMillis = configuration.getSendRequestTimeoutMillis();
        this.maxRequestBodyBytes = configuration.getSendMaxRequestBodyBytes();
        this.maxResponseBodyBytes = configuration.getSendMaxResponseBodyBytes();
        final int headerHeadroom = Math.max(REQUEST_HEADER_HEADROOM, host.length() + addEntPath.length() + userAgent.length() + 512);
        final int maxRequestBufferSize = (int) Math.min(Integer.MAX_VALUE, (long) maxRequestBodyBytes + headerHeadroom);
        final int stopCheckIntervalMillis = configuration.getSendStopCheckIntervalMillis();
        final HttpClientConfiguration httpClientConfiguration = new DefaultHttpClientConfiguration() {
            @Override
            public boolean fixBrokenConnection() {
                return false;
            }

            @Override
            public int getConnectTimeout() {
                return connectTimeoutMillis;
            }

            @Override
            public int getInitialRequestBufferSize() {
                return Math.min(16 * 1024, maxRequestBufferSize);
            }

            @Override
            public long getMaxResponseBodySize() {
                return maxResponseBodyBytes;
            }

            @Override
            public int getMaximumRequestBufferSize() {
                return maxRequestBufferSize;
            }

            @Override
            public int getResponseBufferSize() {
                return 16 * 1024;
            }

            @Override
            public BooleanSupplier getStopCheck() {
                return stopCheck;
            }

            @Override
            public int getStopCheckIntervalMillis() {
                return stopCheckIntervalMillis;
            }

            @Override
            public int getTimeout() {
                return requestTimeoutMillis;
            }

            @Override
            public boolean isBoundedResponseFramingRequired() {
                return true;
            }
        };

        DirectUtf8Sink localBodySink = null;
        DirectUtf8Sink localPendingHour = null;
        DirectUtf8Sink localReplyBody = null;
        JsonLexer localJsonLexer = null;
        HttpClient localHttpClient = null;
        try {
            final int initialCapacity = Math.min(4096, Math.max(256, maxRequestBodyBytes));
            localBodySink = new DirectUtf8Sink(initialCapacity);
            localPendingHour = new DirectUtf8Sink(initialCapacity);
            localReplyBody = new DirectUtf8Sink(Math.min(1024, Math.max(64, maxResponseBodyBytes)));
            localJsonLexer = new JsonLexer(0, 0);
            localHttpClient = endpoint.isHttps()
                    ? HttpClientFactory.newTlsInstance(httpClientConfiguration, ClientTlsConfiguration.DEFAULT)
                    : HttpClientFactory.newPlainTextInstance(httpClientConfiguration);
            this.bodySink = localBodySink;
            this.pendingHour = localPendingHour;
            this.reply = new Reply(localReplyBody);
            this.jsonLexer = localJsonLexer;
            this.httpClient = localHttpClient;
        } catch (Throwable th) {
            Misc.free(localHttpClient, th);
            Misc.free(localJsonLexer, th);
            Misc.free(localReplyBody, th);
            Misc.free(localPendingHour, th);
            Misc.free(localBodySink, th);
            throw th;
        }
    }

    /**
     * Starts the /add body. The caller then streams the usage rows through
     * {@link #getUsageRowSink()} and closes its cursors before {@link #sendPreparedAdd()}.
     */
    public void beginAddBody(@NotNull TelemetryReader.InstanceRow row) {
        // Reserve the exact UTF-8 size of the escaped metadata before accepting any rows.
        bodySink.clear();
        putAddTrailer(row);
        maxDatasetEnd = maxRequestBodyBytes - bodySink.size();
        bodySink.clear();
        bodySink.putAscii(ADD_BODY_PREFIX);
        pendingHour.clear();
        pendingHourMicros = Long.MIN_VALUE;
        batchEndMicros = Long.MIN_VALUE;
        usageRowCount = 0;
        walRowCount = 0;
        hasMoreUsage = false;
        isAddBodyReady = false;
    }

    @Override
    public void close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        Throwable err = Misc.freeBestEffort(null, httpClient);
        err = Misc.freeBestEffort(err, jsonLexer);
        err = Misc.freeBestEffort(err, reply.body);
        err = Misc.freeBestEffort(err, pendingHour);
        err = Misc.freeBestEffort(err, bodySink);
        CairoException.rethrowCleanupFailure(err);
    }

    public void disconnect() {
        if (!isClosed) {
            httpClient.disconnect();
        }
    }

    /**
     * Returns false if even the oldest hour does not fit. Never publish the truncated lookahead.
     */
    public boolean finishAddBody(@NotNull TelemetryReader.InstanceRow row) {
        if (!hasMoreUsage) {
            commitPendingHour();
        }
        if (batchEndMicros == Long.MIN_VALUE) {
            return false;
        }
        putAddTrailer(row);
        isAddBodyReady = true;
        return true;
    }

    public long getBatchEndMicros() {
        return batchEndMicros;
    }

    public long getLastRetryAfterMillis() {
        return lastRetryAfterMillis;
    }

    // A later hour that crosses the batch limit is deferred intact, not capped.
    long getOversizedHourMicros() {
        return batchEndMicros == Long.MIN_VALUE && usageRowCount > TelemetryReader.MAX_USAGE_ROWS ? pendingHourMicros : Long.MIN_VALUE;
    }

    public long getParsedCursorMicros() {
        return parsedCursorMicros;
    }

    int getRawRowBudget() {
        return TelemetryReader.MAX_USAGE_ROWS - walRowCount;
    }

    public @NotNull TelemetryReader.UsageRowSink getUsageRowSink() {
        return usageRowSink;
    }

    public boolean hasMoreUsage() {
        return hasMoreUsage;
    }

    public boolean hasParsedCursor() {
        return hasParsedCursor;
    }

    boolean isFullBatch() {
        return usageRowCount == TelemetryReader.MAX_USAGE_ROWS;
    }

    public SendResult sendAddEnt(@NotNull TelemetryReader.InstanceRow row, @NotNull CharSequence releaseType) {
        bodySink.clear();
        bodySink.putAscii('{');
        putInstanceRow(bodySink, row);
        bodySink.putAscii(",\"releaseType\":");
        putNullableString(bodySink, releaseType);
        bodySink.putAscii(",\"sender\":\"server\"}");
        return sendBody(addEntPath);
    }

    public SendResult sendConfig(@NotNull TelemetryReader.InstanceRow row) {
        hasParsedCursor = false;
        parsedCursorMicros = Long.MIN_VALUE;
        bodySink.clear();
        bodySink.putAscii('{');
        putInstanceRow(bodySink, row);
        bodySink.putAscii('}');
        if (sendBody(configPath) != SendResult.OK) {
            return SendResult.FAILED;
        }
        if (!configReplyParser.parse(reply.body)) {
            LOG.debug().$("telemetry /config reply is malformed").$();
            return SendResult.FAILED;
        }
        hasParsedCursor = configReplyParser.hasCursor;
        parsedCursorMicros = configReplyParser.cursorMicros;
        return SendResult.OK;
    }

    public SendResult sendPreparedAdd() {
        if (!isAddBodyReady) {
            lastRetryAfterMillis = -1L;
            return SendResult.FAILED;
        }
        isAddBodyReady = false;
        return sendRequest(addPath);
    }

    /**
     * Sends one request and fills the reply. Tests override this method to stand in for the
     * collector; the default implementation talks HTTP/1.1 to the configured endpoint and reuses
     * the connection until the cycle disconnects it or the peer asks to close it.
     */
    protected void executeRequest(
            @NotNull CharSequence method,
            @NotNull CharSequence path,
            @NotNull CharSequence userAgent,
            @NotNull CharSequence contentType,
            @NotNull DirectUtf8Sequence body,
            @NotNull Reply reply
    ) {
        assert Chars.equals(METHOD_POST, method);
        if (stopCheck.getAsBoolean()) {
            failRequest(path, "stopped", reply);
            return;
        }
        try {
            httpClient.connect(host, port, connectTimeoutMillis, tlsTimeoutMillis);
            // the request budget starts once TCP and TLS are up, they have budgets of their own
            final long deadlineNanos = System.nanoTime() + requestTimeoutMillis * 1_000_000L;
            final HttpClient.Request request = httpClient.newRequest(host, port);
            request.POST()
                    .url(path)
                    .header(HEADER_CONTENT_TYPE, contentType)
                    .header(HEADER_USER_AGENT, userAgent)
                    .withContent()
                    .putNonAscii(body.ptr(), body.ptr() + body.size());
            final HttpClient.ResponseHeaders headers = request.send(remainingTimeoutMillis(deadlineNanos));
            headers.await(remainingTimeoutMillis(deadlineNanos));
            final int statusCode = parseStatusCode(headers.getProtocolLine(), headers.getStatusCode());
            if (statusCode < 0) {
                failRequest(path, "malformed status line", reply);
                return;
            }
            // HttpClient enforces the response body cap and checks the stop flag while it waits
            final Response response = headers.getResponse();
            Fragment fragment;
            while ((fragment = response.recv(remainingTimeoutMillis(deadlineNanos))) != null) {
                reply.body.putNonAscii(fragment.lo(), fragment.hi());
            }
            reply.statusCode = statusCode;
            if (statusCode == 429 || statusCode == 503) {
                reply.retryAfterMillis = parseRetryAfterMillis(headers.getHeader(HEADER_RETRY_AFTER));
            }
            if (HttpKeywords.isConnectionClose(headers.getHeader(HttpConstants.HEADER_CONNECTION))
                    || Utf8s.startsWithAscii(headers.getProtocolLine(), "HTTP/1.0 ")) {
                disconnect();
            }
        } catch (HttpClientException e) {
            final CharSequence message = e.getFlyweightMessage();
            failRequest(path, message, reply);
        } catch (HttpException e) {
            final CharSequence message = e.getFlyweightMessage();
            failRequest(path, message, reply);
        }
    }

    private static boolean isDigit(CharSequence s, int index) {
        final char c = s.charAt(index);
        return c >= '0' && c <= '9';
    }

    private static boolean isDigits(CharSequence s, int lo, int hi) {
        for (int i = lo; i < hi; i++) {
            if (!isDigit(s, i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Parses a strict ISO-8601 timestamp with an explicit UTC offset ("Z", "+HH:MM" or "+HHMM")
     * and 0 to 9 fractional digits. Returns Numbers.LONG_NULL when the value is not one.
     */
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
            while (p < len && isDigit(s, p)) {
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

    /**
     * Parses Retry-After delay-seconds. Returns -1 for an absent, empty, negative, HTTP-date or
     * otherwise non-integer value, and Long.MAX_VALUE when the value overflows milliseconds.
     */
    private static long parseRetryAfterMillis(@Nullable Utf8Sequence value) {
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
        long seconds = 0;
        boolean isOverflowed = false;
        for (int i = lo; i < hi; i++) {
            final byte b = value.byteAt(i);
            if (b < '0' || b > '9') {
                return -1L;
            }
            if (!isOverflowed) {
                if (seconds > (MAX_RETRY_AFTER_SECONDS - (b - '0')) / 10) {
                    isOverflowed = true;
                } else {
                    seconds = seconds * 10 + (b - '0');
                }
            }
        }
        return isOverflowed ? Long.MAX_VALUE : seconds * 1_000L;
    }

    // returns the HTTP status code when the status line is "HTTP/1.x NNN ...", else -1
    private static int parseStatusCode(@NotNull Utf8Sequence protocolLine, @Nullable Utf8Sequence statusCode) {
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

    private static int remainingTimeoutMillis(long deadlineNanos) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            return 0;
        }
        return (int) Math.min(Integer.MAX_VALUE, (remainingNanos + 999_999L) / 1_000_000L);
    }

    // Buffer only the current hour: the first row over either cap invalidates that entire hour.
    private boolean appendUsageRow(long createdMicros, short code, short value) {
        final long hour = Micros.floorHH(createdMicros);
        if (hour != pendingHourMicros) {
            commitPendingHour();
            pendingHourMicros = hour;
        }
        if (code == 1000 || code == 2000 || code == 3000) {
            walRowCount++;
        }
        if (usageRowCount > 0) {
            pendingHour.putAscii(',');
        }
        pendingHour.putAscii("[\"").put(createdMicros).putAscii("\",").put((int) code).putAscii(',').put((int) value).putAscii(']');
        if (++usageRowCount > TelemetryReader.MAX_USAGE_ROWS || bodySink.size() + pendingHour.size() > maxDatasetEnd) {
            hasMoreUsage = true;
            return false;
        }
        return true;
    }

    private void commitPendingHour() {
        if (pendingHour.size() > 0) {
            bodySink.put(pendingHour);
            pendingHour.clear();
            batchEndMicros = pendingHourMicros + Micros.HOUR_MICROS;
        }
    }

    private void failRequest(@NotNull CharSequence path, @NotNull CharSequence reason, @NotNull Reply reply) {
        disconnect();
        reply.isFailed = true;
        reply.statusCode = -1;
        reply.retryAfterMillis = -1L;
        LOG.debug().$("telemetry request failed [path=").$(path).$(", reason=").$safe(reason).I$();
    }

    private void putAddTrailer(TelemetryReader.InstanceRow row) {
        bodySink.putAscii("],\"id\":\"");
        Numbers.appendLong256(row.id, bodySink);
        bodySink.putAscii("\",\"version\":");
        putNullableString(bodySink, row.getVersion());
        bodySink.putAscii(",\"os\":");
        putNullableString(bodySink, row.getOs());
        bodySink.putAscii(",\"package\":");
        putNullableString(bodySink, row.getPackageName());
        bodySink.putAscii(",\"sender\":\"server\"}");
    }

    private SendResult sendBody(String path) {
        if (bodySink.size() > maxRequestBodyBytes) {
            lastRetryAfterMillis = -1L;
            LOG.debug().$("telemetry request body exceeds the cap [path=").$(path).I$();
            return SendResult.FAILED;
        }
        return sendRequest(path);
    }

    private SendResult sendRequest(String path) {
        lastRetryAfterMillis = -1L;
        reply.clear();
        executeRequest(METHOD_POST, path, userAgent, CONTENT_TYPE_JSON, bodySink, reply);
        if (reply.isFailed) {
            return SendResult.FAILED;
        }
        final int statusCode = reply.statusCode;
        if (statusCode >= 200 && statusCode < 300) {
            return SendResult.OK;
        }
        if ((statusCode == 429 || statusCode == 503) && reply.retryAfterMillis >= 0) {
            lastRetryAfterMillis = reply.retryAfterMillis;
        }
        LOG.debug().$("telemetry request rejected [path=").$(path).$(", status=").$(statusCode).I$();
        return SendResult.FAILED;
    }

    public enum SendResult {
        OK,
        FAILED
    }

    /**
     * Reusable reply holder that {@link #executeRequest} fills.
     */
    public static final class Reply implements Mutable {
        public final DirectUtf8Sink body;
        // true on a transport, connect, TLS, timeout, stop, framing or body-cap failure
        public boolean isFailed;
        // >= 0 when a 429 or 503 reply carried a valid integer Retry-After, else -1
        public long retryAfterMillis = -1L;
        // HTTP status code, or -1 on failure
        public int statusCode = -1;

        private Reply(DirectUtf8Sink body) {
            this.body = body;
        }

        @Override
        public void clear() {
            statusCode = -1;
            retryAfterMillis = -1L;
            isFailed = false;
            body.clear();
        }
    }

    private class ConfigReplyParser implements JsonParser {
        private DirectUtf8Sequence buf;
        private long cursorMicros;
        private int depth;
        private boolean hasCursor;
        private boolean hasRootObject;
        private boolean isExpectingLastUpdated;
        private boolean isExpectingValue;
        private boolean isMalformed;
        private int rootObjectEndPosition;

        // the lexer itself rejects a scalar root, a second root and unterminated structures
        @Override
        public void onEvent(int code, CharSequence tag, int position) {
            switch (code) {
                case JsonLexer.EVT_OBJ_START -> {
                    if (depth == 0) {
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
                        // the lexer accepts {"name"} without a value
                        isMalformed = true;
                    }
                    if (--depth == 0) {
                        rootObjectEndPosition = position;
                    }
                }
                case JsonLexer.EVT_ARRAY_START -> {
                    if (isExpectingLastUpdated) {
                        isMalformed = true;
                        isExpectingLastUpdated = false;
                    }
                    isExpectingValue = false;
                    depth++;
                }
                case JsonLexer.EVT_ARRAY_END -> depth--;
                case JsonLexer.EVT_NAME -> {
                    isExpectingValue = true;
                    if (depth == 1) {
                        isExpectingLastUpdated = Chars.equals(LAST_UPDATED, tag);
                    }
                }
                case JsonLexer.EVT_VALUE -> {
                    isExpectingValue = false;
                    // only a top-level name sets the flag, and any nested start clears it
                    if (isExpectingLastUpdated) {
                        isExpectingLastUpdated = false;
                        // the lexer reports "null" and null alike; position points one past the first
                        // byte of the token, which sits after at least {"":, so the byte before it exists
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
                    // array values never carry lastUpdated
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
            // parseLast() has rejected an unterminated root, so a root object here has ended
            if (isMalformed || !hasRootObject) {
                return false;
            }
            // the lexer accepts trailing bytes such as "{}," after the root object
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
