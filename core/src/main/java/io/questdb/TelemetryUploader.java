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
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.client.Response;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.JavaTlsClientSocketFactory;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.NotNull;

import java.util.function.BooleanSupplier;

public final class TelemetryUploader implements QuietCloseable {
    private static final String CONTENT_TYPE_JSON = "application/json";
    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final Utf8String HEADER_RETRY_AFTER = new Utf8String("Retry-After");
    private static final String HEADER_USER_AGENT = "User-Agent";
    private static final Log LOG = LogFactory.getLog(TelemetryUploader.class);
    private static final int MAX_REQUEST_BUFFER_LIMIT = 1 << 30;
    private static final int REQUEST_HEADER_HEADROOM = 4096;

    private final String addEntPath;
    private final String addPath;
    private final String configPath;
    private final int connectTimeoutMillis;
    private final String host;
    private final HttpClient httpClient;
    private final int maxRequestBodyBytes;
    private final int port;
    private final DirectUtf8Sink replyBody;
    private final int requestTimeoutMillis;
    private final BooleanSupplier stopCheck;
    private final int tlsTimeoutMillis;
    private final String userAgent;
    private boolean isClosed;
    private long lastRetryAfterMillis = -1L;

    public TelemetryUploader(
            @NotNull TelemetryEndpoint endpoint,
            @NotNull TelemetryConfiguration configuration,
            @NotNull CharSequence swVersion,
            @NotNull BooleanSupplier stopCheck
    ) {
        this(endpoint, configuration, swVersion, stopCheck, ClientTlsConfiguration.DEFAULT);
    }

    public TelemetryUploader(
            @NotNull TelemetryEndpoint endpoint,
            @NotNull TelemetryConfiguration configuration,
            @NotNull CharSequence swVersion,
            @NotNull BooleanSupplier stopCheck,
            @NotNull ClientTlsConfiguration tlsConfiguration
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
        final int maxResponseBodyBytes = configuration.getSendMaxResponseBodyBytes();
        final int headerHeadroom = Math.max(REQUEST_HEADER_HEADROOM, host.length() + addEntPath.length() + userAgent.length() + 512);
        final int maxRequestBufferSize = (int) Math.min(
                MAX_REQUEST_BUFFER_LIMIT,
                Math.max(0L, (long) maxRequestBodyBytes) + headerHeadroom
        );
        final int stopCheckIntervalMillis = configuration.getSendStopCheckIntervalMillis();
        final HttpClientConfiguration httpClientConfiguration = new DefaultHttpClientConfiguration() {
            // post() probes and connects with a pre-resolved addrInfo first; disabling fixBrokenConnection
            // keeps request.send() from falling back to blocking nf.getAddrInfo().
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

            @Override
            public boolean isCookieParsingEnabled() {
                return false;
            }
        };

        DirectUtf8Sink localReplyBody = null;
        HttpClient localHttpClient = null;
        try {
            localReplyBody = new DirectUtf8Sink(Math.min(1024, Math.max(64, maxResponseBodyBytes)));
            localHttpClient = endpoint.isHttps()
                    ? HttpClientFactory.newInstance(httpClientConfiguration, new JavaTlsClientSocketFactory(tlsConfiguration, false))
                    : HttpClientFactory.newPlainTextInstance(httpClientConfiguration);
        } catch (Throwable th) {
            Throwable cleanup = Misc.freeBestEffort(th, localHttpClient);
            Misc.freeBestEffort(cleanup, localReplyBody);
            throw th;
        }
        this.replyBody = localReplyBody;
        this.httpClient = localHttpClient;
    }

    @Override
    public void close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        Throwable failure = Misc.freeBestEffort(null, httpClient);
        failure = Misc.freeBestEffort(failure, replyBody);
        CairoException.rethrowCleanupFailure(failure);
    }

    public void disconnect() {
        if (!isClosed) {
            try {
                httpClient.disconnect();
            } finally {
                replyBody.resetCapacity();
            }
        }
    }

    public long getLastRetryAfterMillis() {
        return lastRetryAfterMillis;
    }

    public @NotNull DirectUtf8Sequence getReplyBody() {
        return replyBody;
    }

    public SendResult sendAdd(long addrInfo, @NotNull DirectUtf8Sequence body) {
        return post(addPath, addrInfo, body, false);
    }

    public SendResult sendAddEnt(long addrInfo, @NotNull DirectUtf8Sequence body) {
        return post(addEntPath, addrInfo, body, false);
    }

    public SendResult sendConfig(long addrInfo, @NotNull DirectUtf8Sequence body) {
        return post(configPath, addrInfo, body, true);
    }

    private static int remainingTimeoutMillis(long deadlineNanos, boolean isBounded) {
        if (!isBounded) {
            return -1;
        }
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0L) {
            return 0;
        }
        return (int) Math.min(Integer.MAX_VALUE, (remainingNanos + 999_999L) / 1_000_000L);
    }

    private SendResult post(String path, long addrInfo, DirectUtf8Sequence body, boolean isReplyBodyCollected) {
        lastRetryAfterMillis = -1L;
        replyBody.clear();
        if (isClosed || stopCheck.getAsBoolean()) {
            disconnect();
            return SendResult.STOPPED;
        }
        if (addrInfo == 0L || addrInfo == TelemetryDnsHelper.UNRESOLVED || addrInfo == TelemetryDnsHelper.PENDING || body.size() > maxRequestBodyBytes) {
            disconnect();
            return SendResult.FAILED;
        }
        final boolean isBounded = requestTimeoutMillis >= 0;
        long deadlineNanos = 0L;
        for (boolean isRetry = false; ; isRetry = true) {
            HttpClient.ResponseHeaders headers = null;
            try {
                if (isRetry && isBounded) {
                    httpClient.connect(host, port, addrInfo, connectTimeoutMillis, tlsTimeoutMillis, deadlineNanos);
                } else {
                    httpClient.connect(host, port, addrInfo, connectTimeoutMillis, tlsTimeoutMillis);
                }
                if (!isRetry) {
                    deadlineNanos = isBounded ? System.nanoTime() + requestTimeoutMillis * 1_000_000L : 0L;
                }
                final HttpClient.Request request = httpClient.newRequest(host, port);
                request.POST()
                        .url(path)
                        .header(HEADER_CONTENT_TYPE, CONTENT_TYPE_JSON)
                        .header(HEADER_USER_AGENT, userAgent)
                        .withContent();
                if (body.size() > 0) {
                    request.putNonAscii(body.ptr(), body.ptr() + body.size());
                }
                headers = request.send(remainingTimeoutMillis(deadlineNanos, isBounded));
                headers.await(remainingTimeoutMillis(deadlineNanos, isBounded));
                final int statusCode = TelemetryCodec.parseStatusCode(headers.getProtocolLine(), headers.getStatusCode());
                if (statusCode < 200 || statusCode >= 300) {
                    if (statusCode == 429 || statusCode == 503) {
                        lastRetryAfterMillis = TelemetryCodec.parseRetryAfterMillis(headers.getHeader(HEADER_RETRY_AFTER));
                    }
                    LOG.debug().$("telemetry upload rejected [path=").$safe(path).$(", status=").$(statusCode).I$();
                    disconnect();
                    return SendResult.FAILED;
                }
                final Response response = headers.getResponse();
                Fragment fragment;
                while ((fragment = response.recv(remainingTimeoutMillis(deadlineNanos, isBounded))) != null) {
                    if (isReplyBodyCollected) {
                        replyBody.putNonAscii(fragment.lo(), fragment.hi());
                    }
                }
                return SendResult.OK;
            } catch (HttpClientException e) {
                final boolean isStopped = e.isStopped() || stopCheck.getAsBoolean();
                final boolean isRetryable = !isRetry
                        && !isStopped
                        && !e.isTimeout()
                        && e.isPeerDisconnect()
                        && httpClient.isConnectionReused()
                        && (headers == null || headers.isIncomplete());
                if (isRetryable) {
                    httpClient.disconnect();
                    continue;
                }
                if (!isStopped && headers != null && !headers.isIncomplete()) {
                    final int statusCode = TelemetryCodec.parseStatusCode(headers.getProtocolLine(), headers.getStatusCode());
                    if (statusCode == 429 || statusCode == 503) {
                        lastRetryAfterMillis = TelemetryCodec.parseRetryAfterMillis(headers.getHeader(HEADER_RETRY_AFTER));
                    }
                }
                if (!isStopped) {
                    final CharSequence error = e.getFlyweightMessage();
                    LOG.debug().$("telemetry upload failed [path=").$safe(path).$(", error=").$safe(error).I$();
                }
                replyBody.clear();
                disconnect();
                return isStopped ? SendResult.STOPPED : SendResult.FAILED;
            } catch (HttpException e) {
                replyBody.clear();
                disconnect();
                if (stopCheck.getAsBoolean()) {
                    return SendResult.STOPPED;
                }
                final CharSequence error = e.getFlyweightMessage();
                LOG.debug().$("telemetry upload failed [path=").$safe(path).$(", error=").$safe(error).I$();
                return SendResult.FAILED;
            } catch (Throwable th) {
                replyBody.clear();
                disconnect();
                throw th;
            }
        }
    }

    public enum SendResult {
        OK,
        FAILED,
        STOPPED
    }
}
