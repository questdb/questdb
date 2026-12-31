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

package io.questdb.cutlass.http.client;

import io.questdb.HttpClientConfiguration;
import io.questdb.cutlass.http.HttpConstants;
import io.questdb.cutlass.http.HttpHeaderParser;
import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.IOOperation;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.Socket;
import io.questdb.network.SocketFactory;
import io.questdb.network.SocketReadinessWaiter;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjectPool;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.net.HttpURLConnection;
import java.util.function.BooleanSupplier;

import static io.questdb.cutlass.http.HttpConstants.*;

public abstract class HttpClient implements QuietCloseable {
    private static final int EINPROGRESS_DARWIN = 36;
    private static final int EINPROGRESS_LINUX = 115;
    private static final String HEADER_CONTENT_LENGTH = "Content-Length: ";
    private static final String HTTP_NOT_MODIFIED = String.valueOf(HttpURLConnection.HTTP_NOT_MODIFIED);
    private static final String HTTP_NO_CONTENT = String.valueOf(HttpURLConnection.HTTP_NO_CONTENT);
    private static final Log LOG = LogFactory.getLog(HttpClient.class);
    private static final int MAX_POLL_SLICE_MILLIS = 60_000;
    protected final NetworkFacade nf;
    protected final Socket socket;
    private final int connectTimeout;
    private final HttpClientCookieHandler cookieHandler;
    private final ObjectPool<DirectUtf8String> csPool = new ObjectPool<>(DirectUtf8String.FACTORY, 64);
    private final int defaultTimeout;
    private final boolean fixBrokenConnection;
    private final boolean isBoundedResponseFramingRequired;
    private final boolean isCookieParsingEnabled;
    private final int maxBufferSize;
    private final long maxChunkedResponseBodySize;
    private final long maxFixedResponseBodySize;
    private final Request request = new Request();
    private final ResponseHeaders responseHeaders;
    private final int responseParserBufSize;
    private final @Nullable BooleanSupplier stopCheck;
    private final int stopCheckIntervalMillis;
    private final SocketReadinessWaiter tlsHandshakeWaiter = this::waitForTlsHandshake;
    private long bufLo;
    private int bufferSize;
    private long contentStart = -1;
    private boolean hasSentRequestOnConnection;
    private CharSequence host;
    private boolean isConnectionCloseRequired;
    private boolean isConnectionReused;
    private boolean isResponseComplete = true;
    private boolean isTlsHandshakeBounded;
    private int port;
    private long ptr = bufLo;
    private long responseParserBufLo;
    private long tlsHandshakeDeadlineNanos;

    public HttpClient(HttpClientConfiguration configuration, SocketFactory socketFactory) {
        this.nf = configuration.getNetworkFacade();
        // Locals mirror the resources the constructor takes. A throw past the first of them - the
        // ResponseHeaders parser allocates natively, and so do both mallocs - leaves a half-built
        // client that no caller can reach, so close() will never run and the catch has to free
        // what was taken. The catch cannot read a blank final the failing statement never
        // assigned, hence the locals. Sizes are read up front for the same reason.
        //
        // The parser goes last on purpose. It is the one resource the catch below cannot free -
        // ResponseHeaders overrides close() to keep parser memory alive for the client - so nothing
        // fallible may follow it. The constructor either already holds everything the parser needs
        // or hands it in, so this ordering costs nothing.
        final int requestBufSize = configuration.getInitialRequestBufferSize();
        final int responseBufSize = configuration.getResponseBufferSize();
        Socket socket = null;
        long requestBuf = 0;
        long responseBuf = 0;
        try {
            this.socket = socket = socketFactory.newInstance(nf, LOG);
            this.defaultTimeout = configuration.getTimeout();
            this.cookieHandler = configuration.getCookieHandlerFactory().getInstance();
            this.connectTimeout = configuration.getConnectTimeout();
            final long maxResponseBodySize = configuration.getMaxResponseBodySize();
            this.maxFixedResponseBodySize = maxResponseBodySize < 0L ? Math.max(requestBufSize, responseBufSize) : maxResponseBodySize;
            this.maxChunkedResponseBodySize = maxResponseBodySize < 0L ? Long.MAX_VALUE : maxResponseBodySize;
            this.stopCheck = configuration.getStopCheck();
            this.stopCheckIntervalMillis = Math.max(1, configuration.getStopCheckIntervalMillis());
            this.isBoundedResponseFramingRequired = configuration.isBoundedResponseFramingRequired();
            this.isCookieParsingEnabled = configuration.isCookieParsingEnabled();
            this.bufferSize = requestBufSize;
            this.maxBufferSize = configuration.getMaximumRequestBufferSize();
            this.responseParserBufSize = responseBufSize;
            this.fixBrokenConnection = configuration.fixBrokenConnection();
            this.bufLo = requestBuf = Unsafe.malloc(requestBufSize, MemoryTag.NATIVE_DEFAULT);
            this.responseParserBufLo = responseBuf = Unsafe.malloc(responseBufSize, MemoryTag.NATIVE_DEFAULT);
            this.responseHeaders = new ResponseHeaders(
                    defaultTimeout,
                    4096,
                    csPool,
                    new ResponseImpl(responseBuf, responseBuf + responseBufSize, defaultTimeout),
                    new ChunkedResponseImpl(responseBuf, responseBuf + responseBufSize, defaultTimeout)
            );
        } catch (Throwable th) {
            if (responseBuf != 0) {
                this.responseParserBufLo = Unsafe.free(responseBuf, responseBufSize, MemoryTag.NATIVE_DEFAULT);
            }
            if (requestBuf != 0) {
                this.bufLo = Unsafe.free(requestBuf, requestBufSize, MemoryTag.NATIVE_DEFAULT);
            }
            Misc.free(socket, th);
            throw th;
        }
    }

    @Override
    public void close() {
        closeBase();
    }

    public void connect(CharSequence host, int port, long addrInfo, int connectTimeout, int tlsTimeout) {
        connect(host, port, addrInfo, connectTimeout, tlsTimeout, 0L, false);
    }

    public void connect(
            CharSequence host,
            int port,
            long addrInfo,
            int connectTimeout,
            int tlsTimeout,
            long deadlineNanos
    ) {
        connect(host, port, addrInfo, connectTimeout, tlsTimeout, deadlineNanos, true);
    }

    public void disconnect() {
        hasSentRequestOnConnection = false;
        isConnectionReused = false;
        isConnectionCloseRequired = false;
        isResponseComplete = true;
        Misc.free(socket);
    }

    @TestOnly
    public ResponseHeaders getResponseHeaders() {
        return responseHeaders;
    }

    public boolean isConnectionReused() {
        return isConnectionReused;
    }

    public Request newRequest(CharSequence host, int port) {
        if (!Chars.equalsIgnoreCaseNc(host, this.host) || port != this.port) {
            // Can't reuse the existing connection, if any.
            disconnect();
        }
        this.host = host;
        this.port = port;
        ptr = bufLo;
        contentStart = -1;
        request.contentLengthHeaderReserved = 0;
        request.state = Request.STATE_REQUEST;
        return request;
    }

    private static long deadlineNanos(int timeoutMillis) {
        return timeoutMillis >= 0 ? System.nanoTime() + timeoutMillis * 1_000_000L : 0L;
    }

    private static boolean isConnectInProgress(int errno) {
        if (Os.isWindows()) {
            return errno == Net.EWOULDBLOCK;
        }
        if (Os.isLinux()) {
            return errno == EINPROGRESS_LINUX || errno == Net.EWOULDBLOCK;
        }
        return errno == EINPROGRESS_DARWIN || errno == Net.EWOULDBLOCK;
    }

    private static long minDeadlineNanos(long a, boolean isABounded, long b, boolean isBBounded) {
        if (!isABounded) {
            return b;
        }
        if (!isBBounded) {
            return a;
        }
        return a - b <= 0L ? a : b;
    }

    private void checkCapacity(long capacity) {
        long usedBytes = ptr - bufLo;
        final long requiredSize = usedBytes + capacity;
        if (requiredSize > bufferSize) {
            growBuffer(requiredSize);
        }
    }

    private void checkDeadline(long deadlineNanos, boolean isBounded) {
        if (isBounded && deadlineNanos - System.nanoTime() <= 0L) {
            throw HttpClientException.instance("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
        }
    }

    private void checkStopped() {
        if (stopCheck != null && stopCheck.getAsBoolean()) {
            throw HttpClientException.instance("stopped").flagAsStopped();
        }
    }

    private void closeBase() {
        // Free the native blocks in a finally: disconnect() runs an extension socket's close(), and a
        // socket that throws there used to strand both buffers and the parser for good - close() is
        // the only thing that ever frees them and no caller calls it twice. The socket failure still
        // propagates, so the caller keeps seeing it.
        try {
            disconnect();
        } finally {
            if (bufLo != 0) {
                Unsafe.free(bufLo, bufferSize, MemoryTag.NATIVE_DEFAULT);
                bufLo = 0;
                assert responseParserBufLo != 0;
                Unsafe.free(responseParserBufLo, responseParserBufSize, MemoryTag.NATIVE_DEFAULT);
                responseParserBufLo = 0;
            }
            responseHeaders.free();
        }
    }

    private void connect(
            CharSequence host,
            int port,
            long addrInfo,
            int connectTimeout,
            int tlsTimeout,
            long sharedDeadlineNanos,
            boolean isSharedDeadlineBounded
    ) {
        checkStopped();
        if (!socket.isClosed()) {
            if (isConnectionReusable(host, port, true)) {
                isConnectionReused = hasSentRequestOnConnection;
                return;
            }
            disconnect();
        }
        checkDeadline(sharedDeadlineNanos, isSharedDeadlineBounded);
        connectWithAddrInfo(host, port, addrInfo, connectTimeout, tlsTimeout, sharedDeadlineNanos, isSharedDeadlineBounded);
    }

    private void connect(CharSequence host, int port, int connectTimeout, int tlsTimeout) {
        checkStopped();
        if (!socket.isClosed()) {
            if (isConnectionReusable(host, port, fixBrokenConnection)) {
                isConnectionReused = hasSentRequestOnConnection;
                return;
            }
            disconnect();
        }
        final long addrInfo = nf.getAddrInfo(host, port);
        if (addrInfo == -1) {
            throw HttpClientException.instance("could not resolve host [host=").put(host).put(']');
        }
        try {
            connectWithAddrInfo(host, port, addrInfo, connectTimeout, tlsTimeout, 0L, false);
        } finally {
            nf.freeAddrInfo(addrInfo);
        }
    }

    private void connectWithAddrInfo(
            CharSequence host,
            int port,
            long addrInfo,
            int connectTimeout,
            int tlsTimeout,
            long sharedDeadlineNanos,
            boolean isSharedDeadlineBounded
    ) {
        checkStopped();
        final long fd = nf.socketTcp(true);
        if (fd < 0) {
            throw HttpClientException.instance("could not allocate a file descriptor [errno=").put(nf.errno()).put(']');
        }
        final boolean isConnectBounded = connectTimeout >= 0 || isSharedDeadlineBounded;
        final boolean isNonBlockingConnect = isConnectBounded || stopCheck != null;
        try {
            socket.of(fd);
            if (nf.setTcpNoDelay(fd, true) < 0) {
                LOG.info().$("could not turn off Nagle's algorithm [fd=").$(fd)
                        .$(", errno=").$(nf.errno()).I$();
            }
            nf.configureKeepAlive(fd);
            if (isNonBlockingConnect && nf.configureNonBlocking(fd) < 0) {
                final int errno = nf.errno();
                throw HttpClientException.instance("could not configure socket to be non-blocking [fd=").put(fd)
                        .put(", errno=").put(errno)
                        .put(']');
            }
            checkStopped();
            final int rc = nf.connectAddrInfo(fd, addrInfo);
            if (rc != 0) {
                final int errno = nf.errno();
                if (!isNonBlockingConnect || !isConnectInProgress(errno)) {
                    throw HttpClientException.instance("could not connect to host [host=").put(host)
                            .put(", port=").put(port)
                            .put(", errno=").put(errno)
                            .put(']');
                }
                setupIoWait();
                final long connectDeadlineNanos = isConnectBounded
                        ? minDeadlineNanos(deadlineNanos(connectTimeout), connectTimeout >= 0, sharedDeadlineNanos, isSharedDeadlineBounded)
                        : 0L;
                ioWaitConnectUntil(connectDeadlineNanos, isConnectBounded);
                // NetworkFacade does not expose getsockopt(SO_ERROR); getPeerIP() detects a failed async connect and a 1-byte recvRaw() surfaces the pending SO_ERROR via nf.errno().
                if (nf.getPeerIP(fd) == -1) {
                    nf.recvRaw(fd, responseParserBufLo, 1);
                    final int connectErrno = nf.errno();
                    throw HttpClientException.instance("could not connect to host [host=").put(host)
                            .put(", port=").put(port)
                            .put(", errno=").put(connectErrno)
                            .put(']');
                }
            } else {
                if (!isNonBlockingConnect && nf.configureNonBlocking(fd) < 0) {
                    final int errno = nf.errno();
                    throw HttpClientException.instance("could not configure socket to be non-blocking [fd=").put(fd)
                            .put(", errno=").put(errno)
                            .put(']');
                }
                setupIoWait();
            }
            checkStopped();
            checkDeadline(sharedDeadlineNanos, isSharedDeadlineBounded);
            if (socket.supportsTls()) {
                isTlsHandshakeBounded = tlsTimeout >= 0 || isSharedDeadlineBounded;
                tlsHandshakeDeadlineNanos = isTlsHandshakeBounded
                        ? minDeadlineNanos(deadlineNanos(tlsTimeout), tlsTimeout >= 0, sharedDeadlineNanos, isSharedDeadlineBounded)
                        : 0L;
                try {
                    socket.startTlsSession(host, tlsHandshakeWaiter);
                } catch (TlsSessionInitFailedException e) {
                    final int errno = nf.errno();
                    throw HttpClientException.instance("could not start TLS session [fd=").put(fd)
                            .put(", error=").put(e.getFlyweightMessage())
                            .put(", errno=").put(errno)
                            .put(']');
                }
            }
        } catch (Throwable th) {
            disconnect();
            throw th;
        }
        this.host = host;
        this.port = port;
        this.hasSentRequestOnConnection = false;
        this.isConnectionReused = false;
        this.isConnectionCloseRequired = false;
        this.isResponseComplete = true;
    }

    private int dieIfNegative(int byteCount) {
        if (byteCount < 0) {
            throw HttpClientException.instance("peer disconnect [errno=").put(nf.errno()).put(']').flagAsPeerDisconnect();
        }
        return byteCount;
    }

    private int dieIfNotPositive(int byteCount) {
        dieIfNegative(byteCount);
        if (byteCount == 0) {
            throw HttpClientException.instance("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
        }
        return byteCount;
    }

    private void growBuffer(long requiredSize) {
        if (requiredSize > maxBufferSize) {
            throw HttpClientException.instance("transaction is too large, either flush more frequently or " +
                            "increase buffer size \"max_buf_size\" [maxBufferSize=")
                    .putSize(maxBufferSize)
                    .put(", transactionSize=")
                    .putSize(requiredSize)
                    .put(']');
        }
        long newBufferSize = Math.min(Numbers.ceilPow2((int) requiredSize), maxBufferSize);
        long newBufLo = Unsafe.realloc(bufLo, bufferSize, newBufferSize, MemoryTag.NATIVE_DEFAULT);

        long offset = newBufLo - bufLo;

        ptr += offset;
        bufLo = newBufLo;
        bufferSize = (int) newBufferSize;
        if (contentStart > -1) {
            contentStart += offset;
        }
    }

    private void ioWaitConnectUntil(long deadlineNanos, boolean isBounded) {
        while (true) {
            checkStopped();
            final int sliceMillis = nextPollSliceMillis(deadlineNanos, isBounded);
            final int n = ioWaitConnectOnce(sliceMillis);
            if (n > 0) {
                return;
            }
            if (n < 0) {
                throw HttpClientException.instance("queue error [errno=").put(nf.errno()).put(']');
            }
        }
    }

    private boolean isConnectionReusable(CharSequence host, int port, boolean isProbeEnabled) {
        if (!Chars.equalsIgnoreCaseNc(host, this.host) || port != this.port
                || isConnectionCloseRequired || !isResponseComplete) {
            return false;
        }
        if (!isProbeEnabled) {
            return true;
        }
        return !socket.isPeerClosed() && !socket.isMorePlaintextBuffered() && !socket.wantsTlsWrite();
    }

    private void markResponseComplete(boolean hasTrailingBytes) {
        isResponseComplete = true;
        if (hasTrailingBytes || isConnectionCloseRequired) {
            disconnect();
        }
    }

    private int nextPollSliceMillis(long deadlineNanos, boolean isBounded) {
        int sliceMillis;
        if (isBounded) {
            final long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                throw HttpClientException.instance("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
            }
            sliceMillis = (int) Math.min((remainingNanos + 999_999L) / 1_000_000L, MAX_POLL_SLICE_MILLIS);
            if (stopCheck != null) {
                sliceMillis = Math.min(sliceMillis, stopCheckIntervalMillis);
            }
        } else {
            sliceMillis = stopCheck != null ? stopCheckIntervalMillis : MAX_POLL_SLICE_MILLIS;
        }
        return sliceMillis;
    }

    private int recvOrDie(long lo, int len, int timeout) {
        return recvOrDieUntil(lo, len, deadlineNanos(timeout), timeout >= 0);
    }

    private int recvOrDieUntil(long lo, int len, long deadlineNanos, boolean isBounded) {
        while (true) {
            final int n = dieIfNegative(socket.recv(lo, len));
            if (n > 0) {
                return n;
            }
            ioWaitUntil(deadlineNanos, isBounded, IOOperation.READ);
        }
    }

    private int sendOrDie(long lo, int len, long deadlineNanos, boolean isBounded) {
        ioWaitUntil(deadlineNanos, isBounded, IOOperation.WRITE);
        int n = dieIfNotPositive(socket.send(lo, len));
        while (socket.wantsTlsWrite()) {
            ioWaitUntil(deadlineNanos, isBounded, IOOperation.WRITE);
            dieIfNegative(socket.tlsIO(Socket.WRITE_FLAG));
        }
        return n;
    }

    private void waitForTlsHandshake(int ioOperation) {
        ioWaitUntil(tlsHandshakeDeadlineNanos, isTlsHandshakeBounded, ioOperation);
    }

    /**
     * Rolls the base class back from a platform subclass's failing constructor. The subclass catch
     * cannot let this cleanup throw on top of the failure it is handling: the extension socket that
     * {@link #disconnect()} closes can raise a runtime exception, which would replace the constructor
     * failure the caller has to see and skip the poller the subclass releases next. Keep
     * {@code primary} as the failure and carry the cleanup one as suppressed.
     * <p>
     * Releases the base class directly rather than through {@link #close()}, which dispatches into a
     * subclass override running against fields its own constructor has not reached yet.
     */
    protected final void closeBaseQuietly(@NotNull Throwable primary) {
        try {
            closeBase();
        } catch (Throwable th) {
            if (th != primary) {
                primary.addSuppressed(th);
            }
        }
    }

    protected int ioWaitConnectOnce(int timeout) {
        return ioWaitOnce(timeout, IOOperation.WRITE);
    }

    protected abstract int ioWaitOnce(int timeout, int op);

    protected final void ioWaitUntil(long deadlineNanos, boolean isBounded, int op) {
        while (true) {
            checkStopped();
            final int sliceMillis = nextPollSliceMillis(deadlineNanos, isBounded);
            final int n = ioWaitOnce(sliceMillis, op);
            if (n > 0) {
                return;
            }
            if (n < 0) {
                throw HttpClientException.instance("queue error [errno=").put(nf.errno()).put(']');
            }
        }
    }

    protected abstract void setupIoWait();

    @SuppressWarnings("unused")
    private static class BinarySequenceAdapter implements BinarySequence, Mutable {
        private final Utf8StringSink baseSink = new Utf8StringSink();

        @Override
        public byte byteAt(long index) {
            return baseSink.byteAt((int) index);
        }

        @Override
        public void clear() {
            baseSink.clear();
        }

        @Override
        public long length() {
            return baseSink.size();
        }

        BinarySequenceAdapter colon() {
            baseSink.putAscii(':');
            return this;
        }

        BinarySequenceAdapter put(CharSequence value) {
            baseSink.put(value);
            return this;
        }
    }

    private class ChunkedResponseImpl extends AbstractChunkedResponse {
        public ChunkedResponseImpl(long bufLo, long bufHi, int defaultTimeout) {
            super(bufLo, bufHi, defaultTimeout);
        }

        @Override
        protected void onResponseComplete(boolean hasTrailingBytes) {
            markResponseComplete(hasTrailingBytes);
        }

        @Override
        protected int recvOrDie(long bufLo, long bufHi, int timeout) {
            return HttpClient.this.recvOrDie(bufLo, (int) (bufHi - bufLo), timeout);
        }
    }

    public class Request implements Utf8Sink, ArrayBufferAppender {
        private static final int STATE_CONTENT = 5;
        private static final int STATE_HEADER = 4;
        private static final int STATE_QUERY = 3;
        private static final int STATE_REQUEST = 0;
        private static final int STATE_URL = 1;
        private static final int STATE_URL_DONE = 2;
        private BinarySequenceAdapter binarySequenceAdapter;
        private int contentLengthHeaderReserved = 0;
        private int[] ryuE10;
        private int state;
        private boolean urlEncode = false;

        public Request DELETE() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("DELETE ");
        }

        public Request GET() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("GET ");
        }

        public Request POST() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("POST ");
        }

        public Request PUT() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("PUT ");
        }

        @SuppressWarnings("unused")
        public Request authBasic(CharSequence username, CharSequence password) {
            beforeHeader();
            putAsciiInternal("Authorization: Basic ");
            if (binarySequenceAdapter == null) {
                binarySequenceAdapter = new BinarySequenceAdapter();
            }
            binarySequenceAdapter.clear();
            binarySequenceAdapter.put(username).colon().put(password);
            Chars.base64Encode(binarySequenceAdapter, (int) binarySequenceAdapter.length(), this);
            eol();
            if (cookieHandler != null) {
                cookieHandler.setCookies(this, username);
            }
            return this;
        }

        @SuppressWarnings("unused")
        public Request authToken(CharSequence username, CharSequence token) {
            beforeHeader();
            putAsciiInternal("Authorization: Bearer ");
            putAsciiInternal(token);
            eol();
            if (cookieHandler != null) {
                cookieHandler.setCookies(this, username);
            }
            return this;
        }

        @SuppressWarnings("unused")
        public int getContentLength() {
            if (contentStart > -1) {
                return (int) (ptr - contentStart);
            } else {
                return 0;
            }
        }

        @SuppressWarnings("unused")
        public long getContentStart() {
            return contentStart;
        }

        public long getPtr() {
            return ptr;
        }

        public Request header(CharSequence name, CharSequence value) {
            beforeHeader();
            put(name).putAsciiInternal(": ").put(value);
            return eol();
        }

        @Override
        public Request put(@Nullable Utf8Sequence us) {
            if (us != null) {
                int size = us.size();
                checkCapacity(size);
                Utf8s.strCpy(us, size, ptr);
                ptr += size;
            }
            return this;
        }

        @Override
        public Request put(byte b) {
            checkCapacity(1);
            Unsafe.putByte(ptr, b);
            ptr++;
            return this;
        }

        @Override
        public Request put(@Nullable CharSequence cs) {
            Utf8Sink.super.put(cs);
            return this;
        }

        @Override
        public Request put(char c) {
            Utf8Sink.super.put(c);
            return this;
        }

        @Override
        public Request putAscii(char c) {
            if (urlEncode) {
                putUrlEncoded(c);
            } else {
                putAsciiInternal(c);
            }
            return this;
        }

        @Override
        public Request putAscii(@Nullable CharSequence cs) {
            Utf8Sink.super.putAscii(cs);
            return this;
        }

        @Override
        public Request putAsciiQuoted(@NotNull CharSequence cs) {
            putAsciiInternal('\"').putAscii(cs).putAsciiInternal('\"');
            return this;
        }

        @Override
        public void putBlockOfBytes(long from, long len) {
            checkCapacity(len);
            Vect.memcpy(ptr, from, len);
            ptr += len;
        }

        @Override
        public void putByte(byte value) {
            put(value);
        }

        @Override
        public void putDouble(double value) {
            checkCapacity(Double.BYTES);
            Unsafe.putDouble(ptr, value);
            ptr += Double.BYTES;
        }

        @Override
        public void putInt(int value) {
            checkCapacity(Integer.BYTES);
            Unsafe.putInt(ptr, value);
            ptr += Integer.BYTES;
        }

        @Override
        public void putLong(long value) {
            checkCapacity(Long.BYTES);
            Unsafe.putLong(ptr, value);
            ptr += Long.BYTES;
        }

        @Override
        public Request putNonAscii(long lo, long hi) {
            final long size = hi - lo;
            checkCapacity(size);
            Vect.memcpy(ptr, lo, size);
            ptr += size;
            return this;
        }

        @Override
        public Request putQuoted(@NotNull CharSequence cs) {
            putAsciiInternal('\"').put(cs).putAsciiInternal('\"');
            return this;
        }

        public Request query(CharSequence name, CharSequence value) {
            assert state == STATE_URL_DONE || state == STATE_QUERY;
            if (state == STATE_URL_DONE) {
                putAsciiInternal('?');
            } else {
                putAsciiInternal('&');
            }
            state = STATE_QUERY;
            urlEncode = true;
            try {
                put(name).putAsciiInternal('=').put(value);
            } finally {
                urlEncode = false;
            }
            return this;
        }

        public Request query(CharSequence name, Utf8Sequence value) {
            assert state == STATE_URL_DONE || state == STATE_QUERY;
            if (state == STATE_URL_DONE) {
                putAsciiInternal('?');
            } else {
                putAsciiInternal('&');
            }
            state = STATE_QUERY;
            urlEncode = true;
            try {
                put(name).putAsciiInternal('=').put(value);
            } finally {
                urlEncode = false;
            }
            return this;
        }

        @Override
        public int[] ryuScratch() {
            if (ryuE10 == null) {
                ryuE10 = new int[1];
            }
            return ryuE10;
        }

        public ResponseHeaders send() {
            return send(defaultTimeout);
        }

        /**
         * Sends the HTTP request to the specified host and port with connection management.
         * <p>
         * This method intelligently manages the underlying socket connection:
         * <ul>
         *   <li>Reuses the existing connection if already connected to the same host:port</li>
         *   <li>Establishes a new connection if not connected or connecting to a different host:port</li>
         *   <li>Automatically reconnects if the existing connection is closed or broken (when configured)</li>
         * </ul>
         * <p>
         * The request must be in a valid state (URL set, optional query parameters, headers, or content added)
         * before calling this method. The HTTP version (1.1) and Host header are automatically appended.
         * <p>
         * Common use cases include:
         * <ul>
         *   <li>Failover scenarios - retry the same request on a different server</li>
         *   <li>Multi-publishing - send the same data to multiple endpoints</li>
         * </ul>
         * Important: If the request buffer already contains an HTTP request header with a host
         * then the host will not change! This means reverse proxies routing requests to different
         * host based on the Host header will not work! Routing on TLS SNI will not be affected.
         *
         * @param host    the hostname or IP address to connect to
         * @param port    the port number to connect on
         * @param timeout the request timeout in milliseconds for socket operations
         * @return the parsed response headers from the server
         * @throws AssertionError if the request is not in a valid state
         */
        public ResponseHeaders send(CharSequence host, int port, int timeout) {
            assert state == STATE_URL_DONE || state == STATE_QUERY || state == STATE_HEADER || state == STATE_CONTENT;
            HttpClient.this.connect(host, port, connectTimeout, timeout);

            if (state == STATE_URL_DONE || state == STATE_QUERY) {
                putAsciiInternal(" HTTP/1.1").putEOL();
                putAsciiInternal("Host: ").put(host).putAscii(':').put(port).putEOL();
                state = STATE_HEADER;
            }
            if (contentStart == -1) {
                eol();
            }

            hasSentRequestOnConnection = true;
            isResponseComplete = false;
            isConnectionCloseRequired = false;
            responseHeaders.clear();
            if (contentStart > -1) {
                assert state == STATE_CONTENT;
                sendHeaderAndContent(Integer.MAX_VALUE, timeout);
            } else {
                doSend(bufLo, ptr, deadlineNanos(timeout), timeout >= 0);
            }
            return responseHeaders;
        }

        public ResponseHeaders send(int timeout) {
            return send(host, port, timeout);
        }

        public void sendPartialContent(int maxContentLen, int timeout) {
            if (state != STATE_CONTENT || contentStart == -1) {
                throw new IllegalStateException("No content to send");
            }
            HttpClient.this.connect(host, port, connectTimeout, timeout);
            hasSentRequestOnConnection = true;
            isResponseComplete = false;
            isConnectionCloseRequired = false;
            responseHeaders.clear();
            sendHeaderAndContent(maxContentLen, timeout);
        }

        @SuppressWarnings("unused")
        public Request setCookie(CharSequence name, CharSequence value) {
            beforeHeader();
            put(HEADER_COOKIE).putAscii(": ").put(name);
            if (value != null) {
                putAscii(COOKIE_VALUE_SEPARATOR).put(value);
            }
            eol();
            return this;
        }

        @Override
        public String toString() {
            StringSink ss = new StringSink();
            DirectUtf8String s = new DirectUtf8String();
            s.of(bufLo, ptr);
            ss.put(s);
            return ss.toString();
        }

        @SuppressWarnings("unused")
        public void trimContentToLen(int contentLen) {
            ptr = contentStart + contentLen;
        }

        public void truncate() {
            throw new UnsupportedOperationException();
        }

        public Request url(CharSequence url) {
            assert state == STATE_URL;
            state = STATE_URL_DONE;
            return put(url);
        }

        public Request withChunkedContent() {
            beforeHeader();

            header("Transfer-Encoding", "chunked");
            putEOL();

            contentLengthHeaderReserved = 0;
            contentStart = ptr;
            state = STATE_CONTENT;
            return this;
        }

        public Request withContent() {
            beforeHeader();

            putAscii(HEADER_CONTENT_LENGTH);
            contentLengthHeaderReserved = ((int) Math.log10(maxBufferSize) + 2) + 4; // length + 2 x EOL
            checkCapacity(contentLengthHeaderReserved);
            ptr += contentLengthHeaderReserved;
            contentStart = ptr;
            state = STATE_CONTENT;
            return this;
        }

        private void beforeHeader() {
            assert state == STATE_QUERY || state == STATE_URL_DONE || state == STATE_HEADER;
            switch (state) {
                case STATE_QUERY:
                case STATE_URL_DONE:
                    put(" HTTP/1.1").eol();
                    putAscii("Host").putAscii(": ").put(host).put(':').put(port).putEOL();
                    state = STATE_HEADER;
                    break;
                case STATE_HEADER:
                    break;
                default:
                    eol();
                    break;
            }
        }

        private void doSend(long lo, long hi, long deadlineNanos, boolean isBounded) {
            int len = (int) (hi - lo);
            if (len > 0) {
                long p = lo;
                do {
                    final int sent = sendOrDie(p, len, deadlineNanos, isBounded);
                    if (sent > 0) {
                        p += sent;
                        len -= sent;
                    }
                } while (len > 0);
            }
        }

        private Request eol() {
            putEOL();
            return this;
        }

        private Request putAsciiInternal(char c) {
            Utf8Sink.super.putAscii(c);
            return this;
        }

        private Request putAsciiInternal(@Nullable CharSequence cs) {
            if (cs != null) {
                int l = cs.length();
                for (int i = 0; i < l; i++) {
                    Utf8Sink.super.putAscii(cs.charAt(i));
                }
            }
            return this;
        }

        private void putUrlEncoded(char c) {
            switch (c) {
                case ' ':
                    putAsciiInternal("%20");
                    break;
                case '!':
                    putAsciiInternal("%21");
                    break;
                case '"':
                    putAsciiInternal("%22");
                    break;
                case '#':
                    putAsciiInternal("%23");
                    break;
                case '$':
                    putAsciiInternal("%24");
                    break;
                case '%':
                    putAsciiInternal("%25");
                    break;
                case '&':
                    putAsciiInternal("%26");
                    break;
                case '\'':
                    putAsciiInternal("%27");
                    break;
                case '(':
                    putAsciiInternal("%28");
                    break;
                case ')':
                    putAsciiInternal("%29");
                    break;
                case '*':
                    putAsciiInternal("%2A");
                    break;
                case '+':
                    putAsciiInternal("%2B");
                    break;
                case ',':
                    putAsciiInternal("%2C");
                    break;
                case '-':
                    putAsciiInternal("%2D");
                    break;
                case '.':
                    putAsciiInternal("%2E");
                    break;
                case '/':
                    putAsciiInternal("%2F");
                    break;
                case ':':
                    putAsciiInternal("%3A");
                    break;
                case ';':
                    putAsciiInternal("%3B");
                    break;
                case '<':
                    putAsciiInternal("%3C");
                    break;
                case '=':
                    putAsciiInternal("%3D");
                    break;
                case '>':
                    putAsciiInternal("%3E");
                    break;
                case '?':
                    putAsciiInternal("%3F");
                    break;
                case '@':
                    putAsciiInternal("%40");
                    break;
                case '[':
                    putAsciiInternal("%5B");
                    break;
                case '\\':
                    putAsciiInternal("%5C");
                    break;
                case ']':
                    putAsciiInternal("%5D");
                    break;
                case '^':
                    putAsciiInternal("%5E");
                    break;
                case '_':
                    putAsciiInternal("%5F");
                    break;
                case '`':
                    putAsciiInternal("%60");
                    break;
                case '{':
                    putAsciiInternal("%7B");
                    break;
                case '|':
                    putAsciiInternal("%7C");
                    break;
                case '}':
                    putAsciiInternal("%7D");
                    break;
                case '\n':
                    putAsciiInternal("%0A");
                    break;
                case '\r':
                    putAsciiInternal("%0D");
                    break;
                case '\t':
                    putAsciiInternal("%09");
                    break;
                default:
                    // there are symbols to escape, but those we do not tend to use at all
                    // https://www.w3schools.com/tags/ref_urlencode.ASP
                    putAsciiInternal(c);
                    break;
            }
        }

        private void sendHeaderAndContent(int maxContentLen, int timeout) {
            final int contentLength = (int) (ptr - contentStart);

            // Add content bytes into the header.
            final long hi = ptr;
            final long headerHi;
            if (contentLengthHeaderReserved > 0) {
                ptr = contentStart - contentLengthHeaderReserved;
                put(contentLength);
                eol();
                eol();
                headerHi = ptr;
                assert headerHi < contentStart;
                ptr = hi;
            } else {
                headerHi = contentStart;
            }

            final long deadlineNanos = deadlineNanos(timeout);
            final boolean isBounded = timeout >= 0;
            doSend(bufLo, headerHi, deadlineNanos, isBounded);
            doSend(contentStart, contentStart + Math.min(hi - contentStart, maxContentLen), deadlineNanos, isBounded);
        }
    }

    public class ResponseHeaders extends HttpHeaderParser {
        private final AbstractChunkedResponse chunkedResponse;
        private final int defaultTimeout;
        private final AbstractResponse response;
        private Response activeResponse;

        public ResponseHeaders(
                int defaultTimeout,
                int headerBufSize,
                ObjectPool<DirectUtf8String> pool,
                AbstractResponse response,
                AbstractChunkedResponse chunkedResponse
        ) {
            // The client builds both response views and hands them in, so everything that can throw
            // runs while Java evaluates the arguments, before super() takes the parser's header
            // buffer, boundary augmenter and sink. Only field assignments follow that call, which is
            // what keeps this constructor out of the leak: HttpClient never receives the object when
            // a constructor here throws, so its own catch would have no reference to reach the
            // parser through, and Java does not run a superclass close() when a subclass constructor
            // fails. HttpHeaderParser rolls its own allocations back, so a throw inside super()
            // leaves nothing behind either.
            super(headerBufSize, pool);
            this.defaultTimeout = defaultTimeout;
            this.response = response;
            this.chunkedResponse = chunkedResponse;
        }

        public void await() {
            await(defaultTimeout);
        }

        public void await(int timeout) {
            if (!isIncomplete()) {
                activeResponseOrDie();
                return;
            }
            final long deadlineNanos = deadlineNanos(timeout);
            final boolean isBounded = timeout >= 0;
            int totalBytesReceived = 0;
            long unprocessedLo = responseParserBufLo;
            while (isIncomplete()) {
                final int len = recvOrDieUntil(
                        responseParserBufLo + totalBytesReceived,
                        responseParserBufSize - totalBytesReceived,
                        deadlineNanos,
                        isBounded
                );
                totalBytesReceived += len;
                unprocessedLo = parse(unprocessedLo, responseParserBufLo + totalBytesReceived, false, true, isCookieParsingEnabled);
                if (isIncomplete()) {
                    totalBytesReceived = 0;
                    unprocessedLo = responseParserBufLo;
                }
            }
            beginResponse(unprocessedLo, responseParserBufLo + totalBytesReceived);

            if (cookieHandler != null) {
                cookieHandler.processCookies(this);
            }
        }

        @Override
        public void clear() {
            super.clear();
            csPool.clear();
            activeResponse = null;
        }

        // Note: we don't free parser memory here.
        // Instead, the client does it when it's closed by calling free() method.
        @Override
        public void close() {
            disconnect();
            clear();
        }

        public Response getResponse() {
            return activeResponseOrDie();
        }

        public boolean isChunked() {
            return activeResponseOrDie() == chunkedResponse;
        }

        private Response activeResponseOrDie() {
            if (activeResponse == null) {
                if (isIncomplete()) {
                    throw HttpClientException.instance("http response headers not yet received");
                }
                throw HttpClientException.instance("http response not available");
            }
            return activeResponse;
        }

        private void beginResponse(long lo, long hi) {
            activeResponse = null;
            if (hasMalformedHeader()) {
                throw HttpClientException.instance("malformed HTTP response header");
            }
            if (hasDuplicateContentLength()) {
                throw HttpClientException.instance("duplicate Content-Length header in HTTP response");
            }
            if (hasDuplicateTransferEncoding()) {
                throw HttpClientException.instance("duplicate Transfer-Encoding header in HTTP response");
            }
            final int transferEncoding = getTransferEncoding();
            if (transferEncoding != HttpKeywords.TRANSFER_ENCODING_NONE && hasContentLength()) {
                throw HttpClientException.instance("conflicting Transfer-Encoding and Content-Length headers in HTTP response");
            }
            if (isMalformedContentLength()) {
                final Utf8Sequence rawContentLength = getHeader(HttpConstants.HEADER_CONTENT_LENGTH);
                if (rawContentLength != null && rawContentLength.size() > 0 && rawContentLength.byteAt(0) == '-') {
                    throw HttpClientException.instance("negative Content-Length header in HTTP response");
                }
                throw HttpClientException.instance("malformed Content-Length header in HTTP response");
            }
            if (transferEncoding == HttpKeywords.TRANSFER_ENCODING_MALFORMED
                    || transferEncoding == HttpKeywords.TRANSFER_ENCODING_UNSUPPORTED) {
                throw HttpClientException.instance("unsupported or malformed Transfer-Encoding header in HTTP response");
            }
            final Utf8Sequence protocolLine = getProtocolLine();
            assert protocolLine != null;
            isConnectionCloseRequired = HttpKeywords.isConnectionClose(getHeader(HEADER_CONNECTION))
                    || !Utf8s.startsWithAscii(protocolLine, "HTTP/1.1 ");
            final Utf8Sequence statusCode = getStatusCode();
            if (statusCode != null && (Utf8s.equalsNcAscii(HTTP_NO_CONTENT, statusCode) || Utf8s.equalsNcAscii(HTTP_NOT_MODIFIED, statusCode))) {
                response.begin(lo, hi, 0, maxFixedResponseBodySize);
                activeResponse = response;
                return;
            }
            if (transferEncoding == HttpKeywords.TRANSFER_ENCODING_CHUNKED) {
                chunkedResponse.begin(lo, hi, maxChunkedResponseBodySize);
                activeResponse = chunkedResponse;
                return;
            }
            final long contentLength = getContentLength();
            if (hasContentLength()) {
                response.begin(lo, hi, contentLength, maxFixedResponseBodySize);
                activeResponse = response;
                return;
            }
            if (isBoundedResponseFramingRequired) {
                throw HttpClientException.instance("response missing Content-Length and Transfer-Encoding: chunked");
            }
            isConnectionCloseRequired = true;
            response.begin(lo, hi, contentLength, maxFixedResponseBodySize);
            activeResponse = response;
        }

        private void free() {
            super.close();
        }
    }

    private class ResponseImpl extends AbstractResponse {
        public ResponseImpl(long bufLo, long bufHi, int defaultTimeout) {
            super(bufLo, bufHi, defaultTimeout);
        }

        @Override
        protected void onResponseComplete(boolean hasTrailingBytes) {
            markResponseComplete(hasTrailingBytes);
        }

        @Override
        protected int recvOrDie(long bufLo, long bufHi, int timeout) {
            return HttpClient.this.recvOrDie(bufLo, (int) (bufHi - bufLo), timeout);
        }
    }
}
