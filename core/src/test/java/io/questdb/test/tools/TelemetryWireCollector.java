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

import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Local HTTP(S) stand-in for the telemetry collector: records each request and answers with the reply
 * the handler returns. Shared by the OSS and Enterprise telemetry send tests.
 */
public final class TelemetryWireCollector implements Closeable {
    public final AtomicInteger connectionsAccepted = new AtomicInteger();
    public final CountDownLatch firstConnectionClosed = new CountDownLatch(1);
    public final List<WireRequest> requests = new CopyOnWriteArrayList<>();
    public final AtomicInteger reusedClosedConnections = new AtomicInteger();
    private final AtomicReference<Throwable> error = new AtomicReference<>();
    private final Function<WireRequest, WireReply> handler;
    private final ServerSocket server;
    private final Thread thread;
    private volatile Socket activeSocket;

    public TelemetryWireCollector(@Nullable SSLContext sslContext, Function<WireRequest, WireReply> handler) throws IOException {
        this.handler = handler;
        if (sslContext != null) {
            final SSLServerSocket sslServer = (SSLServerSocket) sslContext.getServerSocketFactory().createServerSocket();
            sslServer.setReuseAddress(true);
            sslServer.bind(new InetSocketAddress("127.0.0.1", 0));
            this.server = sslServer;
        } else {
            final ServerSocket plainServer = new ServerSocket();
            plainServer.setReuseAddress(true);
            plainServer.bind(new InetSocketAddress("127.0.0.1", 0));
            this.server = plainServer;
        }
        this.thread = new Thread(this::serve, "telemetry-wire-collector");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    public static @Nullable WireRequest readRequest(InputStream in) throws IOException {
        final StringBuilder head = new StringBuilder();
        while (head.length() < 4 || head.lastIndexOf("\r\n\r\n") != head.length() - 4) {
            final int b = in.read();
            if (b == -1) {
                if (head.isEmpty()) {
                    return null;
                }
                throw new IOException("unexpected EOF in HTTP headers");
            }
            head.append((char) b);
        }
        final String headStr = head.toString();
        final String requestLine = headStr.substring(0, headStr.indexOf("\r\n"));
        final int methodEnd = requestLine.indexOf(' ');
        final int pathHi = requestLine.indexOf(' ', methodEnd + 1);
        int contentLength = 0;
        for (String line : headStr.split("\r\n")) {
            if (line.regionMatches(true, 0, "Content-Length:", 0, 15)) {
                contentLength = Integer.parseInt(line.substring(15).trim());
            }
        }
        final byte[] bodyBytes = new byte[contentLength];
        int offset = 0;
        while (offset < contentLength) {
            final int n = in.read(bodyBytes, offset, contentLength - offset);
            if (n == -1) {
                throw new IOException("unexpected EOF in HTTP body");
            }
            offset += n;
        }
        return new WireRequest(
                requestLine.substring(0, methodEnd),
                requestLine.substring(methodEnd + 1, pathHi),
                headStr.toLowerCase(Locale.ROOT),
                new String(bodyBytes, StandardCharsets.UTF_8)
        );
    }

    public void assertNoError() {
        final Throwable th = error.get();
        if (th != null) {
            throw new AssertionError("telemetry wire collector failed", th);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            server.close();
        } finally {
            final Socket s = activeSocket;
            if (s != null) {
                try {
                    s.close();
                } catch (IOException ignored) {
                }
            }
        }
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        Assert.assertFalse("telemetry wire collector thread did not exit", thread.isAlive());
    }

    public int port() {
        return server.getLocalPort();
    }

    public void resetActiveSocketOnClose() {
        final Socket s = activeSocket;
        Assert.assertNotNull("expected active socket for RST", s);
        try {
            s.setSoLinger(true, 0);
        } catch (IOException e) {
            error.compareAndSet(null, e);
        }
    }

    private void serve() {
        while (!server.isClosed()) {
            final Socket socket;
            try {
                socket = server.accept();
            } catch (IOException closed) {
                return;
            }
            final int connectionIndex = connectionsAccepted.incrementAndGet();
            activeSocket = socket;
            CountDownLatch afterClose = null;
            boolean isEof = false;
            try (socket) {
                final InputStream in = new BufferedInputStream(socket.getInputStream());
                final OutputStream out = socket.getOutputStream();
                while (true) {
                    final WireRequest req = readRequest(in);
                    if (req == null) {
                        isEof = true;
                        break;
                    }
                    requests.add(req);
                    final WireReply reply = handler.apply(req);
                    afterClose = reply.afterClose;
                    if (reply.beforeWrite != null) {
                        reply.beforeWrite.run();
                    }
                    if (reply.rawResponse != null) {
                        out.write(reply.rawResponse.getBytes(StandardCharsets.UTF_8));
                        out.flush();
                    }
                    if (reply.afterWrite != null) {
                        reply.afterWrite.run();
                    }
                    if (reply.isServerClosing) {
                        break;
                    }
                    if (reply.isClientCloseExpected) {
                        if (in.read() != -1) {
                            reusedClosedConnections.incrementAndGet();
                        }
                        break;
                    }
                }
            } catch (IOException ignored) {
            } catch (Throwable th) {
                error.compareAndSet(null, th);
            } finally {
                activeSocket = null;
                if (afterClose != null) {
                    afterClose.countDown();
                }
                if (isEof && connectionIndex == 1) {
                    firstConnectionClosed.countDown();
                }
            }
        }
    }

    public static final class WireReply {
        public final @Nullable CountDownLatch afterClose;
        public final @Nullable Runnable afterWrite;
        public final @Nullable Runnable beforeWrite;
        public final boolean isClientCloseExpected;
        public final boolean isServerClosing;
        public final @Nullable String rawResponse;

        public WireReply(
                @Nullable String rawResponse,
                boolean isServerClosing,
                boolean isClientCloseExpected,
                @Nullable CountDownLatch afterClose,
                @Nullable Runnable beforeWrite
        ) {
            this(rawResponse, isServerClosing, isClientCloseExpected, afterClose, beforeWrite, null);
        }

        public WireReply(
                @Nullable String rawResponse,
                boolean isServerClosing,
                boolean isClientCloseExpected,
                @Nullable CountDownLatch afterClose,
                @Nullable Runnable beforeWrite,
                @Nullable Runnable afterWrite
        ) {
            this.rawResponse = rawResponse;
            this.isServerClosing = isServerClosing;
            this.isClientCloseExpected = isClientCloseExpected;
            this.afterClose = afterClose;
            this.beforeWrite = beforeWrite;
            this.afterWrite = afterWrite;
        }

        public static WireReply ok(String body) {
            return status(200, "", body);
        }

        public static WireReply raw(String rawResponse, boolean isServerClosing, boolean isClientCloseExpected) {
            return new WireReply(rawResponse, isServerClosing, isClientCloseExpected, null, null, null);
        }

        public static WireReply status(int code, String extraHeaders, String body) {
            final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            final String response = "HTTP/1.1 " + code + " Status\r\n"
                    + extraHeaders
                    + "Content-Type: application/json\r\nContent-Length: " + bytes.length + "\r\n\r\n" + body;
            return new WireReply(response, false, false, null, null, null);
        }

        public WireReply thenRun(Runnable afterWrite) {
            return new WireReply(rawResponse, isServerClosing, isClientCloseExpected, afterClose, beforeWrite, afterWrite);
        }
    }

    public static final class WireRequest {
        public final String body;
        public final String headersLower;
        public final String method;
        public final String path;

        public WireRequest(String method, String path, String headersLower, String body) {
            this.method = method;
            this.path = path;
            this.headersLower = headersLower;
            this.body = body;
        }
    }
}
