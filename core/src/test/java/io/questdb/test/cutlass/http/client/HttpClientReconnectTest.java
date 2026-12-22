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

package io.questdb.test.cutlass.http.client;

import io.questdb.DefaultHttpClientConfiguration;
import io.questdb.HttpClientConfiguration;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.client.Response;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.EpollFacade;
import io.questdb.network.EpollFacadeImpl;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.PlainSocket;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.ConnectHookNetworkFacade;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * End-to-end coverage of {@link HttpClient}'s keep-alive connection management,
 * which rides on {@code NetworkFacade.testConnection} before each reuse. The raw
 * {@link ServerSocket} fixture controls the wire exactly, so the two sides of the
 * probe's contract are pinned:
 * <ul>
 *     <li>a server FIN hiding behind an unread buffered byte must force a transparent
 *         reconnect (the shape a {@code recv(MSG_PEEK)} probe cannot see);</li>
 *     <li>an idle, live connection must be reused -- a probe that misreads liveness
 *         would silently double connection churn.</li>
 * </ul>
 */
public class HttpClientReconnectTest {
    private static final Log LOG = LogFactory.getLog(HttpClientReconnectTest.class);

    @Test(timeout = 60_000)
    public void testConnectionPersistenceAndIncompleteResponseReuse() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Connection: close, HTTP/1.0, and 204 with Connection: close (without recv()) must close eagerly.
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok",
                    "ok",
                    true,
                    true,
                    false
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok",
                    "ok",
                    true,
                    false,
                    false
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
                    "",
                    false,
                    false,
                    false
            );

            // Undrained non-empty response body forces a fresh connection on the next request
            // (both via !isResponseComplete and via isConnectionCloseRequired in isConnectionReusable()).
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
                    "",
                    false,
                    false,
                    false
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 5\r\n\r\nhello",
                    "",
                    false,
                    false,
                    false
            );

            // Trailing bytes after Content-Length, chunked 0\r\n\r\n, and 204 No Content force disconnect.
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokEXTRA",
                    "ok",
                    true,
                    false,
                    false
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\nEXTRA",
                    "ok",
                    true,
                    false,
                    false
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 204 No Content\r\n\r\nEXTRA",
                    "",
                    false,
                    false,
                    true
            );

            assertHostPortSwitchPartialSendAndPeerDisconnect();
            assertPlainAndDefaultSocketIsPeerClosed();
        });
    }

    @Test
    public void testFinBehindBufferedDataForcesReconnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket server = new ServerSocket(0)) {
                final int port = server.getLocalPort();
                final AtomicInteger connections = new AtomicInteger();
                final AtomicReference<Throwable> serverFailure = new AtomicReference<>();
                final CountDownLatch firstResponseConsumed = new CountDownLatch(1);
                final CountDownLatch finSent = new CountDownLatch(1);

                Thread serverThread = new Thread(() -> {
                    try {
                        try (Socket first = server.accept()) {
                            connections.incrementAndGet();
                            readRequest(first.getInputStream());
                            writeResponse(first.getOutputStream());
                            Assert.assertTrue(
                                    "client never consumed the first response",
                                    firstResponseConsumed.await(10, TimeUnit.SECONDS)
                            );
                            // A stray unread byte, then FIN on close: the exact shape that
                            // masks the hangup from a peek-based probe.
                            OutputStream out = first.getOutputStream();
                            out.write('X');
                            out.flush();
                        }
                        finSent.countDown();
                        try (Socket second = server.accept()) {
                            connections.incrementAndGet();
                            readRequest(second.getInputStream());
                            writeResponse(second.getOutputStream());
                        }
                    } catch (Throwable t) {
                        serverFailure.set(t);
                        finSent.countDown();
                    }
                }, "http-client-reconnect-server");
                serverThread.setDaemon(true);
                serverThread.start();

                try (HttpClient client = HttpClientFactory.newPlainTextInstance()) {
                    exchange(client, port);
                    firstResponseConsumed.countDown();
                    Assert.assertTrue(
                            "server never sent the trailing byte and FIN",
                            finSent.await(10, TimeUnit.SECONDS)
                    );
                    // Let the stray byte and the FIN land in the client's receive buffer
                    // before the reuse probe runs.
                    Os.sleep(200);
                    exchange(client, port);
                }

                serverThread.join(10_000);
                if (serverFailure.get() != null) {
                    throw new AssertionError("server fixture failed", serverFailure.get());
                }
                Assert.assertFalse("server fixture thread did not terminate", serverThread.isAlive());
                Assert.assertEquals(
                        "client must detect the FIN behind the buffered byte and reconnect",
                        2, connections.get()
                );
            }
        });
    }

    @Test
    public void testLiveConnectionIsReused() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket server = new ServerSocket(0)) {
                final int port = server.getLocalPort();
                final AtomicInteger connections = new AtomicInteger();
                final AtomicReference<Throwable> serverFailure = new AtomicReference<>();

                Thread serverThread = new Thread(() -> {
                    try (Socket conn = server.accept()) {
                        connections.incrementAndGet();
                        readRequest(conn.getInputStream());
                        writeResponse(conn.getOutputStream());
                        readRequest(conn.getInputStream());
                        writeResponse(conn.getOutputStream());
                    } catch (Throwable t) {
                        serverFailure.set(t);
                    }
                }, "http-client-reuse-server");
                serverThread.setDaemon(true);
                serverThread.start();

                try (HttpClient client = HttpClientFactory.newPlainTextInstance()) {
                    exchange(client, port);
                    exchange(client, port);
                }

                serverThread.join(10_000);
                if (serverFailure.get() != null) {
                    throw new AssertionError("server fixture failed", serverFailure.get());
                }
                Assert.assertFalse("server fixture thread did not terminate", serverThread.isAlive());
                Assert.assertEquals(
                        "client must reuse the live keep-alive connection",
                        1, connections.get()
                );
            }
        });
    }

    @Test(timeout = 30_000)
    public void testPreResolvedConnectStopCheckAndFraming() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicBoolean isStopped = new AtomicBoolean();
            final AtomicBoolean stopAfterConnect = new AtomicBoolean();
            final AtomicInteger getAddrInfoCalls = new AtomicInteger();
            final CountDownLatch postConnectStopAccepted = new CountDownLatch(1);
            final NetworkFacade facade = new ConnectHookNetworkFacade() {
                @Override
                public long getAddrInfo(CharSequence host, int port) {
                    getAddrInfoCalls.incrementAndGet();
                    return super.getAddrInfo(host, port);
                }

                @Override
                public long getAddrInfo(LPSZ host, int port) {
                    getAddrInfoCalls.incrementAndGet();
                    return super.getAddrInfo(host, port);
                }

                @Override
                protected void onConnect() {
                    if (stopAfterConnect.get()) {
                        // macOS completes a loopback connect asynchronously, and a client that closes its
                        // socket first aborts it. Stop only once the fixture has accepted the connection.
                        TestUtils.unchecked(() -> Assert.assertTrue(
                                "fixture did not accept the connection",
                                postConnectStopAccepted.await(10, TimeUnit.SECONDS)
                        ));
                        isStopped.set(true);
                    }
                }
            };
            final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                @Override
                public boolean fixBrokenConnection() {
                    return false;
                }

                @Override
                public int getConnectTimeout() {
                    return 2_000;
                }

                @Override
                public long getMaxResponseBodySize() {
                    return 64L;
                }

                @Override
                public NetworkFacade getNetworkFacade() {
                    return facade;
                }

                @Override
                public BooleanSupplier getStopCheck() {
                    return isStopped::get;
                }

                @Override
                public int getStopCheckIntervalMillis() {
                    return 25;
                }

                @Override
                public boolean isBoundedResponseFramingRequired() {
                    return true;
                }
            };

            final String[] responses = {
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nworld\r\n0\r\n\r\n",
                    "HTTP/1.1 204 No Content\r\n\r\n",
                    "HTTP/1.1 304 Not Modified\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nContent-Length: 65\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n",
                    "HTTP/1.1 200 OK\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n41\r\n" + "a".repeat(65) + "\r\n0\r\n\r\n"
            };
            final String[] expectedErrors = {
                    "response body exceeds the limit",
                    "negative Content-Length",
                    "missing Content-Length",
                    "response body exceeds the limit"
            };

            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            final AtomicInteger accepted = new AtomicInteger();
            final CountDownLatch stallAccepted = new CountDownLatch(1);
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    try {
                        try (Socket conn = server.accept()) {
                            accepted.incrementAndGet();
                            final InputStream in = conn.getInputStream();
                            final OutputStream out = conn.getOutputStream();
                            for (int i = 0; i < 4; i++) {
                                readRequest(in);
                                out.write(responses[i].getBytes(StandardCharsets.US_ASCII));
                                out.flush();
                            }
                        }
                        for (int i = 4; i < responses.length; i++) {
                            try (Socket conn = server.accept()) {
                                accepted.incrementAndGet();
                                readRequest(conn.getInputStream());
                                conn.getOutputStream().write(responses[i].getBytes(StandardCharsets.US_ASCII));
                                conn.getOutputStream().flush();
                            }
                        }
                        try (Socket timeoutConn = server.accept()) {
                            accepted.incrementAndGet();
                            readRequest(timeoutConn.getInputStream());
                            while (timeoutConn.getInputStream().read() != -1) {
                            }
                        }
                        try (Socket stopConn = server.accept()) {
                            accepted.incrementAndGet();
                            readRequest(stopConn.getInputStream());
                            stallAccepted.countDown();
                            while (stopConn.getInputStream().read() != -1) {
                            }
                        }
                        try (Socket postConnectStop = server.accept()) {
                            accepted.incrementAndGet();
                            postConnectStopAccepted.countDown();
                            while (postConnectStop.getInputStream().read() != -1) {
                            }
                        }
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "http-client-preresolved-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newPlainTextInstance(cfg);
                     DirectUtf8Sink body = new DirectUtf8Sink(128)) {
                    Assert.assertEquals("hello", exchangeWithAddrInfo(client, port, addrInfo, body));
                    Assert.assertEquals("world", exchangeWithAddrInfo(client, port, addrInfo, body));
                    Assert.assertEquals("", exchangeWithAddrInfo(client, port, addrInfo, body));
                    Assert.assertEquals("", exchangeWithAddrInfo(client, port, addrInfo, body));
                    Assert.assertEquals(1, accepted.get());
                    Assert.assertEquals(0, getAddrInfoCalls.get());
                    client.disconnect();

                    for (String expectedError : expectedErrors) {
                        try {
                            exchangeWithAddrInfo(client, port, addrInfo, body);
                            Assert.fail("expected framing/cap error: " + expectedError);
                        } catch (HttpClientException expected) {
                            Assert.assertFalse(expected.isTimeout());
                            Assert.assertFalse(expected.isStopped());
                            TestUtils.assertContains(expected.getMessage(), expectedError);
                        }
                        client.disconnect();
                    }

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        client.newRequest("localhost", port).GET().url("/stall").send(2_000).await(80);
                        Assert.fail("expected timeout");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    client.disconnect();

                    final Thread stopper = new Thread(() -> {
                        try {
                            if (stallAccepted.await(5, TimeUnit.SECONDS)) {
                                isStopped.set(true);
                            }
                        } catch (InterruptedException ignored) {
                        }
                    });
                    stopper.setDaemon(true);
                    stopper.start();
                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        client.newRequest("localhost", port).GET().url("/stop").send(2_000).await(5_000);
                        Assert.fail("expected stopped");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isStopped());
                    } finally {
                        stopper.join(5_000);
                        client.disconnect();
                    }

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        Assert.fail("expected stopped before connect");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isStopped());
                    }

                    isStopped.set(false);
                    stopAfterConnect.set(true);
                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        Assert.fail("expected stopped after connectAddrInfo");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isStopped());
                    }
                    Assert.assertEquals(8, accepted.get());
                    Assert.assertEquals(0, getAddrInfoCalls.get());
                } finally {
                    Net.freeAddrInfo(addrInfo);
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("server fixture failed", serverError.get());
                }
            }

            final int closedPort;
            try (ServerSocket tmp = new ServerSocket()) {
                tmp.setReuseAddress(true);
                tmp.bind(new InetSocketAddress("127.0.0.1", 0));
                closedPort = tmp.getLocalPort();
            }
            final long closedAddr = Net.getAddrInfo("127.0.0.1", closedPort);
            Assert.assertNotEquals(-1L, closedAddr);
            isStopped.set(false);
            stopAfterConnect.set(false);
            try (HttpClient client = HttpClientFactory.newPlainTextInstance(cfg)) {
                try {
                    // Windows retries a refused connect for about 2 seconds before it reports the failure.
                    client.connect("localhost", closedPort, closedAddr, 10_000, 2_000);
                    Assert.fail("expected connect refused");
                } catch (HttpClientException expected) {
                    Assert.assertFalse(expected.isTimeout());
                    Assert.assertFalse(expected.isStopped());
                    TestUtils.assertContains(expected.getMessage(), "could not connect to host");
                }
            } finally {
                Net.freeAddrInfo(closedAddr);
            }

            if (Os.isLinux()) {
                final AtomicBoolean fakeStopped = new AtomicBoolean();
                final AtomicBoolean stopInPoll = new AtomicBoolean();
                final AtomicInteger pollCalls = new AtomicInteger();
                final HttpClientConfiguration stallConnectCfg = new DefaultHttpClientConfiguration() {
                    @Override
                    public int getConnectTimeout() {
                        return 80;
                    }

                    @Override
                    public EpollFacade getEpollFacade() {
                        return new EpollFacadeImpl() {
                            @Override
                            public int epollWait(long epfd, long eventPtr, int eventCount, int timeout) {
                                if (stopInPoll.get() && pollCalls.incrementAndGet() >= 2) {
                                    fakeStopped.set(true);
                                }
                                Os.sleep(Math.min(timeout, 25));
                                return 0;
                            }
                        };
                    }

                    @Override
                    public NetworkFacade getNetworkFacade() {
                        return new NetworkFacadeImpl() {
                            @Override
                            public int connectAddrInfo(long fd, long lpAddrInfo) {
                                return -1;
                            }

                            @Override
                            public int errno() {
                                return 115;
                            }
                        };
                    }

                    @Override
                    public BooleanSupplier getStopCheck() {
                        return fakeStopped::get;
                    }

                    @Override
                    public int getStopCheckIntervalMillis() {
                        return 25;
                    }
                };
                final long dummyAddr = Net.getAddrInfo("127.0.0.1", closedPort);
                try (HttpClient client = HttpClientFactory.newPlainTextInstance(stallConnectCfg)) {
                    try {
                        client.connect("localhost", closedPort, dummyAddr, 80, 1_000);
                        Assert.fail("expected connect timeout");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    try {
                        client.connect("localhost", closedPort, dummyAddr, 5_000, 5_000, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(80));
                        Assert.fail("expected shared-deadline connect timeout");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    try {
                        client.connect("localhost", closedPort, dummyAddr, -1, -1, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(80));
                        Assert.fail("expected shared-deadline unbounded connect timeout");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    pollCalls.set(0);
                    stopInPoll.set(true);
                    try {
                        client.connect("localhost", closedPort, dummyAddr, 5_000, 1_000);
                        Assert.fail("expected connect stopped");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isStopped());
                    }
                } finally {
                    Net.freeAddrInfo(dummyAddr);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testResponseHeadersAwaitSplitPreAwaitPostFailureAndFramingFallback() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String padValue = "p".repeat(80);
            final HttpClientConfiguration smallBufCfg = new DefaultHttpClientConfiguration() {
                @Override
                public int getConnectTimeout() {
                    return 2_000;
                }

                @Override
                public long getMaxResponseBodySize() {
                    return 1024L;
                }

                @Override
                public int getResponseBufferSize() {
                    return 32;
                }

                @Override
                public boolean isBoundedResponseFramingRequired() {
                    return true;
                }
            };

            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    try (Socket conn = server.accept()) {
                        final InputStream in = conn.getInputStream();
                        final OutputStream out = conn.getOutputStream();

                        readRequest(in);
                        out.write(("HTTP/1.1 200 OK\r\nX-Pad: " + padValue + "\r\nContent-Length: 5\r\n\r\nhello").getBytes(StandardCharsets.US_ASCII));
                        out.flush();

                        readRequest(in);
                        out.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nworld\r\n0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                        out.flush();

                        readRequest(in);
                        out.write("HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                        out.flush();
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "http-response-headers-coverage-server");
                serverThread.setDaemon(true);
                serverThread.start();

                try (HttpClient client = HttpClientFactory.newPlainTextInstance(smallBufCfg);
                     DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                    // 1. Pre-await getResponse() and isChunked() fail with "not yet received".
                    final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/split").send(2_000);
                    try {
                        h1.getResponse();
                        Assert.fail("expected pre-await getResponse() failure");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "http response headers not yet received");
                    }
                    try {
                        h1.isChunked();
                        Assert.fail("expected pre-await isChunked() failure");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "http response headers not yet received");
                    }

                    // 2. Split headers across 32-byte response buffer + repeated await() idempotency.
                    h1.await(2_000);
                    Assert.assertTrue(Utf8s.equalsAscii("200", h1.getStatusCode()));
                    Assert.assertTrue(Utf8s.equalsAscii(padValue, h1.getHeader(new Utf8String("X-Pad"))));
                    Assert.assertFalse(h1.isChunked());
                    h1.await(2_000);
                    TestUtils.drainHttpResponse(h1.getResponse(), body);
                    Assert.assertEquals("hello", Utf8s.toString(body));

                    // Chunked response reports isChunked() == true.
                    body.clear();
                    final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/chunked").send(2_000);
                    h2.await(2_000);
                    Assert.assertTrue(h2.isChunked());
                    TestUtils.drainHttpResponse(h2.getResponse(), body);
                    Assert.assertEquals("world", Utf8s.toString(body));

                    // 3. Post-failure await(), getResponse(), and isChunked() fail with "not available".
                    final HttpClient.ResponseHeaders h3 = client.newRequest("localhost", port).GET().url("/neg-len").send(2_000);
                    try {
                        h3.await(2_000);
                        Assert.fail("expected negative Content-Length failure");
                    } catch (HttpClientException expected) {
                        Assert.assertFalse(expected.isTimeout());
                        Assert.assertFalse(expected.isStopped());
                        Assert.assertFalse(expected.isPeerDisconnect());
                        TestUtils.assertContains(expected.getMessage(), "negative Content-Length");
                    }
                    try {
                        h3.await(2_000);
                        Assert.fail("expected post-failure await() failure");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "http response not available");
                    }
                    try {
                        h3.getResponse();
                        Assert.fail("expected post-failure getResponse() failure");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "http response not available");
                    }
                    try {
                        h3.isChunked();
                        Assert.fail("expected post-failure isChunked() failure");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "http response not available");
                    }
                    client.disconnect();
                } finally {
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("response headers server failed", serverError.get());
                }
            }

            // 4. Default isBoundedResponseFramingRequired() == false fallback accepts framing-less
            // 302 responses and closes the connection before the next request.
            final AtomicInteger accepted = new AtomicInteger();
            final CountDownLatch releaseConn1 = new CountDownLatch(1);
            final AtomicReference<Throwable> fallbackError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    Socket conn1 = null;
                    try {
                        conn1 = server.accept();
                        accepted.incrementAndGet();
                        readRequest(conn1.getInputStream());
                        conn1.getOutputStream().write("HTTP/1.1 302 Found\r\nLocation: /moved\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                        conn1.getOutputStream().flush();

                        try (Socket conn2 = server.accept()) {
                            accepted.incrementAndGet();
                            readRequest(conn2.getInputStream());
                            writeResponse(conn2.getOutputStream());
                        }
                        releaseConn1.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        fallbackError.compareAndSet(null, th);
                    } finally {
                        if (conn1 != null) {
                            try {
                                conn1.close();
                            } catch (IOException ignored) {
                            }
                        }
                    }
                }, "http-framing-fallback-server");
                serverThread.setDaemon(true);
                serverThread.start();

                try (HttpClient client = HttpClientFactory.newPlainTextInstance();
                     DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                    final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/redirect").send(2_000);
                    h1.await(2_000);
                    Assert.assertTrue(Utf8s.equalsAscii("302", h1.getStatusCode()));
                    Assert.assertTrue(Utf8s.equalsAscii("/moved", h1.getHeader(new Utf8String("Location"))));
                    Assert.assertFalse(h1.isChunked());
                    Assert.assertNull(h1.getResponse().recv(2_000));

                    final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/after").send(2_000);
                    h2.await(2_000);
                    TestUtils.drainHttpResponse(h2.getResponse(), body);
                    Assert.assertEquals("ok", Utf8s.toString(body));
                    Assert.assertEquals(2, accepted.get());
                    Assert.assertFalse(client.isConnectionReused());
                } finally {
                    releaseConn1.countDown();
                    server.close();
                    serverThread.join(5_000);
                }
                if (fallbackError.get() != null) {
                    throw new AssertionError("framing fallback server failed", fallbackError.get());
                }
            }
        });
    }

    private static void assertHostPortSwitchPartialSendAndPeerDisconnect() throws Exception {
        final AtomicInteger accepted1 = new AtomicInteger();
        final AtomicInteger accepted2 = new AtomicInteger();
        final AtomicLong lastFd = new AtomicLong(-1L);
        final CountDownLatch closeServer2Conn2 = new CountDownLatch(1);
        final CountDownLatch server2Conn2Closed = new CountDownLatch(1);
        final CountDownLatch releaseAll = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();

        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                lastFd.set(fd);
                return fd;
            }
        };
        final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
            @Override
            public int getConnectTimeout() {
                return 2_000;
            }

            @Override
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };

        try (ServerSocket server1 = new ServerSocket();
             ServerSocket server2 = new ServerSocket()) {
            server1.setReuseAddress(true);
            server1.bind(new InetSocketAddress("127.0.0.1", 0));
            server2.setReuseAddress(true);
            server2.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port1 = server1.getLocalPort();
            final int port2 = server2.getLocalPort();

            final Thread server1Thread = new Thread(() -> {
                final ObjList<Socket> held = new ObjList<>();
                try {
                    // Conn 1 serves two keep-alive requests on localhost:port1.
                    final Socket c1 = server1.accept();
                    held.add(c1);
                    accepted1.incrementAndGet();
                    readRequest(c1.getInputStream());
                    c1.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok1".getBytes(StandardCharsets.US_ASCII));
                    c1.getOutputStream().flush();
                    readRequest(c1.getInputStream());
                    c1.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok1b".getBytes(StandardCharsets.US_ASCII));
                    c1.getOutputStream().flush();

                    // Conn 2 serves host-mismatch reconnect (127.0.0.1:port1).
                    final Socket c2 = server1.accept();
                    held.add(c2);
                    accepted1.incrementAndGet();
                    readRequest(c2.getInputStream());
                    c2.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok1c".getBytes(StandardCharsets.US_ASCII));
                    c2.getOutputStream().flush();

                    // Conn 3 serves port-mismatch reconnect via 3-arg send().
                    final Socket c3 = server1.accept();
                    held.add(c3);
                    accepted1.incrementAndGet();
                    readRequest(c3.getInputStream());
                    c3.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok1d".getBytes(StandardCharsets.US_ASCII));
                    c3.getOutputStream().flush();

                    // Conn 4 receives partial POST content (1 of 2 bytes) and stays open.
                    final Socket c4 = server1.accept();
                    held.add(c4);
                    accepted1.incrementAndGet();
                    readRequest(c4.getInputStream());
                    Assert.assertEquals('a', c4.getInputStream().read());

                    // Conn 5 serves the request following sendPartialContent().
                    final Socket c5 = server1.accept();
                    held.add(c5);
                    accepted1.incrementAndGet();
                    readRequest(c5.getInputStream());
                    c5.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok1e".getBytes(StandardCharsets.US_ASCII));
                    c5.getOutputStream().flush();

                    releaseAll.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                } finally {
                    closeSockets(held);
                }
            }, "http-switch-server-1");
            server1Thread.setDaemon(true);
            server1Thread.start();

            final Thread server2Thread = new Thread(() -> {
                final ObjList<Socket> held = new ObjList<>();
                try {
                    // Conn 1 serves port-mismatch reconnect via connect(addrInfo).
                    final Socket c1 = server2.accept();
                    held.add(c1);
                    accepted2.incrementAndGet();
                    readRequest(c1.getInputStream());
                    c1.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok2a".getBytes(StandardCharsets.US_ASCII));
                    c1.getOutputStream().flush();

                    // Conn 2 serves newRequest() switch, then closes with TCP FIN.
                    try (Socket c2 = server2.accept()) {
                        accepted2.incrementAndGet();
                        readRequest(c2.getInputStream());
                        c2.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok2b".getBytes(StandardCharsets.US_ASCII));
                        c2.getOutputStream().flush();
                        Assert.assertTrue(closeServer2Conn2.await(10, TimeUnit.SECONDS));
                    }
                    server2Conn2Closed.countDown();

                    // Conn 3 serves reconnect after peer FIN.
                    final Socket c3 = server2.accept();
                    held.add(c3);
                    accepted2.incrementAndGet();
                    readRequest(c3.getInputStream());
                    c3.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nok2c".getBytes(StandardCharsets.US_ASCII));
                    c3.getOutputStream().flush();

                    // Conn 4 closes immediately after reading request -> peer disconnect.
                    try (Socket c4 = server2.accept()) {
                        accepted2.incrementAndGet();
                        readRequest(c4.getInputStream());
                    }

                    // Conn 5 stalls after reading request -> timeout.
                    final Socket c5 = server2.accept();
                    held.add(c5);
                    accepted2.incrementAndGet();
                    readRequest(c5.getInputStream());

                    releaseAll.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    server2Conn2Closed.countDown();
                } finally {
                    closeSockets(held);
                }
            }, "http-switch-server-2");
            server2Thread.setDaemon(true);
            server2Thread.start();

            final long addrInfo1 = Net.getAddrInfo("127.0.0.1", port1);
            final long addrInfo2 = Net.getAddrInfo("127.0.0.1", port2);
            Assert.assertNotEquals(-1L, addrInfo1);
            Assert.assertNotEquals(-1L, addrInfo2);
            try (HttpClient client = HttpClientFactory.newPlainTextInstance(cfg);
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                // Fresh two-step connect(addrInfo) + send().
                Assert.assertEquals("ok1", exchangeWithAddrInfo(client, port1, addrInfo1, body));
                Assert.assertEquals(1, accepted1.get());
                Assert.assertFalse(client.isConnectionReused());

                // Second keep-alive request reuses conn 1.
                Assert.assertEquals("ok1b", exchangeWithAddrInfo(client, port1, addrInfo1, body));
                Assert.assertEquals(1, accepted1.get());
                Assert.assertTrue(client.isConnectionReused());

                // Host mismatch on open connection via connect(otherHost, port1, addrInfo1, ...).
                body.clear();
                client.connect("127.0.0.1", port1, addrInfo1, 2_000, 2_000);
                final HttpClient.ResponseHeaders hHost = client.newRequest("127.0.0.1", port1).GET().url("/host").send(2_000);
                hHost.await(2_000);
                TestUtils.drainHttpResponse(hHost.getResponse(), body);
                Assert.assertEquals("ok1c", Utf8s.toString(body));
                Assert.assertEquals(2, accepted1.get());
                Assert.assertFalse(client.isConnectionReused());

                // Port mismatch on open connection via connect("127.0.0.1", port2, addrInfo2, ...).
                body.clear();
                client.connect("127.0.0.1", port2, addrInfo2, 2_000, 2_000);
                final HttpClient.ResponseHeaders hPort = client.newRequest("127.0.0.1", port2).GET().url("/port").send(2_000);
                hPort.await(2_000);
                TestUtils.drainHttpResponse(hPort.getResponse(), body);
                Assert.assertEquals("ok2a", Utf8s.toString(body));
                Assert.assertEquals(1, accepted2.get());
                Assert.assertFalse(client.isConnectionReused());

                // Port mismatch via 3-arg request.send("127.0.0.1", port1, timeout) while connected to port2.
                body.clear();
                final HttpClient.Request switchReq = client.newRequest("127.0.0.1", port2).GET().url("/send-switch");
                final HttpClient.ResponseHeaders hSendSwitch = switchReq.send("127.0.0.1", port1, 2_000);
                hSendSwitch.await(2_000);
                TestUtils.drainHttpResponse(hSendSwitch.getResponse(), body);
                Assert.assertEquals("ok1d", Utf8s.toString(body));
                Assert.assertEquals(3, accepted1.get());
                Assert.assertFalse(client.isConnectionReused());

                // sendPartialContent() marks response incomplete so next request opens a fresh connection.
                client.disconnect();
                final HttpClient.Request partialReq = client.newRequest("127.0.0.1", port1).POST().url("/partial").withContent();
                partialReq.put("ab");
                partialReq.sendPartialContent(1, 2_000);

                body.clear();
                final HttpClient.ResponseHeaders hAfterPartial = client.newRequest("127.0.0.1", port1).GET().url("/after-partial").send(2_000);
                hAfterPartial.await(2_000);
                TestUtils.drainHttpResponse(hAfterPartial.getResponse(), body);
                Assert.assertEquals("ok1e", Utf8s.toString(body));
                Assert.assertEquals(5, accepted1.get());
                Assert.assertFalse(client.isConnectionReused());

                // Host/port switch via newRequest() resets connection state.
                body.clear();
                final HttpClient.ResponseHeaders hNewReq = client.newRequest("localhost", port2).GET().url("/newreq").send(2_000);
                hNewReq.await(2_000);
                TestUtils.drainHttpResponse(hNewReq.getResponse(), body);
                Assert.assertEquals("ok2b", Utf8s.toString(body));
                Assert.assertEquals(2, accepted2.get());
                Assert.assertFalse(client.isConnectionReused());

                // Reconnect after peer FIN.
                closeServer2Conn2.countDown();
                Assert.assertTrue(server2Conn2Closed.await(10, TimeUnit.SECONDS));
                TestUtils.assertEventually(() -> Assert.assertTrue(Net.isPeerDisconnected(lastFd.get())), 10);

                body.clear();
                final HttpClient.ResponseHeaders hReconnect = client.newRequest("localhost", port2).GET().url("/reconn").send(2_000);
                hReconnect.await(2_000);
                TestUtils.drainHttpResponse(hReconnect.getResponse(), body);
                Assert.assertEquals("ok2c", Utf8s.toString(body));
                Assert.assertEquals(3, accepted2.get());
                Assert.assertFalse(client.isConnectionReused());

                // Peer disconnect exception vs timeout exception.
                client.disconnect();
                try {
                    client.newRequest("localhost", port2).GET().url("/drop").send(2_000).await(2_000);
                    Assert.fail("expected peer disconnect");
                } catch (HttpClientException expected) {
                    Assert.assertFalse(expected.isTimeout());
                    Assert.assertFalse(expected.isStopped());
                    Assert.assertTrue(expected.isPeerDisconnect());
                    TestUtils.assertContains(expected.getMessage(), "peer disconnect");
                }

                client.disconnect();
                try {
                    client.newRequest("localhost", port2).GET().url("/stall").send(2_000).await(80);
                    Assert.fail("expected timeout");
                } catch (HttpClientException expected) {
                    Assert.assertTrue(expected.isTimeout());
                    Assert.assertFalse(expected.isStopped());
                    Assert.assertFalse(expected.isPeerDisconnect());
                }
                // The timed-out request needs no server reply; wait for the fixture to accept it before closing the server.
                TestUtils.assertEventually(() -> Assert.assertEquals(5, accepted2.get()), 10);
            } finally {
                closeServer2Conn2.countDown();
                releaseAll.countDown();
                Net.freeAddrInfo(addrInfo1);
                Net.freeAddrInfo(addrInfo2);
                server1.close();
                server2.close();
                server1Thread.join(5_000);
                server2Thread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("host/port switch server failed", serverError.get());
            }
        }
    }

    private static void assertPlainAndDefaultSocketIsPeerClosed() throws Exception {
        final AtomicBoolean isStubClosed = new AtomicBoolean();
        final io.questdb.network.Socket stub = new io.questdb.network.Socket() {
            @Override
            public void close() {
                isStubClosed.set(true);
            }

            @Override
            public long getFd() {
                return -1;
            }

            @Override
            public boolean isClosed() {
                return isStubClosed.get();
            }

            @Override
            public boolean isMorePlaintextBuffered() {
                return false;
            }

            @Override
            public boolean isTlsSessionStarted() {
                return false;
            }

            @Override
            public void of(long fd) {
            }

            @Override
            public int recv(long bufferPtr, int bufferLen) {
                return 0;
            }

            @Override
            public int send(long bufferPtr, int bufferLen) {
                return 0;
            }

            @Override
            public int shutdown(int how) {
                return 0;
            }

            @Override
            public void startTlsSession(@Nullable CharSequence peerName) {
            }

            @Override
            public boolean supportsTls() {
                return false;
            }

            @Override
            public int tlsIO(int readinessFlags) {
                return 0;
            }

            @Override
            public boolean wantsTlsRead() {
                return false;
            }

            @Override
            public boolean wantsTlsWrite() {
                return false;
            }
        };
        Assert.assertFalse(stub.isPeerClosed());
        stub.close();
        Assert.assertTrue(stub.isPeerClosed());

        final CountDownLatch closePeer = new CountDownLatch(1);
        final CountDownLatch peerClosed = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (Socket accepted = server.accept()) {
                    Assert.assertTrue(closePeer.await(10, TimeUnit.SECONDS));
                    accepted.close();
                    peerClosed.countDown();
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    peerClosed.countDown();
                }
            }, "plain-socket-peer-closed-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            try (PlainSocket plain = new PlainSocket(NetworkFacadeImpl.INSTANCE, LOG)) {
                Assert.assertTrue(plain.isPeerClosed());
                final long fd = Net.socketTcp(true);
                Assert.assertTrue(fd >= 0);
                try {
                    Assert.assertEquals(0, Net.connectAddrInfo(fd, addrInfo));
                    Assert.assertEquals(0, Net.configureNonBlocking(fd));
                    plain.of(fd);
                } catch (Throwable th) {
                    if (plain.isClosed()) {
                        Net.close(fd);
                    }
                    throw th;
                }
                Assert.assertFalse(plain.isPeerClosed());
                closePeer.countDown();
                Assert.assertTrue(peerClosed.await(10, TimeUnit.SECONDS));
                TestUtils.assertEventually(() -> Assert.assertTrue(plain.isPeerClosed()), 10);
                plain.close();
                Assert.assertTrue(plain.isPeerClosed());
            } finally {
                closePeer.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("PlainSocket test server failed", serverError.get());
            }
        }
    }

    private static void assertResponseForcesNewConnection(
            String firstResponse,
            String expectedFirstBody,
            boolean isDrainFirstBody,
            boolean isPreResolved,
            boolean isAssertNullFirstRecv
    ) throws Exception {
        final AtomicInteger accepted = new AtomicInteger();
        final CountDownLatch releaseConn1 = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                Socket conn1 = null;
                try {
                    conn1 = server.accept();
                    accepted.incrementAndGet();
                    readRequest(conn1.getInputStream());
                    conn1.getOutputStream().write(firstResponse.getBytes(StandardCharsets.US_ASCII));
                    conn1.getOutputStream().flush();

                    try (Socket conn2 = server.accept()) {
                        accepted.incrementAndGet();
                        readRequest(conn2.getInputStream());
                        conn2.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII));
                        conn2.getOutputStream().flush();
                    }
                    releaseConn1.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                } finally {
                    if (conn1 != null) {
                        try {
                            conn1.close();
                        } catch (IOException ignored) {
                        }
                    }
                }
            }, "http-force-reconnect-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                @Override
                public boolean fixBrokenConnection() {
                    return !isPreResolved;
                }

                @Override
                public int getConnectTimeout() {
                    return 2_000;
                }
            };
            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            try (HttpClient client = HttpClientFactory.newPlainTextInstance(cfg);
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                if (isPreResolved) {
                    client.connect("localhost", port, addrInfo, 2_000, 2_000);
                }
                final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                h1.await(2_000);
                if (isDrainFirstBody) {
                    TestUtils.drainHttpResponse(h1.getResponse(), body);
                    Assert.assertEquals(expectedFirstBody, Utf8s.toString(body));
                } else if (isAssertNullFirstRecv) {
                    Assert.assertNull(h1.getResponse().recv(2_000));
                }
                Assert.assertEquals(1, accepted.get());

                body.clear();
                if (isPreResolved) {
                    client.connect("localhost", port, addrInfo, 2_000, 2_000);
                }
                final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                h2.await(2_000);
                TestUtils.drainHttpResponse(h2.getResponse(), body);
                Assert.assertEquals("ok2", Utf8s.toString(body));
                Assert.assertEquals(2, accepted.get());
                Assert.assertFalse(client.isConnectionReused());
            } finally {
                releaseConn1.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("force-reconnect server failed", serverError.get());
            }
        }
    }

    private static void closeSockets(ObjList<Socket> sockets) {
        for (int i = 0, n = sockets.size(); i < n; i++) {
            try {
                sockets.getQuick(i).close();
            } catch (IOException ignored) {
            }
        }
    }

    private static void exchange(HttpClient client, int port) {
        HttpClient.Request request = client.newRequest("localhost", port);
        request.GET().url("/ping");
        HttpClient.ResponseHeaders responseHeaders = request.send();
        responseHeaders.await();
        Response response = responseHeaders.getResponse();
        //noinspection StatementWithEmptyBody
        while (response.recv() != null) {
        }
    }

    private static String exchangeWithAddrInfo(
            HttpClient client,
            int port,
            long addrInfo,
            DirectUtf8Sink body
    ) {
        body.clear();
        client.connect("localhost", port, addrInfo, 2_000, 2_000);
        final HttpClient.ResponseHeaders headers = client.newRequest("localhost", port).GET().url("/test").send(2_000);
        headers.await(2_000);
        TestUtils.drainHttpResponse(headers.getResponse(), body);
        return Utf8s.toString(body);
    }

    private static void readRequest(InputStream in) throws Exception {
        int matched = 0;
        while (matched < 4) {
            int b = in.read();
            Assert.assertNotEquals("unexpected end of stream while reading request", -1, b);
            if ((matched % 2 == 0 && b == '\r') || (matched % 2 == 1 && b == '\n')) {
                matched++;
            } else {
                matched = b == '\r' ? 1 : 0;
            }
        }
    }

    private static void writeResponse(OutputStream out) throws Exception {
        out.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }
}
