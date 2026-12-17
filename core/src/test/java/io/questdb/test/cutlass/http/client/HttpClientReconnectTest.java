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
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.client.Response;
import io.questdb.network.EpollFacade;
import io.questdb.network.EpollFacadeImpl;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.Os;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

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
            final NetworkFacade facade = new NetworkFacadeImpl() {
                @Override
                public int connectAddrInfo(long fd, long lpAddrInfo) {
                    final int rc = super.connectAddrInfo(fd, lpAddrInfo);
                    if (stopAfterConnect.get()) {
                        isStopped.set(true);
                    }
                    return rc;
                }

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
                    client.connect("localhost", closedPort, closedAddr, 2_000, 2_000);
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
        final Response response = headers.getResponse();
        Fragment fragment;
        while ((fragment = response.recv(2_000)) != null) {
            body.putNonAscii(fragment.lo(), fragment.hi());
        }
        return Utf8s.toString(body);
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
