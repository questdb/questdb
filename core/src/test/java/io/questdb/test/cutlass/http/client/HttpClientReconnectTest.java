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

import io.questdb.ClientTlsConfiguration;
import io.questdb.DefaultHttpClientConfiguration;
import io.questdb.HttpClientConfiguration;
import io.questdb.cutlass.http.HttpCookie;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.client.Response;
import io.questdb.network.EpollAccessor;
import io.questdb.network.EpollFacade;
import io.questdb.network.EpollFacadeImpl;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TlsProxy;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;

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
    private static final Utf8String COOKIE_A = new Utf8String("a");
    private static final Utf8String COOKIE_B = new Utf8String("b");
    private static final Responder OK_RESPONDER = (request, conn) -> {
        write(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        return true;
    };
    private static final int ZERO_GC_CHECKS = 9;
    private static final int ZERO_GC_PHASES = 7;

    @Test
    public void testConnectFailureMatrix() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (HttpPeer peer = new HttpPeer(OK_RESPONDER)) {
                final int port = peer.port();
                final int refusedPort = closedPort();
                assertConnect(new NetworkFacadeImpl() {
                    @Override
                    public long socketTcp(boolean blocking) {
                        return -1;
                    }
                }, null, port, 0, "could not allocate a file descriptor [errno=", false);
                // a socket without TCP_NODELAY still works; the positive budget takes the timed connect
                assertConnect(new NetworkFacadeImpl() {
                    @Override
                    public int setTcpNoDelay(long fd, boolean noDelay) {
                        return -1;
                    }
                }, null, port, 1_000, "ok", false);
                assertConnect(new NetworkFacadeImpl() {
                    @Override
                    public long getAddrInfo(LPSZ host, int port) {
                        return -1;
                    }
                }, null, port, 0, "could not resolve host [host=localhost]", false);
                assertConnect(NetworkFacadeImpl.INSTANCE, null, refusedPort, 0, "could not connect to host [host=localhost, port=" + refusedPort + ", errno=", false);
                assertConnect(new NetworkFacadeImpl() {
                    @Override
                    public int connectAddrInfoTimeout(long fd, long pAddrInfo, int timeoutMillis) {
                        return NetworkFacade.CONNECT_TIMEOUT;
                    }
                }, null, port, 100, "could not connect to host [host=localhost, port=" + port + ", errno=", true);
                assertConnect(new NetworkFacadeImpl() {
                    @Override
                    public int configureNonBlocking(long fd) {
                        return -1;
                    }
                }, null, port, 0, "could not configure socket to be non-blocking [fd=", false);
                if (Os.isLinux()) {
                    assertConnect(NetworkFacadeImpl.INSTANCE, new EpollFacadeImpl() {
                        @Override
                        public int epollCtl(long epfd, int op, long fd, long eventPtr) {
                            return op == EpollAccessor.EPOLL_CTL_ADD ? -1 : super.epollCtl(epfd, op, fd, eventPtr);
                        }
                    }, port, 0, "internal error: epoll_ctl failure [cmd=add, errno=", false);
                    assertConnect(NetworkFacadeImpl.INSTANCE, new EpollFacadeImpl() {
                        @Override
                        public int epollCtl(long epfd, int op, long fd, long eventPtr) {
                            return op == EpollAccessor.EPOLL_CTL_MOD ? -1 : super.epollCtl(epfd, op, fd, eventPtr);
                        }
                    }, port, 0, "internal error: epoll_ctl failure [op=", false);
                    assertConnect(NetworkFacadeImpl.INSTANCE, new EpollFacadeImpl() {
                        @Override
                        public int epollWait(long epfd, long eventPtr, int eventCount, int timeout) {
                            return -1;
                        }
                    }, port, 0, "queue error [errno=", false);
                }
            }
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
    public void testHttpClientExceptionFormattingAndCompatibility() throws Exception {
        final StringSink sink = new StringSink();
        HttpClientException e = HttpClientException.instance("abc").put(1).put('x');
        Assert.assertSame(e, HttpClientException.instance("abc"));
        e.put(1).put('x');
        TestUtils.assertEquals("abc1x", e.getFlyweightMessage());
        Assert.assertEquals("abc1x", e.getMessage());
        e.toSink(sink);
        TestUtils.assertEquals("abc1x", sink);
        Assert.assertEquals(Integer.MIN_VALUE, e.getErrno());

        e.errno(5).flagAsTimeout().flagAsStopped();
        Assert.assertEquals("[5] abc1x", e.getMessage());
        sink.clear();
        e.toSink(sink);
        TestUtils.assertEquals("[5] abc1x", sink);
        Assert.assertEquals(5, e.getErrno());
        Assert.assertTrue(e.isTimeout());
        Assert.assertTrue(e.isStopped());

        e = HttpClientException.instance("next");
        Assert.assertFalse(e.isTimeout());
        Assert.assertFalse(e.isStopped());
        Assert.assertEquals(Integer.MIN_VALUE, e.getErrno());
        Assert.assertEquals("next", e.getMessage());

        final HttpClientException legacy = new HttpClientException("legacy [").put(7).put(']');
        Assert.assertNotSame(legacy, HttpClientException.instance("x"));
        Assert.assertEquals("legacy [7]", legacy.getMessage());

        // the peer reads the request and closes the connection without a response
        runAgainstPeer(
                DefaultHttpClientConfiguration.INSTANCE,
                conn -> readRequest(conn.getInputStream()),
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    HttpClient.ResponseHeaders responseHeaders = request.send();
                    try {
                        responseHeaders.await(5_000);
                        Assert.fail("await() must fail when the peer disconnects");
                    } catch (HttpClientException ex) {
                        final String message = ex.getMessage();
                        Assert.assertTrue(message, Pattern.compile("peer disconnect \\[errno=-?\\d+]").matcher(message).find());
                        Assert.assertFalse(ex.isTimeout());
                    }
                }
        );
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

    @Test(timeout = 60_000)
    public void testNoBodyChunkedReuseTlsAndFailedAwaitState() throws Exception {
        final String bigChunk = "x".repeat(128);
        final Responder responder = (request, conn) -> {
            final int pathLo = request.indexOf(' ') + 1;
            final String path = request.substring(pathLo, request.indexOf(' ', pathLo));
            switch (path) {
                case "/200-fixed" -> write(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
                case "/200-chunked" ->
                        write(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n");
                case "/200-chunked-big" ->
                        write(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nfirst\r\n80\r\n" + bigChunk + "\r\n0\r\n\r\n");
                case "/204-chunked" -> write(conn, "HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n");
                case "/204-chunked-trail" ->
                        write(conn, "HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n");
                case "/304-chunked" -> write(conn, "HTTP/1.1 304 Not Modified\r\nTransfer-Encoding: chunked\r\n\r\n");
                case "/neg-cl" -> write(conn, "HTTP/1.1 200 OK\r\nContent-Length: -5\r\n\r\n");
                case "/over-cap" -> write(conn, "HTTP/1.1 200 OK\r\nContent-Length: 5000\r\n\r\n");
                case "/no-framing" -> write(conn, "HTTP/1.1 200 OK\r\n\r\n");
                case "/bad-ct-chunked" ->
                        write(conn, "HTTP/1.1 200 OK\r\nContent-Type: text/html; bad\r\nTransfer-Encoding: chunked\r\n\r\n");
                default -> throw new IllegalArgumentException(path);
            }
            return true;
        };
        final HttpClientConfiguration boundedConfig = new DefaultHttpClientConfiguration() {
            @Override
            public long getMaxResponseBodySize() {
                return 1024;
            }

            @Override
            public int getTimeout() {
                return 1_000;
            }

            @Override
            public boolean isBoundedResponseFramingRequired() {
                return true;
            }
        };

        TestUtils.assertMemoryLeak(() -> {
            try (HttpPeer peer = new HttpPeer(responder)) {
                final int port = peer.port();

                // Reused plaintext keep-alive: 200 chunked -> 204 chunked -> 304 chunked -> 200 fixed -> 204 chunked + trailing terminator
                try (HttpClient client = HttpClientFactory.newPlainTextInstance(boundedConfig)) {
                    assertPathExchange(client, port, "/200-chunked", true, "hello");
                    assertPathExchange(client, port, "/204-chunked", false, "");
                    assertPathExchange(client, port, "/304-chunked", false, "");
                    assertPathExchange(client, port, "/200-fixed", false, "ok");
                    Assert.assertEquals(1, peer.connections.get());
                    assertPathExchange(client, port, "/204-chunked-trail", false, "");

                    // Reused plaintext client after an undrained chunked 200 response whose body outlives the 204 head
                    final HttpClient.Request undrainedReq = client.newRequest("localhost", port);
                    undrainedReq.GET().url("/200-chunked-big");
                    final HttpClient.ResponseHeaders undrainedHeaders = undrainedReq.send(5_000);
                    undrainedHeaders.await(5_000);
                    Assert.assertTrue(undrainedHeaders.isChunked());
                    final Fragment first = undrainedHeaders.getResponse().recv(5_000);
                    Assert.assertNotNull(first);
                    final StringSink firstSink = new StringSink();
                    for (long p = first.lo(); p < first.hi(); p++) {
                        firstSink.put((char) Unsafe.getByte(p));
                    }
                    TestUtils.assertEquals("first", firstSink);
                    client.disconnect();
                    assertPathExchange(client, port, "/204-chunked", false, "");

                    // Calling await() a second time after a valid 200 preserves the buffered body
                    final HttpClient.Request doubleAwaitReq = client.newRequest("localhost", port);
                    doubleAwaitReq.GET().url("/200-fixed");
                    final HttpClient.ResponseHeaders doubleAwaitHeaders = doubleAwaitReq.send(5_000);
                    doubleAwaitHeaders.await(5_000);
                    doubleAwaitHeaders.await(5_000);
                    Assert.assertFalse(doubleAwaitHeaders.isChunked());
                    TestUtils.assertEquals("ok", receiveBody(doubleAwaitHeaders.getResponse()));

                    // Invalid-state guards: pre-await, failed beginResponse, failed parseKnownHeaders, double-await, and post-close
                    final HttpClient.Request preReq = client.newRequest("localhost", port);
                    preReq.GET().url("/200-fixed");
                    final HttpClient.ResponseHeaders preHeaders = preReq.send(5_000);
                    assertResponseUnavailable(preHeaders, "http response headers not yet received");
                    preHeaders.await(5_000);
                    Assert.assertFalse(preHeaders.isChunked());
                    TestUtils.assertEquals("ok", receiveBody(preHeaders.getResponse()));
                    preHeaders.close();
                    assertResponseUnavailable(preHeaders, "http response headers not yet received");

                    final String[][] badCases = {
                            {"/neg-cl", "negative Content-Length [contentLength=-5]"},
                            {"/over-cap", "response body exceeds the limit [contentLength=5000, maxResponseBodySize=1024]"},
                            {"/no-framing", "response missing Content-Length and Transfer-Encoding: chunked"},
                    };
                    for (String[] badCase : badCases) {
                        final String badPath = badCase[0];
                        assertPathExchange(client, port, "/200-fixed", false, "ok");
                        final HttpClient.Request badReq = client.newRequest("localhost", port);
                        badReq.GET().url(badPath);
                        final HttpClient.ResponseHeaders badHeaders = badReq.send(5_000);
                        try {
                            badHeaders.await(1_000);
                            Assert.fail("await() must fail for " + badPath);
                        } catch (HttpClientException expected) {
                            TestUtils.assertContains(expected.getMessage(), badCase[1]);
                        }
                        assertResponseUnavailable(badHeaders, "http response not available");
                        client.disconnect();
                        assertPathExchange(client, port, "/200-fixed", false, "ok");
                    }

                    // parseKnownHeaders() throws HttpException after setting incomplete=false;
                    // a second await() must also fail instead of resurrecting chunkedResponse
                    assertPathExchange(client, port, "/200-fixed", false, "ok");
                    final HttpClient.Request badCtReq = client.newRequest("localhost", port);
                    badCtReq.GET().url("/bad-ct-chunked");
                    final HttpClient.ResponseHeaders badCtHeaders = badCtReq.send(5_000);
                    try {
                        badCtHeaders.await(1_000);
                        Assert.fail("await() must fail on malformed Content-Type");
                    } catch (HttpException expected) {
                        TestUtils.assertContains(expected.getMessage(), "Malformed Content-Type header");
                    }
                    assertResponseUnavailable(badCtHeaders, "http response not available");
                    try {
                        badCtHeaders.await(1_000);
                        Assert.fail("second await() must not resurrect a rejected response");
                    } catch (HttpClientException e) {
                        TestUtils.assertContains(e.getMessage(), "http response not available");
                    }
                    assertResponseUnavailable(badCtHeaders, "http response not available");
                    client.disconnect();
                    assertPathExchange(client, port, "/200-fixed", false, "ok");
                }
            }

            // Fresh and reused TLS (JavaTlsClientSocket): 204 chunked -> 200 chunked -> 304 chunked -> 200 fixed
            try (HttpPeer tlsPeer = new HttpPeer(responder)) {
                final TlsProxy proxy = new TlsProxy("127.0.0.1", tlsPeer.port(), "/keystore/server.keystore", "questdb".toCharArray());
                final int tlsPort = proxy.start();
                try (HttpClient client = HttpClientFactory.newTlsInstance(boundedConfig, ClientTlsConfiguration.INSECURE_NO_VALIDATION)) {
                    // Assert isChunked() before receiveBody() so a pre-fix mismatch fails cleanly before touching address 0
                    assertPathExchange(client, tlsPort, "/204-chunked", false, "");
                    assertPathExchange(client, tlsPort, "/200-chunked", true, "hello");
                    assertPathExchange(client, tlsPort, "/304-chunked", false, "");
                    assertPathExchange(client, tlsPort, "/200-fixed", false, "ok");
                    Assert.assertEquals(1, tlsPeer.connections.get());
                    client.disconnect();
                } finally {
                    proxy.stop();
                }
            }
        });
    }

    @Test
    public void testPublicConnectReuseSwitchAndDisconnect() throws Exception {
        final String body = "z".repeat(100);
        final Responder longBody = (request, conn) -> {
            write(conn, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + body);
            return true;
        };
        // no liveness probe before reuse, and a 64-byte response buffer, so the body needs more reads than the head
        final HttpClientConfiguration configuration = new DefaultHttpClientConfiguration() {
            @Override
            public boolean fixBrokenConnection() {
                return false;
            }

            @Override
            public int getResponseBufferSize() {
                return 64;
            }
        };
        TestUtils.assertMemoryLeak(() -> {
            try (
                    HttpPeer peer1 = new HttpPeer(longBody);
                    HttpPeer peer2 = new HttpPeer(longBody);
                    HttpClient client = HttpClientFactory.newPlainTextInstance(configuration)
            ) {
                final int port1 = peer1.port();
                final int port2 = peer2.port();
                // negative timeouts wait without a deadline; host names compare without case
                client.connect("localhost", port1, 5_000, 5_000);
                TestUtils.assertEquals(body, exchangeUnbounded(client, "localhost", port1));
                TestUtils.assertEquals(body, exchangeUnbounded(client, "LOCALHOST", port1));
                TestUtils.assertEquals(body, exchangeUnbounded(client, "localhost", port1));
                Assert.assertEquals(1, peer1.connections.get());
                TestUtils.assertEquals(
                        "GET /ping HTTP/1.1\r\nHost: localhost:" + port1 + "\r\n\r\n"
                                + "GET /ping HTTP/1.1\r\nHost: LOCALHOST:" + port1 + "\r\n\r\n"
                                + "GET /ping HTTP/1.1\r\nHost: localhost:" + port1 + "\r\n\r\n",
                        peer1.requests
                );

                // another port replaces the connection
                client.connect("localhost", port2, 5_000, 5_000);
                TestUtils.assertEquals(body, exchangeUnbounded(client, "localhost", port2));
                Assert.assertEquals(1, peer2.connections.get());
                TestUtils.assertEquals(body, exchangeUnbounded(client, "localhost", port1));
                Assert.assertEquals(2, peer1.connections.get());

                // after disconnect() the next request opens a new connection
                client.disconnect();
                TestUtils.assertEquals(body, exchangeUnbounded(client, "localhost", port1));
                Assert.assertEquals(3, peer1.connections.get());

                final HttpClient.Request request = client.newRequest("localhost", port1);
                request.GET().url("/ping");
                final HttpClient.ResponseHeaders responseHeaders = request.send(-1);
                try {
                    responseHeaders.isChunked();
                    Assert.fail("the framing is unknown before the head arrives");
                } catch (HttpClientException e) {
                    TestUtils.assertContains(e.getMessage(), "http response headers not yet received");
                }
                responseHeaders.await(-1);
                TestUtils.assertEquals(body, receiveBody(responseHeaders.getResponse()));
                Assert.assertEquals(3, peer1.connections.get());
            }

            try (HttpClient client = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration() {
                @Override
                public int getMaximumRequestBufferSize() {
                    return 256;
                }
            })) {
                final HttpClient.Request request = client.newRequest("localhost", 1);
                request.POST().url("/ping").withContent();
                try {
                    request.putAscii("z".repeat(1_000));
                    Assert.fail("the request outgrows the buffer limit");
                } catch (HttpClientException e) {
                    TestUtils.assertContains(e.getMessage(), "transaction is too large");
                }
            }
        });
    }

    @Test
    public void testResponseFramingAndBodyCapMatrix() throws Exception {
        final StringSink body512 = new StringSink();
        for (int i = 0; i < 512; i++) {
            body512.put((char) ('a' + i % 26));
        }
        // a fixed body larger than the 128-byte request buffer but within the limit
        assertExchange(1024, false, "HTTP/1.1 200 OK\r\nContent-Length: 512\r\n\r\n" + body512, "200 " + body512);
        assertExchange(4, false, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nabcde",
                "error: response body exceeds the limit [contentLength=5, maxResponseBodySize=4]");
        assertExchange(Long.MAX_VALUE, false, "HTTP/1.1 200 OK\r\nContent-Length: -5\r\n\r\n",
                "error: negative Content-Length [contentLength=-5]");
        assertExchange(4, false, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n0\r\n\r\n", "200 abcd");
        assertExchange(4, false, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabcde\r\n0\r\n\r\n",
                "error: response body exceeds the limit [maxResponseBodySize=4]");
        // a body that ends only when the server closes the connection
        assertExchange(Long.MAX_VALUE, true, "HTTP/1.1 200 OK\r\n\r\nabc",
                "error: response missing Content-Length and Transfer-Encoding: chunked");
        assertExchange(Long.MAX_VALUE, false, "HTTP/1.1 200 OK\r\n\r\nabc", "200 ");
        assertExchange(Long.MAX_VALUE, true, "HTTP/1.1 204 No Content\r\n\r\n", "204 ");
        assertExchange(Long.MAX_VALUE, true, "HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n", "204 ");
        assertExchange(Long.MAX_VALUE, true, "HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", "204 ");
        // RFC 9112 6.3: a 304 may announce a length or transfer encoding it never sends
        assertExchange(Long.MAX_VALUE, true, "HTTP/1.1 304 Not Modified\r\nContent-Length: 10\r\n\r\n", "304 ");
        assertExchange(Long.MAX_VALUE, true, "HTTP/1.1 304 Not Modified\r\nTransfer-Encoding: chunked\r\n\r\n", "304 ");
        assertExchange(4, true, "HTTP/1.1 304 Not Modified\r\nTransfer-Encoding: chunked\r\nContent-Length: 10\r\n\r\n0\r\n\r\n", "304 ");
        // a status line without a status code skips the no-body status check
        assertExchange(Long.MAX_VALUE, false, "HTTP/1.1 200\r\nContent-Length: 2\r\n\r\nok", "null ok");

        // negative maxResponseBodySize (the default): fixed-length is capped at max(requestBufSize, responseBufSize),
        // while chunked stays unbounded for streaming callers
        final String body64 = "a".repeat(64);
        final String body100 = "c".repeat(100);
        final String body128 = "d".repeat(128);
        assertDefaultCapExchange(64, 64, "HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\n" + body64, "200 " + body64);
        assertDefaultCapExchange(64, 64, "HTTP/1.1 200 OK\r\nContent-Length: 65\r\n\r\n",
                "error: response body exceeds the limit [contentLength=65, maxResponseBodySize=64]");
        assertDefaultCapExchange(64, 64, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n64\r\n" + body100 + "\r\n0\r\n\r\n",
                "200 " + body100);
        assertDefaultCapExchange(64, 128, "HTTP/1.1 200 OK\r\nContent-Length: 128\r\n\r\n" + body128, "200 " + body128);
        assertDefaultCapExchange(64, 128, "HTTP/1.1 200 OK\r\nContent-Length: 129\r\n\r\n",
                "error: response body exceeds the limit [contentLength=129, maxResponseBodySize=128]");
        assertDefaultCapExchange(128, 64, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + body100, "200 " + body100);
        assertDefaultCapExchange(128, 64, "HTTP/1.1 200 OK\r\nContent-Length: 129\r\n\r\n",
                "error: response body exceeds the limit [contentLength=129, maxResponseBodySize=128]");

        // more distinct cookies than the cookie map holds before it grows
        final StringSink cookieResponse = new StringSink();
        cookieResponse.put("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n");
        for (int i = 0; i < 17; i++) {
            cookieResponse.put("Set-Cookie: c").put(i).put("=v").put(i).put("\r\n");
        }
        cookieResponse.put("\r\nok");
        final byte[] cookieWire = cookieResponse.toString().getBytes(StandardCharsets.US_ASCII);
        runAgainstPeer(
                DefaultHttpClientConfiguration.INSTANCE,
                conn -> respondAndAwaitClose(conn, cookieWire),
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    HttpClient.ResponseHeaders responseHeaders = request.send();
                    responseHeaders.await(5_000);
                    Assert.assertEquals(17, responseHeaders.getCookieList().size());
                    for (int i = 0; i < 17; i++) {
                        final HttpCookie cookie = responseHeaders.getCookie(new Utf8String("c" + i));
                        Assert.assertNotNull("c" + i, cookie);
                        TestUtils.assertEquals("v" + i, cookie.value);
                    }
                    TestUtils.assertEquals("ok", receiveBody(responseHeaders.getResponse()));
                }
        );
    }

    @Test(timeout = 20_000)
    public void testStopCheckAbortsPolledWaitQuickly() throws Exception {
        final CountDownLatch requestRead = new CountDownLatch(1);
        final HttpClientConfiguration configuration = new DefaultHttpClientConfiguration() {
            @Override
            public BooleanSupplier getStopCheck() {
                // flips once the peer holds the request, so the client is already waiting for the response
                return () -> requestRead.getCount() == 0;
            }

            @Override
            public int getStopCheckIntervalMillis() {
                return 20;
            }
        };
        runAgainstPeer(
                configuration,
                conn -> {
                    readRequest(conn.getInputStream());
                    requestRead.countDown();
                    awaitClose(conn);
                },
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    HttpClient.ResponseHeaders responseHeaders = request.send();
                    final long startNanos = System.nanoTime();
                    try {
                        // no deadline: only the stop check ends the wait
                        responseHeaders.await(-1);
                        Assert.fail("await() must stop");
                    } catch (HttpClientException e) {
                        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                        Assert.assertTrue(e.isStopped());
                        Assert.assertFalse(e.isTimeout());
                        Assert.assertTrue("await(-1) took " + elapsedMillis + " ms to stop", elapsedMillis < 2_000);
                    }
                    // already stopped: connect() refuses before touching the network
                    try {
                        client.connect("localhost", port + 1, 1_000, 1_000);
                        Assert.fail("connect() must refuse once stopped");
                    } catch (HttpClientException e) {
                        Assert.assertTrue(e.isStopped());
                    }
                }
        );
    }

    @Test(timeout = 60_000)
    public void testTlsRoundTripAndHandshakeFailures() throws Exception {
        // the socket takes at most 50 bytes per call, so encrypted bytes stay queued between writes
        final HttpClientConfiguration trickle = new DefaultHttpClientConfiguration() {
            @Override
            public NetworkFacade getNetworkFacade() {
                return new NetworkFacadeImpl() {
                    @Override
                    public int sendRaw(long fd, long buffer, int bufferLen) {
                        return super.sendRaw(fd, buffer, Math.min(bufferLen, 50));
                    }
                };
            }
        };
        TestUtils.assertMemoryLeak(() -> {
            try (HttpPeer peer = new HttpPeer(OK_RESPONDER)) {
                final TlsProxy proxy = new TlsProxy("127.0.0.1", peer.port(), "/keystore/server.keystore", "questdb".toCharArray());
                final int tlsPort = proxy.start();
                try (HttpClient client = HttpClientFactory.newTlsInstance(trickle, ClientTlsConfiguration.INSECURE_NO_VALIDATION)) {
                    client.connect("localhost", tlsPort, 5_000, 5_000);
                    for (int i = 0; i < 2; i++) {
                        final HttpClient.Request request = client.newRequest("localhost", tlsPort);
                        request.POST().url("/ping").withContent().putAscii("p".repeat(2_000));
                        final HttpClient.ResponseHeaders responseHeaders = request.send(5_000);
                        responseHeaders.await(5_000);
                        TestUtils.assertEquals("ok", receiveBody(responseHeaders.getResponse()));
                    }
                    Assert.assertEquals(1, peer.connections.get());
                    client.disconnect();
                } finally {
                    proxy.stop();
                }
            }
        });

        final Supplier<HttpClient> tlsClient = () -> HttpClientFactory.newTlsInstance(DefaultHttpClientConfiguration.INSTANCE, ClientTlsConfiguration.INSECURE_NO_VALIDATION);
        // a peer that drops the connection mid-handshake
        runAgainstPeer(
                tlsClient,
                conn -> conn.getInputStream().read(),
                (client, port) -> {
                    try {
                        client.connect("localhost", port, 5_000, 5_000);
                        Assert.fail("the handshake must fail");
                    } catch (HttpClientException e) {
                        TestUtils.assertContains(e.getMessage(), "could not start TLS session [fd=");
                        Assert.assertFalse(e.isTimeout());
                    }
                }
        );
        // a peer that never answers runs the handshake into its budget
        runAgainstPeer(
                tlsClient,
                HttpClientReconnectTest::awaitClose,
                (client, port) -> assertTimesOutWithin(() -> client.connect("localhost", port, 5_000, 200))
        );
    }

    @Test(timeout = 20_000)
    public void testWholeCallTimeoutsAndNoSendDoubleSubtraction() throws Exception {
        // response head: at 40 ms per byte it takes about 4 s, far beyond the 250 ms budget
        final byte[] dribbledHead = ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nX-Pad: " + "x".repeat(60) + "\r\n\r\nok")
                .getBytes(StandardCharsets.US_ASCII);
        runAgainstPeer(
                DefaultHttpClientConfiguration.INSTANCE,
                conn -> {
                    readRequest(conn.getInputStream());
                    OutputStream out = conn.getOutputStream();
                    try {
                        for (byte b : dribbledHead) {
                            out.write(b);
                            out.flush();
                            Os.sleep(40);
                        }
                    } catch (IOException ignore) {
                        // the client gave up on the response head and closed the connection
                    }
                },
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    HttpClient.ResponseHeaders responseHeaders = request.send();
                    assertTimesOutWithin(() -> responseHeaders.await(250));
                }
        );

        // request: the facade sends one byte per 35 ms, so the 200-byte body needs about 7 s against 300 ms
        final HttpClientConfiguration slowSend = new DefaultHttpClientConfiguration() {
            @Override
            public NetworkFacade getNetworkFacade() {
                return new NetworkFacadeImpl() {
                    @Override
                    public int sendRaw(long fd, long buffer, int bufferLen) {
                        Os.sleep(35);
                        return super.sendRaw(fd, buffer, Math.min(bufferLen, 1));
                    }
                };
            }
        };
        runAgainstPeer(
                slowSend,
                HttpClientReconnectTest::awaitClose,
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.POST().url("/ping").withContent().putAscii("y".repeat(200));
                    assertTimesOutWithin(() -> request.send(300));
                }
        );

        // header and body share one budget: at 4 bytes per 35 ms the ~66-byte header takes ~600 ms and the
        // 80-byte body ~700 ms, each within 1 s, but together they overrun it
        final HttpClientConfiguration slowSendBy4 = new DefaultHttpClientConfiguration() {
            @Override
            public NetworkFacade getNetworkFacade() {
                return new NetworkFacadeImpl() {
                    @Override
                    public int sendRaw(long fd, long buffer, int bufferLen) {
                        Os.sleep(35);
                        return super.sendRaw(fd, buffer, Math.min(bufferLen, 4));
                    }
                };
            }
        };
        runAgainstPeer(
                slowSendBy4,
                HttpClientReconnectTest::awaitClose,
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.POST().url("/ping").withContent().putAscii("y".repeat(80));
                    assertTimesOutWithin(() -> request.send(1_000));
                }
        );

        // a socket that reports writable but accepts nothing times out at once
        runAgainstPeer(
                new DefaultHttpClientConfiguration() {
                    @Override
                    public NetworkFacade getNetworkFacade() {
                        return new NetworkFacadeImpl() {
                            @Override
                            public int sendRaw(long fd, long buffer, int bufferLen) {
                                return 0;
                            }
                        };
                    }
                },
                HttpClientReconnectTest::awaitClose,
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    assertTimesOutWithin(() -> request.send(5_000));
                }
        );

        // a 64-byte response buffer receives a 256-byte head over several reads
        final String headPrefix = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nX-Pad: ";
        final String head = headPrefix + "x".repeat(256 - headPrefix.length() - 4) + "\r\n\r\n";
        Assert.assertEquals(256, head.length());
        final byte[] wire = (head + "ok").getBytes(StandardCharsets.US_ASCII);
        runAgainstPeer(
                new DefaultHttpClientConfiguration() {
                    @Override
                    public int getResponseBufferSize() {
                        return 64;
                    }
                },
                conn -> respondAndAwaitClose(conn, wire),
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    HttpClient.ResponseHeaders responseHeaders = request.send();
                    responseHeaders.await(5_000);
                    TestUtils.assertEquals("200", responseHeaders.getStatusCode());
                    TestUtils.assertEquals("ok", receiveBody(responseHeaders.getResponse()));
                }
        );
    }

    @Test(timeout = 120_000)
    public void testZeroGcHappyAndFailurePaths() throws Exception {
        final AtomicBoolean isStopRequested = new AtomicBoolean();
        final BooleanSupplier stopCheck = isStopRequested::get;
        final HttpClientConfiguration configuration = new DefaultHttpClientConfiguration() {
            @Override
            public long getMaxResponseBodySize() {
                return 1024;
            }

            @Override
            public BooleanSupplier getStopCheck() {
                return stopCheck;
            }

            @Override
            public int getStopCheckIntervalMillis() {
                return 10;
            }

            @Override
            public boolean isBoundedResponseFramingRequired() {
                return true;
            }
        };
        TestUtils.assertMemoryLeak(() -> {
            final int refusedPort = closedPort();
            final long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try (
                    HttpPeer peer = new HttpPeer(HttpClientReconnectTest::respondByPath);
                    HttpClient client = HttpClientFactory.newPlainTextInstance(configuration);
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()
            ) {
                for (int i = 0; i < 16; i++) {
                    Unsafe.putByte(payload + i, (byte) ('A' + i));
                }
                final com.sun.management.ThreadMXBean bean = scope.getBean();
                final int port = peer.port();
                final int cycles = 6;
                // bytes allocated per phase of each cycle: happy path, then each failure path
                final long[][] phaseBytes = new long[cycles][ZERO_GC_PHASES];
                final int[] passedChecks = new int[cycles];
                for (int cycle = 0; cycle < cycles; cycle++) {
                    passedChecks[cycle] = runZeroGcCycle(client, port, refusedPort, isStopRequested, payload, bean, phaseBytes[cycle]);
                }
                for (int cycle = 0; cycle < cycles; cycle++) {
                    Assert.assertEquals("passed checks in cycle " + cycle, ZERO_GC_CHECKS, passedChecks[cycle]);
                }
                // The first cycle warms pools and flyweights up. JIT deoptimization can attribute stray bytes to
                // this thread in any one cycle, so each phase must reach 0 in at least one later cycle, as
                // LowerCaseUtf8SequenceObjHashMapTest does; an allocation on the path shows in every cycle.
                final long[] minPhaseBytes = new long[ZERO_GC_PHASES];
                Arrays.fill(minPhaseBytes, Long.MAX_VALUE);
                for (int cycle = 1; cycle < cycles; cycle++) {
                    for (int phase = 0; phase < ZERO_GC_PHASES; phase++) {
                        minPhaseBytes[phase] = Math.min(minPhaseBytes[phase], phaseBytes[cycle][phase]);
                    }
                }
                Assert.assertArrayEquals("allocated bytes per cycle and phase: " + Arrays.deepToString(phaseBytes),
                        new long[ZERO_GC_PHASES], minPhaseBytes);
            } finally {
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertConnect(
            NetworkFacade nf,
            EpollFacade epollFacade,
            int port,
            int connectTimeout,
            String expectedPrefix,
            boolean isTimeoutExpected
    ) {
        final HttpClientConfiguration configuration = new DefaultHttpClientConfiguration() {
            @Override
            public EpollFacade getEpollFacade() {
                return epollFacade != null ? epollFacade : EpollFacadeImpl.INSTANCE;
            }

            @Override
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };
        try (HttpClient client = HttpClientFactory.newPlainTextInstance(configuration)) {
            String actual;
            boolean isTimeout = false;
            try {
                client.connect("localhost", port, connectTimeout, 5_000);
                final HttpClient.Request request = client.newRequest("localhost", port);
                request.GET().url("/ping");
                final HttpClient.ResponseHeaders responseHeaders = request.send(5_000);
                responseHeaders.await(5_000);
                actual = receiveBody(responseHeaders.getResponse());
            } catch (HttpClientException e) {
                actual = e.getMessage();
                isTimeout = e.isTimeout();
            }
            Assert.assertTrue(expectedPrefix + " <- " + actual, actual.startsWith(expectedPrefix));
            Assert.assertEquals(actual, isTimeoutExpected, isTimeout);
        }
    }

    private static void assertDefaultCapExchange(int requestBufferSize, int responseBufferSize, String response, String expected) throws Exception {
        final HttpClientConfiguration configuration = new DefaultHttpClientConfiguration() {
            @Override
            public int getInitialRequestBufferSize() {
                return requestBufferSize;
            }

            @Override
            public int getResponseBufferSize() {
                return responseBufferSize;
            }
        };
        assertExchange(configuration, response, expected);
    }

    private static void assertExchange(long maxResponseBodySize, boolean isBoundedFramingRequired, String response, String expected) throws Exception {
        final HttpClientConfiguration configuration = new DefaultHttpClientConfiguration() {
            @Override
            public int getInitialRequestBufferSize() {
                return 128;
            }

            @Override
            public long getMaxResponseBodySize() {
                return maxResponseBodySize;
            }

            @Override
            public int getTimeout() {
                return 1_000;
            }

            @Override
            public boolean isBoundedResponseFramingRequired() {
                return isBoundedFramingRequired;
            }
        };
        assertExchange(configuration, response, expected);
    }

    private static void assertExchange(HttpClientConfiguration configuration, String response, String expected) throws Exception {
        final byte[] wire = response.getBytes(StandardCharsets.US_ASCII);
        runAgainstPeer(
                configuration,
                conn -> respondAndAwaitClose(conn, wire),
                (client, port) -> {
                    HttpClient.Request request = client.newRequest("localhost", port);
                    request.GET().url("/ping");
                    String actual;
                    try {
                        HttpClient.ResponseHeaders responseHeaders = request.send();
                        responseHeaders.await(5_000);
                        final Utf8Sequence statusCode = responseHeaders.getStatusCode();
                        actual = (statusCode == null ? "null" : statusCode.asAsciiCharSequence()) + " " + receiveBody(responseHeaders.getResponse());
                    } catch (HttpClientException e) {
                        actual = "error: " + e.getMessage();
                    }
                    TestUtils.assertEquals(response, expected, actual);
                }
        );
    }

    private static void assertPathExchange(
            HttpClient client,
            int port,
            String path,
            boolean isChunkedExpected,
            String expectedBody
    ) {
        final HttpClient.Request request = client.newRequest("localhost", port);
        request.GET().url(path);
        final HttpClient.ResponseHeaders responseHeaders = request.send(5_000);
        responseHeaders.await(5_000);
        Assert.assertEquals(path, isChunkedExpected, responseHeaders.isChunked());
        TestUtils.assertEquals(path, expectedBody, receiveBody(responseHeaders.getResponse()));
    }

    private static void assertResponseUnavailable(HttpClient.ResponseHeaders headers, String expectedMessage) {
        try {
            headers.getResponse();
            Assert.fail("getResponse() must fail");
        } catch (HttpClientException e) {
            TestUtils.assertContains(e.getMessage(), expectedMessage);
        }
        try {
            headers.isChunked();
            Assert.fail("isChunked() must fail");
        } catch (HttpClientException e) {
            TestUtils.assertContains(e.getMessage(), expectedMessage);
        }
    }

    private static void assertTimesOutWithin(Runnable call) {
        final long startNanos = System.nanoTime();
        try {
            call.run();
            Assert.fail("the call must time out");
        } catch (HttpClientException e) {
            final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            TestUtils.assertContains(e.getMessage(), "timed out");
            Assert.assertTrue(e.isTimeout());
            Assert.assertTrue("the call took " + elapsedMillis + " ms", elapsedMillis < 2_000);
        }
    }

    // keeps the connection open until the client closes it, so the client works at its own pace
    private static void awaitClose(Socket conn) throws IOException {
        InputStream in = conn.getInputStream();
        //noinspection StatementWithEmptyBody
        while (in.read() != -1) {
        }
    }

    private static int closedPort() throws IOException {
        try (ServerSocket server = new ServerSocket(0)) {
            return server.getLocalPort();
        }
    }

    private static long drainBody(Response response, int timeout) {
        long size = 0;
        Fragment fragment;
        while ((fragment = response.recv(timeout)) != null) {
            size += fragment.hi() - fragment.lo();
        }
        return size;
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

    private static String exchangeUnbounded(HttpClient client, String host, int port) {
        final HttpClient.Request request = client.newRequest(host, port);
        request.GET().url("/ping");
        final HttpClient.ResponseHeaders responseHeaders = request.send(-1);
        responseHeaders.await(-1);
        final StringSink body = new StringSink();
        final Response response = responseHeaders.getResponse();
        Fragment fragment;
        while ((fragment = response.recv(-1)) != null) {
            for (long p = fragment.lo(); p < fragment.hi(); p++) {
                body.put((char) Unsafe.getByte(p));
            }
        }
        return body.toString();
    }

    // returns 1 when the exchange fails with the expected message and flags, 0 otherwise; allocation-free
    private static int failingExchange(
            HttpClient client,
            int port,
            String path,
            int awaitTimeout,
            AtomicBoolean stopAfterSend,
            String expectedMessage,
            boolean isTimeoutExpected,
            boolean isStoppedExpected
    ) {
        try {
            final HttpClient.Request request = client.newRequest("localhost", port);
            request.GET().url(path);
            final HttpClient.ResponseHeaders responseHeaders = request.send(5_000);
            if (stopAfterSend != null) {
                stopAfterSend.set(true);
            }
            responseHeaders.await(awaitTimeout);
            return 0;
        } catch (HttpClientException e) {
            return Chars.contains(e.getFlyweightMessage(), expectedMessage)
                    && e.isTimeout() == isTimeoutExpected
                    && e.isStopped() == isStoppedExpected ? 1 : 0;
        } finally {
            if (stopAfterSend != null) {
                stopAfterSend.set(false);
            }
            client.disconnect();
        }
    }

    // reads one request head and its Content-Length body; null at the end of the stream
    private static String readFullRequest(InputStream in) throws IOException {
        final StringBuilder request = new StringBuilder();
        while (request.length() < 4 || request.lastIndexOf("\r\n\r\n") != request.length() - 4) {
            final int b = in.read();
            if (b == -1) {
                return null;
            }
            request.append((char) b);
        }
        int contentLength = 0;
        for (String line : request.toString().split("\r\n")) {
            if (line.regionMatches(true, 0, "Content-Length:", 0, 15)) {
                contentLength = Integer.parseInt(line.substring(15).trim());
            }
        }
        for (int i = 0; i < contentLength; i++) {
            final int b = in.read();
            if (b == -1) {
                return null;
            }
            request.append((char) b);
        }
        return request.toString();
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

    private static String receiveBody(Response response) {
        final StringSink body = new StringSink();
        Fragment fragment;
        while ((fragment = response.recv()) != null) {
            for (long p = fragment.lo(); p < fragment.hi(); p++) {
                body.put((char) Unsafe.getByte(p));
            }
        }
        return body.toString();
    }

    private static long recordPhase(com.sun.management.ThreadMXBean bean, long[] phaseBytes, int phase, long allocatedBefore) {
        final long allocated = bean.getCurrentThreadAllocatedBytes();
        phaseBytes[phase] = allocated - allocatedBefore;
        return allocated;
    }

    private static void respondAndAwaitClose(Socket conn, byte[] wire) throws Exception {
        readRequest(conn.getInputStream());
        OutputStream out = conn.getOutputStream();
        out.write(wire);
        out.flush();
        awaitClose(conn);
    }

    private static boolean respondByPath(String request, Socket conn) throws IOException {
        final int pathLo = request.indexOf(' ') + 1;
        final String path = request.substring(pathLo, request.indexOf(' ', pathLo));
        switch (path) {
            case "/ok" ->
                    write(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nSet-Cookie: a=1; Path=/\r\nSet-Cookie: b=2; Path=/\r\nRetry-After: 5\r\n\r\nok");
            case "/chunked" -> write(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n");
            case "/close" -> {
                return false;
            }
            case "/hold" -> {
                awaitClose(conn);
                return false;
            }
            case "/big" -> {
                write(conn, "HTTP/1.1 200 OK\r\nContent-Length: 5000\r\n\r\n");
                awaitClose(conn);
                return false;
            }
            case "/nolen" -> {
                write(conn, "HTTP/1.1 200 OK\r\n\r\n");
                awaitClose(conn);
                return false;
            }
            default -> throw new IllegalArgumentException(path);
        }
        return true;
    }

    private static void runAgainstPeer(
            HttpClientConfiguration configuration,
            PeerScript peerScript,
            ClientScript clientScript
    ) throws Exception {
        runAgainstPeer(() -> HttpClientFactory.newPlainTextInstance(configuration), peerScript, clientScript);
    }

    private static void runAgainstPeer(
            Supplier<HttpClient> clientFactory,
            PeerScript peerScript,
            ClientScript clientScript
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket server = new ServerSocket(0)) {
                final AtomicReference<Throwable> peerFailure = new AtomicReference<>();
                Thread peerThread = new Thread(() -> {
                    try (Socket conn = server.accept()) {
                        peerScript.run(conn);
                    } catch (Throwable t) {
                        peerFailure.set(t);
                    }
                }, "http-client-peer");
                peerThread.setDaemon(true);
                peerThread.start();

                try (HttpClient client = clientFactory.get()) {
                    clientScript.run(client, server.getLocalPort());
                }

                peerThread.join(10_000);
                if (peerFailure.get() != null) {
                    throw new AssertionError("peer fixture failed", peerFailure.get());
                }
                Assert.assertFalse("peer fixture thread did not terminate", peerThread.isAlive());
            }
        });
    }

    private static int runZeroGcCycle(
            HttpClient client,
            int port,
            int refusedPort,
            AtomicBoolean isStopRequested,
            long payload,
            com.sun.management.ThreadMXBean bean,
            long[] phaseBytes
    ) {
        int passed = 0;
        long allocated = bean.getCurrentThreadAllocatedBytes();
        client.connect("localhost", port, 1_000, 1_000);
        for (int i = 0; i < 3; i++) {
            final HttpClient.Request request = client.newRequest("localhost", port);
            request.POST()
                    .url(i == 1 ? "/chunked" : "/ok")
                    .header("User-Agent", "questdb-test")
                    .withContent()
                    .putNonAscii(payload, payload + 16);
            final HttpClient.ResponseHeaders responseHeaders = request.send(5_000);
            responseHeaders.await(5_000);
            final boolean hasCookies = i == 1 || (responseHeaders.getCookie(COOKIE_A) != null && responseHeaders.getCookie(COOKIE_B) != null);
            if (drainBody(responseHeaders.getResponse(), 5_000) == 2 && hasCookies) {
                passed++;
            }
        }
        client.disconnect();
        allocated = recordPhase(bean, phaseBytes, 0, allocated);

        try {
            client.connect("localhost", refusedPort, 1_000, 1_000);
        } catch (HttpClientException e) {
            if (Chars.contains(e.getFlyweightMessage(), "could not connect to host")) {
                passed++;
            }
        }
        allocated = recordPhase(bean, phaseBytes, 1, allocated);
        passed += failingExchange(client, port, "/close", 5_000, null, "peer disconnect", false, false);
        allocated = recordPhase(bean, phaseBytes, 2, allocated);
        passed += failingExchange(client, port, "/hold", 30, null, "timed out", true, false);
        allocated = recordPhase(bean, phaseBytes, 3, allocated);
        passed += failingExchange(client, port, "/big", 5_000, null, "response body exceeds the limit", false, false);
        allocated = recordPhase(bean, phaseBytes, 4, allocated);
        passed += failingExchange(client, port, "/nolen", 5_000, null, "response missing Content-Length", false, false);
        allocated = recordPhase(bean, phaseBytes, 5, allocated);
        passed += failingExchange(client, port, "/hold", 5_000, isStopRequested, "stopped", false, true);
        recordPhase(bean, phaseBytes, 6, allocated);
        return passed;
    }

    private static void write(Socket conn, String response) throws IOException {
        final OutputStream out = conn.getOutputStream();
        out.write(response.getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }

    private static void writeResponse(OutputStream out) throws Exception {
        out.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }

    @FunctionalInterface
    private interface ClientScript {
        void run(HttpClient client, int port) throws Exception;
    }

    @FunctionalInterface
    private interface PeerScript {
        void run(Socket conn) throws Exception;
    }

    @FunctionalInterface
    private interface Responder {
        // returns whether the connection stays open for the next request
        boolean respond(String request, Socket conn) throws IOException;
    }

    /**
     * Serves keep-alive connections one after another and records every request it reads.
     */
    private static final class HttpPeer implements AutoCloseable {
        final AtomicInteger connections = new AtomicInteger();
        final StringBuffer requests = new StringBuffer();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final ServerSocket server;
        private final Thread thread;

        HttpPeer(Responder responder) throws IOException {
            server = new ServerSocket(0);
            thread = new Thread(() -> {
                while (true) {
                    final Socket conn;
                    try {
                        conn = server.accept();
                    } catch (IOException closed) {
                        return;
                    }
                    connections.incrementAndGet();
                    try (conn) {
                        final InputStream in = conn.getInputStream();
                        String request;
                        while ((request = readFullRequest(in)) != null) {
                            requests.append(request);
                            if (!responder.respond(request, conn)) {
                                break;
                            }
                        }
                    } catch (IOException ignore) {
                        // the client dropped the connection
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                }
            }, "http-client-peer");
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        public void close() throws Exception {
            server.close();
            thread.join(10_000);
            Assert.assertFalse("peer thread did not terminate", thread.isAlive());
            if (failure.get() != null) {
                throw new AssertionError("peer failed", failure.get());
            }
        }

        int port() {
            return server.getLocalPort();
        }
    }
}
