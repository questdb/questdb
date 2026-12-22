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

package io.questdb.test.network;

import io.questdb.ClientTlsConfiguration;
import io.questdb.DefaultHttpClientConfiguration;
import io.questdb.HttpClientConfiguration;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.client.Response;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.JavaTlsClientSocketFactory;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.Socket;
import io.questdb.network.UnavailableTruststoreException;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cutlass.qwp.QwpWireTestFixtures;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

public class JavaTlsClientSocketTest {
    private static final Log LOG = LogFactory.getLog(JavaTlsClientSocketTest.class);

    @Test(timeout = 60_000)
    public void testCloseNotifySendFailuresInboundDoneSplitAndTruncatedRecords() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();

            assertCloseNotifyWriteFailure(serverSsl, trustConfig, 0);
            assertCloseNotifyWriteFailure(serverSsl, trustConfig, -1);

            assertInboundDoneAfterCoalescedPlaintext(serverSsl, trustConfig, "hello", 4096);
            assertInboundDoneAfterCoalescedPlaintext(serverSsl, trustConfig, "hello-world", 4);

            assertSplitRecordRecv(serverSsl, trustConfig, "abc", "defghij", 4096);
            assertSplitRecordRecv(serverSsl, trustConfig, "abcdefghij", "klmno", 4);

            assertTruncatedRecordEofThrowsPeerDisconnect(serverSsl, trustConfig);
            assertPreHeaderCloseNotifyThrowsPeerDisconnect(serverSsl, trustConfig);
        });
    }

    @Test(timeout = 60_000)
    public void testConnectSharedDeadlineBoundsConnectAndTlsTogether() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();

            // 1. 300 ms TCP connect + 350 ms TLS handshake must exceed a 500 ms shared deadline and time out during TLS
            // rather than giving TLS a fresh 500 ms budget.
            final CountDownLatch clientHelloReceived = new CountDownLatch(1);
            final CountDownLatch cancelServerDelay = new CountDownLatch(1);
            final AtomicBoolean isTlsHandshakeCompleted = new AtomicBoolean();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        final SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        final byte[] firstFlight = new byte[4096];
                        final int firstRead = raw.getInputStream().read(firstFlight);
                        if (firstRead > 0) {
                            clientHelloReceived.countDown();
                            if (!cancelServerDelay.await(350, TimeUnit.MILLISECONDS)) {
                                netIn.put(firstFlight, 0, firstRead);
                                runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                                isTlsHandshakeCompleted.set(true);
                            }
                        }
                    } catch (IOException ignored) {
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    } finally {
                        clientHelloReceived.countDown();
                    }
                }, "tls-shared-deadline-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final AtomicInteger connectDelayMillis = new AtomicInteger(300);
                final AtomicInteger socketTcpCalls = new AtomicInteger();
                final NetworkFacade nf = new NetworkFacadeImpl() {
                    @Override
                    public int connectAddrInfo(long fd, long lpAddrInfo) {
                        final int rc = super.connectAddrInfo(fd, lpAddrInfo);
                        final int delay = connectDelayMillis.get();
                        if (delay > 0) {
                            Os.sleep(delay);
                        }
                        return rc;
                    }

                    @Override
                    public long socketTcp(boolean blocking) {
                        socketTcpCalls.incrementAndGet();
                        return super.socketTcp(blocking);
                    }
                };
                final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                    @Override
                    public NetworkFacade getNetworkFacade() {
                        return nf;
                    }

                    @Override
                    public int getStopCheckIntervalMillis() {
                        return 20;
                    }
                };
                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newInstance(cfg, new JavaTlsClientSocketFactory(trustConfig, false))) {
                    final long startNanos = System.nanoTime();
                    try {
                        client.connect(
                                "localhost",
                                port,
                                addrInfo,
                                2_000,
                                2_000,
                                startNanos + TimeUnit.MILLISECONDS.toNanos(500)
                        );
                        Assert.fail("expected shared deadline timeout across connect and TLS");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue(clientHelloReceived.await(5, TimeUnit.SECONDS));
                    Assert.assertFalse("TLS handshake must not complete past shared deadline", isTlsHandshakeCompleted.get());
                    Assert.assertTrue("connect + TLS exceeded shared budget, elapsed=" + elapsedMillis + "ms", elapsedMillis < 1_500L);

                    // 2. An already-expired shared deadline fails before allocating a socket.
                    final int tcpCallsBeforeExpired = socketTcpCalls.get();
                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000, System.nanoTime() - 1L);
                        Assert.fail("expected immediate timeout for expired shared deadline");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    Assert.assertEquals(tcpCallsBeforeExpired, socketTcpCalls.get());
                } finally {
                    cancelServerDelay.countDown();
                    Net.freeAddrInfo(addrInfo);
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("shared deadline server failed", serverError.get());
                }
            }

            // 3. Connect consuming the entire shared deadline fails before starting TLS (0 bytes sent).
            final CountDownLatch postConnectDone = new CountDownLatch(1);
            final AtomicInteger postConnectBytesRead = new AtomicInteger();
            final AtomicReference<Throwable> postConnectError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        final int n = raw.getInputStream().read(new byte[64]);
                        if (n > 0) {
                            postConnectBytesRead.addAndGet(n);
                        }
                    } catch (IOException ignored) {
                    } catch (Throwable th) {
                        postConnectError.compareAndSet(null, th);
                    } finally {
                        postConnectDone.countDown();
                    }
                }, "tls-expired-after-connect-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final NetworkFacade nf = new NetworkFacadeImpl() {
                    @Override
                    public int connectAddrInfo(long fd, long lpAddrInfo) {
                        final int rc = super.connectAddrInfo(fd, lpAddrInfo);
                        Os.sleep(120);
                        return rc;
                    }
                };
                final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                    @Override
                    public NetworkFacade getNetworkFacade() {
                        return nf;
                    }
                };
                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newInstance(cfg, new JavaTlsClientSocketFactory(trustConfig, false))) {
                    try {
                        client.connect(
                                "localhost",
                                port,
                                addrInfo,
                                2_000,
                                2_000,
                                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(60)
                        );
                        Assert.fail("expected timeout immediately after slow connect exhausted shared deadline");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    Assert.assertTrue(postConnectDone.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals("TLS ClientHello must not be sent after deadline expired", 0, postConnectBytesRead.get());
                } finally {
                    Net.freeAddrInfo(addrInfo);
                    server.close();
                    serverThread.join(5_000);
                }
                if (postConnectError.get() != null) {
                    throw new AssertionError("expired-after-connect server failed", postConnectError.get());
                }
            }

            // 4. Tighter tlsTimeout still wins over a larger shared deadline, and unbounded (-1) timeouts still respect the shared deadline.
            final CountDownLatch releaseStall = new CountDownLatch(1);
            final AtomicReference<Throwable> stallError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    for (int i = 0; i < 2; i++) {
                        try (java.net.Socket raw = server.accept()) {
                            raw.getInputStream().read(new byte[256]);
                            releaseStall.await(10, TimeUnit.SECONDS);
                        } catch (IOException ignored) {
                        } catch (Throwable th) {
                            stallError.compareAndSet(null, th);
                        }
                    }
                }, "tls-deadline-bounds-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newInstance(
                        new DefaultHttpClientConfiguration(),
                        new JavaTlsClientSocketFactory(trustConfig, false)
                )) {
                    final long t1 = System.nanoTime();
                    try {
                        client.connect("localhost", port, addrInfo, 5_000, 100, t1 + TimeUnit.SECONDS.toNanos(5));
                        Assert.fail("expected tighter tlsTimeout to win over larger shared deadline");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t1) < 2_500L);

                    final long t2 = System.nanoTime();
                    try {
                        client.connect("localhost", port, addrInfo, -1, -1, t2 + TimeUnit.MILLISECONDS.toNanos(120));
                        Assert.fail("expected shared deadline to bound negative connect/tls timeouts");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t2) < 2_500L);
                } finally {
                    releaseStall.countDown();
                    Net.freeAddrInfo(addrInfo);
                    server.close();
                    serverThread.join(5_000);
                }
                if (stallError.get() != null) {
                    throw new AssertionError("deadline bounds server failed", stallError.get());
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testHandshakeTimeoutStopSpillRenegotiationAndFailureCleanup() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final KeyStore ks = KeyStore.getInstance("JKS");
            try (InputStream is = JavaTlsClientSocketTest.class.getResourceAsStream("/keystore/server.keystore")) {
                Assert.assertNotNull(is);
                ks.load(is, "questdb".toCharArray());
            }
            final KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, "questdb".toCharArray());
            final SSLContext serverSsl = SSLContext.getInstance("TLS");
            serverSsl.init(kmf.getKeyManagers(), null, null);

            final ClientTlsConfiguration trustConfig = new ClientTlsConfiguration(
                    "classpath:/keystore/server.keystore",
                    "questdb".toCharArray(),
                    ClientTlsConfiguration.TLS_VALIDATION_MODE_FULL
            );

            final AtomicBoolean isStopped = new AtomicBoolean();
            final HttpClientConfiguration tlsHttpCfg = new DefaultHttpClientConfiguration() {
                @Override
                public int getConnectTimeout() {
                    return 2_000;
                }

                @Override
                public long getMaxResponseBodySize() {
                    return 64 * 1024L;
                }

                @Override
                public int getResponseBufferSize() {
                    return 512;
                }

                @Override
                public BooleanSupplier getStopCheck() {
                    return isStopped::get;
                }

                @Override
                public int getStopCheckIntervalMillis() {
                    return 25;
                }
            };

            final String largeBody = "x".repeat(4096);
            final AtomicReference<Throwable> tlsServerError = new AtomicReference<>();
            try (SSLServerSocket tlsServer = (SSLServerSocket) serverSsl.getServerSocketFactory().createServerSocket()) {
                tlsServer.setReuseAddress(true);
                tlsServer.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = tlsServer.getLocalPort();
                final Thread tlsThread = new Thread(() -> {
                    try {
                        try (SSLSocket s = (SSLSocket) tlsServer.accept()) {
                            QwpWireTestFixtures.readHttpHeaders(s.getInputStream());
                            final OutputStream out = s.getOutputStream();
                            out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + largeBody.length() + "\r\n\r\n" + largeBody).getBytes(StandardCharsets.US_ASCII));
                            out.flush();
                        }
                        tlsServer.setEnabledProtocols(new String[]{"TLSv1.2"});
                        try (SSLSocket s = (SSLSocket) tlsServer.accept()) {
                            s.startHandshake();
                            QwpWireTestFixtures.readHttpHeaders(s.getInputStream());
                            s.startHandshake();
                            final OutputStream out = s.getOutputStream();
                            out.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
                            out.flush();
                        } catch (Exception ignored) {
                        }
                        tlsServer.setNeedClientAuth(true);
                        try (SSLSocket s = (SSLSocket) tlsServer.accept()) {
                            s.startHandshake();
                        } catch (Exception ignored) {
                        }
                    } catch (Throwable th) {
                        tlsServerError.compareAndSet(null, th);
                    }
                }, "tls-client-socket-test-server");
                tlsThread.setDaemon(true);
                tlsThread.start();

                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newTlsInstance(tlsHttpCfg, trustConfig);
                     DirectUtf8Sink body = new DirectUtf8Sink(4096)) {
                    client.connect("localhost", port, addrInfo, 2_000, 2_000);
                    final HttpClient.ResponseHeaders headers = client.newRequest("localhost", port).GET().url("/big").send(2_000);
                    headers.await(2_000);
                    TestUtils.drainHttpResponse(headers.getResponse(), body);
                    Assert.assertEquals(largeBody, Utf8s.toString(body));
                    client.disconnect();

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        final HttpClient.ResponseHeaders h = client.newRequest("localhost", port).GET().url("/reneg").send(2_000);
                        h.await(2_000);
                        final Response r = h.getResponse();
                        while (r.recv(2_000) != null) {
                        }
                        Assert.fail("expected TLS 1.2 renegotiation disconnect");
                    } catch (HttpClientException expected) {
                        Assert.assertFalse(expected.isTimeout());
                        Assert.assertFalse(expected.isStopped());
                        TestUtils.assertContains(expected.getMessage(), "peer disconnect");
                    }
                    client.disconnect();

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        Assert.fail("expected TLS handshake failure");
                    } catch (HttpClientException expected) {
                        Assert.assertFalse(expected.isTimeout());
                        Assert.assertFalse(expected.isStopped());
                        TestUtils.assertContains(expected.getMessage(), "could not start TLS session");
                    }
                } finally {
                    Net.freeAddrInfo(addrInfo);
                    tlsServer.close();
                    tlsThread.join(5_000);
                }
                if (tlsServerError.get() != null) {
                    throw new AssertionError("TLS server fixture failed", tlsServerError.get());
                }
            }

            final CountDownLatch stallAccepted = new CountDownLatch(1);
            final AtomicReference<Throwable> stallError = new AtomicReference<>();
            try (ServerSocket plainStall = new ServerSocket()) {
                plainStall.setReuseAddress(true);
                plainStall.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = plainStall.getLocalPort();
                final Thread stallThread = new Thread(() -> {
                    try {
                        // silent peers for send() and sendPartialContent()
                        for (int i = 0; i < 2; i++) {
                            try (java.net.Socket s1 = plainStall.accept()) {
                                while (s1.getInputStream().read() != -1) {
                                }
                            }
                        }
                        try (java.net.Socket s2 = plainStall.accept()) {
                            stallAccepted.countDown();
                            while (s2.getInputStream().read() != -1) {
                            }
                        }
                        final byte[] truncatedHandshakeRecord = {0x16, 0x03, 0x03, 0x00, 0x40, 0x02};
                        try (java.net.Socket s3 = plainStall.accept()) {
                            drainTlsRecord(s3.getInputStream());
                        }
                        try (java.net.Socket s4 = plainStall.accept()) {
                            drainTlsRecord(s4.getInputStream());
                            s4.getOutputStream().write(truncatedHandshakeRecord);
                            s4.getOutputStream().flush();
                        }
                        try (java.net.Socket s5 = plainStall.accept()) {
                            drainTlsRecord(s5.getInputStream());
                            s5.getOutputStream().write(truncatedHandshakeRecord);
                            s5.getOutputStream().flush();
                            while (s5.getInputStream().read() != -1) {
                            }
                        }
                    } catch (Throwable th) {
                        stallError.compareAndSet(null, th);
                    }
                }, "tls-stall-server");
                stallThread.setDaemon(true);
                stallThread.start();

                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newTlsInstance(tlsHttpCfg, trustConfig)) {
                    // the request paths (OIDC uses send()) must pass their timeout to the TLS handshake
                    try {
                        client.newRequest("127.0.0.1", port).GET().url("/").send(80);
                        Assert.fail("expected TLS handshake timeout on send()");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    try {
                        HttpClient.Request req = client.newRequest("127.0.0.1", port).POST().url("/").withContent();
                        req.put("x");
                        req.sendPartialContent(1, 80);
                        Assert.fail("expected TLS handshake timeout on sendPartialContent()");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }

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
                        client.connect("localhost", port, addrInfo, 2_000, 5_000);
                        Assert.fail("expected TLS handshake stopped");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isStopped());
                    } finally {
                        stopper.join(5_000);
                        isStopped.set(false);
                    }

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        Assert.fail("expected 0-byte handshake EOF");
                    } catch (HttpClientException expected) {
                        Assert.assertFalse(expected.isTimeout());
                        Assert.assertFalse(expected.isStopped());
                        TestUtils.assertContains(expected.getMessage(), "could not start TLS session");
                    }

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                        Assert.fail("expected truncated handshake EOF");
                    } catch (HttpClientException expected) {
                        Assert.assertFalse(expected.isTimeout());
                        Assert.assertFalse(expected.isStopped());
                        TestUtils.assertContains(expected.getMessage(), "could not start TLS session");
                    }

                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 80);
                        Assert.fail("expected truncated handshake timeout");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                        Assert.assertFalse(expected.isStopped());
                    }
                } finally {
                    Net.freeAddrInfo(addrInfo);
                    plainStall.close();
                    stallThread.join(5_000);
                }
                if (stallError.get() != null) {
                    throw new AssertionError("stall server failed", stallError.get());
                }
            }

            final ClientTlsConfiguration missingTruststore = new ClientTlsConfiguration(
                    "classpath:/keystore/does-not-exist.keystore",
                    "questdb".toCharArray(),
                    ClientTlsConfiguration.TLS_VALIDATION_MODE_FULL
            );
            final long fd = Net.socketTcp(true);
            Assert.assertTrue(fd >= 0);
            try (Socket rawTls = new JavaTlsClientSocketFactory(missingTruststore).newInstance(NetworkFacadeImpl.INSTANCE, LOG)) {
                rawTls.of(fd);
                for (int i = 0; i < 2; i++) {
                    try {
                        rawTls.startTlsSession("localhost");
                        Assert.fail("expected missing truststore failure");
                    } catch (UnavailableTruststoreException expected) {
                        TestUtils.assertContains(expected.getMessage(), "trust store is unavailable");
                    }
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testHttpClientTlsWriteFlushLoopPartialTimeoutStopAndDisconnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();

            final int payloadLen = 32 * 1024;
            final StringBuilder payloadBuilder = new StringBuilder(payloadLen);
            for (int i = 0; i < payloadLen; i++) {
                payloadBuilder.append((char) ('a' + (i % 26)));
            }
            final String expectedBody = payloadBuilder.toString();

            final AtomicReference<String> lastReceivedBody = new AtomicReference<>();
            final AtomicBoolean isServerClosing = new AtomicBoolean();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (SSLServerSocket server = (SSLServerSocket) serverSsl.getServerSocketFactory().createServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    while (!isServerClosing.get()) {
                        try (SSLSocket ssl = (SSLSocket) server.accept()) {
                            ssl.setUseClientMode(false);
                            ssl.startHandshake();
                            final InputStream in = ssl.getInputStream();
                            final OutputStream out = ssl.getOutputStream();
                            while (!isServerClosing.get()) {
                                final StringBuilder headers = new StringBuilder();
                                int matched = 0;
                                int b;
                                while ((b = in.read()) != -1) {
                                    headers.append((char) b);
                                    if ((matched == 0 || matched == 2) && b == '\r') {
                                        matched++;
                                    } else if ((matched == 1 || matched == 3) && b == '\n') {
                                        matched++;
                                        if (matched == 4) {
                                            break;
                                        }
                                    } else {
                                        matched = b == '\r' ? 1 : 0;
                                    }
                                }
                                if (matched < 4) {
                                    break;
                                }
                                int contentLength = 0;
                                for (String line : headers.toString().split("\r\n")) {
                                    if (line.regionMatches(true, 0, "content-length:", 0, "content-length:".length())) {
                                        contentLength = Integer.parseInt(line.substring("content-length:".length()).trim());
                                    }
                                }
                                final byte[] reqBody = in.readNBytes(contentLength);
                                if (reqBody.length < contentLength) {
                                    break;
                                }
                                lastReceivedBody.set(new String(reqBody, StandardCharsets.US_ASCII));
                                out.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK".getBytes(StandardCharsets.US_ASCII));
                                out.flush();
                            }
                        } catch (IOException ignored) {
                        } catch (Throwable th) {
                            if (!isServerClosing.get()) {
                                serverError.compareAndSet(null, th);
                            }
                        }
                    }
                }, "tls-write-flush-loop-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final int modePassthrough = 0;
                final int modeCap4k = 1;
                final int modePartialThenEagain = 2;
                final int modePartialThenStop = 3;
                final int modePartialThenDisconnect = 4;

                final AtomicInteger sendMode = new AtomicInteger(modePassthrough);
                final AtomicInteger armedSendCalls = new AtomicInteger();
                final AtomicInteger partialWrites = new AtomicInteger();
                final AtomicBoolean isStopped = new AtomicBoolean();
                final NetworkFacade nf = new NetworkFacadeImpl() {
                    @Override
                    public int sendRaw(long fd, long buffer, int bufferLen) {
                        final int mode = sendMode.get();
                        if (mode == modePassthrough) {
                            return super.sendRaw(fd, buffer, bufferLen);
                        }
                        final int call = armedSendCalls.incrementAndGet();
                        if (mode == modeCap4k) {
                            final int cap = Math.min(bufferLen, 4096);
                            if (cap < bufferLen) {
                                partialWrites.incrementAndGet();
                            }
                            return super.sendRaw(fd, buffer, cap);
                        }
                        if (call == 1) {
                            return super.sendRaw(fd, buffer, Math.min(bufferLen, 4096));
                        }
                        if (mode == modePartialThenEagain) {
                            Os.pause();
                            return 0;
                        }
                        if (mode == modePartialThenStop) {
                            isStopped.set(true);
                            return 0;
                        }
                        return -1;
                    }
                };
                final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                    @Override
                    public int getInitialRequestBufferSize() {
                        return 64 * 1024;
                    }

                    @Override
                    public int getMaximumRequestBufferSize() {
                        return 128 * 1024;
                    }

                    @Override
                    public NetworkFacade getNetworkFacade() {
                        return nf;
                    }

                    @Override
                    public BooleanSupplier getStopCheck() {
                        return isStopped::get;
                    }

                    @Override
                    public int getStopCheckIntervalMillis() {
                        return 20;
                    }
                };

                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newInstance(cfg, new JavaTlsClientSocketFactory(trustConfig, false));
                     DirectUtf8Sink reply = new DirectUtf8Sink(32)) {
                    // 1. Normal bounded flush across multiple partial TLS writes.
                    sendMode.set(modePassthrough);
                    client.connect("localhost", port, addrInfo, 5_000, 5_000);
                    armedSendCalls.set(0);
                    partialWrites.set(0);
                    sendMode.set(modeCap4k);
                    HttpClient.Request req = client.newRequest("localhost", port).POST().url("/bounded").withContent();
                    req.put(expectedBody);
                    HttpClient.ResponseHeaders headers = req.send(5_000);
                    headers.await(5_000);
                    reply.clear();
                    TestUtils.drainHttpResponse(headers.getResponse(), reply);
                    Assert.assertEquals("200", Utf8s.toString(headers.getStatusCode()));
                    Assert.assertEquals("OK", Utf8s.toString(reply));
                    Assert.assertEquals(expectedBody, lastReceivedBody.get());
                    Assert.assertTrue("expected multiple partial TLS writes", partialWrites.get() >= 2);

                    // 2. Normal unbounded (-1) flush on reused TLS connection.
                    final int partialBeforeUnbounded = partialWrites.get();
                    lastReceivedBody.set(null);
                    req = client.newRequest("localhost", port).POST().url("/unbounded").withContent();
                    req.put(expectedBody);
                    headers = req.send(-1);
                    headers.await(5_000);
                    reply.clear();
                    TestUtils.drainHttpResponse(headers.getResponse(), reply);
                    Assert.assertEquals("200", Utf8s.toString(headers.getStatusCode()));
                    Assert.assertEquals("OK", Utf8s.toString(reply));
                    Assert.assertEquals(expectedBody, lastReceivedBody.get());
                    Assert.assertTrue(partialWrites.get() > partialBeforeUnbounded);

                    // 3. Timeout inside while (socket.wantsTlsWrite()).
                    client.disconnect();
                    sendMode.set(modePassthrough);
                    client.connect("localhost", port, addrInfo, 5_000, 5_000);
                    armedSendCalls.set(0);
                    sendMode.set(modePartialThenEagain);
                    try {
                        req = client.newRequest("localhost", port).POST().url("/timeout").withContent();
                        req.put(expectedBody);
                        req.send(120);
                        Assert.fail("expected timeout in TLS write-flush loop");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isTimeout());
                    }
                    Assert.assertTrue("expected flush loop to invoke tlsIO", armedSendCalls.get() >= 2);

                    // 4. stopCheck cancellation inside while (socket.wantsTlsWrite()).
                    client.disconnect();
                    isStopped.set(false);
                    sendMode.set(modePassthrough);
                    client.connect("localhost", port, addrInfo, 5_000, 5_000);
                    armedSendCalls.set(0);
                    sendMode.set(modePartialThenStop);
                    try {
                        req = client.newRequest("localhost", port).POST().url("/stop").withContent();
                        req.put(expectedBody);
                        req.send(5_000);
                        Assert.fail("expected stopCheck cancellation in TLS write-flush loop");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isStopped());
                    }
                    Assert.assertEquals(2, armedSendCalls.get());

                    // 5. Peer disconnect (-1) inside while (socket.wantsTlsWrite()), also covering unbounded connect/TLS handshake.
                    client.disconnect();
                    isStopped.set(false);
                    sendMode.set(modePassthrough);
                    client.connect("localhost", port, addrInfo, -1, -1);
                    armedSendCalls.set(0);
                    sendMode.set(modePartialThenDisconnect);
                    try {
                        req = client.newRequest("localhost", port).POST().url("/disconnect").withContent();
                        req.put(expectedBody);
                        req.send(5_000);
                        Assert.fail("expected peer disconnect in TLS write-flush loop");
                    } catch (HttpClientException expected) {
                        Assert.assertTrue(expected.isPeerDisconnect());
                    }
                    Assert.assertEquals(2, armedSendCalls.get());
                } finally {
                    isServerClosing.set(true);
                    sendMode.set(modePassthrough);
                    Net.freeAddrInfo(addrInfo);
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("TLS write flush loop server failed", serverError.get());
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testIsPeerClosedTlsSignalsAndPlaintextPreservation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();

            assertUnsolicited408OnIdleTlsReconnects(serverSsl, trustConfig);
            assertCorruptRecordOnIdleTlsReconnects(serverSsl, trustConfig, false);
            assertCorruptRecordOnIdleTlsReconnects(serverSsl, trustConfig, true);
            assertTls13NewSessionTicketOnIdleReuses(serverSsl, trustConfig);
            assertTls13KeyUpdateOnIdle(serverSsl, trustConfig, Integer.MIN_VALUE);
            assertTls13KeyUpdateOnIdle(serverSsl, trustConfig, 0);
            assertTls13KeyUpdateOnIdle(serverSsl, trustConfig, -1);
            assertTls12HelloRequestOnIdleReconnects(serverSsl, trustConfig);
            assertDirectSocketLifecycleAndUnderflowProbe(serverSsl, trustConfig);
            assertDirectSocketBufferOverflowPreservesPlaintext(serverSsl, trustConfig);
            assertDirectSocketMaxProbeRecordsCap(serverSsl, trustConfig);
            // NEED_UNWRAP after a record outside TLS 1.3, e.g. a handshake message split across records.
            assertProbeBrokenExitDropsPlaintext(serverSsl, trustConfig, SSLEngineResult.HandshakeStatus.NEED_UNWRAP, 1);
            // OK with nothing consumed or produced.
            assertProbeBrokenExitDropsPlaintext(serverSsl, trustConfig, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0);
        });
    }

    @Test(timeout = 60_000)
    public void testPeerCloseNotifyWithoutTcpFinReconnects() throws Exception {
        assertPeerCloseNotifyReconnects(true, true);
        assertPeerCloseNotifyReconnects(false, true);
        assertPeerCloseNotifyReconnects(true, false);
        assertPeerCloseNotifyReconnects(false, false);
    }

    @Test(timeout = 60_000)
    public void testRecvPartialBufferOverflowReturnsUnwrappedAndMarksPending() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();

            // 1. Direct caller-buffer path (isSpilling == false): two coalesced 10 KiB TLS records into a 16 KiB buffer.
            final int recordLen = 10 * 1024;
            final byte[] rec1 = new byte[recordLen];
            final byte[] rec2 = new byte[recordLen];
            for (int i = 0; i < recordLen; i++) {
                rec1[i] = (byte) ((i * 13 + 3) & 0xFF);
                rec2[i] = (byte) ((i * 29 + 11) & 0xFF);
            }

            final CountDownLatch syncConsumed = new CountDownLatch(1);
            final CountDownLatch coalescedSent = new CountDownLatch(1);
            final CountDownLatch startSpillPhase = new CountDownLatch(1);
            final CountDownLatch clientDone = new CountDownLatch(1);
            final AtomicInteger coalescedCipherLen = new AtomicInteger();
            final int spillCapacity = Integer.getInteger("questdb.experimental.tls.buffersize", 256 * 1024);
            final int spillRecordLen = 10 * 1024;
            final int spillRecordCount = (spillCapacity / spillRecordLen) + 2;
            final byte[] expectedSpill = new byte[spillRecordCount * spillRecordLen];
            for (int i = 0; i < expectedSpill.length; i++) {
                expectedSpill[i] = (byte) ((i * 17 + 5) & 0xFF);
            }
            final AtomicReference<Throwable> serverError = new AtomicReference<>();

            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        final SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                        raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                        Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                        final byte[] cipher1 = wrapToBytes(engine, rec1, netOut);
                        final byte[] cipher2 = wrapToBytes(engine, rec2, netOut);
                        final byte[] combined = new byte[cipher1.length + cipher2.length];
                        System.arraycopy(cipher1, 0, combined, 0, cipher1.length);
                        System.arraycopy(cipher2, 0, combined, cipher1.length, cipher2.length);
                        coalescedCipherLen.set(combined.length);
                        raw.getOutputStream().write(combined);
                        raw.getOutputStream().flush();
                        coalescedSent.countDown();

                        // 2. Spilling path (isSpilling == true): send records exceeding unwrapOutputBuffer capacity while client drains in 4 KiB chunks.
                        Assert.assertTrue(startSpillPhase.await(10, TimeUnit.SECONDS));
                        final byte[] chunk = new byte[spillRecordLen];
                        for (int i = 0; i < spillRecordCount; i++) {
                            System.arraycopy(expectedSpill, i * spillRecordLen, chunk, 0, spillRecordLen);
                            final byte[] c = wrapToBytes(engine, chunk, netOut);
                            raw.getOutputStream().write(c);
                        }
                        raw.getOutputStream().flush();
                        clientDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    } finally {
                        coalescedSent.countDown();
                    }
                }, "tls-partial-overflow-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final int callerBufLen = 16 * 1024;
                final long callerBuf = Unsafe.malloc(callerBufLen, MemoryTag.NATIVE_DEFAULT);
                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE, trustConfig)) {
                    Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                    syncConsumed.countDown();
                    Assert.assertTrue(coalescedSent.await(10, TimeUnit.SECONDS));
                    awaitPeekBytes(rawTls.getFd(), coalescedCipherLen.get());

                    // First recv unwraps rec1 (10 KiB), hits BUFFER_OVERFLOW on rec2 (10 KiB > remaining 6 KiB),
                    // sets hasUnprocessedRecordPending = true, and returns 10 KiB immediately.
                    final int n1 = rawTls.recv(callerBuf, callerBufLen);
                    Assert.assertEquals(recordLen, n1);
                    for (int i = 0; i < recordLen; i++) {
                        Assert.assertEquals("rec1 mismatch at " + i, rec1[i], Unsafe.getByte(callerBuf + i));
                    }
                    Assert.assertTrue("second coalesced TLS record must remain marked buffered", rawTls.isMorePlaintextBuffered());

                    final int n2 = rawTls.recv(callerBuf, callerBufLen);
                    Assert.assertEquals(recordLen, n2);
                    for (int i = 0; i < recordLen; i++) {
                        Assert.assertEquals("rec2 mismatch at " + i, rec2[i], Unsafe.getByte(callerBuf + i));
                    }
                    Assert.assertFalse(rawTls.isMorePlaintextBuffered());

                    // Spilling phase: 4 KiB caller buffer forces spill into unwrapOutputBuffer and overflows it on record 17.
                    startSpillPhase.countDown();
                    awaitPeekBytes(rawTls.getFd(), 32 * 1024);
                    final byte[] actualSpill = drainExact(rawTls, expectedSpill.length, 4 * 1024);
                    Assert.assertArrayEquals(expectedSpill, actualSpill);
                    Assert.assertFalse(rawTls.isMorePlaintextBuffered());
                } finally {
                    Unsafe.free(callerBuf, callerBufLen, MemoryTag.NATIVE_DEFAULT);
                    syncConsumed.countDown();
                    startSpillPhase.countDown();
                    clientDone.countDown();
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("partial overflow server failed", serverError.get());
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testRecvUnwrapErrorDropsSpilledPlaintext() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();
            // Not a valid ciphertext: SSLEngine.unwrap() fails the record's integrity check.
            final byte[] corruptRecord = {
                    0x17, 0x03, 0x03, 0x00, 0x10,
                    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16
            };
            final AtomicInteger coalescedLen = new AtomicInteger();
            final CountDownLatch syncConsumed = new CountDownLatch(1);
            final CountDownLatch coalescedSent = new CountDownLatch(1);
            final CountDownLatch clientDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();

            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        final SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                        runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                        raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                        Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                        final byte[] valid = wrapToBytes(engine, "spilled-plaintext".getBytes(StandardCharsets.US_ASCII), netOut);
                        final byte[] combined = new byte[valid.length + corruptRecord.length];
                        System.arraycopy(valid, 0, combined, 0, valid.length);
                        System.arraycopy(corruptRecord, 0, combined, valid.length, corruptRecord.length);
                        coalescedLen.set(combined.length);
                        raw.getOutputStream().write(combined);
                        raw.getOutputStream().flush();
                        coalescedSent.countDown();
                        clientDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    } finally {
                        coalescedSent.countDown();
                    }
                }, "tls-spill-then-corrupt-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final long buf = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE, trustConfig)) {
                    Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                    syncConsumed.countDown();
                    Assert.assertTrue(coalescedSent.await(10, TimeUnit.SECONDS));
                    awaitPeekBytes(rawTls.getFd(), coalescedLen.get());

                    // The 4-byte buffer cannot hold the valid record, so recv() decrypts it into the spill
                    // buffer and then fails on the corrupt record. A broken session must not hand out the spill.
                    Assert.assertEquals(-1, rawTls.recv(buf, 4));
                    Assert.assertFalse(rawTls.isMorePlaintextBuffered());
                    Assert.assertTrue(rawTls.isPeerClosed());
                    Assert.assertEquals(-1, rawTls.recv(buf, 4));
                } finally {
                    Unsafe.free(buf, 4, MemoryTag.NATIVE_DEFAULT);
                    syncConsumed.countDown();
                    clientDone.countDown();
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("spill then corrupt record server failed", serverError.get());
                }
            }
        });
    }

    private static void assertCloseNotifyWriteFailure(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig,
            int injectedSendResult
    ) throws Exception {
        final CountDownLatch clientClosed = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    clientClosed.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                }
            }, "tls-close-notify-write-fail-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final AtomicBoolean isClosing = new AtomicBoolean();
            final AtomicInteger closeSendCalls = new AtomicInteger();
            final NetworkFacade nf = new NetworkFacadeImpl() {
                @Override
                public int sendRaw(long fd, long buffer, int bufferLen) {
                    if (isClosing.get()) {
                        closeSendCalls.incrementAndGet();
                        return injectedSendResult;
                    }
                    return super.sendRaw(fd, buffer, bufferLen);
                }
            };

            try (Socket rawTls = connectRawTlsSocket(port, nf, trustConfig)) {
                isClosing.set(true);
                rawTls.close();
                Assert.assertEquals(1, closeSendCalls.get());
                Assert.assertTrue(rawTls.isClosed());
                Assert.assertEquals(-1L, rawTls.getFd());
                // Second close() call must remain a no-op.
                rawTls.close();
                Assert.assertEquals(1, closeSendCalls.get());
            } finally {
                clientClosed.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("close_notify write-failure server failed", serverError.get());
            }
        }
    }

    private static void assertCorruptRecordOnIdleTlsReconnects(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig,
            boolean isErrorLoggingEnabled
    ) throws Exception {
        final byte[] corruptRecord = {
                0x17, 0x03, 0x03, 0x00, 0x10,
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16
        };
        final AtomicLong firstFd = new AtomicLong(-1L);
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                firstFd.compareAndSet(-1L, fd);
                return fd;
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
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };

        final AtomicInteger accepted = new AtomicInteger();
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        final CountDownLatch firstResponseConsumed = new CountDownLatch(1);
        final CountDownLatch corruptSent = new CountDownLatch(1);
        final CountDownLatch releaseConn1 = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                java.net.Socket raw1 = null;
                try {
                    raw1 = server.accept();
                    accepted.incrementAndGet();
                    final SSLEngine engine1 = serverSsl.createSSLEngine();
                    engine1.setUseClientMode(false);
                    final ByteBuffer netIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut1 = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine1, raw1.getInputStream(), raw1.getOutputStream(), netIn1, appIn1, netOut1);
                    readTlsHttpHeaders(engine1, raw1.getInputStream(), netIn1, appIn1);
                    final byte[] rsp1 = wrapToBytes(
                            engine1,
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII),
                            netOut1
                    );
                    raw1.getOutputStream().write(rsp1);
                    raw1.getOutputStream().flush();

                    Assert.assertTrue(firstResponseConsumed.await(10, TimeUnit.SECONDS));
                    raw1.getOutputStream().write(corruptRecord);
                    raw1.getOutputStream().flush();
                    corruptSent.countDown();

                    try (java.net.Socket raw2 = server.accept()) {
                        accepted.incrementAndGet();
                        final SSLEngine engine2 = serverSsl.createSSLEngine();
                        engine2.setUseClientMode(false);
                        final ByteBuffer netIn2 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn2 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut2 = ByteBuffer.allocate(32 * 1024);
                        runServerHandshake(engine2, raw2.getInputStream(), raw2.getOutputStream(), netIn2, appIn2, netOut2);
                        readTlsHttpHeaders(engine2, raw2.getInputStream(), netIn2, appIn2);
                        final byte[] rsp2 = wrapToBytes(
                                engine2,
                                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII),
                                netOut2
                        );
                        raw2.getOutputStream().write(rsp2);
                        raw2.getOutputStream().flush();
                    }
                    releaseConn1.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    corruptSent.countDown();
                } finally {
                    if (raw1 != null) {
                        try {
                            raw1.close();
                        } catch (IOException ignored) {
                        }
                    }
                }
            }, "tls-corrupt-idle-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            final LogCapture capture = new LogCapture();
            capture.start();
            try (HttpClient client = HttpClientFactory.newInstance(cfg, new JavaTlsClientSocketFactory(trustConfig, isErrorLoggingEnabled));
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                h1.await(2_000);
                TestUtils.drainHttpResponse(h1.getResponse(), body);
                Assert.assertEquals("ok", Utf8s.toString(body));
                Assert.assertEquals(1, accepted.get());
                firstResponseConsumed.countDown();

                Assert.assertTrue("server never sent corrupt TLS record", corruptSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(firstFd.get(), corruptRecord.length);
                Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                body.clear();
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                h2.await(2_000);
                TestUtils.drainHttpResponse(h2.getResponse(), body);
                Assert.assertEquals("ok2", Utf8s.toString(body));
                Assert.assertEquals(2, accepted.get());
                Assert.assertFalse(client.isConnectionReused());

                capture.drain();
                if (isErrorLoggingEnabled) {
                    capture.assertLoggedRE(" E .*could not unwrap SSL packet");
                } else {
                    capture.assertNotLogged(" E ");
                    capture.assertNotLogged("could not unwrap SSL packet");
                }
            } finally {
                capture.stop();
                firstResponseConsumed.countDown();
                releaseConn1.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("corrupt idle record server failed", serverError.get());
            }
        }
    }

    private static void assertDirectSocketBufferOverflowPreservesPlaintext(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final int bufferCapacity = Integer.getInteger("questdb.experimental.tls.buffersize", 256 * 1024);
        final int chunkSize = 32 * 1024;
        final int chunkCount = (bufferCapacity + chunkSize - 1) / chunkSize;
        final byte[] expectedFill = new byte[bufferCapacity];
        for (int i = 0; i < expectedFill.length; i++) {
            expectedFill[i] = (byte) ((i * 31 + 7) & 0xFF);
        }
        final byte[] tail = "TAIL_OVERFLOW_OK".getBytes(StandardCharsets.US_ASCII);

        final ObjList<CountDownLatch> chunkReady = new ObjList<>(chunkCount);
        final ObjList<CountDownLatch> chunkProbed = new ObjList<>(chunkCount);
        final int[] chunkCipherLens = new int[chunkCount];
        for (int i = 0; i < chunkCount; i++) {
            chunkReady.add(new CountDownLatch(1));
            chunkProbed.add(new CountDownLatch(1));
        }
        final AtomicInteger tailCipherLen = new AtomicInteger();
        final CountDownLatch syncConsumed = new CountDownLatch(1);
        final CountDownLatch tailReady = new CountDownLatch(1);
        final CountDownLatch closeServerSocket = new CountDownLatch(1);
        final CountDownLatch serverSocketClosed = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();

        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    final byte[] syncCipher = wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut);
                    raw.getOutputStream().write(syncCipher);
                    raw.getOutputStream().flush();
                    Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                    int offset = 0;
                    for (int i = 0; i < chunkCount; i++) {
                        final int len = Math.min(chunkSize, bufferCapacity - offset);
                        final byte[] slice = new byte[len];
                        System.arraycopy(expectedFill, offset, slice, 0, len);
                        offset += len;
                        final byte[] cipher = wrapToBytes(engine, slice, netOut);
                        chunkCipherLens[i] = cipher.length;
                        raw.getOutputStream().write(cipher);
                        raw.getOutputStream().flush();
                        chunkReady.getQuick(i).countDown();
                        Assert.assertTrue(chunkProbed.getQuick(i).await(10, TimeUnit.SECONDS));
                    }

                    final byte[] tailCipher = wrapToBytes(engine, tail, netOut);
                    tailCipherLen.set(tailCipher.length);
                    raw.getOutputStream().write(tailCipher);
                    raw.getOutputStream().flush();
                    tailReady.countDown();
                    Assert.assertTrue(closeServerSocket.await(10, TimeUnit.SECONDS));
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                } finally {
                    for (int i = 0; i < chunkCount; i++) {
                        chunkReady.getQuick(i).countDown();
                    }
                    tailReady.countDown();
                    serverSocketClosed.countDown();
                }
            }, "tls-buffer-overflow-probe-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final AtomicBoolean isTestConnectionSuppressed = new AtomicBoolean();
            final NetworkFacade nf = new NetworkFacadeImpl() {
                @Override
                public boolean testConnection(long fd, long buffer, int bufferSize) {
                    if (isTestConnectionSuppressed.get()) {
                        return false;
                    }
                    return super.testConnection(fd, buffer, bufferSize);
                }
            };

            try (Socket rawTls = connectRawTlsSocket(port, nf, trustConfig)) {
                Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                syncConsumed.countDown();
                final long fd = rawTls.getFd();

                // Fill unwrapOutputBuffer to exact capacity in bounded chunks to stay
                // well below OS loopback SO_RCVBUF limits on Linux, macOS, and Windows.
                for (int i = 0; i < chunkCount; i++) {
                    Assert.assertTrue(chunkReady.getQuick(i).await(10, TimeUnit.SECONDS));
                    awaitPeekBytes(fd, chunkCipherLens[i]);
                    Assert.assertFalse(rawTls.isPeerClosed());
                    Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                    chunkProbed.getQuick(i).countDown();
                }

                // One more small record deterministically hits Status.BUFFER_OVERFLOW in probeTlsPeerClosed().
                Assert.assertTrue(tailReady.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(fd, tailCipherLen.get());
                Assert.assertFalse(rawTls.isPeerClosed());
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());

                // Close TCP on the peer and suppress delegate.isPeerClosed() to also exercise
                // Status.BUFFER_OVERFLOW with isDelegateEof == true while keeping every byte intact.
                closeServerSocket.countDown();
                Assert.assertTrue(serverSocketClosed.await(10, TimeUnit.SECONDS));
                TestUtils.assertEventually(() -> Assert.assertTrue(Net.isPeerDisconnected(fd)), 10);
                isTestConnectionSuppressed.set(true);
                Assert.assertTrue(rawTls.isPeerClosed());
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                isTestConnectionSuppressed.set(false);

                final byte[] actualFill = drainExact(rawTls, bufferCapacity, 16 * 1024, true);
                // BUFFER_OVERFLOW sets hasUnprocessedRecordPending to true, so isMorePlaintextBuffered()
                // stays true after draining unwrapOutputBuffer.
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                final byte[] actualTail = drainExact(rawTls, tail.length, 16 * 1024);
                for (int i = 0; i < bufferCapacity; i++) {
                    if (actualFill[i] != expectedFill[i]) {
                        Assert.fail("payload mismatch at offset " + i);
                    }
                }
                for (int i = 0; i < tail.length; i++) {
                    Assert.assertEquals("tail mismatch at offset " + i, tail[i], actualTail[i]);
                }
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());

                final long eofBuf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(Net.EOTHERDISCONNECT, rawTls.recv(eofBuf, 64));
                } finally {
                    Unsafe.free(eofBuf, 64, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                syncConsumed.countDown();
                for (int i = 0; i < chunkCount; i++) {
                    chunkProbed.getQuick(i).countDown();
                }
                closeServerSocket.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("BUFFER_OVERFLOW probe server failed", serverError.get());
            }
        }
    }

    private static void assertDirectSocketLifecycleAndUnderflowProbe(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        // 1. STATE_EMPTY and STATE_PLAINTEXT (live -> FIN -> closed).
        final CountDownLatch closePlainPeer = new CountDownLatch(1);
        final CountDownLatch plainPeerClosed = new CountDownLatch(1);
        final AtomicReference<Throwable> plainError = new AtomicReference<>();
        try (ServerSocket plainServer = new ServerSocket()) {
            plainServer.setReuseAddress(true);
            plainServer.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = plainServer.getLocalPort();
            final Thread plainThread = new Thread(() -> {
                try (java.net.Socket peer = plainServer.accept()) {
                    Assert.assertTrue(closePlainPeer.await(10, TimeUnit.SECONDS));
                    peer.close();
                    plainPeerClosed.countDown();
                } catch (Throwable th) {
                    plainError.compareAndSet(null, th);
                    plainPeerClosed.countDown();
                }
            }, "tls-plaintext-state-server");
            plainThread.setDaemon(true);
            plainThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            final long stateBuf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try (Socket rawTls = new JavaTlsClientSocketFactory(trustConfig).newInstance(NetworkFacadeImpl.INSTANCE, LOG)) {
                Assert.assertTrue(rawTls.isPeerClosed());
                // recv() and send() need a TLS session; without one they report a closed socket.
                Assert.assertEquals(-1, rawTls.recv(stateBuf, 16));
                Assert.assertEquals(-1, rawTls.send(stateBuf, 16));
                final long fd = Net.socketTcp(true);
                Assert.assertTrue(fd >= 0);
                try {
                    Assert.assertEquals(0, Net.connectAddrInfo(fd, addrInfo));
                    Assert.assertEquals(0, Net.configureNonBlocking(fd));
                    rawTls.of(fd);
                } catch (Throwable th) {
                    if (rawTls.isClosed()) {
                        Net.close(fd);
                    }
                    throw th;
                }
                Assert.assertFalse(rawTls.isPeerClosed());
                Assert.assertEquals(-1, rawTls.recv(stateBuf, 16));
                Assert.assertEquals(-1, rawTls.send(stateBuf, 16));
                closePlainPeer.countDown();
                Assert.assertTrue(plainPeerClosed.await(10, TimeUnit.SECONDS));
                TestUtils.assertEventually(() -> Assert.assertTrue(rawTls.isPeerClosed()), 10);
                rawTls.close();
                Assert.assertTrue(rawTls.isPeerClosed());
            } finally {
                Unsafe.free(stateBuf, 16, MemoryTag.NATIVE_DEFAULT);
                closePlainPeer.countDown();
                Net.freeAddrInfo(addrInfo);
                plainServer.close();
                plainThread.join(5_000);
            }
            if (plainError.get() != null) {
                throw new AssertionError("plaintext state server failed", plainError.get());
            }
        }

        // 2. Unsolicited plaintext preservation, split record BUFFER_UNDERFLOW, and truncated record + EOF.
        final AtomicInteger plainCipherLen = new AtomicInteger();
        final AtomicInteger splitFirstLen = new AtomicInteger();
        final AtomicInteger splitSecondLen = new AtomicInteger();
        final AtomicInteger truncLen = new AtomicInteger();
        final CountDownLatch syncConsumed = new CountDownLatch(1);
        final CountDownLatch plainSent = new CountDownLatch(1);
        final CountDownLatch sendSplitFirst = new CountDownLatch(1);
        final CountDownLatch splitFirstSent = new CountDownLatch(1);
        final CountDownLatch sendSplitSecond = new CountDownLatch(1);
        final CountDownLatch splitSecondSent = new CountDownLatch(1);
        final CountDownLatch sendTruncatedAndClose = new CountDownLatch(1);
        final CountDownLatch truncatedSentAndClosed = new CountDownLatch(1);
        final AtomicReference<Throwable> tlsError = new AtomicReference<>();

        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                    raw.getOutputStream().flush();
                    Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                    final byte[] plainCipher = wrapToBytes(engine, "hello-probe".getBytes(StandardCharsets.US_ASCII), netOut);
                    plainCipherLen.set(plainCipher.length);
                    raw.getOutputStream().write(plainCipher);
                    raw.getOutputStream().flush();
                    plainSent.countDown();

                    Assert.assertTrue(sendSplitFirst.await(10, TimeUnit.SECONDS));
                    final byte[] splitCipher = wrapToBytes(engine, "split-ok".getBytes(StandardCharsets.US_ASCII), netOut);
                    final int splitAt = splitCipher.length / 2;
                    splitFirstLen.set(splitAt);
                    splitSecondLen.set(splitCipher.length - splitAt);
                    raw.getOutputStream().write(splitCipher, 0, splitAt);
                    raw.getOutputStream().flush();
                    splitFirstSent.countDown();

                    Assert.assertTrue(sendSplitSecond.await(10, TimeUnit.SECONDS));
                    raw.getOutputStream().write(splitCipher, splitAt, splitCipher.length - splitAt);
                    raw.getOutputStream().flush();
                    splitSecondSent.countDown();

                    Assert.assertTrue(sendTruncatedAndClose.await(10, TimeUnit.SECONDS));
                    // A complete record ahead of the truncated one leaves plaintext in the probe's spill buffer.
                    final byte[] fullCipher = wrapToBytes(engine, "before-trunc".getBytes(StandardCharsets.US_ASCII), netOut);
                    raw.getOutputStream().write(fullCipher);
                    final byte[] truncCipher = wrapToBytes(engine, "trunc-eof".getBytes(StandardCharsets.US_ASCII), netOut);
                    final int half = truncCipher.length / 2;
                    truncLen.set(fullCipher.length + half);
                    raw.getOutputStream().write(truncCipher, 0, half);
                    raw.getOutputStream().flush();
                } catch (Throwable th) {
                    tlsError.compareAndSet(null, th);
                } finally {
                    plainSent.countDown();
                    splitFirstSent.countDown();
                    splitSecondSent.countDown();
                    truncatedSentAndClosed.countDown();
                }
            }, "tls-direct-probe-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final AtomicBoolean isTestConnectionSuppressed = new AtomicBoolean();
            final AtomicInteger recvCalls = new AtomicInteger();
            final NetworkFacade nf = new NetworkFacadeImpl() {
                @Override
                public int recvRaw(long fd, long buffer, int bufferLen) {
                    recvCalls.incrementAndGet();
                    return super.recvRaw(fd, buffer, bufferLen);
                }

                @Override
                public boolean testConnection(long fd, long buffer, int bufferSize) {
                    if (isTestConnectionSuppressed.get()) {
                        return false;
                    }
                    return super.testConnection(fd, buffer, bufferSize);
                }
            };

            try (Socket rawTls = connectRawTlsSocket(port, nf, trustConfig)) {
                Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                syncConsumed.countDown();
                final long fd = rawTls.getFd();

                // Unsolicited plaintext unwrapped by isPeerClosed() stays intact for recv().
                Assert.assertTrue(plainSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(fd, plainCipherLen.get());
                Assert.assertFalse(rawTls.isPeerClosed());
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                Assert.assertEquals("hello-probe", new String(drainExact(rawTls, 11, 64), StandardCharsets.US_ASCII));
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());

                // Partial (split) TLS record with open TCP hits BUFFER_UNDERFLOW (n > 0 then n == 0).
                sendSplitFirst.countDown();
                Assert.assertTrue(splitFirstSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(fd, splitFirstLen.get());
                Assert.assertFalse(rawTls.isPeerClosed());
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());

                sendSplitSecond.countDown();
                Assert.assertTrue(splitSecondSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(fd, splitSecondLen.get());
                Assert.assertEquals("split-ok", new String(drainExact(rawTls, 8, 64), StandardCharsets.US_ASCII));

                // Peer TCP FIN short-circuits via delegate.isPeerClosed() before probeTlsPeerClosed().
                sendTruncatedAndClose.countDown();
                Assert.assertTrue(truncatedSentAndClosed.await(10, TimeUnit.SECONDS));
                TestUtils.assertEventually(() -> Assert.assertTrue(Net.isPeerDisconnected(fd)), 10);
                awaitPeekBytes(fd, truncLen.get());

                final int callsBeforeDelegateEof = recvCalls.get();
                Assert.assertTrue(rawTls.isPeerClosed());
                Assert.assertEquals(callsBeforeDelegateEof, recvCalls.get());

                // Suppressing testConnection forces probeTlsPeerClosed() to read the full record, then the
                // truncated record + EOF, and set isTlsSessionBroken. The broken session drops the probed plaintext.
                isTestConnectionSuppressed.set(true);
                Assert.assertTrue(rawTls.isPeerClosed());
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());
                final int callsAfterBroken = recvCalls.get();
                Assert.assertTrue(callsAfterBroken > callsBeforeDelegateEof);
                // Subsequent isPeerClosed() returns true immediately via isTlsSessionBroken.
                Assert.assertTrue(rawTls.isPeerClosed());
                Assert.assertEquals(callsAfterBroken, recvCalls.get());
                isTestConnectionSuppressed.set(false);

                final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(-1, rawTls.recv(buf, 64));
                    Assert.assertEquals(-1, rawTls.send(buf, 4));
                    rawTls.close();
                    Assert.assertEquals(-1, rawTls.recv(buf, 64));
                    Assert.assertEquals(-1, rawTls.send(buf, 4));
                } finally {
                    Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                syncConsumed.countDown();
                sendSplitFirst.countDown();
                sendSplitSecond.countDown();
                sendTruncatedAndClose.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (tlsError.get() != null) {
                throw new AssertionError("direct probe server failed", tlsError.get());
            }
        }
    }

    private static void assertDirectSocketMaxProbeRecordsCap(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        // 1. Cap exit with unwrapOutputBuffer.position() > 0: 65 tiny 1-byte records leave
        // hasUnprocessedRecordPending == true, while an exact 64-record batch clears it.
        final byte[] expected65 = new byte[65];
        final byte[] expected64 = new byte[64];
        final AtomicInteger totalCipherLen = new AtomicInteger();
        final AtomicInteger batch64CipherLen = new AtomicInteger();
        final CountDownLatch syncConsumed65 = new CountDownLatch(1);
        final CountDownLatch recordsSent = new CountDownLatch(1);
        final CountDownLatch sendBatch64 = new CountDownLatch(1);
        final CountDownLatch batch64Sent = new CountDownLatch(1);
        final CountDownLatch done65 = new CountDownLatch(1);
        final AtomicReference<Throwable> err65 = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                    raw.getOutputStream().flush();
                    Assert.assertTrue(syncConsumed65.await(10, TimeUnit.SECONDS));

                    final ByteBuffer allRecords = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer singleByte = ByteBuffer.allocate(1);
                    for (int i = 0; i < expected65.length; i++) {
                        expected65[i] = (byte) ('a' + (i % 26));
                        singleByte.clear();
                        singleByte.put(expected65[i]);
                        singleByte.flip();
                        Assert.assertEquals(SSLEngineResult.Status.OK, engine.wrap(singleByte, allRecords).getStatus());
                    }
                    allRecords.flip();
                    totalCipherLen.set(allRecords.limit());
                    raw.getOutputStream().write(allRecords.array(), 0, allRecords.limit());
                    raw.getOutputStream().flush();
                    recordsSent.countDown();

                    Assert.assertTrue(sendBatch64.await(10, TimeUnit.SECONDS));
                    allRecords.clear();
                    for (int i = 0; i < expected64.length; i++) {
                        expected64[i] = (byte) ('A' + (i % 26));
                        singleByte.clear();
                        singleByte.put(expected64[i]);
                        singleByte.flip();
                        Assert.assertEquals(SSLEngineResult.Status.OK, engine.wrap(singleByte, allRecords).getStatus());
                    }
                    allRecords.flip();
                    batch64CipherLen.set(allRecords.limit());
                    raw.getOutputStream().write(allRecords.array(), 0, allRecords.limit());
                    raw.getOutputStream().flush();
                    batch64Sent.countDown();
                    done65.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    err65.compareAndSet(null, th);
                } finally {
                    recordsSent.countDown();
                    batch64Sent.countDown();
                }
            }, "tls-max-probe-plaintext-server");
            serverThread.setDaemon(true);
            serverThread.start();

            try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE, trustConfig)) {
                Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                syncConsumed65.countDown();
                Assert.assertTrue(recordsSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(rawTls.getFd(), totalCipherLen.get());

                Assert.assertFalse(rawTls.isPeerClosed());
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                final byte[] first64 = drainExact(rawTls, 64, 64, true);
                // The 65th record keeps hasUnprocessedRecordPending true after draining unwrapOutputBuffer.
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                final byte[] last1 = drainExact(rawTls, 1, 64);
                for (int i = 0; i < 64; i++) {
                    Assert.assertEquals("65-record payload mismatch at offset " + i, expected65[i], first64[i]);
                }
                Assert.assertEquals(expected65[64], last1[0]);
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());

                // An exact 64-record batch drains unwrapInputBuffer completely so the cap exit clears hasUnprocessedRecordPending.
                sendBatch64.countDown();
                Assert.assertTrue(batch64Sent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(rawTls.getFd(), batch64CipherLen.get());

                Assert.assertFalse(rawTls.isPeerClosed());
                Assert.assertTrue(rawTls.isMorePlaintextBuffered());
                Assert.assertArrayEquals(expected64, drainExact(rawTls, expected64.length, 64, true));
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());
            } finally {
                syncConsumed65.countDown();
                sendBatch64.countDown();
                done65.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (err65.get() != null) {
                throw new AssertionError("max probe plaintext server failed", err65.get());
            }
        }

        // 2. Cap exit with unwrapOutputBuffer.position() == 0: 1-byte drips of an incomplete record
        // exhaust MAX_PROBE_RECORDS -> returns true and marks the session broken.
        final AtomicInteger dripCipherLen = new AtomicInteger();
        final CountDownLatch syncConsumedDrip = new CountDownLatch(1);
        final CountDownLatch dripSent = new CountDownLatch(1);
        final CountDownLatch doneDrip = new CountDownLatch(1);
        final AtomicReference<Throwable> errDrip = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                    raw.getOutputStream().flush();
                    Assert.assertTrue(syncConsumedDrip.await(10, TimeUnit.SECONDS));

                    final byte[] cipher = wrapToBytes(engine, "x".repeat(128).getBytes(StandardCharsets.US_ASCII), netOut);
                    dripCipherLen.set(cipher.length);
                    raw.getOutputStream().write(cipher);
                    raw.getOutputStream().flush();
                    dripSent.countDown();
                    doneDrip.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    errDrip.compareAndSet(null, th);
                    dripSent.countDown();
                }
            }, "tls-max-probe-drip-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final AtomicBoolean isDripMode = new AtomicBoolean();
            final NetworkFacade nf = new NetworkFacadeImpl() {
                @Override
                public int recvRaw(long fd, long buffer, int bufferLen) {
                    final int clampedLen = isDripMode.get() ? Math.min(bufferLen, 1) : bufferLen;
                    return super.recvRaw(fd, buffer, clampedLen);
                }
            };

            try (Socket rawTls = connectRawTlsSocket(port, nf, trustConfig)) {
                Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                syncConsumedDrip.countDown();
                Assert.assertTrue(dripSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(rawTls.getFd(), dripCipherLen.get());

                isDripMode.set(true);
                Assert.assertTrue(rawTls.isPeerClosed());
                isDripMode.set(false);
                Assert.assertTrue(rawTls.isPeerClosed());
                Assert.assertFalse(rawTls.isMorePlaintextBuffered());

                final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(-1, rawTls.recv(buf, 64));
                    Assert.assertEquals(-1, rawTls.send(buf, 4));
                } finally {
                    Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                syncConsumedDrip.countDown();
                doneDrip.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (errDrip.get() != null) {
                throw new AssertionError("max probe drip server failed", errDrip.get());
            }
        }
    }

    private static void assertInboundDoneAfterCoalescedPlaintext(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig,
            String payload,
            int recvBufLen
    ) throws Exception {
        final AtomicInteger coalescedLen = new AtomicInteger();
        final CountDownLatch syncConsumed = new CountDownLatch(1);
        final CountDownLatch dataSent = new CountDownLatch(1);
        final CountDownLatch releasePeer = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();

        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                    raw.getOutputStream().flush();
                    Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                    final ByteBuffer plain = ByteBuffer.wrap(payload.getBytes(StandardCharsets.US_ASCII));
                    netOut.clear();
                    while (plain.hasRemaining()) {
                        Assert.assertEquals(SSLEngineResult.Status.OK, engine.wrap(plain, netOut).getStatus());
                    }
                    engine.closeOutbound();
                    final ByteBuffer empty = ByteBuffer.allocate(0);
                    while (!engine.isOutboundDone()) {
                        final SSLEngineResult r = engine.wrap(empty, netOut);
                        if (r.bytesProduced() == 0) {
                            break;
                        }
                    }
                    netOut.flip();
                    coalescedLen.set(netOut.limit());
                    raw.getOutputStream().write(netOut.array(), 0, netOut.limit());
                    raw.getOutputStream().flush();
                    dataSent.countDown();
                    releasePeer.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    dataSent.countDown();
                }
            }, "tls-inbound-done-server");
            serverThread.setDaemon(true);
            serverThread.start();

            try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE, trustConfig)) {
                Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                syncConsumed.countDown();
                Assert.assertTrue(dataSent.await(10, TimeUnit.SECONDS));
                final long fd = rawTls.getFd();
                awaitPeekBytes(fd, coalescedLen.get());

                Assert.assertEquals(payload, new String(drainExact(rawTls, payload.length(), recvBufLen), StandardCharsets.US_ASCII));
                Assert.assertFalse(Net.isPeerDisconnected(fd));

                final long buf = Unsafe.malloc(recvBufLen, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(-1, rawTls.recv(buf, recvBufLen));
                } finally {
                    Unsafe.free(buf, recvBufLen, MemoryTag.NATIVE_DEFAULT);
                }
                Assert.assertFalse(Net.isPeerDisconnected(fd));
            } finally {
                syncConsumed.countDown();
                releasePeer.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("inbound-done server failed", serverError.get());
            }
        }
    }

    private static void assertPeerCloseNotifyReconnects(boolean isPreResolved, boolean isCoalesced) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = createServerSslContext();
            final ClientTlsConfiguration trustConfig = createTrustConfig();

            final AtomicLong firstFd = new AtomicLong(-1L);
            final AtomicInteger testConnCalls = new AtomicInteger();
            final NetworkFacade nf = new NetworkFacadeImpl() {
                @Override
                public long socketTcp(boolean blocking) {
                    final long fd = super.socketTcp(blocking);
                    firstFd.compareAndSet(-1L, fd);
                    return fd;
                }

                @Override
                public boolean testConnection(long fd, long buffer, int bufferSize) {
                    testConnCalls.incrementAndGet();
                    return super.testConnection(fd, buffer, bufferSize);
                }
            };
            final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                @Override
                public boolean fixBrokenConnection() {
                    return !isPreResolved;
                }

                @Override
                public int getConnectTimeout() {
                    return 2_000;
                }

                @Override
                public NetworkFacade getNetworkFacade() {
                    return nf;
                }
            };

            final AtomicInteger accepted = new AtomicInteger();
            final AtomicInteger closeNotifyLen = new AtomicInteger();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            final CountDownLatch firstResponseConsumed = new CountDownLatch(1);
            final CountDownLatch closeNotifySent = new CountDownLatch(1);
            final CountDownLatch releaseConn1 = new CountDownLatch(1);
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                final Thread serverThread = new Thread(() -> {
                    java.net.Socket raw1 = null;
                    try {
                        raw1 = server.accept();
                        accepted.incrementAndGet();
                        final SSLEngine engine1 = serverSsl.createSSLEngine();
                        engine1.setUseClientMode(false);
                        final ByteBuffer netIn1 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn1 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut1 = ByteBuffer.allocate(32 * 1024);
                        runServerHandshake(engine1, raw1.getInputStream(), raw1.getOutputStream(), netIn1, appIn1, netOut1);
                        readTlsHttpHeaders(engine1, raw1.getInputStream(), netIn1, appIn1);
                        // Send 200 OK (without Connection: close) followed by TLS close_notify while holding TCP open.
                        final ByteBuffer rsp1 = ByteBuffer.wrap("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
                        netOut1.clear();
                        while (rsp1.hasRemaining()) {
                            Assert.assertEquals(SSLEngineResult.Status.OK, engine1.wrap(rsp1, netOut1).getStatus());
                        }
                        if (isCoalesced) {
                            engine1.closeOutbound();
                            final ByteBuffer empty = ByteBuffer.allocate(0);
                            while (!engine1.isOutboundDone()) {
                                final SSLEngineResult r = engine1.wrap(empty, netOut1);
                                if (r.bytesProduced() == 0) {
                                    break;
                                }
                            }
                            netOut1.flip();
                            raw1.getOutputStream().write(netOut1.array(), 0, netOut1.limit());
                            raw1.getOutputStream().flush();
                        } else {
                            netOut1.flip();
                            raw1.getOutputStream().write(netOut1.array(), 0, netOut1.limit());
                            raw1.getOutputStream().flush();
                            Assert.assertTrue(firstResponseConsumed.await(10, TimeUnit.SECONDS));

                            netOut1.clear();
                            engine1.closeOutbound();
                            final ByteBuffer empty = ByteBuffer.allocate(0);
                            while (!engine1.isOutboundDone()) {
                                final SSLEngineResult r = engine1.wrap(empty, netOut1);
                                if (r.bytesProduced() == 0) {
                                    break;
                                }
                            }
                            netOut1.flip();
                            Assert.assertTrue(netOut1.limit() > 0);
                            closeNotifyLen.set(netOut1.limit());
                            raw1.getOutputStream().write(netOut1.array(), 0, netOut1.limit());
                            raw1.getOutputStream().flush();
                            closeNotifySent.countDown();
                        }

                        try (java.net.Socket raw2 = server.accept()) {
                            accepted.incrementAndGet();
                            final SSLEngine engine2 = serverSsl.createSSLEngine();
                            engine2.setUseClientMode(false);
                            final ByteBuffer netIn2 = ByteBuffer.allocate(32 * 1024);
                            final ByteBuffer appIn2 = ByteBuffer.allocate(32 * 1024);
                            final ByteBuffer netOut2 = ByteBuffer.allocate(32 * 1024);
                            runServerHandshake(engine2, raw2.getInputStream(), raw2.getOutputStream(), netIn2, appIn2, netOut2);
                            readTlsHttpHeaders(engine2, raw2.getInputStream(), netIn2, appIn2);
                            final ByteBuffer rsp2 = ByteBuffer.wrap("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII));
                            netOut2.clear();
                            while (rsp2.hasRemaining()) {
                                Assert.assertEquals(SSLEngineResult.Status.OK, engine2.wrap(rsp2, netOut2).getStatus());
                            }
                            netOut2.flip();
                            raw2.getOutputStream().write(netOut2.array(), 0, netOut2.limit());
                            raw2.getOutputStream().flush();
                        }
                        releaseConn1.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                        closeNotifySent.countDown();
                    } finally {
                        if (raw1 != null) {
                            try {
                                raw1.close();
                            } catch (IOException ignored) {
                            }
                        }
                    }
                }, "tls-close-notify-server");
                serverThread.setDaemon(true);
                serverThread.start();

                final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                Assert.assertNotEquals(-1L, addrInfo);
                try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig);
                     DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                    if (isPreResolved) {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                    }
                    final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                    h1.await(2_000);
                    TestUtils.drainHttpResponse(h1.getResponse(), body);
                    Assert.assertEquals("ok", Utf8s.toString(body));
                    Assert.assertEquals(1, accepted.get());
                    Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                    if (!isCoalesced) {
                        firstResponseConsumed.countDown();
                        Assert.assertTrue("server never sent separate close_notify", closeNotifySent.await(10, TimeUnit.SECONDS));
                        awaitPeekBytes(firstFd.get(), closeNotifyLen.get());
                        Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));
                    }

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
                    if (isCoalesced) {
                        Assert.assertEquals(0, testConnCalls.get());
                    } else {
                        Assert.assertTrue(testConnCalls.get() >= 1);
                    }
                } finally {
                    firstResponseConsumed.countDown();
                    releaseConn1.countDown();
                    Net.freeAddrInfo(addrInfo);
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("close_notify server failed", serverError.get());
                }
            }
        });
    }

    private static void assertPreHeaderCloseNotifyThrowsPeerDisconnect(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final AtomicLong capturedFd = new AtomicLong(-1L);
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                capturedFd.compareAndSet(-1L, fd);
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

        final CountDownLatch releasePeer = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    readTlsHttpHeaders(engine, raw.getInputStream(), netIn, appIn);

                    engine.closeOutbound();
                    netOut.clear();
                    final ByteBuffer empty = ByteBuffer.allocate(0);
                    while (!engine.isOutboundDone()) {
                        final SSLEngineResult r = engine.wrap(empty, netOut);
                        if (r.bytesProduced() == 0) {
                            break;
                        }
                    }
                    netOut.flip();
                    raw.getOutputStream().write(netOut.array(), 0, netOut.limit());
                    raw.getOutputStream().flush();
                    releasePeer.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                }
            }, "tls-pre-header-close-notify-server");
            serverThread.setDaemon(true);
            serverThread.start();

            try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig)) {
                try {
                    client.newRequest("localhost", port).GET().url("/close-before-headers").send(2_000).await(2_000);
                    Assert.fail("expected peer disconnect on pre-header close_notify");
                } catch (HttpClientException expected) {
                    Assert.assertFalse(expected.isTimeout());
                    Assert.assertFalse(expected.isStopped());
                    Assert.assertTrue(expected.isPeerDisconnect());
                    TestUtils.assertContains(expected.getMessage(), "peer disconnect");
                    Assert.assertFalse(Net.isPeerDisconnected(capturedFd.get()));
                }
                client.disconnect();
            } finally {
                releasePeer.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("pre-header close_notify server failed", serverError.get());
            }
        }
    }

    private static void assertProbeBrokenExitDropsPlaintext(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig,
            SSLEngineResult.HandshakeStatus brokenStatus,
            int brokenConsumed
    ) throws Exception {
        final CountDownLatch sendProbeBytes = new CountDownLatch(1);
        final CountDownLatch probeBytesSent = new CountDownLatch(1);
        final CountDownLatch clientDone = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();

        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    engine.setEnabledProtocols(new String[]{"TLSv1.2"});
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    Assert.assertTrue(sendProbeBytes.await(10, TimeUnit.SECONDS));
                    // The client's scripted engine never decodes these bytes; they only make the socket readable.
                    raw.getOutputStream().write(new byte[]{1, 2});
                    raw.getOutputStream().flush();
                    probeBytesSent.countDown();
                    clientDone.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                } finally {
                    probeBytesSent.countDown();
                }
            }, "tls-probe-broken-exit-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
            try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE, trustConfig)) {
                final Field engineField = rawTls.getClass().getDeclaredField("sslEngine");
                engineField.setAccessible(true);
                final ScriptedUnwrapSslEngine scripted = new ScriptedUnwrapSslEngine(
                        (SSLEngine) engineField.get(rawTls),
                        brokenStatus,
                        brokenConsumed
                );
                engineField.set(rawTls, scripted);
                sendProbeBytes.countDown();
                Assert.assertTrue(probeBytesSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(rawTls.getFd(), 2);

                // The first unwrap leaves plaintext in the spill buffer; the second reports the scripted state.
                Assert.assertTrue(rawTls.isPeerClosed());
                Assert.assertEquals(2, scripted.unwrapCalls);
                Assert.assertFalse("broken session must drop probed plaintext", rawTls.isMorePlaintextBuffered());
                Assert.assertEquals(-1, rawTls.recv(buf, 64));
                Assert.assertEquals(2, scripted.unwrapCalls);
            } finally {
                Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                sendProbeBytes.countDown();
                clientDone.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("probe broken exit server failed", serverError.get());
            }
        }
    }

    private static void assertSplitRecordRecv(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig,
            String rec1,
            String rec2,
            int recvBufLen
    ) throws Exception {
        final AtomicInteger firstBatchLen = new AtomicInteger();
        final AtomicInteger secondBatchLen = new AtomicInteger();
        final CountDownLatch syncConsumed = new CountDownLatch(1);
        final CountDownLatch firstPartSent = new CountDownLatch(1);
        final CountDownLatch sendSecondPart = new CountDownLatch(1);
        final CountDownLatch secondPartSent = new CountDownLatch(1);
        final CountDownLatch releasePeer = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();

        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    raw.getOutputStream().write(wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                    raw.getOutputStream().flush();
                    Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                    final byte[] cipher1 = wrapToBytes(engine, rec1.getBytes(StandardCharsets.US_ASCII), netOut);
                    final byte[] cipher2 = wrapToBytes(engine, rec2.getBytes(StandardCharsets.US_ASCII), netOut);
                    final int splitAt = cipher2.length / 2;
                    Assert.assertTrue(splitAt > 0 && splitAt < cipher2.length);

                    final byte[] firstBatch = new byte[cipher1.length + splitAt];
                    System.arraycopy(cipher1, 0, firstBatch, 0, cipher1.length);
                    System.arraycopy(cipher2, 0, firstBatch, cipher1.length, splitAt);
                    firstBatchLen.set(firstBatch.length);
                    secondBatchLen.set(cipher2.length - splitAt);
                    raw.getOutputStream().write(firstBatch);
                    raw.getOutputStream().flush();
                    firstPartSent.countDown();

                    Assert.assertTrue(sendSecondPart.await(10, TimeUnit.SECONDS));
                    raw.getOutputStream().write(cipher2, splitAt, cipher2.length - splitAt);
                    raw.getOutputStream().flush();
                    secondPartSent.countDown();
                    releasePeer.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    firstPartSent.countDown();
                    secondPartSent.countDown();
                }
            }, "tls-split-record-server");
            serverThread.setDaemon(true);
            serverThread.start();

            try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE, trustConfig)) {
                Assert.assertEquals("!", new String(drainExact(rawTls, 1, 64), StandardCharsets.US_ASCII));
                syncConsumed.countDown();
                final long fd = rawTls.getFd();

                Assert.assertTrue(firstPartSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(fd, firstBatchLen.get());
                Assert.assertEquals(rec1, new String(drainExact(rawTls, rec1.length(), recvBufLen), StandardCharsets.US_ASCII));

                // Remaining bytes form an incomplete TLS record: recv() must return 0 (BUFFER_UNDERFLOW).
                final long buf = Unsafe.malloc(recvBufLen, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(0, rawTls.recv(buf, recvBufLen));
                } finally {
                    Unsafe.free(buf, recvBufLen, MemoryTag.NATIVE_DEFAULT);
                }

                sendSecondPart.countDown();
                Assert.assertTrue(secondPartSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(fd, secondBatchLen.get());
                Assert.assertEquals(rec2, new String(drainExact(rawTls, rec2.length(), recvBufLen), StandardCharsets.US_ASCII));
            } finally {
                syncConsumed.countDown();
                sendSecondPart.countDown();
                releasePeer.countDown();
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("split-record server failed", serverError.get());
            }
        }
    }

    private static void assertTls12HelloRequestOnIdleReconnects(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final AtomicLong firstFd = new AtomicLong(-1L);
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                firstFd.compareAndSet(-1L, fd);
                return fd;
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
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };

        final AtomicInteger accepted = new AtomicInteger();
        final AtomicInteger helloReqLen = new AtomicInteger();
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        final CountDownLatch firstResponseConsumed = new CountDownLatch(1);
        final CountDownLatch helloReqSent = new CountDownLatch(1);
        final CountDownLatch releaseConn1 = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                java.net.Socket raw1 = null;
                try {
                    raw1 = server.accept();
                    accepted.incrementAndGet();
                    final SSLEngine engine1 = serverSsl.createSSLEngine();
                    engine1.setUseClientMode(false);
                    engine1.setEnabledProtocols(new String[]{"TLSv1.2"});
                    final ByteBuffer netIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut1 = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine1, raw1.getInputStream(), raw1.getOutputStream(), netIn1, appIn1, netOut1);
                    readTlsHttpHeaders(engine1, raw1.getInputStream(), netIn1, appIn1);
                    raw1.getOutputStream().write(wrapToBytes(
                            engine1,
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII),
                            netOut1
                    ));
                    raw1.getOutputStream().flush();

                    Assert.assertTrue(firstResponseConsumed.await(10, TimeUnit.SECONDS));
                    engine1.beginHandshake();
                    netOut1.clear();
                    final SSLEngineResult r = engine1.wrap(ByteBuffer.allocate(0), netOut1);
                    Assert.assertEquals(SSLEngineResult.Status.OK, r.getStatus());
                    netOut1.flip();
                    Assert.assertTrue(netOut1.limit() > 0);
                    helloReqLen.set(netOut1.limit());
                    raw1.getOutputStream().write(netOut1.array(), 0, netOut1.limit());
                    raw1.getOutputStream().flush();
                    helloReqSent.countDown();

                    try (java.net.Socket raw2 = server.accept()) {
                        accepted.incrementAndGet();
                        final SSLEngine engine2 = serverSsl.createSSLEngine();
                        engine2.setUseClientMode(false);
                        engine2.setEnabledProtocols(new String[]{"TLSv1.2"});
                        final ByteBuffer netIn2 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn2 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut2 = ByteBuffer.allocate(32 * 1024);
                        runServerHandshake(engine2, raw2.getInputStream(), raw2.getOutputStream(), netIn2, appIn2, netOut2);
                        readTlsHttpHeaders(engine2, raw2.getInputStream(), netIn2, appIn2);
                        raw2.getOutputStream().write(wrapToBytes(
                                engine2,
                                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII),
                                netOut2
                        ));
                        raw2.getOutputStream().flush();
                    }
                    releaseConn1.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    helloReqSent.countDown();
                } finally {
                    if (raw1 != null) {
                        try {
                            raw1.close();
                        } catch (IOException ignored) {
                        }
                    }
                }
            }, "tls12-hello-request-idle-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig);
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                h1.await(2_000);
                TestUtils.drainHttpResponse(h1.getResponse(), body);
                Assert.assertEquals("ok", Utf8s.toString(body));
                Assert.assertEquals(1, accepted.get());
                firstResponseConsumed.countDown();

                Assert.assertTrue("server never sent TLS 1.2 HelloRequest", helloReqSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(firstFd.get(), helloReqLen.get());
                Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                body.clear();
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                h2.await(2_000);
                TestUtils.drainHttpResponse(h2.getResponse(), body);
                Assert.assertEquals("ok2", Utf8s.toString(body));
                Assert.assertEquals(2, accepted.get());
                Assert.assertFalse(client.isConnectionReused());
            } finally {
                firstResponseConsumed.countDown();
                releaseConn1.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("TLS 1.2 HelloRequest server failed", serverError.get());
            }
        }
    }

    private static void assertTls13KeyUpdateOnIdle(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig,
            int injectedProbeSendResult
    ) throws Exception {
        final boolean isExpectingReconnect = injectedProbeSendResult != Integer.MIN_VALUE;
        final AtomicLong firstFd = new AtomicLong(-1L);
        final AtomicInteger pendingSendResult = new AtomicInteger(Integer.MIN_VALUE);
        final AtomicBoolean isInjectConsumed = new AtomicBoolean();
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                final int injected = pendingSendResult.get();
                if (injected != Integer.MIN_VALUE && fd == firstFd.get()) {
                    pendingSendResult.set(Integer.MIN_VALUE);
                    isInjectConsumed.set(true);
                    return injected;
                }
                return super.sendRaw(fd, buffer, bufferLen);
            }

            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                firstFd.compareAndSet(-1L, fd);
                return fd;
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
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };

        final AtomicInteger accepted = new AtomicInteger();
        final AtomicInteger keyUpdateLen = new AtomicInteger();
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        final CountDownLatch firstResponseConsumed = new CountDownLatch(1);
        final CountDownLatch keyUpdateSent = new CountDownLatch(1);
        final CountDownLatch releaseConn1 = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                java.net.Socket raw1 = null;
                try {
                    raw1 = server.accept();
                    accepted.incrementAndGet();
                    final SSLEngine engine1 = serverSsl.createSSLEngine();
                    engine1.setUseClientMode(false);
                    engine1.setEnabledProtocols(new String[]{"TLSv1.3"});
                    final ByteBuffer netIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut1 = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine1, raw1.getInputStream(), raw1.getOutputStream(), netIn1, appIn1, netOut1);
                    readTlsHttpHeaders(engine1, raw1.getInputStream(), netIn1, appIn1);
                    raw1.getOutputStream().write(wrapToBytes(
                            engine1,
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII),
                            netOut1
                    ));
                    raw1.getOutputStream().flush();

                    Assert.assertTrue(firstResponseConsumed.await(10, TimeUnit.SECONDS));
                    engine1.beginHandshake();
                    netOut1.clear();
                    final SSLEngineResult r = engine1.wrap(ByteBuffer.allocate(0), netOut1);
                    Assert.assertEquals(SSLEngineResult.Status.OK, r.getStatus());
                    netOut1.flip();
                    Assert.assertTrue(netOut1.limit() > 0);
                    keyUpdateLen.set(netOut1.limit());
                    raw1.getOutputStream().write(netOut1.array(), 0, netOut1.limit());
                    raw1.getOutputStream().flush();
                    keyUpdateSent.countDown();

                    if (isExpectingReconnect) {
                        try (java.net.Socket raw2 = server.accept()) {
                            accepted.incrementAndGet();
                            final SSLEngine engine2 = serverSsl.createSSLEngine();
                            engine2.setUseClientMode(false);
                            engine2.setEnabledProtocols(new String[]{"TLSv1.3"});
                            final ByteBuffer netIn2 = ByteBuffer.allocate(32 * 1024);
                            final ByteBuffer appIn2 = ByteBuffer.allocate(32 * 1024);
                            final ByteBuffer netOut2 = ByteBuffer.allocate(32 * 1024);
                            runServerHandshake(engine2, raw2.getInputStream(), raw2.getOutputStream(), netIn2, appIn2, netOut2);
                            readTlsHttpHeaders(engine2, raw2.getInputStream(), netIn2, appIn2);
                            raw2.getOutputStream().write(wrapToBytes(
                                    engine2,
                                    "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII),
                                    netOut2
                            ));
                            raw2.getOutputStream().flush();
                        }
                        releaseConn1.await(10, TimeUnit.SECONDS);
                    } else {
                        readTlsHttpHeaders(engine1, raw1.getInputStream(), netIn1, appIn1);
                        raw1.getOutputStream().write(wrapToBytes(
                                engine1,
                                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII),
                                netOut1
                        ));
                        raw1.getOutputStream().flush();
                        releaseConn1.await(10, TimeUnit.SECONDS);
                    }
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    keyUpdateSent.countDown();
                } finally {
                    if (raw1 != null) {
                        try {
                            raw1.close();
                        } catch (IOException ignored) {
                        }
                    }
                }
            }, "tls13-key-update-idle-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig);
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                h1.await(2_000);
                TestUtils.drainHttpResponse(h1.getResponse(), body);
                Assert.assertEquals("ok", Utf8s.toString(body));
                Assert.assertEquals(1, accepted.get());
                firstResponseConsumed.countDown();

                Assert.assertTrue("server never sent TLS 1.3 KeyUpdate", keyUpdateSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(firstFd.get(), keyUpdateLen.get());
                Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                body.clear();
                if (isExpectingReconnect) {
                    pendingSendResult.set(injectedProbeSendResult);
                }
                try {
                    client.connect("localhost", port, addrInfo, 2_000, 2_000);
                } finally {
                    pendingSendResult.set(Integer.MIN_VALUE);
                }
                if (isExpectingReconnect) {
                    Assert.assertTrue("expected KeyUpdate wrap flush during connect probe", isInjectConsumed.get());
                }
                final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                h2.await(2_000);
                TestUtils.drainHttpResponse(h2.getResponse(), body);
                Assert.assertEquals("ok2", Utf8s.toString(body));
                Assert.assertEquals(isExpectingReconnect ? 2 : 1, accepted.get());
                Assert.assertEquals(!isExpectingReconnect, client.isConnectionReused());
            } finally {
                firstResponseConsumed.countDown();
                releaseConn1.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("TLS 1.3 KeyUpdate server failed", serverError.get());
            }
        }
    }

    private static void assertTls13NewSessionTicketOnIdleReuses(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final AtomicLong firstFd = new AtomicLong(-1L);
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                firstFd.compareAndSet(-1L, fd);
                return fd;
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
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };

        final AtomicInteger accepted = new AtomicInteger();
        final AtomicInteger ticketLen = new AtomicInteger();
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        final CountDownLatch clientConnected = new CountDownLatch(1);
        final CountDownLatch ticketSent = new CountDownLatch(1);
        final CountDownLatch releaseConn = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    accepted.incrementAndGet();
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    engine.setEnabledProtocols(new String[]{"TLSv1.3"});
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    final byte[] ticket = runServerHandshakeCapturingTicket(
                            engine,
                            raw.getInputStream(),
                            raw.getOutputStream(),
                            netIn,
                            appIn,
                            netOut
                    );
                    Assert.assertNotNull("expected TLS 1.3 NewSessionTicket", ticket);
                    Assert.assertTrue(ticket.length > 0);
                    Assert.assertTrue(clientConnected.await(10, TimeUnit.SECONDS));

                    ticketLen.set(ticket.length);
                    raw.getOutputStream().write(ticket);
                    raw.getOutputStream().flush();
                    ticketSent.countDown();

                    readTlsHttpHeaders(engine, raw.getInputStream(), netIn, appIn);
                    raw.getOutputStream().write(wrapToBytes(
                            engine,
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII),
                            netOut
                    ));
                    raw.getOutputStream().flush();

                    readTlsHttpHeaders(engine, raw.getInputStream(), netIn, appIn);
                    raw.getOutputStream().write(wrapToBytes(
                            engine,
                            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII),
                            netOut
                    ));
                    raw.getOutputStream().flush();
                    releaseConn.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    ticketSent.countDown();
                }
            }, "tls13-nst-idle-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig);
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                clientConnected.countDown();

                Assert.assertTrue("server never sent NewSessionTicket", ticketSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(firstFd.get(), ticketLen.get());
                Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                // Probe drains the TLS 1.3 NewSessionTicket without reconnecting.
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                Assert.assertFalse(client.isConnectionReused());
                final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                h1.await(2_000);
                TestUtils.drainHttpResponse(h1.getResponse(), body);
                Assert.assertEquals("ok", Utf8s.toString(body));
                Assert.assertEquals(1, accepted.get());

                body.clear();
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                Assert.assertTrue(client.isConnectionReused());
                final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                h2.await(2_000);
                TestUtils.drainHttpResponse(h2.getResponse(), body);
                Assert.assertEquals("ok2", Utf8s.toString(body));
                Assert.assertEquals(1, accepted.get());
            } finally {
                clientConnected.countDown();
                releaseConn.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("TLS 1.3 NewSessionTicket server failed", serverError.get());
            }
        }
    }

    private static void assertTruncatedRecordEofThrowsPeerDisconnect(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                try (java.net.Socket raw = server.accept()) {
                    final SSLEngine engine = serverSsl.createSSLEngine();
                    engine.setUseClientMode(false);
                    final ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                    readTlsHttpHeaders(engine, raw.getInputStream(), netIn, appIn);

                    final byte[] fullRecord = wrapToBytes(
                            engine,
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII),
                            netOut
                    );
                    raw.getOutputStream().write(fullRecord, 0, fullRecord.length / 2);
                    raw.getOutputStream().flush();
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                }
            }, "tls-truncated-eof-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                @Override
                public int getConnectTimeout() {
                    return 2_000;
                }
            };
            try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig)) {
                try {
                    client.newRequest("localhost", port).GET().url("/truncated").send(2_000).await(5_000);
                    Assert.fail("expected peer disconnect on truncated post-handshake record + EOF");
                } catch (HttpClientException expected) {
                    Assert.assertFalse(expected.isTimeout());
                    Assert.assertFalse(expected.isStopped());
                    Assert.assertTrue(expected.isPeerDisconnect());
                    TestUtils.assertContains(expected.getMessage(), "peer disconnect");
                }
                client.disconnect();
            } finally {
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("truncated record server failed", serverError.get());
            }
        }
    }

    private static void assertUnsolicited408OnIdleTlsReconnects(
            SSLContext serverSsl,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final AtomicLong firstFd = new AtomicLong(-1L);
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public long socketTcp(boolean blocking) {
                final long fd = super.socketTcp(blocking);
                firstFd.compareAndSet(-1L, fd);
                return fd;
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
            public NetworkFacade getNetworkFacade() {
                return nf;
            }
        };

        final AtomicInteger accepted = new AtomicInteger();
        final AtomicInteger unsolicitedLen = new AtomicInteger();
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        final CountDownLatch firstResponseConsumed = new CountDownLatch(1);
        final CountDownLatch unsolicitedSent = new CountDownLatch(1);
        final CountDownLatch releaseConn1 = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            final int port = server.getLocalPort();
            final Thread serverThread = new Thread(() -> {
                java.net.Socket raw1 = null;
                try {
                    raw1 = server.accept();
                    accepted.incrementAndGet();
                    final SSLEngine engine1 = serverSsl.createSSLEngine();
                    engine1.setUseClientMode(false);
                    final ByteBuffer netIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer appIn1 = ByteBuffer.allocate(32 * 1024);
                    final ByteBuffer netOut1 = ByteBuffer.allocate(32 * 1024);
                    runServerHandshake(engine1, raw1.getInputStream(), raw1.getOutputStream(), netIn1, appIn1, netOut1);
                    readTlsHttpHeaders(engine1, raw1.getInputStream(), netIn1, appIn1);
                    raw1.getOutputStream().write(wrapToBytes(
                            engine1,
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII),
                            netOut1
                    ));
                    raw1.getOutputStream().flush();

                    Assert.assertTrue(firstResponseConsumed.await(10, TimeUnit.SECONDS));
                    final byte[] rsp408 = wrapToBytes(
                            engine1,
                            "HTTP/1.1 408 Request Timeout\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.US_ASCII),
                            netOut1
                    );
                    unsolicitedLen.set(rsp408.length);
                    raw1.getOutputStream().write(rsp408);
                    raw1.getOutputStream().flush();
                    unsolicitedSent.countDown();

                    try (java.net.Socket raw2 = server.accept()) {
                        accepted.incrementAndGet();
                        final SSLEngine engine2 = serverSsl.createSSLEngine();
                        engine2.setUseClientMode(false);
                        final ByteBuffer netIn2 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer appIn2 = ByteBuffer.allocate(32 * 1024);
                        final ByteBuffer netOut2 = ByteBuffer.allocate(32 * 1024);
                        runServerHandshake(engine2, raw2.getInputStream(), raw2.getOutputStream(), netIn2, appIn2, netOut2);
                        readTlsHttpHeaders(engine2, raw2.getInputStream(), netIn2, appIn2);
                        raw2.getOutputStream().write(wrapToBytes(
                                engine2,
                                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok2".getBytes(StandardCharsets.US_ASCII),
                                netOut2
                        ));
                        raw2.getOutputStream().flush();
                    }
                    releaseConn1.await(10, TimeUnit.SECONDS);
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                    unsolicitedSent.countDown();
                } finally {
                    if (raw1 != null) {
                        try {
                            raw1.close();
                        } catch (IOException ignored) {
                        }
                    }
                }
            }, "tls-unsolicited-408-server");
            serverThread.setDaemon(true);
            serverThread.start();

            final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
            Assert.assertNotEquals(-1L, addrInfo);
            try (HttpClient client = HttpClientFactory.newTlsInstance(cfg, trustConfig);
                 DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                h1.await(2_000);
                TestUtils.drainHttpResponse(h1.getResponse(), body);
                Assert.assertEquals("ok", Utf8s.toString(body));
                Assert.assertEquals(1, accepted.get());
                firstResponseConsumed.countDown();

                Assert.assertTrue("server never sent unsolicited 408", unsolicitedSent.await(10, TimeUnit.SECONDS));
                awaitPeekBytes(firstFd.get(), unsolicitedLen.get());
                Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                body.clear();
                client.connect("localhost", port, addrInfo, 2_000, 2_000);
                final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                h2.await(2_000);
                Assert.assertTrue(Utf8s.equalsAscii("200", h2.getStatusCode()));
                TestUtils.drainHttpResponse(h2.getResponse(), body);
                Assert.assertEquals("ok2", Utf8s.toString(body));
                Assert.assertEquals(2, accepted.get());
                Assert.assertFalse(client.isConnectionReused());
            } finally {
                firstResponseConsumed.countDown();
                releaseConn1.countDown();
                Net.freeAddrInfo(addrInfo);
                server.close();
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("unsolicited 408 server failed", serverError.get());
            }
        }
    }

    private static void awaitPeekBytes(long fd, int expectedBytes) throws Exception {
        final long buf = Unsafe.malloc(expectedBytes, MemoryTag.NATIVE_DEFAULT);
        try {
            TestUtils.assertEventually(() -> {
                final int n = Net.peek(fd, buf, expectedBytes);
                Assert.assertTrue("expected at least " + expectedBytes + " bytes ready, peeked " + n, n >= expectedBytes);
            }, 10);
        } finally {
            Unsafe.free(buf, expectedBytes, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static Socket connectRawTlsSocket(
            int port,
            NetworkFacade nf,
            ClientTlsConfiguration trustConfig
    ) throws Exception {
        final Socket rawTls = new JavaTlsClientSocketFactory(trustConfig).newInstance(nf, LOG);
        final long fd = nf.socketTcp(true);
        Assert.assertTrue(fd >= 0);
        boolean isOwned = false;
        final long addrInfo = Net.getAddrInfo("127.0.0.1", port);
        Assert.assertNotEquals(-1L, addrInfo);
        try {
            Assert.assertEquals(0, nf.connectAddrInfo(fd, addrInfo));
            Assert.assertEquals(0, nf.configureNonBlocking(fd));
            rawTls.of(fd);
            isOwned = true;
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            rawTls.startTlsSession("localhost", ioOperation -> {
                if (System.nanoTime() >= deadline) {
                    Assert.fail("TLS handshake timed out");
                }
                Os.pause();
            });
            return rawTls;
        } catch (Throwable th) {
            if (isOwned) {
                rawTls.close();
            } else {
                nf.close(fd);
            }
            throw th;
        } finally {
            Net.freeAddrInfo(addrInfo);
        }
    }

    private static SSLContext createServerSslContext() throws Exception {
        final KeyStore ks = KeyStore.getInstance("JKS");
        try (InputStream is = JavaTlsClientSocketTest.class.getResourceAsStream("/keystore/server.keystore")) {
            Assert.assertNotNull(is);
            ks.load(is, "questdb".toCharArray());
        }
        final KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, "questdb".toCharArray());
        final SSLContext serverSsl = SSLContext.getInstance("TLS");
        serverSsl.init(kmf.getKeyManagers(), null, null);
        return serverSsl;
    }

    private static ClientTlsConfiguration createTrustConfig() {
        return new ClientTlsConfiguration(
                "classpath:/keystore/server.keystore",
                "questdb".toCharArray(),
                ClientTlsConfiguration.TLS_VALIDATION_MODE_FULL
        );
    }

    private static byte[] drainExact(Socket rawTls, int expectedLen, int recvBufLen) {
        return drainExact(rawTls, expectedLen, recvBufLen, false);
    }

    private static byte[] drainExact(Socket rawTls, int expectedLen, int recvBufLen, boolean isClampRead) {
        final byte[] out = new byte[expectedLen];
        final long buf = Unsafe.malloc(recvBufLen, MemoryTag.NATIVE_DEFAULT);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            int received = 0;
            while (received < expectedLen) {
                final int readLen = isClampRead ? Math.min(recvBufLen, expectedLen - received) : recvBufLen;
                final int n = rawTls.recv(buf, readLen);
                if (n == 0) {
                    if (System.nanoTime() >= deadline) {
                        Assert.fail("timed out draining TLS socket [received=" + received + ", expected=" + expectedLen + ']');
                    }
                    Os.pause();
                    continue;
                }
                Assert.assertTrue("unexpected recv error: " + n, n > 0);
                Assert.assertTrue(
                        "received more bytes than expected [received=" + (received + n) + ", expected=" + expectedLen + ']',
                        received + n <= expectedLen
                );
                for (int i = 0; i < n; i++) {
                    out[received++] = Unsafe.getByte(buf + i);
                }
            }
            return out;
        } finally {
            Unsafe.free(buf, recvBufLen, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void drainTlsRecord(InputStream in) throws IOException {
        final byte[] header = in.readNBytes(5);
        if (header.length < 5) {
            return;
        }
        final int recordLen = ((header[3] & 0xFF) << 8) | (header[4] & 0xFF);
        in.readNBytes(recordLen);
    }

    private static void readTlsHttpHeaders(SSLEngine engine, InputStream in, ByteBuffer netIn, ByteBuffer appIn) throws Exception {
        final StringBuilder sb = new StringBuilder();
        final byte[] tmp = new byte[4096];
        while (sb.indexOf("\r\n\r\n") < 0) {
            netIn.flip();
            while (netIn.hasRemaining()) {
                appIn.clear();
                final SSLEngineResult r = engine.unwrap(netIn, appIn);
                if (r.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                    Runnable task;
                    while ((task = engine.getDelegatedTask()) != null) {
                        task.run();
                    }
                }
                appIn.flip();
                while (appIn.hasRemaining()) {
                    sb.append((char) appIn.get());
                }
                if (r.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                    break;
                }
            }
            netIn.compact();
            if (sb.indexOf("\r\n\r\n") >= 0) {
                return;
            }
            final int n = in.read(tmp);
            if (n < 0) {
                throw new IOException("unexpected EOF reading TLS HTTP headers");
            }
            netIn.put(tmp, 0, n);
        }
    }

    private static void runServerHandshake(
            SSLEngine engine,
            InputStream in,
            OutputStream out,
            ByteBuffer netIn,
            ByteBuffer appIn,
            ByteBuffer netOut
    ) throws Exception {
        engine.beginHandshake();
        final ByteBuffer empty = ByteBuffer.allocate(0);
        final byte[] tmp = new byte[4096];
        SSLEngineResult.HandshakeStatus hs = engine.getHandshakeStatus();
        while (hs != SSLEngineResult.HandshakeStatus.FINISHED && hs != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
            switch (hs) {
                case NEED_TASK -> {
                    Runnable task;
                    while ((task = engine.getDelegatedTask()) != null) {
                        task.run();
                    }
                    hs = engine.getHandshakeStatus();
                }
                case NEED_WRAP -> {
                    netOut.clear();
                    final SSLEngineResult r = engine.wrap(empty, netOut);
                    hs = r.getHandshakeStatus();
                    netOut.flip();
                    if (netOut.hasRemaining()) {
                        out.write(netOut.array(), 0, netOut.limit());
                        out.flush();
                    }
                }
                case NEED_UNWRAP -> {
                    netIn.flip();
                    final SSLEngineResult r = engine.unwrap(netIn, appIn);
                    netIn.compact();
                    hs = r.getHandshakeStatus();
                    if (r.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                        final int n = in.read(tmp);
                        if (n < 0) {
                            throw new IOException("unexpected EOF during TLS server handshake");
                        }
                        netIn.put(tmp, 0, n);
                    }
                }
                default -> throw new AssertionError("unexpected handshake status: " + hs);
            }
        }
    }

    private static byte[] runServerHandshakeCapturingTicket(
            SSLEngine engine,
            InputStream in,
            OutputStream out,
            ByteBuffer netIn,
            ByteBuffer appIn,
            ByteBuffer netOut
    ) throws Exception {
        engine.beginHandshake();
        final ByteBuffer empty = ByteBuffer.allocate(0);
        final byte[] tmp = new byte[4096];
        byte[] postHandshakeTicket = null;
        SSLEngineResult.HandshakeStatus hs = engine.getHandshakeStatus();
        while (hs != SSLEngineResult.HandshakeStatus.FINISHED && hs != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
            switch (hs) {
                case NEED_TASK -> {
                    Runnable task;
                    while ((task = engine.getDelegatedTask()) != null) {
                        task.run();
                    }
                    hs = engine.getHandshakeStatus();
                }
                case NEED_WRAP -> {
                    netOut.clear();
                    final SSLEngineResult r = engine.wrap(empty, netOut);
                    hs = r.getHandshakeStatus();
                    netOut.flip();
                    if (netOut.hasRemaining()) {
                        if (hs == SSLEngineResult.HandshakeStatus.FINISHED || hs == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
                            postHandshakeTicket = new byte[netOut.limit()];
                            netOut.get(postHandshakeTicket);
                        } else {
                            out.write(netOut.array(), 0, netOut.limit());
                            out.flush();
                        }
                    }
                }
                case NEED_UNWRAP -> {
                    netIn.flip();
                    final SSLEngineResult r = engine.unwrap(netIn, appIn);
                    netIn.compact();
                    hs = r.getHandshakeStatus();
                    if (r.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                        final int n = in.read(tmp);
                        if (n < 0) {
                            throw new IOException("unexpected EOF during TLS server handshake");
                        }
                        netIn.put(tmp, 0, n);
                    }
                }
                default -> throw new AssertionError("unexpected handshake status: " + hs);
            }
        }
        return postHandshakeTicket;
    }

    private static byte[] wrapToBytes(SSLEngine engine, byte[] plaintext, ByteBuffer netOut) throws Exception {
        final ByteBuffer src = ByteBuffer.wrap(plaintext);
        netOut.clear();
        while (src.hasRemaining()) {
            final SSLEngineResult r = engine.wrap(src, netOut);
            Assert.assertEquals(SSLEngineResult.Status.OK, r.getStatus());
        }
        netOut.flip();
        final byte[] out = new byte[netOut.limit()];
        netOut.get(out);
        return out;
    }

    /**
     * Wraps a real engine after its handshake and scripts {@code unwrap()}: the first call yields plaintext,
     * the second reports a state a real JDK peer cannot provoke from the probe. Everything else delegates.
     */
    private static final class ScriptedUnwrapSslEngine extends SSLEngine {
        private static final byte[] PLAINTEXT = {'o', 'k'};
        private final SSLEngineResult.HandshakeStatus brokenStatus;
        private final int brokenConsumed;
        private final SSLEngine delegate;
        private int unwrapCalls;

        private ScriptedUnwrapSslEngine(SSLEngine delegate, SSLEngineResult.HandshakeStatus brokenStatus, int brokenConsumed) {
            this.delegate = delegate;
            this.brokenStatus = brokenStatus;
            this.brokenConsumed = brokenConsumed;
        }

        @Override
        public void beginHandshake() throws SSLException {
            delegate.beginHandshake();
        }

        @Override
        public void closeInbound() throws SSLException {
            delegate.closeInbound();
        }

        @Override
        public void closeOutbound() {
            delegate.closeOutbound();
        }

        @Override
        public Runnable getDelegatedTask() {
            return delegate.getDelegatedTask();
        }

        @Override
        public boolean getEnableSessionCreation() {
            return delegate.getEnableSessionCreation();
        }

        @Override
        public String[] getEnabledCipherSuites() {
            return delegate.getEnabledCipherSuites();
        }

        @Override
        public String[] getEnabledProtocols() {
            return delegate.getEnabledProtocols();
        }

        @Override
        public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
            return delegate.getHandshakeStatus();
        }

        @Override
        public boolean getNeedClientAuth() {
            return delegate.getNeedClientAuth();
        }

        @Override
        public SSLSession getSession() {
            return delegate.getSession();
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return delegate.getSupportedCipherSuites();
        }

        @Override
        public String[] getSupportedProtocols() {
            return delegate.getSupportedProtocols();
        }

        @Override
        public boolean getUseClientMode() {
            return delegate.getUseClientMode();
        }

        @Override
        public boolean getWantClientAuth() {
            return delegate.getWantClientAuth();
        }

        @Override
        public boolean isInboundDone() {
            return delegate.isInboundDone();
        }

        @Override
        public boolean isOutboundDone() {
            return delegate.isOutboundDone();
        }

        @Override
        public void setEnableSessionCreation(boolean flag) {
            delegate.setEnableSessionCreation(flag);
        }

        @Override
        public void setEnabledCipherSuites(String[] suites) {
            delegate.setEnabledCipherSuites(suites);
        }

        @Override
        public void setEnabledProtocols(String[] protocols) {
            delegate.setEnabledProtocols(protocols);
        }

        @Override
        public void setNeedClientAuth(boolean need) {
            delegate.setNeedClientAuth(need);
        }

        @Override
        public void setUseClientMode(boolean mode) {
            delegate.setUseClientMode(mode);
        }

        @Override
        public void setWantClientAuth(boolean want) {
            delegate.setWantClientAuth(want);
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            if (unwrapCalls++ == 0) {
                src.position(src.position() + 1);
                dsts[offset].put(PLAINTEXT);
                return new SSLEngineResult(
                        SSLEngineResult.Status.OK,
                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                        1,
                        PLAINTEXT.length
                );
            }
            src.position(src.position() + brokenConsumed);
            return new SSLEngineResult(SSLEngineResult.Status.OK, brokenStatus, brokenConsumed, 0);
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) throws SSLException {
            return delegate.wrap(srcs, offset, length, dst);
        }
    }
}
