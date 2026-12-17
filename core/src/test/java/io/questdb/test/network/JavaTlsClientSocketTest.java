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
import io.questdb.cutlass.http.client.Fragment;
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
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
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
                            readHttpHeaders(s.getInputStream());
                            final OutputStream out = s.getOutputStream();
                            out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + largeBody.length() + "\r\n\r\n" + largeBody).getBytes(StandardCharsets.US_ASCII));
                            out.flush();
                        }
                        tlsServer.setEnabledProtocols(new String[]{"TLSv1.2"});
                        try (SSLSocket s = (SSLSocket) tlsServer.accept()) {
                            s.startHandshake();
                            readHttpHeaders(s.getInputStream());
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
                    final Response rsp = headers.getResponse();
                    Fragment f;
                    while ((f = rsp.recv(2_000)) != null) {
                        body.putNonAscii(f.lo(), f.hi());
                    }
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
                        try (java.net.Socket s1 = plainStall.accept()) {
                            while (s1.getInputStream().read() != -1) {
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
                    try {
                        client.connect("localhost", port, addrInfo, 2_000, 80);
                        Assert.fail("expected TLS handshake timeout");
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
    public void testPeerCloseNotifyWithoutTcpFinReconnects() throws Exception {
        assertPeerCloseNotifyReconnects(true);
        assertPeerCloseNotifyReconnects(false);
    }

    private static void assertPeerCloseNotifyReconnects(boolean preResolved) throws Exception {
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
                    return !preResolved;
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
                        releaseConn1.await(5, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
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
                    if (preResolved) {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                    }
                    final HttpClient.ResponseHeaders h1 = client.newRequest("localhost", port).GET().url("/one").send(2_000);
                    h1.await(2_000);
                    readAll(h1.getResponse(), body);
                    Assert.assertEquals("ok", Utf8s.toString(body));
                    Assert.assertEquals(1, accepted.get());
                    Assert.assertFalse(Net.isPeerDisconnected(firstFd.get()));

                    body.clear();
                    if (preResolved) {
                        client.connect("localhost", port, addrInfo, 2_000, 2_000);
                    }
                    final HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/two").send(2_000);
                    h2.await(2_000);
                    readAll(h2.getResponse(), body);
                    Assert.assertEquals("ok2", Utf8s.toString(body));
                    Assert.assertEquals(2, accepted.get());
                    Assert.assertEquals(0, testConnCalls.get());
                } finally {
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

    private static void drainTlsRecord(InputStream in) throws IOException {
        final byte[] header = in.readNBytes(5);
        if (header.length < 5) {
            return;
        }
        final int recordLen = ((header[3] & 0xFF) << 8) | (header[4] & 0xFF);
        in.readNBytes(recordLen);
    }

    private static void readAll(Response response, DirectUtf8Sink sink) {
        Fragment f;
        while ((f = response.recv(2_000)) != null) {
            sink.putNonAscii(f.lo(), f.hi());
        }
    }

    private static void readHttpHeaders(InputStream in) throws Exception {
        int matched = 0;
        int b;
        while ((b = in.read()) != -1) {
            if ((matched == 0 || matched == 2) && b == '\r') {
                matched++;
            } else if ((matched == 1 || matched == 3) && b == '\n') {
                matched++;
                if (matched == 4) {
                    return;
                }
            } else {
                matched = b == '\r' ? 1 : 0;
            }
        }
    }

    private static void readTlsHttpHeaders(SSLEngine engine, InputStream in, ByteBuffer netIn, ByteBuffer appIn) throws Exception {
        final StringBuilder sb = new StringBuilder();
        final byte[] tmp = new byte[4096];
        while (sb.indexOf("\r\n\r\n") < 0) {
            netIn.flip();
            while (netIn.hasRemaining()) {
                appIn.clear();
                final SSLEngineResult r = engine.unwrap(netIn, appIn);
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
}
