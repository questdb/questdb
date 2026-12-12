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

package io.questdb.test;

import io.questdb.DefaultTelemetryConfiguration;
import io.questdb.TelemetryConfiguration;
import io.questdb.TelemetryEndpoint;
import io.questdb.TelemetryReader;
import io.questdb.TelemetrySendJob;
import io.questdb.TelemetryUploader;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Misc;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Drives the real TelemetryUploader and HttpClient against loopback HTTP and HTTPS servers.
 */
public class TelemetrySendWireTest extends AbstractOomSweepTest {
    private static final String ADD_ENT_BODY = "{\"id\":\"0xabcdef0123456789\",\"enabled\":true,\"version\":\"1\",\"os\":\"2\",\"package\":\"3\","
            + "\"instance_name\":\"4\",\"instance_type\":\"5\",\"instance_desc\":\"6\",\"releaseType\":\"OSS\",\"sender\":\"server\"}";
    private static final String CHUNKED_CONFIG = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nSet-Cookie: a=1; Path=/\r\nSet-Cookie: b=2; Path=/\r\n\r\n"
            + "10\r\n{\"lastUpdated\":\"\r\n16\r\n2026-01-01T00:00:00Z\"}\r\n0\r\n\r\n";
    private static final long HOUR = 3_600_000_000L;
    private static final Log LOG = LogFactory.getLog(TelemetrySendWireTest.class);
    private static final String OK_EMPTY = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    private static final long T0 = 1_767_330_000_000_000L; // 2026-01-02T05:00:00Z

    @Test(timeout = 60_000)
    public void testConnectionCloseBodyDrainingAndRetryAfter() throws Exception {
        // reply, expected result, expected Retry-After ms, does the server close after replying
        final Object[][] cases = {
                {"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}", true, -1L, true},
                {"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive, Close\r\n\r\n{}", true, -1L, true},
                {"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n", true, -1L, true},
                {"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 2048\r\nConnection: keep-alive\r\n\r\n" + "x".repeat(2048), false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After:   120  \r\nContent-Length: 0\r\n\r\n", false, 120_000L, false},
                {"HTTP/1.1 503 Service Unavailable\r\nRetry-After: Wed, 21 Oct 2026 07:28:00 GMT\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 99999999999999999999999\r\nContent-Length: 0\r\n\r\n", false, Long.MAX_VALUE, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 99999999999999999999abc\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 500 Internal Server Error\r\nRetry-After: 3600\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\n\r\n", false, 0L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After: -5\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After: +5\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After:\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After:    \r\nContent-Length: 0\r\n\r\n", false, -1L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nRetry-After: \t7\t\r\nContent-Length: 0\r\n\r\n", false, 7_000L, false},
                {"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n", false, -1L, false},
        };
        assertMemoryLeak(() -> {
            try (
                    WireServer server = new WireServer();
                    TelemetryUploader uploader = newUploader(server, new DefaultTelemetryConfiguration(), () -> false)
            ) {
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                int expectedConnections = 1;
                for (Object[] c : cases) {
                    final String raw = (String) c[0];
                    final boolean isClosing = (Boolean) c[3];
                    server.replies.add(new ScriptedReply(raw, isClosing, false));
                    final TelemetryUploader.SendResult result = uploader.sendAddEnt(row, "OSS");
                    Assert.assertEquals(raw, (Boolean) c[1] ? TelemetryUploader.SendResult.OK : TelemetryUploader.SendResult.FAILED, result);
                    Assert.assertEquals(raw, (long) (Long) c[2], uploader.getLastRetryAfterMillis());
                    // the next request reuses the connection unless the reply asked to close it
                    server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(row, "OSS"));
                    if (isClosing) {
                        expectedConnections++;
                    }
                    Assert.assertEquals(raw, expectedConnections, server.connectionCount());
                }
                server.assertNoError();
            }
        });
    }

    @Test(timeout = 60_000)
    public void testHttpsCycleAndCertificateValidation() throws Exception {
        assertMemoryLeak(() -> {
            final SSLContext sslContext = newLoopbackSslContext();
            final SSLContext previousDefault = SSLContext.getDefault();
            try (WireServer server = new WireServer(sslContext)) {
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                final String localhostUrl = "https://localhost:" + server.port() + "/v1/telemetry/";
                final String ipUrl = "https://127.0.0.1:" + server.port() + "/v1/telemetry/";

                // default JVM truststore rejects the self-signed test certificate
                try (TelemetryUploader untrusted = new TelemetryUploader(
                        TelemetryEndpoint.parse(localhostUrl), new DefaultTelemetryConfiguration(), "1.2.3", () -> false
                )) {
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, untrusted.sendAddEnt(row, "OSS"));
                    Assert.assertEquals(0, server.requests.size());
                }

                SSLContext.setDefault(sslContext);
                // trusted certificate with matching hostname (CN=localhost): all three requests share one TLS connection
                try (JobFixture f = new JobFixture(localhostUrl)) {
                    server.replies.add(new ScriptedReply("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", false, false));
                    server.replies.add(new ScriptedReply(CHUNKED_CONFIG, false, false));
                    server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                    f.runAt(T0 + 2 * 60_000_000L);
                    Assert.assertEquals(3, server.requests.size());
                    Assert.assertEquals("POST /v1/telemetry/add-ent HTTP/1.1", server.requests.get(0).requestLine);
                    Assert.assertEquals("POST /v1/telemetry/config HTTP/1.1", server.requests.get(1).requestLine);
                    Assert.assertEquals("POST /v1/telemetry/add HTTP/1.1", server.requests.get(2).requestLine);
                    final int tlsConn = server.requests.get(0).connection;
                    Assert.assertEquals(tlsConn, server.requests.get(1).connection);
                    Assert.assertEquals(tlsConn, server.requests.get(2).connection);
                    server.awaitClosedConnections(tlsConn);
                }

                // trusted certificate with mismatched hostname (127.0.0.1 != CN=localhost): handshake fails with no HTTP request
                try (TelemetryUploader mismatch = new TelemetryUploader(
                        TelemetryEndpoint.parse(ipUrl), new DefaultTelemetryConfiguration(), "1.2.3", () -> false
                )) {
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, mismatch.sendAddEnt(row, "OSS"));
                    Assert.assertEquals(3, server.requests.size());
                }
                server.assertNoError();
            } finally {
                SSLContext.setDefault(previousDefault);
            }
        });
    }

    @Test(timeout = 60_000)
    public void testWireFaultsDisconnectAndRecover() throws Exception {
        // each reply fails the request and the client disconnects; the next request opens a new connection
        final ScriptedReply[] faults = {
                new ScriptedReply("HTTP/1.1 200 OK\r\nContent-Length: 70000\r\n\r\n" + "x".repeat(70_000), false, false),
                new ScriptedReply("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n11170\r\n" + "x".repeat(70_000) + "\r\n0\r\n\r\n", false, false),
                new ScriptedReply("HTTP/1.1 200 OK\r\n\r\n{}", true, false),
                new ScriptedReply("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789", true, false),
                new ScriptedReply("GARBAGE 200 OK\r\nContent-Length: 0\r\n\r\n", false, false),
                new ScriptedReply("HTTP/1.1 200 OK\r\nX-Big: " + "h".repeat(5000) + "\r\nContent-Length: 0\r\n\r\n", false, false),
                new ScriptedReply(null, false, true),
                // a body that trickles in past the whole-request deadline
                new ScriptedReply("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + "x".repeat(100), false, false, 20),
                // status lines that are not "HTTP/1.x NNN"
                new ScriptedReply("HTTP/1.1 2000 OK\r\nContent-Length: 0\r\n\r\n", false, false),
                new ScriptedReply("HTTP/1.1 2x0 OK\r\nContent-Length: 0\r\n\r\n", false, false),
                new ScriptedReply("HTTP/1.1 2/0 OK\r\nContent-Length: 0\r\n\r\n", false, false),
                new ScriptedReply("HTTP/1.1 099 OK\r\nContent-Length: 0\r\n\r\n", false, false),
                new ScriptedReply("HTTP/1.1 200\r\nContent-Length: 0\r\n\r\n", false, false),
        };
        assertMemoryLeak(() -> {
            final TelemetryConfiguration shortTimeout = new DefaultTelemetryConfiguration() {
                @Override
                public int getSendRequestTimeoutMillis() {
                    return 500;
                }
            };
            try (
                    WireServer server = new WireServer();
                    TelemetryUploader uploader = newUploader(server, shortTimeout, () -> false)
            ) {
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                for (int i = 0; i < faults.length; i++) {
                    server.replies.add(faults[i]);
                    Assert.assertEquals("fault " + i, TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(row, "OSS"));
                    server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                    Assert.assertEquals("fault " + i, TelemetryUploader.SendResult.OK, uploader.sendAddEnt(row, "OSS"));
                    Assert.assertEquals("fault " + i, i + 2, server.connectionCount());
                }
                // 204 without Content-Length is a complete empty reply for /add-ent
                server.replies.add(new ScriptedReply("HTTP/1.1 204 No Content\r\n\r\n", false, false));
                Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(row, "OSS"));
                // 204 with Transfer-Encoding: chunked carries no body and keeps the connection reusable
                final int connectionsBefore = server.connectionCount();
                server.replies.add(new ScriptedReply("HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n", false, false));
                Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(row, "OSS"));
                server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(row, "OSS"));
                Assert.assertEquals(connectionsBefore, server.connectionCount());
                // a redirect is a failure and is not followed
                server.replies.add(new ScriptedReply("HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/\r\nContent-Length: 0\r\n\r\n", false, false));
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(row, "OSS"));
                server.assertNoError();
            }

            // a refused port fails cleanly
            final int closedPort;
            try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
                closedPort = probe.getLocalPort();
            }
            try (TelemetryUploader uploader = new TelemetryUploader(
                    TelemetryEndpoint.parse("http://127.0.0.1:" + closedPort), new DefaultTelemetryConfiguration(), "1.2.3", () -> false)) {
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(new TelemetryReader.InstanceRow(), "OSS"));
            }

            // a stopped sender does not connect, and a spent request budget fails the request
            final TelemetryConfiguration noBudget = new DefaultTelemetryConfiguration() {
                @Override
                public int getSendRequestTimeoutMillis() {
                    return 0;
                }
            };
            try (
                    WireServer server = new WireServer();
                    TelemetryUploader stopped = newUploader(server, new DefaultTelemetryConfiguration(), () -> true);
                    TelemetryUploader uploader = newUploader(server, noBudget, () -> false)
            ) {
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, stopped.sendAddEnt(new TelemetryReader.InstanceRow(), "OSS"));
                Assert.assertEquals(0, server.connectionCount());
                server.replies.add(new ScriptedReply(null, false, true));
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(new TelemetryReader.InstanceRow(), "OSS"));
                server.assertNoError();
            }

            // an https endpoint builds a TLS client without connecting, and close() is idempotent
            final TelemetryUploader tls = new TelemetryUploader(TelemetryEndpoint.parse("https://127.0.0.1:1"), new DefaultTelemetryConfiguration(), "1.2.3", () -> false);
            tls.close();
            tls.close();
            tls.disconnect();

            // a failed native allocation in the constructor frees what it already took
            final TelemetryEndpoint endpoint = TelemetryEndpoint.parse("http://127.0.0.1:1");
            final DefaultTelemetryConfiguration defaults = new DefaultTelemetryConfiguration();
            assertOomSweep(64 * 1024, 256, null, () -> new TelemetryUploader(endpoint, defaults, "1.2.3", () -> false).close());

            // the stop check aborts a wait long before the 10 s request timeout
            final AtomicBoolean isStopped = new AtomicBoolean();
            try (
                    WireServer server = new WireServer();
                    TelemetryUploader uploader = newUploader(server, new DefaultTelemetryConfiguration(), isStopped::get)
            ) {
                server.onRequest = () -> isStopped.set(true);
                server.replies.add(new ScriptedReply(null, false, true));
                final long start = System.nanoTime();
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(new TelemetryReader.InstanceRow(), "OSS"));
                Assert.assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
            }
        });
    }

    @Test(timeout = 60_000)
    public void testWireFramingWithinCycleReuseAndPerCycleDisconnect() throws Exception {
        assertMemoryLeak(() -> {
            try (WireServer server = new WireServer(); JobFixture f = new JobFixture(server)) {
                server.replies.add(new ScriptedReply("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", false, false));
                server.replies.add(new ScriptedReply(CHUNKED_CONFIG, false, false));
                server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                f.runAt(T0 + 2 * 60_000_000L);
                Assert.assertEquals(3, server.requests.size());
                Assert.assertEquals(1, server.connectionCount());
                server.awaitClosedConnections(1);

                final String host = "127.0.0.1:" + server.port();
                final String addBody = "{\"columns\":[{\"name\":\"cast\",\"type\":\"LONG\"},{\"name\":\"cast1\",\"type\":\"SHORT\"},{\"name\":\"cast2\",\"type\":\"SHORT\"}],"
                        + "\"dataset\":[[\"1767326400000001\",7,1]],\"id\":\"0xabcdef0123456789\",\"version\":\"1\",\"os\":\"2\",\"package\":\"3\",\"sender\":\"server\"}";
                final String[][] expected = {
                        {"POST /v1/telemetry/add-ent HTTP/1.1", ADD_ENT_BODY},
                        {"POST /v1/telemetry/config HTTP/1.1", ADD_ENT_BODY.replace(",\"releaseType\":\"OSS\",\"sender\":\"server\"", "")},
                        {"POST /v1/telemetry/add HTTP/1.1", addBody},
                };
                for (int i = 0; i < expected.length; i++) {
                    final RecordedRequest r = server.requests.get(i);
                    Assert.assertEquals(expected[i][0], r.requestLine);
                    Assert.assertEquals(1, r.count("Host"));
                    Assert.assertEquals(host, r.header("Host"));
                    Assert.assertEquals("application/json", r.header("Content-Type"));
                    Assert.assertEquals("questdb-server/1.2.3", r.header("User-Agent"));
                    Assert.assertEquals(String.valueOf(expected[i][1].length()), r.header("Content-Length"));
                    Assert.assertNull(r.header("Origin"));
                    Assert.assertNull(r.header("Cookie"));
                    Assert.assertEquals(expected[i][1], r.body);
                    Assert.assertEquals(1, r.connection);
                }

                // the next cycle opens a new connection and sends the newly completed 05:00 hour
                f.engine.execute("INSERT INTO telemetry VALUES ('2026-01-02T05:00:00.000000Z', 8, 2)");
                server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                f.runAt(T0 + 2 * 60_000_000L + HOUR);
                Assert.assertEquals(4, server.requests.size());
                Assert.assertEquals("POST /v1/telemetry/add HTTP/1.1", server.requests.get(3).requestLine);
                Assert.assertNull(server.requests.get(3).header("Cookie"));
                Assert.assertEquals(2, server.requests.get(3).connection);
                TestUtils.assertContains(server.requests.get(3).body, "\"dataset\":[[\"1767330000000000\",8,2]]");
                server.awaitClosedConnections(2);
                server.assertNoError();
            }
        });
    }

    @Test(timeout = 60_000)
    public void testWireZeroHeapAllocationSteadyState() throws Exception {
        assertMemoryLeak(() -> {
            try (WireServer server = new WireServer(); JobFixture f = new JobFixture(server)) {
                // a fresh delivery report forces /config every cycle; the heartbeat makes /add-ent due every cycle
                f.heartbeatMicros = 0;
                long t = T0 + 2 * 60_000_000L;
                long minAllocated = Long.MAX_VALUE;
                try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                    final com.sun.management.ThreadMXBean bean = scope.getBean();
                    for (int cycle = 0; cycle < 40; cycle++) {
                        server.replies.add(new ScriptedReply("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", false, false));
                        server.replies.add(new ScriptedReply(CHUNKED_CONFIG.replace("2026-01-01", "1970-01-01"), false, false));
                        server.replies.add(new ScriptedReply(OK_EMPTY, false, false));
                        f.clock.micros = t - 3 * HOUR;
                        f.engine.getConsoleActivity().recordDelivery();
                        f.clock.micros = t;
                        final long before = bean.getCurrentThreadAllocatedBytes();
                        final boolean ran = f.job.run();
                        final long allocated = bean.getCurrentThreadAllocatedBytes() - before;
                        Assert.assertTrue(ran);
                        // the first cycles warm up the client buffers and the reader's factories. The
                        // minimum discounts C2 deoptimization, which rematerializes scalar-replaced
                        // objects on the heap; with C1 alone (-XX:TieredStopAtLevel=1) every cycle is 0
                        if (cycle >= 30) {
                            minAllocated = Math.min(minAllocated, allocated);
                        }
                        t += 2 * HOUR;
                    }
                }
                Assert.assertEquals(120, server.requests.size());
                Assert.assertEquals(0, minAllocated);
                server.assertNoError();
            }
        });
    }

    private static SSLContext newLoopbackSslContext() throws Exception {
        final char[] password = "questdb".toCharArray();
        final KeyStore keyStore = KeyStore.getInstance("JKS");
        try (InputStream in = TelemetrySendWireTest.class.getResourceAsStream("/keystore/server.keystore")) {
            Assert.assertNotNull(in);
            keyStore.load(in, password);
        }
        final KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, password);
        final TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(keyStore);
        final SSLContext context = SSLContext.getInstance("TLS");
        context.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
        return context;
    }

    private static TelemetryUploader newUploader(WireServer server, TelemetryConfiguration configuration, BooleanSupplier stopCheck) throws Exception {
        return new TelemetryUploader(TelemetryEndpoint.parse("http://127.0.0.1:" + server.port() + "/v1/telemetry/"), configuration, "1.2.3", stopCheck);
    }

    private static class JobFixture implements AutoCloseable {
        final MutableClock clock = new MutableClock();
        final CairoEngine engine;
        final TelemetrySendJob job;
        long heartbeatMicros = 24 * HOUR;

        JobFixture(WireServer server) throws Exception {
            this("http://127.0.0.1:" + server.port() + "/v1/telemetry/");
        }

        JobFixture(String endpointUrl) throws Exception {
            clock.micros = T0;
            final TelemetryConfiguration telemetryConfiguration = new DefaultTelemetryConfiguration() {
                @Override
                public boolean getEnabled() {
                    return true;
                }

                @Override
                public long getSendFirstDelayMaxMicros() {
                    return 2 * 60_000_000L;
                }

                @Override
                public long getSendFirstDelayMinMicros() {
                    return 2 * 60_000_000L;
                }

                @Override
                public long getSendHeartbeatIntervalMicros() {
                    return heartbeatMicros;
                }

                @Override
                public long getSendIntervalJitterMicros() {
                    return 0;
                }
            };
            engine = new CairoEngine(new CairoConfigurationWrapper(configuration) {
                @Override
                public boolean cairoResourcePoolTracingEnabled() {
                    return false;
                }

                @Override
                public @NotNull MicrosecondClock getMicrosecondClock() {
                    return clock;
                }

                @Override
                public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
                    return telemetryConfiguration;
                }

                @Override
                public boolean isPartitionO3OverwriteControlEnabled() {
                    return false;
                }
            });
            TelemetryUploader uploader = null;
            try {
                engine.execute("CREATE TABLE telemetry_config (id LONG256, enabled BOOLEAN, version SYMBOL, os SYMBOL, package SYMBOL, "
                        + "instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)");
                engine.execute("INSERT INTO telemetry_config VALUES ('0xabcdef0123456789'::long256, true, '1', '2', '3', '4', '5', '6')");
                engine.execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                engine.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:00:00.000001Z', 7, 1)");
                engine.execute("CREATE TABLE \"" + engine.getConfiguration().getSystemTableNamePrefix() + "telemetry_wal\" (created TIMESTAMP, event SHORT, "
                        + "tableId INT, walId INT, seqTxn LONG, rowCount LONG, physicalRowCount LONG, latency FLOAT, minTimestamp TIMESTAMP, "
                        + "maxTimestamp TIMESTAMP) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                uploader = new TelemetryUploader(TelemetryEndpoint.parse(endpointUrl), telemetryConfiguration, "1.2.3", engine::isClosing);
                job = new TelemetrySendJob(engine, "OSS", uploader, TestUtils.generateRandom(LOG), null, () -> clock.micros * 1_000L);
            } catch (Throwable th) {
                Misc.free(uploader);
                engine.close();
                throw th;
            }
        }

        @Override
        public void close() {
            Misc.free(job);
            engine.close();
        }

        void runAt(long micros) {
            clock.micros = micros;
            Assert.assertTrue(job.run());
        }
    }

    private static class MutableClock implements MicrosecondClock {
        volatile long micros;

        @Override
        public long getTicks() {
            return micros;
        }
    }

    private static class RecordedRequest {
        final String body;
        final int connection;
        final ArrayList<String[]> headers = new ArrayList<>();
        final String requestLine;

        RecordedRequest(int connection, String head, String body) {
            this.connection = connection;
            this.body = body;
            final String[] lines = head.split("\r\n");
            this.requestLine = lines[0];
            for (int i = 1; i < lines.length; i++) {
                final int colon = lines[i].indexOf(':');
                headers.add(new String[]{lines[i].substring(0, colon), lines[i].substring(colon + 1).trim()});
            }
        }

        int count(String name) {
            int n = 0;
            for (String[] h : headers) {
                if (h[0].equalsIgnoreCase(name)) {
                    n++;
                }
            }
            return n;
        }

        String header(String name) {
            for (String[] h : headers) {
                if (h[0].equalsIgnoreCase(name)) {
                    return h[1];
                }
            }
            return null;
        }
    }

    // raw == null with isHanging: the server reads the request and never replies;
    // dripMillis > 0 sends the body one byte at a time with that pause
    private record ScriptedReply(String raw, boolean isClosing, boolean isHanging, long dripMillis) {
        ScriptedReply(String raw, boolean isClosing, boolean isHanging) {
            this(raw, isClosing, isHanging, 0);
        }
    }

    private static class WireServer implements AutoCloseable {
        final LinkedBlockingQueue<ScriptedReply> replies = new LinkedBlockingQueue<>();
        final List<RecordedRequest> requests = Collections.synchronizedList(new ArrayList<>());
        private final ServerSocket serverSocket;
        private final Thread thread;
        private int closedConnections;
        private int connections;
        private volatile Throwable error;
        volatile Runnable onRequest;

        WireServer() throws IOException {
            this(new ServerSocket(0, 50, InetAddress.getLoopbackAddress()));
        }

        WireServer(SSLContext sslContext) throws IOException {
            this(sslContext.getServerSocketFactory().createServerSocket(0, 50, InetAddress.getLoopbackAddress()));
        }

        private WireServer(ServerSocket serverSocket) {
            this.serverSocket = serverSocket;
            thread = new Thread(this::serve, "telemetry-wire-server");
            thread.setDaemon(true);
            thread.start();
        }

        void assertNoError() {
            if (error != null) {
                throw new AssertionError("wire server failed", error);
            }
        }

        synchronized void awaitClosedConnections(int count) throws InterruptedException {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (closedConnections < count) {
                final long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (remaining <= 0) {
                    Assert.fail("client did not close connection " + count);
                }
                wait(remaining);
            }
        }

        @Override
        public void close() throws Exception {
            serverSocket.close();
            thread.join(10_000);
        }

        synchronized int connectionCount() {
            return connections;
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        private static String readHead(InputStream in) throws IOException {
            final ByteArrayOutputStream head = new ByteArrayOutputStream();
            int matched = 0;
            while (matched < 4) {
                final int b = in.read();
                if (b < 0) {
                    return null;
                }
                head.write(b);
                matched = (b == '\r' && (matched == 0 || matched == 2)) || (b == '\n' && (matched == 1 || matched == 3)) ? matched + 1 : (b == '\r' ? 1 : 0);
            }
            return head.toString(StandardCharsets.UTF_8);
        }

        private void handle(Socket socket, int connection) throws IOException {
            final InputStream in = socket.getInputStream();
            final OutputStream out = socket.getOutputStream();
            while (true) {
                final String head = readHead(in);
                if (head == null) {
                    return;
                }
                final RecordedRequest probe = new RecordedRequest(connection, head, "");
                final int length = Integer.parseInt(probe.header("Content-Length"));
                final byte[] body = in.readNBytes(length);
                requests.add(new RecordedRequest(connection, head, new String(body, StandardCharsets.UTF_8)));
                final Runnable hook = onRequest;
                if (hook != null) {
                    hook.run();
                }
                final ScriptedReply reply = replies.poll();
                if (reply == null || reply.isHanging()) {
                    // wait for the client to give up and close
                    //noinspection StatementWithEmptyBody
                    while (in.read() >= 0) {
                    }
                    return;
                }
                try {
                    final byte[] bytes = reply.raw().getBytes(StandardCharsets.UTF_8);
                    if (reply.dripMillis() > 0) {
                        final int bodyLo = reply.raw().indexOf("\r\n\r\n") + 4;
                        out.write(bytes, 0, bodyLo);
                        out.flush();
                        for (int i = bodyLo; i < bytes.length; i++) {
                            Thread.sleep(reply.dripMillis());
                            out.write(bytes[i]);
                            out.flush();
                        }
                    } else {
                        out.write(bytes);
                        out.flush();
                    }
                } catch (IOException | InterruptedException e) {
                    // the client may reject a hostile reply and close before reading all of it
                    return;
                }
                if (reply.isClosing()) {
                    return;
                }
            }
        }

        private void serve() {
            while (!serverSocket.isClosed()) {
                final int connection;
                try (Socket socket = serverSocket.accept()) {
                    synchronized (this) {
                        connection = ++connections;
                    }
                    handle(socket, connection);
                } catch (IOException e) {
                    // accept() fails once the test closes the server; a read fails when the client
                    // resets a connection it closed with unread reply bytes, which is how it rejects
                    // a hostile reply
                } catch (Throwable th) {
                    error = th;
                }
                synchronized (this) {
                    closedConnections = connections;
                    notifyAll();
                }
            }
        }
    }
}
