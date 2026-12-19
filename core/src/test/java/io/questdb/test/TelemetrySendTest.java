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

import com.sun.management.ThreadMXBean;
import io.questdb.Bootstrap;
import io.questdb.ClientTlsConfiguration;
import io.questdb.ConsoleActivity;
import io.questdb.DynamicPropServerConfiguration;
import io.questdb.FactoryProviderFactoryImpl;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfiguration;
import io.questdb.ServerMain;
import io.questdb.TelemetryCodec;
import io.questdb.TelemetryConfiguration;
import io.questdb.TelemetryConfigurationWrapper;
import io.questdb.TelemetryDnsHelper;
import io.questdb.TelemetryEndpoint;
import io.questdb.TelemetryReader;
import io.questdb.TelemetryReader.ReadStatus;
import io.questdb.TelemetrySendJob;
import io.questdb.TelemetryUploader;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.lifecycle.LifecycleStartupException;
import io.questdb.mp.Job;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;
import static io.questdb.test.tools.TestUtils.unchecked;

public class TelemetrySendTest extends AbstractBootstrapTest {
    private static final String DNS_THREAD = "dns-resolver";
    private static final String TELEMETRY_CONFIG_DDL = "CREATE TABLE telemetry_config ("
            + "id LONG256, enabled BOOLEAN, version SYMBOL, os SYMBOL, "
            + "package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)";
    private static final String TELEMETRY_DDL = "CREATE TABLE telemetry ("
            + "created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL";
    private static final String TEST_ENDPOINT = PropertyKey.TELEMETRY_SEND_ENDPOINT + "=https://localhost:443";
    private static final String WORKER_THREAD = "telemetry-send_0";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        unchecked(() -> createDummyConfigurationWithTelemetryEnable(HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, true, TEST_ENDPOINT));
        dbPath.parent().$();
    }

    @Test(timeout = 60_000)
    public void testConsoleActivityActivationAndServerMainEndToEnd() throws Exception {
        Assert.assertFalse(ConsoleActivity.isWithinWindow(Long.MIN_VALUE, 1_000L, 500L));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(1_000L, 1_000L, -1L));
        Assert.assertTrue(ConsoleActivity.isWithinWindow(1_000L, 1_500L, 500L));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(1_000L, 1_501L, 500L));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(-10L, Long.MAX_VALUE, 500L));
        Assert.assertTrue(ConsoleActivity.isWithinWindow(1_500L, 1_000L, 500L));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(1_501L, 1_000L, 500L));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(Long.MAX_VALUE, -10L, 500L));

        createDummyConfigurationWithTelemetryEnable(HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, true);
        assertMemoryLeak(() -> assertWorkerSpawns(new ServerMain(getServerMainArgs()), false, false));

        // Unsubclassed OSS ServerMain with telemetry.enabled=true and an endpoint must spawn the worker.
        createDummyConfigurationWithTelemetryEnable(HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, true, TEST_ENDPOINT);
        assertMemoryLeak(() -> {
            try (ServerMain ossServer = new ServerMain(getServerMainArgs())) {
                Assert.assertFalse(ossServer.getConfiguration().isTelemetryHeartbeatRequired());
                assertWorkerSpawns(ossServer, true, false);
            }
        });

        createDummyConfigurationWithTelemetryEnable(
                HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, false,
                TEST_ENDPOINT,
                PropertyKey.TELEMETRY_DISABLE_COMPLETELY + "=false"
        );
        assertMemoryLeak(() -> {
            assertWorkerSpawns(new ServerMain(getServerMainArgs()), false, false);
            try (ServerMain eeServer = new ServerMain(new Bootstrap(new ReleaseTypeBootstrapConfiguration("EE"), getServerMainArgs()))) {
                Assert.assertTrue(eeServer.getConfiguration().isTelemetryHeartbeatRequired());
                assertWorkerSpawns(eeServer, true, true);
            }
        });

        createDummyConfigurationWithTelemetryEnable(
                HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, false,
                TEST_ENDPOINT,
                PropertyKey.TELEMETRY_DISABLE_COMPLETELY + "=true"
        );
        assertMemoryLeak(() -> assertWorkerSpawns(
                new ServerMain(new Bootstrap(new ReleaseTypeBootstrapConfiguration("EE"), getServerMainArgs())),
                false,
                false
        ));

        createDummyConfigurationWithTelemetryEnable(HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, true, TEST_ENDPOINT);
        assertMemoryLeak(() -> {
            try (ServerSocket occupied = new ServerSocket()) {
                occupied.setReuseAddress(true);
                occupied.bind(new InetSocketAddress("127.0.0.1", HTTP_PORT));
                try (ServerMain serverMain = new ServerMain(getServerMainArgs())) {
                    final LifecycleStartupException startFailure = Assert.assertThrows(LifecycleStartupException.class, serverMain::start);
                    TestUtils.assertContains(startFailure.getMessage(), "could not bind socket");
                    Assert.assertNull(findThread(WORKER_THREAD));
                    Assert.assertNull(findThread(DNS_THREAD));
                }
            }
        });

        assertMemoryLeak(() -> {
            final CountDownLatch configReceived = new CountDownLatch(1);
            try (WireCollector collector = new WireCollector(null, req -> {
                if ("/v1/telemetry/config".equals(req.path)) {
                    configReceived.countDown();
                }
                return WireReply.ok("{}");
            })) {
                createDummyConfigurationWithTelemetryEnable(
                        HTTP_PORT,
                        HTTP_MIN_PORT,
                        PG_PORT,
                        ILP_PORT,
                        root,
                        true,
                        PropertyKey.TELEMETRY_SEND_ENDPOINT + "=http://127.0.0.1:" + collector.port() + "/v1/telemetry"
                );
                final ServerMain serverMain = new ServerMain(getServerMainArgs()) {
                    @Override
                    protected TelemetrySendJob createTelemetrySendJob() {
                        final CairoEngine eng = getEngine();
                        final TelemetryEndpoint ep = eng.getConfiguration().getTelemetryConfiguration().getSendEndpoint();
                        Assert.assertNotNull(ep);
                        return new TelemetrySendJob(
                                eng,
                                ep,
                                ServerConfiguration.OSS,
                                new TestTelemetryConfig(eng.getConfiguration().getTelemetryConfiguration()).withFirstDelay(0L, 0L)
                        );
                    }
                };
                try (serverMain) {
                    serverMain.start();
                    final Thread worker = findThread(WORKER_THREAD);
                    Assert.assertNotNull("telemetry-send worker not found", worker);
                    Assert.assertTrue(worker.isDaemon());
                    Assert.assertEquals(Thread.MIN_PRIORITY, worker.getPriority());

                    Assert.assertTrue(configReceived.await(15, TimeUnit.SECONDS));

                    final ConsoleActivity activity = serverMain.getEngine().getConsoleActivity();
                    Assert.assertEquals(Long.MIN_VALUE, activity.getLastDeliveryMicros());
                    assertHttpOk("http://127.0.0.1:" + HTTP_PORT + "/exec?query=select+1&src=con");
                    Assert.assertEquals(Long.MIN_VALUE, activity.getLastDeliveryMicros());
                    assertHttpOk("http://127.0.0.1:" + HTTP_PORT + "/exec?query=select+1&telemetry=delivered");
                    Assert.assertEquals(Long.MIN_VALUE, activity.getLastDeliveryMicros());
                    assertHttpOk("http://127.0.0.1:" + HTTP_PORT + "/exec?query=select+1&src=con&telemetry=delivered");
                    Assert.assertTrue(activity.getLastDeliveryMicros() > 0L);

                    Assert.assertTrue(serverMain.closeBy(System.nanoTime() + TimeUnit.SECONDS.toNanos(10)));
                }
                Assert.assertNull(findThread(DNS_THREAD));
                TestUtils.assertEventually(() -> Assert.assertNull(findThread(WORKER_THREAD)));
                collector.assertNoError();
                Assert.assertTrue(collector.requests.size() >= 2);
                Assert.assertEquals("/v1/telemetry/add-ent", collector.requests.get(0).path);
                TestUtils.assertContains(collector.requests.get(0).headersLower, "content-type: application/json");
                TestUtils.assertContains(collector.requests.get(0).headersLower, "user-agent: questdb-server/");
                TestUtils.assertContains(collector.requests.get(0).body, "\"releaseType\":\"OSS\"");
                TestUtils.assertContains(collector.requests.get(0).body, "\"sender\":\"server\"");
                Assert.assertEquals("/v1/telemetry/config", collector.requests.get(1).path);
                Assert.assertEquals(1, collector.connectionsAccepted.get());
            }
        });
    }

    @Test(timeout = 30_000)
    public void testTelemetryCodecEncodingParsingZeroAllocAndCaps() throws Exception {
        assertMemoryLeak(() -> {
            final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
            try (CairoEngine engine = new CairoEngine(new DefaultCairoConfiguration(root));
                 SqlExecutionContextImpl sqlCtx = new SqlExecutionContextImpl(engine, 1)) {
                sqlCtx.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null);
                engine.execute(TELEMETRY_CONFIG_DDL, sqlCtx);
                engine.execute("INSERT INTO telemetry_config VALUES ('0x1a2b'::long256, true, '10.3.1', 'Linux', NULL, "
                        + "'', 'prod\"a\\b', 'line1\n日本語')", sqlCtx);
                try (TelemetryReader reader = new TelemetryReader(engine, 10_000L)) {
                    Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                }
            }

            try (TelemetryCodec codec = new TelemetryCodec(1024 * 1024);
                 DirectUtf8Sink replyBuf = new DirectUtf8Sink(256)) {
                Assert.assertTrue(codec.encodeAddEnt(row, "EE"));
                Assert.assertEquals(
                        "{\"id\":\"0x1a2b\",\"enabled\":true,\"version\":\"10.3.1\",\"os\":\"Linux\",\"package\":null,"
                                + "\"instance_name\":\"\",\"instance_type\":\"prod\\\"a\\\\b\",\"instance_desc\":\"line1\\n日本語\","
                                + "\"releaseType\":\"EE\",\"sender\":\"server\"}",
                        Utf8s.toString(codec.getBody())
                );

                Assert.assertTrue(codec.encodeConfig(row));
                Assert.assertEquals(
                        "{\"id\":\"0x1a2b\",\"enabled\":true,\"version\":\"10.3.1\",\"os\":\"Linux\",\"package\":null,"
                                + "\"instance_name\":\"\",\"instance_type\":\"prod\\\"a\\\\b\",\"instance_desc\":\"line1\\n日本語\"}",
                        Utf8s.toString(codec.getBody())
                );

                codec.beginAddBody();
                Assert.assertFalse(codec.finishAddBody(row));

                codec.beginAddBody();
                Assert.assertTrue(codec.getUsageRowSink().onRow(1_000_000L, (short) 1000, (short) 42));
                Assert.assertTrue(codec.getUsageRowSink().onRow(2_000_000L, (short) 20, (short) 3));
                Assert.assertTrue(codec.finishAddBody(row));
                Assert.assertEquals(
                        "{\"columns\":[{\"name\":\"cast\",\"type\":\"LONG\"},{\"name\":\"cast1\",\"type\":\"SHORT\"},"
                                + "{\"name\":\"cast2\",\"type\":\"SHORT\"}],"
                                + "\"dataset\":[[\"1000000\",1000,42],[\"2000000\",20,3]],"
                                + "\"id\":\"0x1a2b\",\"version\":\"10.3.1\",\"os\":\"Linux\",\"package\":null,\"sender\":\"server\"}",
                        Utf8s.toString(codec.getBody())
                );
                codec.resetCapacity();

                final long expectedUtcMicros = Micros.toMicros(2026, false, 15, 3, 12, 30, 45, 0, 0);
                final long expectedFracMicros = Micros.toMicros(2026, false, 15, 3, 12, 30, 45, 123, 456);
                final Object[][] validReplies = {
                        {"{}", false, Long.MIN_VALUE},
                        {"{\"lastUpdated\":null}", false, Long.MIN_VALUE},
                        {"{\"note\":\"日本語\",\"lastUpdated\":null}", false, Long.MIN_VALUE},
                        {"{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}", true, expectedUtcMicros},
                        {"{\"lastUpdated\":\"2026-03-15T12:30:45.123456Z\"}", true, expectedFracMicros},
                        {"{\"lastUpdated\":\"2026-03-15T12:30:45.123456789Z\"}", true, expectedFracMicros},
                        {"{\"lastUpdated\":\"2026-03-15T14:30:45+02:00\"}", true, expectedUtcMicros},
                        {"{\"lastUpdated\":\"2026-03-15T14:30:45+0200\"}", true, expectedUtcMicros},
                        {"{\"lastUpdated\":\"2026-03-15T07:00:45-05:30\"}", true, expectedUtcMicros},
                        {"{\"note\":\"日本語\",\"nested\":[1,{\"lastUpdated\":\"2020-01-01T00:00:00Z\"}],\"lastUpdated\":\"2026-03-15T12:30:45Z\"} \t\r\n", true, expectedUtcMicros}
                };
                for (Object[] c : validReplies) {
                    replyBuf.clear();
                    replyBuf.put((String) c[0]);
                    Assert.assertTrue((String) c[0], codec.parseConfigReply(replyBuf));
                    Assert.assertEquals((String) c[0], c[1], codec.hasParsedCursor());
                    Assert.assertEquals((String) c[0], c[2], codec.getParsedCursorMicros());
                }

                final String[] invalidReplies = {
                        "", "   ", "null", "123", "[]", "[1,2]", "{",
                        "{\"a\"}", "{\"lastUpdated\"}", "{\"a\":1,\"b\"}",
                        "{},\"k\":{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}",
                        "[],\"k\":{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}",
                        "{},\"lastUpdated\":\"2026-03-15T12:30:45Z\"",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45Z\"},",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}{}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45Z\"} x",
                        "{\"lastUpdated\":\"null\"}", "{\"lastUpdated\":\"\"}",
                        "{\"lastUpdated\":123}", "{\"lastUpdated\":true}",
                        "{\"lastUpdated\":{}}", "{\"lastUpdated\":[]}",
                        "{\"lastUpdated\":\"2026-03-15 12:30:45Z\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45z\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45.Z\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45.123\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45.1234567890Z\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45+2:00\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45+02:00:00\"}",
                        "{\"lastUpdated\":\"2026-02-30T12:30:45Z\"}",
                        "{\"lastUpdated\":\"2026-03-15T12:30:45+25:00\"}",
                        "{\"lastUpdated\":\"bad\",\"lastUpdated\":\"2026-03-15T12:30:45Z\"}"
                };
                for (String invalid : invalidReplies) {
                    replyBuf.clear();
                    replyBuf.put(invalid);
                    Assert.assertFalse(invalid, codec.parseConfigReply(replyBuf));
                    Assert.assertFalse(invalid, codec.hasParsedCursor());
                    Assert.assertEquals(invalid, Long.MIN_VALUE, codec.getParsedCursorMicros());
                }

                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(null));
                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("")));
                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(new Utf8String(" \t ")));
                Assert.assertEquals(0L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("0")));
                Assert.assertEquals(120_000L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("120")));
                Assert.assertEquals(45_000L, TelemetryCodec.parseRetryAfterMillis(new Utf8String(" \t 45 \t ")));
                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("-1")));
                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("12s")));
                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("Wed, 21 Oct 2026 07:28:00 GMT")));
                Assert.assertEquals(9_223_372_036_854_775_000L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("9223372036854775")));
                Assert.assertEquals(Long.MAX_VALUE, TelemetryCodec.parseRetryAfterMillis(new Utf8String("9223372036854776")));
                Assert.assertEquals(Long.MAX_VALUE, TelemetryCodec.parseRetryAfterMillis(new Utf8String("99999999999999999999999")));
                Assert.assertEquals(-1L, TelemetryCodec.parseRetryAfterMillis(new Utf8String("99999999999999999999999x")));

                Assert.assertEquals(200, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/1.1 200 OK"), new Utf8String("200")));
                Assert.assertEquals(429, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/1.0 429 Too Many"), new Utf8String("429")));
                Assert.assertEquals(-1, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/2 200"), new Utf8String("200")));
                Assert.assertEquals(-1, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/1.1 099 Bad"), new Utf8String("099")));
                Assert.assertEquals(-1, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/1.1 20 OK"), new Utf8String("20")));
                Assert.assertEquals(-1, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/1.1 20a OK"), new Utf8String("20a")));
                Assert.assertEquals(-1, TelemetryCodec.parseStatusCode(new Utf8String("HTTP/1.1 "), null));

                replyBuf.clear();
                replyBuf.put("{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}");
                final Utf8String retryHeader = new Utf8String("120");
                final Utf8String protoLine = new Utf8String("HTTP/1.1 200 OK");
                final Utf8String code200 = new Utf8String("200");
                for (int i = 0; i < 256; i++) {
                    Assert.assertTrue(codec.encodeAddEnt(row, "EE"));
                    Assert.assertTrue(codec.encodeConfig(row));
                    codec.beginAddBody();
                    Assert.assertTrue(codec.getUsageRowSink().onRow(1_000_000L, (short) 1000, (short) 42));
                    Assert.assertTrue(codec.finishAddBody(row));
                    Assert.assertTrue(codec.parseConfigReply(replyBuf));
                    Assert.assertEquals(120_000L, TelemetryCodec.parseRetryAfterMillis(retryHeader));
                    Assert.assertEquals(200, TelemetryCodec.parseStatusCode(protoLine, code200));
                    codec.resetCapacity();
                }
                try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                    final ThreadMXBean bean = scope.getBean();
                    long minAllocated = Long.MAX_VALUE;
                    for (int round = 0; round < 8; round++) {
                        final long allocBefore = bean.getCurrentThreadAllocatedBytes();
                        for (int i = 0; i < 64; i++) {
                            codec.encodeAddEnt(row, "EE");
                            codec.encodeConfig(row);
                            codec.beginAddBody();
                            codec.getUsageRowSink().onRow(1_000_000L, (short) 1000, (short) 42);
                            codec.finishAddBody(row);
                            codec.parseConfigReply(replyBuf);
                            TelemetryCodec.parseRetryAfterMillis(retryHeader);
                            TelemetryCodec.parseStatusCode(protoLine, code200);
                            codec.resetCapacity();
                        }
                        minAllocated = Math.min(minAllocated, bean.getCurrentThreadAllocatedBytes() - allocBefore);
                        if (minAllocated == 0L) {
                            break;
                        }
                    }
                    Assert.assertEquals(0L, minAllocated);
                }
            }

            try (TelemetryCodec tiny = new TelemetryCodec(64)) {
                Assert.assertFalse(tiny.encodeAddEnt(row, "EE"));
                Assert.assertFalse(tiny.encodeConfig(row));
                tiny.beginAddBody();
                Assert.assertFalse(tiny.getUsageRowSink().onRow(1_000_000L, (short) 1000, (short) 1));
                Assert.assertFalse(tiny.finishAddBody(row));
            }
            try (TelemetryCodec rowOverflow = new TelemetryCodec(150)) {
                rowOverflow.beginAddBody();
                Assert.assertTrue(rowOverflow.getUsageRowSink().onRow(1_000_000L, (short) 1000, (short) 1));
                Assert.assertFalse(rowOverflow.getUsageRowSink().onRow(2_000_000L, (short) 2000, (short) 2));
                Assert.assertFalse(rowOverflow.finishAddBody(row));
            }
            try (TelemetryCodec trailerOverflow = new TelemetryCodec(200)) {
                trailerOverflow.beginAddBody();
                Assert.assertTrue(trailerOverflow.getUsageRowSink().onRow(1_000_000L, (short) 1000, (short) 1));
                Assert.assertFalse(trailerOverflow.finishAddBody(row));
            }
        });
    }

    @Test(timeout = 60_000)
    public void testTelemetryReaderInstanceUsageBoundsAndCancellation() throws Exception {
        final TelemetryReader.InstanceRow a = new TelemetryReader.InstanceRow();
        final TelemetryReader.InstanceRow b = new TelemetryReader.InstanceRow();
        Assert.assertTrue(a.equalsRow(b));
        a.id.setAll(1, 2, 3, 4);
        a.isEnabled = true;
        Assert.assertFalse(a.equalsRow(b));
        b.copyFrom(a);
        b.copyFrom(b);
        Assert.assertTrue(a.equalsRow(b));
        b.isEnabled = false;
        Assert.assertFalse(a.equalsRow(b));
        Assert.assertFalse(b.equalsRow(a));
        b.isEnabled = true;
        b.id.setAll(9, 2, 3, 4);
        Assert.assertFalse(a.equalsRow(b));
        Assert.assertFalse(b.equalsRow(a));
        b.id.setAll(1, 9, 3, 4);
        Assert.assertFalse(a.equalsRow(b));
        Assert.assertFalse(b.equalsRow(a));
        b.id.setAll(1, 2, 9, 4);
        Assert.assertFalse(a.equalsRow(b));
        Assert.assertFalse(b.equalsRow(a));
        b.id.setAll(1, 2, 3, 9);
        Assert.assertFalse(a.equalsRow(b));
        Assert.assertFalse(b.equalsRow(a));
        b.id.setAll(1, 2, 3, 4);
        Assert.assertTrue(a.equalsRow(b));
        a.clear();
        Assert.assertTrue(Long256Impl.isNull(a.id.getLong0(), a.id.getLong1(), a.id.getLong2(), a.id.getLong3()));
        Assert.assertFalse(a.isEnabled);

        assertMemoryLeak(() -> {
            final AtomicLong cbClock = new AtomicLong(0L);
            final AtomicInteger cbClockReads = new AtomicInteger();
            final AtomicBoolean isClosingOnClockRead = new AtomicBoolean();
            final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();

            final DefaultCairoConfiguration config = new DefaultCairoConfiguration(root) {
                @Override
                public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
                    return new DefaultSqlExecutionCircuitBreakerConfiguration() {
                        @Override
                        public int getCircuitBreakerThrottle() {
                            return 1;
                        }

                        @Override
                        public @NotNull MillisecondClock getClock() {
                            return () -> {
                                if (cbClockReads.getAndIncrement() == 0) {
                                    return 0L;
                                }
                                if (isClosingOnClockRead.get()) {
                                    engineRef.get().setClosing(true);
                                }
                                return cbClock.get();
                            };
                        }
                    };
                }

                @Override
                public CharSequence getSystemTableNamePrefix() {
                    return "custom.";
                }
            };

            try (CairoEngine engine = new CairoEngine(config);
                 SqlExecutionContextImpl sqlCtx = new SqlExecutionContextImpl(engine, 1)) {
                engineRef.set(engine);
                sqlCtx.with(config.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null);
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();

                try (TelemetryReader reader = new TelemetryReader(engine, 10_000L)) {
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute(TELEMETRY_CONFIG_DDL, sqlCtx);
                    Assert.assertEquals(ReadStatus.EMPTY, reader.readInstanceConfig(row, Job.RUNNING_STATUS));

                    engine.execute("INSERT INTO telemetry_config VALUES (NULL, true, '1.0', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.EMPTY, reader.readInstanceConfig(row, Job.RUNNING_STATUS));

                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertEquals(1L, row.id.getLong0());
                    Assert.assertTrue(row.isEnabled);
                    TestUtils.assertEquals("9.9.9", row.getVersion());
                    Assert.assertNull(row.getPackageName());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final TelemetryReader.InstanceRow baseline = new TelemetryReader.InstanceRow();
                    baseline.copyFrom(row);
                    Assert.assertTrue(baseline.equalsRow(row));
                    Assert.assertTrue(row.equalsRow(baseline));

                    final String[] singleFieldVariants = {
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.8', 'Linux', NULL, '', 't', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.10', 'Linux', NULL, '', 't', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Darwin', NULL, '', 't', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', '', '', 't', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', 'oss', '', 't', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, 'node-a', 't', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 'prod', 'd')",
                            "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 't', 'desc-b')"
                    };
                    for (String insertSql : singleFieldVariants) {
                        engine.execute(insertSql, sqlCtx);
                        Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                        Assert.assertFalse(insertSql, baseline.equalsRow(row));
                        Assert.assertFalse(insertSql, row.equalsRow(baseline));
                    }
                    // Verify InstanceRow.equalsRow() and copyFrom() distinguish NULL, empty, and non-empty packageName.
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', '', '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertNull(baseline.getPackageName());
                    Assert.assertNotNull(row.getPackageName());
                    Assert.assertEquals(0, row.getPackageName().length());
                    Assert.assertFalse(baseline.equalsRow(row));
                    Assert.assertFalse(row.equalsRow(baseline));
                    final TelemetryReader.InstanceRow copiedEmptyPkg = new TelemetryReader.InstanceRow();
                    copiedEmptyPkg.copyFrom(row);
                    Assert.assertTrue(copiedEmptyPkg.equalsRow(row));
                    Assert.assertFalse(copiedEmptyPkg.equalsRow(baseline));
                    Assert.assertNotNull(copiedEmptyPkg.getPackageName());
                    Assert.assertEquals(0, copiedEmptyPkg.getPackageName().length());
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', 'oss', '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertFalse(copiedEmptyPkg.equalsRow(row));
                    Assert.assertFalse(row.equalsRow(copiedEmptyPkg));
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertTrue(baseline.equalsRow(row));
                    Assert.assertTrue(row.equalsRow(baseline));

                    engine.execute("DROP TABLE telemetry_config", sqlCtx);
                    engine.execute("CREATE TABLE telemetry_config (id INT, enabled BOOLEAN, version SYMBOL, os SYMBOL, "
                            + "package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)", sqlCtx);
                    engine.execute("INSERT INTO telemetry_config VALUES (1, true, '1.0', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    // First read hits TableReferenceOutOfDateException on the cached instanceFactory and evicts it.
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    // Second read recompiles INSTANCE_SQL so hasExpectedInstanceSchema() rejects id INT.
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertNull(row.getVersion());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute("DROP TABLE telemetry_config", sqlCtx);
                    engine.execute("CREATE TABLE telemetry_config (id LONG256, enabled INT, version SYMBOL, os SYMBOL, "
                            + "package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)", sqlCtx);
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, 1, '1.0', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertNull(row.getVersion());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute("DROP TABLE telemetry_config", sqlCtx);
                    engine.execute("CREATE TABLE telemetry_config (id LONG256, enabled BOOLEAN, version STRING, os SYMBOL, "
                            + "package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)", sqlCtx);
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '1.0', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertNull(row.getVersion());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute("DROP TABLE telemetry_config", sqlCtx);
                    engine.execute("CREATE TABLE telemetry_config (id LONG256, enabled BOOLEAN, version SYMBOL, os SYMBOL, "
                            + "package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc STRING)", sqlCtx);
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '1.0', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertNull(row.getVersion());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Recreating telemetry_config with the expected schema restores normal reads.
                    engine.execute("DROP TABLE telemetry_config", sqlCtx);
                    engine.execute(TELEMETRY_CONFIG_DDL, sqlCtx);
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x02'::long256, false, '10.0.0', 'Linux', 'oss', 'n', 't', 'd')", sqlCtx);
                    Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row, Job.RUNNING_STATUS));
                    Assert.assertEquals(2L, row.id.getLong0());
                    Assert.assertFalse(row.isEnabled);
                    TestUtils.assertEquals("10.0.0", row.getVersion());
                    TestUtils.assertEquals("oss", row.getPackageName());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final String walTable = "custom.telemetry_wal";
                    final String walTableDdl = "CREATE TABLE \"" + walTable + "\" (created TIMESTAMP, event SHORT, tableId INT, walId INT, "
                            + "seqTxn LONG, rowCount LONG, physicalRowCount LONG, latency FLOAT, minTimestamp TIMESTAMP, maxTimestamp TIMESTAMP) "
                            + "TIMESTAMP(created) PARTITION BY DAY BYPASS WAL";
                    final long h0 = 0L;
                    final long h1 = Micros.HOUR_MICROS;
                    final long h2 = 2L * Micros.HOUR_MICROS;
                    final long h3 = 3L * Micros.HOUR_MICROS;
                    final StringSink collected = new StringSink();
                    final LongList activeQueryIds = new LongList();
                    final TelemetryReader.UsageRowSink collect = (created, code, value) -> {
                        activeQueryIds.clear();
                        engine.getQueryRegistry().getEntryIds(activeQueryIds);
                        Assert.assertEquals(0, activeQueryIds.size());
                        collected.put(created).put(',').put(code).put(',').put(value).put('\n');
                        return true;
                    };

                    // Missing usage tables trigger SqlException during compile() -> TABLE_UNAVAILABLE.
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute(walTableDdl, sqlCtx);
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // UNION ALL widens SHORT + INT to INT, so hasExpectedUsageSchema() rejects non-SHORT event and origin.
                    engine.execute("CREATE TABLE telemetry (created TIMESTAMP, event INT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL", sqlCtx);
                    engine.execute("INSERT INTO telemetry VALUES (" + (h1 + 500L) + "::timestamp, 20, 2)", sqlCtx);
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute("DROP TABLE telemetry", sqlCtx);
                    engine.execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin INT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL", sqlCtx);
                    engine.execute("INSERT INTO telemetry VALUES (" + (h1 + 500L) + "::timestamp, 20, 2)", sqlCtx);
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    engine.execute("DROP TABLE telemetry", sqlCtx);
                    engine.execute(TELEMETRY_DDL, sqlCtx);

                    // Plan of the exact SQL TelemetryReader compiles, in a serial context like the reader's:
                    // telemetry_wal is scanned once, on the outer side of the CROSS JOIN, with nothing materialized.
                    final BindVariableServiceImpl planBindVars = new BindVariableServiceImpl(config);
                    try (SqlExecutionContextImpl planCtx = new SqlExecutionContextImpl(engine, 0)) {
                        planCtx.with(config.getFactoryProvider().getSecurityContextFactory().getRootContext(), planBindVars, null);
                        planBindVars.setTimestamp(0, h1);
                        planBindVars.setTimestamp(1, h3);
                        try (
                                RecordCursorFactory explainFactory = engine.select(
                                        "EXPLAIN " + TelemetryReader.buildUsageSql(config.getSystemTableNamePrefix()),
                                        planCtx
                                );
                                RecordCursor explainCursor = explainFactory.getCursor(planCtx)
                        ) {
                            final StringSink sink = new StringSink();
                            while (explainCursor.hasNext()) {
                                sink.put(explainCursor.getRecord().getStrA(0)).put('\n');
                            }
                            final String plan = sink.toString();
                            final String walScan = "scan on: " + walTable;
                            final int walScanIdx = plan.indexOf(walScan);
                            Assert.assertTrue("expected one telemetry_wal scan:\n" + plan, walScanIdx > 0 && plan.indexOf(walScan, walScanIdx + walScan.length()) < 0);
                            Assert.assertTrue("expected telemetry_wal before long_sequence in CROSS JOIN plan:\n" + plan, plan.indexOf("long_sequence") > walScanIdx);
                            Assert.assertFalse("expected no Materialize in plan:\n" + plan, plan.contains("Materialize"));
                        }
                    }

                    engine.execute("INSERT INTO \"" + walTable + "\" VALUES "
                            + "(" + h0 + "::timestamp, 1, 1, 1, 1, 500, 500, 1000.0, 0, 0), "
                            + "(" + (h1 + 1000L) + "::timestamp, 1, 1, 1, 2, 1500, 1500, 2500.0, 0, 0), "
                            + "(" + (h1 + 2000L) + "::timestamp, 1, 1, 1, 3, 2000, 2000, 4000.0, 0, 0), "
                            + "(" + (h1 + 3000L) + "::timestamp, 1, 1, 1, 4, 0, 0, 99_999, 0, 0), "
                            + "(" + (h2 + 1000L) + "::timestamp, 1, 1, 1, 5, 50_000_000, 50_000_000, 50_000_000, 0, 0), "
                            + "(" + h3 + "::timestamp, 1, 1, 1, 6, 9000, 9000, 5000.0, 0, 0)", sqlCtx);

                    engine.execute("INSERT INTO telemetry VALUES "
                            + "(" + h0 + "::timestamp, 10, 1), "
                            + "(" + (h1 + 500L) + "::timestamp, 20, 2), "
                            + "(" + h3 + "::timestamp, 30, 3)", sqlCtx);

                    Assert.assertEquals(ReadStatus.EMPTY, reader.readUsageRows(h2, h2, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(ReadStatus.EMPTY, reader.readUsageRows(h3, Long.MIN_VALUE, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(ReadStatus.OK, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(
                            h1 + ",1000,4\n"
                                    + h1 + ",2000,2\n"
                                    + h1 + ",3000,4\n"
                                    + h2 + ",1000,32767\n"
                                    + h2 + ",2000,1\n"
                                    + h2 + ",3000,32767\n"
                                    + (h1 + 500L) + ",20,2\n",
                            collected.toString()
                    );
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    collected.clear();
                    Assert.assertEquals(ReadStatus.CLOSING, reader.readUsageRows(h1, h3, collect, Job.TERMINATING_STATUS));
                    Assert.assertEquals(ReadStatus.CLOSING, reader.readInstanceConfig(row, Job.TERMINATING_STATUS));

                    final AtomicInteger terminatingPolls = new AtomicInteger();
                    final Job.WorkerContext cancelInsideQueryCtx = new Job.WorkerContext() {
                        @Override
                        public int carrierId() {
                            return -1;
                        }

                        @Override
                        public boolean isTerminating() {
                            return terminatingPolls.getAndIncrement() >= 2;
                        }
                    };
                    Assert.assertEquals(ReadStatus.CLOSING, reader.readUsageRows(h1, h3, collect, cancelInsideQueryCtx));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    cbClock.set(10_001L);
                    cbClockReads.set(0);
                    Assert.assertEquals(ReadStatus.TIMED_OUT, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    cbClock.set(20_000L);
                    cbClockReads.set(0);
                    isClosingOnClockRead.set(true);
                    try {
                        Assert.assertEquals(ReadStatus.CLOSING, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    } finally {
                        isClosingOnClockRead.set(false);
                        engine.setClosing(false);
                    }
                    cbClock.set(0L);
                    cbClockReads.set(0);

                    final TableToken telemetryToken = engine.verifyTableName("telemetry");
                    final CairoException[] failures = {
                            EntryLockedException.instance("test"),
                            EntryUnavailableException.instance("test"),
                            CairoException.tableDoesNotExist("telemetry"),
                            CairoException.tableDropped(telemetryToken),
                            CairoException.tableSuspended(telemetryToken),
                            CairoException.critical(0).put("test critical"),
                            CairoException.nonCritical().put("test non-critical")
                    };
                    for (CairoException failure : failures) {
                        final TelemetryReader.UsageRowSink throwingSink = (c, k, v) -> {
                            throw failure;
                        };
                        final boolean isUnavailable = failure instanceof EntryLockedException
                                || failure instanceof EntryUnavailableException
                                || failure.isTableDoesNotExist()
                                || failure.isTableDropped()
                                || failure.isTableSuspended();
                        if (isUnavailable) {
                            Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, throwingSink, Job.RUNNING_STATUS));
                        } else {
                            try {
                                reader.readUsageRows(h1, h3, throwingSink, Job.RUNNING_STATUS);
                                Assert.fail("expected CairoException");
                            } catch (CairoException e) {
                                Assert.assertSame(failure, e);
                            }
                        }
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }

                    collected.clear();
                    Assert.assertEquals(ReadStatus.OK, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertTrue(collected.length() > 0);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Dropping and recreating telemetry while usageFactory is cached triggers TableReferenceOutOfDateException.
                    engine.execute("DROP TABLE telemetry", sqlCtx);
                    engine.execute(TELEMETRY_DDL, sqlCtx);
                    engine.execute("INSERT INTO telemetry VALUES (" + (h1 + 700L) + "::timestamp, 21, 3)", sqlCtx);
                    collected.clear();
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(ReadStatus.OK, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(
                            h1 + ",1000,4\n"
                                    + h1 + ",2000,2\n"
                                    + h1 + ",3000,4\n"
                                    + h2 + ",1000,32767\n"
                                    + h2 + ",2000,1\n"
                                    + h2 + ",3000,32767\n"
                                    + (h1 + 700L) + ",21,3\n",
                            collected.toString()
                    );
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Dropping and recreating the WAL telemetry table while usageFactory is cached also triggers TableReferenceOutOfDateException.
                    engine.execute("DROP TABLE \"" + walTable + "\"", sqlCtx);
                    engine.execute(walTableDdl, sqlCtx);
                    engine.execute("INSERT INTO \"" + walTable + "\" VALUES (" + (h1 + 1000L) + "::timestamp, 1, 1, 1, 1, 1000, 1000, 2000.0, 0, 0)", sqlCtx);
                    collected.clear();
                    Assert.assertEquals(ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(0, collected.length());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(ReadStatus.OK, reader.readUsageRows(h1, h3, collect, Job.RUNNING_STATUS));
                    Assert.assertEquals(
                            h1 + ",1000,1\n"
                                    + h1 + ",2000,1\n"
                                    + h1 + ",3000,2\n"
                                    + (h1 + 700L) + ",21,3\n",
                            collected.toString()
                    );
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testTelemetrySendJobStateMachineAndDnsZeroAlloc() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicLong wallMicros = new AtomicLong(10L * Micros.HOUR_MICROS);
            final AtomicLong monoNanos = new AtomicLong(1_000_000_000L);
            final AtomicReference<Function<WireRequest, WireReply>> handlerRef = new AtomicReference<>(req -> WireReply.ok("{}"));

            try (WireCollector collector = new WireCollector(null, req -> handlerRef.get().apply(req));
                 CairoEngine engine = new CairoEngine(new DefaultCairoConfiguration(root) {
                     @Override
                     public @NotNull MicrosecondClock getMicrosecondClock() {
                         return wallMicros::get;
                     }

                     @Override
                     public @NotNull NanosecondClock getNanosecondClock() {
                         return monoNanos::get;
                     }
                 });
                 SqlExecutionContextImpl sqlCtx = new SqlExecutionContextImpl(engine, 1)) {
                sqlCtx.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null);
                final String walTable = engine.getConfiguration().getSystemTableNamePrefix() + "telemetry_wal";
                engine.execute(TELEMETRY_CONFIG_DDL, sqlCtx);
                engine.execute("CREATE TABLE \"" + walTable + "\" (created TIMESTAMP, event SHORT, tableId INT, walId INT, "
                        + "seqTxn LONG, rowCount LONG, physicalRowCount LONG, latency FLOAT, minTimestamp TIMESTAMP, maxTimestamp TIMESTAMP) "
                        + "TIMESTAMP(created) PARTITION BY DAY BYPASS WAL", sqlCtx);
                engine.execute(TELEMETRY_DDL, sqlCtx);

                final TelemetryEndpoint endpoint = TelemetryEndpoint.parse("http://127.0.0.1:" + collector.port());
                final TestTelemetryConfig cfg = new TestTelemetryConfig(engine.getConfiguration().getTelemetryConfiguration())
                        .withEnabled(true)
                        .withFirstDelay(120_000_000L, 300_000_000L)
                        .withInterval(Micros.HOUR_MICROS, 5 * Micros.MINUTE_MICROS)
                        .withBackoff(2L * Micros.HOUR_MICROS, 24L * Micros.HOUR_MICROS);

                final AtomicInteger resolveCalls = new AtomicInteger();
                final AtomicLong forcedResolveResult = new AtomicLong(0L);
                final AtomicReference<RuntimeException> injectedRuntime = new AtomicReference<>();
                final AtomicReference<AssertionError> injectedAssertion = new AtomicReference<>();

                try (TestSendJob job = new TestSendJob(engine, endpoint, cfg, resolveCalls, forcedResolveResult, injectedRuntime, injectedAssertion)) {
                    Assert.assertFalse(job.run(Job.TERMINATING_STATUS));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    monoNanos.addAndGet(TimeUnit.MINUTES.toNanos(2) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(0, resolveCalls.get());

                    engine.getConsoleActivity().recordDelivery();
                    monoNanos.addAndGet(TimeUnit.MINUTES.toNanos(4));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(0, resolveCalls.get());
                    Assert.assertEquals(0, collector.requests.size());

                    wallMicros.addAndGet(cfg.getSendConsoleWindowMicros() + Micros.HOUR_MICROS);
                    cfg.withInterval(Micros.HOUR_MICROS, 0L);
                    monoNanos.addAndGet(TimeUnit.MINUTES.toNanos(66));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(0, resolveCalls.get());
                    Assert.assertEquals(0, collector.requests.size());

                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '10.0', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    // Retry-After: 0 must not undercut the 2h backoff.
                    handlerRef.set(req -> WireReply.status(503, "Retry-After: 0\r\n", "{}"));
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(1, resolveCalls.get());
                    Assert.assertEquals(1, collector.requests.size());
                    Assert.assertEquals("/add-ent", collector.requests.get(0).path);

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(2) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(1, collector.requests.size());

                    handlerRef.set(req -> WireReply.ok("{}"));
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(2, resolveCalls.get());
                    Assert.assertEquals(3, collector.requests.size());
                    Assert.assertEquals("/add-ent", collector.requests.get(1).path);
                    Assert.assertEquals("/config", collector.requests.get(2).path);
                    Assert.assertEquals(2, collector.connectionsAccepted.get());

                    final long rowHour = Micros.floorHH(wallMicros.get()) - Micros.HOUR_MICROS;
                    final long earlierHour = rowHour - Micros.HOUR_MICROS;
                    final long partialHourTs = rowHour - Micros.MINUTE_MICROS * 15;
                    final String lastUpdatedBeforeRow = Micros.toUSecString(rowHour - Micros.MINUTE_MICROS * 30);
                    handlerRef.set(req -> "/config".equals(req.path)
                            ? WireReply.ok("{\"lastUpdated\":\"" + lastUpdatedBeforeRow + "\"}")
                            : WireReply.ok("{}"));
                    engine.execute("INSERT INTO telemetry VALUES "
                            + "(" + earlierHour + "::timestamp, 6, 1), "
                            + "(" + partialHourTs + "::timestamp, 19, 1), "
                            + "(" + rowHour + "::timestamp, 7, 1)", sqlCtx);
                    engine.execute("INSERT INTO \"" + walTable + "\" VALUES (" + partialHourTs + "::timestamp, 1, 1, 1, 1, 1000, 1000, 2000.0, 0, 0)", sqlCtx);
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(3, resolveCalls.get());
                    Assert.assertEquals(5, collector.requests.size());
                    Assert.assertEquals("/config", collector.requests.get(3).path);
                    Assert.assertEquals("/add", collector.requests.get(4).path);
                    TestUtils.assertContains(collector.requests.get(4).body, "[\"" + rowHour + "\",7,1]");
                    Assert.assertFalse(collector.requests.get(4).body.contains("[\"" + earlierHour + "\",6,1]"));
                    Assert.assertFalse(collector.requests.get(4).body.contains("[\"" + partialHourTs + "\",19,1]"));
                    Assert.assertFalse(collector.requests.get(4).body.contains("[\"" + earlierHour + "\",1000,"));
                    Assert.assertEquals(3, collector.connectionsAccepted.get());

                    wallMicros.addAndGet(Micros.HOUR_MICROS);
                    final long nextRowHour = rowHour + Micros.HOUR_MICROS;
                    engine.execute("INSERT INTO telemetry VALUES (" + nextRowHour + "::timestamp, 8, 2)", sqlCtx);
                    handlerRef.set(req -> "/add".equals(req.path) ? WireReply.status(500, "", "{}") : WireReply.ok("{}"));
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(4, resolveCalls.get());
                    Assert.assertEquals(6, collector.requests.size());
                    Assert.assertEquals("/add", collector.requests.get(5).path);

                    handlerRef.set(req -> "/config".equals(req.path)
                            ? WireReply.ok("{\"lastUpdated\":\"" + Micros.toUSecString(nextRowHour - Micros.MINUTE_MICROS * 30) + "\"}")
                            : WireReply.ok("{}"));
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(2));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(5, resolveCalls.get());
                    Assert.assertEquals(8, collector.requests.size());
                    Assert.assertEquals("/config", collector.requests.get(6).path);
                    Assert.assertEquals("/add", collector.requests.get(7).path);
                    TestUtils.assertContains(collector.requests.get(7).body, "[\"" + nextRowHour + "\",8,2]");
                    Assert.assertFalse(collector.requests.get(7).body.contains("[\"" + rowHour + "\",7,1]"));
                    Assert.assertFalse(collector.requests.get(7).body.contains("[\"" + earlierHour + "\",6,1]"));

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(5, resolveCalls.get());
                    Assert.assertEquals(8, collector.requests.size());

                    // With telemetry_config populated and unsent rows ready, a recent console delivery suppresses the cycle.
                    final long suppressedRowHour = nextRowHour + Micros.HOUR_MICROS;
                    engine.execute("INSERT INTO telemetry VALUES (" + suppressedRowHour + "::timestamp, 9, 1)", sqlCtx);
                    engine.getConsoleActivity().recordDelivery();
                    wallMicros.addAndGet(cfg.getSendConsoleWindowMicros());
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(5, resolveCalls.get());
                    Assert.assertEquals(8, collector.requests.size());

                    wallMicros.addAndGet(Micros.HOUR_MICROS);
                    handlerRef.set(req -> WireReply.status(429, "Retry-After: 10800\r\n", "{}"));
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(6, resolveCalls.get());
                    Assert.assertEquals("/config", collector.requests.get(8).path);

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(3) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(9, collector.requests.size());

                    handlerRef.set(req -> WireReply.ok("{},\"b\":{\"lastUpdated\":\"1970-01-01T00:00:00Z\"}"));
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(10, collector.requests.size());

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(4) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(10, collector.requests.size());

                    // A lookup that times out, a lookup that fails and a cycle that throws back off like failed
                    // requests: as the third, fourth and fifth consecutive failures they wait 8h, 16h and the 24h cap.
                    forcedResolveResult.set(TestSendJob.PENDING);
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(8, resolveCalls.get());
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(8) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(8, resolveCalls.get());

                    forcedResolveResult.set(TestSendJob.UNRESOLVED);
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(9, resolveCalls.get());
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(16) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(9, resolveCalls.get());
                    forcedResolveResult.set(0L);

                    injectedRuntime.set(new RuntimeException("boom"));
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertNull(injectedRuntime.get());
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(24) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(9, resolveCalls.get());

                    handlerRef.set(req -> WireReply.status(429, "Retry-After: 172800\r\n", "{}"));
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(10, resolveCalls.get());
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(24) - 1L);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));

                    injectedAssertion.set(new AssertionError("expected"));
                    monoNanos.addAndGet(1L);
                    try {
                        job.run(Job.RUNNING_STATUS);
                        Assert.fail("expected AssertionError");
                    } catch (AssertionError expected) {
                        Assert.assertEquals("expected", expected.getMessage());
                    }

                    handlerRef.set(req -> WireReply.ok("{}"));
                    engine.execute("DROP TABLE telemetry", sqlCtx);
                    Assert.assertFalse(job.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final long timeout = TimeUnit.SECONDS.toNanos(5);
                    for (int i = 0; i < 128; i++) {
                        final long warm = job.resolve(timeout, Job.RUNNING_STATUS);
                        Assert.assertNotEquals(TestSendJob.PENDING, warm);
                        Assert.assertNotEquals(TestSendJob.UNRESOLVED, warm);
                        Net.freeAddrInfo(warm);
                    }
                    final Thread dnsThread = findThread(DNS_THREAD);
                    Assert.assertNotNull(dnsThread);
                    Assert.assertTrue(dnsThread.isDaemon());
                    Assert.assertEquals(Thread.MIN_PRIORITY, dnsThread.getPriority());
                    try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                        final ThreadMXBean bean = scope.getBean();
                        long minCallerAlloc = Long.MAX_VALUE;
                        long minDnsAlloc = Long.MAX_VALUE;
                        for (int round = 0; round < 8; round++) {
                            final long dnsBefore = bean.getThreadAllocatedBytes(dnsThread.threadId());
                            final long callerBefore = bean.getCurrentThreadAllocatedBytes();
                            for (int i = 0; i < 64; i++) {
                                final long addr = job.resolve(timeout, Job.RUNNING_STATUS);
                                if (addr == TestSendJob.PENDING || addr == TestSendJob.UNRESOLVED) {
                                    Assert.fail("unexpected addrInfo: " + addr);
                                }
                                Net.freeAddrInfo(addr);
                            }
                            minCallerAlloc = Math.min(minCallerAlloc, bean.getCurrentThreadAllocatedBytes() - callerBefore);
                            minDnsAlloc = Math.min(minDnsAlloc, bean.getThreadAllocatedBytes(dnsThread.threadId()) - dnsBefore);
                            if (minCallerAlloc == 0L && minDnsAlloc == 0L) {
                                break;
                            }
                        }
                        Assert.assertEquals(0L, minCallerAlloc);
                        Assert.assertEquals(0L, minDnsAlloc);
                    }
                    Assert.assertEquals(TestSendJob.PENDING, job.resolve(timeout, Job.TERMINATING_STATUS));
                    Assert.assertEquals(TestSendJob.PENDING, job.resolve(0L, Job.RUNNING_STATUS));
                    job.close();
                    Assert.assertEquals(TestSendJob.PENDING, job.resolve(timeout, Job.RUNNING_STATUS));
                }
                Assert.assertNull(findThread(DNS_THREAD));
                assertDnsHelperLifecycleAndLeakCleanup(collector.port());

                engine.execute(TELEMETRY_DDL, sqlCtx);
                engine.execute("INSERT INTO telemetry VALUES (" + (Micros.floorHH(wallMicros.get()) - Micros.HOUR_MICROS) + "::timestamp, 8, 2)", sqlCtx);

                final int reqBeforeCaps = collector.requests.size();
                try (TelemetrySendJob capJob = new TelemetrySendJob(
                        engine, endpoint, ServerConfiguration.OSS,
                        new TestTelemetryConfig(cfg).withFirstDelay(0L, 0L).withMaxRequestBodyBytes(64)
                )) {
                    Assert.assertFalse(capJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeCaps, collector.requests.size());
                }
                try (TelemetrySendJob addCapJob = new TelemetrySendJob(
                        engine, endpoint, ServerConfiguration.OSS,
                        new TestTelemetryConfig(cfg).withFirstDelay(0L, 0L).withMaxRequestBodyBytes(200)
                )) {
                    Assert.assertFalse(addCapJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeCaps + 2, collector.requests.size());
                }
                try (TelemetrySendJob timeoutJob = new TelemetrySendJob(
                        engine, endpoint, ServerConfiguration.OSS,
                        new TestTelemetryConfig(cfg).withFirstDelay(0L, 0L).withQueryTimeout(SqlExecutionCircuitBreaker.TIMEOUT_FAIL_ON_FIRST_CHECK)
                )) {
                    Assert.assertFalse(timeoutJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeCaps + 2, collector.requests.size());
                }

                final int reqBeforeEe = collector.requests.size();
                final AtomicInteger eeResolves = new AtomicInteger();
                try (TelemetrySendJob eeJob = new TelemetrySendJob(
                        engine, endpoint, "EE",
                        new TestTelemetryConfig(cfg).withEnabled(false).withFirstDelay(0L, 0L)
                ) {
                    @Override
                    protected long resolveHost(long timeoutNanos, @NotNull WorkerContext workerContext) {
                        eeResolves.incrementAndGet();
                        return super.resolveHost(timeoutNanos, workerContext);
                    }
                }) {
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(1, eeResolves.get());
                    Assert.assertEquals(reqBeforeEe + 1, collector.requests.size());
                    Assert.assertEquals("/add-ent", collector.requests.get(reqBeforeEe).path);
                    TestUtils.assertContains(collector.requests.get(reqBeforeEe).body, "\"releaseType\":\"EE\"");

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(1, eeResolves.get());
                    Assert.assertEquals(reqBeforeEe + 1, collector.requests.size());

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(24));
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(2, eeResolves.get());
                    Assert.assertEquals(reqBeforeEe + 2, collector.requests.size());

                    // Updating telemetry_config before the 24h heartbeat triggers /add-ent immediately and retries until accepted.
                    engine.execute("INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '10.1', 'Linux', NULL, '', 't', 'd')", sqlCtx);
                    handlerRef.set(req -> WireReply.status(500, "", "{}"));
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(3, eeResolves.get());
                    Assert.assertEquals(reqBeforeEe + 3, collector.requests.size());
                    Assert.assertEquals("/add-ent", collector.requests.get(reqBeforeEe + 2).path);
                    TestUtils.assertContains(collector.requests.get(reqBeforeEe + 2).body, "\"version\":\"10.1\"");

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(2) - 1L);
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeEe + 3, collector.requests.size());

                    handlerRef.set(req -> WireReply.ok("{}"));
                    monoNanos.addAndGet(1L);
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(4, eeResolves.get());
                    Assert.assertEquals(reqBeforeEe + 4, collector.requests.size());
                    Assert.assertEquals("/add-ent", collector.requests.get(reqBeforeEe + 3).path);
                    TestUtils.assertContains(collector.requests.get(reqBeforeEe + 3).body, "\"version\":\"10.1\"");

                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(eeJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(4, eeResolves.get());
                    Assert.assertEquals(reqBeforeEe + 4, collector.requests.size());
                }

                final long baseHour = Micros.floorHH(wallMicros.get());
                engine.execute("DROP TABLE telemetry", sqlCtx);
                engine.execute(TELEMETRY_DDL, sqlCtx);
                engine.execute("INSERT INTO telemetry VALUES (" + (baseHour - Micros.HOUR_MICROS) + "::timestamp, 11, 1)", sqlCtx);
                final String recoveryCursorReply = "{\"lastUpdated\":\"" + Micros.toUSecString(baseHour - Micros.HOUR_MICROS - 30L * Micros.MINUTE_MICROS) + "\"}";
                handlerRef.set(req -> "/config".equals(req.path) ? WireReply.ok(recoveryCursorReply) : WireReply.ok("{}"));
                final int reqBeforeDrop = collector.requests.size();
                try (TelemetrySendJob recoveryJob = new TelemetrySendJob(
                        engine, endpoint, ServerConfiguration.OSS,
                        new TestTelemetryConfig(cfg).withEnabled(true).withFirstDelay(0L, 0L)
                )) {
                    Assert.assertFalse(recoveryJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeDrop + 3, collector.requests.size());
                    Assert.assertEquals("/add-ent", collector.requests.get(reqBeforeDrop).path);
                    Assert.assertEquals("/config", collector.requests.get(reqBeforeDrop + 1).path);
                    Assert.assertEquals("/add", collector.requests.get(reqBeforeDrop + 2).path);
                    TestUtils.assertContains(collector.requests.get(reqBeforeDrop + 2).body, "[\"" + (baseHour - Micros.HOUR_MICROS) + "\",11,1]");

                    // Drop and recreate telemetry while usageFactory is cached; the cycle skips without advancing or losing cursorMicros.
                    wallMicros.addAndGet(Micros.HOUR_MICROS);
                    engine.execute("DROP TABLE telemetry", sqlCtx);
                    engine.execute(TELEMETRY_DDL, sqlCtx);
                    engine.execute("INSERT INTO telemetry VALUES "
                            + "(" + (baseHour - 30L * Micros.MINUTE_MICROS) + "::timestamp, 12, 1), "
                            + "(" + (baseHour + 10L * Micros.MINUTE_MICROS) + "::timestamp, 13, 2)", sqlCtx);
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(recoveryJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeDrop + 3, collector.requests.size());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Next normal interval recompiles usageFactory and sends only rows at or after the preserved cursor.
                    monoNanos.addAndGet(TimeUnit.HOURS.toNanos(1));
                    Assert.assertFalse(recoveryJob.run(Job.RUNNING_STATUS));
                    Assert.assertEquals(reqBeforeDrop + 4, collector.requests.size());
                    Assert.assertEquals("/add", collector.requests.get(reqBeforeDrop + 3).path);
                    TestUtils.assertContains(collector.requests.get(reqBeforeDrop + 3).body, "[\"" + (baseHour + 10L * Micros.MINUTE_MICROS) + "\",13,2]");
                    Assert.assertFalse(collector.requests.get(reqBeforeDrop + 3).body.contains("[\"" + (baseHour - 30L * Micros.MINUTE_MICROS) + "\",12,1]"));
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertNull(findThread(DNS_THREAD));
                collector.assertNoError();
            }
        });
    }

    @Test(timeout = 60_000)
    public void testTelemetryUploaderWireHttpsDelayedFinAndZeroAlloc() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicReference<Function<WireRequest, WireReply>> handlerRef = new AtomicReference<>(req -> WireReply.ok("{}"));
            final AtomicBoolean isStopped = new AtomicBoolean();
            final TestTelemetryConfig cfg = new TestTelemetryConfig(new DefaultCairoConfiguration(root).getTelemetryConfiguration())
                    .withTimeouts(2_000, 2_000, 2_000, 20)
                    .withBodyLimits(4096, 128);

            try (WireCollector collector = new WireCollector(null, req -> handlerRef.get().apply(req));
                 DirectUtf8Sink body = new DirectUtf8Sink(256)) {
                body.putAscii("{\"id\":\"0x1\"}");
                final TelemetryEndpoint ep = TelemetryEndpoint.parse("http://127.0.0.1:" + collector.port() + "/v1");
                final long addrInfo = Net.getAddrInfo(ep.getHost(), ep.getPort());
                Assert.assertNotEquals(-1L, addrInfo);
                try (TelemetryUploader uploader = new TelemetryUploader(ep, cfg, "10.3.1", isStopped::get)) {
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(0L, body));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(-1L, body));

                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(addrInfo, body));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals("{}", Utf8s.toString(uploader.getReplyBody()));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(1, collector.connectionsAccepted.get());

                    handlerRef.set(req -> WireReply.status(
                            200,
                            "Set-Cookie: proxy=1; UnknownProxyAttr=1; Max-Age=bad\r\n",
                            "{}"
                    ));
                    final LogCapture logCapture = new LogCapture();
                    logCapture.start();
                    try {
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                        logCapture.drain();
                        logCapture.assertNotLogged("unknown cookie attribute");
                        logCapture.assertNotLogged("invalid cookie Max-Age");
                    } finally {
                        logCapture.stop();
                    }

                    final String cursorJson = "{\"lastUpdated\":\"2026-01-01T00:00:00Z\"}";
                    try (TelemetryCodec replyCodec = new TelemetryCodec(1024)) {
                        handlerRef.set(req -> WireReply.raw(
                                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " + cursorJson.length() + "\r\n\r\n" + cursorJson,
                                false,
                                true
                        ));
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                        Assert.assertEquals(cursorJson, Utf8s.toString(uploader.getReplyBody()));
                        Assert.assertTrue(replyCodec.parseConfigReply(uploader.getReplyBody()));
                        Assert.assertTrue(replyCodec.hasParsedCursor());

                        handlerRef.set(req -> WireReply.raw(
                                "HTTP/1.1 200 OK\r\nConnection: keep-alive, CLOSE\r\nContent-Length: " + cursorJson.length() + "\r\n\r\n" + cursorJson,
                                false,
                                true
                        ));
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                        Assert.assertEquals(2, collector.connectionsAccepted.get());
                        Assert.assertEquals(cursorJson, Utf8s.toString(uploader.getReplyBody()));
                        Assert.assertTrue(replyCodec.parseConfigReply(uploader.getReplyBody()));
                        Assert.assertTrue(replyCodec.hasParsedCursor());

                        handlerRef.set(req -> WireReply.raw(
                                "HTTP/1.0 200 OK\r\nContent-Length: " + cursorJson.length() + "\r\n\r\n" + cursorJson,
                                false,
                                true
                        ));
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                        Assert.assertEquals(3, collector.connectionsAccepted.get());
                        Assert.assertEquals(cursorJson, Utf8s.toString(uploader.getReplyBody()));
                        Assert.assertTrue(replyCodec.parseConfigReply(uploader.getReplyBody()));
                        Assert.assertTrue(replyCodec.hasParsedCursor());
                    }

                    final CountDownLatch peerClosed = new CountDownLatch(1);
                    handlerRef.set(req -> new WireReply("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", true, false, peerClosed, null));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(addrInfo, body));
                    Assert.assertEquals(4, collector.connectionsAccepted.get());
                    Assert.assertTrue(peerClosed.await(5, TimeUnit.SECONDS));

                    handlerRef.set(req -> WireReply.raw(
                            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n15\r\n{\"lastUpdated\":null}\n\r\n0\r\n\r\n",
                            false,
                            false
                    ));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(5, collector.connectionsAccepted.get());
                    Assert.assertEquals("{\"lastUpdated\":null}\n", Utf8s.toString(uploader.getReplyBody()));
                    Assert.assertEquals(0, collector.reusedClosedConnections.get());

                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 204 No Content\r\n\r\n", false, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(5, collector.connectionsAccepted.get());

                    handlerRef.set(req -> WireReply.status(429, "Retry-After: 120\r\n", "{}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(120_000L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.status(503, "Retry-After: 45\r\n", "{}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(45_000L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\nRetry-After: 180\r\n\r\nrate limited", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(180_000L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.raw("HTTP/1.0 503 Service Unavailable\r\nRetry-After: 90\r\n\r\nbusy", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(90_000L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 429 Too Many Requests\r\nRetry-After: 240\r\nContent-Length: 500\r\n\r\n", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(240_000L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 300\r\nContent-Length: 500\r\n\r\n", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(300_000L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.status(500, "", "{}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(-1L, uploader.getLastRetryAfterMillis());

                    handlerRef.set(req -> WireReply.raw("HTTP/2 200 OK\r\nContent-Length: 2\r\n\r\n{}", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));

                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 200 OK\r\n\r\n{}", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));

                    final int connsBeforeHttpEx = collector.connectionsAccepted.get();
                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 200 OK\r\nContent-Length: abc\r\n\r\n", false, true));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(0, uploader.getReplyBody().size());
                    Assert.assertEquals(connsBeforeHttpEx + 1, collector.connectionsAccepted.get());
                    handlerRef.set(req -> WireReply.ok("{\"lastUpdated\":null}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals("{\"lastUpdated\":null}", Utf8s.toString(uploader.getReplyBody()));
                    Assert.assertEquals(connsBeforeHttpEx + 2, collector.connectionsAccepted.get());
                    Assert.assertEquals(0, collector.reusedClosedConnections.get());

                    // Release the single-threaded collector before exercising the STOPPED branch of catch (HttpException).
                    uploader.disconnect();
                    final AtomicBoolean isRequestReceived = new AtomicBoolean();
                    final AtomicBoolean isStopArmed = new AtomicBoolean();
                    final CountDownLatch clientInAwaitRead = new CountDownLatch(1);
                    final CountDownLatch responseWritten = new CountDownLatch(1);
                    final CountDownLatch stopPeerClosed = new CountDownLatch(1);
                    final BooleanSupplier stopOnHttpExCheck = () -> {
                        if (isRequestReceived.get() && !isStopArmed.getAndSet(true)) {
                            clientInAwaitRead.countDown();
                            awaitLatchOrFail(responseWritten, "timed out waiting for malformed response write");
                            return false;
                        }
                        if (isStopArmed.get()) {
                            awaitLatchOrFail(stopPeerClosed, "stopCheck fired before disconnect(); expected catch (HttpException) path");
                            return true;
                        }
                        return false;
                    };
                    handlerRef.set(req -> new WireReply(
                            "HTTP/1.1 200 OK\r\nContent-Length: abc\r\n\r\n",
                            false,
                            true,
                            stopPeerClosed,
                            () -> {
                                isRequestReceived.set(true);
                                awaitLatchQuietly(clientInAwaitRead);
                            },
                            responseWritten::countDown
                    ));
                    final TestTelemetryConfig stopHttpExCfg = new TestTelemetryConfig(cfg).withTimeouts(2_000, 2_000, 5_000, 100);
                    try (TelemetryUploader stopOnHttpExUploader = new TelemetryUploader(ep, stopHttpExCfg, "10.3.1", stopOnHttpExCheck)) {
                        try {
                            Assert.assertEquals(TelemetryUploader.SendResult.STOPPED, stopOnHttpExUploader.sendConfig(addrInfo, body));
                        } finally {
                            clientInAwaitRead.countDown();
                        }
                        Assert.assertEquals(0, responseWritten.getCount());
                        Assert.assertEquals(0, stopOnHttpExUploader.getReplyBody().size());
                        Assert.assertEquals(connsBeforeHttpEx + 3, collector.connectionsAccepted.get());
                        // Running another request before stopOnHttpExUploader.close() proves catch (HttpException) disconnected.
                        handlerRef.set(req -> WireReply.ok("{}"));
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                        Assert.assertEquals(connsBeforeHttpEx + 4, collector.connectionsAccepted.get());
                        Assert.assertEquals(0, collector.reusedClosedConnections.get());
                    }

                    handlerRef.set(req -> WireReply.ok("a".repeat(200)));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(0, uploader.getReplyBody().size());

                    handlerRef.set(req -> WireReply.raw("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n{\"a\":", true, false));
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals(0, uploader.getReplyBody().size());

                    final CountDownLatch stallEntered = new CountDownLatch(1);
                    final CountDownLatch stallRelease = new CountDownLatch(1);
                    handlerRef.set(req -> new WireReply(null, true, false, null, () -> {
                        stallEntered.countDown();
                        try {
                            stallRelease.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }));
                    final Thread stopper = new Thread(() -> {
                        try {
                            if (stallEntered.await(5, TimeUnit.SECONDS)) {
                                isStopped.set(true);
                            }
                        } catch (InterruptedException ignored) {
                        }
                    });
                    stopper.setDaemon(true);
                    stopper.start();
                    try {
                        Assert.assertEquals(TelemetryUploader.SendResult.STOPPED, uploader.sendConfig(addrInfo, body));
                    } finally {
                        stallRelease.countDown();
                        stopper.join(5_000);
                    }
                    Assert.assertEquals(TelemetryUploader.SendResult.STOPPED, uploader.sendConfig(addrInfo, body));
                    isStopped.set(false);

                    assertUploaderStaleReuseRetryAndGuards(collector, ep, cfg, addrInfo, body, uploader, handlerRef);

                    handlerRef.set(req -> WireReply.ok("{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}"));
                    for (int i = 0; i < 64; i++) {
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(addrInfo, body));
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAdd(addrInfo, body));
                        uploader.disconnect();
                    }
                    try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                        final ThreadMXBean bean = scope.getBean();
                        long minAllocated = Long.MAX_VALUE;
                        for (int round = 0; round < 8; round++) {
                            final long allocBefore = bean.getCurrentThreadAllocatedBytes();
                            for (int i = 0; i < 32; i++) {
                                if (uploader.sendAddEnt(addrInfo, body) != TelemetryUploader.SendResult.OK
                                        || uploader.sendConfig(addrInfo, body) != TelemetryUploader.SendResult.OK
                                        || uploader.sendAdd(addrInfo, body) != TelemetryUploader.SendResult.OK) {
                                    Assert.fail("expected OK during zero-alloc loop");
                                }
                                uploader.disconnect();
                            }
                            minAllocated = Math.min(minAllocated, bean.getCurrentThreadAllocatedBytes() - allocBefore);
                            if (minAllocated == 0L) {
                                break;
                            }
                        }
                        Assert.assertEquals(0L, minAllocated);
                    }
                } finally {
                    Net.freeAddrInfo(addrInfo);
                }
                collector.assertNoError();
            }

            final KeyStore ks = KeyStore.getInstance("JKS");
            try (InputStream is = TelemetrySendTest.class.getResourceAsStream("/keystore/server.keystore")) {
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

            final AtomicReference<Function<WireRequest, WireReply>> httpsHandler = new AtomicReference<>(req -> WireReply.ok("{}"));
            try (WireCollector tlsCollector = new WireCollector(serverSsl, req -> httpsHandler.get().apply(req));
                 DirectUtf8Sink body = new DirectUtf8Sink(256)) {
                body.putAscii("{\"id\":\"0x1\"}");
                final TelemetryEndpoint ep = TelemetryEndpoint.parse("https://localhost:" + tlsCollector.port());
                final long addrInfo = Net.getAddrInfo("127.0.0.1", ep.getPort());
                Assert.assertNotEquals(-1L, addrInfo);
                try (TelemetryUploader uploader = new TelemetryUploader(ep, cfg, "10.3.1", () -> false, trustConfig)) {
                    httpsHandler.set(req -> "/config".equals(req.path)
                            ? WireReply.raw(
                            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n26\r\n{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}\r\n0\r\n\r\n",
                            false,
                            false
                    )
                            : WireReply.ok("{}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(addrInfo, body));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals("{\"lastUpdated\":\"2026-03-15T12:30:45Z\"}", Utf8s.toString(uploader.getReplyBody()));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(1, tlsCollector.connectionsAccepted.get());

                    httpsHandler.set(req -> WireReply.raw("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}", false, true));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAddEnt(addrInfo, body));
                    httpsHandler.set(req -> WireReply.ok("{}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendAdd(addrInfo, body));
                    Assert.assertEquals(2, tlsCollector.connectionsAccepted.get());
                    Assert.assertEquals(0, tlsCollector.reusedClosedConnections.get());

                    // Wire-flight stale-reuse retry over HTTPS: server holds conn 2 open until Request 2 arrives, then closes without headers.
                    final AtomicInteger tlsRetryAttempts = new AtomicInteger();
                    httpsHandler.set(req -> tlsRetryAttempts.getAndIncrement() == 0
                            ? WireReply.raw(null, true, false)
                            : WireReply.ok("{\"lastUpdated\":\"2026-04-01T00:00:00Z\"}"));
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
                    Assert.assertEquals("{\"lastUpdated\":\"2026-04-01T00:00:00Z\"}", Utf8s.toString(uploader.getReplyBody()));
                    Assert.assertEquals(2, tlsRetryAttempts.get());
                    Assert.assertEquals(3, tlsCollector.connectionsAccepted.get());

                    uploader.disconnect();

                    // The production constructor validates against the JDK trust store, which does not trust the
                    // test certificate: the handshake fails and no request reaches the collector.
                    final int requestsBeforeRejects = tlsCollector.requests.size();
                    try (TelemetryUploader productionUploader = new TelemetryUploader(ep, cfg, "10.3.1", () -> false)) {
                        Assert.assertEquals(TelemetryUploader.SendResult.FAILED, productionUploader.sendConfig(addrInfo, body));
                    }
                    Assert.assertEquals(4, tlsCollector.connectionsAccepted.get());
                    Assert.assertEquals(requestsBeforeRejects, tlsCollector.requests.size());

                    // Validation also checks the host name: the trusted certificate names localhost, not 127.0.0.1.
                    final TelemetryEndpoint ipEp = TelemetryEndpoint.parse("https://127.0.0.1:" + tlsCollector.port());
                    try (TelemetryUploader ipUploader = new TelemetryUploader(ipEp, cfg, "10.3.1", () -> false, trustConfig)) {
                        Assert.assertEquals(TelemetryUploader.SendResult.FAILED, ipUploader.sendConfig(addrInfo, body));
                    }
                    Assert.assertEquals(5, tlsCollector.connectionsAccepted.get());
                    Assert.assertEquals(requestsBeforeRejects, tlsCollector.requests.size());
                } finally {
                    Net.freeAddrInfo(addrInfo);
                }
                tlsCollector.assertNoError();
            }

            // Reused HTTPS retry must pass the shared request deadline into HttpClient.connect() so a stalled retry TLS handshake times out within requestTimeoutMillis rather than tlsTimeoutMillis.
            final CountDownLatch stallRetryAccepted = new CountDownLatch(1);
            final CountDownLatch releaseStallRetry = new CountDownLatch(1);
            final AtomicReference<Throwable> stallRetryError = new AtomicReference<>();
            try (ServerSocket stallRetryServer = new ServerSocket()) {
                stallRetryServer.setReuseAddress(true);
                stallRetryServer.bind(new InetSocketAddress("127.0.0.1", 0));
                final int stallRetryPort = stallRetryServer.getLocalPort();
                final Thread stallRetryThread = new Thread(() -> {
                    try {
                        try (Socket raw1 = stallRetryServer.accept()) {
                            final SSLSocket ssl1 = (SSLSocket) serverSsl.getSocketFactory().createSocket(raw1, null, raw1.getPort(), false);
                            ssl1.setUseClientMode(false);
                            ssl1.startHandshake();
                            final BufferedInputStream in1 = new BufferedInputStream(ssl1.getInputStream());
                            WireCollector.readRequest(in1);
                            ssl1.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}".getBytes(StandardCharsets.US_ASCII));
                            ssl1.getOutputStream().flush();
                            // Read Request 2 on reused connection, then close without headers to force a retry.
                            WireCollector.readRequest(in1);
                        }
                        try (Socket raw2 = stallRetryServer.accept()) {
                            stallRetryAccepted.countDown();
                            // Stall TLS handshake on retry connection until released.
                            releaseStallRetry.await(10, TimeUnit.SECONDS);
                        }
                    } catch (IOException ignored) {
                    } catch (Throwable th) {
                        stallRetryError.compareAndSet(null, th);
                    } finally {
                        stallRetryAccepted.countDown();
                    }
                }, "tls-retry-deadline-server");
                stallRetryThread.setDaemon(true);
                stallRetryThread.start();

                final TelemetryEndpoint stallRetryEp = TelemetryEndpoint.parse("https://localhost:" + stallRetryPort);
                final long stallRetryAddr = Net.getAddrInfo("127.0.0.1", stallRetryPort);
                Assert.assertNotEquals(-1L, stallRetryAddr);
                final TestTelemetryConfig retryDeadlineCfg = new TestTelemetryConfig(cfg)
                        .withTimeouts(5_000, 5_000, 300, 20);
                try (TelemetryUploader uploader = new TelemetryUploader(stallRetryEp, retryDeadlineCfg, "10.3.1", () -> false, trustConfig);
                     DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                    body.putAscii("{\"id\":\"0x1\"}");
                    Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(stallRetryAddr, body));
                    final long startNanos = System.nanoTime();
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(stallRetryAddr, body));
                    final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue(stallRetryAccepted.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("retry TLS handshake should respect request timeout, elapsed=" + elapsedMillis + "ms", elapsedMillis < 2_500L);
                } finally {
                    releaseStallRetry.countDown();
                    Net.freeAddrInfo(stallRetryAddr);
                    stallRetryServer.close();
                    stallRetryThread.join(5_000);
                }
                if (stallRetryError.get() != null) {
                    throw new AssertionError("retry deadline TLS server failed", stallRetryError.get());
                }
            }

            try (ServerSocket rawServer = new ServerSocket()) {
                rawServer.setReuseAddress(true);
                rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
                final int corruptPort = rawServer.getLocalPort();
                final AtomicReference<Throwable> corruptError = new AtomicReference<>();
                final Thread corruptThread = new Thread(() -> {
                    try (Socket raw = rawServer.accept()) {
                        final SSLSocket ssl = (SSLSocket) serverSsl.getSocketFactory().createSocket(raw, null, raw.getPort(), false);
                        ssl.setUseClientMode(false);
                        ssl.startHandshake();
                        WireCollector.readRequest(new BufferedInputStream(ssl.getInputStream()));
                        raw.getOutputStream().write(new byte[]{
                                0x17, 0x03, 0x03, 0x00, 0x10,
                                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16
                        });
                        raw.getOutputStream().flush();
                        while (raw.getInputStream().read() != -1) {
                        }
                    } catch (IOException ignored) {
                    } catch (Throwable th) {
                        corruptError.compareAndSet(null, th);
                    }
                }, "tls-corrupt-record-server");
                corruptThread.setDaemon(true);
                corruptThread.start();

                final TelemetryEndpoint corruptEp = TelemetryEndpoint.parse("https://localhost:" + corruptPort);
                final long corruptAddr = Net.getAddrInfo("127.0.0.1", corruptPort);
                Assert.assertNotEquals(-1L, corruptAddr);
                final LogCapture tlsLogCapture = new LogCapture();
                tlsLogCapture.start();
                try (TelemetryUploader uploader = new TelemetryUploader(corruptEp, cfg, "10.3.1", () -> false, trustConfig);
                     DirectUtf8Sink body = new DirectUtf8Sink(64)) {
                    body.putAscii("{\"id\":\"0x1\"}");
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendAddEnt(corruptAddr, body));
                    tlsLogCapture.drain();
                    tlsLogCapture.assertNotLogged(" E ");
                    tlsLogCapture.assertNotLogged("could not unwrap SSL packet");
                } finally {
                    tlsLogCapture.stop();
                    Net.freeAddrInfo(corruptAddr);
                    rawServer.close();
                    corruptThread.join(5_000);
                }
                if (corruptError.get() != null) {
                    throw new AssertionError("corrupt TLS server failed", corruptError.get());
                }
            }
        });
    }

    private static void assertHttpOk(String url) throws Exception {
        final HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        conn.setConnectTimeout(5_000);
        conn.setReadTimeout(5_000);
        try {
            Assert.assertEquals(200, conn.getResponseCode());
        } finally {
            conn.disconnect();
        }
    }

    private static void assertDnsHelperLifecycleAndLeakCleanup(int port) throws Exception {
        final AtomicInteger lookupCalls = new AtomicInteger();
        final AtomicInteger freeCalls = new AtomicInteger();
        final AtomicReference<CountDownLatch> enteredRef = new AtomicReference<>();
        final AtomicReference<CountDownLatch> releaseRef = new AtomicReference<>();
        final AtomicReference<CountDownLatch> exitedRef = new AtomicReference<>();
        final AtomicBoolean isReturningUnresolved = new AtomicBoolean();
        final AtomicBoolean isFlippingStopOnLookup = new AtomicBoolean();
        final AtomicBoolean isDynamicStop = new AtomicBoolean();

        final NetworkFacade stubNf = new NetworkFacadeImpl() {
            @Override
            public void freeAddrInfo(long pAddrInfo) {
                freeCalls.incrementAndGet();
                super.freeAddrInfo(pAddrInfo);
            }

            @Override
            public long getAddrInfo(LPSZ host, int p) {
                lookupCalls.incrementAndGet();
                final CountDownLatch entered = enteredRef.get();
                if (entered != null) {
                    entered.countDown();
                }
                try {
                    final CountDownLatch release = releaseRef.get();
                    if (release != null) {
                        try {
                            Assert.assertTrue(release.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    final long addr = isReturningUnresolved.get() ? TelemetryDnsHelper.UNRESOLVED : super.getAddrInfo(host, p);
                    if (isFlippingStopOnLookup.get()) {
                        isDynamicStop.set(true);
                    }
                    return addr;
                } finally {
                    final CountDownLatch exited = exitedRef.get();
                    if (exited != null) {
                        exited.countDown();
                    }
                }
            }
        };

        // Pre-native early exit: close() joins cleanly with zero native lookup or post-close sink allocation.
        try (TelemetryDnsHelper earlyExit = new TelemetryDnsHelper("127.0.0.1", port, stubNf)) {
            Assert.assertEquals(TelemetryDnsHelper.PENDING, earlyExit.resolve(0L, () -> false));
            Assert.assertEquals(TelemetryDnsHelper.PENDING, earlyExit.resolve(TimeUnit.SECONDS.toNanos(5), () -> true));
            final AtomicInteger checkCalls = new AtomicInteger();
            Assert.assertEquals(TelemetryDnsHelper.PENDING, earlyExit.resolve(TimeUnit.SECONDS.toNanos(5), () -> checkCalls.incrementAndGet() >= 2));
            earlyExit.close();
            Assert.assertEquals(TelemetryDnsHelper.PENDING, earlyExit.resolve(TimeUnit.SECONDS.toNanos(5), () -> false));
            Assert.assertNull(findThread(DNS_THREAD));
            Assert.assertEquals(0, lookupCalls.get());
        }

        // Real UNRESOLVED, in-flight timeout, busy resolve, late free in run(), mid-wait stop, unclaimed free in finally.
        try (TelemetryDnsHelper helper = new TelemetryDnsHelper("127.0.0.1", port, stubNf)) {
            isReturningUnresolved.set(true);
            Assert.assertEquals(TelemetryDnsHelper.UNRESOLVED, helper.resolve(TimeUnit.SECONDS.toNanos(5), () -> false));
            Assert.assertEquals(0, freeCalls.get());
            isReturningUnresolved.set(false);

            final CountDownLatch timeoutEntered = new CountDownLatch(1);
            final CountDownLatch timeoutRelease = new CountDownLatch(1);
            final CountDownLatch timeoutExited = new CountDownLatch(1);
            enteredRef.set(timeoutEntered);
            releaseRef.set(timeoutRelease);
            exitedRef.set(timeoutExited);
            Assert.assertEquals(TelemetryDnsHelper.PENDING, helper.resolve(TimeUnit.MILLISECONDS.toNanos(40), () -> false));
            Assert.assertTrue(timeoutEntered.await(5, TimeUnit.SECONDS));
            final int lookupsBeforeBusy = lookupCalls.get();
            Assert.assertEquals(TelemetryDnsHelper.PENDING, helper.resolve(TimeUnit.SECONDS.toNanos(5), () -> false));
            Assert.assertEquals(lookupsBeforeBusy, lookupCalls.get());
            timeoutRelease.countDown();
            Assert.assertTrue(timeoutExited.await(5, TimeUnit.SECONDS));
            TestUtils.assertEventually(() -> Assert.assertEquals(1, freeCalls.get()));
            enteredRef.set(null);
            releaseRef.set(null);
            exitedRef.set(null);

            final long recovered = helper.resolve(TimeUnit.SECONDS.toNanos(5), () -> false);
            Assert.assertTrue(recovered > 0L);
            Net.freeAddrInfo(recovered);

            final CountDownLatch stopEntered = new CountDownLatch(1);
            final CountDownLatch stopRelease = new CountDownLatch(1);
            final CountDownLatch stopExited = new CountDownLatch(1);
            enteredRef.set(stopEntered);
            releaseRef.set(stopRelease);
            exitedRef.set(stopExited);
            isReturningUnresolved.set(true);
            isDynamicStop.set(false);
            final Thread stopper = new Thread(() -> {
                try {
                    if (stopEntered.await(5, TimeUnit.SECONDS)) {
                        isDynamicStop.set(true);
                    }
                } catch (InterruptedException ignored) {
                }
            });
            stopper.setDaemon(true);
            stopper.start();
            try {
                Assert.assertEquals(TelemetryDnsHelper.PENDING, helper.resolve(TimeUnit.SECONDS.toNanos(5), isDynamicStop::get));
            } finally {
                stopRelease.countDown();
                stopper.join(5_000);
            }
            Assert.assertTrue(stopExited.await(5, TimeUnit.SECONDS));
            enteredRef.set(null);
            releaseRef.set(null);
            exitedRef.set(null);
            isReturningUnresolved.set(false);
            Assert.assertEquals(1, freeCalls.get());

            final int lookupsBeforeUnclaimed = lookupCalls.get();
            final int freesBeforeUnclaimed = freeCalls.get();
            isFlippingStopOnLookup.set(true);
            TestUtils.assertEventually(() -> {
                if (lookupCalls.get() == lookupsBeforeUnclaimed) {
                    isDynamicStop.set(false);
                    Assert.assertEquals(TelemetryDnsHelper.PENDING, helper.resolve(TimeUnit.SECONDS.toNanos(5), isDynamicStop::get));
                }
                Assert.assertEquals(lookupsBeforeUnclaimed + 1, lookupCalls.get());
                Assert.assertEquals(freesBeforeUnclaimed + 1, freeCalls.get());
            });
            isFlippingStopOnLookup.set(false);
            isDynamicStop.set(false);
        }
        Assert.assertNull(findThread(DNS_THREAD));

        // close() while in native lookup returns immediately without stalling, and run() frees the late addrInfo.
        final CountDownLatch closeEntered = new CountDownLatch(1);
        final CountDownLatch closeRelease = new CountDownLatch(1);
        enteredRef.set(closeEntered);
        releaseRef.set(closeRelease);
        final int freesBeforeClose = freeCalls.get();
        final TelemetryDnsHelper wedged = new TelemetryDnsHelper("127.0.0.1", port, stubNf);
        try {
            Assert.assertEquals(TelemetryDnsHelper.PENDING, wedged.resolve(TimeUnit.MILLISECONDS.toNanos(40), () -> false));
            Assert.assertTrue(closeEntered.await(5, TimeUnit.SECONDS));
            final long closeStartNanos = System.nanoTime();
            wedged.close();
            Assert.assertTrue(System.nanoTime() - closeStartNanos < TimeUnit.MILLISECONDS.toNanos(80));
        } finally {
            closeRelease.countDown();
        }
        TestUtils.assertEventually(() -> {
            Assert.assertEquals(freesBeforeClose + 1, freeCalls.get());
            Assert.assertNull(findThread(DNS_THREAD));
        });
    }

    private static void assertUploaderStaleReuseRetryAndGuards(
            WireCollector collector,
            TelemetryEndpoint ep,
            TestTelemetryConfig cfg,
            long addrInfo,
            DirectUtf8Sink body,
            TelemetryUploader uploader,
            AtomicReference<Function<WireRequest, WireReply>> handlerRef
    ) throws Exception {
        // Wire-flight stale-reuse single retry (bounded timeouts, configuredMillis >= 0 in capTimeoutMillis).
        handlerRef.set(req -> WireReply.ok("{}"));
        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
        final int connsAfterHttpWarm = collector.connectionsAccepted.get();
        final AtomicInteger httpRetryAttempts = new AtomicInteger();
        handlerRef.set(req -> httpRetryAttempts.getAndIncrement() == 0
                ? WireReply.raw(null, true, false)
                : WireReply.ok("{\"lastUpdated\":\"2026-04-01T00:00:00Z\"}"));
        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
        Assert.assertEquals("{\"lastUpdated\":\"2026-04-01T00:00:00Z\"}", Utf8s.toString(uploader.getReplyBody()));
        Assert.assertEquals(2, httpRetryAttempts.get());
        Assert.assertEquals(connsAfterHttpWarm + 1, collector.connectionsAccepted.get());

        // Release collector before scoped uploaders cover negative connect/TLS and unbounded request timeout retries.
        uploader.disconnect();
        final int connsBeforeNegConnect = collector.connectionsAccepted.get();
        try (TelemetryUploader negConnectUploader = new TelemetryUploader(
                ep,
                new TestTelemetryConfig(cfg).withTimeouts(-1, -1, 2_000, 20),
                "10.3.1",
                () -> false
        )) {
            handlerRef.set(req -> WireReply.ok("{}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, negConnectUploader.sendConfig(addrInfo, body));
            final AtomicInteger negConnectAttempts = new AtomicInteger();
            handlerRef.set(req -> negConnectAttempts.getAndIncrement() == 0
                    ? WireReply.raw(null, true, false)
                    : WireReply.ok("{\"lastUpdated\":\"2026-04-02T00:00:00Z\"}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, negConnectUploader.sendConfig(addrInfo, body));
            Assert.assertEquals("{\"lastUpdated\":\"2026-04-02T00:00:00Z\"}", Utf8s.toString(negConnectUploader.getReplyBody()));
            Assert.assertEquals(2, negConnectAttempts.get());
            Assert.assertEquals(connsBeforeNegConnect + 2, collector.connectionsAccepted.get());
        }

        final int connsBeforeUnbounded = collector.connectionsAccepted.get();
        try (TelemetryUploader unboundedUploader = new TelemetryUploader(
                ep,
                new TestTelemetryConfig(cfg).withTimeouts(2_000, 2_000, -1, 20),
                "10.3.1",
                () -> false
        )) {
            handlerRef.set(req -> WireReply.ok("{}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, unboundedUploader.sendConfig(addrInfo, body));
            final AtomicInteger unboundedAttempts = new AtomicInteger();
            handlerRef.set(req -> unboundedAttempts.getAndIncrement() == 0
                    ? WireReply.raw(null, true, false)
                    : WireReply.ok("{\"lastUpdated\":\"2026-04-03T00:00:00Z\"}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, unboundedUploader.sendConfig(addrInfo, body));
            Assert.assertEquals("{\"lastUpdated\":\"2026-04-03T00:00:00Z\"}", Utf8s.toString(unboundedUploader.getReplyBody()));
            Assert.assertEquals(2, unboundedAttempts.get());
            Assert.assertEquals(connsBeforeUnbounded + 2, collector.connectionsAccepted.get());
        }

        // Write-side RST on a reused connection fails request.send() while headers == null and retries once.
        final int connsBeforeWriteReset = collector.connectionsAccepted.get();
        final CountDownLatch triggerReset = new CountDownLatch(1);
        final CountDownLatch resetPeerClosed = new CountDownLatch(1);
        final AtomicBoolean isResetArmed = new AtomicBoolean();
        final AtomicInteger resetStopChecks = new AtomicInteger();
        final AtomicInteger writeResetCalls = new AtomicInteger();
        final BooleanSupplier resetBeforeSendCheck = () -> {
            if (isResetArmed.get() && resetStopChecks.incrementAndGet() == 3) {
                triggerReset.countDown();
                awaitLatchOrFail(resetPeerClosed, "timed out waiting for peer RST before send");
            }
            return false;
        };
        try (TelemetryUploader writeResetUploader = new TelemetryUploader(ep, cfg, "10.3.1", resetBeforeSendCheck)) {
            handlerRef.set(req -> {
                if (writeResetCalls.getAndIncrement() == 0) {
                    return new WireReply(
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}",
                            true,
                            false,
                            resetPeerClosed,
                            null,
                            () -> {
                                awaitLatchQuietly(triggerReset);
                                collector.resetActiveSocketOnClose();
                            }
                    );
                }
                return WireReply.ok("{\"lastUpdated\":\"2026-04-04T00:00:00Z\"}");
            });
            try {
                Assert.assertEquals(TelemetryUploader.SendResult.OK, writeResetUploader.sendConfig(addrInfo, body));
                Assert.assertEquals(connsBeforeWriteReset + 1, collector.connectionsAccepted.get());
                isResetArmed.set(true);
                Assert.assertEquals(TelemetryUploader.SendResult.OK, writeResetUploader.sendConfig(addrInfo, body));
            } finally {
                triggerReset.countDown();
            }
            Assert.assertTrue(resetPeerClosed.await(5, TimeUnit.SECONDS));
            Assert.assertTrue(resetStopChecks.get() >= 3);
            Assert.assertEquals("{\"lastUpdated\":\"2026-04-04T00:00:00Z\"}", Utf8s.toString(writeResetUploader.getReplyBody()));
            Assert.assertEquals(2, writeResetCalls.get());
            Assert.assertEquals(connsBeforeWriteReset + 2, collector.connectionsAccepted.get());
        }

        // Guard 1: a fresh connection drop before headers does not retry.
        final int connsBeforeFreshDrop = collector.connectionsAccepted.get();
        final AtomicInteger freshDropCalls = new AtomicInteger();
        handlerRef.set(req -> {
            freshDropCalls.incrementAndGet();
            return WireReply.raw(null, true, false);
        });
        Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
        Assert.assertEquals(1, freshDropCalls.get());
        Assert.assertEquals(connsBeforeFreshDrop + 1, collector.connectionsAccepted.get());

        // Guard 2: a reused connection that drops twice stops after one retry.
        handlerRef.set(req -> WireReply.ok("{}"));
        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
        final int connsAfterDoubleDropWarm = collector.connectionsAccepted.get();
        final AtomicInteger doubleDropCalls = new AtomicInteger();
        handlerRef.set(req -> {
            doubleDropCalls.incrementAndGet();
            return WireReply.raw(null, true, false);
        });
        Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
        Assert.assertEquals(2, doubleDropCalls.get());
        Assert.assertEquals(connsAfterDoubleDropWarm + 1, collector.connectionsAccepted.get());

        // Guard 3: a reused connection failing after complete headers does not retry and keeps 429 Retry-After.
        handlerRef.set(req -> WireReply.ok("{}"));
        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
        final int connsAfterMidBodyWarm = collector.connectionsAccepted.get();
        final AtomicInteger midBodyCalls = new AtomicInteger();
        handlerRef.set(req -> {
            midBodyCalls.incrementAndGet();
            return WireReply.raw("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"a\":", true, false);
        });
        Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
        Assert.assertEquals(0, uploader.getReplyBody().size());
        Assert.assertEquals(1, midBodyCalls.get());
        Assert.assertEquals(connsAfterMidBodyWarm, collector.connectionsAccepted.get());

        handlerRef.set(req -> WireReply.ok("{}"));
        Assert.assertEquals(TelemetryUploader.SendResult.OK, uploader.sendConfig(addrInfo, body));
        final int connsAfter429Warm = collector.connectionsAccepted.get();
        final AtomicInteger retryAfterReuseCalls = new AtomicInteger();
        handlerRef.set(req -> {
            retryAfterReuseCalls.incrementAndGet();
            return WireReply.raw("HTTP/1.1 429 Too Many Requests\r\nRetry-After: 65\r\n\r\nrate limited", true, false);
        });
        Assert.assertEquals(TelemetryUploader.SendResult.FAILED, uploader.sendConfig(addrInfo, body));
        Assert.assertEquals(65_000L, uploader.getLastRetryAfterMillis());
        Assert.assertEquals(1, retryAfterReuseCalls.get());
        Assert.assertEquals(connsAfter429Warm, collector.connectionsAccepted.get());

        // Guard 4: a reused connection timing out before headers does not retry.
        final CountDownLatch timeoutRelease = new CountDownLatch(1);
        final CountDownLatch timeoutClosed = new CountDownLatch(1);
        final AtomicInteger timeoutCalls = new AtomicInteger();
        try (TelemetryUploader timeoutUploader = new TelemetryUploader(
                ep,
                new TestTelemetryConfig(cfg).withTimeouts(2_000, 2_000, 250, 20),
                "10.3.1",
                () -> false
        )) {
            handlerRef.set(req -> WireReply.ok("{}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, timeoutUploader.sendConfig(addrInfo, body));
            final int connsAfterTimeoutWarm = collector.connectionsAccepted.get();
            handlerRef.set(req -> {
                timeoutCalls.incrementAndGet();
                return new WireReply(null, true, false, timeoutClosed, () -> awaitLatchQuietly(timeoutRelease));
            });
            try {
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, timeoutUploader.sendConfig(addrInfo, body));
            } finally {
                timeoutRelease.countDown();
            }
            Assert.assertTrue(timeoutClosed.await(5, TimeUnit.SECONDS));
            Assert.assertEquals(1, timeoutCalls.get());
            Assert.assertEquals(connsAfterTimeoutWarm, collector.connectionsAccepted.get());
        }

        // Guard 5: a reused connection dropping while stopCheck fires returns STOPPED without retrying.
        final AtomicBoolean isReuseDropReceived = new AtomicBoolean();
        final AtomicBoolean isReuseStopArmed = new AtomicBoolean();
        final CountDownLatch clientReadyForReuseStop = new CountDownLatch(1);
        final CountDownLatch reuseStopPeerClosed = new CountDownLatch(1);
        final AtomicInteger stopReuseCalls = new AtomicInteger();
        final BooleanSupplier stopOnReuseCheck = () -> {
            if (isReuseDropReceived.get() && !isReuseStopArmed.getAndSet(true)) {
                clientReadyForReuseStop.countDown();
                awaitLatchOrFail(reuseStopPeerClosed, "timed out waiting for reused peer close");
                return false;
            }
            return isReuseStopArmed.get();
        };
        try (TelemetryUploader stopOnReuseUploader = new TelemetryUploader(
                ep,
                new TestTelemetryConfig(cfg).withTimeouts(2_000, 2_000, 2_000, 50),
                "10.3.1",
                stopOnReuseCheck
        )) {
            handlerRef.set(req -> WireReply.ok("{}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, stopOnReuseUploader.sendConfig(addrInfo, body));
            final int connsAfterStopWarm = collector.connectionsAccepted.get();
            handlerRef.set(req -> {
                stopReuseCalls.incrementAndGet();
                return new WireReply(null, true, false, reuseStopPeerClosed, () -> {
                    isReuseDropReceived.set(true);
                    awaitLatchQuietly(clientReadyForReuseStop);
                });
            });
            try {
                Assert.assertEquals(TelemetryUploader.SendResult.STOPPED, stopOnReuseUploader.sendConfig(addrInfo, body));
            } finally {
                clientReadyForReuseStop.countDown();
            }
            Assert.assertTrue(reuseStopPeerClosed.await(5, TimeUnit.SECONDS));
            Assert.assertEquals(1, stopReuseCalls.get());
            Assert.assertEquals(connsAfterStopWarm, collector.connectionsAccepted.get());
        }

        // Guard 6: a reused connection failing after the monotonic request deadline expires does not connect again.
        final int expiredRequestTimeoutMillis = 200;
        final AtomicLong req2ReceivedNanos = new AtomicLong();
        final AtomicBoolean isExpiryDropReleased = new AtomicBoolean();
        final AtomicBoolean isExpiryWaitDone = new AtomicBoolean();
        final CountDownLatch clientReadyForExpiryDrop = new CountDownLatch(1);
        final CountDownLatch expiryPeerClosed = new CountDownLatch(1);
        final AtomicInteger expiryDropCalls = new AtomicInteger();
        final BooleanSupplier expireBeforeRetryCheck = () -> {
            if (req2ReceivedNanos.get() != 0L && !isExpiryDropReleased.getAndSet(true)) {
                clientReadyForExpiryDrop.countDown();
                awaitLatchOrFail(expiryPeerClosed, "timed out waiting for peer close before deadline expiry");
                return false;
            }
            if (isExpiryDropReleased.get() && !isExpiryWaitDone.getAndSet(true)) {
                final long targetNanos = req2ReceivedNanos.get() + TimeUnit.MILLISECONDS.toNanos(expiredRequestTimeoutMillis + 20L);
                final CountDownLatch waitLatch = new CountDownLatch(1);
                long remainingNanos = targetNanos - System.nanoTime();
                while (remainingNanos > 0L) {
                    try {
                        waitLatch.await(remainingNanos, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("interrupted waiting for request deadline expiry", e);
                    }
                    remainingNanos = targetNanos - System.nanoTime();
                }
            }
            return false;
        };
        try (TelemetryUploader expiredRetryUploader = new TelemetryUploader(
                ep,
                new TestTelemetryConfig(cfg).withTimeouts(2_000, 2_000, expiredRequestTimeoutMillis, 20),
                "10.3.1",
                expireBeforeRetryCheck
        )) {
            handlerRef.set(req -> WireReply.ok("{}"));
            Assert.assertEquals(TelemetryUploader.SendResult.OK, expiredRetryUploader.sendConfig(addrInfo, body));
            final int connsAfterExpiryWarm = collector.connectionsAccepted.get();
            handlerRef.set(req -> expiryDropCalls.getAndIncrement() == 0
                    ? new WireReply(null, true, false, expiryPeerClosed, () -> {
                req2ReceivedNanos.set(System.nanoTime());
                awaitLatchQuietly(clientReadyForExpiryDrop);
            })
                    : WireReply.ok("{}"));
            try {
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, expiredRetryUploader.sendConfig(addrInfo, body));
            } finally {
                clientReadyForExpiryDrop.countDown();
            }
            Assert.assertTrue(expiryPeerClosed.await(5, TimeUnit.SECONDS));
            Assert.assertTrue(isExpiryWaitDone.get());
            Assert.assertEquals(1, expiryDropCalls.get());
            Assert.assertEquals(connsAfterExpiryWarm, collector.connectionsAccepted.get());
        }

        // Connect failure on a closed port reaches catch (HttpClientException) with !isStopped and headers == null.
        final int closedPort;
        try (ServerSocket closedServer = new ServerSocket()) {
            closedServer.setReuseAddress(true);
            closedServer.bind(new InetSocketAddress("127.0.0.1", 0));
            closedPort = closedServer.getLocalPort();
        }
        final TelemetryEndpoint closedEp = TelemetryEndpoint.parse("http://127.0.0.1:" + closedPort + "/v1");
        final long closedAddr = Net.getAddrInfo(closedEp.getHost(), closedEp.getPort());
        Assert.assertNotEquals(-1L, closedAddr);
        try (TelemetryUploader closedUploader = new TelemetryUploader(closedEp, cfg, "10.3.1", () -> false)) {
            Assert.assertEquals(TelemetryUploader.SendResult.FAILED, closedUploader.sendConfig(closedAddr, body));
            Assert.assertEquals(-1L, closedUploader.getLastRetryAfterMillis());
            Assert.assertEquals(0, closedUploader.getReplyBody().size());
        } finally {
            Net.freeAddrInfo(closedAddr);
        }
    }

    private static void assertWorkerSpawns(ServerMain serverMain, boolean isExpected, boolean isUnboundedClose) throws Exception {
        try (serverMain) {
            serverMain.start();
            if (isExpected) {
                Assert.assertNotNull(findThread(WORKER_THREAD));
            } else {
                Assert.assertNull(findThread(WORKER_THREAD));
            }
            Assert.assertNull(findThread(DNS_THREAD));
            if (isUnboundedClose) {
                serverMain.close();
                Assert.assertTrue(serverMain.isCloseComplete());
            } else {
                Assert.assertTrue(serverMain.closeBy(System.nanoTime() + TimeUnit.SECONDS.toNanos(10)));
            }
        }
        if (isExpected) {
            TestUtils.assertEventually(() -> Assert.assertNull(findThread(WORKER_THREAD)));
        }
    }

    private static void awaitLatchOrFail(CountDownLatch latch, String timeoutMessage) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError(timeoutMessage);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(timeoutMessage, e);
        }
    }

    private static void awaitLatchQuietly(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Thread findThread(String name) {
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (name.equals(t.getName()) && t.isAlive()) {
                return t;
            }
        }
        return null;
    }

    private static final class ReleaseTypeBootstrapConfiguration extends PropBootstrapConfiguration {
        private final String releaseType;

        ReleaseTypeBootstrapConfiguration(String releaseType) {
            this.releaseType = releaseType;
        }

        @Override
        public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
            return new DynamicPropServerConfiguration(
                    bootstrap.getRootDirectory(),
                    bootstrap.loadProperties(),
                    getEnv(),
                    bootstrap.getLog(),
                    bootstrap.getBuildInformation(),
                    FilesFacadeImpl.INSTANCE,
                    bootstrap.getMicrosecondClock(),
                    FactoryProviderFactoryImpl.INSTANCE
            ) {
                @Override
                public String getReleaseType() {
                    return releaseType;
                }
            };
        }
    }

    private static final class TestSendJob extends TelemetrySendJob {
        static final long PENDING = DNS_PENDING;
        static final long UNRESOLVED = DNS_UNRESOLVED;

        private final AtomicLong forcedResolveResult;
        private final AtomicReference<AssertionError> injectedAssertion;
        private final AtomicReference<RuntimeException> injectedRuntime;
        private final AtomicInteger resolveCalls;

        TestSendJob(
                @NotNull CairoEngine engine,
                @NotNull TelemetryEndpoint endpoint,
                @NotNull TelemetryConfiguration configuration,
                AtomicInteger resolveCalls,
                AtomicLong forcedResolveResult,
                AtomicReference<RuntimeException> injectedRuntime,
                AtomicReference<AssertionError> injectedAssertion
        ) {
            super(engine, endpoint, ServerConfiguration.OSS, configuration);
            this.resolveCalls = resolveCalls;
            this.forcedResolveResult = forcedResolveResult;
            this.injectedRuntime = injectedRuntime;
            this.injectedAssertion = injectedAssertion;
        }

        long resolve(long timeoutNanos, @NotNull WorkerContext workerContext) {
            return super.resolveHost(timeoutNanos, workerContext);
        }

        @Override
        protected long resolveHost(long timeoutNanos, @NotNull WorkerContext workerContext) {
            resolveCalls.incrementAndGet();
            final long forced = forcedResolveResult.get();
            if (forced != 0L) {
                return forced;
            }
            return super.resolveHost(timeoutNanos, workerContext);
        }

        @Override
        protected void runCycle(
                long nowNanos,
                long nowMicros,
                long deliveryAtCycleStart,
                @NotNull WorkerContext workerContext
        ) {
            final AssertionError ae = injectedAssertion.getAndSet(null);
            if (ae != null) {
                throw ae;
            }
            final RuntimeException re = injectedRuntime.getAndSet(null);
            if (re != null) {
                throw re;
            }
            super.runCycle(nowNanos, nowMicros, deliveryAtCycleStart, workerContext);
        }
    }

    private static final class TestTelemetryConfig extends TelemetryConfigurationWrapper {
        private int connectTimeoutMillis;
        private long firstDelayMaxMicros;
        private long firstDelayMinMicros;
        private long initialBackoffMicros;
        private long intervalJitterMicros;
        private long intervalMicros;
        private boolean isEnabled;
        private long maxBackoffMicros;
        private int maxRequestBodyBytes;
        private int maxResponseBodyBytes;
        private long queryTimeoutMillis;
        private int requestTimeoutMillis;
        private int stopCheckIntervalMillis;
        private int tlsTimeoutMillis;

        TestTelemetryConfig(TelemetryConfiguration delegate) {
            super(delegate);
            this.isEnabled = delegate.getEnabled();
            this.firstDelayMinMicros = delegate.getSendFirstDelayMinMicros();
            this.firstDelayMaxMicros = delegate.getSendFirstDelayMaxMicros();
            this.intervalMicros = delegate.getSendIntervalMicros();
            this.intervalJitterMicros = delegate.getSendIntervalJitterMicros();
            this.initialBackoffMicros = delegate.getSendInitialBackoffMicros();
            this.maxBackoffMicros = delegate.getSendMaxBackoffMicros();
            this.maxRequestBodyBytes = delegate.getSendMaxRequestBodyBytes();
            this.maxResponseBodyBytes = delegate.getSendMaxResponseBodyBytes();
            this.queryTimeoutMillis = delegate.getSendQueryTimeoutMillis();
            this.connectTimeoutMillis = delegate.getSendConnectTimeoutMillis();
            this.tlsTimeoutMillis = delegate.getSendTlsTimeoutMillis();
            this.requestTimeoutMillis = delegate.getSendRequestTimeoutMillis();
            this.stopCheckIntervalMillis = delegate.getSendStopCheckIntervalMillis();
        }

        @Override
        public boolean getEnabled() {
            return isEnabled;
        }

        @Override
        public int getSendConnectTimeoutMillis() {
            return connectTimeoutMillis;
        }

        @Override
        public long getSendFirstDelayMaxMicros() {
            return firstDelayMaxMicros;
        }

        @Override
        public long getSendFirstDelayMinMicros() {
            return firstDelayMinMicros;
        }

        @Override
        public long getSendInitialBackoffMicros() {
            return initialBackoffMicros;
        }

        @Override
        public long getSendIntervalJitterMicros() {
            return intervalJitterMicros;
        }

        @Override
        public long getSendIntervalMicros() {
            return intervalMicros;
        }

        @Override
        public long getSendMaxBackoffMicros() {
            return maxBackoffMicros;
        }

        @Override
        public int getSendMaxRequestBodyBytes() {
            return maxRequestBodyBytes;
        }

        @Override
        public int getSendMaxResponseBodyBytes() {
            return maxResponseBodyBytes;
        }

        @Override
        public long getSendQueryTimeoutMillis() {
            return queryTimeoutMillis;
        }

        @Override
        public int getSendRequestTimeoutMillis() {
            return requestTimeoutMillis;
        }

        @Override
        public int getSendStopCheckIntervalMillis() {
            return stopCheckIntervalMillis;
        }

        @Override
        public int getSendTlsTimeoutMillis() {
            return tlsTimeoutMillis;
        }

        TestTelemetryConfig withBackoff(long initialMicros, long maxMicros) {
            this.initialBackoffMicros = initialMicros;
            this.maxBackoffMicros = maxMicros;
            return this;
        }

        TestTelemetryConfig withBodyLimits(int maxReqBytes, int maxRespBytes) {
            this.maxRequestBodyBytes = maxReqBytes;
            this.maxResponseBodyBytes = maxRespBytes;
            return this;
        }

        TestTelemetryConfig withEnabled(boolean isEnabled) {
            this.isEnabled = isEnabled;
            return this;
        }

        TestTelemetryConfig withFirstDelay(long minMicros, long maxMicros) {
            this.firstDelayMinMicros = minMicros;
            this.firstDelayMaxMicros = maxMicros;
            return this;
        }

        TestTelemetryConfig withInterval(long intervalMicros, long jitterMicros) {
            this.intervalMicros = intervalMicros;
            this.intervalJitterMicros = jitterMicros;
            return this;
        }

        TestTelemetryConfig withMaxRequestBodyBytes(int bytes) {
            this.maxRequestBodyBytes = bytes;
            return this;
        }

        TestTelemetryConfig withQueryTimeout(long millis) {
            this.queryTimeoutMillis = millis;
            return this;
        }

        TestTelemetryConfig withTimeouts(int connectMs, int tlsMs, int requestMs, int stopCheckMs) {
            this.connectTimeoutMillis = connectMs;
            this.tlsTimeoutMillis = tlsMs;
            this.requestTimeoutMillis = requestMs;
            this.stopCheckIntervalMillis = stopCheckMs;
            return this;
        }
    }

    private static final class WireCollector implements Closeable {
        final AtomicInteger connectionsAccepted = new AtomicInteger();
        final List<WireRequest> requests = new CopyOnWriteArrayList<>();
        final AtomicInteger reusedClosedConnections = new AtomicInteger();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final Function<WireRequest, WireReply> handler;
        private final ServerSocket server;
        private final Thread thread;
        private volatile Socket activeSocket;

        WireCollector(SSLContext sslContext, Function<WireRequest, WireReply> handler) throws IOException {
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

        void assertNoError() {
            final Throwable th = error.get();
            if (th != null) {
                throw new AssertionError("wire collector failed", th);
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
            Assert.assertFalse(thread.isAlive());
        }

        int port() {
            return server.getLocalPort();
        }

        void resetActiveSocketOnClose() {
            final Socket s = activeSocket;
            Assert.assertNotNull("expected active socket for RST", s);
            try {
                s.setSoLinger(true, 0);
            } catch (IOException e) {
                error.compareAndSet(null, e);
            }
        }

        private static WireRequest readRequest(InputStream in) throws IOException {
            final StringBuilder head = new StringBuilder();
            while (head.length() < 4 || head.lastIndexOf("\r\n\r\n") != head.length() - 4) {
                final int b = in.read();
                if (b == -1) {
                    return null;
                }
                head.append((char) b);
            }
            final String headStr = head.toString();
            final int firstLineEnd = headStr.indexOf("\r\n");
            final String requestLine = headStr.substring(0, firstLineEnd);
            final int pathLo = requestLine.indexOf(' ') + 1;
            final int pathHi = requestLine.indexOf(' ', pathLo);
            final String path = requestLine.substring(pathLo, pathHi);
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
                    return null;
                }
                offset += n;
            }
            return new WireRequest(path, headStr.toLowerCase(), new String(bodyBytes, StandardCharsets.UTF_8));
        }

        private void serve() {
            while (!server.isClosed()) {
                final Socket socket;
                try {
                    socket = server.accept();
                } catch (IOException closed) {
                    return;
                }
                connectionsAccepted.incrementAndGet();
                activeSocket = socket;
                CountDownLatch afterClose = null;
                try (socket) {
                    final InputStream in = new BufferedInputStream(socket.getInputStream());
                    final OutputStream out = socket.getOutputStream();
                    WireRequest req;
                    while ((req = readRequest(in)) != null) {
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
                }
            }
        }
    }

    private record WireReply(
            String rawResponse,
            boolean isServerClosing,
            boolean isClientCloseExpected,
            CountDownLatch afterClose,
            Runnable beforeWrite,
            Runnable afterWrite
    ) {
        WireReply(
                String rawResponse,
                boolean isServerClosing,
                boolean isClientCloseExpected,
                CountDownLatch afterClose,
                Runnable beforeWrite
        ) {
            this(rawResponse, isServerClosing, isClientCloseExpected, afterClose, beforeWrite, null);
        }

        static WireReply ok(String body) {
            return status(200, "", body);
        }

        static WireReply raw(String rawResponse, boolean isServerClosing, boolean isClientCloseExpected) {
            return new WireReply(rawResponse, isServerClosing, isClientCloseExpected, null, null, null);
        }

        static WireReply status(int code, String extraHeaders, String body) {
            final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            final String response = "HTTP/1.1 " + code + " Status\r\n"
                    + extraHeaders
                    + "Content-Type: application/json\r\nContent-Length: " + bytes.length + "\r\n\r\n" + body;
            return new WireReply(response, false, false, null, null, null);
        }
    }

    private record WireRequest(String path, String headersLower, String body) {
    }
}
