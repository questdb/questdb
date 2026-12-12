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

import io.questdb.BuildInformation;
import io.questdb.BuildInformationHolder;
import io.questdb.ConsoleActivity;
import io.questdb.DefaultFactoryProvider;
import io.questdb.DefaultTelemetryConfiguration;
import io.questdb.Metrics;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.Telemetry;
import io.questdb.TelemetryConfigLogger;
import io.questdb.TelemetryConfiguration;
import io.questdb.TelemetryConfigurationWrapper;
import io.questdb.TelemetryEndpoint;
import io.questdb.TelemetryEvent;
import io.questdb.TelemetryJob;
import io.questdb.TelemetryOrigin;
import io.questdb.TelemetrySendPoolConfiguration;
import io.questdb.WorkerPoolManager;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.http.HttpAuthenticator;
import io.questdb.cutlass.http.HttpAuthenticatorFactory;
import io.questdb.cutlass.http.HttpHeaderParser;
import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.processors.JsonQueryProcessor;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjectPool;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.AbstractTelemetryTask;
import io.questdb.tasks.TelemetryTask;
import io.questdb.tasks.TelemetryWalTask;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestMicroClock;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.TelemetryEvent.SYSTEM_DB_SIZE_CLASS_BASE;
import static io.questdb.TelemetryEvent.SYSTEM_DB_SIZE_CLASS_UNKNOWN;
import static io.questdb.test.TelemetryTest.DBSizeTestType.*;

public class TelemetryTest extends AbstractCairoTest {
    private static final FilesFacade FF = TestFilesFacadeImpl.INSTANCE;
    private static final String TELEMETRY = TelemetryTask.TABLE_NAME;

    @Test
    public void testConsoleActivityBoundariesAndClockSkew() throws Exception {
        final long t = 1_000_000_000L;
        final long window = 75 * Micros.MINUTE_MICROS;
        final AtomicLong clockMicros = new AtomicLong(t);
        final ConsoleActivity activity = new ConsoleActivity(clockMicros::get);

        Assert.assertEquals(Long.MIN_VALUE, activity.getLastDeliveryMicros());
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), Long.MIN_VALUE, window));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), 0, window));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), Long.MAX_VALUE, window));

        activity.recordDelivery();
        Assert.assertEquals(t, activity.getLastDeliveryMicros());
        // {now, expected}: the console stays active up to and including 75 minutes either side of the delivery
        final long[][] cases = {
                {t, 1},
                {t + window - 1, 1},
                {t + window, 1},
                {t + window + 1, 0},
                {t - 1, 1},
                {t - window, 1},
                {t - window - 1, 0},
        };
        for (long[] c : cases) {
            Assert.assertEquals("now=" + c[0], c[1] == 1, ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), c[0], window));
        }
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), t, -1));
        Assert.assertTrue(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), t, 0));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), t + 1, 0));

        Assert.assertFalse(ConsoleActivity.isWithinWindow(Long.MIN_VALUE, Long.MIN_VALUE, Long.MAX_VALUE));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(t, t, -1));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(t, t, Long.MIN_VALUE));
        // differences beyond Long.MAX_VALUE overflow and must not count as within the window
        Assert.assertFalse(ConsoleActivity.isWithinWindow(-10, Long.MAX_VALUE, window));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(Long.MAX_VALUE, Long.MIN_VALUE + 1, window));
        Assert.assertFalse(ConsoleActivity.isWithinWindow(-10, Long.MAX_VALUE, Long.MAX_VALUE));
        Assert.assertTrue(ConsoleActivity.isWithinWindow(0, Long.MAX_VALUE, Long.MAX_VALUE));
        Assert.assertTrue(ConsoleActivity.isWithinWindow(Long.MAX_VALUE, 0, Long.MAX_VALUE));

        clockMicros.set(-10L);
        activity.recordDelivery();
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), Long.MAX_VALUE, window));
        clockMicros.set(Long.MAX_VALUE);
        activity.recordDelivery();
        Assert.assertFalse(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), Long.MIN_VALUE + 1, window));

        // a delivery recorded on another thread is visible to the reader once the writer has finished
        final long t2 = 2_000_000_000L;
        final SOCountDownLatch startLatch = new SOCountDownLatch(1);
        final SOCountDownLatch doneLatch = new SOCountDownLatch(1);
        final Thread writer = new Thread(() -> {
            startLatch.await();
            clockMicros.set(t2);
            activity.recordDelivery();
            doneLatch.countDown();
        });
        writer.start();
        startLatch.countDown();
        doneLatch.await();
        writer.join();
        Assert.assertEquals(t2, activity.getLastDeliveryMicros());
        Assert.assertTrue(ConsoleActivity.isWithinWindow(activity.getLastDeliveryMicros(), t2 + window, window));
    }

    @Test
    public void testExecConsoleDeliveryMarkerZeroAllocation() throws Exception {
        Assert.assertTrue(HttpKeywords.isDelivered(new Utf8String("delivered")));
        Assert.assertTrue(HttpKeywords.isDelivered(new Utf8String("DeLiVeReD")));
        Assert.assertFalse(HttpKeywords.isDelivered(null));
        Assert.assertFalse(HttpKeywords.isDelivered(new Utf8String("")));
        Assert.assertFalse(HttpKeywords.isDelivered(new Utf8String("delivere")));
        Assert.assertFalse(HttpKeywords.isDelivered(new Utf8String("delivered!")));
        Assert.assertFalse(HttpKeywords.isDelivered(new Utf8String("delivere\u00E4")));
        // a mismatch at every position of a 9-byte token
        for (int i = 0; i < 9; i++) {
            final String token = "delivered".substring(0, i) + 'x' + "delivered".substring(i + 1);
            Assert.assertFalse(token, HttpKeywords.isDelivered(new Utf8String(token)));
        }

        assertMemoryLeak(() -> {
            final String matching = "GET /exec?query=select+1&src=con&telemetry=delivered HTTP/1.1\r\n\r\n";
            final String nonMatching = "GET /exec?query=select+1&src=con HTTP/1.1\r\n\r\n";
            final ObjectPool<DirectUtf8String> csPool = new ObjectPool<>(DirectUtf8String.FACTORY, 16);
            final ObjectPool<DirectUtf8String> csPool2 = new ObjectPool<>(DirectUtf8String.FACTORY, 16);
            final long matchingPtr = TestUtils.toMemory(matching);
            final long nonMatchingPtr = TestUtils.toMemory(nonMatching);
            try (
                    HttpHeaderParser matchingHeader = new HttpHeaderParser(1024, csPool);
                    HttpHeaderParser nonMatchingHeader = new HttpHeaderParser(1024, csPool2)
            ) {
                matchingHeader.parse(matchingPtr, matchingPtr + matching.length(), true, false);
                nonMatchingHeader.parse(nonMatchingPtr, nonMatchingPtr + nonMatching.length(), true, false);
                final AtomicLong clockMicros = new AtomicLong(0);
                final ConsoleActivity consoleActivity = new ConsoleActivity(clockMicros::get);
                for (int i = 0; i < 1_000; i++) {
                    JsonQueryProcessor.recordConsoleDelivery(matchingHeader, consoleActivity);
                    JsonQueryProcessor.recordConsoleDelivery(nonMatchingHeader, consoleActivity);
                }
                Assert.assertEquals(0, consoleActivity.getLastDeliveryMicros());

                clockMicros.set(42);
                JsonQueryProcessor.recordConsoleDelivery(nonMatchingHeader, consoleActivity);
                Assert.assertEquals(0, consoleActivity.getLastDeliveryMicros());

                try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                    final com.sun.management.ThreadMXBean bean = scope.getBean();
                    // past the JIT tier changes, which can allocate on this thread once while they happen
                    for (int i = 0; i < 10_000; i++) {
                        JsonQueryProcessor.recordConsoleDelivery(matchingHeader, consoleActivity);
                        JsonQueryProcessor.recordConsoleDelivery(nonMatchingHeader, consoleActivity);
                    }
                    // the steady state must allocate nothing; the minimum discards a stray tier change
                    long minAllocatedBytes = Long.MAX_VALUE;
                    for (int round = 0; round < 5; round++) {
                        final long allocatedBefore = bean.getCurrentThreadAllocatedBytes();
                        for (int i = 0; i < 1_000; i++) {
                            JsonQueryProcessor.recordConsoleDelivery(matchingHeader, consoleActivity);
                            JsonQueryProcessor.recordConsoleDelivery(nonMatchingHeader, consoleActivity);
                        }
                        minAllocatedBytes = Math.min(minAllocatedBytes, bean.getCurrentThreadAllocatedBytes() - allocatedBefore);
                    }
                    Assert.assertEquals(0, minAllocatedBytes);
                }
                Assert.assertEquals(42, consoleActivity.getLastDeliveryMicros());
            } finally {
                Unsafe.free(matchingPtr, matching.length(), MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(nonMatchingPtr, nonMatching.length(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testExecConsoleDeliveryReport() throws Exception {
        final String selectOneBody = """
                {"query":"select 1","columns":[{"name":"1","type":"INT"}],"timestamp":-1,"dataset":[[1]],"count":1}""";
        // 2026-01-01T00:00:00Z; request i (1-based) runs with the clock at t0 + i seconds
        final long t0 = 1_767_225_600_000_000L;
        final long s = 1_000_000L;
        record ExecCase(String url, String status, String body, long expectedLastDeliveryMicros) {
        }
        final ExecCase[] cases = {
                new ExecCase("/exec?query=select+1&src=con&telemetry=delivered", "200", selectOneBody, t0 + s),
                new ExecCase("/exec?query=select+1&src=CON&telemetry=DELIVERED", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&src=con", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&telemetry=delivered", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&src=api&telemetry=delivered", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&src=con&telemetry=pending", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&src=con&telemetry=delivered2", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&src=con&telemetry=", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?src=con&telemetry=&query=select+1", "200", selectOneBody, t0 + 2 * s),
                // the last value of a repeated parameter wins
                new ExecCase("/exec?query=select+1&src=con&telemetry=delivered&telemetry=other", "200", selectOneBody, t0 + 2 * s),
                new ExecCase("/exec?query=select+1&src=con&telemetry=other&telemetry=delivered", "200", selectOneBody, t0 + 11 * s),
                new ExecCase(
                        "/exec?src=con&telemetry=delivered",
                        "200",
                        """
                                {"error":"empty query","query":"","position":"0"}""",
                        t0 + 12 * s
                ),
                new ExecCase(
                        "/exec?query=select+from&src=con&telemetry=delivered",
                        "400",
                        """
                                {"query":"select from","error":"column expression expected","position":7}""",
                        t0 + 13 * s
                ),
                new ExecCase(
                        "/exec?query=select+*+from+no_such_table&src=con&telemetry=delivered",
                        "400",
                        """
                                {"query":"select * from no_such_table","error":"table does not exist [table=no_such_table]","position":14}""",
                        t0 + 14 * s
                ),
        };

        final AtomicLong clockMicros = new AtomicLong(t0);
        getSimpleTester()
                .withMicrosecondClock(clockMicros::get)
                .run((engine, _) -> {
                    final ConsoleActivity consoleActivity = engine.getConsoleActivity();
                    Assert.assertEquals(Long.MIN_VALUE, consoleActivity.getLastDeliveryMicros());
                    final Utf8StringSink body = new Utf8StringSink();
                    try (HttpClient client = HttpClientFactory.newPlainTextInstance()) {
                        for (int i = 0; i < cases.length; i++) {
                            final ExecCase c = cases[i];
                            clockMicros.set(t0 + (i + 1) * s);
                            Assert.assertEquals(c.url(), c.status(), sendExec(client, c.url(), body));
                            Assert.assertEquals(c.url(), c.body(), Utf8s.toString(body));
                            Assert.assertEquals(c.url(), c.expectedLastDeliveryMicros(), consoleActivity.getLastDeliveryMicros());
                        }
                    }
                });

        // a request that fails authentication never reaches the processor and records nothing
        final HttpAuthenticatorFactory denyAll = () -> new HttpAuthenticator() {
            @Override
            public boolean authenticate(HttpRequestHeader headers) {
                return false;
            }

            @Override
            public CharSequence getPrincipal() {
                return null;
            }
        };
        getSimpleTester()
                .withMicrosecondClock(clockMicros::get)
                .withFactoryProvider(new DefaultFactoryProvider() {
                    @Override
                    public @NotNull HttpAuthenticatorFactory getHttpAuthenticatorFactory() {
                        return denyAll;
                    }
                })
                .run((engine, _) -> {
                    final Utf8StringSink body = new Utf8StringSink();
                    try (HttpClient client = HttpClientFactory.newPlainTextInstance()) {
                        final String url = "/exec?query=select+1&src=con&telemetry=delivered";
                        Assert.assertEquals("401", sendExec(client, url, body));
                        Assert.assertEquals("Unauthorized\r\n", Utf8s.toString(body));
                        Assert.assertEquals(Long.MIN_VALUE, engine.getConsoleActivity().getLastDeliveryMicros());
                    }
                });
    }

    @Test
    public void testPropServerConfigurationAndWrapperTelemetrySend() throws Exception {
        final String endpointEnv = PropertyKey.TELEMETRY_SEND_ENDPOINT.getEnvVarName();
        Assert.assertEquals("QDB_TELEMETRY_SEND_ENDPOINT", endpointEnv);
        Assert.assertTrue(PropertyKey.TELEMETRY_SEND_ENDPOINT.isDebug());
        Assert.assertFalse(PropertyKey.TELEMETRY_SEND_ENDPOINT.isSensitive());

        // {swVersion, server.conf value or null, env value or null, expected endpoint or null}
        final String[][] cases = {
                {"9.3.1", null, null, "https://fara.questdb.io:443"},
                {null, null, null, null},
                {"[DEVELOPMENT]", null, null, null},
                {"unknown", null, null, null},
                {"10.3.1-SNAPSHOT", null, null, null},
                {"10.3.1-snapshot", null, null, null},
                {"", null, null, null},
                {"   ", null, null, null},
                {"9.3.1", "", null, null},
                {"9.3.1", "   ", null, null},
                {"9.3.1", "https://a.example", "", null},
                {"9.3.1", "https://a.example", "   ", null},
                {"9.3.1", "https://a.example", null, "https://a.example:443"},
                {"10.3.1-SNAPSHOT", "http://127.0.0.1:9001/a/", null, "http://127.0.0.1:9001/a"},
                {"[DEVELOPMENT]", "http://127.0.0.1:9001/a/", null, "http://127.0.0.1:9001/a"},
                {"[DEVELOPMENT]", "http://127.0.0.1:9001", "https://alurin.questdb.io/dev/", "https://alurin.questdb.io:443/dev"},
        };
        for (String[] c : cases) {
            final String what = "swVersion=" + c[0] + ", conf=" + c[1] + ", env=" + c[2];
            final PropServerConfiguration configuration = newPropServerConfiguration(c[0], c[1], c[2]);
            final TelemetryEndpoint endpoint = configuration.getCairoConfiguration().getTelemetryConfiguration().getSendEndpoint();
            Assert.assertEquals(what, c[3], endpoint != null ? endpoint.toString() : null);
            // a debug key never shows in SHOW PARAMETERS
            Assert.assertNull(what, configuration.getCairoConfiguration().getAllPairs().get(PropertyKey.TELEMETRY_SEND_ENDPOINT));
            Assert.assertNotNull(what, configuration.getCairoConfiguration().getAllPairs().get(PropertyKey.TELEMETRY_ENABLED));
        }

        // {swVersion, server.conf value or null, env value or null}
        final String[][] invalidCases = {
                {"9.3.1", "ftp://bad", null},
                {"[DEVELOPMENT]", "not-a-url", null},
                {"[DEVELOPMENT]", null, "http://host:0"},
        };
        for (String[] c : invalidCases) {
            try {
                newPropServerConfiguration(c[0], c[1], c[2]);
                Assert.fail("conf=" + c[1] + ", env=" + c[2]);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "invalid telemetry.send.endpoint: ");
            }
        }

        final TelemetryEndpoint endpoint = TelemetryEndpoint.parse("http://127.0.0.1:1234/p");
        final TelemetryConfiguration delegate = new DefaultTelemetryConfiguration() {
            @Override
            public int getSendConnectTimeoutMillis() {
                return 1;
            }

            @Override
            public long getSendConsoleWindowMicros() {
                return 2;
            }

            @Override
            public TelemetryEndpoint getSendEndpoint() {
                return endpoint;
            }

            @Override
            public long getSendFirstDelayMaxMicros() {
                return 3;
            }

            @Override
            public long getSendFirstDelayMinMicros() {
                return 4;
            }

            @Override
            public long getSendHeartbeatIntervalMicros() {
                return 5;
            }

            @Override
            public long getSendInitialBackoffMicros() {
                return 6;
            }

            @Override
            public long getSendIntervalJitterMicros() {
                return 7;
            }

            @Override
            public long getSendIntervalMicros() {
                return 8;
            }

            @Override
            public long getSendMaxBackoffMicros() {
                return 9;
            }

            @Override
            public int getSendMaxRequestBodyBytes() {
                return 10;
            }

            @Override
            public int getSendMaxResponseBodyBytes() {
                return 11;
            }

            @Override
            public long getSendQueryTimeoutMillis() {
                return 12;
            }

            @Override
            public int getSendRequestTimeoutMillis() {
                return 13;
            }

            @Override
            public int getSendStopCheckIntervalMillis() {
                return 14;
            }

            @Override
            public int getSendTlsTimeoutMillis() {
                return 15;
            }
        };
        final TelemetryConfiguration wrapper = new TelemetryConfigurationWrapper(delegate);
        Assert.assertEquals(1, wrapper.getSendConnectTimeoutMillis());
        Assert.assertEquals(2, wrapper.getSendConsoleWindowMicros());
        Assert.assertSame(endpoint, wrapper.getSendEndpoint());
        Assert.assertEquals(3, wrapper.getSendFirstDelayMaxMicros());
        Assert.assertEquals(4, wrapper.getSendFirstDelayMinMicros());
        Assert.assertEquals(5, wrapper.getSendHeartbeatIntervalMicros());
        Assert.assertEquals(6, wrapper.getSendInitialBackoffMicros());
        Assert.assertEquals(7, wrapper.getSendIntervalJitterMicros());
        Assert.assertEquals(8, wrapper.getSendIntervalMicros());
        Assert.assertEquals(9, wrapper.getSendMaxBackoffMicros());
        Assert.assertEquals(10, wrapper.getSendMaxRequestBodyBytes());
        Assert.assertEquals(11, wrapper.getSendMaxResponseBodyBytes());
        Assert.assertEquals(12, wrapper.getSendQueryTimeoutMillis());
        Assert.assertEquals(13, wrapper.getSendRequestTimeoutMillis());
        Assert.assertEquals(14, wrapper.getSendStopCheckIntervalMillis());
        Assert.assertEquals(15, wrapper.getSendTlsTimeoutMillis());

        // the defaults the spec sets
        final TelemetryConfiguration defaults = new DefaultTelemetryConfiguration();
        Assert.assertEquals("https://fara.questdb.io", TelemetryConfiguration.DEFAULT_SEND_ENDPOINT);
        Assert.assertNull(defaults.getSendEndpoint());
        Assert.assertEquals(10_000, defaults.getSendConnectTimeoutMillis());
        Assert.assertEquals(75 * 60_000_000L, defaults.getSendConsoleWindowMicros());
        Assert.assertEquals(5 * 60_000_000L, defaults.getSendFirstDelayMaxMicros());
        Assert.assertEquals(2 * 60_000_000L, defaults.getSendFirstDelayMinMicros());
        Assert.assertEquals(24 * 3_600_000_000L, defaults.getSendHeartbeatIntervalMicros());
        Assert.assertEquals(60 * 60_000_000L, defaults.getSendInitialBackoffMicros());
        Assert.assertEquals(5 * 60_000_000L, defaults.getSendIntervalJitterMicros());
        Assert.assertEquals(60 * 60_000_000L, defaults.getSendIntervalMicros());
        Assert.assertEquals(24 * 3_600_000_000L, defaults.getSendMaxBackoffMicros());
        Assert.assertEquals(1_048_576, defaults.getSendMaxRequestBodyBytes());
        Assert.assertEquals(65_536, defaults.getSendMaxResponseBodyBytes());
        Assert.assertEquals(10_000L, defaults.getSendQueryTimeoutMillis());
        Assert.assertEquals(10_000, defaults.getSendRequestTimeoutMillis());
        Assert.assertEquals(200, defaults.getSendStopCheckIntervalMillis());
        Assert.assertEquals(10_000, defaults.getSendTlsTimeoutMillis());

        final TelemetrySendPoolConfiguration poolConfiguration = new TelemetrySendPoolConfiguration(Metrics.DISABLED);
        Assert.assertSame(Metrics.DISABLED, poolConfiguration.getMetrics());
        Assert.assertEquals("telemetry-send", poolConfiguration.getPoolName());
        Assert.assertEquals(1, poolConfiguration.getWorkerCount());
        Assert.assertTrue(poolConfiguration.isDaemonPool());
        Assert.assertEquals(Thread.MIN_PRIORITY, poolConfiguration.workerPoolPriority());
        Assert.assertEquals(1, poolConfiguration.getSleepThreshold());
        Assert.assertEquals(50, poolConfiguration.getSleepTimeout());
        Assert.assertEquals(WorkerPoolMode.LEGACY, poolConfiguration.getWorkerPoolMode());
        Assert.assertNull(poolConfiguration.getWorkerAffinity());
    }

    @Test
    public void testTelemetryConfigUpgrade() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME + " (id long256, enabled boolean)");
            execute("INSERT INTO " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME + " values(CAST('0x01' AS LONG256), true)");

            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                String expected = """
                        column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                        id\tLONG256\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                        enabled\tBOOLEAN\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                        version\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        os\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        package\tSYMBOL\tfalse\t256\ttrue\t128\t1\tfalse\tfalse\t\t
                        instance_name\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        instance_type\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        instance_desc\tSYMBOL\tfalse\t256\ttrue\t128\t2\tfalse\tfalse\t\t
                        """;
                assertQuery("SHOW COLUMNS FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(expected);
                expected = """
                        id\tversion
                        0x01\t
                        0x01\t[DEVELOPMENT]
                        """;
                assertQuery("SELECT id, version FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                        .expectSize()
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testTelemetryCreatesTablesWhenEnabled() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                try (
                        TelemetryJob ignore = new TelemetryJob(engine);
                        Path path = new Path()
                ) {
                    TableToken telemetry = engine.verifyTableName(TELEMETRY);
                    TableToken telemetry_config = engine.verifyTableName(TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME);
                    Assert.assertEquals(TableUtils.TABLE_EXISTS, TableUtils.exists(FF, path, root, telemetry.getDirName()));
                    Assert.assertEquals(TableUtils.TABLE_EXISTS, TableUtils.exists(FF, path, root, telemetry_config.getDirName()));
                }
            }
        });
    }

    @Test
    public void testTelemetryDBSize() throws Exception {
        testTelemetryDBSize(SUCCESS);
    }

    @Test
    public void testTelemetryDBSizeError() throws Exception {
        testTelemetryDBSize(ERROR);
    }

    @Test
    public void testTelemetryDBSizeTimeout() throws Exception {
        testTelemetryDBSize(TIMEOUT);
    }

    @Test
    public void testTelemetryDeduplication() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Telemetry<TelemetryTask> telemetry = engine.getTelemetry();

                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.QUERY_RESULT_EXPORT_CSV);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP_QUERY_VALIDATE, CompiledQuery.SELECT);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP_QUERY_VALIDATE, CompiledQuery.SELECT);
                telemetryJob.runSerially();
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.QUERY_RESULT_EXPORT_CSV);
                telemetryJob.runSerially();
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP_QUERY_VALIDATE, CompiledQuery.INSERT);
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.QUERY_RESULT_EXPORT_CSV);
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();
                final String expectedEvent = """
                        100	1
                        112	2
                        110	2
                        1	7
                        2	7
                        101	1
                        """;
                assertEventAndOrigin(expectedEvent);
            }
        });
    }

    @Test
    public void testTelemetryDeduplication1() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull MicrosecondClock getMicrosecondClock() {
                    return TestUtils.unchecked(() -> new TestMicroClock(MicrosFormatUtils.parseTimestamp("2026-01-08T10:00:00.000Z"), 1));
                }

                @Override
                public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
                    return new DefaultTelemetryConfiguration() {
                        @Override
                        public long getThrottleIntervalMicros() {
                            return 1500;
                        }
                    };
                }
            })) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Telemetry<TelemetryTask> telemetry = engine.getTelemetry();

                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT); // skip
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, TelemetryEvent.HTTP_TEXT_IMPORT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.SELECT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.INSERT); // record
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.INSERT); // skip
                TelemetryTask.store(telemetry, TelemetryOrigin.HTTP, CompiledQuery.SELECT); // skip
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();
                final String expectedEvent = """
                        100	1
                        112	2
                        112	2
                        1	2
                        2	2
                        1	2
                        101	1
                        """;
                assertEventAndOrigin(expectedEvent);
            }
        });
    }

    @Test
    public void testTelemetryDoesntCreateTableWhenDisabled() throws Exception {
        final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
                return new DefaultTelemetryConfiguration() {
                    @Override
                    public boolean getEnabled() {
                        return false;
                    }
                };
            }
        };

        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    TelemetryJob ignored = new TelemetryJob(engine)
            ) {
                assertQuery("drop table telemetry")
                        .noLeakCheck()
                        .fails(11, "table does not exist [table=" + TELEMETRY + "]");
            }
        });
    }

    @Test
    public void testTelemetryEndpointParseInvalid() {
        final String printable = "URL must contain only printable ASCII characters";
        final String queryFragment = "query, fragment and backslash are not supported";
        final String scheme = "unsupported or missing scheme, expected http:// or https://";
        final String missingHost = "missing host";
        final String invalidHost = "invalid host";
        final String invalidPort = "invalid port";
        final String portRange = "port out of range (1..65535)";
        final String emptySegment = "empty path segment in base path";
        // {url, reason}
        final String[][] cases = {
                {"", "empty URL"},
                {"   ", printable},
                {" https://fara.questdb.io", printable},
                {"https://fara.questdb.io ", printable},
                {"https://fara .questdb.io", printable},
                {"https://fara.questdb.io/a b", printable},
                {"https://fara.questdb.io\r\nX-Hdr:1", printable},
                {"https://fara.questdb.io\t", printable},
                {"https://fara.questdb.io\0", printable},
                {"https://fara.questdb.io\u007F", printable},
                {"https://fara.questdb.io/\u00A0", printable},
                {"https://fara.questdb.io/caf\u00E9", printable},
                {"fara.questdb.io", scheme},
                {"http:/", scheme},
                {"ftp://fara.questdb.io", scheme},
                {"ws://fara.questdb.io", scheme},
                {"https:/fara.questdb.io", scheme},
                {"//fara.questdb.io", scheme},
                {"https://", missingHost},
                {"https:///path", missingHost},
                {"http://:8080", missingHost},
                {"http://::1", missingHost},
                {"http://.", invalidHost},
                {"http://..", invalidHost},
                {"http://.example.com", invalidHost},
                {"http://example.com.", invalidHost},
                {"http://a..b", invalidHost},
                {"http://-bad.example", invalidHost},
                {"http://host-", invalidHost},
                {"http://a.-b.com", invalidHost},
                {"http://a-.b.com", invalidHost},
                {"http://_", invalidHost},
                {"http://_._", invalidHost},
                {"http://host;bad", invalidHost},
                {"http://host%20name", invalidHost},
                {"http://host~bad", invalidHost},
                {"https://user@fara.questdb.io", "userinfo is not supported"},
                {"https://user:pass@fara.questdb.io:443", "userinfo is not supported"},
                {"http://[::1]", "IPv6 addresses are not supported"},
                {"http://[::1]:8080", "IPv6 addresses are not supported"},
                {"http://host]", "IPv6 addresses are not supported"},
                {"https://fara.questdb.io?a=1", queryFragment},
                {"https://fara.questdb.io/?a=1", queryFragment},
                {"https://fara.questdb.io#frag", queryFragment},
                {"https://fara.questdb.io/api#top", queryFragment},
                {"https://fara.questdb.io\\add", queryFragment},
                {"https://fara.questdb.io//prefix", emptySegment},
                {"https://fara.questdb.io/a//b", emptySegment},
                {"http://host:", "empty port"},
                {"http://host:/p", "empty port"},
                {"http://host:0", invalidPort},
                {"http://host:000", invalidPort},
                {"http://host:080", invalidPort},
                {"http://host:00000080", invalidPort},
                {"http://host:-1", invalidPort},
                {"http://host:+80", invalidPort},
                {"http://host:8_080", invalidPort},
                {"http://host:abc", invalidPort},
                {"http://host:80:90", invalidPort},
                {"http://host:65536", portRange},
                {"http://host:99999999999999999999", portRange},
        };
        for (String[] c : cases) {
            try {
                TelemetryEndpoint.parse(c[0]);
                Assert.fail("accepted: " + c[0]);
            } catch (ServerConfigurationException e) {
                Assert.assertEquals(c[0], "invalid telemetry.send.endpoint: " + c[1], e.getMessage());
            }
        }
    }

    @Test
    public void testTelemetryEndpointParseValid() throws Exception {
        // {url, isHttps, host, port, basePath}
        final Object[][] cases = {
                {"https://fara.questdb.io", true, "fara.questdb.io", 443, ""},
                {"http://localhost", false, "localhost", 80, ""},
                {"https://fara.questdb.io/", true, "fara.questdb.io", 443, ""},
                {"https://fara.questdb.io///", true, "fara.questdb.io", 443, ""},
                {"http://127.0.0.1:8080/telemetry", false, "127.0.0.1", 8080, "/telemetry"},
                {"https://alurin.questdb.io:8443/v1/ingest///", true, "alurin.questdb.io", 8443, "/v1/ingest"},
                {"HTTPS://Fara.QuestDB.IO:65535/CasePreserved/", true, "fara.questdb.io", 65_535, "/CasePreserved"},
                {"HTTP://collector_1.internal:1/", false, "collector_1.internal", 1, ""},
                {"http://my-host-1.svc:80/a/b", false, "my-host-1.svc", 80, "/a/b"},
        };
        for (Object[] c : cases) {
            final String url = (String) c[0];
            final TelemetryEndpoint endpoint = TelemetryEndpoint.parse(url);
            Assert.assertEquals(url, c[1], endpoint.isHttps());
            Assert.assertEquals(url, c[2], endpoint.getHost());
            Assert.assertEquals(url, c[3], endpoint.getPort());
            Assert.assertEquals(url, c[4], endpoint.getBasePath());
            final String expected = ((boolean) c[1] ? "https://" : "http://") + c[2] + ':' + c[3] + c[4];
            Assert.assertEquals(url, expected, endpoint.toString());
            final TelemetryEndpoint reparsed = TelemetryEndpoint.parse(expected);
            Assert.assertEquals(url, endpoint, reparsed);
            Assert.assertEquals(url, endpoint.hashCode(), reparsed.hashCode());
        }
        Assert.assertNotEquals(TelemetryEndpoint.parse("http://h"), TelemetryEndpoint.parse("https://h:80"));
        Assert.assertNotEquals(TelemetryEndpoint.parse("http://h"), TelemetryEndpoint.parse("http://h:81"));
        Assert.assertNotEquals(TelemetryEndpoint.parse("http://h"), TelemetryEndpoint.parse("http://g"));
        Assert.assertNotEquals(TelemetryEndpoint.parse("http://h"), TelemetryEndpoint.parse("http://h/p"));
        Assert.assertNotEquals(TelemetryEndpoint.parse("http://h"), "http://h:80");
        Assert.assertEquals(
                "https://fara.questdb.io:443",
                TelemetryEndpoint.parse(TelemetryConfiguration.DEFAULT_SEND_ENDPOINT).toString()
        );
    }

    @Test
    public void testTelemetrySendPoolStartupLogging() throws Exception {
        final PropServerConfiguration configuration = newPropServerConfiguration("[DEVELOPMENT]", null, null);
        // a requester outside the Requester enum, as Enterprise declares, logs normally by default
        final WorkerPoolManager.RequesterName loudRequester = new WorkerPoolManager.RequesterName() {
            @Override
            public String toString() {
                return "loud-requester";
            }
        };
        Assert.assertFalse(loudRequester.isQuietStartup());
        Assert.assertTrue(WorkerPoolManager.Requester.TELEMETRY_SEND.isQuietStartup());
        Assert.assertFalse(WorkerPoolManager.Requester.PARTITION_COMPACTION.isQuietStartup());

        assertMemoryLeak(() -> {
            LogFactory.enableGuaranteedLogging();
            LogFactory.enableGuaranteedLogging(WorkerPoolManager.class);
            final LogCapture capture = new LogCapture();
            try {
                // a pool shared with a requester that logs normally starts with INFO lines
                for (boolean isSharedWithLoudRequester : new boolean[]{false, true}) {
                    capture.start();
                    final String startMarker = "pool-logging-start-" + isSharedWithLoudRequester;
                    final String endMarker = "pool-logging-end-" + isSharedWithLoudRequester;
                    LOG.advisory().$(startMarker).$();
                    final WorkerPoolManager manager = new WorkerPoolManager(configuration) {
                        @Override
                        protected void configureWorkerPools(WorkerPool sharedPoolQuery, WorkerPool sharedPoolWrite) {
                            // without workers of its own, the requester runs on the shared pool
                            Assert.assertSame(sharedPoolWrite, getWorkerPool(() -> 0, Requester.TELEMETRY_SEND, sharedPoolWrite));
                            final WorkerPool pool = getWorkerPool(
                                    new TelemetrySendPoolConfiguration(Metrics.DISABLED),
                                    Requester.TELEMETRY_SEND,
                                    sharedPoolWrite
                            );
                            Assert.assertSame(pool, getWorkerPool(
                                    new TelemetrySendPoolConfiguration(Metrics.DISABLED),
                                    Requester.TELEMETRY_SEND,
                                    sharedPoolWrite
                            ));
                            if (isSharedWithLoudRequester) {
                                Assert.assertSame(pool, getWorkerPool(
                                        new TelemetrySendPoolConfiguration(Metrics.DISABLED),
                                        loudRequester,
                                        sharedPoolWrite
                                ));
                            }
                        }
                    };
                    try {
                        Assert.assertNotNull(manager.getDedicatedPool("telemetry-send"));
                        manager.start(LOG);
                    } finally {
                        Assert.assertTrue(manager.haltAndReportCompletion());
                    }
                    LOG.advisory().$(endMarker).$();
                    capture.waitFor(endMarker);
                    capture.assertLogged(startMarker);
                    final String loudCustomPool = " I [^\n]*custom thread pool \\[name=telemetry-send, requester=loud-requester";
                    final String loudConfigured = " I [^\n]*worker pool configured \\[pool=telemetry-send";
                    final String quietLine = " I [^\n]*requester=telemetry-send";
                    capture.assertNotLoggedREAfter(startMarker, quietLine);
                    if (isSharedWithLoudRequester) {
                        capture.assertLoggedRE(loudCustomPool);
                        capture.assertLoggedRE(loudConfigured);
                    } else {
                        capture.assertNotLoggedREAfter(startMarker, " I [^\n]*telemetry-send");
                    }
                }
            } finally {
                capture.stop();
                LogFactory.disableGuaranteedLogging(WorkerPoolManager.class);
                LogFactory.disableGuaranteedLogging();
            }
        });
    }

    @Test
    public void testTelemetryStoresNonEvents() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();

                HashSet<Short> expectedClasses = new HashSet<>();
                expectedClasses.add(TelemetryEvent.SYSTEM_OS_CLASS_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_ENV_TYPE_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_CPU_CLASS_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_DB_SIZE_CLASS_BASE);
                expectedClasses.add(TelemetryEvent.SYSTEM_TABLE_COUNT_CLASS_BASE);

                HashSet<Short> actualClasses = new HashSet<>();
                try (
                        TableReader reader = newOffPoolReader(configuration, TELEMETRY);
                        TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
                ) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final short event = record.getShort(1);
                        if (event >= 0) {
                            continue; // skip event entries
                        }
                        actualClasses.add((short) (event - event % 10));
                    }
                }

                Assert.assertEquals(expectedClasses, actualClasses);
            }
        });
    }

    @Test
    public void testTelemetryStoresUpAndDownEvents() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TelemetryJob telemetryJob = new TelemetryJob(engine);
                Misc.free(telemetryJob);
                refreshTablesInBaseEngine();

                final String expectedEvent = """
                        100\t1
                        101\t1
                        """;
                assertEventAndOrigin(expectedEvent);
            }
        });
    }

    @Test
    public void testTelemetryTableUpgrade() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + TelemetryTask.TABLE_NAME + " (" +
                    "created TIMESTAMP, " +
                    "event SHORT, " +
                    "origin SHORT" +
                    ") TIMESTAMP(created)");

            String showCreateTable = "SHOW CREATE TABLE " + TelemetryTask.TABLE_NAME;
            String start = "ddl\n" +
                    "CREATE TABLE '" + TelemetryTask.TABLE_NAME + "' ( \n" +
                    "\tcreated TIMESTAMP,\n" +
                    "\tevent SHORT,\n" +
                    "\torigin SHORT\n" +
                    ") timestamp(created)";
            String middle = " PARTITION BY NONE";
            String end = " BYPASS WAL;\n";

            assertQuery(showCreateTable)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(start + middle + end);
            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                assertQuery(showCreateTable)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(start + " PARTITION BY DAY TTL 4 WEEKS" + end);
            }
        });
    }

    @Test
    public void testTelemetryTableUpgrade1() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + TelemetryTask.TABLE_NAME + " (" +
                    "created TIMESTAMP, " +
                    "event SHORT, " +
                    "origin SHORT" +
                    ") TIMESTAMP(created) PARTITION BY DAY TTL 1 WEEK");

            String showCreateTable = "SHOW CREATE TABLE " + TelemetryTask.TABLE_NAME;
            String start = "ddl\n" +
                    "CREATE TABLE '" + TelemetryTask.TABLE_NAME + "' ( \n" +
                    "\tcreated TIMESTAMP,\n" +
                    "\tevent SHORT,\n" +
                    "\torigin SHORT\n" +
                    ") timestamp(created)";
            String middle = " PARTITION BY DAY TTL 1 WEEK";
            String end = " BYPASS WAL;\n";

            assertQuery(showCreateTable)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(start + middle + end);
            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                assertQuery(showCreateTable)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(start + " PARTITION BY DAY TTL 4 WEEKS" + end);
            }
        });
    }

    @Test
    public void testTelemetryUpdatesVersion() throws Exception {
        final AtomicReference<String> refVersion = new AtomicReference<>();
        final CairoConfiguration configuration = getCairoConfiguration(refVersion);

        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine)
            ) {
                String os = System.getProperty(TelemetryConfigLogger.OS_NAME);
                refVersion.set("1.0");

                try (TelemetryJob ignore = new TelemetryJob(engine)) {
                    String expectedSql = "count\n1\n";
                    assertQuery("SELECT count(*) FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expectedSql);
                    expectedSql = "version\tos\n" +
                            "1.0\t" + os + "\n";
                    assertQuery("SELECT version, os FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns(expectedSql);
                }

                try (TelemetryJob ignore = new TelemetryJob(engine)) {
                    String expectedSql = "count\n1\n";
                    assertQuery("SELECT count(*) FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expectedSql);
                }

                refVersion.set("1.1");
                try (TelemetryJob ignore = new TelemetryJob(engine)) {
                    String expectedSql = "count\n2\n";
                    assertQuery("SELECT count(*) FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME)
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expectedSql);
                    expectedSql = "version\tos\n" +
                            "1.1\t" + os + "\n";
                    assertQuery("SELECT version, os FROM " + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME + " LIMIT -1")
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns(expectedSql);
                }
            }
        });
    }

    @Test
    public void testTelemetryWalTableUpgrade() throws Exception {
        String tableName = configuration.getSystemTableNamePrefix() + TelemetryWalTask.TABLE_NAME;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE '" + tableName + "' (" +
                    "created TIMESTAMP, " +
                    "event SHORT, " +
                    "tableId INT, " +
                    "walId INT, " +
                    "seqTxn LONG, " +
                    "rowCount LONG," +
                    "physicalRowCount LONG," +
                    "latency FLOAT" +
                    ") TIMESTAMP(created) PARTITION BY MONTH BYPASS WAL");

            String showCreateTable = "SHOW CREATE TABLE '" + tableName + "'";
            String header = "ddl\n" +
                    "CREATE TABLE '" + tableName + "' ( \n" +
                    "\tcreated TIMESTAMP,\n" +
                    "\tevent SHORT,\n" +
                    "\ttableId INT,\n" +
                    "\twalId INT,\n" +
                    "\tseqTxn LONG,\n" +
                    "\trowCount LONG,\n" +
                    "\tphysicalRowCount LONG,\n" +
                    "\tlatency FLOAT\n";
            String end = " BYPASS WAL;\n";

            assertQuery(showCreateTable)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(header + ") timestamp(created) PARTITION BY MONTH" + end);
            try (TelemetryJob ignore = new TelemetryJob(engine)) {
                assertQuery(showCreateTable)
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns(header.replace("\tlatency FLOAT\n", "\tlatency FLOAT,\n") +
                                "\tminTimestamp TIMESTAMP,\n" +
                                "\tmaxTimestamp TIMESTAMP\n" +
                                ") timestamp(created) PARTITION BY DAY TTL 1 WEEK" + end);
            }
        });
    }

    private static @NotNull CairoConfiguration getCairoConfiguration(AtomicReference<String> refVersion) {
        final BuildInformation buildInformation = new BuildInformation() {
            @Override
            public String getCommitHash() {
                return null;
            }

            @Override
            public String getJdkVersion() {
                return null;
            }

            @Override
            public String getSwName() {
                return null;
            }

            @Override
            public String getSwVersion() {
                return refVersion.get();
            }
        };
        return new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull BuildInformation getBuildInformation() {
                return buildInformation;
            }
        };
    }

    private static PropServerConfiguration newPropServerConfiguration(
            String swVersion,
            String confEndpoint,
            String envEndpoint
    ) throws Exception {
        final Properties properties = new Properties();
        if (confEndpoint != null) {
            properties.setProperty(PropertyKey.TELEMETRY_SEND_ENDPOINT.getPropertyPath(), confEndpoint);
        }
        final Map<String, String> env = new HashMap<>();
        if (envEndpoint != null) {
            env.put(PropertyKey.TELEMETRY_SEND_ENDPOINT.getEnvVarName(), envEndpoint);
        }
        return new PropServerConfiguration(
                root,
                properties,
                null,
                env,
                LOG,
                new BuildInformationHolder(swVersion, "abc", "25", "QuestDB"),
                TestFilesFacadeImpl.INSTANCE,
                MicrosecondClockImpl.INSTANCE,
                (_, _, _) -> DefaultFactoryProvider.INSTANCE,
                false
        );
    }

    private static String sendExec(HttpClient client, String url, Utf8StringSink body) {
        try {
            @SuppressWarnings("resource") final HttpClient.ResponseHeaders response = client.newRequest("localhost", 9001).GET().url(url).send();
            response.await();
            final String status = Utf8s.toString(response.getStatusCode());
            body.clear();
            response.getResponse().copyTextTo(body);
            return status;
        } finally {
            client.disconnect();
        }
    }

    @SuppressWarnings("SameParameterValue")
    private void assertEventAndOrigin(CharSequence expected) {
        try (
                TableReader reader = newOffPoolReader(configuration, TELEMETRY);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            sink.clear();
            printEventAndOrigin(cursor, reader.getMetadata());
            TestUtils.assertEquals(expected, sink);
            cursor.toTop();
            sink.clear();
            printEventAndOrigin(cursor, reader.getMetadata());
            TestUtils.assertEquals(expected, sink);
        }
    }

    private void printEventAndOrigin(RecordCursor cursor, RecordMetadata metadata) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            final short event = record.getShort(1);
            if (event < 0) {
                continue; // skip non-event entries
            }
            CursorPrinter.printColumn(record, metadata, 1, sink, false);
            sink.put('\t');
            CursorPrinter.printColumn(record, metadata, 2, sink, false);
            sink.put('\n');
        }
    }

    private void testTelemetryDBSize(DBSizeTestType type) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new CairoEngine(configuration) {
                        @Override
                        protected @NotNull <T extends AbstractTelemetryTask> Telemetry<T> createTelemetry(
                                Telemetry.TelemetryTypeBuilder<T> builder, CairoConfiguration configuration
                        ) {
                            return new Telemetry<>(builder, configuration) {
                                @Override
                                protected boolean hasTimedOut() {
                                    if (type == ERROR) {
                                        throw new RuntimeException("test");
                                    } else {
                                        return type == TIMEOUT;
                                    }
                                }
                            };
                        }
                    };
                    TelemetryJob ignored = new TelemetryJob(engine);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)
            ) {
                TestUtils.printSql(compiler, context, "select event, origin from " + TELEMETRY, sink);
                TestUtils.assertContains(
                        sink,
                        (type == SUCCESS ? SYSTEM_DB_SIZE_CLASS_BASE : SYSTEM_DB_SIZE_CLASS_UNKNOWN) + "\t1\n"
                );
            }
        });
    }

    enum DBSizeTestType {
        SUCCESS, TIMEOUT, ERROR
    }
}
