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

import io.questdb.ConsoleActivity;
import io.questdb.DefaultTelemetryConfiguration;
import io.questdb.TelemetryConfiguration;
import io.questdb.TelemetryEndpoint;
import io.questdb.TelemetryReader;
import io.questdb.TelemetrySendJob;
import io.questdb.TelemetryUploader;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.function.LongSupplier;

public class TelemetrySendTest extends AbstractCairoTest {
    private static final String ADD_COLUMNS = "{\"columns\":[{\"name\":\"cast\",\"type\":\"LONG\"},{\"name\":\"cast1\",\"type\":\"SHORT\"},{\"name\":\"cast2\",\"type\":\"SHORT\"}],\"dataset\":[";
    private static final String ID = "0xabcdef0123456789";
    private static final String ADD_TRAILER = "],\"id\":\"" + ID + "\",\"version\":\"9.9.9\",\"os\":\"Linux\",\"package\":null,\"sender\":\"server\"}";
    private static final long HOUR = 3_600_000_000L;
    private static final String INSTANCE_FIELDS = "\"id\":\"" + ID + "\",\"enabled\":true,\"version\":\"9.9.9\",\"os\":\"Linux\",\"package\":null,"
            + "\"instance_name\":\"\",\"instance_type\":\"q\\\"b\\\\s\\t\",\"instance_desc\":\"caf\u00e9 \uD83D\uDE80\"";
    private static final Log LOG = LogFactory.getLog(TelemetrySendTest.class);
    private static final long MINUTE = 60_000_000L;
    // 2026-01-02T05:00:00Z, after all fixture rows
    private static final long T0 = micros("2026-01-02T05:00:00Z");

    @Test
    public void testBackfillCompleteHoursOldestFirst() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.insertInstanceRow();
                // The first three hours fit exactly. Even the WAL rows of the fourth must wait.
                final long h = T0 - 4 * HOUR;
                final StringBuilder first = new StringBuilder();
                final StringBuilder second = new StringBuilder();
                final int[] sizes = {1_000, 1_000, 8_000, 5};
                for (int i = 0; i < sizes.length; i++) {
                    final int size = sizes[i];
                    final long start = h + i * HOUR;
                    f.execute("INSERT INTO \"" + f.walTable + "\" (created,rowCount,latency) VALUES (" + (start + 1) + ",1000,2000.0)");
                    f.execute("INSERT INTO telemetry SELECT " + start + "::timestamp + x,7,1 FROM long_sequence(" + (size - 3) + ")");
                    final StringBuilder rows = i == 3 ? second : first;
                    if (!rows.isEmpty()) {
                        rows.append(',');
                    }
                    rows.append("[\"").append(start).append("\",1000,1],[\"").append(start).append("\",2000,1],[\"").append(start).append("\",3000,2]");
                    for (int x = 1; x <= size - 3; x++) {
                        rows.append(",[\"").append(start + x).append("\",7,1]");
                    }
                }
                final long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,/add,", f.uploader.paths.toString());
                TestUtils.assertEquals(ADD_COLUMNS + first + ADD_TRAILER, f.uploader.bodies.toString().split("\\n")[2]);
                f.assertNotRunBefore(t + MINUTE);
                f.assertCycle(t + MINUTE, "/add,");
                TestUtils.assertEquals(ADD_COLUMNS + second + ADD_TRAILER + "\n", f.uploader.bodies);
                f.assertNotRunBefore(t + MINUTE + HOUR);
                f.assertCycle(t + MINUTE + HOUR, "");
            }
        });
    }

    @Test
    public void testBackfillDefersWholeHourOnByteLimit() throws Exception {
        assertMemoryLeak(() -> {
            final long h = T0 - 3 * HOUR;
            final String first = "[\"" + h + "\",7,1]";
            final String second = "[\"" + (h + HOUR) + "\",8,1],[\"" + (h + HOUR + 1) + "\",9,1]";
            final int cap = ADD_COLUMNS.length() + second.length() + ADD_TRAILER.length();
            try (Fixture f = new Fixture("__sys", "OSS", cap, false)) {
                f.insertInstanceRow();
                f.execute("INSERT INTO telemetry VALUES (" + h + ",7,1),(" + (h + HOUR) + ",8,1),(" + (h + HOUR + 1) + ",9,1)");
                final long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,/add,", f.uploader.paths.toString());
                TestUtils.assertContains(f.uploader.bodies, ADD_COLUMNS + first + ADD_TRAILER);
                f.assertNotRunBefore(t + MINUTE);
                f.assertCycle(t + MINUTE, "/add,");
                TestUtils.assertEquals(ADD_COLUMNS + second + ADD_TRAILER + "\n", f.uploader.bodies);
                f.assertNotRunBefore(t + MINUTE + HOUR);
                f.assertCycle(t + MINUTE + HOUR, "");
            }
        });
    }

    @Test
    public void testBackfillKeepsNewestRawRowsOfOversizedHours() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.insertInstanceRow();
                final long h = T0 - 4 * HOUR;
                // Finish a smaller hour before capping the next two, with and without WAL.
                f.execute("INSERT INTO telemetry VALUES (" + h + ",6,1)");
                f.execute("INSERT INTO telemetry SELECT " + (h + HOUR) + "::timestamp + x,7,1 FROM long_sequence(12_000)");
                f.execute("INSERT INTO \"" + f.walTable + "\" (created,rowCount,latency) VALUES (" + (h + HOUR + 1) + ",1000,2000.0)");
                f.execute("INSERT INTO telemetry SELECT " + (h + 2 * HOUR) + "::timestamp + x,8,2 FROM long_sequence(10_001)");
                f.execute("INSERT INTO telemetry VALUES (" + (h + 3 * HOUR) + ",9,1)");
                final long t = f.runFirstCycle();
                TestUtils.assertContains(f.uploader.bodies, ADD_COLUMNS + "[\"" + h + "\",6,1]" + ADD_TRAILER);

                f.assertNotRunBefore(t + MINUTE);
                f.assertCycle(t + MINUTE, "/add,");
                final long wal = h + HOUR;
                final StringBuilder expected = new StringBuilder(ADD_COLUMNS)
                        .append("[\"").append(wal).append("\",1000,1],[\"").append(wal).append("\",2000,1],[\"").append(wal).append("\",3000,2]");
                for (int x = 2_004; x <= 12_000; x++) {
                    expected.append(",[\"").append(wal + x).append("\",7,1]");
                }
                TestUtils.assertEquals(expected.append(ADD_TRAILER).append('\n'), f.uploader.bodies);

                f.assertCycle(t + 2 * MINUTE, "/add,");
                expected.setLength(ADD_COLUMNS.length());
                for (int x = 2; x <= 10_001; x++) {
                    if (x > 2) {
                        expected.append(',');
                    }
                    expected.append("[\"").append(h + 2 * HOUR + x).append("\",8,2]");
                }
                TestUtils.assertEquals(expected.append(ADD_TRAILER).append('\n'), f.uploader.bodies);
                f.assertCycle(t + 3 * MINUTE, "/add,");
                TestUtils.assertEquals(ADD_COLUMNS + "[\"" + (h + 3 * HOUR) + "\",9,1]" + ADD_TRAILER + "\n", f.uploader.bodies);
                // A capped final hour leaves no closed interval to check one minute later.
                f.execute("INSERT INTO telemetry SELECT " + T0 + "::timestamp + x,7,1 FROM long_sequence(10_001)");
                f.assertNotRunBefore(t + 3 * MINUTE + HOUR);
                f.assertCycle(t + 3 * MINUTE + HOUR, "/add,");
                TestUtils.assertContains(f.uploader.bodies, ADD_COLUMNS + "[\"" + (T0 + 2) + "\",7,1]");
                f.assertNotRunBefore(t + 3 * MINUTE + 2 * HOUR);
                f.assertCycle(t + 3 * MINUTE + 2 * HOUR, "");
            }
        });
    }

    @Test
    public void testBackfillRejectsEmptyOrShortReread() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean hasWal : new boolean[]{false, true}) {
                try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                    f.insertInstanceRow();
                    final long h = T0 - HOUR;
                    f.execute("INSERT INTO telemetry SELECT " + h + "::timestamp + x,7,1 FROM long_sequence(10_001)");
                    if (hasWal) {
                        f.execute("INSERT INTO \"" + f.walTable + "\" (created,rowCount,latency) VALUES (" + h + ",1000,2000.0)");
                    }
                    // Simulate raw history expiring after the lookahead, leaving either no rows or just WAL.
                    f.uploader.beforeReread = () -> {
                        try {
                            f.execute("TRUNCATE TABLE telemetry");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    };
                    final long t = f.runFirstCycle();
                    Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());
                    Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendPreparedAdd());
                    f.execute("INSERT INTO telemetry VALUES (" + (h + 1) + ",8,2)");
                    f.assertNotRunBefore(t + HOUR);
                    f.assertCycle(t + HOUR, "/config,/add,");
                    TestUtils.assertContains(f.uploader.bodies, "[\"" + (h + 1) + "\",8,2]" + ADD_TRAILER);
                }
            }
        });
    }

    @Test
    public void testBackfillRetriesCappedHourWithTiedTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.insertInstanceRow();
                final long h = T0 - HOUR;
                f.execute("INSERT INTO telemetry SELECT " + h + "::timestamp,7,1 FROM long_sequence(9998)");
                f.execute("INSERT INTO \"" + f.walTable + "\" (created,rowCount,latency) VALUES (" + h + ",1000,2000.0)");
                f.uploader.failPath = "/add";
                final long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,/add,", f.uploader.paths.toString());
                final String body = f.uploader.bodies.toString().split("\n")[2];
                TestUtils.assertEquals(ADD_COLUMNS + "[\"" + h + "\",1000,1],[\"" + h + "\",2000,1],[\"" + h + "\",3000,2]"
                        + (",[\"" + h + "\",7,1]").repeat(9997) + ADD_TRAILER, body);
                f.uploader.failPath = null;
                f.assertNotRunBefore(t + HOUR);
                f.assertCycle(t + HOUR, "/config,/add,");
                TestUtils.assertContains(f.uploader.bodies, body);
                f.assertCycle(t + HOUR + MINUTE, "");
                f.assertNotRunBefore(t + 2 * HOUR + MINUTE);
            }
        });
    }

    @Test
    public void testBackfillRechecksConsoleAndRespectsFailureBackoff() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.insertInstanceRow();
                final long first = T0 - 3 * HOUR;
                final long last = T0 - HOUR;
                f.execute("INSERT INTO telemetry SELECT " + first + "::timestamp + x,7,1 FROM long_sequence(6200)");
                f.execute("INSERT INTO telemetry SELECT " + (first + HOUR) + "::timestamp + x,8,1 FROM long_sequence(3850)");
                f.execute("INSERT INTO telemetry VALUES (" + last + ",9,1)");
                f.uploader.failPath = "/add";
                final long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,/add,", f.uploader.paths.toString());
                final String failed = f.uploader.bodies.toString().split("\\n")[2];
                TestUtils.assertContains(failed, "[\"" + (first + 1) + "\",7,1]");
                TestUtils.assertContains(failed, "[\"" + (first + 6200) + "\",7,1]" + ADD_TRAILER);
                f.uploader.failPath = null;
                f.assertNotRunBefore(t + HOUR);
                f.assertCycle(t + HOUR, "/config,/add,");
                TestUtils.assertContains(f.uploader.bodies, failed);
                f.recordDelivery(f.engine.getConsoleActivity(), t + HOUR + 1);
                f.assertCycle(t + HOUR + MINUTE, "");
                f.assertCycle(t + 2 * HOUR + MINUTE, "");
                f.uploader.configReply = "{\"lastUpdated\":\"2026-01-02T03:00:00.003850Z\"}";
                f.assertCycle(t + 3 * HOUR + MINUTE, "/config,/add,");
                TestUtils.assertContains(f.uploader.bodies, ADD_COLUMNS + "[\"" + last + "\",9,1]" + ADD_TRAILER);
            }
        });
    }

    @Test
    public void testConfigReplyParsingTable() throws Exception {
        final String ts = "2026-01-02T03:04:05";
        final String[][] valid = {
                // reply, expected lastUpdated as ISO-8601 with colon offset, or null for no cursor
                {"{\"lastUpdated\":\"" + ts + ".123Z\"}", ts + ".123Z"},
                {"{\"lastUpdated\":\"" + ts + ".123456Z\"}", ts + ".123456Z"},
                {"{\"lastUpdated\":\"" + ts + "Z\"}", ts + "Z"},
                {"{\"lastUpdated\":\"" + ts + ".1Z\"}", ts + ".1Z"},
                {"{\"lastUpdated\":\"" + ts + ".12Z\"}", ts + ".12Z"},
                {"{\"lastUpdated\":\"" + ts + ".123456789Z\"}", ts + ".123456Z"},
                {"{\"lastUpdated\":\"" + ts + "+00:00\"}", ts + "Z"},
                {"{\"lastUpdated\":\"" + ts + "+02:00\"}", ts + "+02:00"},
                {"{\"lastUpdated\":\"" + ts + "-0530\"}", ts + "-05:30"},
                {"{\"lastUpdated\":\"2024-02-29T00:00:00Z\"}", "2024-02-29T00:00:00Z"},
                {"{}", null},
                {"{\"lastUpdated\":null}", null},
                {" {\"lastUpdated\" : null } \r\n\t", null},
                {"{\"nested\":{\"lastUpdated\":123},\"list\":[1,\"x\"],\"lastUpdated\":\"" + ts + "Z\"}", ts + "Z"},
                {"{\"lastUpdated\":\"2020-01-01T00:00:00Z\",\"lastUpdated\":\"" + ts + "Z\"}", ts + "Z"},
        };
        final String[] invalid = {
                "", "[]", "\"str\"", "123", "true", "null", "{\"lastUpdated\":\"" + ts + "Z\"", "{},", "{}{}", "{} x",
                "{\"lastUpdated\":\"null\"}", "{\"lastUpdated\":\"\"}", "{\"lastUpdated\":123}", "{\"lastUpdated\":true}",
                "{\"lastUpdated\":{}}", "{\"lastUpdated\":[]}", "{\"lastUpdated\":" + ts + "Z}",
                "{\"lastUpdated\":\"\\u0032026-01-02T03:04:05Z\"}", "{\"lastUpdated\":\"2026-01-02\"}",
                "{\"lastUpdated\":\"" + ts + "\"}", "{\"lastUpdated\":\"2026-01-02 03:04:05Z\"}",
                "{\"lastUpdated\":\"" + ts + ".Z\"}", "{\"lastUpdated\":\"20_6-01-02T03:04:05Z\"}",
                "{\"lastUpdated\":\"2026-02-29T00:00:00Z\"}", "{\"lastUpdated\":\"2026-01-02T24:00:00Z\"}",
                "{\"lastUpdated\":\"" + ts + "+00\"}", "{\"lastUpdated\":\"" + ts + ".1234567890Z\"}",
                "{\"lastUpdated\":\"bad\",\"lastUpdated\":\"" + ts + "Z\"}", "{\"lastUpdated\":\"" + ts + "Z\",\"lastUpdated\":\"bad\"}",
                "{\"foo\"}", "{\"lastUpdated\":\"" + ts + "Z\",\"broken\"}", "   ", "[{}]",
                // every separator and digit group of the timestamp, then every shape of the tail
                "{\"lastUpdated\":\"202 -01-02T03:04:05Z\"}", "{\"lastUpdated\":\"2026_01-02T03:04:05Z\"}",
                "{\"lastUpdated\":\"2026-0a-02T03:04:05Z\"}", "{\"lastUpdated\":\"2026-01_02T03:04:05Z\"}",
                "{\"lastUpdated\":\"2026-01-0aT03:04:05Z\"}", "{\"lastUpdated\":\"2026-01-02T0a:04:05Z\"}",
                "{\"lastUpdated\":\"2026-01-02T03_04:05Z\"}", "{\"lastUpdated\":\"2026-01-02T03:0a:05Z\"}",
                "{\"lastUpdated\":\"2026-01-02T03:04_05Z\"}", "{\"lastUpdated\":\"2026-01-02T03:04:0aZ\"}",
                "{\"lastUpdated\":\"" + ts + ".123\"}", "{\"lastUpdated\":\"" + ts + "X\"}", "{\"lastUpdated\":\"" + ts + "ZZ\"}",
                "{\"lastUpdated\":\"" + ts + "+0a:00\"}", "{\"lastUpdated\":\"" + ts + "+02-00\"}",
                "{\"lastUpdated\":\"" + ts + "+02:0a\"}", "{\"lastUpdated\":\"" + ts + "+02a0\"}",
                "{\"lastUpdated\":\"" + ts + "+020\"}", "{\"lastUpdated\":\"" + ts + "+02:000\"}",
        };
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                for (String[] c : valid) {
                    f.uploader.configReply = c[0];
                    Assert.assertEquals(c[0], TelemetryUploader.SendResult.OK, f.uploader.sendConfig(row));
                    Assert.assertEquals(c[0], c[1] != null, f.uploader.hasParsedCursor());
                    if (c[1] != null) {
                        Assert.assertEquals(c[0], micros(c[1]), f.uploader.getParsedCursorMicros());
                    }
                }
                for (String reply : invalid) {
                    f.uploader.configReply = reply;
                    Assert.assertEquals(reply, TelemetryUploader.SendResult.FAILED, f.uploader.sendConfig(row));
                    Assert.assertFalse(reply, f.uploader.hasParsedCursor());
                }
                // a non-2xx reply fails even with a valid body
                f.uploader.configReply = "{\"lastUpdated\":null}";
                f.uploader.status = 302;
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendConfig(row));
                f.uploader.status = 199;
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendConfig(row));

                // an /add body without rows is never sent
                f.uploader.status = 200;
                final int requests = f.uploader.requestCount;
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendPreparedAdd());
                f.uploader.beginAddBody(row);
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendPreparedAdd());
                Assert.assertEquals(-1, f.uploader.getLastRetryAfterMillis());
                Assert.assertTrue(f.uploader.getUsageRowSink().onRow(1, (short) 2, (short) 3));
                Assert.assertTrue(f.uploader.getUsageRowSink().onRow(HOUR, (short) 4, (short) 5));
                // A partial scan might already have buffered a complete hour, but the JSON is not ready yet.
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendPreparedAdd());
                Assert.assertTrue(f.uploader.finishAddBody(row));
                Assert.assertEquals(TelemetryUploader.SendResult.OK, f.uploader.sendPreparedAdd());
                Assert.assertEquals(requests + 1, f.uploader.requestCount);
            }
        });
    }

    @Test
    public void testConsoleGateAndCursorRefresh() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.insertInstanceRow();
                final ConsoleActivity console = f.engine.getConsoleActivity();
                long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());

                // a delivery exactly 75 min before the cycle skips it
                t += HOUR;
                f.recordDelivery(console, t - 75 * MINUTE);
                f.assertCycle(t, "");
                // 75 min + 1 us sends again, and the new delivery forces /config; no rows means no /add
                t += HOUR;
                f.recordDelivery(console, t - 75 * MINUTE - 1);
                f.assertCycle(t, "/config,");
                // a backward clock step within the window keeps the console active
                t += HOUR;
                f.recordDelivery(console, t + 75 * MINUTE);
                f.assertCycle(t, "");
                // a step beyond the window does not silence telemetry
                t += HOUR;
                f.recordDelivery(console, t + 75 * MINUTE + 1);
                f.assertCycle(t, "/config,");

                // a delivery that arrives during /add forces /config once the console goes quiet
                f.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:30:00.000000Z', 7, 1)");
                t += HOUR;
                f.recordDelivery(console, t - 10 * HOUR);
                f.uploader.onAdd = console::recordDelivery;
                f.assertCycle(t, "/config,/add,");
                f.uploader.onAdd = null;
                Assert.assertEquals(t, console.getLastDeliveryMicros());
                // the collector now reports the row it ingested
                f.uploader.configReply = "{\"lastUpdated\":\"2026-01-02T04:30:00Z\"}";
                t += HOUR;
                f.assertCycle(t, "");
                t += HOUR;
                f.assertCycle(t, "/config,");

                // lastUpdated null with no rows keeps asking /config until a cursor exists
                f.execute("INSERT INTO telemetry VALUES ('2026-01-02T05:10:00.000000Z', 7, 1)");
                f.uploader.status = 500;
                t += HOUR;
                f.assertCycle(t, "/add,");
                f.execute("TRUNCATE TABLE telemetry");
                f.uploader.status = 200;
                f.uploader.configReply = "{\"lastUpdated\":null}";
                t += HOUR;
                f.assertCycle(t, "/config,");
                t += HOUR;
                f.assertCycle(t, "/config,");
                t += HOUR;
                f.assertCycle(t, "/config,");
            }
        });
    }

    @Test
    public void testEnterpriseDisabledModeAndAddEntTriggers() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "EE", 1024 * 1024, false)) {
                f.telemetryConfiguration.isEnabled = false;
                f.insertInstanceRow();
                final long t1 = f.runFirstCycle();
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());
                TestUtils.assertEquals("{" + INSTANCE_FIELDS + ",\"releaseType\":\"EE\",\"sender\":\"server\"}\n", f.uploader.bodies);

                // the same row is not sent again until the heartbeat is due, 24 h by default
                long t = t1 + HOUR;
                f.telemetryConfiguration.heartbeatMicros = t - t1 + 1;
                f.assertCycle(t, "");
                t += HOUR;
                f.telemetryConfiguration.heartbeatMicros = t - t1;
                f.assertCycle(t, "/add-ent,");

                // a change in any single column of the latest row makes /add-ent due, an identical row does not
                f.telemetryConfiguration.heartbeatMicros = 1000 * HOUR;
                final String[] rows = {
                        "'0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.9', 'Linux', NULL, '', 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.8', 'Linux', NULL, '', 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.8', 'Darwin', NULL, '', 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.8', 'Darwin', '', '', 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.8', 'Darwin', '', NULL, 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.8', 'Darwin', '', NULL, 'x', 'caf\u00e9 \uD83D\uDE80'",
                        "'0x01'::long256, false, '9.9.8', 'Darwin', '', NULL, 'x', 'y'",
                };
                for (String values : rows) {
                    f.execute("INSERT INTO telemetry_config VALUES (" + values + ")");
                    t += HOUR;
                    f.assertCycle(t, "/add-ent,");
                    f.execute("INSERT INTO telemetry_config VALUES (" + values + ")");
                    t += HOUR;
                    f.assertCycle(t, "");
                }

                // an /add-ent failure backs off, its recovery resets the backoff
                f.execute("INSERT INTO telemetry_config VALUES ('0x02'::long256, true, '1', '2', '3', '4', '5', '6')");
                f.uploader.status = 503;
                t += HOUR;
                f.assertCycle(t, "/add-ent,");
                f.uploader.status = 200;
                t += HOUR;
                f.assertNotRunBefore(t);
                f.assertCycle(t, "/add-ent,");
                f.uploader.status = 500;
                f.execute("INSERT INTO telemetry_config VALUES ('0x03'::long256, true, '1', '2', '3', '4', '5', '6')");
                t += HOUR;
                f.assertCycle(t, "/add-ent,");
                f.assertNotRunBefore(t + HOUR);
            }
        });
    }

    @Test
    public void testFailureBackoffRetryAfterAndPayloadCap() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                // the Retry-After table below spans more than the 24 h heartbeat
                f.telemetryConfiguration.heartbeatMicros = 1000 * HOUR;
                f.insertInstanceRow();
                f.uploader.status = 500;
                long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());
                // waits after each failure: 1, 2, 4, 8, 16, 24, 24, 24 h
                final long[] backoffHours = {1, 2, 4, 8, 16, 24, 24};
                for (long hours : backoffHours) {
                    t += hours * HOUR;
                    f.assertNotRunBefore(t);
                    f.assertCycle(t, "/add-ent,");
                }
                // one success resets the backoff
                f.uploader.status = 200;
                t += 24 * HOUR;
                f.assertNotRunBefore(t);
                f.assertCycle(t, "/add-ent,/config,");
                f.uploader.status = 500;
                f.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:30:00.000000Z', 7, 1)");
                t += HOUR;
                f.assertCycle(t, "/add,");

                // status, Retry-After ms, expected wait; the backoff step advances on every failure
                final long[][] retryAfter = {
                        {429, 60_000L, 2 * HOUR},              // shorter than the 2 h backoff
                        {500, 5 * 3_600_000L, 4 * HOUR},       // ignored on 500
                        {429, 10 * 3_600_000L, 10 * HOUR},     // longer than the 8 h backoff
                        {503, 48 * 3_600_000L, 24 * HOUR},     // capped at 24 h
                        {503, Long.MAX_VALUE, 24 * HOUR},      // no overflow
                };
                long wait = HOUR;
                for (long[] c : retryAfter) {
                    f.uploader.status = (int) c[0];
                    f.uploader.retryAfterMillis = c[1];
                    t += wait;
                    f.assertNotRunBefore(t);
                    f.assertCycle(t, "/config,");
                    wait = c[2];
                }
                f.uploader.status = 200;
                f.uploader.retryAfterMillis = -1;
                t += wait;
                f.assertNotRunBefore(t);
                f.assertCycle(t, "/config,/add,");
                // Retry-After 0 keeps the 1 h backoff
                f.uploader.status = 429;
                f.uploader.retryAfterMillis = 0;
                final long nextHourRow = micros("2026-01-09T06:10:00Z");
                f.execute("INSERT INTO telemetry VALUES ('2026-01-09T06:10:00.000000Z', 7, 1)");
                t += HOUR;
                f.assertCycle(t, "/add,");
                t += HOUR;
                f.assertNotRunBefore(t);

                // an /add-ent success is kept when /config fails later in the cycle, and the cursor stays
                f.uploader.status = 200;
                f.uploader.retryAfterMillis = -1;
                f.uploader.failPath = "/config";
                f.execute("INSERT INTO telemetry_config VALUES ('0x05'::long256, true, '1', '2', '3', '4', '5', '6')");
                f.assertCycle(t, "/add-ent,/config,");
                f.uploader.failPath = null;
                // the collector reports the row it ingested before the failures; the cursor moves to the next hour boundary
                f.uploader.configReply = "{\"lastUpdated\":\"2026-01-02T04:30:00Z\"}";
                t += 2 * HOUR;
                f.assertNotRunBefore(t);
                f.assertCycle(t, "/config,/add,");
                TestUtils.assertContains(f.uploader.bodies, "\"dataset\":[[\"" + nextHourRow + "\",7,1]]");
            }

            // the /add body cap: the exact cap passes, one byte less fails, an overflow stops the scan
            final String dataset = "[\"" + micros("2026-01-02T04:00:00Z") + "\",7,1]";
            final String trailer = "],\"id\":\"" + ID + "\",\"version\":\"1\",\"os\":\"2\",\"package\":\"3\",\"sender\":\"server\"}";
            final int bodySize = ADD_COLUMNS.length() + dataset.length() + trailer.length();
            for (int delta = 0; delta < 2; delta++) {
                try (Fixture f = new Fixture("__sys", "OSS", bodySize - delta, false)) {
                    f.execute("INSERT INTO telemetry_config VALUES ('" + ID + "'::long256, true, '1', '2', '3', '4', '5', '6')");
                    f.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:00:00.000000Z', 7, 1)");
                    f.runFirstCycle();
                    Assert.assertEquals(delta == 0 ? "/add-ent,/config,/add," : "/add-ent,/config,", f.uploader.paths.toString());
                    if (delta == 0) {
                        TestUtils.assertContains(f.uploader.bodies, ADD_COLUMNS + dataset + trailer);
                    }
                }
            }
            try (Fixture f = new Fixture("__sys", "OSS", 400, false)) {
                f.execute("INSERT INTO telemetry_config VALUES ('" + ID + "'::long256, true, '1', '2', '3', '4', '5', '6')");
                f.execute("INSERT INTO telemetry SELECT '2026-01-02T04:00:00.000000Z'::timestamp + x, 7, 1 FROM long_sequence(100)");
                f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());
                // the overflow is a failure: the second one backs off 2 h, where a skip would wait the 1 h interval
                f.assertNotRunBefore(T0 + 2 * MINUTE + HOUR);
                f.assertCycle(T0 + 2 * MINUTE + HOUR, "/config,");
                f.assertNotRunBefore(T0 + 2 * MINUTE + 3 * HOUR);
                // an overflowed /add body is never sent
                Assert.assertEquals(TelemetryUploader.SendResult.FAILED, f.uploader.sendPreparedAdd());
                // an /add-ent body over the cap fails before any request
                f.execute("INSERT INTO telemetry_config SELECT '" + ID + "'::long256, true, '" + "v".repeat(400) + "', '2', '3', '4', '5', '6' FROM long_sequence(1)");
                f.assertCycle(f.clock.micros + HOUR, "");
            }
        });
    }

    @Test
    public void testFullCyclePayloadsAndSystemTablePrefixes() throws Exception {
        assertMemoryLeak(() -> {
            for (String prefix : new String[]{"__sys", "sys."}) {
                try (Fixture f = new Fixture(prefix, "OSS", 1024 * 1024, false)) {
                    f.insertInstanceRow();
                    f.execute("INSERT INTO \"" + f.walTable + "\" (created, rowCount, latency) VALUES "
                            + "('2026-01-02T03:10:00.000000Z', 1500, 2500.0), ('2026-01-02T03:20:00.000000Z', 600, 700.0), "
                            + "('2026-01-02T05:00:00.000000Z', 1000, 4200.0), ('2026-01-02T05:10:00.000000Z', 2100, 2500.0)");
                    f.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:00:00.000001Z', 100, 1), ('2026-01-02T04:21:00.000000Z', 101, 2), "
                            + "('2026-01-02T05:00:00.000000Z', 102, 3)");
                    final long h3 = micros("2026-01-02T03:00:00Z");
                    final long t1 = micros("2026-01-02T04:00:00.000001Z");
                    final long t2 = micros("2026-01-02T04:21:00Z");
                    final long h5 = micros("2026-01-02T05:00:00Z");
                    final long h6 = micros("2026-01-02T06:00:00Z");
                    // first cycle runs at 05:02: only complete hours (< 05:00) are sent, never the in-progress 05:00 hour
                    f.telemetryConfiguration.intervalMicros = 30 * MINUTE;
                    long t = f.runFirstCycle();
                    Assert.assertEquals(prefix, "/add-ent,/config,/add,", f.uploader.paths.toString());
                    // ceil(2100 / 1000) = 3 thousand rows, 2 transactions, max latency 2.5 s truncated to 2
                    TestUtils.assertEquals(
                            "{" + INSTANCE_FIELDS + ",\"releaseType\":\"OSS\",\"sender\":\"server\"}\n"
                                    + "{" + INSTANCE_FIELDS + "}\n"
                                    + ADD_COLUMNS
                                    + "[\"" + h3 + "\",1000,3],[\"" + h3 + "\",2000,2],[\"" + h3 + "\",3000,2],"
                                    + "[\"" + t1 + "\",100,1],[\"" + t2 + "\",101,2]"
                                    + ADD_TRAILER + "\n",
                            f.uploader.bodies
                    );
                    TestUtils.assertEquals("questdb-server/1.2.3|application/json\n", f.uploader.headers);

                    // more WAL rows land in hour 05:00 before it closes; a cycle still inside hour 05:00 sends nothing
                    f.execute("INSERT INTO \"" + f.walTable + "\" (created, rowCount, latency) VALUES ('2026-01-02T05:40:00.000000Z', 3000, 1200.0)");
                    f.telemetryConfiguration.intervalMicros = HOUR;
                    f.assertCycle(h5 + 59 * MINUTE, "");

                    // once hour 05:00 closes (at 06:59), the complete 05:00 bucket and exact-boundary 05:00 rows are sent once;
                    // rows at 06:00:00 are held for the next hour
                    f.execute("INSERT INTO \"" + f.walTable + "\" (created, rowCount, latency) VALUES ('2026-01-02T06:00:00.000000Z', 1200, 3500.0)");
                    f.execute("INSERT INTO telemetry VALUES ('2026-01-02T06:00:00.000000Z', 103, 4)");
                    t = h5 + 59 * MINUTE + HOUR;
                    f.assertCycle(t, "/add,");
                    TestUtils.assertEquals(
                            ADD_COLUMNS
                                    + "[\"" + h5 + "\",1000,7],[\"" + h5 + "\",2000,3],[\"" + h5 + "\",3000,4],"
                                    + "[\"" + h5 + "\",102,3]"
                                    + ADD_TRAILER + "\n",
                            f.uploader.bodies
                    );

                    // idle cycles never re-post the 05:00 bucket or move the cursor backwards
                    t += HOUR;
                    f.assertCycle(t, "/add,");
                    TestUtils.assertEquals(
                            ADD_COLUMNS
                                    + "[\"" + h6 + "\",1000,2],[\"" + h6 + "\",2000,1],[\"" + h6 + "\",3000,3],"
                                    + "[\"" + h6 + "\",103,4]"
                                    + ADD_TRAILER + "\n",
                            f.uploader.bodies
                    );
                    t += HOUR;
                    f.assertCycle(t, "");
                    t += HOUR;
                    f.assertCycle(t, "");

                    // refreshing /config with an hour bucket timestamp (05:00) or mid-hour event (06:00) advances past that hour
                    final ConsoleActivity console = f.engine.getConsoleActivity();
                    f.uploader.configReply = "{\"lastUpdated\":\"2026-01-02T06:00:00Z\"}";
                    t += 2 * HOUR;
                    f.recordDelivery(console, t - 2 * HOUR);
                    f.assertCycle(t, "/config,");
                    f.uploader.configReply = "{\"lastUpdated\":\"2026-01-02T05:00:00Z\"}";
                    t += 2 * HOUR;
                    f.recordDelivery(console, t - 2 * HOUR);
                    f.assertCycle(t, "/config,/add,");
                    TestUtils.assertEquals(
                            "{" + INSTANCE_FIELDS + "}\n"
                                    + ADD_COLUMNS
                                    + "[\"" + h6 + "\",1000,2],[\"" + h6 + "\",2000,1],[\"" + h6 + "\",3000,3],"
                                    + "[\"" + h6 + "\",103,4]"
                                    + ADD_TRAILER + "\n",
                            f.uploader.bodies
                    );
                }
            }
        });
    }

    @Test
    public void testLogSilenceAndUnexpectedError() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            capture.start();
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                final long queryErrorsBefore = f.engine.getMetrics().healthMetrics().queryErrorCounter();
                final String marker = "telemetry-send-log-silence-start";
                LOG.info().$(marker).$();
                capture.waitFor(marker);
                // an empty instance table, a normal cycle, then failures of every kind
                long t = f.runFirstCycle();
                Assert.assertEquals("", f.uploader.paths.toString());
                f.insertInstanceRow();
                t += HOUR;
                f.assertCycle(t, "/add-ent,/config,");
                f.uploader.status = 500;
                f.execute("INSERT INTO telemetry_config VALUES ('0x05'::long256, true, '1', '2', '3', '4', '5', '6')");
                t += HOUR;
                f.assertCycle(t, "/add-ent,");
                f.uploader.status = 200;
                f.uploader.configReply = "[]";
                t += HOUR;
                f.assertCycle(t, "/add-ent,/config,");
                f.execute("DROP TABLE telemetry");
                f.uploader.configReply = "{}";
                t += 2 * HOUR;
                f.assertCycle(t, "/config,");
                final String endMarker = "telemetry-send-log-silence-end";
                LOG.info().$(endMarker).$();
                capture.waitFor(endMarker);
                capture.assertLogged(marker);
                capture.assertNotLoggedREAfter(marker, " [IECA] i\\.q\\.(TelemetryReader|TelemetryUploader|TelemetrySendJob|g\\.e\\.QueryProgress)");
                Assert.assertEquals(queryErrorsBefore, f.engine.getMetrics().healthMetrics().queryErrorCounter());

                // an unexpected error is logged, stays inside the job and backs off: third failure, 4 h
                f.execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                f.uploader.toThrow = new RuntimeException("hook failure");
                t += HOUR;
                f.assertCycle(t, "/config,");
                capture.waitFor("unexpected error in telemetry send cycle");
                f.uploader.toThrow = null;
                f.assertNotRunBefore(t + 4 * HOUR);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testMonotonicSchedulingAcrossWallClockSteps() throws Exception {
        assertMemoryLeak(() -> {
            // Production constructor uses System::nanoTime so wall-clock steps never stall schedules or trigger early heartbeats
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.insertInstanceRow();
                f.telemetryConfiguration.firstDelayMinMicros = 0;
                f.telemetryConfiguration.firstDelayMaxMicros = 0;
                f.telemetryConfiguration.intervalMicros = 0;
                f.telemetryConfiguration.initialBackoffMicros = 0;
                f.telemetryConfiguration.maxBackoffMicros = 0;
                f.telemetryConfiguration.heartbeatMicros = 24 * HOUR;
                final HookUploader prodUploader = new HookUploader(f.telemetryConfiguration);
                try (TelemetrySendJob prodJob = new TelemetrySendJob(f.engine, "OSS", prodUploader)) {
                    Assert.assertTrue(prodJob.run());
                    Assert.assertEquals("/add-ent,/config,", prodUploader.paths.toString());

                    // Backward wall-clock step beyond the console window unblocks ConsoleActivity without stalling the job
                    final ConsoleActivity console = f.engine.getConsoleActivity();
                    f.recordDelivery(console, T0);
                    prodUploader.paths.clear();
                    f.clock.micros = T0 - 2 * HOUR;
                    Assert.assertTrue(prodJob.run());
                    Assert.assertEquals("/config,", prodUploader.paths.toString());

                    // Forward wall-clock jump past 24 h does not fire an early /add-ent heartbeat
                    prodUploader.paths.clear();
                    f.clock.micros = T0 + 48 * HOUR;
                    Assert.assertTrue(prodJob.run());
                    Assert.assertEquals("", prodUploader.paths.toString());

                    // Backward wall-clock step during failure backoff does not stall retries
                    f.recordDelivery(console, T0 - 10 * HOUR);
                    prodUploader.status = 500;
                    prodUploader.paths.clear();
                    Assert.assertTrue(prodJob.run());
                    Assert.assertEquals("/config,", prodUploader.paths.toString());
                    prodUploader.status = 200;
                    prodUploader.paths.clear();
                    f.clock.micros = T0 - 2 * HOUR;
                    Assert.assertTrue(prodJob.run());
                    Assert.assertEquals("/config,", prodUploader.paths.toString());
                }
            }

            // Deterministic monotonic clock: exact 1 ns boundaries under backward wall-clock steps,
            // console-window release, failure backoff, 24 h heartbeat, and cursor integrity
            final long[] monoNanos = {0L};
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false, () -> monoNanos[0])) {
                f.insertInstanceRow();
                f.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:10:00.000000Z', 100, 1), ('2026-01-02T05:10:00.000000Z', 101, 2)");
                final long t0410 = micros("2026-01-02T04:10:00Z");
                final long t0510 = micros("2026-01-02T05:10:00Z");
                final long firstCycleNanos = 2 * MINUTE * 1_000L;
                final long hourNanos = HOUR * 1_000L;

                // Cycle 1 at wall=05:02 sends the 04:10 row and advances cursorMicros to 05:00
                f.clock.micros = T0 + 2 * MINUTE;
                monoNanos[0] = firstCycleNanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = firstCycleNanos;
                f.uploader.paths.clear();
                f.uploader.bodies.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,/config,/add,", f.uploader.paths.toString());
                TestUtils.assertContains(f.uploader.bodies.toString(), "[\"" + t0410 + "\",100,1]");

                // Backward wall-clock step behind cursorMicros (03:02 < 05:00) keeps cursor intact
                f.clock.micros = T0 - 2 * HOUR + 2 * MINUTE;
                monoNanos[0] = firstCycleNanos + hourNanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = firstCycleNanos + hourNanos;
                f.uploader.paths.clear();
                f.uploader.bodies.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());

                // Advancing wall clock to 06:02 sends only the 05:10 row (cursor stayed at 05:00)
                f.clock.micros = T0 + HOUR + 2 * MINUTE;
                monoNanos[0] += hourNanos;
                f.uploader.paths.clear();
                f.uploader.bodies.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add,", f.uploader.paths.toString());
                TestUtils.assertEquals(ADD_COLUMNS + "[\"" + t0510 + "\",101,2]" + ADD_TRAILER + "\n", f.uploader.bodies);

                // Console window under backward wall-clock step: inside 75 m skips, beyond 75 m runs
                final ConsoleActivity console = f.engine.getConsoleActivity();
                f.recordDelivery(console, T0 + 2 * MINUTE);
                f.clock.micros = T0 - 28 * MINUTE;
                monoNanos[0] += hourNanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] += 1;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());

                f.clock.micros = T0 - 2 * HOUR + 2 * MINUTE;
                monoNanos[0] += hourNanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] += 1;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/config,", f.uploader.paths.toString());

                // Failure backoff under backward wall-clock step waits exact monotonic backoff
                f.uploader.status = 500;
                f.recordDelivery(console, T0 - 10 * HOUR);
                monoNanos[0] += hourNanos;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/config,", f.uploader.paths.toString());
                f.uploader.status = 200;
                f.clock.micros = T0 - 5 * HOUR;
                monoNanos[0] += hourNanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] += 1;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/config,", f.uploader.paths.toString());

                // 24 h /add-ent heartbeat fires on exact monotonic nanosecond even 100 h behind wall time
                f.clock.micros = T0 - 100 * HOUR;
                f.telemetryConfiguration.intervalMicros = 0;
                final long heartbeatDueNanos = firstCycleNanos + 24 * hourNanos;
                monoNanos[0] = heartbeatDueNanos - 1;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());
                monoNanos[0] = heartbeatDueNanos;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());
            }

            // First-delay wraparound across Long.MAX_VALUE -> Long.MIN_VALUE
            monoNanos[0] = Long.MAX_VALUE - 60_000_000_000L;
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false, () -> monoNanos[0])) {
                f.insertInstanceRow();
                final long firstDeadline = monoNanos[0] + 2 * MINUTE * 1_000L;
                Assert.assertTrue(firstDeadline < 0);
                monoNanos[0] = Long.MAX_VALUE;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = Long.MIN_VALUE;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = firstDeadline - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = firstDeadline;
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());
            }

            // Normal-interval and 24 h heartbeat wraparound across Long.MAX_VALUE -> Long.MIN_VALUE
            monoNanos[0] = Long.MAX_VALUE - 3 * 60_000_000_000L;
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false, () -> monoNanos[0])) {
                f.insertInstanceRow();
                final long cycle1Nanos = Long.MAX_VALUE - 60_000_000_000L;
                monoNanos[0] = cycle1Nanos;
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());

                // 1 h interval wraps from positive cycle1Nanos to negative
                final long cycle2Nanos = cycle1Nanos + HOUR * 1_000L;
                Assert.assertTrue(cycle2Nanos < 0);
                monoNanos[0] = Long.MAX_VALUE;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = cycle2Nanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = cycle2Nanos;
                f.telemetryConfiguration.intervalMicros = 0;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());

                // 24 h heartbeat crosses Long.MAX_VALUE -> Long.MIN_VALUE
                final long heartbeatNanos = cycle1Nanos + 24 * HOUR * 1_000L;
                Assert.assertTrue(heartbeatNanos < 0);
                monoNanos[0] = heartbeatNanos - 1;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());
                monoNanos[0] = heartbeatNanos;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());
            }

            // microsToNanos boundary values: non-positive clamping, 1 us, MAX_MICROS, MAX_MICROS + 1, and saturation
            final long maxUnclampedMicros = Long.MAX_VALUE / 1_000L;
            monoNanos[0] = 0L;
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false, () -> monoNanos[0])) {
                f.insertInstanceRow();
                monoNanos[0] = 2 * MINUTE * 1_000L;
                Assert.assertTrue(f.job.run());

                // Non-positive intervals clamp to 0 ns (including values whose * 1_000L would overflow positive)
                for (long nonPositive : new long[]{Long.MIN_VALUE, Long.MIN_VALUE + 1, -(maxUnclampedMicros + 1), -1L, 0L}) {
                    f.telemetryConfiguration.intervalMicros = nonPositive;
                    monoNanos[0] += HOUR * 1_000L;
                    Assert.assertTrue(f.job.run());
                    monoNanos[0] -= 1;
                    Assert.assertFalse("non-positive interval " + nonPositive + " must clamp to 0 ns", f.job.run());
                    monoNanos[0] += 1;
                    Assert.assertTrue("non-positive interval " + nonPositive + " must be immediately due", f.job.run());
                }

                // Exact 1 us -> 1_000 ns
                f.telemetryConfiguration.intervalMicros = 1L;
                Assert.assertTrue(f.job.run());
                monoNanos[0] += 999L;
                Assert.assertFalse(f.job.run());
                monoNanos[0] += 1L;

                // Exact Long.MAX_VALUE / 1_000L does not saturate
                final long baseBeforeMax = monoNanos[0];
                f.telemetryConfiguration.intervalMicros = maxUnclampedMicros;
                Assert.assertTrue(f.job.run());
                final long exactMaxNanos = maxUnclampedMicros * 1_000L;
                monoNanos[0] = baseBeforeMax + exactMaxNanos - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = baseBeforeMax + exactMaxNanos;

                // First saturating value (Long.MAX_VALUE / 1_000L + 1) clamps to Long.MAX_VALUE ns
                final long baseBeforeOverflow = monoNanos[0];
                f.telemetryConfiguration.intervalMicros = maxUnclampedMicros + 1;
                Assert.assertTrue(f.job.run());
                monoNanos[0] = baseBeforeOverflow + Long.MAX_VALUE - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = baseBeforeOverflow + Long.MAX_VALUE;

                // Establish a fresh /add-ent timestamp, then test Long.MAX_VALUE heartbeat saturation
                f.telemetryConfiguration.intervalMicros = 0;
                f.telemetryConfiguration.heartbeatMicros = 0;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());

                // Heartbeat saturation at Long.MAX_VALUE micros -> Long.MAX_VALUE ns;
                // evaluating at positive Long.MAX_VALUE while heartbeatBase + Long.MAX_VALUE < 0 pins signed subtraction
                final long heartbeatBase = monoNanos[0];
                f.telemetryConfiguration.heartbeatMicros = Long.MAX_VALUE;
                monoNanos[0] = Long.MAX_VALUE;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());
                monoNanos[0] = heartbeatBase + Long.MAX_VALUE - 1;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("", f.uploader.paths.toString());
                monoNanos[0] = heartbeatBase + Long.MAX_VALUE;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());

                // Negative heartbeat clamps to 0 ns (including overflowing negative values)
                for (long nonPositive : new long[]{-(maxUnclampedMicros + 1), -10L}) {
                    f.telemetryConfiguration.heartbeatMicros = nonPositive;
                    f.uploader.paths.clear();
                    Assert.assertTrue(f.job.run());
                    Assert.assertEquals("/add-ent,", f.uploader.paths.toString());
                }

                // failCycle saturates Retry-After and maxBackoff at Long.MAX_VALUE ns
                f.telemetryConfiguration.heartbeatMicros = Long.MAX_VALUE;
                f.telemetryConfiguration.maxBackoffMicros = Long.MAX_VALUE;
                f.uploader.status = 429;
                f.uploader.retryAfterMillis = Long.MAX_VALUE;
                f.recordDelivery(f.engine.getConsoleActivity(), T0 - 10 * HOUR);
                final long failBase = monoNanos[0];
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/config,", f.uploader.paths.toString());
                f.uploader.status = 200;
                f.uploader.retryAfterMillis = -1;
                monoNanos[0] = failBase + Long.MAX_VALUE - 1;
                Assert.assertFalse(f.job.run());
                monoNanos[0] = failBase + Long.MAX_VALUE;
                f.uploader.paths.clear();
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());
            }
        });
    }

    @Test
    public void testReaderInstanceAndUsageEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("sys.", "OSS", 1024 * 1024, false)) {
                final TelemetryReader reader = new TelemetryReader(f.engine, 10_000);
                try {
                    final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                    final TelemetryReader.InstanceRow copy = new TelemetryReader.InstanceRow();
                    Assert.assertEquals(TelemetryReader.ReadStatus.EMPTY, reader.readInstanceConfig(row));
                    f.insertInstanceRow();
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readInstanceConfig(row));
                    Assert.assertTrue(row.isEnabled);
                    TestUtils.assertEquals("9.9.9", row.getVersion());
                    Assert.assertNull(row.getPackageName());
                    TestUtils.assertEquals("", row.getInstanceName());
                    TestUtils.assertEquals("q\"b\\s\t", row.getInstanceType());
                    TestUtils.assertEquals("caf\u00e9 \uD83D\uDE80", row.getInstanceDesc());
                    copy.copyFrom(row);
                    copy.copyFrom(copy);
                    Assert.assertTrue(copy.equalsRow(row));
                    // the latest row has a NULL id
                    f.execute("INSERT INTO telemetry_config VALUES (NULL, true, '1', '2', '3', '4', '5', '6')");
                    Assert.assertEquals(TelemetryReader.ReadStatus.EMPTY, reader.readInstanceConfig(row));
                    Assert.assertNull(row.getVersion());
                    Assert.assertFalse(row.equalsRow(copy));

                    // clamping before the SHORT cast; each case is one hour of WAL rows
                    final long h0 = micros("2026-01-01T00:00:00Z");
                    final StringSink wal = new StringSink();
                    // rowCount, count, latency per hour -> expected 1000, 2000, 3000 values
                    final Object[][] hours = {
                            {50_000_000L, 1, 40_000_000f, 32_767, 1, 32_767},
                            {32_767_000L, 1, 32_767_900f, 32_767, 1, 32_767},
                            {32_767_001L, 1, 1999f, 32_767, 1, 1},
                            {1L, 1, 0f, 1, 1, 0},
                            {1001L, 1, -5000f, 2, 1, 32_767},
                            {1000L, 1, 999f, 1, 1, 0},
                            {1L, 70_000, 0f, 70, 32_767, 0},
                            {1L, 32_767, 0f, 33, 32_767, 0},
                    };
                    for (int i = 0; i < hours.length; i++) {
                        final Object[] h = hours[i];
                        f.execute("INSERT INTO \"" + f.walTable + "\" (created, rowCount, latency) SELECT " + (h0 + i * HOUR) + "::timestamp + x, "
                                + h[0] + ", " + h[2] + "::float FROM long_sequence(" + h[1] + ")");
                    }
                    // rows that never count: rowCount 0 and -1
                    f.execute("INSERT INTO \"" + f.walTable + "\" (created, rowCount, latency) VALUES (" + (h0 + 20 * HOUR) + "::timestamp, 0, 1.0), (" + (h0 + 20 * HOUR + 1) + "::timestamp, -1, 1.0)");
                    for (int i = 0; i < hours.length; i++) {
                        for (int code = 1000; code <= 3000; code += 1000) {
                            wal.put(h0 + i * HOUR).put(',').put(code).put(',').put((int) hours[i][2 + code / 1000]).put('\n');
                        }
                    }
                    // Read the oldest raw rows and one lookahead row to detect a cut hour.
                    final long tel0 = micros("2026-01-02T00:00:00Z");
                    f.execute("INSERT INTO telemetry SELECT " + tel0 + "::timestamp + x, (x % 3 - 1)::short, (-32768)::short FROM long_sequence(10050)");
                    final StringSink expected = new StringSink();
                    expected.put(wal);
                    for (long x = 1; x <= 10_001; x++) {
                        expected.put(tel0 + x).put(',').put(x % 3 - 1).put(',').put(Short.MIN_VALUE).put('\n');
                    }
                    final StringSink actual = new StringSink();
                    final TelemetryReader.UsageRowSink collect = (created, code, value) -> {
                        actual.put(created).put(',').put(code).put(',').put(value).put('\n');
                        return true;
                    };
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    TestUtils.assertEquals(expected, actual);
                    // Long.MIN_VALUE behaves as "no cursor"
                    actual.clear();
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readUsageRows(Long.MIN_VALUE, Long.MAX_VALUE, collect));
                    TestUtils.assertEquals(expected, actual);
                    // half-open [fromMicros, toMicros) bounds: inclusive lower, exclusive upper
                    actual.clear();
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readUsageRows(tel0 + 10_049, tel0 + 10_050, collect));
                    TestUtils.assertEquals((tel0 + 10_049) + ",1,-32768\n", actual);
                    Assert.assertEquals(TelemetryReader.ReadStatus.EMPTY, reader.readUsageRows(tel0 + 10_050, tel0 + 10_050, collect));
                    Assert.assertEquals(TelemetryReader.ReadStatus.EMPTY, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MIN_VALUE, collect));
                    Assert.assertEquals(TelemetryReader.ReadStatus.EMPTY, reader.readUsageRows(Long.MAX_VALUE, Long.MAX_VALUE, collect));

                    // a sink that stops early or throws leaves no reader open
                    final int[] count = {0};
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, (c, k, v) -> ++count[0] < 3));
                    Assert.assertEquals(3, count[0]);
                    Assert.assertEquals(0, f.engine.getBusyReaderCount());
                    try {
                        reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, (c, k, v) -> {
                            throw new IllegalStateException("sink failure");
                        });
                        Assert.fail();
                    } catch (IllegalStateException e) {
                        TestUtils.assertContains(e.getMessage(), "sink failure");
                    }
                    Assert.assertEquals(0, f.engine.getBusyReaderCount());

                    // dropped and recreated tables skip, then recover
                    f.execute("DROP TABLE telemetry_config");
                    Assert.assertEquals(TelemetryReader.ReadStatus.TABLE_UNAVAILABLE, reader.readInstanceConfig(row));
                    Assert.assertNull(row.getVersion());
                    f.createInstanceTable();
                    f.insertInstanceRow();
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readInstanceConfig(row));
                    f.execute("DROP TABLE telemetry");
                    f.execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                    Assert.assertEquals(TelemetryReader.ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    actual.clear();
                    Assert.assertEquals(TelemetryReader.ReadStatus.OK, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    TestUtils.assertEquals(wal, actual);
                    Assert.assertEquals(0, f.engine.getBusyReaderCount());
                    reader.closeCursors();
                    reader.closeCursors();
                } finally {
                    reader.close();
                    reader.close();
                }

                // a query that runs past the timeout fails, an engine that closes aborts
                final long[] millis = {0};
                final MillisecondClock stepClock = () -> millis[0] += 20_000;
                try (TelemetryReader slow = new TelemetryReader(f.engine, 10_000, stepClock)) {
                    Assert.assertEquals(TelemetryReader.ReadStatus.TIMED_OUT, slow.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, (c, k, v) -> true));
                    Assert.assertEquals(0, f.engine.getBusyReaderCount());
                    f.engine.signalClose();
                    Assert.assertEquals(TelemetryReader.ReadStatus.CLOSING, slow.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, (c, k, v) -> true));
                }
            }
        });
    }

    @Test
    public void testReaderTimeoutClosingAndJobLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                // the production constructor seeds its own schedule on monotonic time and owns the uploader
                try (TelemetrySendJob seeded = new TelemetrySendJob(f.engine, "OSS", new HookUploader(f.telemetryConfiguration))) {
                    f.clock.micros = T0 + 10 * HOUR;
                    Assert.assertFalse(seeded.run());
                }
                f.clock.micros = T0;
                f.insertInstanceRow();
                f.execute("INSERT INTO telemetry SELECT '2026-01-02T04:00:00.000000Z'::timestamp + x, 7, 1 FROM long_sequence(10000)");
                // the usage query runs past its timeout: the cycle fails and backs off 1 h
                f.uploader.onConfig = () -> f.circuitBreakerStepMillis[0] = 20_000;
                long t = f.runFirstCycle();
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());
                // a second timeout doubles the backoff to 2 h, where a skip would wait the 1 h interval
                f.circuitBreakerStepMillis[0] = 0;
                t += HOUR;
                f.assertNotRunBefore(t);
                f.assertCycle(t, "/config,");
                f.uploader.onConfig = null;
                f.circuitBreakerStepMillis[0] = 0;
                t += 2 * HOUR;
                f.assertNotRunBefore(t);
                f.assertCycle(t, "/config,/add,");

                // an assertion error from inside the cycle reaches the caller
                f.uploader.toThrow = new AssertionError("hook assertion");
                f.execute("INSERT INTO telemetry VALUES ('2026-01-02T08:00:00.000000Z', 7, 1)");
                t += HOUR;
                f.clock.micros = t;
                try {
                    f.job.run();
                    Assert.fail();
                } catch (AssertionError e) {
                    Assert.assertEquals("hook assertion", e.getMessage());
                }
                f.uploader.toThrow = null;

                // the engine starts closing during /config: the usage read aborts and nothing is scheduled
                f.uploader.status = 500;
                f.execute("INSERT INTO telemetry_config VALUES ('0x05'::long256, true, '1', '2', '3', '4', '5', '6')");
                f.uploader.paths.clear();
                f.clock.micros = t + 24 * HOUR;
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,", f.uploader.paths.toString());
                f.uploader.status = 200;
                f.uploader.onConfig = f.engine::signalClose;
                f.uploader.paths.clear();
                f.clock.micros = t + 25 * HOUR;
                Assert.assertTrue(f.job.run());
                Assert.assertEquals("/add-ent,/config,", f.uploader.paths.toString());
                Assert.assertEquals(0, f.engine.getBusyReaderCount());
                // a closing engine and a closed job do not run
                f.clock.micros = t + 100 * HOUR;
                Assert.assertFalse(f.job.run());
                f.job.close();
                f.job.close();
                f.uploader.close();
                f.uploader.disconnect();
                Assert.assertFalse(f.job.run());
            }
        });
    }

    @Test
    public void testScheduleFirstDelayAndInterval() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, true)) {
                f.insertInstanceRow();
                // the first cycle runs in [2 min, 5 min], then every 60 min +/- 5 min
                f.assertNotRunBefore(T0 + 2 * MINUTE);
                long t = f.runWhenDue(T0 + 2 * MINUTE - 1);
                Assert.assertTrue(t <= T0 + 5 * MINUTE);
                for (int i = 0; i < 20; i++) {
                    f.assertNotRunBefore(t + 55 * MINUTE);
                    final long next = f.runWhenDue(t + 55 * MINUTE - 1);
                    Assert.assertTrue(next <= t + 65 * MINUTE);
                    t = next;
                }
            }
        });
    }

    @Test
    public void testZeroHeapAllocationSteadyState() throws Exception {
        assertMemoryLeak(() -> {
            try (Fixture f = new Fixture("__sys", "OSS", 1024 * 1024, false)) {
                f.uploader.isRecording = false;
                f.insertInstanceRow();
                f.execute("INSERT INTO \"" + f.walTable + "\" (created, rowCount, latency) VALUES ('2026-01-02T03:10:00.000000Z', 1500, 2500.0)");
                f.execute("INSERT INTO telemetry VALUES ('2026-01-02T04:00:00.000001Z', 100, 1)");
                // every cycle sends all three requests: the heartbeat is always due, a fresh
                // delivery report forces /config, and /config answers with no cursor
                f.uploader.configReply = "{\"lastUpdated\":null}";
                f.telemetryConfiguration.heartbeatMicros = 0;
                final ConsoleActivity console = f.engine.getConsoleActivity();
                long t = f.runFirstCycle();
                for (int i = 0; i < 10; i++) {
                    t += 2 * HOUR;
                    f.recordDelivery(console, t - 3 * HOUR);
                    f.clock.micros = t;
                    Assert.assertTrue(f.job.run());
                }
                final int requestsBefore = f.uploader.requestCount;
                // minimum over rounds: a one-off C2 deoptimization can materialize scalar-replaced objects in any round
                long minAllocated = Long.MAX_VALUE;
                try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                    final com.sun.management.ThreadMXBean bean = scope.getBean();
                    for (int round = 0; round < 5; round++) {
                        t += 2 * HOUR;
                        f.recordDelivery(console, t - 3 * HOUR);
                        f.clock.micros = t;
                        final long before = bean.getCurrentThreadAllocatedBytes();
                        final boolean ran = f.job.run();
                        minAllocated = Math.min(minAllocated, bean.getCurrentThreadAllocatedBytes() - before);
                        Assert.assertTrue(ran);
                    }
                }
                Assert.assertEquals(15, f.uploader.requestCount - requestsBefore);
                Assert.assertEquals(0, minAllocated);
            }
        });
    }

    private static long micros(String iso) {
        final Instant instant = OffsetDateTime.parse(iso).toInstant();
        return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1_000;
    }

    private static class Fixture implements QuietCloseable {
        // the circuit breaker clock moves by circuitBreakerStepMillis on every read
        final long[] circuitBreakerStepMillis = {0};
        final MutableClock clock = new MutableClock();
        final CairoEngine engine;
        final TelemetrySendJob job;
        final SendConfiguration telemetryConfiguration;
        final HookUploader uploader;
        final String walTable;
        // the test's own SQL stays out of the log, so log-silence checks see only the sender
        private final SqlExecutionContext quietContext;

        Fixture(String prefix, String releaseType, int maxRequestBodyBytes, boolean isRandomSchedule) throws Exception {
            this(prefix, releaseType, maxRequestBodyBytes, isRandomSchedule, null);
        }

        Fixture(
                String prefix,
                String releaseType,
                int maxRequestBodyBytes,
                boolean isRandomSchedule,
                @Nullable LongSupplier monotonicNanos
        ) throws Exception {
            clock.micros = T0;
            telemetryConfiguration = new SendConfiguration(maxRequestBodyBytes, isRandomSchedule);
            walTable = prefix + "telemetry_wal";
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
                public @NotNull CharSequence getSystemTableNamePrefix() {
                    return prefix;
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
            quietContext = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public boolean shouldLogSql() {
                    return false;
                }
            }.with(AllowAllSecurityContext.INSTANCE);
            final long[] circuitBreakerMillis = {0};
            final MillisecondClock circuitBreakerClock = () -> circuitBreakerMillis[0] += circuitBreakerStepMillis[0];
            final LongSupplier nanoClock = monotonicNanos != null ? monotonicNanos : () -> clock.micros * 1_000L;
            HookUploader localUploader = null;
            try {
                createInstanceTable();
                execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE \"" + walTable + "\" (created TIMESTAMP, event SHORT, tableId INT, walId INT, seqTxn LONG, rowCount LONG, "
                        + "physicalRowCount LONG, latency FLOAT, minTimestamp TIMESTAMP, maxTimestamp TIMESTAMP) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                localUploader = new HookUploader(telemetryConfiguration);
                job = new TelemetrySendJob(engine, releaseType, localUploader, TestUtils.generateRandom(LOG), circuitBreakerClock, nanoClock);
                uploader = localUploader;
            } catch (Throwable th) {
                Misc.free(localUploader);
                engine.close();
                throw th;
            }
        }

        @Override
        public void close() {
            Misc.free(job);
            // tests that share a database root build fixtures one after another
            if (!engine.isClosing()) {
                try {
                    execute("DROP TABLE IF EXISTS telemetry_config");
                    execute("DROP TABLE IF EXISTS telemetry");
                    execute("DROP TABLE IF EXISTS \"" + walTable + "\"");
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }
            engine.close();
        }

        void assertCycle(long atMicros, String expectedPaths) {
            runAt(atMicros);
            Assert.assertEquals(expectedPaths, uploader.paths.toString());
            Assert.assertEquals(0, engine.getBusyReaderCount());
        }

        void assertNotRunBefore(long atMicros) {
            clock.micros = atMicros - 1;
            Assert.assertFalse(job.run());
        }

        void createInstanceTable() throws Exception {
            execute("CREATE TABLE telemetry_config (id LONG256, enabled BOOLEAN, version SYMBOL, os SYMBOL, package SYMBOL, "
                    + "instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)");
        }

        void execute(String sql) throws Exception {
            engine.execute(sql, quietContext);
        }

        void insertInstanceRow() throws Exception {
            execute("INSERT INTO telemetry_config VALUES ('" + ID + "'::long256, true, '9.9.9', 'Linux', NULL, '', 'q\"b\\s\t', 'caf\u00e9 \uD83D\uDE80')");
        }

        void recordDelivery(ConsoleActivity console, long atMicros) {
            final long saved = clock.micros;
            clock.micros = atMicros;
            console.recordDelivery();
            clock.micros = saved;
        }

        void runAt(long atMicros) {
            uploader.paths.clear();
            uploader.bodies.clear();
            clock.micros = atMicros;
            Assert.assertTrue(job.run());
        }

        // the fixture schedule is exact: first cycle 2 min after start, then every 60 min
        long runFirstCycle() {
            assertNotRunBefore(T0 + 2 * MINUTE);
            runAt(T0 + 2 * MINUTE);
            return T0 + 2 * MINUTE;
        }

        long runWhenDue(long fromMicros) {
            for (long t = fromMicros + 1_000_000L; t < fromMicros + 2 * HOUR; t += 1_000_000L) {
                clock.micros = t;
                if (job.run()) {
                    return t;
                }
            }
            Assert.fail("no cycle within 2 h");
            return -1;
        }
    }

    private static class HookUploader extends TelemetryUploader {
        final StringSink bodies = new StringSink();
        final StringSink headers = new StringSink();
        final StringSink paths = new StringSink();
        @Nullable Runnable beforeReread;
        String configReply = "{\"lastUpdated\":\"2026-01-01T00:00:00Z\"}";
        @Nullable String failPath;
        boolean isRecording = true;
        @Nullable Runnable onAdd;
        int requestCount;
        long retryAfterMillis = -1;
        int status = 200;
        @Nullable Runnable onConfig;
        @Nullable Throwable toThrow;

        HookUploader(TelemetryConfiguration configuration) throws Exception {
            super(TelemetryEndpoint.parse("http://127.0.0.1:9"), configuration, "1.2.3", () -> false);
        }

        @Override
        public void beginAddBody(@NotNull TelemetryReader.InstanceRow row) {
            if (beforeReread != null && hasMoreUsage()) {
                beforeReread.run();
                beforeReread = null;
            }
            super.beginAddBody(row);
        }

        @Override
        protected void executeRequest(
                @NotNull CharSequence method,
                @NotNull CharSequence path,
                @NotNull CharSequence userAgent,
                @NotNull CharSequence contentType,
                @NotNull DirectUtf8Sequence body,
                @NotNull TelemetryUploader.Reply reply
        ) {
            requestCount++;
            if (isRecording) {
                paths.put(path).put(',');
                Utf8s.utf8ToUtf16(body.ptr(), body.ptr() + body.size(), bodies);
                bodies.put('\n');
                if (headers.length() == 0) {
                    headers.put(userAgent).put('|').put(contentType).put('\n');
                }
            }
            if (toThrow instanceof RuntimeException e) {
                throw e;
            }
            if (toThrow instanceof Error e) {
                throw e;
            }
            if (onConfig != null && Chars.endsWith(path, "/config")) {
                onConfig.run();
            }
            if (onAdd != null && Chars.endsWith(path, "/add")) {
                onAdd.run();
            }
            reply.statusCode = failPath != null && Chars.endsWith(path, failPath) ? 500 : status;
            reply.retryAfterMillis = retryAfterMillis;
            if (Chars.endsWith(path, "/config")) {
                reply.body.putAscii(configReply);
            }
        }
    }

    private static class MutableClock implements MicrosecondClock {
        long micros;

        @Override
        public long getTicks() {
            return micros;
        }
    }

    private static class SendConfiguration extends DefaultTelemetryConfiguration {
        private final boolean isRandomSchedule;
        private final int maxRequestBodyBytes;
        long firstDelayMaxMicros;
        long firstDelayMinMicros = 2 * MINUTE;
        long heartbeatMicros = 24 * HOUR;
        long initialBackoffMicros = HOUR;
        long intervalMicros = HOUR;
        boolean isEnabled = true;
        long maxBackoffMicros = 24 * HOUR;

        SendConfiguration(int maxRequestBodyBytes, boolean isRandomSchedule) {
            this.maxRequestBodyBytes = maxRequestBodyBytes;
            this.isRandomSchedule = isRandomSchedule;
            this.firstDelayMaxMicros = isRandomSchedule ? 5 * MINUTE : 2 * MINUTE;
        }

        @Override
        public boolean getEnabled() {
            return isEnabled;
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
        public long getSendHeartbeatIntervalMicros() {
            return heartbeatMicros;
        }

        @Override
        public long getSendInitialBackoffMicros() {
            return initialBackoffMicros;
        }

        @Override
        public long getSendIntervalJitterMicros() {
            return isRandomSchedule ? 5 * MINUTE : 0;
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
    }
}
