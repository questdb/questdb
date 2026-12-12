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

import io.questdb.TelemetryReader;
import io.questdb.TelemetryReader.ReadStatus;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.Long256Impl;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

public class TelemetryReaderTest extends AbstractCairoTest {
    private static final String CONFIG_COLUMNS = "id LONG256, enabled BOOLEAN, version SYMBOL, os SYMBOL, package SYMBOL, "
            + "instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL";
    private static final String INSERT_CONFIG_ROW = "INSERT INTO telemetry_config VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 't', 'd')";

    @Test
    public void testCriticalReadFailurePropagates() throws Exception {
        final AtomicBoolean isFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isFailing.get() && Utf8s.containsAscii(name, "telemetry_config") && Utf8s.endsWithAscii(name, "version.d")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE telemetry_config (" + CONFIG_COLUMNS + ")");
            execute(INSERT_CONFIG_ROW);
            try (TelemetryReader reader = new TelemetryReader(engine, 10_000)) {
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                engine.releaseAllReaders();
                isFailing.set(true);
                try {
                    reader.readInstanceConfig(row);
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCritical());
                    TestUtils.assertContains(e.getFlyweightMessage(), "version.d");
                }
                Assert.assertNull(row.getVersion());
                Assert.assertEquals(0, engine.getBusyReaderCount());
                isFailing.set(false);
                Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row));
                TestUtils.assertEquals("9.9.9", row.getVersion());
            }
        });
    }

    @Test
    public void testInstanceTableChangesAndContext() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE telemetry_config (" + CONFIG_COLUMNS + ")");
            execute(INSERT_CONFIG_ROW);
            try (TelemetryReader reader = new TelemetryReader(engine, 10_000)) {
                // the reader neither logs its SQL nor counts as a user query for view auditing
                Assert.assertTrue(reader.getExecutionContext().isBackgroundJob());
                Assert.assertFalse(reader.getExecutionContext().shouldLogSql());

                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                // each step runs its statements, then reads once; the last element is the expected status
                final Object[][] steps = {
                        {ReadStatus.OK},
                        {"TRUNCATE TABLE telemetry_config", ReadStatus.EMPTY},
                        {INSERT_CONFIG_ROW, ReadStatus.OK},
                        // the cached plan is out of date, the next read recompiles
                        {"ALTER TABLE telemetry_config ADD COLUMN extra INT", ReadStatus.TABLE_UNAVAILABLE},
                        {ReadStatus.OK},
                        // out of date first, then the SELECT list names a missing column
                        {"ALTER TABLE telemetry_config DROP COLUMN package", ReadStatus.TABLE_UNAVAILABLE},
                        {ReadStatus.TABLE_UNAVAILABLE},
                        {"DROP TABLE telemetry_config", ReadStatus.TABLE_UNAVAILABLE},
                        // wrong column types
                        {"CREATE TABLE telemetry_config (id INT, enabled BOOLEAN, version SYMBOL, os SYMBOL, package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)",
                                "INSERT INTO telemetry_config (id, enabled) VALUES (1, true)", ReadStatus.TABLE_UNAVAILABLE},
                        {"DROP TABLE telemetry_config",
                                "CREATE TABLE telemetry_config (id LONG256, enabled INT, version SYMBOL, os SYMBOL, package SYMBOL, instance_name SYMBOL, instance_type SYMBOL, instance_desc SYMBOL)",
                                ReadStatus.TABLE_UNAVAILABLE},
                        {"DROP TABLE telemetry_config",
                                "CREATE TABLE telemetry_config (id LONG256, enabled BOOLEAN, version SYMBOL, os SYMBOL, package SYMBOL, instance_name SYMBOL, instance_type STRING, instance_desc SYMBOL)",
                                ReadStatus.TABLE_UNAVAILABLE},
                        // NOCACHE symbols read the same as cached ones
                        {"DROP TABLE telemetry_config",
                                "CREATE TABLE telemetry_config (id LONG256, enabled BOOLEAN, version SYMBOL NOCACHE, os SYMBOL NOCACHE, package SYMBOL NOCACHE, "
                                        + "instance_name SYMBOL NOCACHE, instance_type SYMBOL NOCACHE, instance_desc SYMBOL NOCACHE)",
                                INSERT_CONFIG_ROW, ReadStatus.OK},
                };
                for (int i = 0; i < steps.length; i++) {
                    final Object[] step = steps[i];
                    for (int j = 0; j < step.length - 1; j++) {
                        execute((String) step[j]);
                    }
                    final ReadStatus expected = (ReadStatus) step[step.length - 1];
                    Assert.assertEquals("step " + i, expected, reader.readInstanceConfig(row));
                    Assert.assertEquals("step " + i, 0, engine.getBusyReaderCount());
                    if (expected == ReadStatus.OK) {
                        Assert.assertEquals("step " + i, 1, row.id.getLong0());
                        Assert.assertTrue("step " + i, row.isEnabled);
                        TestUtils.assertEquals("9.9.9", row.getVersion());
                        TestUtils.assertEquals("Linux", row.getOs());
                        Assert.assertNull(row.getPackageName());
                        TestUtils.assertEquals("", row.getInstanceName());
                        TestUtils.assertEquals("t", row.getInstanceType());
                        TestUtils.assertEquals("d", row.getInstanceDesc());
                    } else {
                        assertCleared(row);
                    }
                }

                engine.setClosing(true);
                try {
                    Assert.assertEquals(ReadStatus.CLOSING, reader.readInstanceConfig(row));
                    assertCleared(row);
                } finally {
                    engine.setClosing(false);
                }
            }
        });
    }

    @Test
    public void testUsageFailuresTimeoutAndClosing() throws Exception {
        assertMemoryLeak(() -> {
            final String walTable = engine.getConfiguration().getSystemTableNamePrefix() + "telemetry_wal";
            execute("CREATE TABLE \"" + walTable + "\" (created TIMESTAMP, event SHORT, tableId INT, walId INT, seqTxn LONG, rowCount LONG, "
                    + "physicalRowCount LONG, latency FLOAT, minTimestamp TIMESTAMP, maxTimestamp TIMESTAMP) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO telemetry VALUES (1_000_000::timestamp, 1, 2), (2_000_000::timestamp, 3, 4), (3_000_000::timestamp, 5, 6)");
            final String allRows = "1000000,1,2\n2000000,3,4\n3000000,5,6\n";
            final StringSink actual = new StringSink();
            final TelemetryReader.UsageRowSink collect = (created, code, value) -> {
                actual.put(created).put(',').put(code).put(',').put(value).put('\n');
                return true;
            };

            // the first clock read starts the timer, later reads see the elapsed millis
            final long[] elapsed = {0};
            final int[] clockReads = {0};
            final boolean[] isClosingOnTimeout = {false};
            final MillisecondClock clock = () -> {
                if (clockReads[0]++ == 0) {
                    return 0;
                }
                if (isClosingOnTimeout[0]) {
                    engine.setClosing(true);
                }
                return elapsed[0];
            };
            try (TelemetryReader reader = new TelemetryReader(engine, 10_000, clock)) {
                // a query at the timeout passes, one millisecond past it fails, and the cached plan still works
                final Object[][] timeouts = {
                        {10_000L, ReadStatus.OK, allRows},
                        {10_001L, ReadStatus.TIMED_OUT, ""},
                        {0L, ReadStatus.OK, allRows},
                };
                for (Object[] t : timeouts) {
                    elapsed[0] = (Long) t[0];
                    clockReads[0] = 0;
                    actual.clear();
                    Assert.assertEquals(t[0].toString(), t[1], reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    TestUtils.assertEquals((String) t[2], actual);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }

                // closing wins over a timeout that trips at the same time
                elapsed[0] = 20_000;
                clockReads[0] = 0;
                isClosingOnTimeout[0] = true;
                try {
                    Assert.assertEquals(ReadStatus.CLOSING, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                } finally {
                    isClosingOnTimeout[0] = false;
                    engine.setClosing(false);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());

                // closing while the rows stream stops the scan
                elapsed[0] = 0;
                clockReads[0] = 0;
                final int[] rowCount = {0};
                try {
                    Assert.assertEquals(ReadStatus.CLOSING, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, (c, k, v) -> {
                        rowCount[0]++;
                        engine.setClosing(true);
                        return true;
                    }));
                } finally {
                    engine.setClosing(false);
                }
                Assert.assertEquals(1, rowCount[0]);
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }

            try (TelemetryReader reader = new TelemetryReader(engine, 10_000)) {
                final TableToken token = engine.verifyTableName("telemetry");
                // failures raised while rows stream: busy and missing tables skip the cycle, others propagate
                final CairoException[] failures = {
                        EntryLockedException.instance("test"),
                        EntryUnavailableException.instance("test"),
                        CairoException.tableDoesNotExist("telemetry"),
                        CairoException.tableDropped(token),
                        CairoException.tableSuspended(token),
                        CairoException.critical(0).put("test critical"),
                        CairoException.nonCritical().put("test non-critical"),
                };
                for (CairoException failure : failures) {
                    final String message = failure.getFlyweightMessage().toString();
                    final TelemetryReader.UsageRowSink failing = (c, k, v) -> {
                        throw failure;
                    };
                    final boolean isSkipped = failure instanceof EntryLockedException || failure instanceof EntryUnavailableException
                            || failure.isTableDoesNotExist() || failure.isTableDropped() || failure.isTableSuspended();
                    if (isSkipped) {
                        Assert.assertEquals(message, ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, failing));
                    } else {
                        try {
                            reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, failing);
                            Assert.fail(message);
                        } catch (CairoException e) {
                            Assert.assertSame(failure, e);
                        }
                    }
                    Assert.assertEquals(message, 0, engine.getBusyReaderCount());
                    actual.clear();
                    Assert.assertEquals(message, ReadStatus.OK, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    TestUtils.assertEquals(allRows, actual);
                }

                // telemetry columns wider than SHORT widen the UNION ALL; a missing column fails to compile
                final String[][] schemas = {
                        {"created TIMESTAMP, event INT, origin SHORT", "event"},
                        {"created TIMESTAMP, event SHORT, origin INT", "origin"},
                        {"created TIMESTAMP, event SHORT", null},
                };
                for (String[] s : schemas) {
                    final String schema = s[0];
                    execute("DROP TABLE telemetry");
                    execute("CREATE TABLE telemetry (" + schema + ") TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                    if (s[1] != null) {
                        // the widened column is what the reader rejects
                        try (RecordCursorFactory factory = engine.select("SELECT 1::short v UNION ALL SELECT " + s[1] + " FROM telemetry", sqlExecutionContext)) {
                            Assert.assertEquals(ColumnType.INT, ColumnType.tagOf(factory.getMetadata().getColumnType(0)));
                        }
                    }
                    // the first read may still hold the plan for the dropped table
                    Assert.assertEquals(schema, ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    Assert.assertEquals(schema, ReadStatus.TABLE_UNAVAILABLE, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
                    Assert.assertEquals(schema, 0, engine.getBusyReaderCount());
                }
                execute("DROP TABLE telemetry");
                execute("CREATE TABLE telemetry (created TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(created) PARTITION BY DAY BYPASS WAL");
                Assert.assertEquals(ReadStatus.EMPTY, reader.readUsageRows(Long.MIN_VALUE + 1, Long.MAX_VALUE, collect));
            }
        });
    }

    @Test
    public void testViewBackedInstanceConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE telemetry_config_base (" + CONFIG_COLUMNS + ")");
            execute("INSERT INTO telemetry_config_base VALUES ('0x01'::long256, true, '9.9.9', 'Linux', NULL, '', 't', 'd')");
            // concat()::symbol is a dynamic symbol without key lookups, so the reader falls back to the text
            execute("CREATE VIEW telemetry_config AS (SELECT id, enabled, concat(version, '-v')::symbol version, os, package, "
                    + "instance_name, instance_type, instance_desc FROM telemetry_config_base)");
            drainViewQueue();
            try (TelemetryReader reader = new TelemetryReader(engine, 10_000)) {
                final TelemetryReader.InstanceRow row = new TelemetryReader.InstanceRow();
                Assert.assertEquals(ReadStatus.OK, reader.readInstanceConfig(row));
                Assert.assertEquals(1, row.id.getLong0());
                TestUtils.assertEquals("9.9.9-v", row.getVersion());
                TestUtils.assertEquals("Linux", row.getOs());
                Assert.assertNull(row.getPackageName());
                TestUtils.assertEquals("", row.getInstanceName());
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        });
    }

    private static void assertCleared(TelemetryReader.InstanceRow row) {
        Assert.assertTrue(Long256Impl.isNull(row.id.getLong0(), row.id.getLong1(), row.id.getLong2(), row.id.getLong3()));
        Assert.assertFalse(row.isEnabled);
        Assert.assertNull(row.getVersion());
        Assert.assertNull(row.getOs());
        Assert.assertNull(row.getPackageName());
        Assert.assertNull(row.getInstanceName());
        Assert.assertNull(row.getInstanceType());
        Assert.assertNull(row.getInstanceDesc());
    }
}
