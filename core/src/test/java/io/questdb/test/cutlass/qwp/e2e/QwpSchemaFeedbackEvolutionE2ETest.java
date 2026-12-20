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

package io.questdb.test.cutlass.qwp.e2e;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaProtocol;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaBinding;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpMessageCursor;
import io.questdb.cutlass.qwp.protocol.QwpTableBlockCursor;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.connectSchemaClient;
import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.describe;
import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.receiveResponse;

public class QwpSchemaFeedbackEvolutionE2ETest extends AbstractQwpWebSocketTest {

    @Test
    public void testRealLoopCoordinatesDescribeFeedbackAndRebind() throws Exception {
        execute("create table feedback_coordinator (n int, ts timestamp) timestamp(ts) partition by day wal");
        runInContext(port -> {
            java.io.File sfRoot = temp.newFolder("qwp-schema-coordinator");
            String slot = new java.io.File(sfRoot, "default").getAbsolutePath();
            try (WebSocketClient client = connectSchemaClient(port);
                 CursorSendEngine cursorEngine = new CursorSendEngine(slot, 1 << 20);
                 CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                         client,
                         cursorEngine,
                         0,
                         null,
                         1,
                         4,
                         DurableAckTiers.NONE
                 );
                 QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer table = new QwpTableBuffer("feedback_coordinator")) {
                loop.start();
                Assert.assertEquals(-1, cursorEngine.publishedFsn());
                Assert.assertEquals(-1, cursorEngine.ackedFsn());

                QwpSchemaResponse initial = loop.resolveSchema("feedback_coordinator", 5_000);
                Assert.assertTrue(initial.getRequestId() > 0);
                Assert.assertEquals(io.questdb.cairo.ColumnType.INT, initial.getColumnType(0));
                Assert.assertEquals(-1, cursorEngine.publishedFsn());
                Assert.assertEquals(-1, cursorEngine.ackedFsn());

                QwpSchemaBinding oldBinding = new QwpSchemaBinding(table, initial);
                oldBinding.longColumn("n", 42);
                table.nextRow();
                int firstLength = encoder.encode(table);
                assertColumnWire(copy(encoder, firstLength), QwpConstants.TYPE_INT);
                Assert.assertEquals(0, cursorEngine.appendBlocking(encoder.getBuffer().getBufferPtr(), firstLength));
                TestUtils.assertEventually(() -> Assert.assertEquals(0, cursorEngine.ackedFsn()), 10);

                execute("alter table feedback_coordinator alter column n type long");
                table.reset();
                oldBinding.longColumn("n", 43);
                table.nextRow();
                encoder.getBuffer().reset();
                int staleLength = encoder.encode(table);
                assertColumnWire(copy(encoder, staleLength), QwpConstants.TYPE_INT);
                Assert.assertEquals(1, cursorEngine.appendBlocking(encoder.getBuffer().getBufferPtr(), staleLength));
                TestUtils.assertEventually(() -> Assert.assertEquals(1, cursorEngine.ackedFsn()), 10);

                QwpSchemaResponse updated = loop.resolveSchema("feedback_coordinator", 5_000);
                Assert.assertEquals(0, updated.getRequestId());
                Assert.assertEquals(io.questdb.cairo.ColumnType.LONG, updated.getColumnType(0));
                Assert.assertEquals(initial.getTableId(), updated.getTableId());
                Assert.assertTrue(updated.getMetadataVersion() > initial.getMetadataVersion());

                table.clear();
                QwpSchemaBinding currentBinding = new QwpSchemaBinding(table, updated);
                currentBinding.longColumn("n", (long) Integer.MAX_VALUE + 1);
                table.nextRow();
                encoder.getBuffer().reset();
                int currentLength = encoder.encode(table);
                byte[] currentBytes = copy(encoder, currentLength);
                assertColumnWire(currentBytes, QwpConstants.TYPE_LONG);
                Assert.assertEquals(2, cursorEngine.appendBlocking(encoder.getBuffer().getBufferPtr(), currentLength));
                TestUtils.assertEventually(() -> Assert.assertEquals(2, cursorEngine.ackedFsn()), 10);

                long publishedBeforeRefresh = cursorEngine.publishedFsn();
                long ackedBeforeRefresh = cursorEngine.ackedFsn();
                QwpSchemaResponse refreshed = loop.refreshSchema("feedback_coordinator", 5_000);
                Assert.assertTrue(refreshed.getRequestId() > 0);
                Assert.assertEquals(updated.getTableId(), refreshed.getTableId());
                Assert.assertEquals(updated.getMetadataVersion(), refreshed.getMetadataVersion());
                Assert.assertEquals(publishedBeforeRefresh, cursorEngine.publishedFsn());
                Assert.assertEquals(ackedBeforeRefresh, cursorEngine.ackedFsn());
            }
            drainWalQueue();
            assertQuery("select n from feedback_coordinator order by n").noLeakCheck()
                    .expectSize().returns("n\n42\n43\n2147483648\n");
        }, 65_536, Integer.MAX_VALUE, 1);
    }

    @Test
    public void testRejectedConversionRefreshesStaleSnapshot() throws Exception {
        execute("CREATE TABLE stale_conversion (v BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (Sender sender = Sender.fromConfig(autoSenderConfig(port))) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                // The frozen clock keeps the snapshot within the age limit however long
                // the ALTER takes.
                ws.setNanoClockForTesting(() -> 0L);
                sender.table("stale_conversion").boolColumn("v", true).atNow();
                Assert.assertTrue(sender.drain(10_000));

                execute("ALTER TABLE stale_conversion DROP COLUMN v");
                execute("ALTER TABLE stale_conversion ADD COLUMN v LONG");
                drainWalQueue();

                // The cached snapshot still types v as BOOLEAN; on rejection the sender
                // verifies against the server and signals SCHEMA_CHANGED so the retry succeeds.
                try {
                    sender.table("stale_conversion").longColumn("v", 42);
                    Assert.fail("expected the stale BOOLEAN snapshot to reject a LONG");
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.SCHEMA_CHANGED, e.getReason());
                    Assert.assertTrue(e.isRetryable());
                }
                sender.table("stale_conversion").longColumn("v", 42).atNow();
                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }
            drainWalQueue();
            assertQuery("SELECT v FROM stale_conversion")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\nnull\n42\n");
        });
    }

    @Test
    public void testRejectedRangeRefreshesStaleSnapshot() throws Exception {
        execute("CREATE TABLE stale_range (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (Sender sender = Sender.fromConfig(autoSenderConfig(port))) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                // The frozen clock keeps the snapshot within the age limit however long
                // the ALTER takes.
                ws.setNanoClockForTesting(() -> 0L);
                sender.table("stale_range").longColumn("v", 1).atNow();
                Assert.assertTrue(sender.drain(10_000));

                execute("ALTER TABLE stale_range ALTER COLUMN v TYPE LONG");
                drainWalQueue();

                // The cached snapshot still types v as INT; on rejection the sender
                // verifies against the server and signals SCHEMA_CHANGED so the retry succeeds.
                try {
                    sender.table("stale_range").longColumn("v", 3_000_000_000L);
                    Assert.fail("expected the stale INT snapshot to reject the value");
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.SCHEMA_CHANGED, e.getReason());
                    Assert.assertTrue(e.isRetryable());
                }
                sender.table("stale_range").longColumn("v", 3_000_000_000L).atNow();
                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }
            drainWalQueue();
            assertQuery("SELECT v FROM stale_range")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n1\n3000000000\n");
        });
    }

    @Test
    public void testOpenBatchAlterColumnTypeThrowsSchemaChangedAndRetryPreservesAllRows() throws Exception {
        execute("CREATE TABLE open_batch_alter (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (Sender sender = Sender.fromConfig("ws::addr=localhost:" + port
                    + ";schema_mode=auto;auto_flush_rows=2147483647;auto_flush_bytes=0;"
                    + "auto_flush_interval=2147483646;close_flush_timeout_millis=0;")) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                ws.setNanoClockForTesting(() -> 0L);
                sender.table("open_batch_alter").longColumn("v", 7).atNow();

                execute("ALTER TABLE open_batch_alter ALTER COLUMN v TYPE DOUBLE");
                drainWalQueue();

                LineSenderSchemaException changed = Assert.assertThrows(LineSenderSchemaException.class,
                        () -> sender.table("open_batch_alter").doubleColumn("v", 2.5));
                Assert.assertEquals(LineSenderSchemaException.Reason.SCHEMA_CHANGED, changed.getReason());
                Assert.assertTrue(changed.isRetryable());

                sender.table("open_batch_alter").doubleColumn("v", 2.5).atNow();
                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }
            drainWalQueue();
            assertQuery("SELECT v FROM open_batch_alter")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n7.0\n2.5\n");
        });
    }

    @Test
    public void testStaleIntBytesYieldLongSnapshotAndNewTypedLongFrame() throws Exception {
        execute("create table feedback_evolution (n int, ts timestamp) timestamp(ts) partition by day wal");
        runInContext(port -> {
            try (WebSocketClient client = connectSchemaClient(port);
                 QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer table = new QwpTableBuffer("feedback_evolution")) {
                QwpSchemaBinding oldBinding = new QwpSchemaBinding(
                        table, describe(client, 1, "feedback_evolution"));
                oldBinding.longColumn("n", 42);
                table.nextRow();
                int oldLength = encoder.encode(table);
                byte[] oldBytes = copy(encoder, oldLength);
                assertColumnWire(oldBytes, QwpConstants.TYPE_INT);

                execute("alter table feedback_evolution alter column n type long");
                sendBytes(client, oldBytes);
                WebSocketResponse staleAck = receiveResponse(client);
                Assert.assertTrue(staleAck.isSuccess());
                Assert.assertEquals(1, staleAck.getSchemaUpdateCount());
                Assert.assertEquals("feedback_evolution", staleAck.getSchemaUpdateTableName(0));
                QwpSchemaResponse current = staleAck.getSchemaUpdate(0);
                Assert.assertEquals(0, current.getRequestId());
                Assert.assertEquals(QwpSchemaProtocol.RESULT_KNOWN, current.getResult());
                Assert.assertEquals(io.questdb.cairo.ColumnType.LONG, current.getColumnType(0));

                encoder.getBuffer().reset();
                int reencodedLength = encoder.encode(table);
                Assert.assertArrayEquals(oldBytes, copy(encoder, reencodedLength));

                table.clear();
                Assert.assertThrows(IllegalStateException.class, () -> oldBinding.longColumn("n", 43));
                QwpSchemaBinding currentBinding = new QwpSchemaBinding(table, current);
                currentBinding.longColumn("n", (long) Integer.MAX_VALUE + 1);
                table.nextRow();
                encoder.getBuffer().reset();
                int currentLength = encoder.encode(table);
                byte[] currentBytes = copy(encoder, currentLength);
                assertColumnWire(currentBytes, QwpConstants.TYPE_LONG);
                assertColumnWire(oldBytes, QwpConstants.TYPE_INT);
                sendBytes(client, currentBytes);
                WebSocketResponse matchingAck = receiveResponse(client);
                Assert.assertTrue(matchingAck.isSuccess());
                Assert.assertFalse(matchingAck.hasSchemaUpdates());
                Assert.assertFalse(matchingAck.isSchemaInvalidation());
            }
            drainWalQueue();
            assertQuery("select n from feedback_evolution order by n").noLeakCheck()
                    .expectSize().returns("n\n42\n2147483648\n");
        });
    }

    @Test
    public void testAlterDateAndTimestampConversions() throws Exception {
        execute("CREATE TABLE alter_date_to_ts (k INT, c DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_date_to_ts_ns (k INT, c DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_ts_to_date (k INT, c TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_ts_ns_to_date (k INT, c TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (Sender sender = Sender.fromConfig(autoSenderConfig(port))) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                ws.setNanoClockForTesting(() -> 0L);

                sender.table("alter_date_to_ts").longColumn("k", 1).longColumn("c", 1_700_000_000_123L).atNow();
                sender.table("alter_date_to_ts").longColumn("k", 2).longColumn("c", -1L).atNow();
                sender.table("alter_date_to_ts").longColumn("k", 3).stringColumn("c", "1970-01-02T00:00:00.000Z").atNow();
                sender.table("alter_date_to_ts").longColumn("k", 4).atNow();

                sender.table("alter_date_to_ts_ns").longColumn("k", 1).longColumn("c", 1_700_000_000_123L).atNow();
                sender.table("alter_date_to_ts_ns").longColumn("k", 2).longColumn("c", -1L).atNow();
                sender.table("alter_date_to_ts_ns").longColumn("k", 3).atNow();

                sender.table("alter_ts_to_date").longColumn("k", 1)
                        .timestampColumn("c", 1_700_000_000_123_999L, ChronoUnit.MICROS).atNow();
                sender.table("alter_ts_to_date").longColumn("k", 2)
                        .timestampColumn("c", -1_999L, ChronoUnit.MICROS).atNow();
                sender.table("alter_ts_to_date").longColumn("k", 3).atNow();

                sender.table("alter_ts_ns_to_date").longColumn("k", 1)
                        .timestampColumn("c", Instant.ofEpochSecond(1_700_000_000L, 123_999_999L)).atNow();
                sender.table("alter_ts_ns_to_date").longColumn("k", 2)
                        .timestampColumn("c", Instant.ofEpochSecond(0L, -1_999_999L)).atNow();
                sender.table("alter_ts_ns_to_date").longColumn("k", 3).atNow();

                execute("ALTER TABLE alter_date_to_ts ALTER COLUMN c TYPE TIMESTAMP");
                execute("ALTER TABLE alter_date_to_ts_ns ALTER COLUMN c TYPE TIMESTAMP_NS");
                execute("ALTER TABLE alter_ts_to_date ALTER COLUMN c TYPE DATE");
                execute("ALTER TABLE alter_ts_ns_to_date ALTER COLUMN c TYPE DATE");
                drainWalQueue();

                Assert.assertTrue(sender.drain(10_000));

                sender.table("alter_date_to_ts").longColumn("k", 5)
                        .timestampColumn("c", 1_700_000_000_123_456L, ChronoUnit.MICROS).atNow();
                sender.table("alter_date_to_ts_ns").longColumn("k", 4)
                        .timestampColumn("c", Instant.ofEpochSecond(1_700_000_000L, 123_456_789L)).atNow();
                sender.table("alter_ts_to_date").longColumn("k", 4).longColumn("c", 1_700_000_001_000L).atNow();
                sender.table("alter_ts_ns_to_date").longColumn("k", 4).longColumn("c", 1_700_000_001_000L).atNow();
                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }
            drainWalQueue();
            assertQuery("SELECT k, c::LONG AS raw FROM alter_date_to_ts ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\traw
                            1\t1700000000123000
                            2\t-1000
                            3\t86400000000
                            4\tnull
                            5\t1700000000123456
                            """);
            assertQuery("SELECT k, c::LONG AS raw FROM alter_date_to_ts_ns ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\traw
                            1\t1700000000123000000
                            2\t-1000000
                            3\tnull
                            4\t1700000000123456789
                            """);
            assertQuery("SELECT k, c::LONG AS raw FROM alter_ts_to_date ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\traw
                            1\t1700000000123
                            2\t-1
                            3\tnull
                            4\t1700000001000
                            """);
            assertQuery("SELECT k, c::LONG AS raw FROM alter_ts_ns_to_date ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\traw
                            1\t1700000000123
                            2\t-1
                            3\tnull
                            4\t1700000001000
                            """);
        });
    }

    @Test
    public void testAlterDecimalToFloatAndDoubleConversions() throws Exception {
        execute("CREATE TABLE alter_dec64_dbl (k INT, c DECIMAL(18, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_dec64_flt (k INT, c DECIMAL(18, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_dec128_dbl (k INT, c DECIMAL(38, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_dec128_flt (k INT, c DECIMAL(38, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_dec256_dbl (k INT, c DECIMAL(76, 6), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (Sender sender = Sender.fromConfig(autoSenderConfig(port))) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                ws.setNanoClockForTesting(() -> 0L);

                sender.table("alter_dec64_dbl").longColumn("k", 1).doubleColumn("c", 12.3456).atNow();
                sender.table("alter_dec64_dbl").longColumn("k", 2).doubleColumn("c", -0.5).atNow();
                sender.table("alter_dec64_dbl").longColumn("k", 3).atNow();

                sender.table("alter_dec64_flt").longColumn("k", 1).doubleColumn("c", 12.25).atNow();
                sender.table("alter_dec64_flt").longColumn("k", 2).atNow();

                sender.table("alter_dec128_dbl").longColumn("k", 1)
                        .decimalColumn("c", Decimal128.fromLong(123_456_789L, 4)).atNow();
                sender.table("alter_dec128_dbl").longColumn("k", 2).atNow();

                sender.table("alter_dec128_flt").longColumn("k", 1)
                        .decimalColumn("c", Decimal128.fromLong(-250_000L, 4)).atNow();

                sender.table("alter_dec256_dbl").longColumn("k", 1)
                        .decimalColumn("c", Decimal256.fromLong(42_500_000L, 6)).atNow();
                sender.table("alter_dec256_dbl").longColumn("k", 2).atNow();

                execute("ALTER TABLE alter_dec64_dbl ALTER COLUMN c TYPE DOUBLE");
                execute("ALTER TABLE alter_dec64_flt ALTER COLUMN c TYPE FLOAT");
                execute("ALTER TABLE alter_dec128_dbl ALTER COLUMN c TYPE DOUBLE");
                execute("ALTER TABLE alter_dec128_flt ALTER COLUMN c TYPE FLOAT");
                execute("ALTER TABLE alter_dec256_dbl ALTER COLUMN c TYPE DOUBLE");
                drainWalQueue();

                // Trigger SCHEMA_CHANGED retry on alter_dec64_dbl: 1e30 overflows cached DECIMAL(18, 4),
                // so the client flushes buffered TYPE_DECIMAL64 rows before rebinding to DOUBLE.
                LineSenderSchemaException changed = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("alter_dec64_dbl").doubleColumn("c", 1e30)
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.SCHEMA_CHANGED, changed.getReason());
                sender.table("alter_dec64_dbl").longColumn("k", 4).doubleColumn("c", 1e30).atNow();

                Assert.assertTrue(sender.drain(10_000));
                sender.table("alter_dec64_flt").longColumn("k", 3).doubleColumn("c", 3.5).atNow();
                sender.table("alter_dec128_dbl").longColumn("k", 3).doubleColumn("c", 1e100).atNow();
                sender.table("alter_dec128_flt").longColumn("k", 2).doubleColumn("c", 1.5).atNow();
                sender.table("alter_dec256_dbl").longColumn("k", 3).doubleColumn("c", -1e200).atNow();
                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }
            drainWalQueue();
            assertQuery("SELECT k, c FROM alter_dec64_dbl ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t12.3456
                            2\t-0.5
                            3\tnull
                            4\t1.0E30
                            """);
            assertQuery("SELECT k, c FROM alter_dec64_flt ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t12.25
                            2\tnull
                            3\t3.5
                            """);
            assertQuery("SELECT k, c FROM alter_dec128_dbl ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t12345.6789
                            2\tnull
                            3\t1.0E100
                            """);
            assertQuery("SELECT k, c FROM alter_dec128_flt ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t-25.0
                            2\t1.5
                            """);
            assertQuery("SELECT k, c FROM alter_dec256_dbl ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t42.5
                            2\tnull
                            3\t-1.0E200
                            """);
        });
    }

    @Test
    public void testDateToTimestampBoundariesAndOverflow() throws Exception {
        execute("CREATE TABLE date_to_ts_bounds (k INT, c TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE date_to_ts_ns_bounds (k INT, c TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            long maxMicrosDate = Long.MAX_VALUE / 1_000L;
            long minMicrosDate = Long.MIN_VALUE / 1_000L;
            long maxNanosDate = Long.MAX_VALUE / 1_000_000L;
            long minNanosDate = Long.MIN_VALUE / 1_000_000L;

            try (WebSocketClient client = connectSchemaClient(port);
                 QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer microsBuf = new QwpTableBuffer("date_to_ts_bounds");
                 QwpTableBuffer nanosBuf = new QwpTableBuffer("date_to_ts_ns_bounds")) {
                addDateRow(microsBuf, 1, 0L);
                addDateRow(microsBuf, 2, -1L);
                addDateRow(microsBuf, 3, maxMicrosDate);
                addDateRow(microsBuf, 4, minMicrosDate);
                addNullDateRow(microsBuf, 5);
                Assert.assertTrue(sendTable(client, encoder, microsBuf).isSuccess());

                addDateRow(nanosBuf, 1, 0L);
                addDateRow(nanosBuf, 2, -1L);
                addDateRow(nanosBuf, 3, maxNanosDate);
                addDateRow(nanosBuf, 4, minNanosDate);
                addNullDateRow(nanosBuf, 5);
                Assert.assertTrue(sendTable(client, encoder, nanosBuf).isSuccess());
            }

            long[][] overflowCases = {
                    {0, maxMicrosDate + 1},
                    {0, minMicrosDate - 1},
                    {0, Long.MAX_VALUE},
                    {0, Long.MIN_VALUE + 1},
                    {1, maxNanosDate + 1},
                    {1, minNanosDate - 1},
            };
            for (long[] overflow : overflowCases) {
                String table = overflow[0] == 0 ? "date_to_ts_bounds" : "date_to_ts_ns_bounds";
                try (WebSocketClient client = connectSchemaClient(port);
                     QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer buf = new QwpTableBuffer(table)) {
                    addDateRow(buf, 99, overflow[1]);
                    WebSocketResponse resp = sendTable(client, encoder, buf);
                    Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                    Assert.assertTrue(resp.getErrorMessage().contains("column=c"));
                }
            }

            drainWalQueue();
            assertQuery("SELECT k, c::LONG AS raw FROM date_to_ts_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("k\traw\n"
                            + "1\t0\n"
                            + "2\t-1000\n"
                            + "3\t" + (maxMicrosDate * 1_000L) + "\n"
                            + "4\t" + (minMicrosDate * 1_000L) + "\n"
                            + "5\tnull\n");
            assertQuery("SELECT k, c::LONG AS raw FROM date_to_ts_ns_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("k\traw\n"
                            + "1\t0\n"
                            + "2\t-1000000\n"
                            + "3\t" + (maxNanosDate * 1_000_000L) + "\n"
                            + "4\t" + (minNanosDate * 1_000_000L) + "\n"
                            + "5\tnull\n");
        });
    }

    @Test
    public void testTimestampToDateBoundariesAndGorilla() throws Exception {
        execute("CREATE TABLE ts_to_date_bounds (k INT, c DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE ts_ns_to_date_bounds (k INT, c DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (WebSocketClient client = connectSchemaClient(port);
                 QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer microsBuf = new QwpTableBuffer("ts_to_date_bounds");
                 QwpTableBuffer nanosBuf = new QwpTableBuffer("ts_ns_to_date_bounds");
                 QwpTableBuffer gorillaBuf = new QwpTableBuffer("ts_to_date_bounds")) {
                addTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 1, 0L);
                addTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 2, 1_234_567L);
                addTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 3, -1L);
                addTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 4, -1_999L);
                addTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 5, Long.MAX_VALUE);
                addTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 6, Long.MIN_VALUE + 1);
                addNullTimestampRow(microsBuf, QwpConstants.TYPE_TIMESTAMP, 7);
                Assert.assertTrue(sendTable(client, encoder, microsBuf).isSuccess());

                addTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 1, 0L);
                addTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 2, 1_234_567_890L);
                addTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 3, -999_999L);
                addTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 4, -1_999_999L);
                addTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 5, Long.MAX_VALUE);
                addTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 6, Long.MIN_VALUE + 1);
                addNullTimestampRow(nanosBuf, QwpConstants.TYPE_TIMESTAMP_NANOS, 7);
                Assert.assertTrue(sendTable(client, encoder, nanosBuf).isSuccess());

                // Monotonic non-null timestamps trigger Gorilla encoding in QwpWebSocketEncoder.
                for (int i = 0; i < 4; i++) {
                    gorillaBuf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(10 + i);
                    gorillaBuf.getOrCreateColumn("c", QwpConstants.TYPE_TIMESTAMP, false)
                            .addLong(1_700_000_000_000_000L + i * 1_000_500L);
                    gorillaBuf.nextRow();
                }
                Assert.assertTrue(sendTable(client, encoder, gorillaBuf).isSuccess());
            }

            drainWalQueue();
            assertQuery("SELECT k, c::LONG AS raw FROM ts_to_date_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("k\traw\n"
                            + "1\t0\n"
                            + "2\t1234\n"
                            + "3\t0\n"
                            + "4\t-1\n"
                            + "5\t" + (Long.MAX_VALUE / 1_000L) + "\n"
                            + "6\t" + ((Long.MIN_VALUE + 1) / 1_000L) + "\n"
                            + "7\tnull\n"
                            + "10\t1700000000000\n"
                            + "11\t1700000001000\n"
                            + "12\t1700000002001\n"
                            + "13\t1700000003001\n");
            assertQuery("SELECT k, c::LONG AS raw FROM ts_ns_to_date_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("k\traw\n"
                            + "1\t0\n"
                            + "2\t1234\n"
                            + "3\t0\n"
                            + "4\t-1\n"
                            + "5\t" + (Long.MAX_VALUE / 1_000_000L) + "\n"
                            + "6\t" + ((Long.MIN_VALUE + 1) / 1_000_000L) + "\n"
                            + "7\tnull\n");
        });
    }

    @Test
    public void testDecimalToFloatAndDoubleBoundariesAndOverflow() throws Exception {
        execute("CREATE TABLE dec_to_dbl_bounds (k INT, c DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE dec_to_flt_bounds (k INT, c FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            // 1e50 as Decimal256 (scale 0) -> finite in DOUBLE, overflows FLOAT.
            Decimal256 hugePos = Decimal256.fromLong(1, 0);
            hugePos.rescale(50);
            Decimal256 hugePosInt = new Decimal256(
                    hugePos.getHh(), hugePos.getHl(), hugePos.getLh(), hugePos.getLl(), 0);

            Decimal256 hugeNegInt = new Decimal256();
            hugeNegInt.copyFrom(hugePosInt);
            hugeNegInt.negate();

            // 1e-50 as Decimal256 (scale 50) -> finite in DOUBLE, underflows to 0.0f in FLOAT.
            Decimal256 tinyPos = Decimal256.fromLong(1, 50);

            // Decimal128 within FLOAT range: 1.5e37 (Decimal128 max is 10^38 - 1 < Float.MAX_VALUE).
            Decimal128 large128 = Decimal128.fromLong(15, 0);
            large128.rescale(36);
            Decimal128 large128Int = new Decimal128(large128.getHigh(), large128.getLow(), 0);

            // Decimal256 just above Float.MAX_VALUE (~3.4028235e38): 3.5e38 -> overflows FLOAT.
            Decimal256 floatOverflow256 = Decimal256.fromLong(35, 0);
            floatOverflow256.rescale(37);
            Decimal256 floatOverflow256Int = new Decimal256(
                    floatOverflow256.getHh(), floatOverflow256.getHl(),
                    floatOverflow256.getLh(), floatOverflow256.getLl(), 0);

            // Unscaled > 2^53 forces DecimalUtil's string fallback.
            Decimal64 large64 = new Decimal64(9_007_199_254_740_993L, 0);

            try (WebSocketClient client = connectSchemaClient(port);
                 QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer dbl64 = new QwpTableBuffer("dec_to_dbl_bounds");
                 QwpTableBuffer dbl256 = new QwpTableBuffer("dec_to_dbl_bounds");
                 QwpTableBuffer flt128 = new QwpTableBuffer("dec_to_flt_bounds");
                 QwpTableBuffer flt256 = new QwpTableBuffer("dec_to_flt_bounds")) {
                dbl64.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(1);
                dbl64.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL64, true).addDecimal64(large64);
                dbl64.nextRow();
                dbl64.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(2);
                dbl64.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL64, true).addNull();
                dbl64.nextRow();
                Assert.assertTrue(sendTable(client, encoder, dbl64).isSuccess());

                dbl256.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(3);
                dbl256.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL256, true).addDecimal256(hugePosInt);
                dbl256.nextRow();
                dbl256.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(4);
                dbl256.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL256, true).addDecimal256(hugeNegInt);
                dbl256.nextRow();
                Assert.assertTrue(sendTable(client, encoder, dbl256).isSuccess());

                flt128.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(1);
                flt128.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL128, true).addDecimal128(large128Int);
                flt128.nextRow();
                Assert.assertTrue(sendTable(client, encoder, flt128).isSuccess());

                flt256.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(2);
                flt256.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL256, true).addDecimal256(tinyPos);
                flt256.nextRow();
                flt256.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(3);
                flt256.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL256, true).addNull();
                flt256.nextRow();
                Assert.assertTrue(sendTable(client, encoder, flt256).isSuccess());
            }

            for (Decimal256 overflow : new Decimal256[]{floatOverflow256Int, hugeNegInt}) {
                try (WebSocketClient client = connectSchemaClient(port);
                     QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer buf = new QwpTableBuffer("dec_to_flt_bounds")) {
                    buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(99);
                    buf.getOrCreateColumn("c", QwpConstants.TYPE_DECIMAL256, true).addDecimal256(overflow);
                    buf.nextRow();
                    WebSocketResponse resp = sendTable(client, encoder, buf);
                    Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                    Assert.assertTrue(resp.getErrorMessage().contains("column=c"));
                    Assert.assertTrue(resp.getErrorMessage().contains("out of range for FLOAT"));
                }
            }

            drainWalQueue();
            assertQuery("SELECT k, c FROM dec_to_dbl_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t9.007199254740992E15
                            2\tnull
                            3\t1.0E50
                            4\t-1.0E50
                            """);
            assertQuery("SELECT k, c FROM dec_to_flt_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t1.5E37
                            2\t0.0
                            3\tnull
                            """);
        });
    }

    @Test
    public void testAlterVarcharAndStringToIPv4Conversions() throws Exception {
        execute("CREATE TABLE alter_vc_to_ipv4 (k INT, c VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_str_to_ipv4 (k INT, c STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE alter_ipv4_to_vc (k INT, c IPV4, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (Sender sender = Sender.fromConfig(autoSenderConfig(port))) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                ws.setNanoClockForTesting(() -> 0L);

                // Buffer rows before ALTER so the in-flight frames carry TYPE_VARCHAR wire columns.
                sender.table("alter_vc_to_ipv4").longColumn("k", 1).stringColumn("c", "0.0.0.1").atNow();
                sender.table("alter_vc_to_ipv4").longColumn("k", 2).stringColumn("c", "128.0.0.0").atNow();
                sender.table("alter_vc_to_ipv4").longColumn("k", 3).stringColumn("c", "255.255.255.255").atNow();
                sender.table("alter_vc_to_ipv4").longColumn("k", 4).stringColumn("c", null).atNow();
                sender.table("alter_vc_to_ipv4").longColumn("k", 5).atNow();

                sender.table("alter_str_to_ipv4").longColumn("k", 1).stringColumn("c", "10.0.0.1").atNow();
                sender.table("alter_str_to_ipv4").longColumn("k", 2).stringColumn("c", "192.168.1.1").atNow();
                sender.table("alter_str_to_ipv4").longColumn("k", 3).stringColumn("c", null).atNow();

                sender.table("alter_ipv4_to_vc").longColumn("k", 1).stringColumn("c", "10.20.30.40").atNow();

                execute("ALTER TABLE alter_vc_to_ipv4 ALTER COLUMN c TYPE IPV4");
                execute("ALTER TABLE alter_str_to_ipv4 ALTER COLUMN c TYPE IPV4");
                execute("ALTER TABLE alter_ipv4_to_vc ALTER COLUMN c TYPE VARCHAR");
                drainWalQueue();

                // Flushing buffered TYPE_VARCHAR frames succeeds against the altered IPV4 columns
                // and delivers schema feedback so subsequent stringColumn writes encode as TYPE_IPv4.
                Assert.assertTrue(sender.drain(10_000));

                // Post-ALTER writes on alter_vc_to_ipv4 and alter_str_to_ipv4 now validate against IPV4 schema.
                sender.table("alter_vc_to_ipv4").longColumn("k", 6).stringColumn("c", "172.16.0.1").atNow();
                sender.table("alter_vc_to_ipv4").longColumn("k", 7).stringColumn("c", null).atNow();
                LineSenderSchemaException zeroErr = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("alter_vc_to_ipv4").stringColumn("c", "0.0.0.0")
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, zeroErr.getReason());
                Assert.assertFalse(zeroErr.isRetryable());

                sender.table("alter_str_to_ipv4").longColumn("k", 4).stringColumn("c", "8.8.8.8").atNow();
                LineSenderSchemaException badErr = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("alter_str_to_ipv4").stringColumn("c", "not-an-ip")
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, badErr.getReason());
                Assert.assertFalse(badErr.isRetryable());

                // alter_ipv4_to_vc already received schema feedback on drain, so non-IP text succeeds.
                sender.table("alter_ipv4_to_vc").longColumn("k", 2).stringColumn("c", "not-an-ip").atNow();

                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }

            // Verify the client throws SCHEMA_CHANGED when ALTER COLUMN changes IPV4 to VARCHAR mid-batch.
            execute("CREATE TABLE alter_ipv4_open_vc (k INT, c IPV4, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (Sender sender = Sender.fromConfig(autoSenderConfig(port))) {
                QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                ws.setNanoClockForTesting(() -> 0L);

                sender.table("alter_ipv4_open_vc").longColumn("k", 1).stringColumn("c", "1.2.3.4").atNow();

                execute("ALTER TABLE alter_ipv4_open_vc ALTER COLUMN c TYPE VARCHAR");
                drainWalQueue();

                LineSenderSchemaException changed = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("alter_ipv4_open_vc").stringColumn("c", "hello-text")
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.SCHEMA_CHANGED, changed.getReason());
                Assert.assertTrue(changed.isRetryable());

                sender.table("alter_ipv4_open_vc").longColumn("k", 2).stringColumn("c", "hello-text").atNow();
                Assert.assertTrue(sender.drain(10_000));
                Assert.assertEquals(0, ws.getTotalReconnectAttempts());
            }

            drainWalQueue();
            assertQuery("SELECT k, c, c IS NULL n FROM alter_vc_to_ipv4 ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc\tn
                            1\t0.0.0.1\tfalse
                            2\t128.0.0.0\tfalse
                            3\t255.255.255.255\tfalse
                            4\t\ttrue
                            5\t\ttrue
                            6\t172.16.0.1\tfalse
                            7\t\ttrue
                            """);
            assertQuery("SELECT k, c, c IS NULL n FROM alter_str_to_ipv4 ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc\tn
                            1\t10.0.0.1\tfalse
                            2\t192.168.1.1\tfalse
                            3\t\ttrue
                            4\t8.8.8.8\tfalse
                            """);
            assertQuery("SELECT k, c FROM alter_ipv4_to_vc ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t10.20.30.40
                            2\tnot-an-ip
                            """);
            assertQuery("SELECT k, c FROM alter_ipv4_open_vc ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc
                            1\t1.2.3.4
                            2\thello-text
                            """);
        });
    }

    @Test
    public void testStringToIPv4WireBoundariesRejectionsAndBinaryGuard() throws Exception {
        execute("CREATE TABLE str_to_ipv4_bounds (k INT, c IPV4, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        runInContext(port -> {
            try (WebSocketClient client = connectSchemaClient(port);
                 QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer buf = new QwpTableBuffer("str_to_ipv4_bounds")) {
                addVarcharRow(buf, 1, "0.0.0.1");
                addVarcharRow(buf, 2, "10.0.0.1");
                addVarcharRow(buf, 3, "128.0.0.0");
                addVarcharRow(buf, 4, "192.168.1.1");
                addVarcharRow(buf, 5, "255.255.255.255");
                addVarcharRow(buf, 6, null);
                Assert.assertTrue(sendTable(client, encoder, buf).isSuccess());
            }

            String[] rejectedStrings = {
                    "",
                    "0.0.0.0",
                    "00.0.0.0",
                    "null",
                    "256.0.0.1",
                    "1.2.3",
                    "1.2.3.\u00e9",
            };
            for (String bad : rejectedStrings) {
                try (WebSocketClient client = connectSchemaClient(port);
                     QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer buf = new QwpTableBuffer("str_to_ipv4_bounds")) {
                    addVarcharRow(buf, 99, bad);
                    WebSocketResponse resp = sendTable(client, encoder, buf);
                    Assert.assertEquals(bad, WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                    Assert.assertTrue(bad + ": " + resp.getErrorMessage(),
                            resp.getErrorMessage().contains("column=c"));
                }
            }

            // Verify the server rejects TYPE_BINARY for an IPV4 target even with valid IPv4 ASCII bytes or NULL.
            for (boolean isNull : new boolean[]{false, true}) {
                try (WebSocketClient client = connectSchemaClient(port);
                     QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer buf = new QwpTableBuffer("str_to_ipv4_bounds")) {
                    buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(100);
                    QwpTableBuffer.ColumnBuffer col = buf.getOrCreateColumn("c", QwpConstants.TYPE_BINARY, true);
                    if (isNull) {
                        col.addNull();
                    } else {
                        col.addBinary("1.2.3.4".getBytes(StandardCharsets.UTF_8));
                    }
                    buf.nextRow();
                    WebSocketResponse resp = sendTable(client, encoder, buf);
                    Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                    Assert.assertTrue(resp.getErrorMessage(), resp.getErrorMessage().contains("column=c"));
                }
            }

            drainWalQueue();
            assertQuery("SELECT k, c, c IS NULL n FROM str_to_ipv4_bounds ORDER BY k")
                    .noLeakCheck().expectSize()
                    .returns("""
                            k\tc\tn
                            1\t0.0.0.1\tfalse
                            2\t10.0.0.1\tfalse
                            3\t128.0.0.0\tfalse
                            4\t192.168.1.1\tfalse
                            5\t255.255.255.255\tfalse
                            6\t\ttrue
                            """);
        });
    }

    private static void addVarcharRow(QwpTableBuffer buf, int key, String value) {
        buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(key);
        QwpTableBuffer.ColumnBuffer col = buf.getOrCreateColumn("c", QwpConstants.TYPE_VARCHAR, true);
        if (value == null) {
            col.addNull();
        } else {
            col.addString(value);
        }
        buf.nextRow();
    }

    private static WebSocketResponse sendTable(
            WebSocketClient client, QwpWebSocketEncoder encoder, QwpTableBuffer buf
    ) {
        encoder.getBuffer().reset();
        int len = encoder.encode(buf);
        client.sendBinary(encoder.getBuffer().getBufferPtr(), len);
        return receiveResponse(client);
    }

    private static void addDateRow(QwpTableBuffer buf, int key, long millis) {
        buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(key);
        buf.getOrCreateColumn("c", QwpConstants.TYPE_DATE, true).addLong(millis);
        buf.nextRow();
    }

    private static void addNullDateRow(QwpTableBuffer buf, int key) {
        buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(key);
        buf.getOrCreateColumn("c", QwpConstants.TYPE_DATE, true).addNull();
        buf.nextRow();
    }

    private static void addTimestampRow(QwpTableBuffer buf, byte wireType, int key, long value) {
        buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(key);
        buf.getOrCreateColumn("c", wireType, true).addLong(value);
        buf.nextRow();
    }

    private static void addNullTimestampRow(QwpTableBuffer buf, byte wireType, int key) {
        buf.getOrCreateColumn("k", QwpConstants.TYPE_INT, false).addInt(key);
        buf.getOrCreateColumn("c", wireType, true).addNull();
        buf.nextRow();
    }

    private static void assertColumnWire(byte[] bytes, int expectedType) throws Exception {
        long address = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < bytes.length; i++) {
                Unsafe.putByte(address + i, bytes[i]);
            }
            QwpMessageCursor cursor = new QwpMessageCursor();
            cursor.of(address, bytes.length, new ObjList<>());
            Assert.assertTrue(cursor.hasNextTable());
            QwpTableBlockCursor table = cursor.nextTable();
            Assert.assertEquals(expectedType, table.getColumnDef(0).getTypeCode());
            Assert.assertFalse(cursor.hasNextTable());
        } finally {
            Unsafe.free(address, bytes.length, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static String autoSenderConfig(int port) {
        return "ws::addr=localhost:" + port
                + ";schema_mode=auto;auto_flush_rows=2147483647;auto_flush_bytes=0;"
                + "auto_flush_interval=2147483646;close_flush_timeout_millis=0;";
    }

    private static byte[] copy(QwpWebSocketEncoder encoder, int length) {
        byte[] bytes = new byte[length];
        long address = encoder.getBuffer().getBufferPtr();
        for (int i = 0; i < length; i++) {
            bytes[i] = Unsafe.getByte(address + i);
        }
        return bytes;
    }

    private static void sendBytes(WebSocketClient client, byte[] bytes) {
        long address = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < bytes.length; i++) {
                Unsafe.putByte(address + i, bytes[i]);
            }
            client.sendBinary(address, bytes.length);
        } finally {
            Unsafe.free(address, bytes.length, MemoryTag.NATIVE_DEFAULT);
        }
    }
}
