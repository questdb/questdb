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

import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import org.junit.Assert;
import org.junit.Test;

import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.connectLegacyClient;
import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.connectSchemaClient;
import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.receiveResponse;

/**
 * Pins which wire types the server converts into which column types.
 * <p>
 * The server enforces the same wire-type conversion matrix on every connection,
 * whether or not the client negotiated schema support, and rejects every other pair.
 */
public class QwpWireTypeMatrixE2ETest extends AbstractQwpWebSocketTest {
    private static final String[] COLUMN_TYPES = {
            "BOOLEAN", "BYTE", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMP_NS",
            "STRING", "VARCHAR", "SYMBOL", "IPV4", "UUID", "CHAR",
            "DECIMAL(2,1)", "DECIMAL(4,2)", "DECIMAL(9,3)", "DECIMAL(18,2)", "DECIMAL(38,4)", "DECIMAL(76,6)",
            "LONG256", "GEOHASH(4c)", "BINARY", "DOUBLE[]"
    };
    private static final String DECIMALS = "DECIMAL(2,1), DECIMAL(4,2), DECIMAL(9,3), DECIMAL(18,2), DECIMAL(38,4), DECIMAL(76,6)";
    private static final String NUMBERS = "BYTE, SHORT, INT, LONG, FLOAT, DOUBLE";
    // Text a text wire type sends: one value for each column type that parses text.
    private static final String[] TEXT = {
            "true", "7", "1.5", "a", "1.2.3.4", "11111111-2222-3333-4444-555555555555",
            "1970-01-02T00:00:00.000Z", "2024-02-29T12:34:56.789123Z", "0x01", "sp05"
    };
    // Each wire type with the column types that take it.
    private static final Wire[] WIRES = {
            new Wire("BOOLEAN", QwpConstants.TYPE_BOOLEAN, false, 1, (c, i) -> c.addBoolean(true),
                    "BOOLEAN, " + NUMBERS + ", STRING, VARCHAR"),
            new Wire("BYTE", QwpConstants.TYPE_BYTE, false, 1, (c, i) -> c.addByte((byte) 7),
                    NUMBERS + ", DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR, SYMBOL, " + DECIMALS),
            new Wire("SHORT", QwpConstants.TYPE_SHORT, false, 1, (c, i) -> c.addShort((short) 7),
                    NUMBERS + ", DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR, SYMBOL, " + DECIMALS),
            new Wire("INT", QwpConstants.TYPE_INT, true, 1, (c, i) -> c.addInt(7),
                    NUMBERS + ", DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR, SYMBOL, IPV4, " + DECIMALS),
            new Wire("LONG", QwpConstants.TYPE_LONG, true, 1, (c, i) -> c.addLong(7),
                    NUMBERS + ", DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR, SYMBOL, " + DECIMALS),
            new Wire("FLOAT", QwpConstants.TYPE_FLOAT, true, 1, (c, i) -> c.addFloat(7),
                    NUMBERS + ", STRING, VARCHAR, SYMBOL, " + DECIMALS),
            new Wire("DOUBLE", QwpConstants.TYPE_DOUBLE, true, 1, (c, i) -> c.addDouble(7),
                    NUMBERS + ", STRING, VARCHAR, SYMBOL, " + DECIMALS),
            new Wire("CHAR", QwpConstants.TYPE_CHAR, false, 1, (c, i) -> c.addShort((short) 'a'),
                    "STRING, VARCHAR, CHAR"),
            new Wire("DATE", QwpConstants.TYPE_DATE, true, 1, (c, i) -> c.addLong(7),
                    "DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR"),
            new Wire("TIMESTAMP", QwpConstants.TYPE_TIMESTAMP, true, 1, (c, i) -> c.addLong(7),
                    "DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR"),
            new Wire("TIMESTAMP_NANOS", QwpConstants.TYPE_TIMESTAMP_NANOS, true, 1, (c, i) -> c.addLong(7),
                    "DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR"),
            new Wire("IPv4", QwpConstants.TYPE_IPv4, true, 1, (c, i) -> c.addIPv4(0x01020304),
                    "STRING, VARCHAR, IPV4"),
            new Wire("UUID", QwpConstants.TYPE_UUID, true, 1, (c, i) -> c.addUuid(0x1111111122223333L, 0x4444555555555555L),
                    "STRING, VARCHAR, UUID"),
            new Wire("LONG256", QwpConstants.TYPE_LONG256, true, 1, (c, i) -> c.addLong256(1, 2, 3, 4),
                    "STRING, VARCHAR, LONG256"),
            new Wire("GEOHASH", QwpConstants.TYPE_GEOHASH, true, 1, (c, i) -> c.addGeoHash(0b1010_1010_1010_1010_1010L, 20),
                    "STRING, VARCHAR, GEOHASH(4c)"),
            new Wire("DECIMAL64", QwpConstants.TYPE_DECIMAL64, true, 1, (c, i) -> c.addDecimal64(new Decimal64(15, 1)),
                    "FLOAT, DOUBLE, STRING, VARCHAR, " + DECIMALS),
            new Wire("DECIMAL128", QwpConstants.TYPE_DECIMAL128, true, 1, (c, i) -> c.addDecimal128(Decimal128.fromLong(15, 1)),
                    "FLOAT, DOUBLE, STRING, VARCHAR, " + DECIMALS),
            new Wire("DECIMAL256", QwpConstants.TYPE_DECIMAL256, true, 1, (c, i) -> c.addDecimal256(Decimal256.fromLong(15, 1)),
                    "FLOAT, DOUBLE, STRING, VARCHAR, " + DECIMALS),
            new Wire("SYMBOL", QwpConstants.TYPE_SYMBOL, true, TEXT.length, (c, i) -> c.addSymbol(TEXT[i]),
                    "STRING, VARCHAR, SYMBOL"),
            new Wire("VARCHAR", QwpConstants.TYPE_VARCHAR, true, TEXT.length, (c, i) -> c.addString(TEXT[i]),
                    "BOOLEAN, " + NUMBERS + ", DATE, TIMESTAMP, TIMESTAMP_NS, STRING, VARCHAR, SYMBOL, IPV4, UUID, CHAR, "
                            + DECIMALS + ", LONG256, GEOHASH(4c), BINARY"),
            // The server reads a BINARY value as text wherever it parses text. The
            // bytes below are no text any column type takes, so only the NULL row
            // shows those pairs.
            new Wire("BINARY", QwpConstants.TYPE_BINARY, true, 1, (c, i) -> c.addBinary(new byte[]{1, 2}),
                    "BOOLEAN, " + NUMBERS + ", DATE, TIMESTAMP, TIMESTAMP_NS, UUID, " + DECIMALS + ", LONG256, GEOHASH(4c), BINARY"),
            new Wire("DOUBLE_ARRAY", QwpConstants.TYPE_DOUBLE_ARRAY, true, 1, (c, i) -> c.addDoubleArray(new double[]{1.5, 2.5}),
                    "DOUBLE[]"),
    };

    @Test
    public void testConnectionWithSchemaSupport() throws Exception {
        assertWireTypeMatrix(true);
    }

    @Test
    public void testConnectionWithoutSchemaSupport() throws Exception {
        assertWireTypeMatrix(false);
    }

    @Test
    public void testDesignatedTimestampInvalidWireTypeDoesNotLosePriorFrame() throws Exception {
        runInContext(port -> {
            execute("CREATE TABLE ts_batch_keep (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                long key = 1;
                for (byte badType : new byte[]{QwpConstants.TYPE_VARCHAR, QwpConstants.TYPE_INT}) {
                    try (WebSocketClient client = connectSchemaClient(port)) {
                        long rowKey = key;
                        sendFrame(client, encoder, "ts_batch_keep", buf -> {
                            buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, false).addLong(rowKey);
                            buf.getOrCreateColumn("ts", QwpConstants.TYPE_TIMESTAMP, false).addLong(rowKey * 1_000_000L);
                            buf.nextRow();
                        });
                        sendFrame(client, encoder, "ts_batch_keep", buf -> {
                            buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, false).addLong(99);
                            QwpTableBuffer.ColumnBuffer ts = buf.getOrCreateColumn("ts", badType, false);
                            if (badType == QwpConstants.TYPE_VARCHAR) {
                                ts.addString("2024-01-01T00:00:00.000000Z");
                            } else {
                                ts.addInt(2);
                            }
                            buf.nextRow();
                        });

                        WebSocketResponse ok = receiveResponse(client);
                        Assert.assertTrue(ok.getErrorMessage(), ok.isSuccess());
                        Assert.assertEquals(0, ok.getSequence());

                        WebSocketResponse err = receiveResponse(client);
                        Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, err.getStatus());
                        Assert.assertTrue(err.getErrorMessage(), err.getErrorMessage().contains("column=ts"));
                    }
                    key++;
                }

                WebSocketResponse after = sendFrame(port, true, encoder, "ts_batch_keep", buf -> {
                    buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, false).addLong(3);
                    buf.getOrCreateColumn("ts", QwpConstants.TYPE_TIMESTAMP, false).addLong(3_000_000L);
                    buf.nextRow();
                });
                Assert.assertTrue(after.getErrorMessage(), after.isSuccess());
            }

            drainWalQueue();
            assertQuery("SELECT k, cast(ts AS LONG) ts FROM ts_batch_keep ORDER BY ts")
                    .noLeakCheck().expectSize().returns("""
                            k\tts
                            1\t1000000
                            2\t2000000
                            3\t3000000
                            """);
        });
    }

    @Test
    public void testDesignatedTimestampLongWireEdgeCases() throws Exception {
        runInContext(port -> {
            execute("CREATE TABLE ts_long_edge (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                WebSocketResponse r1 = sendFrame(port, false, encoder, "ts_long_edge", buf -> {
                    QwpTableBuffer.ColumnBuffer k = buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, false);
                    QwpTableBuffer.ColumnBuffer ts = buf.getOrCreateColumn("ts", QwpConstants.TYPE_LONG, false);
                    k.addLong(1);
                    ts.addLong(2_000_000L);
                    buf.nextRow();
                    k.addLong(2);
                    ts.addLong(1_000_000L);
                    buf.nextRow();
                    k.addLong(3);
                    ts.addLong(3_000_000L);
                    buf.nextRow();
                });
                Assert.assertTrue(r1.getErrorMessage(), r1.isSuccess());

                WebSocketResponse r2 = sendFrame(port, false, encoder, "ts_long_edge", buf -> {
                    QwpTableBuffer.ColumnBuffer k = buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, true);
                    QwpTableBuffer.ColumnBuffer ts = buf.getOrCreateColumn("ts", QwpConstants.TYPE_LONG, true);
                    k.addLong(4);
                    ts.addLong(4_000_000L);
                    buf.nextRow();
                    k.addLong(5);
                    ts.addNull();
                    buf.nextRow();
                });
                Assert.assertTrue(r2.getErrorMessage(), r2.isSuccess());

                WebSocketResponse r3 = sendFrame(port, false, encoder, "ts_long_edge", buf -> {
                    buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, true).addLong(6);
                    buf.getOrCreateColumn("ts", QwpConstants.TYPE_LONG, true).addNull();
                    buf.nextRow();
                });
                Assert.assertTrue(r3.getErrorMessage(), r3.isSuccess());

                for (boolean withNullBitmap : new boolean[]{false, true}) {
                    WebSocketResponse resp = sendFrame(port, false, encoder, "ts_long_edge", buf -> {
                        QwpTableBuffer.ColumnBuffer k = buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, withNullBitmap);
                        QwpTableBuffer.ColumnBuffer ts = buf.getOrCreateColumn("ts", QwpConstants.TYPE_LONG, withNullBitmap);
                        k.addLong(99);
                        ts.addLong(Long.MIN_VALUE);
                        buf.nextRow();
                        if (withNullBitmap) {
                            k.addLong(100);
                            ts.addNull();
                            buf.nextRow();
                        }
                    });
                    Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                    Assert.assertTrue(resp.getErrorMessage(), resp.getErrorMessage().contains("column=ts"));
                }
            }

            drainWalQueue();
            assertQuery("SELECT k, cast(ts AS LONG) ts FROM ts_long_edge WHERE k <= 4 ORDER BY ts")
                    .noLeakCheck().returns("""
                            k\tts
                            2\t1000000
                            1\t2000000
                            3\t3000000
                            4\t4000000
                            """);
            assertQuery("SELECT count() FROM ts_long_edge WHERE k IN (5, 6) AND ts > '2020-01-01T00:00:00.000000Z'")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            assertQuery("SELECT count() FROM ts_long_edge")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n6\n");
        });
    }

    @Test
    public void testDesignatedTimestampPrecisionConversionAndOverflow() throws Exception {
        runInContext(port -> {
            execute("CREATE TABLE ts_conv_micro (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ts_conv_nano (k LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                WebSocketResponse r1 = sendFrame(port, false, encoder, "ts_conv_micro", buf -> {
                    QwpTableBuffer.ColumnBuffer k = buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, true);
                    QwpTableBuffer.ColumnBuffer ts = buf.getOrCreateColumn("ts", QwpConstants.TYPE_TIMESTAMP_NANOS, true);
                    k.addLong(1);
                    ts.addLong(2_000_000_000L);
                    buf.nextRow();
                    k.addLong(2);
                    ts.addLong(1_000_000_000L);
                    buf.nextRow();
                    k.addLong(3);
                    ts.addLong(3_000_000_000L);
                    buf.nextRow();
                    k.addLong(4);
                    ts.addNull();
                    buf.nextRow();
                });
                Assert.assertTrue(r1.getErrorMessage(), r1.isSuccess());

                WebSocketResponse r2 = sendFrame(port, false, encoder, "ts_conv_nano", buf -> {
                    buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, false).addLong(1);
                    buf.getOrCreateColumn("ts", QwpConstants.TYPE_TIMESTAMP, false).addLong(5_000L);
                    buf.nextRow();
                });
                Assert.assertTrue(r2.getErrorMessage(), r2.isSuccess());

                for (long overflowMicros : new long[]{Long.MAX_VALUE / 1000 + 1, Long.MIN_VALUE / 1000 - 1}) {
                    WebSocketResponse resp = sendFrame(port, false, encoder, "ts_conv_nano", buf -> {
                        buf.getOrCreateColumn("k", QwpConstants.TYPE_LONG, false).addLong(99);
                        buf.getOrCreateColumn("ts", QwpConstants.TYPE_TIMESTAMP, false).addLong(overflowMicros);
                        buf.nextRow();
                    });
                    Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                    Assert.assertTrue(resp.getErrorMessage(), resp.getErrorMessage().contains("timestamp overflow"));
                }
            }

            drainWalQueue();
            assertQuery("SELECT k, cast(ts AS LONG) ts FROM ts_conv_micro WHERE k <= 3 ORDER BY ts")
                    .noLeakCheck().returns("""
                            k\tts
                            2\t1000000
                            1\t2000000
                            3\t3000000
                            """);
            assertQuery("SELECT count() FROM ts_conv_micro WHERE k = 4 AND ts > '2020-01-01T00:00:00.000000Z'")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            assertQuery("SELECT k, cast(ts AS LONG) ts FROM ts_conv_nano ORDER BY ts")
                    .noLeakCheck().expectSize().returns("k\tts\n1\t5000000\n");
        });
    }

    @Test
    public void testDesignatedTimestampRejectionDoesNotAddPrecedingNewColumn() throws Exception {
        runInContext(port -> {
            execute("CREATE TABLE ts_no_stray_col (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                WebSocketResponse resp = sendFrame(port, false, encoder, "ts_no_stray_col", buf -> {
                    buf.getOrCreateColumn("new_col", QwpConstants.TYPE_LONG, false).addLong(42);
                    buf.getOrCreateColumn("ts", QwpConstants.TYPE_INT, false).addInt(1);
                    buf.nextRow();
                });
                Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, resp.getStatus());
                Assert.assertTrue(resp.getErrorMessage(), resp.getErrorMessage().contains("column=ts"));
            }

            drainWalQueue();
            assertQuery("SELECT \"column\", type FROM table_columns('ts_no_stray_col')")
                    .noLeakCheck().noRandomAccess().returns("""
                            column\ttype
                            k\tLONG
                            ts\tTIMESTAMP
                            """);
            assertQuery("SELECT count() FROM ts_no_stray_col")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testDesignatedTimestampRejectsMistypedSettersWithSchemaModeOff() throws Exception {
        runInContext(port -> {
            execute("CREATE TABLE ts_mistyped_off (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            List<Consumer<QwpWebSocketSender>> mistypedBatches = List.of(
                    s -> {
                        s.table("ts_mistyped_off").longColumn("k", 1).byteColumn("ts", (byte) 1).atNow();
                        s.table("ts_mistyped_off").longColumn("k", 2).byteColumn("ts", (byte) 2).atNow();
                    },
                    s -> {
                        s.table("ts_mistyped_off").longColumn("k", 1).shortColumn("ts", (short) 1).atNow();
                        s.table("ts_mistyped_off").longColumn("k", 2).shortColumn("ts", (short) 2).atNow();
                    },
                    s -> {
                        s.table("ts_mistyped_off").longColumn("k", 1).intColumn("ts", 1).atNow();
                        s.table("ts_mistyped_off").longColumn("k", 2).intColumn("ts", 2).atNow();
                    },
                    s -> s.table("ts_mistyped_off").longColumn("k", 1).intColumn("ts", 1).atNow(),
                    s -> {
                        s.table("ts_mistyped_off").longColumn("k", 1).floatColumn("ts", 1.5f).atNow();
                        s.table("ts_mistyped_off").longColumn("k", 2).floatColumn("ts", 2.5f).atNow();
                    },
                    s -> s.table("ts_mistyped_off").longColumn("k", 1).doubleColumn("ts", Double.longBitsToDouble(1_000_000L)).atNow(),
                    s -> s.table("ts_mistyped_off").longColumn("k", 1).boolColumn("ts", true).atNow(),
                    s -> s.table("ts_mistyped_off").longColumn("k", 1).stringColumn("ts", "1970-01-01T00:00:01.000000Z").atNow()
            );

            for (Consumer<QwpWebSocketSender> batch : mistypedBatches) {
                CompletableFuture<SenderError> terminal = new CompletableFuture<>();
                QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                        .address("localhost:" + port)
                        .schemaMode(Sender.SchemaMode.OFF)
                        .errorHandler(err -> {
                            if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                                terminal.complete(err);
                            }
                        })
                        .closeFlushTimeoutMillis(0)
                        .build();
                try {
                    batch.accept(sender);
                    try {
                        sender.flush();
                    } catch (LineSenderServerException ignore) {
                        // terminal error already latched
                    }
                    SenderError err = terminal.get(30, TimeUnit.SECONDS);
                    Assert.assertEquals(SenderError.Category.SCHEMA_MISMATCH, err.getCategory());
                } finally {
                    try {
                        sender.close();
                    } catch (LineSenderServerException ignore) {
                        // close() rethrows a latched terminal error if flush() returned before it latched
                    }
                }
            }

            try (QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                    .address("localhost:" + port)
                    .schemaMode(Sender.SchemaMode.OFF)
                    .build()) {
                sender.table("ts_mistyped_off").longColumn("k", 7).at(7_000_000L, ChronoUnit.MICROS);
                long fsn = sender.flushAndGetSequence();
                Assert.assertTrue(sender.awaitAckedFsn(fsn, 10_000));
            }

            drainWalQueue();
            assertQuery("SELECT k, cast(ts AS LONG) ts FROM ts_mistyped_off ORDER BY ts")
                    .noLeakCheck().expectSize().returns("k\tts\n7\t7000000\n");
        });
    }

    @Test
    public void testDesignatedTimestampWireTypeMatrixWithSchemaSupport() throws Exception {
        assertDesignatedTimestampWireTypeMatrix(true);
    }

    @Test
    public void testDesignatedTimestampWireTypeMatrixWithoutSchemaSupport() throws Exception {
        assertDesignatedTimestampWireTypeMatrix(false);
    }

    private static void sendFrame(
            WebSocketClient client,
            QwpWebSocketEncoder encoder,
            String table,
            Consumer<QwpTableBuffer> writer
    ) {
        try (QwpTableBuffer buffer = new QwpTableBuffer(table)) {
            writer.accept(buffer);
            encoder.getBuffer().reset();
            int length = encoder.encode(buffer);
            client.sendBinary(encoder.getBuffer().getBufferPtr(), length);
        }
    }

    private static WebSocketResponse sendFrame(
            int port,
            boolean isSchemaSupported,
            QwpWebSocketEncoder encoder,
            String table,
            Consumer<QwpTableBuffer> writer
    ) {
        try (WebSocketClient client = isSchemaSupported ? connectSchemaClient(port) : connectLegacyClient(port)) {
            sendFrame(client, encoder, table, writer);
            return receiveResponse(client);
        }
    }

    // Sends one row of the wire type to the named column, on a connection of its
    // own because the server answers a rejected frame with an error.
    private static WebSocketResponse sendRow(
            int port,
            boolean isSchemaSupported,
            QwpWebSocketEncoder encoder,
            String table,
            String columnName,
            Wire wire,
            int value,
            long key
    ) {
        return sendFrame(port, isSchemaSupported, encoder, table, buffer -> {
            buffer.getOrCreateColumn("k", QwpConstants.TYPE_LONG, true).addLong(key);
            QwpTableBuffer.ColumnBuffer column = buffer.getOrCreateColumn(columnName, wire.type, wire.hasNullBitmap);
            if (value < wire.valueCount) {
                wire.writer.write(column, value);
            } else {
                column.addNull();
            }
            buffer.nextRow();
        });
    }

    private void assertDesignatedTimestampWireTypeMatrix(boolean isSchemaSupported) throws Exception {
        String[] designatedTypes = {"TIMESTAMP", "TIMESTAMP_NS"};
        List<String> allowed = List.of("LONG", "TIMESTAMP", "TIMESTAMP_NANOS");
        runInContext(port -> {
            List<String> failures = new ArrayList<>();
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                for (int t = 0; t < designatedTypes.length; t++) {
                    String columnType = designatedTypes[t];
                    String table = "wire_designated_matrix_" + t;
                    execute("CREATE TABLE " + table + " (k LONG, ts " + columnType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
                    long storedCount = 0;
                    for (Wire wire : WIRES) {
                        boolean isExpected = allowed.contains(wire.name);
                        boolean isTaken = false;
                        int rowCount = wire.hasNullBitmap ? wire.valueCount + 1 : wire.valueCount;
                        for (int v = 0; v < rowCount; v++) {
                            String tsColName = (v % 2 == 0) ? "ts" : "TS";
                            WebSocketResponse response = sendRow(
                                    port, isSchemaSupported, encoder, table, tsColName, wire, v, storedCount
                            );
                            if (response.isSuccess()) {
                                isTaken = true;
                                storedCount++;
                            } else if (!isExpected) {
                                String errorMessage = response.getErrorMessage();
                                if (response.getStatus() != WebSocketResponse.STATUS_SCHEMA_MISMATCH) {
                                    failures.add(wire.name + " -> designated " + columnType + " [row=" + v
                                            + "]: expected STATUS_SCHEMA_MISMATCH, got status="
                                            + response.getStatus() + " (" + errorMessage + ')');
                                } else if (errorMessage == null || !errorMessage.contains("column=" + tsColName)) {
                                    failures.add(wire.name + " -> designated " + columnType + " [row=" + v
                                            + "]: missing column name in error: " + errorMessage);
                                }
                            } else {
                                failures.add(wire.name + " -> designated " + columnType + " [row=" + v
                                        + "]: unexpected failure status=" + response.getStatus()
                                        + " (" + response.getErrorMessage() + ')');
                            }
                        }
                        if (isTaken != isExpected) {
                            failures.add(wire.name + " -> designated " + columnType + (isTaken ? ": taken" : ": rejected"));
                        }
                    }
                    Assert.assertEquals(6, storedCount);
                    drainWalQueue();
                    assertQuery("SELECT count() FROM " + table)
                            .noLeakCheck().noRandomAccess().expectSize()
                            .returns("count\n6\n");
                    // Explicit rows for LONG(7), TIMESTAMP(7), TIMESTAMP_NANOS(7):
                    // micros column stores 7, 7, 0 (7ns / 1000); nanos column stores 7, 7000 (7us * 1000), 7.
                    String expectedExplicit = t == 0 ? "ts\n0\n7\n7\n" : "ts\n7\n7\n7000\n";
                    assertQuery("SELECT cast(ts AS LONG) ts FROM " + table + " WHERE ts < '2020-01-01' ORDER BY ts")
                            .noLeakCheck().returns(expectedExplicit);
                }
            }
            Assert.assertEquals(String.join("\n", failures), 0, failures.size());
        }, 65_536, Integer.MAX_VALUE, Integer.MAX_VALUE);
    }

    // A column type takes a wire type when the server stores at least one of the wire
    // type's rows. A wire type with a null bitmap also sends a NULL row, which every
    // conversion the server has for the pair stores, whatever it makes of the values.
    private void assertWireTypeMatrix(boolean isSchemaSupported) throws Exception {
        runInContext(port -> {
            List<String> failures = new ArrayList<>();
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                for (int t = 0; t < COLUMN_TYPES.length; t++) {
                    String columnType = COLUMN_TYPES[t];
                    String table = "wire_matrix_" + t;
                    execute("CREATE TABLE " + table + " (k LONG, c " + columnType + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    long storedCount = 0;
                    for (Wire wire : WIRES) {
                        boolean isExpected = wire.columnTypes.contains(columnType);
                        boolean isTaken = false;
                        int rowCount = wire.hasNullBitmap ? wire.valueCount + 1 : wire.valueCount;
                        for (int v = 0; v < rowCount; v++) {
                            WebSocketResponse response = sendRow(port, isSchemaSupported, encoder, table, "c", wire, v, storedCount);
                            if (response.isSuccess()) {
                                isTaken = true;
                                storedCount++;
                            } else if (!isExpected) {
                                String errorMessage = response.getErrorMessage();
                                if (response.getStatus() != WebSocketResponse.STATUS_SCHEMA_MISMATCH) {
                                    failures.add(wire.name + " -> " + columnType + " [row=" + v + "]: expected STATUS_SCHEMA_MISMATCH, got status="
                                            + response.getStatus() + " (" + errorMessage + ')');
                                } else if (errorMessage == null || !errorMessage.contains("column=c")) {
                                    failures.add(wire.name + " -> " + columnType + " [row=" + v + "]: missing column name in error: " + errorMessage);
                                }
                            }
                        }
                        if (isTaken != isExpected) {
                            failures.add(wire.name + " -> " + columnType + (isTaken ? ": taken" : ": rejected"));
                        }
                    }
                    drainWalQueue();
                    // A rejected frame stores nothing and a taken frame stores its row.
                    assertQuery("SELECT count() FROM " + table)
                            .noLeakCheck().noRandomAccess().expectSize()
                            .returns("count\n" + storedCount + '\n');
                }
            }
            Assert.assertEquals(String.join("\n", failures), 0, failures.size());
        }, 65_536, Integer.MAX_VALUE, Integer.MAX_VALUE);
    }

    @FunctionalInterface
    private interface ValueWriter {
        void write(QwpTableBuffer.ColumnBuffer column, int index);
    }

    private static final class Wire {
        private final List<String> columnTypes;
        private final boolean hasNullBitmap;
        private final String name;
        private final byte type;
        private final int valueCount;
        private final ValueWriter writer;

        private Wire(
                String name,
                byte type,
                boolean hasNullBitmap,
                int valueCount,
                ValueWriter writer,
                String columnTypes
        ) {
            this.name = name;
            this.type = type;
            this.hasNullBitmap = hasNullBitmap;
            this.valueCount = valueCount;
            this.writer = writer;
            this.columnTypes = Arrays.asList(columnTypes.split(", "));
        }
    }
}
