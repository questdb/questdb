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

package io.questdb.test.cutlass.qwp;

import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.qwp.QwpTableBlockTestFixtures.WireWriter;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * The QWP version of a query connection on the wire: what each upgrade carrier
 * negotiates, that every frame carries the negotiated version, and the column
 * types each version can carry. A connection that negotiated version 1 fails a
 * query whose result has an INTERVAL, NULL or LONG128 column, as it always did,
 * and one that negotiated version 3 streams such columns. No connection runs at
 * version 2, which QuestDB 9.4.0 to 9.4.2 negotiate for an earlier wire
 * format: a client that asks for it, as their clients do, gets version 1. A
 * version 3 connection also sends a STRING column as STRING, and its column
 * descriptors carry the precision of a DECIMAL column and the dimensions of an
 * array column, where version 1 sends VARCHAR and bare type codes. The Java
 * client reading the columns is {@code QwpEgressTypesExhaustiveTest}'s; this
 * pins the server's own bytes.
 */
public class QwpEgressVersionWireTest extends AbstractQwpBootstrapTest {

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testVersion1ConnectionFailsQueriesWithVersion3Columns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain ignored = startFragmented()) {
                // a client that names no version
                assertVersion1ConnectionFailsQueriesWithVersion3Columns("", "");
                // a client of QuestDB 9.4.0 to 9.4.2, and a browser that asks as one
                assertVersion1ConnectionFailsQueriesWithVersion3Columns("", "X-QWP-Max-Version: 2\r\n");
                assertVersion1ConnectionFailsQueriesWithVersion3Columns("?qwp_max_version=2", "");
            }
        });
    }

    @Test
    public void testVersion3ResultBatchCarriesLong128Columns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignored = startFragmented();
                    Socket socket = new Socket("127.0.0.1", HTTP_PORT)
            ) {
                socket.setSoTimeout(60_000);
                QwpWireTestFixtures.performReadHandshake(socket, "?qwp_max_version=3", "");
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                QwpWireTestFixtures.assertQwpMessageKind(
                        QwpWireTestFixtures.readServerFrame(in),
                        QwpEgressMsgKind.SERVER_INFO,
                        QwpConstants.VERSION_3
                );

                // one NULL half leaves a value, two make a NULL
                sendQuery(out, 1, "SELECT to_long128(1, 2) l, to_long128(-1, NULL) h, to_long128(NULL, NULL) n");
                byte[] batch = QwpWireTestFixtures.readServerFrame(in);
                QwpWireTestFixtures.assertQwpMessageKind(batch, QwpEgressMsgKind.RESULT_BATCH, QwpConstants.VERSION_3);

                WireWriter expected = resultBatchPrelude()
                        .tableHeader(1)
                        .schema(
                                new String[]{"l", "h", "n"},
                                new byte[]{QwpConstants.TYPE_LONG128, QwpConstants.TYPE_LONG128, QwpConstants.TYPE_LONG128}
                        )
                        // l: null flag, the low half, the high half
                        .u8(0).i64(1).i64(2)
                        // h: null flag, the low half, the high half
                        .u8(0).i64(-1).i64(Long.MIN_VALUE)
                        // n: null flag, the bitmap of row 0, no value
                        .u8(1).u8(0b1);
                Assert.assertArrayEquals(
                        expected.toByteArray(),
                        Arrays.copyOfRange(batch, QwpConstants.HEADER_SIZE, batch.length)
                );
                QwpWireTestFixtures.assertQwpMessageKind(
                        QwpWireTestFixtures.readServerFrame(in),
                        QwpEgressMsgKind.RESULT_END,
                        QwpConstants.VERSION_3
                );
            }
        });
    }

    @Test
    public void testVersion3ResultBatchCarriesNullAndIntervalColumns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignored = startFragmented();
                    Socket socket = new Socket("127.0.0.1", HTTP_PORT)
            ) {
                socket.setSoTimeout(60_000);
                QwpWireTestFixtures.performReadHandshake(socket, "?qwp_max_version=3", "");
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                QwpWireTestFixtures.assertQwpMessageKind(
                        QwpWireTestFixtures.readServerFrame(in),
                        QwpEgressMsgKind.SERVER_INFO,
                        QwpConstants.VERSION_3
                );

                sendQuery(out, 1, "SELECT NULL n, 7 x, interval(1::TIMESTAMP_NS, 2::TIMESTAMP_NS) i");
                byte[] batch = QwpWireTestFixtures.readServerFrame(in);
                QwpWireTestFixtures.assertQwpMessageKind(batch, QwpEgressMsgKind.RESULT_BATCH, QwpConstants.VERSION_3);

                WireWriter expected = resultBatchPrelude()
                        .tableHeader(1)
                        .schema(
                                new String[]{"n", "x", "i"},
                                new byte[]{QwpConstants.TYPE_NULL, QwpConstants.TYPE_INT, QwpConstants.TYPE_INTERVAL}
                        )
                        // n: nothing
                        // x: null flag, value
                        .u8(0).u32(7)
                        // i: null flag, unit, lo, hi
                        .u8(0).u8(QwpConstants.INTERVAL_UNIT_NANOS).i64(1).i64(2);
                Assert.assertArrayEquals(
                        expected.toByteArray(),
                        Arrays.copyOfRange(batch, QwpConstants.HEADER_SIZE, batch.length)
                );
                QwpWireTestFixtures.assertQwpMessageKind(
                        QwpWireTestFixtures.readServerFrame(in),
                        QwpEgressMsgKind.RESULT_END,
                        QwpConstants.VERSION_3
                );

                // and a QUERY_ERROR carries the version too
                sendQuery(out, 2, "SELECT nope FROM long_sequence(1)");
                QwpWireTestFixtures.assertQwpMessageKind(
                        QwpWireTestFixtures.readServerFrame(in),
                        QwpEgressMsgKind.QUERY_ERROR,
                        QwpConstants.VERSION_3
                );
            }
        });
    }

    @Test
    public void testVersionCarriers() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain ignored = startFragmented()) {
                // neither carrier: version 1, as with every client before version 3
                assertNegotiatedVersion(1, "", "");
                assertNegotiatedVersion(1, "", "X-QWP-Max-Version: 1\r\n");
                assertNegotiatedVersion(3, "", "X-QWP-Max-Version: 3\r\n");
                // a client of QuestDB 9.4.0 to 9.4.2 asks for version 2, which no
                // connection runs at: the endpoint picks the version below it
                assertNegotiatedVersion(1, "", "X-QWP-Max-Version: 2\r\n");
                // the endpoint caps the client's version at its own maximum
                assertNegotiatedVersion(3, "", "X-QWP-Max-Version: 4\r\n");
                assertNegotiatedVersion(3, "", "X-QWP-Max-Version: 99\r\n");
                // a browser, which cannot set headers, names it in the URL
                assertNegotiatedVersion(3, "?qwp_max_version=3", "");
                assertNegotiatedVersion(1, "?qwp_max_version=2", "");
                assertNegotiatedVersion(1, "?qwp_max_version=1", "");
                // the URL parameter wins over a header a proxy could inject, either way
                assertNegotiatedVersion(1, "?qwp_max_version=1", "X-QWP-Max-Version: 3\r\n");
                assertNegotiatedVersion(3, "?qwp_max_version=3", "X-QWP-Max-Version: 1\r\n");
            }
        });
    }

    @Test
    public void testVersionDecidesStringTypeAndTypeDetails() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain ignored = startFragmented()) {
                assertStringDecimalAndArraySchema("?qwp_max_version=3", QwpConstants.VERSION_3);
                // a client that names no version
                assertStringDecimalAndArraySchema("", QwpConstants.VERSION);
            }
        });
    }

    /**
     * Upgrades the query endpoint and asserts the version the 101 names and the
     * one the SERVER_INFO frame carries.
     */
    private static void assertNegotiatedVersion(int expectedVersion, String query, String extraHeaders) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
            socket.setSoTimeout(60_000);
            String response = QwpWireTestFixtures.performReadHandshake(socket, query, extraHeaders);
            Assert.assertTrue(
                    "the 101 must name version " + expectedVersion + ", got: <<<" + response + ">>>",
                    response.contains("\r\nX-QWP-Version: " + expectedVersion + "\r\n")
            );
            QwpWireTestFixtures.assertQwpMessageKind(
                    QwpWireTestFixtures.readServerFrame(socket.getInputStream()),
                    QwpEgressMsgKind.SERVER_INFO,
                    (byte) expectedVersion
            );
        }
    }

    private static void assertQueryError(byte[] frame, long requestId, String message) {
        QwpWireTestFixtures.assertQwpMessageKind(frame, QwpEgressMsgKind.QUERY_ERROR);
        // msg_kind, request_id, status, message length, message
        ByteBuffer body = ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN);
        int p = QwpConstants.HEADER_SIZE + 1;
        Assert.assertEquals(requestId, body.getLong(p));
        p += 8;
        Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, frame[p++]);
        int length = body.getShort(p) & 0xFFFF;
        p += 2;
        Assert.assertEquals(message, new String(frame, p, length, StandardCharsets.UTF_8));
        Assert.assertEquals("the message ends the frame", frame.length, p + length);
    }

    /**
     * Upgrades the query endpoint with the {@code query} carrier, which must
     * negotiate {@code version}, and asserts the RESULT_BATCH of a STRING, a
     * VARCHAR, a DECIMAL and an array column: version 3 names STRING and adds
     * the precision and the dimensions to the descriptors, version 1 does not.
     * The column data is the same.
     */
    private static void assertStringDecimalAndArraySchema(String query, byte version) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
            socket.setSoTimeout(60_000);
            QwpWireTestFixtures.performReadHandshake(socket, query, "");
            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.SERVER_INFO, version);

            sendQuery(out, 1, "SELECT 'ab'::STRING s, 'cd'::VARCHAR v, 12.34::DECIMAL(10, 2) d, ARRAY[[1.5]] a");
            byte[] batch = QwpWireTestFixtures.readServerFrame(in);
            QwpWireTestFixtures.assertQwpMessageKind(batch, QwpEgressMsgKind.RESULT_BATCH, version);

            final boolean isVersion3 = version == QwpConstants.VERSION_3;
            WireWriter expected = resultBatchPrelude()
                    .tableHeader(1)
                    .varint(4) // column count
                    .columnDef("s", isVersion3 ? QwpConstants.TYPE_STRING : QwpConstants.TYPE_VARCHAR)
                    .columnDef("v", QwpConstants.TYPE_VARCHAR)
                    .columnDef("d", QwpConstants.TYPE_DECIMAL64);
            if (isVersion3) {
                expected.u8(10); // precision
            }
            expected.columnDef("a", QwpConstants.TYPE_DOUBLE_ARRAY);
            if (isVersion3) {
                expected.u8(2); // dimensions
            }
            // s and v: null flag, offsets, bytes
            for (String value : new String[]{"ab", "cd"}) {
                expected.u8(0).u32(0).u32(2).utf8(value);
            }
            // d: null flag, scale, value
            expected.u8(0).u8(2).i64(1_234);
            // a: null flag, dimension count, dimension lengths, value
            expected.u8(0).u8(2).u32(1).u32(1).i64(Double.doubleToRawLongBits(1.5));
            Assert.assertArrayEquals(
                    expected.toByteArray(),
                    Arrays.copyOfRange(batch, QwpConstants.HEADER_SIZE, batch.length)
            );
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.RESULT_END, version);
        }
    }

    /**
     * Upgrades the query endpoint with the given carriers, which must negotiate
     * version 1, and asserts that the connection fails the queries whose result
     * has an INTERVAL, a NULL or a LONG128 column, and still runs other queries.
     */
    private static void assertVersion1ConnectionFailsQueriesWithVersion3Columns(
            String query,
            String extraHeaders
    ) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
            socket.setSoTimeout(60_000);
            String response = QwpWireTestFixtures.performReadHandshake(socket, query, extraHeaders);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Version: 1\r\n"));
            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.SERVER_INFO);

            sendQuery(out, 1, "SELECT x, NULL n FROM long_sequence(1)");
            assertQueryError(QwpWireTestFixtures.readServerFrame(in), 1, "QWP egress: unsupported column type NULL");
            sendQuery(out, 2, "SELECT today() t");
            assertQueryError(QwpWireTestFixtures.readServerFrame(in), 2, "QWP egress: unsupported column type INTERVAL");
            sendQuery(out, 3, "SELECT to_long128(1, 2) l");
            assertQueryError(QwpWireTestFixtures.readServerFrame(in), 3, "QWP egress: unsupported column type LONG128");

            // the connection still runs queries
            sendQuery(out, 4, "SELECT 1 x");
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.RESULT_BATCH);
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.RESULT_END);
        }
    }

    /**
     * The RESULT_BATCH body of request 1 up to its table block: msg_kind,
     * request_id, batch_seq 0 and an empty delta dictionary.
     */
    private static WireWriter resultBatchPrelude() {
        return new WireWriter()
                .u8(QwpEgressMsgKind.RESULT_BATCH)
                .i64(1) // request_id
                .varint(0) // batch_seq
                .varint(0) // delta dictionary start
                .varint(0); // delta dictionary entries
    }

    private static void sendQuery(OutputStream out, long requestId, String sql) throws Exception {
        out.write(QwpWireTestFixtures.maskedFrame(
                WebSocketOpcode.BINARY,
                QwpWireTestFixtures.buildQueryRequest(requestId, sql)
        ));
        out.flush();
    }
}
