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
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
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
 * query whose result has an INTERVAL or NULL column, as it always did, and one
 * that negotiated version 3 streams such columns. No connection runs at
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
    public void testVersion1ConnectionFailsQueriesWithIntervalOrNullColumns() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain ignored = startFragmented()) {
                // a client that names no version
                assertVersion1ConnectionFailsQueriesWithIntervalOrNullColumns("", "");
                // a client of QuestDB 9.4.0 to 9.4.2, and a browser that asks as one
                assertVersion1ConnectionFailsQueriesWithIntervalOrNullColumns("", "X-QWP-Max-Version: 2\r\n");
                assertVersion1ConnectionFailsQueriesWithIntervalOrNullColumns("?qwp_max_version=2", "");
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

                ByteArrayOutputStream expected = new ByteArrayOutputStream();
                expected.write(QwpEgressMsgKind.RESULT_BATCH);
                expected.writeBytes(littleEndian(1L)); // request_id
                expected.write(0); // batch_seq
                expected.write(0); // delta dictionary start
                expected.write(0); // delta dictionary entries
                expected.write(0); // table name length
                expected.write(1); // row count
                expected.write(3); // column count
                writeColumnDef(expected, "n", QwpConstants.TYPE_NULL);
                writeColumnDef(expected, "x", QwpConstants.TYPE_INT);
                writeColumnDef(expected, "i", QwpConstants.TYPE_INTERVAL);
                // n: nothing
                // x: null flag, value
                expected.write(0);
                expected.writeBytes(Arrays.copyOf(littleEndian(7L), 4));
                // i: null flag, unit, lo, hi
                expected.write(0);
                expected.write(QwpConstants.INTERVAL_UNIT_NANOS);
                expected.writeBytes(littleEndian(1L));
                expected.writeBytes(littleEndian(2L));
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
            ByteArrayOutputStream expected = new ByteArrayOutputStream();
            expected.write(QwpEgressMsgKind.RESULT_BATCH);
            expected.writeBytes(littleEndian(1L)); // request_id
            expected.write(0); // batch_seq
            expected.write(0); // delta dictionary start
            expected.write(0); // delta dictionary entries
            expected.write(0); // table name length
            expected.write(1); // row count
            expected.write(4); // column count
            writeColumnDef(expected, "s", isVersion3 ? QwpConstants.TYPE_STRING : QwpConstants.TYPE_VARCHAR);
            writeColumnDef(expected, "v", QwpConstants.TYPE_VARCHAR);
            writeColumnDef(expected, "d", QwpConstants.TYPE_DECIMAL64);
            if (isVersion3) {
                expected.write(10); // precision
            }
            writeColumnDef(expected, "a", QwpConstants.TYPE_DOUBLE_ARRAY);
            if (isVersion3) {
                expected.write(2); // dimensions
            }
            // s and v: null flag, offsets, bytes
            for (String value : new String[]{"ab", "cd"}) {
                expected.write(0);
                expected.writeBytes(Arrays.copyOf(littleEndian(0L), 4));
                expected.writeBytes(Arrays.copyOf(littleEndian(2L), 4));
                expected.writeBytes(value.getBytes(StandardCharsets.UTF_8));
            }
            // d: null flag, scale, value
            expected.write(0);
            expected.write(2);
            expected.writeBytes(littleEndian(1_234L));
            // a: null flag, dimension count, dimension lengths, value
            expected.write(0);
            expected.write(2);
            expected.writeBytes(Arrays.copyOf(littleEndian(1L), 4));
            expected.writeBytes(Arrays.copyOf(littleEndian(1L), 4));
            expected.writeBytes(littleEndian(Double.doubleToRawLongBits(1.5)));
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
     * has an INTERVAL or a NULL column, and still runs other queries.
     */
    private static void assertVersion1ConnectionFailsQueriesWithIntervalOrNullColumns(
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

            // the connection still runs queries
            sendQuery(out, 3, "SELECT 1 x");
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.RESULT_BATCH);
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.RESULT_END);
        }
    }

    private static byte[] littleEndian(long value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    private static void sendQuery(OutputStream out, long requestId, String sql) throws Exception {
        out.write(QwpWireTestFixtures.maskedFrame(
                WebSocketOpcode.BINARY,
                QwpWireTestFixtures.buildQueryRequest(requestId, sql)
        ));
        out.flush();
    }

    private static void writeColumnDef(ByteArrayOutputStream out, String name, byte wireType) {
        byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
        out.write(nameBytes.length);
        out.writeBytes(nameBytes);
        out.write(wireType);
    }
}
