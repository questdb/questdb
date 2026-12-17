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

package io.questdb.test.cutlass.pgwire;

import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;

public class PGLargeBindParameterCountTest extends BasePGTest {

    private static final short FORMAT_BINARY = 1;
    private static final short FORMAT_TEXT = 0;
    private static final int MAX_MESSAGE_LEN = 4 * 1024 * 1024;
    private static final int PG_OID_INT4 = 23;
    private static final int PG_OID_VARCHAR = 1043;
    private static final int PROTOCOL_VERSION_3_0 = 196_608;
    private static final int SOCKET_TIMEOUT_MS = 30_000;

    @Test
    public void testJdbcMaxUnsignedShortParameters() throws Exception {
        final int paramCount = 65_535;
        assertWithPgServer(
                Mode.EXTENDED,
                true,
                -2,
                (connection, binary, mode, port) -> {
                    execute("CREATE TABLE t (x INT)");
                    execute("INSERT INTO t VALUES (1), (32768), (65535), (70000)");

                    final String sql = buildInQuery("SELECT x FROM t WHERE x IN (", "?", paramCount, ") ORDER BY x");
                    final StringSink sink = new StringSink();
                    try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                        for (int i = 1; i <= paramCount; i++) {
                            stmt.setInt(i, i);
                        }
                        try (ResultSet rs = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            x[INTEGER]
                                            1
                                            32768
                                            65535
                                            """,
                                    sink,
                                    rs
                            );
                        }
                    }
                },
                () -> recvBufferSize = 2 * 1024 * 1024
        );
    }

    @Test
    public void testJdbcMoreThanShortMaxParameters() throws Exception {
        final int paramCount = 32_768;
        final String sql = buildInQuery("SELECT x FROM t WHERE x IN (", "?", paramCount, ") ORDER BY x");
        final StringSink sink = new StringSink();

        // Text params (parameterFormatCodeCount = 0), binary params (parameterFormatCodeCount = 32_768),
        // and cached named statements (exercises tasCache + msgParseReconcileParameterTypes).
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (100), (32768), (50000), (99999)");

            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                for (int i = 1; i <= paramCount; i++) {
                    stmt.setInt(i, i);
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    assertResultSet(
                            """
                                    x[INTEGER]
                                    1
                                    100
                                    32768
                                    """,
                            sink,
                            rs
                    );
                }

                // Re-execute with shifted values and a NULL bind variable to exercise statement reuse.
                stmt.setNull(1, Types.INTEGER);
                for (int i = 2; i < paramCount; i++) {
                    stmt.setInt(i, i);
                }
                stmt.setInt(paramCount, 50_000);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertResultSet(
                            """
                                    x[INTEGER]
                                    100
                                    50000
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testJdbcSimpleQueryCacheReconcile() throws Exception {
        assertWithPgServer(Mode.SIMPLE, false, -1, (connection, binary, mode, port) -> {
            final StringSink sink = new StringSink();
            try (Statement stmt = connection.createStatement()) {
                for (int i = 0; i < 2; i++) {
                    try (ResultSet rs = stmt.executeQuery("SELECT 42 AS v")) {
                        assertResultSet(
                                """
                                        v[INTEGER]
                                        42
                                        """,
                                sink,
                                rs
                        );
                    }
                }
            }

            // Populate tasCache with an extended query carrying 1 parameter OID for the same SQL,
            // then run a SIMPLE query so preCompile's msgParseReconcileParameterTypes(0, tas) rejects it.
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("", "SELECT 43 AS v", 1, 1, PG_OID_INT4);
                ByteBuffer rest = ByteBuffer.allocate(2 * Short.BYTES);
                rest.putShort((short) 0);
                rest.putShort((short) 0);
                client.sendRawBind("", "", 0, rest.array());
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 43);

                client.sendSimpleQuery("SELECT 43 AS v");
                assertIntRows(client.readRowsToReadyForQuery(), 43);
            }
        });
    }

    @Test
    public void testRawBindAndParseBoundsErrors() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT, s VARCHAR)");
            execute("INSERT INTO t VALUES (1, ''), (2, 'hello world')");

            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Truncated Parse declaring parameterTypeCount = 32_768 (0x8000) with 0 OID bytes.
                client.sendParse("", "SELECT 1", 32_768, 0, 0);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "could not read parameters [parameterCount=32768"
                );
                assertConnectionHealthy(client);

                // 2. Truncated Bind declaring parameterFormatCodeCount = 32_768 (0x8000) with no body bytes.
                //    Previously stepped 65_536 bytes backwards before recvBuffer.
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 32_768, null);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "could not read parameter value count"
                );
                assertConnectionHealthy(client);

                // 3. Truncated Bind declaring parameterFormatCodeCount = 61_536 (0xf060, signed -4000).
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 61_536, null);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "could not read parameter value count"
                );
                assertConnectionHealthy(client);

                // 4. Truncated Bind declaring parameterFormatCodeCount = 0, parameterValueCount = 32_768 (0x8000)
                //    with no parameter value length bytes.
                ByteBuffer truncatedParamValues = ByteBuffer.allocate(Short.BYTES);
                truncatedParamValues.putShort((short) 32_768);
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 0, truncatedParamValues.array());
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "malformed bind variable"
                );
                assertConnectionHealthy(client);

                // 5. Hostile Bind with negative parameter valueSize = -2.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen(-2);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid bind variable value size [variableIndex=0, valueSize=-2]"
                );
                assertConnectionHealthy(client);

                // 6. Hostile Bind with negative parameter valueSize = Integer.MIN_VALUE.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen(Integer.MIN_VALUE);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid bind variable value size [variableIndex=0, valueSize=-2147483648]"
                );
                assertConnectionHealthy(client);

                // 7. Hostile Bind with parameter valueSize exceeding msgLimit.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen(1_000_000);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "bind variable value is beyond the message limit [variableIndex=0, valueSize=1000000]"
                );
                assertConnectionHealthy(client);

                // 8. Truncated Bind declaring columnFormatCodeCount = 32_768 (0x8000) with no format codes.
                ByteBuffer truncatedResultFormats = ByteBuffer.allocate(2 * Short.BYTES);
                truncatedResultFormats.putShort((short) 0);      // 0 parameter values
                truncatedResultFormats.putShort((short) 32_768); // 32_768 result format codes (0 bytes follow)
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 0, truncatedResultFormats.array());
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid result set format code count [value=32768]"
                );
                assertConnectionHealthy(client);

                // 9. Truncated Bind declaring columnFormatCodeCount = 2 with only 1 format code.
                ByteBuffer shortResultFormats = ByteBuffer.allocate(3 * Short.BYTES);
                shortResultFormats.putShort((short) 0); // 0 parameter values
                shortResultFormats.putShort((short) 2); // 2 result format codes
                shortResultFormats.putShort(FORMAT_TEXT);
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 0, shortResultFormats.array());
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid result set format code count [value=2]"
                );
                assertConnectionHealthy(client);

                // 10. Valid NULL (-1) and empty string (0) parameter values, then a larger value on the same
                //     named statement to exercise parameterValueArenaPtr malloc and realloc.
                client.sendParse("s_arena", "SELECT $1::varchar, $2::varchar", 2, 2, PG_OID_VARCHAR);
                client.sendBindTwoStrings("s_arena", null, "");
                client.execute("");
                client.sync();
                ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertNull(rows.getQuick(0).getQuick(0));
                Assert.assertEquals("", rows.getQuick(0).getQuick(1));

                final String big = "a".repeat(256);
                client.sendBindTwoStrings("s_arena", big, big);
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(big, rows.getQuick(0).getQuick(0));
                Assert.assertEquals(big, rows.getQuick(0).getQuick(1));

                // Re-bind with smaller values so arena capacity >= valueAreaSize (no realloc).
                client.sendBindTwoStrings("s_arena", "x", "y");
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("x", rows.getQuick(0).getQuick(0));
                Assert.assertEquals("y", rows.getQuick(0).getQuick(1));
            }
        });
    }

    @Test
    public void testRawBindLargeSelectFormatCodeCount() throws Exception {
        final int formatCount = 32_768;
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (42)");

            try (RawPGClient client = new RawPGClient(port)) {
                // Valid SELECT with 32_768 result format codes (col 0 = binary, remaining = text).
                client.sendParse("", "SELECT x FROM t", 0, 0, 0);
                ByteBuffer rest = ByteBuffer.allocate(Short.BYTES + Short.BYTES + formatCount * Short.BYTES);
                rest.putShort((short) 0);           // 0 parameter values
                rest.putShort((short) formatCount); // 32_768 result format codes
                rest.putShort(FORMAT_BINARY);
                for (int i = 1; i < formatCount; i++) {
                    rest.putShort(FORMAT_TEXT);
                }
                client.sendRawBind("", "", 0, rest.array());
                client.execute("");
                client.sync();
                ObjList<byte[]> binaryCol0 = client.readSingleColumnBinaryRowsToReadyForQuery();
                Assert.assertEquals(1, binaryCol0.size());
                Assert.assertEquals(4, binaryCol0.getQuick(0).length);
                Assert.assertEquals(42, ByteBuffer.wrap(binaryCol0.getQuick(0)).getInt());

                // Non-SELECT (INSERT) with valid result format codes (hasResultSet() == false branch).
                client.sendParse("", "INSERT INTO t VALUES (99)", 0, 0, 0);
                ByteBuffer insertRest = ByteBuffer.allocate(3 * Short.BYTES);
                insertRest.putShort((short) 0); // 0 parameter values
                insertRest.putShort((short) 1); // 1 result format code
                insertRest.putShort(FORMAT_TEXT);
                client.sendRawBind("", "", 0, insertRest.array());
                client.execute("");
                client.sync();
                Assert.assertEquals(0, client.readRowsToReadyForQuery().size());
            }
        });
    }

    @Test
    public void testRawParseZeroOidsAndBindMoreThanShortMaxFormatCodes() throws Exception {
        final int paramCount = 32_768;
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (100), (32768), (99999)");

            final String sql = buildInQuery("SELECT x FROM t WHERE x IN (", "$", paramCount, ") ORDER BY x");

            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Exact production wire sequence: Parse with 0 OIDs, Bind with 32_768 per-parameter text format codes.
                client.sendParse("", sql, 0, 0, 0);
                client.sendBindIntParams("", "", paramCount, FORMAT_TEXT, paramCount, false);
                client.describePortal("");
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                // 2. Single binary parameter format code (parameterFormatCodeCount = 1, code = 1) with 32_768 values.
                client.sendParse("", sql, paramCount, paramCount, PG_OID_INT4);
                client.sendBindIntParams("", "", 1, FORMAT_BINARY, paramCount, true);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                // 3. Named prepared statement with 32_768 explicit OIDs + named portal creation.
                //    Populate tasCache with a second identical query after Parse("stmt_32k") so
                //    processBind's portal creation hits tasCache and calls
                //    msgParseReconcileParameterTypes(TypeContainer) (which previously tripped
                //    `assert msgParseParameterTypeOIDs.size() <= Short.MAX_VALUE`).
                client.sendParse("stmt_32k", sql, paramCount, paramCount, PG_OID_INT4);
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendParse("", sql, paramCount, paramCount, PG_OID_INT4);
                client.sendBindIntParams("", "", paramCount, FORMAT_BINARY, paramCount, true);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                client.sendBindIntParams("portal_32k", "stmt_32k", paramCount, FORMAT_BINARY, paramCount, true);
                client.execute("portal_32k");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                // 4. Re-parse same SQL with 0 OIDs so msgParseReconcileParameterTypes returns false (count mismatch).
                client.sendParse("", sql, 0, 0, 0);
                client.sendBindIntParams("", "", 0, FORMAT_TEXT, paramCount, false);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);
            }
        });
    }

    private static void assertConnectionHealthy(RawPGClient client) throws IOException {
        client.sendParse("", "SELECT 1", 0, 0, 0);
        ByteBuffer rest = ByteBuffer.allocate(2 * Short.BYTES);
        rest.putShort((short) 0); // 0 param values
        rest.putShort((short) 0); // 0 result format codes
        client.sendRawBind("", "", 0, rest.array());
        client.execute("");
        client.sync();
        ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
        Assert.assertEquals(1, rows.size());
        Assert.assertEquals("1", rows.getQuick(0).getQuick(0));
    }

    private static void assertIntRows(ObjList<ObjList<String>> rows, int... expected) {
        Assert.assertEquals(expected.length, rows.size());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals(1, rows.getQuick(i).size());
            Assert.assertEquals(Integer.toString(expected[i]), rows.getQuick(i).getQuick(0));
        }
    }

    private static String buildInQuery(String prefix, String placeholder, int count, String suffix) {
        final StringBuilder sb = new StringBuilder(prefix.length() + count * 7 + suffix.length());
        sb.append(prefix);
        final boolean numbered = "$".equals(placeholder);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(',');
            }
            if (numbered) {
                sb.append('$').append(i);
            } else {
                sb.append(placeholder);
            }
        }
        sb.append(suffix);
        return sb.toString();
    }

    private static final class RawPGClient implements AutoCloseable {
        private final DataInputStream in;
        private final OutputStream out;
        private final Socket socket;

        RawPGClient(int port) throws IOException {
            socket = new Socket();
            socket.setSoTimeout(SOCKET_TIMEOUT_MS);
            socket.connect(new InetSocketAddress("127.0.0.1", port), SOCKET_TIMEOUT_MS);
            in = new DataInputStream(socket.getInputStream());
            out = socket.getOutputStream();
            startup();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        void describePortal(String portal) throws IOException {
            byte[] portalBytes = cString(portal);
            ByteBuffer body = ByteBuffer.allocate(1 + portalBytes.length);
            body.put((byte) 'P');
            body.put(portalBytes);
            send('D', body);
        }

        void execute(String portal) throws IOException {
            byte[] portalBytes = cString(portal);
            ByteBuffer body = ByteBuffer.allocate(portalBytes.length + Integer.BYTES);
            body.put(portalBytes);
            body.putInt(0);
            send('E', body);
        }

        String readErrorToReadyForQuery() throws IOException {
            byte[] type = new byte[1];
            String error = null;
            while (true) {
                byte[] body = readMessage(type);
                switch (type[0]) {
                    case 'E' -> error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                    case 'Z' -> {
                        Assert.assertNotNull("expected an ErrorResponse before ReadyForQuery", error);
                        return error;
                    }
                    default -> {
                    }
                }
            }
        }

        ObjList<ObjList<String>> readRowsToReadyForQuery() throws IOException {
            ObjList<ObjList<String>> rows = new ObjList<>();
            byte[] type = new byte[1];
            String error = null;
            while (true) {
                byte[] body = readMessage(type);
                switch (type[0]) {
                    case 'D' -> rows.add(readDataRow(body));
                    case 'E' -> error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                    case 'Z' -> {
                        if (error != null) {
                            Assert.fail("server returned an error: " + error);
                        }
                        return rows;
                    }
                    default -> {
                    }
                }
            }
        }

        ObjList<byte[]> readSingleColumnBinaryRowsToReadyForQuery() throws IOException {
            ObjList<byte[]> rows = new ObjList<>();
            byte[] type = new byte[1];
            String error = null;
            while (true) {
                byte[] body = readMessage(type);
                switch (type[0]) {
                    case 'D' -> {
                        ByteBuffer bb = ByteBuffer.wrap(body);
                        Assert.assertEquals(1, bb.getShort() & 0xffff);
                        int len = bb.getInt();
                        byte[] value = new byte[len];
                        bb.get(value);
                        Assert.assertEquals(0, bb.remaining());
                        rows.add(value);
                    }
                    case 'E' -> error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                    case 'Z' -> {
                        if (error != null) {
                            Assert.fail("server returned an error: " + error);
                        }
                        return rows;
                    }
                    default -> {
                    }
                }
            }
        }

        void sendBindIntParams(
                String portal,
                String statement,
                int formatCodeCount,
                short formatCode,
                int paramCount,
                boolean binaryValues
        ) throws IOException {
            byte[] portalBytes = cString(portal);
            byte[] stmtBytes = cString(statement);

            int valuesBytes = 0;
            if (binaryValues) {
                valuesBytes = paramCount * (Integer.BYTES + Integer.BYTES);
            } else {
                for (int i = 1; i <= paramCount; i++) {
                    valuesBytes += Integer.BYTES + digitCount(i);
                }
            }

            int totalSize = portalBytes.length
                    + stmtBytes.length
                    + Short.BYTES + formatCodeCount * Short.BYTES
                    + Short.BYTES + valuesBytes
                    + Short.BYTES;
            ByteBuffer body = ByteBuffer.allocate(totalSize);
            body.put(portalBytes);
            body.put(stmtBytes);
            body.putShort((short) formatCodeCount);
            for (int i = 0; i < formatCodeCount; i++) {
                body.putShort(formatCode);
            }
            body.putShort((short) paramCount);
            if (binaryValues) {
                for (int i = 1; i <= paramCount; i++) {
                    body.putInt(Integer.BYTES);
                    body.putInt(i);
                }
            } else {
                for (int i = 1; i <= paramCount; i++) {
                    byte[] digits = Integer.toString(i).getBytes(StandardCharsets.US_ASCII);
                    body.putInt(digits.length);
                    body.put(digits);
                }
            }
            body.putShort((short) 0); // default text result format
            send('B', body);
        }

        void sendBindSingleRawValueLen(int declaredValueSize) throws IOException {
            ByteBuffer rest = ByteBuffer.allocate(Short.BYTES + Integer.BYTES + Short.BYTES);
            rest.putShort((short) 1);          // 1 parameter value
            rest.putInt(declaredValueSize);    // malformed/oversized length
            rest.putShort((short) 0);          // 0 result format codes
            sendRawBind("", "", 0, rest.array());
        }

        void sendBindTwoStrings(String statement, String s1, String s2) throws IOException {
            byte[] stmtBytes = cString(statement);
            byte[] b1 = s1 != null ? s1.getBytes(StandardCharsets.UTF_8) : null;
            byte[] b2 = s2 != null ? s2.getBytes(StandardCharsets.UTF_8) : null;
            int size = 1 + stmtBytes.length + Short.BYTES + Short.BYTES
                    + Integer.BYTES + (b1 != null ? b1.length : 0)
                    + Integer.BYTES + (b2 != null ? b2.length : 0)
                    + Short.BYTES;
            ByteBuffer body = ByteBuffer.allocate(size);
            body.put((byte) 0); // unnamed portal
            body.put(stmtBytes);
            body.putShort((short) 0); // text parameter formats
            body.putShort((short) 2); // 2 parameter values
            if (b1 == null) {
                body.putInt(-1);
            } else {
                body.putInt(b1.length);
                body.put(b1);
            }
            if (b2 == null) {
                body.putInt(-1);
            } else {
                body.putInt(b2.length);
                body.put(b2);
            }
            body.putShort((short) 0); // text result format
            send('B', body);
        }

        void sendParse(String statement, String sql, int declaredOidCount, int actualOidCount, int oid) throws IOException {
            byte[] stmtBytes = cString(statement);
            byte[] sqlBytes = cString(sql);
            ByteBuffer body = ByteBuffer.allocate(stmtBytes.length + sqlBytes.length + Short.BYTES + actualOidCount * Integer.BYTES);
            body.put(stmtBytes);
            body.put(sqlBytes);
            body.putShort((short) declaredOidCount);
            for (int i = 0; i < actualOidCount; i++) {
                body.putInt(oid);
            }
            send('P', body);
        }

        void sendRawBind(String portal, String statement, int declaredFormatCodeCount, byte[] trailingBytes) throws IOException {
            byte[] portalBytes = cString(portal);
            byte[] stmtBytes = cString(statement);
            int extraLen = trailingBytes != null ? trailingBytes.length : 0;
            ByteBuffer body = ByteBuffer.allocate(portalBytes.length + stmtBytes.length + Short.BYTES + extraLen);
            body.put(portalBytes);
            body.put(stmtBytes);
            body.putShort((short) declaredFormatCodeCount);
            if (trailingBytes != null) {
                body.put(trailingBytes);
            }
            send('B', body);
        }

        void sendSimpleQuery(String sql) throws IOException {
            byte[] sqlBytes = cString(sql);
            ByteBuffer body = ByteBuffer.allocate(sqlBytes.length);
            body.put(sqlBytes);
            send('Q', body);
        }

        void sync() throws IOException {
            send('S', ByteBuffer.allocate(0));
        }

        private static byte[] cString(String s) {
            byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
            byte[] bytes = new byte[utf8.length + 1];
            System.arraycopy(utf8, 0, bytes, 0, utf8.length);
            return bytes;
        }

        private static int digitCount(int n) {
            if (n < 10) {
                return 1;
            }
            if (n < 100) {
                return 2;
            }
            if (n < 1000) {
                return 3;
            }
            if (n < 10_000) {
                return 4;
            }
            return 5;
        }

        private ObjList<String> readDataRow(byte[] body) {
            ByteBuffer bb = ByteBuffer.wrap(body);
            int columnCount = bb.getShort() & 0xffff;
            ObjList<String> row = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                int len = bb.getInt();
                if (len == -1) {
                    row.add(null);
                } else {
                    byte[] value = new byte[len];
                    bb.get(value);
                    row.add(new String(value, StandardCharsets.UTF_8));
                }
            }
            Assert.assertEquals(0, bb.remaining());
            return row;
        }

        private byte[] readMessage(byte[] type) throws IOException {
            type[0] = in.readByte();
            int len = in.readInt();
            Assert.assertTrue(
                    "bogus message length " + len + " for type '" + (char) type[0] + "'",
                    len >= 4 && len <= MAX_MESSAGE_LEN
            );
            byte[] body = new byte[len - 4];
            in.readFully(body);
            return body;
        }

        private void send(char type, ByteBuffer body) throws IOException {
            int len = body.position();
            ByteBuffer msg = ByteBuffer.allocate(len + 5);
            msg.put((byte) type);
            msg.putInt(len + 4);
            msg.put(body.array(), 0, len);
            out.write(msg.array(), 0, msg.position());
            out.flush();
        }

        private void startup() throws IOException {
            byte[] user = cString("user");
            byte[] userValue = cString("admin");
            byte[] database = cString("database");
            byte[] databaseValue = cString("qdb");
            int len = 4 + 4 + user.length + userValue.length + database.length + databaseValue.length + 1;
            ByteBuffer msg = ByteBuffer.allocate(len);
            msg.putInt(len);
            msg.putInt(PROTOCOL_VERSION_3_0);
            msg.put(user).put(userValue).put(database).put(databaseValue);
            msg.put((byte) 0);
            out.write(msg.array(), 0, msg.position());
            out.flush();

            byte[] type = new byte[1];
            while (true) {
                byte[] body;
                try {
                    body = readMessage(type);
                } catch (EOFException e) {
                    throw new IOException("server closed the socket during startup", e);
                }
                if (type[0] == 'R') {
                    int code = ByteBuffer.wrap(body).getInt();
                    if (code == 0) {
                        continue;
                    }
                    Assert.assertEquals("expected cleartext password auth", 3, code);
                    ByteBuffer pwd = ByteBuffer.allocate(32);
                    pwd.put(cString("quest"));
                    send('p', pwd);
                    continue;
                }
                if (type[0] == 'Z') {
                    return;
                }
                if (type[0] == 'E') {
                    Assert.fail("startup failed: " + new String(body, StandardCharsets.UTF_8));
                }
            }
        }
    }
}
