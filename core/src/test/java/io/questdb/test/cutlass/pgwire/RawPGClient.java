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

import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.junit.Assert;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * A raw pgwire frontend shared by protocol tests. It reads every backend message strictly: a DataRow
 * whose declared length does not match the bytes its declared field count consumes fails the test
 * instead of silently desynchronising, and a server that stops mid-message trips the socket timeout.
 */
final class RawPGClient implements AutoCloseable {

    static final short FORMAT_BINARY = 1;
    static final short FORMAT_TEXT = 0;
    static final int PG_OID_INT4 = 23;
    static final int PG_OID_INT8_ARRAY = 1016;
    static final int PG_OID_VARCHAR = 1043;
    static final int PG_OID_VARCHAR_ARRAY = 1015;
    private static final int DEFAULT_MAX_MESSAGE_LEN = 4 * 1024 * 1024;
    private static final int DEFAULT_SOCKET_TIMEOUT_MS = 30_000;
    private static final int PROTOCOL_VERSION_3_0 = 196_608;

    private final DataInputStream in;
    private final int maxMessageLen;
    private final OutputStream out;
    private final Socket socket;

    RawPGClient(int port) throws IOException {
        this(port, DEFAULT_MAX_MESSAGE_LEN, DEFAULT_SOCKET_TIMEOUT_MS);
    }

    RawPGClient(int port, int maxMessageLen, int socketTimeoutMs) throws IOException {
        this.maxMessageLen = maxMessageLen;
        socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("127.0.0.1", port), socketTimeoutMs);
            // a hang shows up as this timeout rather than as a stuck test
            socket.setSoTimeout(socketTimeoutMs);
            in = new DataInputStream(socket.getInputStream());
            out = socket.getOutputStream();
            startup();
        } catch (Throwable t) {
            // try-with-resources never binds a resource whose constructor threw
            socket.close();
            throw t;
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }

    void assertHealthy() throws IOException {
        final ObjList<ObjList<String>> rows = query("SELECT 1", new short[0]);
        Assert.assertEquals(1, rows.size());
        Assert.assertEquals(1, rows.getQuick(0).size());
        Assert.assertEquals("1", rows.getQuick(0).getQuick(0));
    }

    void closePortal(String portal) throws IOException {
        sendClose('P', portal);
    }

    void closeStatement(String statement) throws IOException {
        sendClose('S', statement);
    }

    void describePortal(String portal) throws IOException {
        sendDescribe('P', portal);
    }

    void describeStatement(String statement) throws IOException {
        sendDescribe('S', statement);
    }

    void execute(String portal) throws IOException {
        byte[] portalBytes = cString(portal);
        ByteBuffer body = ByteBuffer.allocate(portalBytes.length + Integer.BYTES);
        body.put(portalBytes);
        body.putInt(0);
        send('E', body);
    }

    /**
     * Parses with unspecified parameter OIDs (0), sends Describe('S'), binds all parameters in
     * text format, executes, and returns parameter OIDs, column OIDs, and text rows.
     */
    QueryResult parseDescribeBindExecute(String sql, String... paramTexts) throws IOException {
        final int paramCount = paramTexts.length;
        sendParse("", sql, paramCount, paramCount, 0);
        describeStatement("");
        sendBindStrings("", "", paramTexts);
        execute("");
        sync();

        QueryResult result = new QueryResult();
        byte[] type = new byte[1];
        String error = null;
        while (true) {
            byte[] body = readMessage(type);
            switch (type[0]) {
                case 't' -> readParameterDescription(body, result.paramOids);
                case 'T' -> {
                    result.columnOids.clear();
                    readRowDescription(body, result.columnOids);
                }
                case 'D' -> result.rows.add(readDataRow(body));
                case 'E' -> error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                case 'Z' -> {
                    if (error != null) {
                        Assert.fail("server returned an error: " + error);
                    }
                    return result;
                }
                default -> {
                }
            }
        }
    }

    ObjList<ObjList<String>> query(String sql, short[] resultFormats) throws IOException {
        sendParse("", sql, 0, 0, 0);
        bindResultFormats(resultFormats);
        execute("");
        sync();
        return readRowsToReadyForQuery();
    }

    ObjList<ObjList<String>> queryBinaryLongArrayParam(
            String sql,
            long[] values,
            short resultFormat
    ) throws IOException {
        sendParse("", sql, 1, 1, PG_OID_INT8_ARRAY);

        ByteBuffer array = ByteBuffer.allocate(5 * Integer.BYTES + values.length * 3 * Integer.BYTES);
        array.putInt(1);                      // dimensions
        array.putInt(0);                      // has nulls
        array.putInt(20);                     // int8 element OID
        array.putInt(values.length);
        array.putInt(1);                      // lower bound
        for (long value : values) {
            array.putInt(Long.BYTES);
            array.putLong(value);
        }
        array.flip();

        ByteBuffer bindBody = ByteBuffer.allocate(array.remaining() + 32);
        bindBody.put((byte) 0);               // unnamed portal
        bindBody.put((byte) 0);               // unnamed statement
        bindBody.putShort((short) 1);         // one parameter format code
        bindBody.putShort(FORMAT_BINARY);
        bindBody.putShort((short) 1);         // one parameter
        bindBody.putInt(array.remaining());
        bindBody.put(array);
        bindBody.putShort((short) 1);         // one result format code
        bindBody.putShort(resultFormat);
        send('B', bindBody);

        execute("");
        sync();
        return readRowsToReadyForQuery();
    }

    ObjList<ObjList<String>> queryBinaryVarcharArrayParam(
            String sql,
            String[] values,
            short resultFormat
    ) throws IOException {
        sendParse("", sql, 1, 1, PG_OID_VARCHAR_ARRAY);

        final byte[][] encoded = new byte[values.length][];
        int arraySize = 5 * Integer.BYTES;
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                encoded[i] = values[i].getBytes(StandardCharsets.UTF_8);
                arraySize += encoded[i].length;
            }
            arraySize += Integer.BYTES;
        }

        ByteBuffer array = ByteBuffer.allocate(arraySize);
        array.putInt(1);                      // dimensions
        array.putInt(0);                      // has nulls (the server validates each element)
        array.putInt(PG_OID_VARCHAR);
        array.putInt(values.length);
        array.putInt(1);                      // lower bound
        for (byte[] bytes : encoded) {
            if (bytes == null) {
                array.putInt(-1);
            } else {
                array.putInt(bytes.length);
                array.put(bytes);
            }
        }
        array.flip();

        ByteBuffer bindBody = ByteBuffer.allocate(array.remaining() + 32);
        bindBody.put((byte) 0);               // unnamed portal
        bindBody.put((byte) 0);               // unnamed statement
        bindBody.putShort((short) 1);         // one parameter format code
        bindBody.putShort(FORMAT_BINARY);
        bindBody.putShort((short) 1);         // one parameter
        bindBody.putInt(array.remaining());
        bindBody.put(array);
        bindBody.putShort((short) 1);         // one result format code
        bindBody.putShort(resultFormat);
        send('B', bindBody);

        execute("");
        sync();
        return readRowsToReadyForQuery();
    }

    /**
     * Runs a single-parameter statement, sending the parameter in text format and asking for the
     * result in {@code resultFormat}. The only route to a varchar-element array projection.
     */
    ObjList<ObjList<String>> queryParam(
            String sql,
            int paramTypeOid,
            String paramText,
            short resultFormat
    ) throws IOException {
        sendParse("", sql, 1, 1, paramTypeOid);

        byte[] paramBytes = paramText.getBytes(StandardCharsets.UTF_8);
        ByteBuffer bindBody = ByteBuffer.allocate(paramBytes.length + 32);
        bindBody.put((byte) 0);               // unnamed portal
        bindBody.put((byte) 0);               // unnamed statement
        bindBody.putShort((short) 1);         // one parameter format code
        bindBody.putShort(FORMAT_TEXT);
        bindBody.putShort((short) 1);         // one parameter
        bindBody.putInt(paramBytes.length);
        bindBody.put(paramBytes);
        bindBody.putShort((short) 1);         // one result format code
        bindBody.putShort(resultFormat);
        send('B', bindBody);

        execute("");
        sync();
        return readRowsToReadyForQuery();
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
                case 'E' -> {
                    // keep reading: the ReadyForQuery that closes the batch has to be consumed
                    // before we bail, or the next query on this connection reads it instead of
                    // its own response and silently reports no rows
                    error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                }
                case 'Z' -> {
                    if (error != null) {
                        Assert.fail("server returned an error: " + error);
                    }
                    return rows;
                }
                default -> {
                    // T, C, S, 1, 2, n and friends carry no row data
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
                    Assert.assertTrue("DataRow missing column count", bb.remaining() >= Short.BYTES);
                    Assert.assertEquals(1, bb.getShort() & 0xffff);
                    Assert.assertTrue("DataRow missing field length", bb.remaining() >= Integer.BYTES);
                    int len = bb.getInt();
                    Assert.assertTrue(
                            "DataRow column 0 declares " + len + " bytes but only "
                                    + bb.remaining() + " remain in the message",
                            len >= 0 && len <= bb.remaining()
                    );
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
            boolean isBinaryValues
    ) throws IOException {
        byte[] portalBytes = cString(portal);
        byte[] stmtBytes = cString(statement);

        int valuesBytes = 0;
        if (isBinaryValues) {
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
        if (isBinaryValues) {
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

    void sendBindSingleRawValueLen(String portal, String statement, int declaredValueSize) throws IOException {
        ByteBuffer rest = ByteBuffer.allocate(Short.BYTES + Integer.BYTES + Short.BYTES);
        rest.putShort((short) 1);          // 1 parameter value
        rest.putInt(declaredValueSize);    // malformed/oversized length
        rest.putShort((short) 0);          // 0 result format codes
        sendRawBind(portal, statement, 0, rest.array());
    }

    void sendBindStrings(String portal, String statement, String... values) throws IOException {
        byte[] portalBytes = cString(portal);
        byte[] stmtBytes = cString(statement);
        byte[][] encoded = new byte[values.length][];
        int valuesBytes = 0;
        for (int i = 0; i < values.length; i++) {
            valuesBytes += Integer.BYTES;
            if (values[i] != null) {
                encoded[i] = values[i].getBytes(StandardCharsets.UTF_8);
                valuesBytes += encoded[i].length;
            }
        }
        int size = portalBytes.length + stmtBytes.length
                + Short.BYTES // parameter format code count
                + Short.BYTES // parameter value count
                + valuesBytes
                + Short.BYTES; // result format code count
        ByteBuffer body = ByteBuffer.allocate(size);
        body.put(portalBytes);
        body.put(stmtBytes);
        body.putShort((short) 0); // text parameter formats
        body.putShort((short) values.length);
        for (byte[] bytes : encoded) {
            if (bytes == null) {
                body.putInt(-1);
            } else {
                body.putInt(bytes.length);
                body.put(bytes);
            }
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

    private static void readParameterDescription(byte[] body, IntList outOids) {
        ByteBuffer bb = ByteBuffer.wrap(body);
        int count = bb.getShort() & 0xffff;
        for (int i = 0; i < count; i++) {
            outOids.add(bb.getInt());
        }
    }

    private static void readRowDescription(byte[] body, IntList outOids) {
        ByteBuffer bb = ByteBuffer.wrap(body);
        int count = bb.getShort() & 0xffff;
        for (int i = 0; i < count; i++) {
            while (bb.get() != 0) {
                // skip column name
            }
            bb.getInt();   // table OID
            bb.getShort(); // column attr number
            outOids.add(bb.getInt()); // type OID
            bb.getShort(); // type size
            bb.getInt();   // type modifier
            bb.getShort(); // format code
        }
    }

    private void bindResultFormats(short[] resultFormats) throws IOException {
        ByteBuffer body = ByteBuffer.allocate(64 + 2 * resultFormats.length);
        body.put((byte) 0);           // unnamed portal
        body.put((byte) 0);           // unnamed statement
        body.putShort((short) 0);     // no parameter format codes
        body.putShort((short) 0);     // no parameters
        body.putShort((short) resultFormats.length);
        for (short f : resultFormats) {
            body.putShort(f);
        }
        send('B', body);
    }

    private ObjList<String> readDataRow(byte[] body) {
        ByteBuffer bb = ByteBuffer.wrap(body);
        int columnCount = bb.getShort() & 0xffff;
        ObjList<String> row = new ObjList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            Assert.assertTrue(
                    "DataRow ran out of bytes at column " + i + " of " + columnCount
                            + ": the row declares more fields than it carries",
                    bb.remaining() >= Integer.BYTES
            );
            int len = bb.getInt();
            if (len == -1) {
                row.add(null);
                continue;
            }
            Assert.assertTrue(
                    "DataRow column " + i + " declares " + len + " bytes but only "
                            + bb.remaining() + " remain in the message",
                    len >= 0 && len <= bb.remaining()
            );
            byte[] value = new byte[len];
            bb.get(value);
            row.add(new String(value, StandardCharsets.UTF_8));
        }
        Assert.assertEquals(
                "DataRow declared length does not match the bytes its fields consume",
                0, bb.remaining()
        );
        return row;
    }

    private byte[] readMessage(byte[] type) throws IOException {
        type[0] = in.readByte();
        int len = in.readInt();
        // Defects under test can desynchronise the stream, so this "length" can be read out of
        // the middle of a payload. Bound it from above too, or a bogus value up to 2^31
        // allocates its way to an OutOfMemoryError in the shared surefire fork.
        Assert.assertTrue(
                "bogus message length " + len + " for type '" + (char) type[0] + "'",
                len >= 4 && len <= maxMessageLen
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

    private void sendClose(char targetType, String name) throws IOException {
        byte[] nameBytes = cString(name);
        ByteBuffer body = ByteBuffer.allocate(1 + nameBytes.length);
        body.put((byte) targetType);
        body.put(nameBytes);
        send('C', body);
    }

    private void sendDescribe(char targetType, String name) throws IOException {
        byte[] nameBytes = cString(name);
        ByteBuffer body = ByteBuffer.allocate(1 + nameBytes.length);
        body.put((byte) targetType);
        body.put(nameBytes);
        send('D', body);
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

    static final class QueryResult {
        final IntList columnOids = new IntList();
        final IntList paramOids = new IntList();
        final ObjList<ObjList<String>> rows = new ObjList<>();
    }
}
