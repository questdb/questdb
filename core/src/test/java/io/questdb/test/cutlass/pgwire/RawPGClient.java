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
 * Raw PostgreSQL v3 wire-protocol frontend for PGWire tests. Opens a loopback socket, completes
 * startup and cleartext authentication, frames frontend messages, and reads every backend message
 * strictly: a DataRow whose declared length does not match the bytes its declared field count
 * consumes fails the test instead of silently desynchronising, and a server that stops
 * mid-message trips the socket timeout.
 */
final class RawPGClient implements AutoCloseable {
    static final short FORMAT_BINARY = 1;
    static final short FORMAT_TEXT = 0;
    private static final int MAX_MESSAGE_LEN = 1 << 20;
    private static final int PROTOCOL_VERSION_3_0 = 196_608;
    private static final int SOCKET_TIMEOUT_MS = 15_000;
    private final DataInputStream in;
    private final OutputStream out;
    private final Socket socket;

    RawPGClient(int port) throws IOException {
        socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("127.0.0.1", port), SOCKET_TIMEOUT_MS);
            // A hang shows up as this timeout rather than as a stuck test.
            socket.setSoTimeout(SOCKET_TIMEOUT_MS);
            in = new DataInputStream(socket.getInputStream());
            out = socket.getOutputStream();
            startup();
        } catch (Throwable t) {
            // try-with-resources never binds a resource whose constructor threw.
            socket.close();
            throw t;
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }

    void bind(String portalName, String stmtName, short... resultFormats) throws IOException {
        byte[] portalBytes = cString(portalName);
        byte[] stmtBytes = cString(stmtName);
        ByteBuffer body = ByteBuffer.allocate(
                portalBytes.length + stmtBytes.length + 3 * Short.BYTES + resultFormats.length * Short.BYTES
        );
        body.put(portalBytes);
        body.put(stmtBytes);
        body.putShort((short) 0); // no parameter format codes
        body.putShort((short) 0); // no parameters
        body.putShort((short) resultFormats.length);
        for (short format : resultFormats) {
            body.putShort(format);
        }
        send('B', body);
    }

    ObjList<ObjList<String>> bindExecuteOrFail(String stmtName) throws IOException {
        bind("", stmtName);
        execute("");
        sync();
        return readRowsOrFail();
    }

    void describePortal(String portalName) throws IOException {
        byte[] portalBytes = cString(portalName);
        ByteBuffer body = ByteBuffer.allocate(1 + portalBytes.length);
        body.put((byte) 'P');
        body.put(portalBytes);
        send('D', body);
    }

    void execute(String portalName) throws IOException {
        byte[] portalBytes = cString(portalName);
        ByteBuffer body = ByteBuffer.allocate(portalBytes.length + Integer.BYTES);
        body.put(portalBytes);
        body.putInt(0); // no row limit
        send('E', body);
    }

    QueryResult extendedQuery(String sql) throws IOException {
        parse("", sql);
        bind("", "");
        describePortal("");
        execute("");
        sync();
        return readResult();
    }

    void parse(String stmtName, String sql, int... paramTypeOids) throws IOException {
        byte[] stmtBytes = cString(stmtName);
        byte[] sqlBytes = cString(sql);
        ByteBuffer body = ByteBuffer.allocate(
                stmtBytes.length + sqlBytes.length + Short.BYTES + paramTypeOids.length * Integer.BYTES
        );
        body.put(stmtBytes);
        body.put(sqlBytes);
        body.putShort((short) paramTypeOids.length);
        for (int oid : paramTypeOids) {
            body.putInt(oid);
        }
        send('P', body);
    }

    void parseOrFail(String stmtName, String sql) throws IOException {
        parse(stmtName, sql);
        sync();
        readRowsOrFail();
    }

    ObjList<ObjList<String>> query(String sql, short... resultFormats) throws IOException {
        parse("", sql);
        bind("", "", resultFormats);
        execute("");
        sync();
        return readRowsOrFail();
    }

    ObjList<ObjList<String>> querySingleParam(
            String sql,
            int paramTypeOid,
            short paramFormat,
            byte[] paramBytes,
            int paramLen,
            short resultFormat
    ) throws IOException {
        parse("", sql, paramTypeOid);
        bindSingleParam("", "", paramFormat, paramBytes, paramLen, resultFormat);
        execute("");
        sync();
        return readRowsOrFail();
    }

    QueryResult readResult() throws IOException {
        QueryResult result = new QueryResult();
        byte[] type = new byte[1];
        while (true) {
            byte[] body = readMessage(type);
            switch (type[0]) {
                case 'T' -> readRowDescription(body, result.columns);
                case 'D' -> result.rows.add(readDataRow(body));
                case 'E' -> {
                    // Keep reading: consume the ReadyForQuery that closes the batch before
                    // returning or failing, or the next query on this connection reads it
                    // instead of its own response and silently reports no rows.
                    result.error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                }
                case 'Z' -> {
                    return result;
                }
                default -> {
                    // C, S, 1, 2, n and friends carry no row data.
                }
            }
        }
    }

    QueryResult simpleQuery(String sql) throws IOException {
        byte[] sqlBytes = cString(sql);
        ByteBuffer body = ByteBuffer.allocate(sqlBytes.length);
        body.put(sqlBytes);
        send('Q', body);
        return readResult();
    }

    void sync() throws IOException {
        send('S', ByteBuffer.allocate(0));
    }

    void terminate() throws IOException {
        send('X', ByteBuffer.allocate(0));
    }

    private static byte[] cString(String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        byte[] bytes = new byte[utf8.length + 1];
        System.arraycopy(utf8, 0, bytes, 0, utf8.length);
        return bytes;
    }

    private static ObjList<String> readDataRow(byte[] body) {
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

    private static void readRowDescription(byte[] body, ObjList<String> outColumns) {
        ByteBuffer bb = ByteBuffer.wrap(body);
        int fieldCount = bb.getShort() & 0xffff;
        for (int i = 0; i < fieldCount; i++) {
            int start = bb.position();
            while (bb.get() != 0) {
                // scan null terminator
            }
            int end = bb.position() - 1;
            outColumns.add(new String(body, start, end - start, StandardCharsets.UTF_8));
            bb.position(bb.position() + 18);
        }
        Assert.assertEquals(
                "RowDescription declared length does not match its fields",
                0, bb.remaining()
        );
    }

    private void bindSingleParam(
            String portalName,
            String stmtName,
            short paramFormat,
            byte[] paramBytes,
            int paramLen,
            short resultFormat
    ) throws IOException {
        byte[] portalBytes = cString(portalName);
        byte[] stmtBytes = cString(stmtName);
        ByteBuffer body = ByteBuffer.allocate(
                portalBytes.length + stmtBytes.length + 5 * Short.BYTES + Integer.BYTES + paramLen
        );
        body.put(portalBytes);
        body.put(stmtBytes);
        body.putShort((short) 1); // one parameter format code
        body.putShort(paramFormat);
        body.putShort((short) 1); // one parameter
        body.putInt(paramLen);
        body.put(paramBytes, 0, paramLen);
        body.putShort((short) 1); // one result format code
        body.putShort(resultFormat);
        send('B', body);
    }

    private byte[] readMessage(byte[] type) throws IOException {
        type[0] = in.readByte();
        int len = in.readInt();
        // Framing defects desynchronise the stream, so this length can come from the middle of a
        // payload. Bound it from above too, or a bogus value up to 2^31 allocates its way to an
        // OutOfMemoryError in the shared surefire fork.
        Assert.assertTrue(
                "bogus message length " + len + " for type '" + (char) type[0] + "'",
                len >= 4 && len <= MAX_MESSAGE_LEN
        );
        byte[] body = new byte[len - 4];
        in.readFully(body);
        return body;
    }

    private ObjList<ObjList<String>> readRowsOrFail() throws IOException {
        QueryResult result = readResult();
        if (result.error != null) {
            Assert.fail("server returned an error: " + result.error);
        }
        return result.rows;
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
            switch (type[0]) {
                case 'R' -> {
                    int code = ByteBuffer.wrap(body).getInt();
                    if (code != 0) {
                        Assert.assertEquals("expected cleartext password auth", 3, code);
                        byte[] pwdBytes = cString("quest");
                        ByteBuffer pwd = ByteBuffer.allocate(pwdBytes.length);
                        pwd.put(pwdBytes);
                        send('p', pwd);
                    }
                }
                case 'Z' -> {
                    return;
                }
                case 'E' -> Assert.fail("startup failed: " + new String(body, StandardCharsets.UTF_8));
                default -> {
                    // Ignore ParameterStatus ('S'), BackendKeyData ('K'), and NoticeResponse ('N').
                }
            }
        }
    }

    static final class QueryResult {
        final ObjList<String> columns = new ObjList<>();
        final ObjList<ObjList<String>> rows = new ObjList<>();
        String error;

        @Override
        public String toString() {
            if (error != null) {
                return "ERROR: " + error;
            }
            StringBuilder sb = new StringBuilder();
            sb.append("cols=[");
            for (int i = 0; i < columns.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(columns.getQuick(i));
            }
            sb.append("] rows=[");
            for (int r = 0; r < rows.size(); r++) {
                if (r > 0) {
                    sb.append(", ");
                }
                sb.append('[');
                ObjList<String> row = rows.getQuick(r);
                for (int c = 0; c < row.size(); c++) {
                    if (c > 0) {
                        sb.append(", ");
                    }
                    sb.append(row.getQuick(c));
                }
                sb.append(']');
            }
            sb.append(']');
            return sb.toString();
        }
    }
}
