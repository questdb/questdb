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
 * A raw pgwire frontend. It reads every backend message strictly: a DataRow whose declared
 * length does not match the bytes its declared field count consumes fails the test instead of
 * silently desynchronising, and a server that stops mid-message trips the socket timeout.
 */
final class RawPGClient implements AutoCloseable {
    static final short FORMAT_BINARY = 1;
    static final short FORMAT_TEXT = 0;
    static final int PG_OID_INT8_ARRAY = 1016;
    static final int PG_OID_VARCHAR = 1043;
    static final int PG_OID_VARCHAR_ARRAY = 1015;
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
            // a hang shows up as this timeout rather than as a stuck test
            socket.setSoTimeout(SOCKET_TIMEOUT_MS);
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

    /**
     * Parses with unspecified parameter OIDs (0), sends Describe('S'), binds all parameters in
     * text format, executes, and returns parameter OIDs, column OIDs, and text rows.
     */
    QueryResult parseDescribeBindExecute(String sql, String... paramTexts) throws IOException {
        final int paramCount = paramTexts.length;
        byte[] sqlBytes = cString(sql);
        ByteBuffer parseBody = ByteBuffer.allocate(sqlBytes.length + 12 + paramCount * Integer.BYTES);
        parseBody.put((byte) 0);        // unnamed statement
        parseBody.put(sqlBytes);
        parseBody.putShort((short) paramCount);
        for (int i = 0; i < paramCount; i++) {
            parseBody.putInt(0);        // OID = 0 (unspecified)
        }
        send('P', parseBody);

        ByteBuffer describeBody = ByteBuffer.allocate(4);
        describeBody.put((byte) 'S');   // Describe statement
        describeBody.put((byte) 0);     // unnamed statement
        send('D', describeBody);

        final byte[][] encodedParams = new byte[paramCount][];
        int paramsPayloadBytes = 0;
        for (int i = 0; i < paramCount; i++) {
            encodedParams[i] = paramTexts[i].getBytes(StandardCharsets.UTF_8);
            paramsPayloadBytes += Integer.BYTES + encodedParams[i].length;
        }
        ByteBuffer bindBody = ByteBuffer.allocate(paramsPayloadBytes + 32 + paramCount * Short.BYTES);
        bindBody.put((byte) 0);         // unnamed portal
        bindBody.put((byte) 0);         // unnamed statement
        bindBody.putShort((short) paramCount);
        for (int i = 0; i < paramCount; i++) {
            bindBody.putShort(FORMAT_TEXT);
        }
        bindBody.putShort((short) paramCount);
        for (int i = 0; i < paramCount; i++) {
            bindBody.putInt(encodedParams[i].length);
            bindBody.put(encodedParams[i]);
        }
        bindBody.putShort((short) 1);
        bindBody.putShort(FORMAT_TEXT);
        send('B', bindBody);

        execute();
        sync();

        QueryResult result = new QueryResult();
        byte[] type = new byte[1];
        String error = null;
        while (true) {
            byte[] body = readMessage(type);
            switch (type[0]) {
                case 't':
                    readParameterDescription(body, result.paramOids);
                    break;
                case 'T':
                    result.columnOids.clear();
                    readRowDescription(body, result.columnOids);
                    break;
                case 'D':
                    result.rows.add(readDataRow(body));
                    break;
                case 'E':
                    error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                    break;
                case 'Z':
                    if (error != null) {
                        Assert.fail("server returned an error: " + error);
                    }
                    return result;
                default:
                    break;
            }
        }
    }

    ObjList<ObjList<String>> query(String sql, short[] resultFormats) throws IOException {
        parse(sql);
        bind(resultFormats);
        execute();
        sync();
        return readToReadyForQuery();
    }

    ObjList<ObjList<String>> queryBinaryLongArrayParam(
            String sql, long[] values, short resultFormat
    ) throws IOException {
        byte[] sqlBytes = cString(sql);
        ByteBuffer parseBody = ByteBuffer.allocate(sqlBytes.length + 16);
        parseBody.put((byte) 0);              // unnamed statement
        parseBody.put(sqlBytes);
        parseBody.putShort((short) 1);        // one parameter type OID
        parseBody.putInt(PG_OID_INT8_ARRAY);
        send('P', parseBody);

        ByteBuffer array = ByteBuffer.allocate(5 * Integer.BYTES + values.length * 3 * Integer.BYTES);
        array.putInt(1);                      // dimensions
        array.putInt(0);                      // has nulls
        array.putInt(20);                     // int8 element OID
        array.putInt(values.length);
        array.putInt(1);                      // lower bound
        for (int i = 0; i < values.length; i++) {
            array.putInt(Long.BYTES);
            array.putLong(values[i]);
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

        execute();
        sync();
        return readToReadyForQuery();
    }

    ObjList<ObjList<String>> queryBinaryVarcharArrayParam(
            String sql, String[] values, short resultFormat
    ) throws IOException {
        byte[] sqlBytes = cString(sql);
        ByteBuffer parseBody = ByteBuffer.allocate(sqlBytes.length + 16);
        parseBody.put((byte) 0);              // unnamed statement
        parseBody.put(sqlBytes);
        parseBody.putShort((short) 1);        // one parameter type OID
        parseBody.putInt(PG_OID_VARCHAR_ARRAY);
        send('P', parseBody);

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
        for (int i = 0; i < encoded.length; i++) {
            if (encoded[i] == null) {
                array.putInt(-1);
            } else {
                array.putInt(encoded[i].length);
                array.put(encoded[i]);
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

        execute();
        sync();
        return readToReadyForQuery();
    }

    /**
     * Runs a single-parameter statement, sending the parameter in text format and asking for the
     * result in {@code resultFormat}. The only route to a varchar-element array projection.
     */
    ObjList<ObjList<String>> queryParam(
            String sql, int paramTypeOid, String paramText, short resultFormat
    ) throws IOException {
        byte[] sqlBytes = cString(sql);
        ByteBuffer parseBody = ByteBuffer.allocate(sqlBytes.length + 16);
        parseBody.put((byte) 0);              // unnamed statement
        parseBody.put(sqlBytes);
        parseBody.putShort((short) 1);        // one parameter type OID
        parseBody.putInt(paramTypeOid);
        send('P', parseBody);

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

        execute();
        sync();
        return readToReadyForQuery();
    }

    private static byte[] cString(String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        byte[] bytes = new byte[utf8.length + 1];
        System.arraycopy(utf8, 0, bytes, 0, utf8.length);
        return bytes;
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

    private void bind(short[] resultFormats) throws IOException {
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

    private void execute() throws IOException {
        ByteBuffer body = ByteBuffer.allocate(8);
        body.put((byte) 0);           // unnamed portal
        body.putInt(0);               // no row limit
        send('E', body);
    }

    private void parse(String sql) throws IOException {
        byte[] sqlBytes = cString(sql);
        ByteBuffer body = ByteBuffer.allocate(sqlBytes.length + 8);
        body.put((byte) 0);           // unnamed statement
        body.put(sqlBytes);
        body.putShort((short) 0);     // no parameter type OIDs
        send('P', body);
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
        // the defects under test desynchronise the stream, so this "length" can be read out of
        // the middle of a payload. Bound it from above too, or a bogus value up to 2^31
        // allocates its way to an OutOfMemoryError in the shared surefire fork.
        Assert.assertTrue(
                "bogus message length " + len + " for type '" + (char) type[0] + "'",
                len >= 4 && len <= MAX_MESSAGE_LEN
        );
        byte[] body = new byte[len - 4];
        in.readFully(body);
        return body;
    }

    private ObjList<ObjList<String>> readToReadyForQuery() throws IOException {
        ObjList<ObjList<String>> rows = new ObjList<>();
        byte[] type = new byte[1];
        String error = null;
        while (true) {
            byte[] body = readMessage(type);
            switch (type[0]) {
                case 'D':
                    rows.add(readDataRow(body));
                    break;
                case 'E':
                    // keep reading: the ReadyForQuery that closes the batch has to be consumed
                    // before we bail, or the next query on this connection reads it instead of
                    // its own response and silently reports no rows
                    error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                    break;
                case 'Z':
                    if (error != null) {
                        Assert.fail("server returned an error: " + error);
                    }
                    return rows;
                default:
                    // T, C, S, 1, 2, n and friends carry no row data
                    break;
            }
        }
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

    private void sync() throws IOException {
        send('S', ByteBuffer.allocate(0));
    }

    static final class QueryResult {
        final IntList columnOids = new IntList();
        final IntList paramOids = new IntList();
        final ObjList<ObjList<String>> rows = new ObjList<>();
    }
}
