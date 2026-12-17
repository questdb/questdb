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

import io.questdb.PropertyKey;
import io.questdb.cutlass.pgwire.PGOids;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;

public class PGKeepLatestIntervalPushdownTest extends BasePGTest {
    private static final short FORMAT_TEXT = 0;
    private static final int MAX_MESSAGE_LEN = 16 * 1024 * 1024;
    private static final int PROTOCOL_VERSION_3_0 = 196608;
    private static final int SOCKET_TIMEOUT_MS = 15_000;

    @Test
    public void testStringBindPreservesImplicitCastAndErrorsOverPgWire() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> {
            createFixtures(connection);

            final String sql = "SELECT k, s FROM mv WHERE ts >= ?";
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                // Valid non-ISO PG-date format via setString() matches rows
                ps.setString(1, "2026-01-05 UTC");
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet("""
                            k[VARCHAR],s[VARCHAR]
                            k2,2026-01-05-beta
                            """, sink, rs);
                }

                // Valid numeric epoch nanoseconds string via setString() matches rows
                ps.setString(1, "1767571200000000000");
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet("""
                            k[VARCHAR],s[VARCHAR]
                            k2,2026-01-05-beta
                            """, sink, rs);
                }

                // Invalid STRING bind throws ImplicitCastException instead of silently returning 0 rows
                ps.setString(1, "not-a-date");
                try (ResultSet rs = ps.executeQuery()) {
                    Assert.fail("Expected PSQLException for invalid STRING bind, got rows: " + rs.next());
                } catch (PSQLException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("inconvertible value"));
                }
            }
        });
    }

    @Test
    public void testUntypedParameterInferenceAndPushdownOverPgWire() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, port) -> {
            createFixtures(connection);

            // 1. Common PGWire case via JDBC: untyped parameter used ONLY in ts >= ? keeps lower-bound pushdown
            //    and infers TIMESTAMP on Describe('S').
            final String pushdownSql = "SELECT k, s FROM mv WHERE ts >= ?";
            try (PreparedStatement ps = connection.prepareStatement(pushdownSql)) {
                final ParameterMetaData pmd = ps.getParameterMetaData();
                Assert.assertEquals(1, pmd.getParameterCount());
                Assert.assertEquals("timestamp", pmd.getParameterTypeName(1));
                for (int i = 0; i < 2; i++) {
                    ps.setTimestamp(1, Timestamp.from(Instant.parse("2026-01-05T00:00:00Z")));
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet("""
                                k[VARCHAR],s[VARCHAR]
                                k2,2026-01-05-beta
                                """, sink, rs);
                    }
                }
            }
            try (PreparedStatement ps = connection.prepareStatement("EXPLAIN " + pushdownSql)) {
                ps.setTimestamp(1, Timestamp.from(Instant.parse("2026-01-05T00:00:00Z")));
                try (ResultSet rs = ps.executeQuery()) {
                    final StringBuilder plan = new StringBuilder();
                    while (rs.next()) {
                        plan.append(rs.getString(1)).append('\n');
                    }
                    Assert.assertTrue(plan.toString(), plan.toString().contains("Interval backward scan on: mv"));
                }
            }

            // 2. Live PGWire extended query Parse(OID=0) + Describe('S') + Bind('2026-01-05') + Execute
            //    for shared $1 across timestamp and non-timestamp expressions.
            try (RawPGClient client = new RawPGClient(port)) {
                // Common case with $1 used only in ts >= $1 still infers PG_TIMESTAMP (1114) and pushes down
                final QueryResult singleRes = client.parseDescribeBindExecute(
                        "SELECT k, s FROM mv WHERE ts >= $1",
                        "2026-01-05"
                );
                Assert.assertEquals(1, singleRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_TIMESTAMP, singleRes.paramOids.getQuick(0));
                Assert.assertEquals(1, singleRes.rows.size());
                Assert.assertEquals("k2", singleRes.rows.getQuick(0).getQuick(0));

                final QueryResult explainRes = client.parseDescribeBindExecute(
                        "EXPLAIN SELECT k, s FROM mv WHERE ts >= $1",
                        "2026-01-05"
                );
                final StringBuilder rawPlan = new StringBuilder();
                for (int i = 0, n = explainRes.rows.size(); i < n; i++) {
                    rawPlan.append(explainRes.rows.getQuick(i).getQuick(0)).append('\n');
                }
                Assert.assertTrue(rawPlan.toString(), rawPlan.toString().contains("Interval backward scan on: mv"));

                // Shared $1 with starts_with(s, $1) infers PG_VARCHAR (1043) for both >= and <
                for (String op : new String[]{">=", "<"}) {
                    final QueryResult res = client.parseDescribeBindExecute(
                            "SELECT k, s FROM mv WHERE ts " + op + " $1 AND starts_with(s, $1)",
                            "2026-01-05"
                    );
                    Assert.assertEquals(1, res.paramOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, res.paramOids.getQuick(0));
                    if (">=".equals(op)) {
                        Assert.assertEquals(1, res.rows.size());
                        Assert.assertEquals("k2", res.rows.getQuick(0).getQuick(0));
                        Assert.assertEquals("2026-01-05-beta", res.rows.getQuick(0).getQuick(1));
                    } else {
                        Assert.assertEquals(0, res.rows.size());
                    }
                }

                // Shared $1 with s = $1 infers PG_VARCHAR (1043) and returns 0 rows without ImplicitCastException
                final QueryResult eqRes = client.parseDescribeBindExecute(
                        "SELECT k, s FROM mv WHERE ts >= $1 AND s = $1",
                        "2026-01-05"
                );
                Assert.assertEquals(1, eqRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_VARCHAR, eqRes.paramOids.getQuick(0));
                Assert.assertEquals(0, eqRes.rows.size());

                // Shared $1 in virtual projection ($1 AS tag and starts_with(s, $1)) infers PG_VARCHAR (1043)
                for (String op : new String[]{">=", "<"}) {
                    final QueryResult tagRes = client.parseDescribeBindExecute(
                            "SELECT ts, k, tag FROM (SELECT ts, k, $1 AS tag FROM t LATEST ON ts PARTITION BY k) WHERE ts " + op + " $1",
                            "2026-01-05"
                    );
                    Assert.assertEquals(1, tagRes.paramOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, tagRes.paramOids.getQuick(0));
                    Assert.assertEquals(3, tagRes.columnOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, tagRes.columnOids.getQuick(2));
                    Assert.assertEquals(1, tagRes.rows.size());
                    Assert.assertEquals(">=".equals(op) ? "k2" : "k1", tagRes.rows.getQuick(0).getQuick(1));
                    Assert.assertEquals("2026-01-05", tagRes.rows.getQuick(0).getQuick(2));

                    final QueryResult matchedRes = client.parseDescribeBindExecute(
                            "SELECT k, matched FROM (SELECT ts, k, starts_with(s, $1) AS matched FROM t LATEST ON ts PARTITION BY k) WHERE ts " + op + " $1",
                            "2026-01-05"
                    );
                    Assert.assertEquals(1, matchedRes.paramOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, matchedRes.paramOids.getQuick(0));
                    Assert.assertEquals(1, matchedRes.rows.size());
                    Assert.assertEquals(">=".equals(op) ? "k2" : "k1", matchedRes.rows.getQuick(0).getQuick(0));
                    Assert.assertEquals(">=".equals(op) ? "t" : "f", matchedRes.rows.getQuick(0).getQuick(1));
                }
            }
        });
    }

    private static byte[] cString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[bytes.length + 1];
        System.arraycopy(bytes, 0, out, 0, bytes.length);
        return out;
    }

    private void createFixtures(Connection connection) throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            st.execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            st.execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', '2026-01-01-alpha'),
                    ('2026-01-05T14:30:00.000000Z', 'k2', '2026-01-05-beta')
                    """);
        }
        drainWalAndMatViewQueues();
    }

    private static final class QueryResult {
        private final IntList columnOids = new IntList();
        private final IntList paramOids = new IntList();
        private final ObjList<ObjList<String>> rows = new ObjList<>();
    }

    private static final class RawPGClient implements AutoCloseable {
        private final DataInputStream in;
        private final OutputStream out;
        private final Socket socket;

        private RawPGClient(int port) throws IOException {
            socket = new Socket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", port), SOCKET_TIMEOUT_MS);
                socket.setSoTimeout(SOCKET_TIMEOUT_MS);
                in = new DataInputStream(socket.getInputStream());
                out = socket.getOutputStream();
                startup();
            } catch (Throwable t) {
                socket.close();
                throw t;
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        private static ObjList<String> readDataRow(byte[] body) {
            ByteBuffer bb = ByteBuffer.wrap(body);
            int columnCount = bb.getShort() & 0xffff;
            ObjList<String> row = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                int len = bb.getInt();
                if (len == -1) {
                    row.add(null);
                    continue;
                }
                byte[] value = new byte[len];
                bb.get(value);
                row.add(new String(value, StandardCharsets.UTF_8));
            }
            return row;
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

        private QueryResult parseDescribeBindExecute(String sql, String paramText) throws IOException {
            byte[] sqlBytes = cString(sql);
            ByteBuffer parseBody = ByteBuffer.allocate(sqlBytes.length + 16);
            parseBody.put((byte) 0);        // unnamed statement
            parseBody.put(sqlBytes);
            parseBody.putShort((short) 1);  // one parameter type OID
            parseBody.putInt(0);            // OID = 0 (unspecified)
            send('P', parseBody);

            ByteBuffer describeBody = ByteBuffer.allocate(4);
            describeBody.put((byte) 'S');   // Describe statement
            describeBody.put((byte) 0);     // unnamed statement
            send('D', describeBody);

            byte[] paramBytes = paramText.getBytes(StandardCharsets.UTF_8);
            ByteBuffer bindBody = ByteBuffer.allocate(paramBytes.length + 32);
            bindBody.put((byte) 0);         // unnamed portal
            bindBody.put((byte) 0);         // unnamed statement
            bindBody.putShort((short) 1);
            bindBody.putShort(FORMAT_TEXT);
            bindBody.putShort((short) 1);
            bindBody.putInt(paramBytes.length);
            bindBody.put(paramBytes);
            bindBody.putShort((short) 1);
            bindBody.putShort(FORMAT_TEXT);
            send('B', bindBody);

            ByteBuffer execBody = ByteBuffer.allocate(8);
            execBody.put((byte) 0);         // unnamed portal
            execBody.putInt(0);             // no row limit
            send('E', execBody);

            send('S', ByteBuffer.allocate(0));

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

        private byte[] readMessage(byte[] type) throws IOException {
            type[0] = in.readByte();
            int len = in.readInt();
            Assert.assertTrue(len >= 4 && len <= MAX_MESSAGE_LEN);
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
                    Assert.assertEquals(3, code);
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
