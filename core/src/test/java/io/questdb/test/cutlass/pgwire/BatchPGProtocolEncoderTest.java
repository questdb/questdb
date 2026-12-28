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
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Verifies exact PGWire DataRow byte parity between BATCH native encoding and LEGACY encoding
 * across text, binary, and mixed per-column format codes, tight send buffers, oversized single
 * rows, portal fetch-size suspension, wide schemas (>32 columns), and mid-stream row errors.
 */
public class BatchPGProtocolEncoderTest extends BasePGTest {
    private static final short FORMAT_BINARY = 1;
    private static final short FORMAT_TEXT = 0;
    private static final int PROTOCOL_VERSION_3_0 = 196_608;
    private static final int SOCKET_TIMEOUT_MS = 15_000;

    @Before
    @Override
    public void setUp() {
        super.setUp();
        // Force multi-chunk buffer flush/resume and oversized single-row fallback paths.
        sendBufferSize = 512;
    }

    @Test
    public void testAllColumnTypesTextBinaryAndMixedWireParity() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            executeAllTypesFixture();

            try (WireClient legacy = new WireClient(port, "legacy");
                 WireClient batch = new WireClient(port, "batch")) {
                final String allCols = "SELECT * FROM pg_all";

                // 1. Simple query (text format).
                assertWireEqual("simple all_types", legacy.simpleQuery(allCols), batch.simpleQuery(allCols));

                // 2. Extended query with all-text format code.
                assertWireEqual("ext text all_types",
                        legacy.extendedQuery(allCols, new short[]{FORMAT_TEXT}, 0),
                        batch.extendedQuery(allCols, new short[]{FORMAT_TEXT}, 0));

                // 3. Extended query with all-binary format code.
                assertWireEqual("ext binary all_types",
                        legacy.extendedQuery(allCols, new short[]{FORMAT_BINARY}, 0),
                        batch.extendedQuery(allCols, new short[]{FORMAT_BINARY}, 0));

                // 4. Extended query with alternating text/binary per-column format codes.
                final short[] mixed = new short[26];
                for (int i = 0; i < mixed.length; i++) {
                    mixed[i] = (i & 1) == 0 ? FORMAT_BINARY : FORMAT_TEXT;
                }
                assertWireEqual("ext mixed all_types",
                        legacy.extendedQuery(allCols, mixed, 0),
                        batch.extendedQuery(allCols, mixed, 0));

                // 5. All-fixed SIMD fast path (PG binary block encoder Stage 2A).
                final String fixedOnly = "SELECT id, b, v_byte, v_short, v_int, v_long, v_flt, v_dbl, v_date, ts, v_ts_ns, v_uuid, v_ipv4 FROM pg_all";
                assertWireEqual("ext binary fixed_only",
                        legacy.extendedQuery(fixedOnly, new short[]{FORMAT_BINARY}, 0),
                        batch.extendedQuery(fixedOnly, new short[]{FORMAT_BINARY}, 0));
                assertWireEqual("ext text fixed_only",
                        legacy.extendedQuery(fixedOnly, new short[]{FORMAT_TEXT}, 0),
                        batch.extendedQuery(fixedOnly, new short[]{FORMAT_TEXT}, 0));

                // 6. Filtered rows (non-identity row mapping) + VARCHAR slice / expression columns.
                final String filteredExpr = """
                        SELECT id,
                               v_long * 3 AS scaled,
                               'expr_' || s_var AS vslice,
                               s_sym,
                               ts
                        FROM pg_all
                        WHERE id % 3 <> 0""";
                assertWireEqual("ext binary filtered",
                        legacy.extendedQuery(filteredExpr, new short[]{FORMAT_BINARY}, 0),
                        batch.extendedQuery(filteredExpr, new short[]{FORMAT_BINARY}, 0));
                assertWireEqual("ext text filtered",
                        legacy.extendedQuery(filteredExpr, new short[]{FORMAT_TEXT}, 0),
                        batch.extendedQuery(filteredExpr, new short[]{FORMAT_TEXT}, 0));

                // 7. Empty result set.
                final String emptySql = "SELECT * FROM pg_all WHERE id < 0";
                assertWireEqual("ext binary empty",
                        legacy.extendedQuery(emptySql, new short[]{FORMAT_BINARY}, 0),
                        batch.extendedQuery(emptySql, new short[]{FORMAT_BINARY}, 0));
                assertWireEqual("simple empty",
                        legacy.simpleQuery(emptySql),
                        batch.simpleQuery(emptySql));
            }
        });
    }

    @Test
    public void testMidStreamRowErrorAndConnectionRecovery() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE pg_err AS (SELECT x AS id, 'row_' || x AS txt FROM long_sequence(80))");

            try (WireClient legacy = new WireClient(port, "legacy");
                 WireClient batch = new WireClient(port, "batch")) {
                final String errSql = "SELECT id, txt, (10::DECIMAL(10, 0) / (id - 45)::DECIMAL(10, 0)) AS q FROM pg_err";
                final WireResult lText = legacy.extendedQuery(errSql, new short[]{FORMAT_TEXT}, 0);
                final WireResult bText = batch.extendedQuery(errSql, new short[]{FORMAT_TEXT}, 0);
                Assert.assertNotNull("expected LEGACY error", lText.error);
                Assert.assertNotNull("expected BATCH error", bText.error);
                Assert.assertEquals(lText.error, bText.error);

                final WireResult lBin = legacy.extendedQuery(errSql, new short[]{FORMAT_BINARY}, 0);
                final WireResult bBin = batch.extendedQuery(errSql, new short[]{FORMAT_BINARY}, 0);
                Assert.assertNotNull("expected LEGACY binary error", lBin.error);
                Assert.assertNotNull("expected BATCH binary error", bBin.error);
                Assert.assertEquals(lBin.error, bBin.error);

                // Both connections must remain healthy after the mid-stream error.
                assertWireEqual("post-error health",
                        legacy.simpleQuery("SELECT count() FROM pg_err"),
                        batch.simpleQuery("SELECT count() FROM pg_err"));
            }
        });
    }

    @Test
    public void testOversizedRowFallbackPortalSuspensionAndWideSchema() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE pg_edge AS (
                        SELECT
                            x AS id,
                            CASE WHEN x = 5 OR x = 25 THEN lpad('', 2_000, 'X') ELSE 'ok_' || x END::VARCHAR AS big_vc,
                            'sym_' || (x % 9) AS sy,
                            timestamp_sequence('2024-06-01T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(60)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            try (WireClient legacy = new WireClient(port, "legacy");
                 WireClient batch = new WireClient(port, "batch")) {
                // 1. Oversized rows (> 512B sendBufferSize) trigger fallback to row path and resume batch encoding.
                final String bigSql = "SELECT id, big_vc, sy, ts FROM pg_edge";
                assertWireEqual("oversized text",
                        legacy.extendedQuery(bigSql, new short[]{FORMAT_TEXT}, 0),
                        batch.extendedQuery(bigSql, new short[]{FORMAT_TEXT}, 0));
                assertWireEqual("oversized binary",
                        legacy.extendedQuery(bigSql, new short[]{FORMAT_BINARY}, 0),
                        batch.extendedQuery(bigSql, new short[]{FORMAT_BINARY}, 0));

                // 2. Portal fetch-size suspension (maxRows = 7) across batch boundaries.
                assertWireEqual("portal fetch=7 text",
                        legacy.extendedQuery(bigSql, new short[]{FORMAT_TEXT}, 7),
                        batch.extendedQuery(bigSql, new short[]{FORMAT_TEXT}, 7));
                assertWireEqual("portal fetch=7 binary",
                        legacy.extendedQuery(bigSql, new short[]{FORMAT_BINARY}, 7),
                        batch.extendedQuery(bigSql, new short[]{FORMAT_BINARY}, 7));

                // 3. Wide schema (> 32 columns) exercises generic fallback cleanly.
                final StringBuilder wide = new StringBuilder("SELECT ");
                for (int i = 0; i < 40; i++) {
                    if (i > 0) {
                        wide.append(", ");
                    }
                    wide.append("(id + ").append(i).append(") AS c").append(i);
                }
                wide.append(" FROM pg_edge LIMIT 30");
                assertWireEqual("wide 40 cols binary",
                        legacy.extendedQuery(wide.toString(), new short[]{FORMAT_BINARY}, 0),
                        batch.extendedQuery(wide.toString(), new short[]{FORMAT_BINARY}, 0));
                assertWireEqual("wide 40 cols text",
                        legacy.extendedQuery(wide.toString(), new short[]{FORMAT_TEXT}, 0),
                        batch.extendedQuery(wide.toString(), new short[]{FORMAT_TEXT}, 0));
            }
        });
    }

    private static void assertWireEqual(String label, WireResult expected, WireResult actual) {
        Assert.assertEquals(label + " error", expected.error, actual.error);
        Assert.assertEquals(label + " row count", expected.rows.size(), actual.rows.size());
        for (int i = 0, n = expected.rows.size(); i < n; i++) {
            final byte[] expRow = expected.rows.getQuick(i);
            final byte[] actRow = actual.rows.getQuick(i);
            if (!Arrays.equals(expRow, actRow)) {
                Assert.fail(label + " DataRow mismatch at row " + i
                        + "\nexpected len=" + expRow.length + " " + new String(expRow, StandardCharsets.UTF_8)
                        + "\nactual   len=" + actRow.length + " " + new String(actRow, StandardCharsets.UTF_8));
            }
        }
    }

    private static byte[] cString(String value) {
        final byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        final byte[] out = new byte[utf8.length + 1];
        System.arraycopy(utf8, 0, out, 0, utf8.length);
        return out;
    }

    private void executeAllTypesFixture() throws Exception {
        execute("""
                CREATE TABLE pg_all AS (
                    SELECT
                        x AS id,
                        (x % 2 = 0) AS b,
                        (x % 127)::BYTE AS v_byte,
                        (x * 7)::SHORT AS v_short,
                        CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 'A' ELSE 'z' END::CHAR AS v_char,
                        CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN -2_147_483_647 ELSE (x * 13)::INT END AS v_int,
                        CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN -9_223_372_036_854_775_807L ELSE x * 17 END AS v_long,
                        CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN NaN::FLOAT WHEN 2 THEN 'Infinity'::FLOAT WHEN 3 THEN '-Infinity'::FLOAT ELSE (x * 0.5)::FLOAT END AS v_flt,
                        CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN NaN WHEN 2 THEN 'Infinity'::DOUBLE WHEN 3 THEN -0.0 ELSE x * 0.25 END AS v_dbl,
                        CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN (-86_400_000L * 500)::DATE ELSE (x * 86_400_000L)::DATE END AS v_date,
                        CASE x % 5 WHEN 0 THEN NULL ELSE timestamp_sequence('1969-12-31T23:59:50.123456Z', 2_500_000L) END::TIMESTAMP_NS AS v_ts_ns,
                        CASE x % 5 WHEN 0 THEN NULL ELSE 'sym_' || (x % 8) END::SYMBOL AS s_sym,
                        CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'a"b,c\\n\\r\\t' ELSE 'utf8_\\u017elu\\u0165_long_text_' || x END::VARCHAR AS s_var,
                        CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'str_\\u00e9_' || x END::STRING AS s_str,
                        CASE x % 5 WHEN 0 THEN NULL ELSE ('11111111-2222-3333-4444-55555555555' || (x % 9))::UUID END AS v_uuid,
                        CASE x % 5 WHEN 0 THEN NULL ELSE ('192.168.1.' || (x % 250))::IPV4 END AS v_ipv4,
                        ('0x0' || (x % 9))::LONG256 AS v_l256,
                        'sp052w92'::GEOHASH(8c) AS v_geo,
                        CASE x % 5 WHEN 0 THEN NULL ELSE (x % 9)::DECIMAL(2, 1) END AS d8,
                        (x % 90)::DECIMAL(4, 2) AS d16,
                        x::DECIMAL(9, 3) AS d32,
                        CASE x % 5 WHEN 0 THEN NULL ELSE (x * 11)::DECIMAL(18, 4) END AS d64,
                        (x * 13)::DECIMAL(30, 5) AS d128,
                        (x * 17)::DECIMAL(60, 6) AS d256,
                        ARRAY[x::DOUBLE, 1.5] AS arr,
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                    FROM long_sequence(120)
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
    }

    private static final class WireClient implements AutoCloseable {
        private final DataInputStream in;
        private final OutputStream out;
        private final Socket socket;

        WireClient(int port, String engineMode) throws IOException {
            socket = new Socket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", port), SOCKET_TIMEOUT_MS);
                socket.setSoTimeout(SOCKET_TIMEOUT_MS);
                in = new DataInputStream(socket.getInputStream());
                out = socket.getOutputStream();
                startup(engineMode);
            } catch (Throwable t) {
                socket.close();
                throw t;
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        WireResult extendedQuery(String sql, short[] resultFormats, int maxRows) throws IOException {
            // Parse unnamed statement.
            final byte[] sqlBytes = cString(sql);
            final ByteBuffer parse = ByteBuffer.allocate(1 + sqlBytes.length + Short.BYTES);
            parse.put((byte) 0);
            parse.put(sqlBytes);
            parse.putShort((short) 0);
            send('P', parse);

            // Bind unnamed portal with requested result format codes.
            final ByteBuffer bind = ByteBuffer.allocate(1 + 1 + Short.BYTES + Short.BYTES + Short.BYTES + resultFormats.length * Short.BYTES);
            bind.put((byte) 0);
            bind.put((byte) 0);
            bind.putShort((short) 0);
            bind.putShort((short) 0);
            bind.putShort((short) resultFormats.length);
            for (short fmt : resultFormats) {
                bind.putShort(fmt);
            }
            send('B', bind);

            final WireResult result = new WireResult();
            while (true) {
                final ByteBuffer exec = ByteBuffer.allocate(1 + Integer.BYTES);
                exec.put((byte) 0);
                exec.putInt(maxRows);
                send('E', exec);
                send('S', ByteBuffer.allocate(0));

                final boolean isSuspended = readMessages(result);
                if (!isSuspended || maxRows <= 0 || result.error != null) {
                    return result;
                }
            }
        }

        WireResult simpleQuery(String sql) throws IOException {
            final byte[] sqlBytes = cString(sql);
            final ByteBuffer body = ByteBuffer.allocate(sqlBytes.length);
            body.put(sqlBytes);
            send('Q', body);
            final WireResult result = new WireResult();
            readMessages(result);
            return result;
        }

        private byte[] readMessage(byte[] typeOut) throws IOException {
            typeOut[0] = in.readByte();
            final int len = in.readInt();
            Assert.assertTrue("invalid PG message length: " + len, len >= 4 && len <= 4 * 1024 * 1024);
            final byte[] body = new byte[len - 4];
            in.readFully(body);
            return body;
        }

        private boolean readMessages(WireResult outResult) throws IOException {
            final byte[] type = new byte[1];
            boolean isSuspended = false;
            while (true) {
                final byte[] body = readMessage(type);
                switch (type[0]) {
                    case 'D' -> outResult.rows.add(body);
                    case 's' -> isSuspended = true;
                    case 'E' -> outResult.error = extractErrorMessage(body);
                    case 'Z' -> {
                        return isSuspended;
                    }
                    default -> {
                        // Ignore T, C, 1, 2, n, S, I.
                    }
                }
            }
        }

        private static String extractErrorMessage(byte[] body) {
            final ByteArrayOutputStream msg = new ByteArrayOutputStream();
            int i = 0;
            while (i < body.length && body[i] != 0) {
                final byte field = body[i++];
                final int start = i;
                while (i < body.length && body[i] != 0) {
                    i++;
                }
                if (field == 'M' || field == 'P') {
                    msg.write(field);
                    msg.write(':');
                    msg.write(body, start, i - start);
                    msg.write('|');
                }
                if (i < body.length) {
                    i++;
                }
            }
            return msg.toString(StandardCharsets.UTF_8);
        }

        private void send(char type, ByteBuffer body) throws IOException {
            final int len = body.position();
            final ByteBuffer msg = ByteBuffer.allocate(len + 5);
            msg.put((byte) type);
            msg.putInt(len + 4);
            msg.put(body.array(), 0, len);
            out.write(msg.array(), 0, msg.position());
            out.flush();
        }

        private void startup(String engineMode) throws IOException {
            final byte[] user = cString("user");
            final byte[] userVal = cString("admin");
            final byte[] db = cString("database");
            final byte[] dbVal = cString("qdb");
            final byte[] opt = cString("options");
            final byte[] optVal = cString("-cquery_engine=" + engineMode);
            final int len = 4 + 4 + user.length + userVal.length + db.length + dbVal.length + opt.length + optVal.length + 1;
            final ByteBuffer msg = ByteBuffer.allocate(len);
            msg.putInt(len);
            msg.putInt(PROTOCOL_VERSION_3_0);
            msg.put(user).put(userVal).put(db).put(dbVal).put(opt).put(optVal).put((byte) 0);
            out.write(msg.array(), 0, msg.position());
            out.flush();

            final byte[] type = new byte[1];
            while (true) {
                final byte[] body;
                try {
                    body = readMessage(type);
                } catch (EOFException e) {
                    throw new IOException("server closed during startup", e);
                }
                if (type[0] == 'R') {
                    final int code = ByteBuffer.wrap(body).getInt();
                    if (code == 3) {
                        final ByteBuffer pwd = ByteBuffer.allocate(16);
                        pwd.put(cString("quest"));
                        send('p', pwd);
                    }
                } else if (type[0] == 'Z') {
                    return;
                } else if (type[0] == 'E') {
                    Assert.fail("PG startup failed: " + new String(body, StandardCharsets.UTF_8));
                }
            }
        }
    }

    private static final class WireResult {
        final ObjList<byte[]> rows = new ObjList<>();
        String error;
    }
}
