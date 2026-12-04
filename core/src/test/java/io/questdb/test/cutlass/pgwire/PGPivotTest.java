/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2024 QuestDB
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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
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
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;


public class PGPivotTest extends BasePGTest {
    private static final long DAY1_NOON = MicrosFormatUtils.parseTimestamp("2026-06-14T12:00:00.000000Z");
    private static final long DAY2_NOON = MicrosFormatUtils.parseTimestamp("2026-06-15T12:00:00.000000Z");
    private static final int MAX_MESSAGE_LEN = 1 << 20;
    private static final int PROTOCOL_VERSION_3_0 = 196_608;
    private static final int SOCKET_TIMEOUT_MS = 10_000;

    @Test
    public void testBindVariablesAreAllowedElsewhereInPivot() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x) GROUP BY x) ORDER BY x LIMIT ?")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    x[INTEGER],1[BIGINT],2[BIGINT]
                                    1,5,null
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testDynamicPivotIsNotCached() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x))")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    1[BIGINT],2[BIGINT]
                                    5,6
                                    """,
                            sink,
                            rs
                    );
                }
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (3, 7), (4, 8);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x))")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    1[BIGINT],2[BIGINT],3[BIGINT],4[BIGINT]
                                    5,6,7,8
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testDynamicPivotWithBindVariables() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo WHERE x IN ? ORDER BY x))")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    1[BIGINT]
                                    5
                                    """,
                            sink,
                            rs
                    );
                    if (mode != Mode.SIMPLE) {
                        Assert.fail("should not be supported");
                    }
                } catch (SQLException e) {
                    Assert.assertEquals("ERROR: PIVOT IN subquery returned empty result set\n" +
                            "  Position: 29", e.getMessage());
                }
            }
        });
    }

    @Test
    public void testPivotDottedColumnNames() throws Exception {
        // Pivot values containing dots ('FNCL 2.5') are wrapped in protective quotes internally so
        // the optimiser does not split them at the dot. The PG RowDescription must surface the
        // clean names, not "FNCL 2.5" with embedded quotes (regression for the quote leak).
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE data (grp INT, cat STRING, val INT);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO data VALUES (1,'FNCL 2.5',10),(1,'FNCL 3.0',20),(2,'FNCL 2.5',30),(2,'FNCL 3.0',40);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("data PIVOT (sum(val) FOR cat IN ('FNCL 2.5','FNCL 3.0') GROUP BY grp) ORDER BY grp")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    grp[INTEGER],FNCL 2.5[BIGINT],FNCL 3.0[BIGINT]
                                    1,10,20
                                    2,30,40
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testPivotOperatorTokenColumnNames() throws Exception {
        // Pivot values 'in' and 'and' collide with operator tokens, so the compiler wraps them in
        // protective quotes internally. The PG RowDescription must surface the clean names in /
        // and, not "in" / "and" - the quotes must not leak to wire clients (regression).
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE data (grp INT, cat STRING, val INT);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO data VALUES (1,'in',10),(1,'and',20),(2,'in',30),(2,'and',40);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("data PIVOT (sum(val) FOR cat IN ('in','and') GROUP BY grp) ORDER BY grp")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    grp[INTEGER],in[BIGINT],and[BIGINT]
                                    1,10,20
                                    2,30,40
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testPivotWithPortal() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            connection.setAutoCommit(false);
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT, z INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y, z) VALUES (1, 2, 3), (4,5,6), (7,8,9), (10,11,12), (13,14,15), (16,17,18), (19,20,21), (21,22,23), (24,25,26), (27, 28, 29), (30, 31, 32), (33, 34, 35), (36, 37, 38), (39, 40, 41);")) {
                Assert.assertFalse(ps.execute());
            }

            connection.commit();

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x) GROUP BY z)")) {
                ps.setFetchSize(1);
                Assert.assertTrue(ps.execute());

                try (ResultSet rs = ps.executeQuery()) {
                    rs.setFetchSize(1);
                    int count = 0;

                    while (rs.next()) {
                        ++count;
                    }

                    Assert.assertEquals(14, count);
                }
            }
        });
    }

    @Test
    public void testRegularPivotWithBindVariables() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (?))")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    '1'::INT[BIGINT]
                                    5
                                    """,
                            sink,
                            rs
                    );
                    if (mode != Mode.SIMPLE) {
                        Assert.fail("should not be supported");
                    }
                } catch (SQLException e) {
                    Assert.assertEquals("ERROR: constant expected\n" +
                            "  Position: 29", e.getMessage());
                }
            }
        });
    }

    @Test
    public void testDynamicPivotFreshNonSetConnectionUsesCurrentNow() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY2_NOON);
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('1970-01-01T00:00:00.000000Z', 'epoch_sym', 1),
                    ('2026-06-14T12:00:00.000000Z', 'yesterday_sym', 10),
                    ('2026-06-15T10:00:00.000000Z', 'today_sym', 100)
                    """);
            execute("CREATE TABLE t_modern (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_modern VALUES
                    ('2026-06-14T12:00:00.000000Z', 'yesterday_sym', 10),
                    ('2026-06-15T10:00:00.000000Z', 'today_sym', 100)
                    """);
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_ns VALUES
                    ('1970-01-01T00:00:00.000000000Z', 'epoch_ns', 1),
                    ('2026-06-15T10:00:00.000000000Z', 'today_ns', 100)
                    """);
            execute("CREATE VIEW v_pivot AS (SELECT 1 AS x)");

            final ObjList<String> queries = new ObjList<>();
            final ObjList<String> expected = new ObjList<>();
            queries.add("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))");
            expected.add("cols=[epoch_sym, yesterday_sym, today_sym] rows=[[1, 10, 100]]");
            queries.add("SELECT * FROM t_modern PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_modern WHERE ts <= now()))");
            expected.add("cols=[yesterday_sym, today_sym] rows=[[10, 100]]");
            queries.add("SELECT * FROM t_modern PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_modern WHERE ts NOT IN '$today'))");
            expected.add("cols=[yesterday_sym] rows=[[10]]");
            queries.add("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts IN '$today'))");
            expected.add("cols=[today_sym] rows=[[100]]");
            queries.add("SELECT * FROM t_ns PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_ns WHERE ts <= now_ns()))");
            expected.add("cols=[epoch_ns, today_ns] rows=[[1, 100]]");

            for (int i = 0, n = queries.size(); i < n; i++) {
                final String sql = queries.getQuick(i);
                final RawQueryResult extRes = runOnFreshServer(port -> {
                    try (RawPGClient client = new RawPGClient(port)) {
                        return client.extendedQuery(sql);
                    }
                });
                final RawQueryResult simpleRes = runOnFreshServer(port -> {
                    try (RawPGClient client = new RawPGClient(port)) {
                        return client.simpleQuery(sql);
                    }
                });
                Assert.assertEquals(sql, expected.getQuick(i), simpleRes.toString());
                Assert.assertEquals(sql, expected.getQuick(i), extRes.toString());
            }

            // ALTER VIEW executes during msgParse() and must also evaluate its PIVOT IN subquery at current now.
            final RawQueryResult alterRes = runOnFreshServer(port -> {
                try (RawPGClient client = new RawPGClient(port)) {
                    RawQueryResult alter = client.extendedQuery(
                            "ALTER VIEW v_pivot AS (SELECT * FROM t_modern PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_modern WHERE ts <= now())))"
                    );
                    Assert.assertNull("ALTER VIEW failed: " + alter.error, alter.error);
                    return client.extendedQuery("SELECT * FROM v_pivot");
                }
            });
            Assert.assertEquals("cols=[yesterday_sym, today_sym] rows=[[10, 100]]", alterRes.toString());

            // A connection that hits an empty PIVOT IN subquery error must recover cleanly.
            final RawQueryResult recoveryRes = runOnFreshServer(port -> {
                try (RawPGClient client = new RawPGClient(port)) {
                    RawQueryResult err = client.extendedQuery(
                            "SELECT * FROM t_modern PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_modern WHERE ts > now()))"
                    );
                    Assert.assertNotNull("expected empty PIVOT IN subquery error", err.error);
                    TestUtils.assertContains(err.error, "PIVOT IN subquery returned empty result set");
                    return client.extendedQuery("SELECT 1 AS ok");
                }
            });
            Assert.assertEquals("cols=[ok] rows=[[1]]", recoveryRes.toString());
        });
    }

    @Test
    public void testDynamicPivotIdleJdbcConnectionOpenedEarlier() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_NOON);
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-06-14T10:00:00.000000Z', 'day1', 10),
                    ('2026-06-15T10:00:00.000000Z', 'day2', 20)
                    """);
            try (
                    final PGServer server = createPGServer(2);
                    WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                for (int i = 0; i < 60_000 && !server.isListening(); i++) {
                    Os.sleep(1);
                }
                // pgjdbc sends startup SET at DAY1_NOON; the connection sits idle until DAY2_NOON.
                try (Connection conn = getConnection(Mode.EXTENDED, server.getPort(), false, -2)) {
                    currentMicros = DAY2_NOON;
                    try (
                            PreparedStatement ps = conn.prepareStatement("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))");
                            ResultSet rs = ps.executeQuery()
                    ) {
                        assertResultSet(
                                """
                                        day1[BIGINT],day2[BIGINT]
                                        10,20
                                        """,
                                sink,
                                rs
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testDynamicPivotNamedStatementBoundToNamedPortalAtLaterTime() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_NOON);
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-06-14T10:00:00.000000Z', 'day1', 10),
                    ('2026-06-15T10:00:00.000000Z', 'day2', 20)
                    """);
            final String sql = "SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))";
            final RawQueryResult res = runOnFreshServer(port -> {
                try (RawPGClient client = new RawPGClient(port)) {
                    // Parse named statement s1 at DAY1_NOON.
                    client.parseNamed("s1", sql);
                    client.sync();
                    RawQueryResult parseRes = client.readResult();
                    Assert.assertNull("Parse failed: " + parseRes.error, parseRes.error);

                    // Advance clock to DAY2_NOON; Bind into named portal p1 triggers processBind() -> compileNewSQL().
                    currentMicros = DAY2_NOON;
                    client.bindNamed("p1", "s1");
                    client.describePortal("p1");
                    client.executeNamed("p1");
                    client.sync();
                    return client.readResult();
                }
            });
            Assert.assertEquals("cols=[day1, day2] rows=[[10, 20]]", res.toString());
        });
    }

    @Test
    public void testDynamicPivotPreservesFixedClockOutsidePgWire() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY2_NOON);
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-06-14T10:00:00.000000Z', 'day1', 10),
                    ('2026-06-15T10:00:00.000000Z', 'day2', 20)
                    """);
            try (SqlExecutionContextImpl fixedCtx = new SqlExecutionContextImpl(engine, 1); SqlCompiler compiler = engine.getSqlCompiler()) {
                fixedCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                fixedCtx.setNowAndFixClock(DAY1_NOON, ColumnType.TIMESTAMP_MICRO);
                CompiledQuery cq = compiler.compile(
                        "SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))",
                        fixedCtx
                );
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    RecordMetadata meta = factory.getMetadata();
                    Assert.assertEquals(1, meta.getColumnCount());
                    Assert.assertEquals("day1", meta.getColumnName(0));
                }
            }
        });
    }

    @Test
    public void testDynamicPivotRecycledConnectionContextAcrossDisconnects() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_NOON);
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-06-14T10:00:00.000000Z', 'day1', 10),
                    ('2026-06-15T10:00:00.000000Z', 'day2', 20)
                    """);
            try (
                    final PGServer server = createPGServer(1);
                    WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                for (int i = 0; i < 60_000 && !server.isListening(); i++) {
                    Os.sleep(1);
                }
                // Client 1 runs at DAY1_NOON and disconnects, returning PGConnectionContext to the server pool.
                try (RawPGClient client1 = new RawPGClient(server.getPort())) {
                    client1.simpleQuery("SELECT 1");
                    client1.terminate();
                }
                for (int i = 0; i < 5_000 && server.getGroupConnectionCount(0) > 0; i++) {
                    Os.sleep(1);
                }
                // Advance clock to DAY2_NOON; fresh non-SET Client 2 reuses the recycled PGConnectionContext.
                currentMicros = DAY2_NOON;
                try (RawPGClient client2 = new RawPGClient(server.getPort())) {
                    RawQueryResult nowRes = client2.extendedQuery(
                            "SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))"
                    );
                    Assert.assertEquals("cols=[day1, day2] rows=[[10, 20]]", nowRes.toString());
                }
            }
        });
    }

    @Test
    public void testDynamicPivotReusedConnectionUsesCurrentNow() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(DAY1_NOON);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                st.execute("""
                        INSERT INTO t VALUES
                        ('2026-06-14T10:00:00.000000Z', 'day1', 10),
                        ('2026-06-15T10:00:00.000000Z', 'day2', 20)
                        """);
            }

            final ObjList<String> queries = new ObjList<>();
            final ObjList<String> expected = new ObjList<>();
            queries.add("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))");
            expected.add("""
                    day1[BIGINT],day2[BIGINT]
                    10,20
                    """);
            queries.add("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts NOT IN '$today'))");
            expected.add("""
                    day1[BIGINT]
                    10
                    """);
            queries.add("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts IN '$today'))");
            expected.add("""
                    day2[BIGINT]
                    20
                    """);
            queries.add("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts IN today()))");
            expected.add("""
                    day2[BIGINT]
                    20
                    """);

            for (int i = 0, n = queries.size(); i < n; i++) {
                // Run a prior statement at DAY1_NOON so the connection carries a stale "now", then advance to DAY2_NOON.
                currentMicros = DAY1_NOON;
                try (Statement st = connection.createStatement()) {
                    st.execute("SELECT 1");
                }
                currentMicros = DAY2_NOON;
                try (
                        PreparedStatement ps = connection.prepareStatement(queries.getQuick(i));
                        ResultSet rs = ps.executeQuery()
                ) {
                    assertResultSet(expected.getQuick(i), sink, rs);
                }
            }

            // EXPLAIN also runs runPivotInSubquery() during msgParse().
            currentMicros = DAY1_NOON;
            try (Statement st = connection.createStatement()) {
                st.execute("SELECT 1");
            }
            currentMicros = DAY2_NOON;
            try (
                    PreparedStatement ps = connection.prepareStatement(
                            "EXPLAIN SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))"
                    );
                    ResultSet rs = ps.executeQuery()
            ) {
                final StringSink plan = new StringSink();
                while (rs.next()) {
                    plan.put(rs.getString(1)).put('\n');
                }
                TestUtils.assertContains(plan, "day1");
                TestUtils.assertContains(plan, "day2");
            }
        });
    }

    private RawQueryResult runOnFreshServer(RawServerAction action) throws Exception {
        try (
                final PGServer server = createPGServer(2);
                WorkerPool workerPool = server.getWorkerPool()
        ) {
            workerPool.start(LOG);
            for (int i = 0; i < 60_000 && !server.isListening(); i++) {
                Os.sleep(1);
            }
            return action.run(server.getPort());
        }
    }

    @FunctionalInterface
    private interface RawServerAction {
        RawQueryResult run(int port) throws Exception;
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

        public void bindNamed(String portalName, String stmtName) throws IOException {
            byte[] pBytes = cString(portalName);
            byte[] sBytes = cString(stmtName);
            ByteBuffer body = ByteBuffer.allocate(pBytes.length + sBytes.length + 16);
            body.put(pBytes);
            body.put(sBytes);
            body.putShort((short) 0);
            body.putShort((short) 0);
            body.putShort((short) 0);
            send('B', body);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        public void describePortal(String portalName) throws IOException {
            byte[] pBytes = cString(portalName);
            ByteBuffer body = ByteBuffer.allocate(1 + pBytes.length);
            body.put((byte) 'P');
            body.put(pBytes);
            send('D', body);
        }

        public void executeNamed(String portalName) throws IOException {
            byte[] pBytes = cString(portalName);
            ByteBuffer body = ByteBuffer.allocate(pBytes.length + 4);
            body.put(pBytes);
            body.putInt(0);
            send('E', body);
        }

        public RawQueryResult extendedQuery(String sql) throws IOException {
            parseNamed("", sql);
            bindNamed("", "");
            describePortal("");
            executeNamed("");
            sync();
            return readResult();
        }

        public void parseNamed(String stmtName, String sql) throws IOException {
            byte[] sBytes = cString(stmtName);
            byte[] sqlBytes = cString(sql);
            ByteBuffer body = ByteBuffer.allocate(sBytes.length + sqlBytes.length + 8);
            body.put(sBytes);
            body.put(sqlBytes);
            body.putShort((short) 0);
            send('P', body);
        }

        public RawQueryResult readResult() throws IOException {
            RawQueryResult res = new RawQueryResult();
            byte[] type = new byte[1];
            while (true) {
                byte[] body = readMessage(type);
                switch (type[0]) {
                    case 'T' -> readRowDescription(body, res.columns);
                    case 'D' -> res.rows.add(readDataRow(body));
                    case 'E' -> res.error = new String(body, StandardCharsets.UTF_8).replace('\0', '|');
                    case 'Z' -> {
                        return res;
                    }
                    default -> {
                    }
                }
            }
        }

        public RawQueryResult simpleQuery(String sql) throws IOException {
            byte[] sqlBytes = cString(sql);
            ByteBuffer body = ByteBuffer.allocate(sqlBytes.length);
            body.put(sqlBytes);
            send('Q', body);
            return readResult();
        }

        public void sync() throws IOException {
            send('S', ByteBuffer.allocate(0));
        }

        public void terminate() throws IOException {
            send('X', ByteBuffer.allocate(0));
        }

        private static byte[] cString(String s) {
            byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
            byte[] bytes = new byte[utf8.length + 1];
            System.arraycopy(utf8, 0, bytes, 0, utf8.length);
            return bytes;
        }

        private ObjList<String> readDataRow(byte[] body) {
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

        private byte[] readMessage(byte[] type) throws IOException {
            type[0] = in.readByte();
            int len = in.readInt();
            Assert.assertTrue("bogus message length " + len, len >= 4 && len <= MAX_MESSAGE_LEN);
            byte[] body = new byte[len - 4];
            in.readFully(body);
            return body;
        }

        private void readRowDescription(byte[] body, ObjList<String> outColumns) {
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

    private static final class RawQueryResult {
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


