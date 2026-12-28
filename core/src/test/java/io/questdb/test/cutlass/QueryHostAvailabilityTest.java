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

package io.questdb.test.cutlass;

import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.mp.continuation.Fiber;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.qwp.QwpWireTestFixtures;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;

public class QueryHostAvailabilityTest extends AbstractBootstrapTest {
    private static final String INSERT = "insert into host_loss values (42)";
    private static final String MESSAGE = "query host unavailable";

    @Test
    public void testMissingConfiguredHostRejectsRequestsBeforeEffects() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // QWP queries run on the configured engine; HTTP and PG name theirs per request.
            for (String qwpEngine : new String[]{"legacy", "batch"}) {
                try (TestServerMain server = startServer(2, qwpEngine); HttpClient http = HttpClient.newHttpClient();
                     Connection simple = connectPg(server, "simple", "legacy"); Connection extended = connectPg(server, "extended", "batch");
                     QwpQueryClient qwp = QwpQueryClient.newPlainText("127.0.0.1", server.getHttpServerPort())) {
                    qwp.connect();
                    server.getEngine().execute("create table if not exists host_loss (n long)");
                    final var bus = server.getEngine().getMessageBus();
                    final var host = bus.getQueryParallelFiberDispatcher();
                    Assert.assertNotNull(host);
                    Assert.assertTrue(bus.isQueryHostRequired());
                    assertPgReturns(simple);
                    assertPgReturns(extended);
                    bus.setQueryParallelFiberDispatcher(null);
                    try {
                        for (String mode : new String[]{"legacy", "batch"}) {
                            for (String path : new String[]{"/exec", "/exp"}) {
                                var response = http(http, server, path, path.equals("/exec") ? INSERT : "select 42", mode);
                                Assert.assertEquals(response.body(), 503, response.statusCode());
                                TestUtils.assertContains(response.body(), MESSAGE);
                            }
                        }
                        for (Connection conn : new Connection[]{simple, extended}) {
                            try (var s = conn.createStatement()) {
                                SQLException ex = Assert.assertThrows(SQLException.class, () -> s.executeUpdate(INSERT));
                                TestUtils.assertContains(ex.getMessage(), MESSAGE);
                            }
                        }
                        TestUtils.assertContains(qwpOutcome(qwp, INSERT), MESSAGE);
                        server.assertSql("select count() from host_loss", "count\n0\n");
                    } finally {
                        bus.setQueryParallelFiberDispatcher(host);
                    }
                    assertPgReturns(simple);
                    assertPgReturns(extended);
                    extended.setAutoCommit(false);
                    try (var portal = extended.createStatement()) {
                        portal.setFetchSize(1);
                        try (var rows = portal.executeQuery("select x from long_sequence(3)")) {
                            Assert.assertTrue(rows.next());
                            Assert.assertEquals(1, rows.getLong(1));
                            bus.setQueryParallelFiberDispatcher(null);
                            try {
                                SQLException ex = Assert.assertThrows(SQLException.class, rows::next);
                                TestUtils.assertContains(ex.getMessage(), MESSAGE);
                            } finally {
                                bus.setQueryParallelFiberDispatcher(host);
                            }
                        }
                    }
                    extended.rollback();
                    extended.setAutoCommit(true);
                    assertPgReturns(extended);
                    Assert.assertEquals(200, http(http, server, "/exec", "select 42", "batch").statusCode());
                    Assert.assertEquals("42\n", qwpOutcome(qwp, "select 42"));
                }
            }
        });
    }

    @Test
    public void testQwpHostLossDuringAdmissionAndCreditPause() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String engine : new String[]{"legacy", "batch"}) {
                try (TestServerMain server = startServer(1, engine); Socket socket = new Socket("127.0.0.1", server.getHttpServerPort())) {
                    socket.setSoTimeout(5000);
                    QwpWireTestFixtures.performReadHandshake(socket);
                    until(socket, QwpEgressMsgKind.SERVER_INFO);
                    final var bus = server.getEngine().getMessageBus();
                    final var host = bus.getQueryParallelFiberDispatcher();
                    final var runtime = host.getRuntime();
                    Assert.assertEquals(1, runtime.getMaxLiveFiberCount());
                    final Fiber[] held = new Fiber[1];
                    TestUtils.assertEventually(() -> Assert.assertNotNull(held[0] = runtime.tryReserveFiber()), 5);
                    try {
                        qwp(socket, 10, "select 42");
                        socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, new byte[]{42}));
                        Assert.assertArrayEquals(new byte[]{(byte) (0x80 | WebSocketOpcode.PONG), 1, 42}, socket.getInputStream().readNBytes(3));
                        bus.setQueryParallelFiberDispatcher(null);
                        runtime.releaseReservedFiber(held[0], held[0].getReservationEpoch());
                        held[0] = null;
                        assertQwpError(socket, 10);
                    } finally {
                        if (held[0] != null) {
                            runtime.releaseReservedFiber(held[0], held[0].getReservationEpoch());
                        }
                        bus.setQueryParallelFiberDispatcher(host);
                    }
                    var metrics = server.getEngine().getMetrics().qwpEgressMetrics();
                    long before = metrics.creditSuspensionsCount();
                    socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                            QwpWireTestFixtures.buildQueryRequest(11, "select x from long_sequence(50000)", 1)));
                    Assert.assertEquals(11, requestId(until(socket, QwpEgressMsgKind.RESULT_BATCH)));
                    TestUtils.assertEventually(() -> Assert.assertEquals(before + 1, metrics.creditSuspensionsCount()));
                    bus.setQueryParallelFiberDispatcher(null);
                    try {
                        socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCreditFrame(11, 256 * 1024)));
                        assertQwpError(socket, 11);
                    } finally {
                        bus.setQueryParallelFiberDispatcher(host);
                    }
                    qwp(socket, 12, "select 42");
                    Assert.assertEquals(12, requestId(until(socket, QwpEgressMsgKind.RESULT_END)));
                }
            }
        });
    }

    @Test
    public void testRegisteredQuiescingHostRejectsNewQueries() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startServer(1, "legacy"); HttpClient client = HttpClient.newHttpClient()) {
                final var engine = server.getEngine();
                engine.execute("create table host_loss (n long)");
                final var host = engine.getMessageBus().getQueryParallelFiberDispatcher();
                Assert.assertNotNull(host);
                host.getRuntime().beginQuiesce();
                for (String mode : new String[]{"legacy", "batch"}) {
                    var response = http(client, server, "/exec", INSERT, mode);
                    Assert.assertEquals(response.body(), 503, response.statusCode());
                    TestUtils.assertContains(response.body(), MESSAGE);
                }
                server.assertSql("select count() from host_loss", "count\n0\n");
            }
        });
    }

    @Test
    public void testSharedHostAcceptsEitherEngineWithoutDispatcher() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startServer(0, "legacy"); HttpClient http = HttpClient.newHttpClient()) {
                var bus = server.getEngine().getMessageBus();
                Assert.assertNull(bus.getQueryParallelFiberDispatcher());
                Assert.assertFalse(bus.isQueryHostRequired());
                for (String mode : new String[]{"legacy", "batch"}) {
                    var response = http(http, server, "/exec", "select 42", mode);
                    Assert.assertEquals(response.body(), 200, response.statusCode());
                    TestUtils.assertContains(response.body(), "[[42]]");
                }
            }
        });
    }

    private static void assertPgReturns(Connection conn) throws SQLException {
        try (var s = conn.createStatement(); var r = s.executeQuery("select 42")) {
            Assert.assertTrue(r.next());
            Assert.assertEquals(42, r.getInt(1));
            Assert.assertFalse(r.next());
        }
    }

    private static void assertQwpError(Socket socket, long id) throws Exception {
        byte[] error = until(socket, QwpEgressMsgKind.QUERY_ERROR);
        Assert.assertEquals(id, requestId(error));
        TestUtils.assertContains(new String(error, StandardCharsets.UTF_8), MESSAGE);
    }

    /** The rows of a single-column INT result, one per line, or the error the client reports. */
    private static String qwpOutcome(QwpQueryClient client, String sql) {
        final StringBuilder outcome = new StringBuilder();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                    outcome.append(batch.getIntValue(0, row)).append('\n');
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                outcome.append(message);
            }
        });
        return outcome.toString();
    }

    private static Connection connectPg(TestServerMain server, String mode, String engine) throws SQLException {
        var config = new Properties();
        config.setProperty("user", "admin");
        config.setProperty("password", "quest");
        config.setProperty("preferQueryMode", mode);
        config.setProperty("options", "-cquery_engine=" + engine);
        config.setProperty("socketTimeout", "5");
        return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + server.getPgWireServerPort() + "/qdb", config);
    }

    private static HttpResponse<String> http(HttpClient client, TestServerMain server, String path, String sql, String engine) throws Exception {
        String url = "http://127.0.0.1:" + server.getHttpServerPort() + path + "?query=" + URLEncoder.encode(sql, StandardCharsets.UTF_8)
                + "&query_engine=" + engine;
        return client.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void qwp(Socket socket, int id, String sql) throws Exception {
        socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                QwpWireTestFixtures.buildQueryRequest(id, sql)));
        socket.getOutputStream().flush();
    }

    private static long requestId(byte[] frame) {
        return ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN).getLong(QwpConstants.HEADER_SIZE + 1);
    }

    private static TestServerMain startServer(int queryWorkers, String engine) {
        return startWithEnvVariables("QDB_CAIRO_SQL_QUERY_ENGINE", engine, "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0", "QDB_HTTP_MIN_ENABLED", "false",
                "QDB_PG_NET_BIND_TO", "127.0.0.1:0", "QDB_LINE_TCP_ENABLED", "false", "QDB_HTTP_WORKER_COUNT", "1",
                "QDB_PG_WORKER_COUNT", "1", "QDB_SHARED_QUERY_WORKER_COUNT", Integer.toString(queryWorkers),
                "QDB_SHARED_QUERY_WORKER_FIBER_MAX_LIVE", "1", "QDB_METRICS_ENABLED", "true");
    }

    private static byte[] until(Socket socket, byte kind) throws Exception {
        for (int i = 0; i < 8; i++) {
            byte[] frame = QwpWireTestFixtures.readServerFrame(socket.getInputStream());
            if (frame[QwpConstants.HEADER_SIZE] == kind) {
                return frame;
            }
            Assert.assertNotEquals(new String(frame, StandardCharsets.UTF_8), QwpEgressMsgKind.QUERY_ERROR, frame[QwpConstants.HEADER_SIZE]);
        }
        throw new AssertionError("missing QWP frame " + kind);
    }
}
