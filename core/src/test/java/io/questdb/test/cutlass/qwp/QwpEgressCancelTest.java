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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.server.egress.QwpEgressMetrics;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * Coverage for the two egress-specific {@code QUERY_ERROR} status codes:
 * {@code STATUS_CANCELLED} and {@code STATUS_LIMIT_EXCEEDED}.
 * <p>
 * The unit tests exercise {@code QwpEgressUpgradeProcessor.mapErrorStatus} for
 * every {@code CairoException} classification that should surface as a QWP
 * status (authorization, cancellation, interruption, OOM, generic).
 * <p>
 * Loopback tests cover cancellation during a partial write, after credit exhaustion, and on a reused connection.
 */
public class QwpEgressCancelTest extends AbstractQwpBootstrapTest {

    // Status codes (copies; avoids dragging the server-side enum into the test path).
    private static final byte STATUS_CANCELLED = 0x0A;
    private static final byte STATUS_INTERNAL_ERROR = 0x06;
    private static final byte STATUS_LIMIT_EXCEEDED = 0x0B;
    private static final byte STATUS_PARSE_ERROR = 0x05;
    private static final byte STATUS_QUERY_TIMEOUT = 0x0E;
    private static final byte STATUS_SECURITY_ERROR = 0x08;

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testCancelAfterPartialEmitDoesNotLeakRowsIntoNextQuery() throws Exception {
        // A 256K send buffer splits each 16,384-row batch into a partial frame
        // and a suffix frame, and a 1 KiB credit parks the stream after every
        // frame. Cancelling at consecutive frames lands both with and without a
        // suffix still buffered. The suffix must not ship as the next query's
        // rows. failover=off keeps a reconnect from hiding the leak.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_SEND_BUFFER_SIZE.getEnvVarName(), "256K")) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")
                        .withInitialCredit(1024)) {
                    client.connect();
                    for (int cancelAt = 1; cancelAt <= 4; cancelAt++) {
                        final int cancelAtBatch = cancelAt;
                        final int[] batchCount = {0};
                        final int[] firstBatchRows = {-1};
                        final byte[] status = {-1};
                        final boolean[] endSeen = {false};
                        client.execute("SELECT x, x + 1, x + 2 FROM long_sequence(2_000_000)", new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                if (firstBatchRows[0] == -1) {
                                    firstBatchRows[0] = batch.getRowCount();
                                }
                                if (++batchCount[0] == cancelAtBatch) {
                                    client.cancel();
                                }
                            }

                            @Override
                            public void onEnd(long totalRows) {
                                endSeen[0] = true;
                            }

                            @Override
                            public void onError(byte s, String message) {
                                status[0] = s;
                            }
                        });
                        Assert.assertTrue("first frame must be a partial emit, rows=" + firstBatchRows[0],
                                firstBatchRows[0] > 0 && firstBatchRows[0] < QwpEgressUpgradeProcessor.MAX_ROWS_PER_BATCH);
                        Assert.assertFalse("cancelAt=" + cancelAt, endSeen[0]);
                        Assert.assertEquals("cancelAt=" + cancelAt, STATUS_CANCELLED, status[0]);

                        final StringBuilder sink = new StringBuilder();
                        client.execute("SELECT x, x + 1, x + 2 FROM long_sequence(3)", new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                                    sink.append(batch.getLongValue(0, r)).append(',')
                                            .append(batch.getLongValue(1, r)).append(',')
                                            .append(batch.getLongValue(2, r)).append('\n');
                                }
                            }

                            @Override
                            public void onEnd(long totalRows) {
                            }

                            @Override
                            public void onError(byte s, String message) {
                                Assert.fail("follow-up query failed: " + message);
                            }
                        });
                        Assert.assertEquals("cancelAt=" + cancelAt, """
                                1,2,3
                                2,3,4
                                3,4,5
                                """, sink.toString());
                    }
                }
            }
        });
    }

    @Test
    public void testCancelAfterResultEndIsIgnored() throws Exception {
        // Cancel fired after the query has already completed must not corrupt
        // the connection: a follow-up query on the same client must run cleanly.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE q1(id LONG, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO q1 VALUES (1, 1::TIMESTAMP), (2, 2::TIMESTAMP), (3, 3::TIMESTAMP)");
                serverMain.awaitTable("q1");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();

                    int[] q1Rows = {0};
                    client.execute("SELECT * FROM q1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            q1Rows[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("q1 error: " + message);
                        }
                    });
                    Assert.assertEquals(3, q1Rows[0]);
                    // currentRequestId has been cleared by execute()'s finally block,
                    // so cancel() is a no-op: no frame gets sent.
                    client.cancel();

                    // Follow-up query works as expected.
                    int[] q2Rows = {0};
                    client.execute("SELECT * FROM q1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            q2Rows[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("q2 error: " + message);
                        }
                    });
                    Assert.assertEquals(3, q2Rows[0]);
                }
            }
        });
    }

    @Test
    public void testCancelFromIdleConnectionDoesNotDisruptNextQuery() throws Exception {
        // Race cancel against a small query and verify that the connection remains reusable.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE small(id LONG, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO small SELECT x, x::TIMESTAMP FROM long_sequence(1000)");
                serverMain.awaitTable("small");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();

                    // Fire a cancel from a side thread at a jittered moment.
                    Thread canceler = new Thread(() -> {
                        try {
                            Thread.sleep(1);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                        client.cancel();
                    }, "cancel-racer");
                    canceler.setDaemon(true);
                    canceler.start();

                    int[] rows1 = {0};
                    boolean[] errored = {false};
                    client.execute("SELECT * FROM small", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows1[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            // Tolerated: cancel may have landed.
                            errored[0] = true;
                        }
                    });
                    canceler.join(2_000);
                    // Either the cancel raced in and surfaced as onError, or the
                    // full result streamed before the cancel was observed. Any
                    // partial non-zero row count with no error would indicate a
                    // truncated stream, which must not happen silently.
                    Assert.assertTrue(
                            "rows=" + rows1[0] + ", errored=" + errored[0],
                            errored[0] || rows1[0] == 1000
                    );

                    // Follow-up query must succeed cleanly, proving the cancel
                    // didn't corrupt the connection or streaming state.
                    int[] rows2 = {0};
                    client.execute("SELECT * FROM small", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows2[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("follow-up query failed: " + message);
                        }
                    });
                    Assert.assertEquals(1000, rows2[0]);
                }
            }
        });
    }

    @Test
    public void testCancelSymbolQueryAfterFullFrameKeepsDictInSync() throws Exception {
        // The client keeps the SYMBOL dictionary across queries and checks that
        // each delta section starts at its own dictionary size. A cancel after
        // an unsplit frame must drop only unsent rows, never dictionary entries
        // that frame already delivered. failover=off keeps a reconnect from
        // resetting both dictionaries and hiding a desync.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                serverMain.execute("CREATE TABLE syms AS (SELECT ('sym_' || x)::SYMBOL s, x FROM long_sequence(100_000))");
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")
                        .withInitialCredit(1)) {
                    client.connect();
                    final int[] firstBatchRows = {-1};
                    final byte[] status = {-1};
                    client.execute("SELECT s, x FROM syms", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            if (firstBatchRows[0] == -1) {
                                firstBatchRows[0] = batch.getRowCount();
                                client.cancel();
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte s, String message) {
                            status[0] = s;
                        }
                    });
                    Assert.assertEquals("first frame must be unsplit",
                            QwpEgressUpgradeProcessor.MAX_ROWS_PER_BATCH, firstBatchRows[0]);
                    Assert.assertEquals(STATUS_CANCELLED, status[0]);

                    final StringBuilder sink = new StringBuilder();
                    client.execute("SELECT s, x FROM syms WHERE x <= 3", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                                sink.append(batch.getSymbol(0, r)).append(',')
                                        .append(batch.getLongValue(1, r)).append('\n');
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte s, String message) {
                            Assert.fail("follow-up query failed: " + message);
                        }
                    });
                    Assert.assertEquals("""
                            sym_1,1
                            sym_2,2
                            sym_3,3
                            """, sink.toString());
                }
            }
        });
    }

    @Test
    public void testCancelWhileOutputOrCreditIsBlocked() throws Exception {
        assertCancelWhileBlocked(true);
    }

    @Test
    public void testCancelWhileOutputOrCreditIsBlockedWithoutFiber() throws Exception {
        assertCancelWhileBlocked(false);
    }

    @Test
    public void testCloseOrMalformedFrameEndsAStreamBlockedOnOutput() throws Exception {
        // A client that stops reading and sends CLOSE, or a frame the server cannot parse, reads no more results:
        // the stream ends while the committed frame still waits for the socket, not after it flushes.
        sendChunk = 1024;
        recvChunk = 512;
        TestUtils.assertMemoryLeak(() -> {
            for (String engine : new String[]{"batch", "legacy"}) {
                try (TestServerMain server = startFragmented(
                        PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), engine,
                        PropertyKey.METRICS_ENABLED.getEnvVarName(), "true",
                        PropertyKey.HTTP_NET_CONNECTION_SNDBUF.getEnvVarName(), "8192"
                )) {
                    final QwpEgressMetrics metrics = server.getEngine().getMetrics().qwpEgressMetrics();
                    final byte[] close = QwpWireTestFixtures.maskedFrame(WebSocketOpcode.CLOSE, new byte[]{0x03, (byte) 0xE8});
                    final byte[] unmasked = {(byte) (0x80 | WebSocketOpcode.BINARY), 1, 0};
                    for (byte[] control : new byte[][]{close, unmasked}) {
                        try (Socket socket = new Socket()) {
                            socket.setReceiveBufferSize(8192);
                            socket.setSoTimeout(10_000);
                            socket.connect(new InetSocketAddress("127.0.0.1", HTTP_PORT));
                            QwpWireTestFixtures.performReadHandshake(socket);
                            final InputStream in = socket.getInputStream();
                            final OutputStream out = socket.getOutputStream();
                            Assert.assertEquals(QwpEgressMsgKind.SERVER_INFO, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                            final long batchesBefore = metrics.batchesSentCount();
                            final long cancelledBefore = metrics.queriesCancelledCount();
                            out.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                                    QwpWireTestFixtures.buildQueryRequest(1, "select x, x*x from long_sequence(131072)")));
                            Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                            // the second frame cannot fit in the bounded TCP buffers
                            TestUtils.assertEventually(() -> Assert.assertEquals(batchesBefore + 2, metrics.batchesSentCount()));
                            out.write(control);
                            TestUtils.assertEventually(() -> Assert.assertEquals(cancelledBefore + 1, metrics.queriesCancelledCount()));
                            Assert.assertEquals(batchesBefore + 2, metrics.batchesSentCount());
                            Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                            final byte[] rest = in.readAllBytes();
                            if (control == close) {
                                Assert.assertTrue(rest.length >= 2);
                                Assert.assertEquals((byte) (0x80 | WebSocketOpcode.CLOSE), rest[0]);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCreditsDoNotFillTheReceiveBufferOfABlockedSend() throws Exception {
        // The client returns a CREDIT for each batch it reads. Many small batches it reads while the server's send of a
        // large one is blocked return more CREDITs than the small receive buffer holds; the server applies them at
        // once rather than in their order, so the buffer never fills with them.
        sendChunk = 64;
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startFragmented(
                    PropertyKey.METRICS_ENABLED.getEnvVarName(), "true",
                    PropertyKey.HTTP_RECV_BUFFER_SIZE.getEnvVarName(), "1024"
            )) {
                server.execute("CREATE TABLE growing AS (SELECT x id, CASE WHEN x <= 2_000 THEN 'a' ELSE rpad('b', 20_000, 'b') END s "
                        + "FROM long_sequence(2_050))");
                final QwpEgressMetrics metrics = server.getEngine().getMetrics().qwpEgressMetrics();
                final long cancelledBefore = metrics.queriesCancelledCount();
                try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";max_batch_rows=1;")
                        .withInitialCredit(64L * 1024 * 1024)) {
                    client.connect();
                    final long[] totals = {0, 0};
                    client.execute("SELECT id, s FROM growing", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                totals[0]++;
                                totals[1] += batch.getStrA(1, row).size();
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("query error: " + message);
                        }
                    });
                    Assert.assertEquals(2_050, totals[0]);
                    Assert.assertEquals(2_000 + 50 * 20_000, totals[1]);
                }
                Assert.assertEquals(cancelledBefore, metrics.queriesCancelledCount());
            }
        });
    }

    @Test
    public void testPipelinedRequestsFillingTheReceiveBufferEndABlockedStream() throws Exception {
        // A peer that sends frames that wait for replies while it reads nothing fills the receive buffer, which then
        // has no room for its CANCEL: the server ends the stream at once and closes the connection after the committed
        // frame. A correct client cannot do this, since it pipelines no requests, so a raw socket stands in for one.
        sendChunk = 1024;
        recvChunk = 512;
        TestUtils.assertMemoryLeak(() -> {
            final ByteArrayOutputStream pings = new ByteArrayOutputStream();
            for (int i = 0; i < 600; i++) {
                pings.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, new byte[]{42}));
            }
            for (String engine : new String[]{"batch", "legacy"}) {
                try (
                        TestServerMain server = startFragmented(
                                PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), engine,
                                PropertyKey.METRICS_ENABLED.getEnvVarName(), "true",
                                PropertyKey.HTTP_NET_CONNECTION_SNDBUF.getEnvVarName(), "8192",
                                PropertyKey.HTTP_RECV_BUFFER_SIZE.getEnvVarName(), "2048"
                        );
                        Socket socket = new Socket()
                ) {
                    final QwpEgressMetrics metrics = server.getEngine().getMetrics().qwpEgressMetrics();
                    socket.setReceiveBufferSize(8192);
                    socket.setSoTimeout(10_000);
                    socket.connect(new InetSocketAddress("127.0.0.1", HTTP_PORT));
                    QwpWireTestFixtures.performReadHandshake(socket);
                    final InputStream in = socket.getInputStream();
                    final OutputStream out = socket.getOutputStream();
                    Assert.assertEquals(QwpEgressMsgKind.SERVER_INFO, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                    final long batchesBefore = metrics.batchesSentCount();
                    final long cancelledBefore = metrics.queriesCancelledCount();
                    out.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                            QwpWireTestFixtures.buildQueryRequest(1, "select x, x*x from long_sequence(131072)", 0)));
                    Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                    // the second frame cannot fit in the bounded TCP buffers
                    TestUtils.assertEventually(() -> Assert.assertEquals(batchesBefore + 2, metrics.batchesSentCount()));
                    // the PINGs wait for their PONGs, which the server sends after the committed frame
                    out.write(pings.toByteArray());
                    TestUtils.assertEventually(() -> Assert.assertEquals(cancelledBefore + 1, metrics.queriesCancelledCount()));
                    Assert.assertEquals(batchesBefore + 2, metrics.batchesSentCount());
                    Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                    // the connection closes with no reply to the PINGs
                    Assert.assertEquals(0, in.readAllBytes().length);
                }
            }
        });
    }

    @Test
    public void testCancelWithNoInFlightQueryIsNoOp() throws Exception {
        // cancel() must tolerate being called when no query is active. The
        // client's currentRequestId is -1 in that window, so cancel() short-circuits
        // before sending anything.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE mini(x INT, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO mini VALUES (1, 1::TIMESTAMP)");
                serverMain.awaitTable("mini");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    // No query in flight.
                    client.cancel(); // must not throw

                    int[] rows = {0};
                    client.execute("SELECT * FROM mini", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("query error: " + message);
                        }
                    });
                    Assert.assertEquals(1, rows[0]);
                }
            }
        });
    }

    @Test
    public void testMapErrorStatusAuthorization() {
        CairoException ce = CairoException.authorization().put("denied");
        Assert.assertEquals(STATUS_SECURITY_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(ce));
    }

    @Test
    public void testMapErrorStatusCancellation() {
        // Cancellation takes precedence over interruption (the cancellation
        // helpers set both flags; we must not misclassify as LIMIT_EXCEEDED).
        CairoException ce = CairoException.queryCancelled();
        Assert.assertTrue(ce.isCancellation());
        Assert.assertTrue(ce.isInterruption());
        Assert.assertEquals(STATUS_CANCELLED, QwpEgressUpgradeProcessor.mapErrorStatus(ce));
    }

    @Test
    public void testMapErrorStatusGenericCairo() {
        CairoException ce = CairoException.nonCritical().put("something broke");
        Assert.assertEquals(STATUS_INTERNAL_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(ce));
    }

    @Test
    public void testMapErrorStatusInterruptionWithoutCancellation() {
        // A bare interruption (e.g. timeout) surfaces as LIMIT_EXCEEDED.
        CairoException ce = CairoException.queryTimedOut();
        Assert.assertTrue(ce.isInterruption());
        Assert.assertFalse(ce.isCancellation());
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(ce));
    }

    @Test
    public void testMapErrorStatusOutOfMemory() {
        CairoException ce = CairoException.nonCritical().put("oom").setOutOfMemory(true);
        Assert.assertTrue(ce.isOutOfMemory());
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(ce));
    }

    @Test
    public void testMapErrorStatusPlainException() {
        Assert.assertEquals(STATUS_INTERNAL_ERROR,
                QwpEgressUpgradeProcessor.mapErrorStatus(new RuntimeException("boom")));
    }

    @Test
    public void testMapErrorStatusQueryTimeoutLeavesOtherFailuresAlone() {
        // The opt-in changes how a timeout maps, nothing else: every other failure
        // of a query that carried a timeout maps exactly as for any other query.
        Assert.assertEquals(STATUS_CANCELLED,
                QwpEgressUpgradeProcessor.mapErrorStatus(CairoException.queryCancelled(), true));
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED,
                QwpEgressUpgradeProcessor.mapErrorStatus(CairoException.queryDisconnected(-1), true));
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(
                CairoException.nonCritical()
                        .put("wait_wal_table aborted, connection closing [tableName=t]")
                        .setInterruptionReason(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION),
                true
        ));
        Assert.assertEquals(STATUS_INTERNAL_ERROR,
                QwpEgressUpgradeProcessor.mapErrorStatus(CairoException.tableSuspended("t"), true));
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(
                CairoException.nonCritical().put("oom").setOutOfMemory(true), true));
        Assert.assertEquals(STATUS_SECURITY_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(
                CairoException.authorization().put("denied"), true));
        Assert.assertEquals(STATUS_INTERNAL_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(
                CairoException.nonCritical().put("something broke"), true));
        Assert.assertEquals(STATUS_PARSE_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(
                io.questdb.griffin.SqlException.$(0, "bad sql"), true));
        Assert.assertEquals(STATUS_INTERNAL_ERROR,
                QwpEgressUpgradeProcessor.mapErrorStatus(new RuntimeException("boom"), true));
    }

    @Test
    public void testMapErrorStatusQueryTimeoutWhenRequested() {
        // A query that carried its own timeout learns that it ran out of time with
        // STATUS_QUERY_TIMEOUT; without the opt-in the same failure stays
        // STATUS_LIMIT_EXCEEDED, the status older clients know.
        CairoException ce = CairoException.queryTimedOut(-1, 1_500, 1_000);
        Assert.assertEquals(STATUS_QUERY_TIMEOUT, QwpEgressUpgradeProcessor.mapErrorStatus(ce, true));
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(ce, false));
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(ce));
    }

    @Test
    public void testMapErrorStatusQwpParseException() {
        // Client-initiated protocol parse errors (bad bind type, truncated frame)
        // must surface as STATUS_PARSE_ERROR, not STATUS_INTERNAL_ERROR.
        QwpParseException e = QwpParseException.instance(
                QwpParseException.ErrorCode.INSUFFICIENT_DATA).put("truncated frame");
        Assert.assertEquals(STATUS_PARSE_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(e));
    }

    @Test
    public void testMapErrorStatusSqlException() {
        io.questdb.griffin.SqlException sx = io.questdb.griffin.SqlException.$(0, "bad sql");
        Assert.assertEquals(STATUS_PARSE_ERROR, QwpEgressUpgradeProcessor.mapErrorStatus(sx));
    }

    @Test
    public void testMapErrorStatusSqlTimeoutException() {
        // A statement that timed out waiting for the table writer. SqlTimeoutException
        // extends SqlException, but a time limit is not a parse error. The server's
        // writer limits raise it, so it stays a server limit even under a client timeout.
        io.questdb.griffin.SqlTimeoutException e = io.questdb.griffin.SqlTimeoutException.timeout(
                "Timeout expired on waiting for the async command execution result");
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(e));
        Assert.assertEquals(STATUS_LIMIT_EXCEEDED, QwpEgressUpgradeProcessor.mapErrorStatus(e, true));
    }

    @Test
    public void testMidStreamCancelUnderCreditFlowSurfacesStatusCancelled() throws Exception {
        // Cancel while the client is processing a batch from a credit-limited stream.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE big AS (SELECT x AS id, x::TIMESTAMP AS ts "
                        + "FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("big");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";")
                        .withInitialCredit(1024)) {
                    client.connect();

                    final int[] batchCount = {0};
                    final int[] rows = {0};
                    final byte[] observedStatus = {-1};
                    final String[] observedMessage = {null};
                    final boolean[] endSeen = {false};
                    client.execute("SELECT * FROM big", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows[0] += batch.getRowCount();
                            batchCount[0]++;
                            if (batchCount[0] == 1) {
                                // Issue cancel after receiving the first batch. The auto-release
                                // on return from this callback flushes a CREDIT; the I/O thread's
                                // next loop iteration then drains pendingCancel and sends CANCEL.
                                // The server may still deliver one or two more batches before it
                                // sees the flag on its next streamResults re-entry, but the stream
                                // must end in STATUS_CANCELLED rather than RESULT_END.
                                client.cancel();
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                            endSeen[0] = true;
                        }

                        @Override
                        public void onError(byte status, String message) {
                            observedStatus[0] = status;
                            observedMessage[0] = message;
                        }
                    });

                    Assert.assertFalse("stream completed instead of cancelling", endSeen[0]);
                    Assert.assertEquals(
                            "expected STATUS_CANCELLED, got status=" + observedStatus[0]
                                    + ", message=" + observedMessage[0],
                            STATUS_CANCELLED, observedStatus[0]);
                    Assert.assertTrue("rows streamed before cancel=" + rows[0],
                            rows[0] > 0 && rows[0] < 500_000);
                }
            }
        });
    }


    private void assertCancelWhileBlocked(boolean fiberEnabled) throws Exception {
        sendChunk = 1024;
        recvChunk = 512;
        TestUtils.assertMemoryLeak(() -> {
            for (String engine : new String[]{"batch", "legacy"}) {
                try (TestServerMain server = startFragmented(
                        PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), engine,
                        PropertyKey.METRICS_ENABLED.getEnvVarName(), "true",
                        PropertyKey.SHARED_NETWORK_WORKER_FIBER_ENABLED.getEnvVarName(), Boolean.toString(fiberEnabled),
                        PropertyKey.HTTP_WORKER_FIBER_ENABLED.getEnvVarName(), Boolean.toString(fiberEnabled),
                        PropertyKey.HTTP_NET_CONNECTION_SNDBUF.getEnvVarName(), "8192"
                )) {
                    QwpEgressMetrics metrics = server.getEngine().getMetrics().qwpEgressMetrics();
                    for (int credit : new int[]{0, 1}) {
                        try (Socket socket = new Socket()) {
                            socket.setReceiveBufferSize(8192);
                            socket.setSoTimeout(10_000);
                            socket.connect(new InetSocketAddress("127.0.0.1", HTTP_PORT));
                            QwpWireTestFixtures.performReadHandshake(socket);
                            InputStream in = socket.getInputStream();
                            OutputStream out = socket.getOutputStream();
                            Assert.assertEquals(QwpEgressMsgKind.SERVER_INFO, QwpWireTestFixtures.readServerFrame(in)[QwpConstants.HEADER_SIZE]);
                            long batchesBefore = metrics.batchesSentCount();
                            long cancelledBefore = metrics.queriesCancelledCount();
                            long suspendedBefore = metrics.creditSuspensionsCount();
                            out.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                                    QwpWireTestFixtures.buildQueryRequest(1, "select x, x*x from long_sequence(131072)", credit)));
                            byte[] frame = QwpWireTestFixtures.readServerFrame(in);
                            Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, frame[QwpConstants.HEADER_SIZE]);
                            if (credit == 0) {
                                // The second 256 KiB frame cannot fit in the bounded TCP buffers.
                                TestUtils.assertEventually(() -> Assert.assertEquals(batchesBefore + 2, metrics.batchesSentCount()));
                            } else {
                                TestUtils.assertEventually(() -> Assert.assertEquals(suspendedBefore + 1, metrics.creditSuspensionsCount()));
                            }
                            byte[] cancel = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN)
                                    .put(QwpEgressMsgKind.CANCEL).putLong(1).array();
                            ByteArrayOutputStream controls = new ByteArrayOutputStream();
                            if (credit == 0) {
                                controls.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, new byte[]{42}));
                                controls.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                                        QwpWireTestFixtures.buildQueryRequest(9, "select 9")));
                            }
                            controls.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, cancel));
                            out.write(controls.toByteArray());
                            // The server must release the cursor while the client is still withholding reads and CREDIT.
                            TestUtils.assertEventually(() -> Assert.assertEquals(cancelledBefore + 1, metrics.queriesCancelledCount()));
                            if (credit == 0) {
                                frame = QwpWireTestFixtures.readServerFrame(in);
                                Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, frame[QwpConstants.HEADER_SIZE]);
                                Assert.assertArrayEquals(new byte[]{(byte) (0x80 | WebSocketOpcode.PONG), 1, 42}, in.readNBytes(3));
                                frame = QwpWireTestFixtures.readServerFrame(in);
                                Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, frame[QwpConstants.HEADER_SIZE]);
                                Assert.assertEquals(9, ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN).getLong(QwpConstants.HEADER_SIZE + 1));
                                Assert.assertEquals(STATUS_PARSE_ERROR, frame[QwpConstants.HEADER_SIZE + 9]);
                            }
                            frame = QwpWireTestFixtures.readServerFrame(in);
                            Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, frame[QwpConstants.HEADER_SIZE]);
                            Assert.assertEquals(1, ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN).getLong(QwpConstants.HEADER_SIZE + 1));
                            Assert.assertEquals(STATUS_CANCELLED, frame[QwpConstants.HEADER_SIZE + 9]);

                            out.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                                    QwpWireTestFixtures.buildQueryRequest(2, "explain select * from long_sequence(3)")));
                            frame = QwpWireTestFixtures.readServerFrame(in);
                            Assert.assertEquals(QwpEgressMsgKind.RESULT_BATCH, frame[QwpConstants.HEADER_SIZE]);
                            final String plan = new String(frame, StandardCharsets.ISO_8859_1);
                            Assert.assertEquals(plan, engine.equals("batch"), plan.contains("| Operation"));
                            TestUtils.assertContains(plan, "long_sequence");
                            frame = QwpWireTestFixtures.readServerFrame(in);
                            Assert.assertEquals(QwpEgressMsgKind.RESULT_END, frame[QwpConstants.HEADER_SIZE]);
                            Assert.assertEquals(2, ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN).getLong(QwpConstants.HEADER_SIZE + 1));
                        }
                    }
                }
            }
        });
    }
}
