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

import io.questdb.Bootstrap;
import io.questdb.FactoryProviderFactory;
import io.questdb.FactoryProviderImpl;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.log.LogFactory;
import io.questdb.network.PlainSocket;
import io.questdb.network.SocketFactory;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Coverage for the two egress-specific {@code QUERY_ERROR} status codes:
 * {@code STATUS_CANCELLED} and {@code STATUS_LIMIT_EXCEEDED}.
 * <p>
 * The unit tests exercise {@code QwpEgressUpgradeProcessor.mapErrorStatus} for
 * every {@code CairoException} classification that should surface as a QWP
 * status (authorization, cancellation, interruption, OOM, generic).
 * <p>
 * The e2e tests exercise the CANCEL frame plumbing:
 * <ul>
 *   <li>Cancel after completion is a no-op on the next query.</li>
 *   <li>Cancel from a side thread at a random moment of a small query does
 *       not corrupt the connection, whether it lands before, during or after
 *       the query -- this test asserts connection health post-race, not the
 *       status code.</li>
 *   <li>Cancel with no query in flight is silently dropped.</li>
 *   <li>Mid-stream cancel under credit-based flow control surfaces as
 *       {@code onError(STATUS_CANCELLED, ...)}. Under credit flow the server
 *       parks cooperatively between batches (fd re-registered for READ), so
 *       CANCEL is dispatched before the next {@code streamResults} re-entry.</li>
 *   <li>A query that holds the connection -- computing its first batch,
 *       reading rows, or streaming on the send path without credit -- hears a
 *       CANCEL through its circuit breaker and ends with
 *       {@code STATUS_CANCELLED}, and the frames the breaker read meanwhile are
 *       processed afterwards, in order.</li>
 *   <li>So does an aggregation over a table while that thread waits for its
 *       query workers.</li>
 *   <li>Query workers that wait in {@code wait_wal_table()} consult the same
 *       breaker, but leave the connection to the thread that serves it.</li>
 *   <li>A statement that answers with a row once it has taken effect, such as
 *       {@code COPY}, does so whatever the client sends meanwhile, and past its
 *       timeout.</li>
 *   <li>The log reports a query that was cancelled, or ran out of time, at INFO,
 *       whichever path served it.</li>
 * </ul>
 */
public class QwpEgressCancelTest extends AbstractQwpBootstrapTest {

    private static final Pattern COPY_ID = Pattern.compile("[0-9a-f]{16}");
    // 13 batches: with every send parked, the stream runs on the send path through
    // enough breaker checks to read what the client sends, and its last batch and
    // RESULT_END go out in one send
    private static final String FINITE_STREAM = "SELECT x FROM long_sequence(200_000)";
    private static final byte[] PING_PAYLOAD = {1, 2, 3};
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
        // Calls cancel() from a background thread with random timing while a
        // small query runs. The CANCEL may land before, during or after the
        // query; verify that it doesn't break subsequent queries on the same
        // connection.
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
    public void testCancelOfAnotherRequestLeavesRunningQueryAlone() throws Exception {
        // The breaker hears every CANCEL sent while the query holds the
        // connection, but cancels the query only for its own request_id.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented();
                    WireClient wire = new WireClient()
            ) {
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, "SELECT * FROM sleep(3.0) /* cancel_other */"));
                TestUtils.assertEventually(() -> Assert.assertTrue(isRunning(serverMain, "cancel_other")));
                wire.sendBinary(QwpWireTestFixtures.buildCancelFrame(2));

                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(1));
                Assert.assertFalse(isRunning(serverMain, "cancel_other"));
                // The frame loop drops the CANCEL of the ended query, and serves the next one.
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(3, "SELECT 42"));
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(3));
            }
        });
    }

    @Test
    public void testCancelOfStatementThatTookEffectReturnsItsRow() throws Exception {
        // COPY queues an export or an import, or stops one, while its cursor opens,
        // and answers with a row that names it. A CANCEL that arrives with the
        // request comes too late: the client must get the row, rather than hear that
        // the statement was cancelled while its work goes on.
        recvChunk = 500;
        createDummyConfiguration(PropertyKey.CAIRO_SQL_COPY_ROOT + "=export");
        final Path copyRoot = Files.createDirectories(Path.of(root, "export"));
        Files.writeString(copyRoot.resolve("in.csv"), "x\n1\n2\n");
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented();
                    WireClient wire = new WireClient()
            ) {
                serverMain.execute("CREATE TABLE copied AS (SELECT x FROM long_sequence(3))");
                serverMain.execute("CREATE TABLE awaited (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

                wire.sendWithCancel(1, "COPY copied TO 'out' WITH FORMAT PARQUET");
                assertExportEnds(serverMain, wire.readCopyId(1), "success", "finished", "");
                serverMain.assertSql("SELECT x FROM read_parquet('out.parquet')", "x\n1\n2\n3\n");

                wire.sendWithCancel(2, "COPY imported FROM 'in.csv' WITH HEADER true");
                final String importId = wire.readCopyId(2);
                TestUtils.assertEventually(() -> serverMain.assertSql(
                        "SELECT status, rows_imported FROM 'sys.text_import_log' WHERE id = '" + importId + "' LIMIT -1",
                        "status\trows_imported\nfinished\t2\n"
                ));

                // an export that waits for the first row of a table, until COPY ... CANCEL stops it
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(3, "COPY (SELECT x FROM long_sequence(1)"
                        + " WHERE x > 0 AND wait_wal_table('awaited', 1)) TO 'waiting' WITH FORMAT PARQUET"));
                final String waitingId = wire.readCopyId(3);
                wire.sendWithCancel(4, "COPY '" + waitingId + "' CANCEL");
                Assert.assertEquals(waitingId, wire.readCopyId(4));
                TestUtils.assertEventually(() -> serverMain.assertSql(
                        "SELECT status FROM 'sys.copy_export_log' WHERE id = '" + waitingId + "' LIMIT -1",
                        "status\ncancelled\n"
                ));

                // queries that only read still hear theirs: one that streams page frames, right after a COPY, and
                // one that reads row by row
                wire.sendWithCancel(5, "SELECT x FROM copied");
                Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, wire.readTerminator(5));
                wire.sendWithCancel(6, "SELECT 42");
                Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, wire.readTerminator(6));
                // the CANCELs that came too late leave the next query alone
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(7, "SELECT 42"));
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(7));
            }
        });
    }

    @Test
    public void testCancelOfStatementThatTookEffectWithoutCreditReturnsItsRow() throws Exception {
        // The row fills the batch and uses up the credit. The answer must not wait for more behind it, where the
        // CANCEL would end the statement after all.
        createDummyConfiguration(PropertyKey.CAIRO_SQL_COPY_ROOT + "=export");
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented();
                    WireClient wire = new WireClient("X-QWP-Max-Batch-Rows: 1\r\n")
            ) {
                serverMain.execute("CREATE TABLE copied AS (SELECT x FROM long_sequence(3))");
                wire.send(
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                                QwpWireTestFixtures.buildQueryRequest(1, "COPY copied TO 'out' WITH FORMAT PARQUET", 1)),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCancelFrame(1))
                );
                assertExportEnds(serverMain, wire.readCopyId(1), "success", "finished", "");

                // the rows of a query still wait for credit, where the CANCEL ends it before the next one goes out
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(2, "SELECT x FROM copied", 1));
                QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                wire.send(
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCancelFrame(2)),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCreditFrame(2, 1_000_000))
                );
                QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.QUERY_ERROR);
            }
        });
    }

    @Test
    public void testCancelQueryReportsPositionZero() throws Exception {
        // CANCEL QUERY is a cancellation on the server, whose error carries position
        // 0, also on a connection whose client cancelled the query before it.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented();
                    QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")
            ) {
                client.connect();
                assertCancelStopsRunningQuery(serverMain, client, "SELECT * FROM sleep(600.0) /* client_first */", "client_first");

                final QueryOutcome outcome = new QueryOutcome(client, false);
                final Thread query = startQuery(client, "SELECT * FROM sleep(600.0) /* server_second */", outcome);
                TestUtils.assertEventually(() -> Assert.assertTrue(isRunning(serverMain, "server_second")));
                cancelQueries(serverMain, "server_second");
                query.join();
                Assert.assertNull(outcome.error);
                Assert.assertEquals(STATUS_CANCELLED, outcome.status);
                TestUtils.assertContains(outcome.message, "cancelled by user");
                Assert.assertEquals(0, outcome.position);
                assertSelect42(client);
            }
        });
    }

    @Test
    public void testCancelReadWithItsQueryStopsIt() throws Exception {
        // While the HTTP workers are busy, a query and its CANCEL wait in the socket
        // and arrive in one read. The breaker then finds the CANCEL behind the frame
        // the loop is running, although its own reads bring nothing more.
        recvChunk = 500;
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignored = startFragmented();
                    WireClient wire = new WireClient()
            ) {
                wire.send(
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildQueryRequest(1, "SELECT * FROM sleep(600.0)")),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, PING_PAYLOAD),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCancelFrame(1))
                );
                wire.assertCancelledThenPong(1);
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(2, "SELECT 42"));
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(2));
            }
        });
    }

    @Test
    public void testCancelStopsAggregationOverTableWhileItsWorkersRun() throws Exception {
        // sum() and GROUP BY over a table run on the query workers, which leave the
        // connection to the thread that serves it: that thread must hear the CANCEL
        // while it waits for them. The rows the workers read wait for the latch, so
        // the query goes on until the CANCEL has been read.
        TestUtils.assertMemoryLeak(() -> {
            final AtomicLong bytesRead = new AtomicLong();
            try (
                    final TestServerMain serverMain = startObservingReads((reader, bytes) -> bytesRead.addAndGet(Math.max(bytes, 0)));
                    QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")
            ) {
                createTablesToWaitFor(serverMain);
                final ObjList<FunctionFactoryDescriptor> latchedCounter = new ObjList<>();
                latchedCounter.add(new FunctionFactoryDescriptor(new TestLatchedCounterFunctionFactory()));
                // servers do not load the test functions
                serverMain.getEngine().getFunctionFactoryCache().getFactories().put("test_latched_counter", latchedCounter);
                client.connect();
                for (String sql : new String[]{
                        "SELECT sum(x) FROM waiting WHERE test_latched_counter()",
                        "SELECT x % 100 k, sum(x) FROM waiting WHERE test_latched_counter()"
                }) {
                    TestUtils.assertContains(queryPlan(client, sql), "Async Group By workers: 2");
                    final CountDownLatch isWorkerWaiting = new CountDownLatch(1);
                    final CountDownLatch mayWorkersFinish = new CountDownLatch(1);
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (Thread.currentThread().getName().startsWith("shared-query")) {
                                isWorkerWaiting.countDown();
                                await(mayWorkersFinish);
                            } else {
                                // the serving thread takes frames too: leave one to a worker
                                await(isWorkerWaiting);
                            }
                            return true;
                        }
                    });
                    final QueryOutcome outcome = new QueryOutcome(client, false);
                    final Thread query = startQuery(client, sql, outcome);
                    try {
                        await(isWorkerWaiting);
                        final long bytesReadBefore = bytesRead.get();
                        client.cancel();
                        // sooner than the workers give up on the latch
                        TestUtils.assertEventually(() -> Assert.assertTrue(
                                "the thread that waits for the query workers must read the CANCEL",
                                bytesRead.get() > bytesReadBefore
                        ), 30);
                    } finally {
                        mayWorkersFinish.countDown();
                        query.join();
                    }
                    outcome.assertCancelled();
                    assertSelect42(client);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testCancelStopsQueryAggregatingRows() throws Exception {
        // A query that reads rows checks its breaker once per
        // circuit.breaker.throttle rows, where the breaker hears the CANCEL.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")) {
                    client.connect();
                    assertCancelStopsRunningQuery(
                            serverMain,
                            client,
                            "SELECT sum(x % 7) FROM long_sequence(1_000_000_000_000) /* cancel_rows */",
                            "cancel_rows"
                    );
                    assertSelect42(client);
                }
            }
        });
    }

    @Test
    public void testCancelStopsQueryComputingItsFirstBatch() throws Exception {
        // A query computing its first batch holds the connection, so the frame
        // loop cannot read the CANCEL meanwhile: the query's breaker does.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")) {
                    client.connect();
                    assertCancelStopsRunningQuery(
                            serverMain,
                            client,
                            "SELECT * FROM sleep(600.0) /* cancel_first_batch */",
                            "cancel_first_batch"
                    );
                    assertSelect42(client);
                }
            }
        });
    }

    @Test
    public void testCancelStopsQueryWithoutFibers() throws Exception {
        // The thread that serves the connection runs the query itself, without a
        // fiber, and reads the CANCEL.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented(PropertyKey.HTTP_WORKER_FIBER_ENABLED.getEnvVarName(), "false");
                    QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")
            ) {
                client.connect();
                assertCancelStopsRunningQuery(serverMain, client, "SELECT * FROM sleep(600.0) /* no_fibers */", "no_fibers");
                assertSelect42(client);
            }
        });
    }

    @Test
    public void testCancelStopsStreamRunningOnSendPath() throws Exception {
        // An unbounded-credit stream runs on the send path, resumed by
        // resumeSend after every park on write backpressure, and the frame loop
        // reads nothing until it ends. The stream would never end on its own.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")) {
                    client.connect();
                    final QueryOutcome outcome = new QueryOutcome(client, true);
                    final Thread query = startQuery(client, "SELECT x FROM long_sequence(1_000_000_000_000) /* cancel_stream */", outcome);
                    joinCancelled(serverMain, query, "cancel_stream");
                    outcome.assertCancelled();
                    Assert.assertTrue("rows streamed before the cancel=" + outcome.rows, outcome.rows > 0);
                    Assert.assertFalse(isRunning(serverMain, "cancel_stream"));
                    assertSelect42(client);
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
    public void testCloseReadByStreamWhoseEndParksIsEchoed() throws Exception {
        // A browser closes its WebSocket while a stream runs on the send path, and
        // the stream's breaker reads the CLOSE. The send of the last batch and
        // RESULT_END then parks, and the resumeSend that completes it finds the
        // stream ended: it echoes the CLOSE, as no read event would bring the
        // CLOSE to the frame loop.
        recvChunk = 500;
        sendChunk = 64;
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignored = startFragmented();
                    WireClient wire = new WireClient()
            ) {
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, FINITE_STREAM));
                QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                // ws.close(1000), which then waits for the server's CLOSE
                final byte[] normalClosure = {0x03, (byte) 0xE8};
                wire.send(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.CLOSE, normalClosure));

                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(1));
                Assert.assertArrayEquals(normalClosure, wire.readFrame(WebSocketOpcode.CLOSE));
            }
        });
    }

    @Test
    public void testFramesReadByCancelledQueryAreProcessedAfterIt() throws Exception {
        // The breaker of a query computing its first batch reads a truncated
        // CANCEL, a PING, the next QUERY_REQUEST and the CANCEL of the query, one
        // byte per consult, so it meets every frame incomplete first. Once the
        // query has ended, the frame loop drops the truncated CANCEL, answers the
        // PING, runs the next query and drops the CANCEL of the ended one.
        recvChunk = 1;
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented(
                            PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
                    );
                    WireClient wire = new WireClient()
            ) {
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, "SELECT * FROM sleep(600.0) /* frames_first_batch */"));
                TestUtils.assertEventually(() -> Assert.assertTrue(isRunning(serverMain, "frames_first_batch")));
                wire.send(
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, new byte[]{QwpEgressMsgKind.CANCEL}),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, PING_PAYLOAD),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildQueryRequest(2, "SELECT 42")),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCancelFrame(1))
                );

                wire.assertCancelledThenPong(1);
                Assert.assertFalse(isRunning(serverMain, "frames_first_batch"));
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(2));
            }
        });
    }

    @Test
    public void testFramesReadByCancelledStreamOnSendPathAreProcessedAfterIt() throws Exception {
        // The breaker of a stream resumed by resumeSend reads the PING and the
        // CANCEL. Their bytes have left the socket, so no read event would bring
        // them to the frame loop: resumeSend processes them once the stream ends.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startFragmented();
                    WireClient wire = new WireClient()
            ) {
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM long_sequence(1_000_000_000_000) /* frames_stream */"));
                QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                wire.sendPingAndCancel(1);

                wire.assertCancelledThenPong(1);
                Assert.assertFalse(isRunning(serverMain, "frames_stream"));
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(2, "SELECT 42"));
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(2));
            }
        });
    }

    @Test
    public void testFramesReadByStreamWhoseEndParksAreProcessedAfterIt() throws Exception {
        // The breaker of a stream that runs on the send path reads a PING and the
        // next QUERY_REQUEST. The send of the last batch and RESULT_END then
        // parks, and the resumeSend that completes it finds the stream ended: it
        // answers the PING and runs the query, as no read event would bring them
        // to the frame loop. The client sends nothing more.
        recvChunk = 500;
        sendChunk = 64;
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignored = startFragmented();
                    WireClient wire = new WireClient()
            ) {
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, FINITE_STREAM));
                QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                wire.send(
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, PING_PAYLOAD),
                        QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildQueryRequest(2, "SELECT 42"))
                );

                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(1));
                Assert.assertArrayEquals(PING_PAYLOAD, wire.readFrame(WebSocketOpcode.PONG));
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(2));
            }
        });
    }

    @Test
    public void testFramesThatFillTheRecvBufferWhileQueryRunsAreAllAnswered() throws Exception {
        // The breaker reads PINGs until the recv buffer is full, then only scans
        // it. Once the query has ended, the frame loop answers the PINGs in the
        // buffer, and then those still in the socket.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startWithEnvVariables(
                            PropertyKey.HTTP_RECV_BUFFER_SIZE.getEnvVarName(), "2048",
                            PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
                    );
                    WireClient wire = new WireClient()
            ) {
                wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, "SELECT * FROM sleep(3.0) /* full_buffer */"));
                TestUtils.assertEventually(() -> Assert.assertTrue(isRunning(serverMain, "full_buffer")));
                final int pingCount = 400;
                final byte[][] pings = new byte[pingCount][];
                for (int i = 0; i < pingCount; i++) {
                    pings[i] = QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, PING_PAYLOAD);
                }
                Assert.assertTrue("the PINGs must outgrow the recv buffer", pingCount * pings[0].length > 2048);
                wire.send(pings);

                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(1));
                for (int i = 0; i < pingCount; i++) {
                    Assert.assertArrayEquals("PONG " + i, PING_PAYLOAD, wire.readFrame(WebSocketOpcode.PONG));
                }
            }
        });
    }

    @Test
    public void testIdleConnectionClosesWhileQueryWorkersWait() throws Exception {
        // The stream awaits credit while the workers that filter its later rows wait
        // for a WAL table, and the client goes silent in the middle of a frame. The
        // idle timeout closes the connection, which frees its recv buffer before the
        // workers stop: they must not look for a CANCEL in it.
        TestUtils.assertMemoryLeak(() -> {
            final Set<String> readers = ConcurrentHashMap.newKeySet();
            try (final TestServerMain serverMain = startRecordingReaders(
                    readers,
                    PropertyKey.HTTP_NET_CONNECTION_TIMEOUT.getEnvVarName(), "2s",
                    PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "10"
            )) {
                createTablesToWaitFor(serverMain);
                boolean isStreamParked = false;
                for (int txn = 1; !isStreamParked; txn++) {
                    try (WireClient wire = new WireClient()) {
                        // The first 20,000 rows pass without a wait, enough for the first batch.
                        wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(
                                1, "SELECT x FROM waiting WHERE x <= 20_000 OR wait_wal_table('awaited', " + txn + ")", 1, 0, 0, 0
                        ));
                        // The thread that serves the connection filters page frames too. When it takes a later
                        // one before the first batch is complete, it waits as well, and no batch comes: end the
                        // wait, and try a query that waits for the next transaction.
                        isStreamParked = wire.awaitBytes(TimeUnit.SECONDS.toMillis(5L * txn));
                        if (!isStreamParked) {
                            serverMain.execute("INSERT INTO awaited VALUES (" + txn + "::TIMESTAMP)");
                            continue;
                        }
                        QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                        assertQueryWorkersWait(serverMain);
                        final byte[] credit = QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCreditFrame(1, 1 << 20));
                        wire.send(Arrays.copyOf(credit, 5));
                        wire.assertClosed();
                    }
                }
                TestUtils.assertEventually(() -> Assert.assertFalse(isRunning(serverMain, "wait_wal_table")));
                assertNoQueryWorker(readers);

                try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")) {
                    client.connect();
                    assertSelect42(client);
                }
            }
        });
    }

    @Test
    public void testInterruptedQueryIsNotLoggedAsError() throws Exception {
        // A query that its client cancels, or that runs out of time, is no failure of the
        // server, whichever path serves it by then. The log reports it at INFO, without a
        // stack trace, as /exec does. Any other failure stays an ERROR.
        // Every batch of one row takes more than one 16-byte send, so it parks.
        sendChunk = 16;
        LogFactory.enableGuaranteedLogging(QwpEgressUpgradeProcessor.class);
        final LogCapture capture = new LogCapture();
        try {
            TestUtils.assertMemoryLeak(() -> {
                capture.start();
                try (
                        final TestServerMain ignored = startFragmented(
                                PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
                        );
                        WireClient wire = new WireClient("X-QWP-Max-Batch-Rows: 1\r\n");
                        QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;query_timeout_ms=1;")
                ) {
                    // cancelled on the path that read the request, computing the first batch
                    wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, "SELECT * FROM sleep(600.0)"));
                    wire.sendPingAndCancel(1);
                    wire.assertCancelledThenPong(1);

                    // cancelled on the send path: the first batch parked, and resumeSend runs the stream since
                    wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(2, "SELECT x FROM long_sequence(1_000_000_000_000)"));
                    QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                    wire.sendPingAndCancel(2);
                    wire.assertCancelledThenPong(2);

                    // cancelled on the path that read a CREDIT, looking for a second row that never comes
                    wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(3, "SELECT x FROM long_sequence(1_000_000_000_000) WHERE x = 1", 1));
                    QwpWireTestFixtures.assertQwpMessageKind(wire.readFrame(WebSocketOpcode.BINARY), QwpEgressMsgKind.RESULT_BATCH);
                    wire.sendBinary(QwpWireTestFixtures.buildCreditFrame(3, 1_000_000));
                    wire.sendPingAndCancel(3);
                    wire.assertCancelledThenPong(3);

                    // failed
                    wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(4, "SELECT * FROM sleep(-1.0)"));
                    Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, wire.readTerminator(4));

                    // ran out of time
                    client.connect();
                    final QueryOutcome timedOut = new QueryOutcome(client, false);
                    client.execute("SELECT * FROM sleep(600.0)", timedOut);
                    Assert.assertEquals("message=" + timedOut.message, STATUS_QUERY_TIMEOUT, timedOut.status);
                }
                // the server has stopped, so it has logged every line
                capture.drain();
                final String info = " I i\\.q\\.c\\.q\\.s\\.e\\.QwpEgressUpgradeProcessor Egress ";
                final String cancelled = ", reason=cancelled by user \\[fd=\\d+]]\\R";
                capture.assertOnlyOnce(info + "query interrupted \\[fd=\\d+, requestId=1" + cancelled);
                capture.assertOnlyOnce(info + "resume-send interrupted \\[fd=\\d+, requestId=2" + cancelled);
                capture.assertOnlyOnce(info + "CREDIT resume interrupted \\[fd=\\d+, requestId=3" + cancelled);
                capture.assertOnlyOnce(info + "query interrupted \\[fd=\\d+, requestId=\\d+, reason=timeout, query aborted \\[.*, timeout=1ms]]\\R");
                // the one failure, and no other line at ERROR
                final String error = " E i\\.q\\.c\\.q\\.s\\.e\\.QwpEgressUpgradeProcessor ";
                capture.assertOnlyOnce(error);
                capture.assertLoggedRE(error + "Egress query failed \\[fd=\\d+, requestId=4, error=.*sleep duration must be a finite non-negative number");
            });
        } finally {
            capture.stop();
            LogFactory.disableGuaranteedLogging(QwpEgressUpgradeProcessor.class);
        }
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
        // Under credit-based flow control the server parks between batches waiting
        // for a CREDIT frame. That park is a cooperative yield -- the dispatcher
        // re-registers the fd for READ while the stream is suspended, so a CANCEL
        // frame sent by the client IS observed before the next batch. This is the
        // one path where mid-stream cancel surfaces as STATUS_CANCELLED under the
        // current single-op-per-fd dispatcher (the Phase-2 limitation applies to
        // default unbounded-credit streams where the server is WRITE-parked).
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

    @Test
    public void testQueryWorkersLeaveTheConnectionToItsHandler() throws Exception {
        // The workers that evaluate a parallel filter wait for a WAL table, and ask
        // the connection's breaker whether to stop. Only the thread that serves the
        // connection reads it meanwhile, so every PING gets its answer once the
        // query has ended, and a CANCEL still stops the query.
        TestUtils.assertMemoryLeak(() -> {
            final Set<String> readers = ConcurrentHashMap.newKeySet();
            try (final TestServerMain serverMain = startRecordingReaders(readers)) {
                createTablesToWaitFor(serverMain);
                final String sql = "SELECT count() FROM waiting WHERE x > 0 AND wait_wal_table('awaited', 1)";
                try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;")) {
                    client.connect();
                    final QueryOutcome outcome = new QueryOutcome(client, false);
                    final Thread query = startQuery(client, sql + " /* cancel_wait */", outcome);
                    assertQueryWorkersWait(serverMain);
                    client.cancel();
                    joinCancelled(serverMain, query, "cancel_wait");
                    outcome.assertCancelled();
                    assertSelect42(client);
                }
                try (WireClient wire = new WireClient()) {
                    wire.sendBinary(QwpWireTestFixtures.buildQueryRequest(1, sql));
                    assertQueryWorkersWait(serverMain);
                    final int pingCount = 200;
                    for (int i = 0; i < pingCount; i++) {
                        wire.send(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, PING_PAYLOAD));
                    }
                    serverMain.execute("INSERT INTO awaited VALUES (1::TIMESTAMP)");

                    Assert.assertEquals(QwpEgressMsgKind.RESULT_END, wire.readTerminator(1));
                    for (int i = 0; i < pingCount; i++) {
                        Assert.assertArrayEquals("PONG " + i, PING_PAYLOAD, wire.readFrame(WebSocketOpcode.PONG));
                    }
                }
                assertNoQueryWorker(readers);
            }
        });
    }

    @Test
    public void testTimeoutOfStatementThatTookEffectReturnsItsRow() throws Exception {
        // As a CANCEL, see testCancelOfStatementThatTookEffectReturnsItsRow(): the
        // timeout of the COPY expires while its cursor opens, before the export is queued.
        createDummyConfiguration(PropertyKey.CAIRO_SQL_COPY_ROOT + "=export");
        final int timeoutMillis = 50;
        final AtomicBoolean isSlow = new AtomicBoolean();
        // COPY asks for the context its export will run with
        final SecurityContext securityContext = new AllowAllSecurityContext() {
            @Override
            public SecurityContext asBackgroundContext() {
                if (isSlow.compareAndSet(true, false)) {
                    Os.sleep(2 * timeoutMillis);
                }
                return this;
            }
        };
        TestUtils.assertMemoryLeak(() -> {
            try (
                    final TestServerMain serverMain = startServer(
                            System.getenv(),
                            (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration) {
                                @Override
                                public @NotNull SecurityContextFactory getSecurityContextFactory() {
                                    return (principalContext, interfaceId) -> securityContext;
                                }
                            }
                    );
                    QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT
                            + ";failover=off;query_timeout_ms=" + timeoutMillis + ";")
            ) {
                serverMain.execute("CREATE TABLE copied AS (SELECT x FROM long_sequence(3))");
                client.connect();
                isSlow.set(true);
                final List<String> ids = new ArrayList<>();
                client.execute("COPY copied TO 'out' WITH FORMAT PARQUET", new QwpColumnBatchHandler() {
                    @Override
                    public void onBatch(QwpColumnBatch batch) {
                        ids.add(batch.getString(0, 0));
                    }

                    @Override
                    public void onEnd(long totalRows) {
                    }

                    @Override
                    public void onError(byte status, String message) {
                        Assert.fail("status=" + status + ", message=" + message);
                    }
                });
                Assert.assertFalse("the COPY must outlast its timeout", isSlow.get());
                Assert.assertEquals(1, ids.size());
                assertExportEnds(serverMain, ids.get(0), "success", "finished", "");
                client.withQueryTimeout(0);
                assertSelect42(client);
            }
        });
    }

    // Runs the query on a thread of its own, has the client cancel it once the
    // server runs it, and asserts that the cancel ends it with STATUS_CANCELLED,
    // long before it would end on its own, and that it has left the server.
    private static void assertCancelStopsRunningQuery(
            TestServerMain serverMain,
            QwpQueryClient client,
            String sql,
            String marker
    ) throws Exception {
        final QueryOutcome outcome = new QueryOutcome(client, false);
        final Thread query = startQuery(client, sql, outcome);
        boolean isJoined = false;
        try {
            TestUtils.assertEventually(() -> Assert.assertTrue(isRunning(serverMain, marker)));
            client.cancel();
            query.join(TimeUnit.MINUTES.toMillis(1));
            isJoined = !query.isAlive();
        } finally {
            if (!isJoined) {
                // Ends the query some other way, or a failure would wait for it.
                cancelQueries(serverMain, marker);
                query.join();
            }
        }
        Assert.assertTrue("the query outlived its cancel", isJoined);
        outcome.assertCancelled();
        Assert.assertFalse(isRunning(serverMain, marker));
    }

    // Waits for the last line that the export with the id writes to the log.
    private static void assertExportEnds(TestServerMain serverMain, String id, String phase, String status, String message) throws Exception {
        TestUtils.assertEventually(() -> serverMain.assertSql(
                "SELECT phase, status, message FROM 'sys.copy_export_log' WHERE id = '" + id + "' LIMIT -1",
                "phase\tstatus\tmessage\n" + phase + '\t' + status + '\t' + message + '\n'
        ));
    }

    private static void assertNoQueryWorker(Set<String> readers) {
        Assert.assertFalse("the server must have read the connection", readers.isEmpty());
        for (String reader : readers) {
            Assert.assertFalse("query worker " + reader + " read the connection", reader.startsWith("shared-query"));
        }
    }

    // The thread that serves the connection waits for one page frame at a time, so a second wait at the same time is a
    // query worker's. It starts its wait again at every wake interval, so the waits started so far would not tell.
    private static void assertQueryWorkersWait(TestServerMain serverMain) throws Exception {
        TestUtils.assertEventually(() -> Assert.assertTrue(awaitedTracker(serverMain).getWaiterCount() > 1));
    }

    // The connection still serves queries.
    private static void assertSelect42(QwpQueryClient client) {
        final long[] value = {-1};
        client.execute("SELECT 42L x", new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                Assert.assertEquals(1, batch.getRowCount());
                value[0] = batch.getLongValue(0, 0);
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("follow-up query failed: " + message);
            }
        });
        Assert.assertEquals(42, value[0]);
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue("timed out", latch.await(1, TimeUnit.MINUTES));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static SeqTxnTracker awaitedTracker(TestServerMain serverMain) {
        final CairoEngine engine = serverMain.getEngine();
        return engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("awaited"));
    }

    private static void cancelQueries(TestServerMain serverMain, String marker) {
        final QueryRegistry registry = serverMain.getEngine().getQueryRegistry();
        final LongList ids = new LongList();
        registry.getEntryIds(ids);
        for (int i = 0, n = ids.size(); i < n; i++) {
            final QueryRegistry.Entry entry = registry.getEntry(ids.getQuick(i));
            final CharSequence query = entry != null ? entry.getQuery() : null;
            if (query != null && Chars.contains(query, marker)) {
                registry.cancel(ids.getQuick(i), serverMain.getSqlExecutionContext());
            }
        }
    }

    // A table of 40 page frames, and an empty WAL table: wait_wal_table('awaited', 1) waits for its first INSERT.
    private static void createTablesToWaitFor(TestServerMain serverMain) {
        serverMain.execute("CREATE TABLE waiting AS (SELECT x FROM long_sequence(40_000))");
        serverMain.execute("CREATE TABLE awaited (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // Whether the server runs a query whose text contains the marker.
    private static boolean isRunning(TestServerMain serverMain, String marker) {
        final QueryRegistry registry = serverMain.getEngine().getQueryRegistry();
        final LongList ids = new LongList();
        registry.getEntryIds(ids);
        for (int i = 0, n = ids.size(); i < n; i++) {
            final QueryRegistry.Entry entry = registry.getEntry(ids.getQuick(i));
            final CharSequence query = entry != null ? entry.getQuery() : null;
            if (query != null && Chars.contains(query, marker)) {
                return true;
            }
        }
        return false;
    }

    // Joins the thread of a query that a cancel must end, and ends the query
    // some other way if the cancel did not, so that a failure does not wait for it.
    private static void joinCancelled(TestServerMain serverMain, Thread query, String marker) throws Exception {
        query.join(TimeUnit.MINUTES.toMillis(1));
        if (query.isAlive()) {
            cancelQueries(serverMain, marker);
            query.join();
            Assert.fail("the query outlived its cancel");
        }
    }

    private static String queryPlan(QwpQueryClient client, String sql) {
        final StringBuilder plan = new StringBuilder();
        client.execute("EXPLAIN " + sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int i = 0, n = batch.getRowCount(); i < n; i++) {
                    plan.append(batch.getString(0, i)).append('\n');
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("EXPLAIN failed: " + message);
            }
        });
        return plan.toString();
    }

    // A server that filters a table on two query workers, 1,000 rows a page frame, and tells the observer of every
    // read of an HTTP connection.
    private static TestServerMain startObservingReads(ReadObserver observer, String... extraEnv) {
        final Map<String, String> env = new HashMap<>(System.getenv());
        env.put(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS.getEnvVarName(), "1000");
        env.put(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS.getEnvVarName(), "1000");
        env.put(PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "2");
        for (int i = 0; i < extraEnv.length; i += 2) {
            env.put(extraEnv[i], extraEnv[i + 1]);
        }
        final SocketFactory socketFactory = (nf, log) -> new PlainSocket(nf, log) {
            @Override
            public int recv(long bufferPtr, int bufferLen) {
                final int bytes = super.recv(bufferPtr, bufferLen);
                observer.onRead(Thread.currentThread().getName(), bytes);
                return bytes;
            }
        };
        return startServer(env, (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration) {
            @Override
            public SocketFactory getHttpSocketFactory() {
                return socketFactory;
            }
        });
    }

    private static Thread startQuery(QwpQueryClient client, String sql, QueryOutcome outcome) {
        final Thread thread = new Thread(() -> {
            try {
                client.execute(sql, outcome, new QwpQueryOptions().errorPosition(true));
            } catch (Throwable th) {
                outcome.error = th;
            }
        }, "qwp-query");
        thread.start();
        return thread;
    }

    // As startObservingReads(), adding the name of every thread that reads an HTTP connection to readers.
    private static TestServerMain startRecordingReaders(Set<String> readers, String... extraEnv) {
        return startObservingReads((reader, bytes) -> readers.add(reader), extraEnv);
    }

    private static TestServerMain startServer(Map<String, String> env, FactoryProviderFactory factoryProviderFactory) {
        final TestServerMain serverMain = new TestServerMain(new Bootstrap(new PropBootstrapConfiguration() {
            @Override
            public Map<String, String> getEnv() {
                return env;
            }

            @Override
            public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                return new PropServerConfiguration(
                        bootstrap.getRootDirectory(),
                        bootstrap.loadProperties(),
                        getEnv(),
                        bootstrap.getLog(),
                        bootstrap.getBuildInformation(),
                        FilesFacadeImpl.INSTANCE,
                        bootstrap.getMicrosecondClock(),
                        factoryProviderFactory
                );
            }
        }, getServerMainArgs()));
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            Misc.free(serverMain);
            throw th;
        }
    }

    // What a query run on a thread of its own ended with.
    private static final class QueryOutcome implements QwpColumnBatchHandler {
        private final QwpQueryClient client;
        private final boolean isCancelledAtFirstBatch;
        private volatile Throwable error;
        private volatile boolean isEndSeen;
        private volatile String message;
        private volatile int position = Integer.MIN_VALUE;
        private volatile long rows;
        private volatile byte status = -1;

        QueryOutcome(QwpQueryClient client, boolean isCancelledAtFirstBatch) {
            this.client = client;
            this.isCancelledAtFirstBatch = isCancelledAtFirstBatch;
        }

        @Override
        public void onBatch(QwpColumnBatch batch) {
            if (rows == 0 && isCancelledAtFirstBatch) {
                client.cancel();
            }
            rows += batch.getRowCount();
        }

        @Override
        public void onEnd(long totalRows) {
            isEndSeen = true;
        }

        @Override
        public void onError(byte status, String message) {
            this.status = status;
            this.message = message;
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            this.position = position;
            onError(status, message);
        }

        // The client's own CANCEL ended the query, whichever way the server heard it: the
        // error points nowhere in the SQL text.
        void assertCancelled() {
            Assert.assertNull(error);
            Assert.assertFalse("the query ended on its own", isEndSeen);
            Assert.assertEquals("status=" + status + ", message=" + message, STATUS_CANCELLED, status);
            Assert.assertEquals("cancelled by client", message);
            Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, position);
        }
    }

    @FunctionalInterface
    private interface ReadObserver {
        // bytes as Socket.recv() returned it
        void onRead(String reader, int bytes);
    }

    // A raw connection to the egress endpoint, for what a client sends while a
    // query holds the connection, and what the server answers.
    private static final class WireClient implements AutoCloseable {
        private final InputStream in;
        private final OutputStream out;
        private final Socket socket;

        WireClient() throws Exception {
            this("");
        }

        // extraHeaders are header lines of the upgrade request, each with its CRLF
        WireClient(String extraHeaders) throws Exception {
            socket = new Socket("127.0.0.1", HTTP_PORT);
            try {
                socket.setSoTimeout(60_000);
                QwpWireTestFixtures.performReadHandshake(socket, "", extraHeaders);
                in = socket.getInputStream();
                out = socket.getOutputStream();
                QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.SERVER_INFO);
            } catch (Throwable th) {
                socket.close();
                throw th;
            }
        }

        @Override
        public void close() throws Exception {
            socket.close();
        }

        // The server closes the connection, and sends nothing before.
        void assertClosed() throws Exception {
            Assert.assertEquals("the server must close the connection", -1, in.read());
        }

        // Reads the rest of the stream of the query, which must end in
        // STATUS_CANCELLED, then the answer to the PING.
        void assertCancelledThenPong(long requestId) throws Exception {
            // A stream that never ends on its own would keep this loop reading.
            final long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            byte[] frame;
            do {
                Assert.assertTrue("the stream outlived the CANCEL", System.nanoTime() < deadline);
                frame = readFrame(WebSocketOpcode.BINARY);
            } while (frame[QwpConstants.HEADER_SIZE] == QwpEgressMsgKind.RESULT_BATCH);
            QwpWireTestFixtures.assertQwpMessageKind(frame, QwpEgressMsgKind.QUERY_ERROR);
            Assert.assertEquals(requestId, readLong(frame, QwpConstants.HEADER_SIZE + 1));
            Assert.assertEquals(STATUS_CANCELLED, frame[QwpConstants.HEADER_SIZE + 9]);
            Assert.assertArrayEquals(PING_PAYLOAD, readFrame(WebSocketOpcode.PONG));
        }

        // Whether the server sends anything within the time.
        boolean awaitBytes(long millis) throws Exception {
            final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            while (in.available() == 0) {
                if (System.nanoTime() > deadline) {
                    return false;
                }
                Os.sleep(10);
            }
            return true;
        }

        // Reads the answer of a COPY statement, one row, and returns the id in it: 16 hex digits.
        String readCopyId(long requestId) throws Exception {
            final byte[] batch = readFrame(WebSocketOpcode.BINARY);
            QwpWireTestFixtures.assertQwpMessageKind(batch, QwpEgressMsgKind.RESULT_BATCH);
            Assert.assertEquals(requestId, readLong(batch, QwpConstants.HEADER_SIZE + 1));
            final Matcher id = COPY_ID.matcher(new String(batch, StandardCharsets.ISO_8859_1));
            Assert.assertTrue("no COPY id in the row", id.find());
            Assert.assertEquals(QwpEgressMsgKind.RESULT_END, readTerminator(requestId));
            return id.group();
        }

        // Reads one unmasked server frame, which must have the opcode, and returns its payload.
        byte[] readFrame(int opcode) throws Exception {
            final int b0 = readByte();
            Assert.assertNotEquals("fragmented server frame", 0, b0 & 0x80);
            Assert.assertEquals("server frame opcode", opcode, b0 & 0x0F);
            final int b1 = readByte();
            Assert.assertEquals("server frames are not masked", 0, b1 & 0x80);
            long length = b1 & 0x7F;
            if (length == 126) {
                length = ((long) readByte() << 8) | readByte();
            } else if (length == 127) {
                length = 0;
                for (int i = 0; i < 8; i++) {
                    length = (length << 8) | readByte();
                }
            }
            final byte[] payload = new byte[(int) length];
            int read = 0;
            while (read < payload.length) {
                final int n = in.read(payload, read, payload.length - read);
                Assert.assertNotEquals("end of stream inside a server frame", -1, n);
                read += n;
            }
            return payload;
        }

        // Reads the frames of the query up to its last one, and returns that frame's msg_kind.
        byte readTerminator(long requestId) throws Exception {
            while (true) {
                final byte[] frame = readFrame(WebSocketOpcode.BINARY);
                final byte kind = frame[QwpConstants.HEADER_SIZE];
                if (kind != QwpEgressMsgKind.RESULT_BATCH && kind != QwpEgressMsgKind.CACHE_RESET) {
                    Assert.assertEquals(requestId, readLong(frame, QwpConstants.HEADER_SIZE + 1));
                    return kind;
                }
            }
        }

        // Masked frames, as one write.
        void send(byte[]... frames) throws Exception {
            final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            for (byte[] frame : frames) {
                bytes.write(frame);
            }
            bytes.writeTo(out);
            out.flush();
        }

        void sendBinary(byte[] payload) throws Exception {
            send(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, payload));
        }

        // A PING, then a CANCEL of the request, as one write.
        void sendPingAndCancel(long requestId) throws Exception {
            send(
                    QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, PING_PAYLOAD),
                    QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCancelFrame(requestId))
            );
        }

        // A query, then a CANCEL of it, as one write.
        void sendWithCancel(long requestId, String sql) throws Exception {
            send(
                    QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildQueryRequest(requestId, sql)),
                    QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, QwpWireTestFixtures.buildCancelFrame(requestId))
            );
        }

        private static long readLong(byte[] frame, int offset) {
            long value = 0;
            for (int i = 7; i >= 0; i--) {
                value = (value << 8) | (frame[offset + i] & 0xFF);
            }
            return value;
        }

        private int readByte() throws Exception {
            final int b = in.read();
            Assert.assertNotEquals("end of stream inside a server frame", -1, b);
            return b;
        }
    }
}
