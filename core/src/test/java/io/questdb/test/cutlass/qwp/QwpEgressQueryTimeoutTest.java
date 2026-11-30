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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableWriter;
import io.questdb.client.Query;
import io.questdb.client.QueryException;
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.client.cutlass.qwp.client.QwpServerInfo;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.std.Os;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

/**
 * End-to-end coverage of the per-query timeout of QWP egress, driven by the
 * pinned java-questdb-client. When the server advertises
 * {@code CAP_QUERY_TIMEOUT}, the client sends the query's timeout as
 * the {@code timeout_ms} field after {@code query_flags}. The server runs the
 * query under that timeout instead of {@code query.timeout} and ends an
 * over-budget query with {@code STATUS_QUERY_TIMEOUT}, keeping the connection
 * open for the next query.
 * <p>
 * The client keeps no deadline of its own: it only overrides the server's
 * default. So a timeout that arrives with the server's own message
 * ({@code "timeout, query aborted"}) proves the server applied the client's
 * timeout.
 */
public class QwpEgressQueryTimeoutTest extends AbstractReusedServerQwpEgressTest {

    @Test
    public void testClientTimeoutEndsQueryAndKeepsConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain _ = startServerWithRetry(
                    PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
            )) {
                try (QwpQueryClient client = connectClient()) {
                    QwpServerInfo info = client.getServerInfo();
                    Assert.assertNotEquals("the server must advertise the per-query timeout",
                            0, info.getCapabilities() & QwpEgressMsgKind.CAP_QUERY_TIMEOUT);

                    RecordingHandler handler = new RecordingHandler();
                    long startNanos = System.nanoTime();
                    client.execute("sleep(10)", null, handler, false, 1_000);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

                    Assert.assertEquals("expected a query timeout, got: " + handler.errorMessage,
                            QwpConstants.STATUS_QUERY_TIMEOUT, handler.errorStatus);
                    // The server's own message: the client never reports a timeout itself.
                    TestUtils.assertContains(handler.errorMessage, "timeout, query aborted");
                    Assert.assertTrue("sleep(10) must end near the 1s client timeout, took " + elapsedMs + "ms",
                            elapsedMs >= 900 && elapsedMs < 4_000);

                    // The authenticated connection stays open and runs the next query.
                    Assert.assertFalse(client.hasTerminalFailure());
                    RecordingHandler next = new RecordingHandler();
                    client.execute("SELECT x FROM long_sequence(3)", next);
                    Assert.assertTrue("the next query must complete: " + next.errorMessage, next.isEnded);
                    Assert.assertEquals(3, next.rowCount);
                    Assert.assertEquals("the connection must not have been replaced", 0, next.failoverResetCount);
                }
            }
        });
    }

    @Test
    public void testClientTimeoutMayExceedServerQueryTimeout() throws Exception {
        // Like the Statement-Timeout header of /exec, the client's timeout replaces
        // query.timeout for its query, even when it is longer.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain _ = startServerWithRetry(
                    PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "1s",
                    PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
            )) {
                try (QwpQueryClient client = connectClient()) {
                    RecordingHandler handler = new RecordingHandler();
                    client.execute("sleep(2)", null, handler, false, 30_000);
                    Assert.assertTrue("sleep(2) must outlive query.timeout=1s under a 30s client timeout: "
                            + handler.errorMessage, handler.isEnded);
                    Assert.assertEquals(0, handler.errorStatus);
                }
            }
        });
    }

    @Test
    public void testClientTimeoutOnCreditResumeReportsQueryTimeout() throws Exception {
        // The timeout trips when the client's CREDIT resumes the stream after the
        // first batch. handleCredit still knows that the query carried a timeout.
        assertTimeoutAfterFirstBatch(1024, true, QwpConstants.STATUS_QUERY_TIMEOUT);
    }

    @Test
    public void testClientTimeoutOnResumeSendReportsQueryTimeout() throws Exception {
        // Without credit the timeout trips when resumeSend continues the stream,
        // once the client reads again. resumeSend still knows that the query
        // carried a timeout.
        assertTimeoutAfterFirstBatch(0, true, QwpConstants.STATUS_QUERY_TIMEOUT);
    }

    @Test
    public void testFacadeReportsServerTimeoutAsTimeout() throws Exception {
        // Through the QuestDB facade the server's STATUS_QUERY_TIMEOUT surfaces as a
        // QueryException whose isTimeout() holds, and the pooled handle runs the
        // next query on the same connection.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain _ = startServerWithRetry(
                    PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
            )) {
                try (
                        QuestDB db = QuestDB.connect("ws::addr=127.0.0.1:" + HTTP_PORT
                                + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;");
                        Query query = db.borrowQuery()
                ) {
                    RecordingHandler handler = new RecordingHandler();
                    query.sql("sleep(10)").handler(handler).timeout(1, TimeUnit.SECONDS);
                    try {
                        query.submit().await();
                        Assert.fail("sleep(10) must time out");
                    } catch (QueryException e) {
                        Assert.assertTrue("expected a timeout, got status=" + e.getStatus() + ": " + e.getMessage(),
                                e.isTimeout());
                        TestUtils.assertContains(e.getMessage(), "timeout, query aborted");
                    }

                    RecordingHandler next = new RecordingHandler();
                    query.sql("SELECT x FROM long_sequence(2)").handler(next).submit().await();
                    Assert.assertTrue(next.isEnded);
                    Assert.assertEquals(2, next.rowCount);
                    Assert.assertEquals(0, next.failoverResetCount);
                }
            }
        });
    }

    @Test
    public void testServerQueryTimeoutAppliesAgainToNextQuery() throws Exception {
        // The client's timeout covers its own query only: the next query on the
        // same connection, sent without one, runs under query.timeout again and
        // reports its timeout with the status older clients know.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain _ = startServerWithRetry(
                    PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "1s",
                    PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
            )) {
                try (QwpQueryClient client = connectClient()) {
                    RecordingHandler longer = new RecordingHandler();
                    client.execute("sleep(2)", null, longer, false, 30_000);
                    Assert.assertTrue("the first query runs under its own 30s timeout: " + longer.errorMessage,
                            longer.isEnded);

                    RecordingHandler next = new RecordingHandler();
                    client.execute("sleep(2)", null, next, false, 0);
                    Assert.assertEquals("query.timeout=1s must apply again: " + next.errorMessage,
                            QwpConstants.STATUS_LIMIT_EXCEEDED, next.errorStatus);
                    TestUtils.assertContains(next.errorMessage, "timeout, query aborted");
                }
            }
        });
    }

    @Test
    public void testServerQueryTimeoutOnCreditResumeReportsLimitExceeded() throws Exception {
        // A query sent without a timeout runs under query.timeout. Its timeout on
        // the CREDIT resume keeps the status older clients know.
        assertTimeoutAfterFirstBatch(1024, false, QwpConstants.STATUS_LIMIT_EXCEEDED);
    }

    @Test
    public void testServerQueryTimeoutOnResumeSendReportsLimitExceeded() throws Exception {
        // A query sent without a timeout runs under query.timeout. Its timeout in
        // resumeSend keeps the status older clients know.
        assertTimeoutAfterFirstBatch(0, false, QwpConstants.STATUS_LIMIT_EXCEEDED);
    }

    @Test
    public void testStatementCompletingPastClientTimeoutReportsExecDone() throws Exception {
        // INSERT AS SELECT, UPDATE and CREATE TABLE AS SELECT run to completion inside
        // execute(): while they write, the engine checks only for cancellation. One that
        // outlives the client's timeout has taken effect, so the server must answer
        // EXEC_DONE rather than STATUS_QUERY_TIMEOUT, or a client retry would apply it
        // twice. CROSS JOIN sleep(0.3) makes each statement overrun the 100ms timeout.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startEgressServer()) {
                serverMain.execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                try (QwpQueryClient client = connectClient()) {
                    RecordingHandler handler = assertExecDonePastTimeout(client,
                            "INSERT INTO t SELECT x, x::timestamp FROM long_sequence(3) CROSS JOIN sleep(0.3)");
                    Assert.assertEquals(3, handler.rowsAffected);
                    serverMain.assertSql("SELECT count() FROM t", "count\n3\n");

                    handler = assertExecDonePastTimeout(client, "UPDATE t SET x = x + 10 FROM sleep(0.3)");
                    Assert.assertEquals(3, handler.rowsAffected);
                    serverMain.assertSql("SELECT sum(x) FROM t", "sum\n36\n");

                    assertExecDonePastTimeout(client, "CREATE TABLE c AS (SELECT x FROM t CROSS JOIN sleep(0.3))");
                    serverMain.assertSql("SELECT count() FROM c", "count\n3\n");
                }
            }
        });
    }

    @Test
    public void testStatementTimingOutOnBusyWriterReportsLimitExceeded() throws Exception {
        // A statement that times out waiting for the table writer (SqlTimeoutException)
        // reports STATUS_LIMIT_EXCEEDED -- a server-side limit -- rather than a parse
        // error, with or without a client timeout.
        assertBusyWriterWaitIgnoresClientTimeout(0);
    }

    @Test
    public void testStatementWaitingForBusyWriterIgnoresClientTimeout() throws Exception {
        // The wait for a busy writer spins a worker without checking the circuit
        // breaker, so a long client timeout must not stretch it: the server's
        // cairo.writer.alter.busy.wait.timeout (500ms) still ends it.
        assertBusyWriterWaitIgnoresClientTimeout(10_000);
    }

    @Test
    public void testTimeoutComposesWithRowWindow() throws Exception {
        // timeout_ms goes on the wire ahead of skip_rows and max_rows. A server
        // that read them in another order would page the wrong rows, or run the
        // query under a wrong timeout.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain _ = startServerWithRetry(
                    PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL.getEnvVarName(), "100"
            )) {
                try (QwpQueryClient client = connectClient()) {
                    final QwpQueryOptions window = new QwpQueryOptions().skipRows(10).maxRows(5);
                    RecordingHandler handler = new RecordingHandler();
                    client.execute("SELECT x FROM long_sequence(100)", null, handler, window, 30_000);
                    Assert.assertTrue("the query must complete: " + handler.errorMessage, handler.isEnded);
                    Assert.assertEquals(5, handler.rowCount);
                    Assert.assertEquals(11, handler.firstValue);

                    RecordingHandler timedOut = new RecordingHandler();
                    long startNanos = System.nanoTime();
                    client.execute("sleep(10)", null, timedOut, window, 1_000);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertEquals("expected a query timeout, got: " + timedOut.errorMessage,
                            QwpConstants.STATUS_QUERY_TIMEOUT, timedOut.errorStatus);
                    // The server's own message: it applied the client's timeout.
                    TestUtils.assertContains(timedOut.errorMessage, "timeout, query aborted");
                    Assert.assertTrue("sleep(10) must end near the 1s client timeout, took " + elapsedMs + "ms",
                            elapsedMs >= 900 && elapsedMs < 4_000);
                    Assert.assertFalse(client.hasTerminalFailure());
                }
            }
        });
    }

    private static void assertBusyWriterWaitIgnoresClientTimeout(long clientTimeoutMs) throws Exception {
        // ALTER on a table whose writer someone else holds queues behind it.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startEgressServer()) {
                serverMain.execute("CREATE TABLE busy (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                CairoEngine engine = serverMain.getEngine();
                try (
                        QwpQueryClient client = connectClient();
                        TableWriter ignored = engine.getWriter(engine.verifyTableName("busy"), "test")
                ) {
                    RecordingHandler handler = new RecordingHandler();
                    long startNanos = System.nanoTime();
                    client.execute("ALTER TABLE busy ADD COLUMN y INT", null, handler, false, clientTimeoutMs);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

                    Assert.assertEquals("expected a server limit, got: " + handler.errorMessage,
                            QwpConstants.STATUS_LIMIT_EXCEEDED, handler.errorStatus);
                    TestUtils.assertContains(handler.errorMessage, "Timeout expired on waiting for the async command");
                    TestUtils.assertContains(handler.errorMessage, "timeout=500ms]");
                    Assert.assertTrue("the wait must last about the 500ms writer limit, took " + elapsedMs + "ms",
                            elapsedMs >= 450 && elapsedMs < 5_000);
                    Assert.assertFalse(client.hasTerminalFailure());
                }
            }
        });
    }

    private static RecordingHandler assertExecDonePastTimeout(QwpQueryClient client, String sql) {
        final long timeoutMs = 100;
        RecordingHandler handler = new RecordingHandler();
        long startNanos = System.nanoTime();
        client.execute(sql, null, handler, false, timeoutMs);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        // Without an overrun the test would pass vacuously.
        Assert.assertTrue("the statement must outlive the timeout, took " + elapsedMs + "ms", elapsedMs > timeoutMs);
        Assert.assertNull("a completed statement must not fail: " + handler.errorMessage, handler.errorMessage);
        Assert.assertTrue("expected EXEC_DONE for: " + sql, handler.isExecDone);
        Assert.assertFalse(client.hasTerminalFailure());
        return handler;
    }

    /**
     * Streams 10M rows to a handler that holds the first batch for a second, past
     * the query's 500ms timeout, and asserts that the timeout ends the query with
     * {@code expectedStatus} after that batch and that the client runs the next
     * query on the same connection.
     * <p>
     * While the handler holds the batch, the client neither reads another frame
     * nor sends CREDIT. So the server, parked on credit or on a full socket, next
     * checks the timeout when the stream resumes: in {@code handleCredit} when
     * {@code initialCredit} is positive, in {@code resumeSend} when it is 0
     * (unbounded). The forced send fragmentation parks the send of the first
     * batch, so the request handler returns before the timeout can trip in it.
     * With {@code hasClientTimeout} the query carries a 500ms timeout under a 60s
     * {@code query.timeout}; without it the query carries none and
     * {@code query.timeout} is 500ms.
     */
    private static void assertTimeoutAfterFirstBatch(long initialCredit, boolean hasClientTimeout, byte expectedStatus) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain _ = startServerWithRetry(
                    PropertyKey.QUERY_TIMEOUT.getEnvVarName(), hasClientTimeout ? "60s" : "500ms",
                    PropertyKey.DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), "4096"
            )) {
                try (QwpQueryClient client = connectClient(initialCredit)) {
                    RecordingHandler handler = new RecordingHandler();
                    handler.holdFirstBatchMs = 1_000;
                    client.execute("SELECT x FROM long_sequence(10_000_000)", null, handler, false,
                            hasClientTimeout ? 500 : 0);

                    Assert.assertEquals("unexpected status of: " + handler.errorMessage,
                            expectedStatus, handler.errorStatus);
                    // The server's own message, with the timeout it applied: the
                    // client's 500ms rather than the 60s query.timeout, or
                    // query.timeout=500ms.
                    TestUtils.assertContains(handler.errorMessage, "timeout, query aborted");
                    TestUtils.assertContains(handler.errorMessage, "timeout=500ms]");
                    Assert.assertFalse("the stream must not complete", handler.isEnded);
                    Assert.assertEquals("the connection must not have been replaced", 0, handler.failoverResetCount);
                    // The first batch arrived, so the timeout tripped on a resume.
                    Assert.assertEquals(1, handler.firstValue);
                    if (initialCredit > 0) {
                        // The CREDIT resume checks the timeout before it sends a batch.
                        Assert.assertEquals(1, handler.batchCount);
                        Assert.assertEquals(QwpEgressUpgradeProcessor.MAX_ROWS_PER_BATCH, handler.rowCount);
                    } else {
                        Assert.assertTrue("rows before the timeout: " + handler.rowCount,
                                handler.rowCount >= QwpEgressUpgradeProcessor.MAX_ROWS_PER_BATCH
                                        && handler.rowCount < 10_000_000);
                    }

                    // The connection stays open and runs the next query.
                    Assert.assertFalse(client.hasTerminalFailure());
                    RecordingHandler next = new RecordingHandler();
                    client.execute("SELECT x FROM long_sequence(3)", next);
                    Assert.assertTrue("the next query must complete: " + next.errorMessage, next.isEnded);
                    Assert.assertEquals(0, next.errorStatus);
                    Assert.assertEquals(3, next.rowCount);
                    Assert.assertEquals(1, next.firstValue);
                    Assert.assertEquals("the connection must not have been replaced", 0, next.failoverResetCount);
                }
            }
        });
    }

    private static QwpQueryClient connectClient() {
        return connectClient(0);
    }

    /**
     * Connects a client whose queries start with {@code initialCredit} bytes of
     * credit; 0 streams them unbounded.
     */
    private static QwpQueryClient connectClient(long initialCredit) {
        QwpQueryClient client = QwpQueryClient.fromConfig(
                "ws::addr=127.0.0.1:" + HTTP_PORT + ";initial_credit=" + initialCredit + ";"
        );
        try {
            client.connect();
        } catch (Throwable th) {
            client.close();
            throw th;
        }
        return client;
    }

    private static final class RecordingHandler implements QwpColumnBatchHandler {
        int batchCount;
        String errorMessage;
        byte errorStatus;
        int failoverResetCount;
        long firstValue = Long.MIN_VALUE;
        long holdFirstBatchMs;
        boolean isEnded;
        boolean isExecDone;
        long rowCount;
        long rowsAffected;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            if (rowCount == 0 && batch.getRowCount() > 0) {
                firstValue = batch.getLongValue(0, 0);
            }
            rowCount += batch.getRowCount();
            batchCount++;
            if (batchCount == 1) {
                Os.sleep(holdFirstBatchMs);
            }
        }

        @Override
        public void onEnd(long totalRows) {
            isEnded = true;
        }

        @Override
        public void onError(byte status, String message) {
            errorStatus = status;
            errorMessage = message;
        }

        @Override
        public void onExecDone(short opType, long rowsAffected) {
            isExecDone = true;
            this.rowsAffected = rowsAffected;
        }

        @Override
        public void onFailoverReset(QwpServerInfo newNode) {
            failoverResetCount++;
        }
    }
}
