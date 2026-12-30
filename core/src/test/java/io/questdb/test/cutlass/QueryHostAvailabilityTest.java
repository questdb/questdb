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

import io.questdb.MessageBus;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.async.PageFrameReduceDispatcher;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.cutlass.SqlConnectionFiberTask;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.continuation.Fiber;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.http.TestHttpClient;
import io.questdb.test.cutlass.qwp.QwpWireTestFixtures;
import io.questdb.test.mp.QueryDispatchGate;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.PGStatement;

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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class QueryHostAvailabilityTest extends AbstractBootstrapTest {
    private static final String INSERT = "insert into host_loss values (42)";
    private static final String MESSAGE = "query host unavailable";

    @Test
    public void testBatchOverridesAndHintOnLegacyDefaultServer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startWithEnvVariables(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "legacy",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_PG_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_DEBUG_ENABLE_TEST_FACTORIES", "true",
                    "QDB_METRICS_ENABLED", "true"
            );
                 HttpClient http = HttpClient.newHttpClient();
                 Connection pgLegacySimple = connectPg(server, "simple", "legacy");
                 Connection pgLegacyExtended = connectPg(server, "extended", "legacy");
                 Connection pgBatchSimple = connectPg(server, "simple", "batch");
                 Connection pgBatchExtended = connectPg(server, "extended", "batch");
                 QwpQueryClient qwp = QwpQueryClient.newPlainText("127.0.0.1", server.getHttpServerPort())) {
                qwp.connect();
                final int rowCount = 40_000;
                final int bucketCount = 8;
                server.getEngine().execute(
                        "CREATE TABLE batch_hint_src AS ("
                                + "SELECT x, ('k' || (x % " + bucketCount + "))::SYMBOL k, timestamp_sequence(0, 1_000_000) ts "
                                + "FROM long_sequence(" + rowCount + ")"
                                + ") TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL"
                );
                final long[] counts = new long[bucketCount];
                final long[] sums = new long[bucketCount];
                for (long x = 1; x <= rowCount; x++) {
                    final int bucket = (int) (x % bucketCount);
                    counts[bucket]++;
                    sums[bucket] += x;
                }
                final String expectedJson = formatExpectedJson(counts, sums);
                final String expectedCsv = formatExpectedCsv(counts, sums);
                final String expectedRows = formatExpectedRows(counts, sums);

                final var queryRuntime = server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();
                final String plainGroupBy = "SELECT k, count() c, sum(x) s FROM batch_hint_src GROUP BY k ORDER BY k";
                final String hintGroupBy = "SELECT /*+ query_engine(batch) */ k, count() c, sum(x) s FROM batch_hint_src GROUP BY k ORDER BY k";

                // 1. Explicit ?query_engine=batch on HTTP /exec and /exp runs on BATCH and mounts on queryHost.
                long mountsBefore = queryRuntime.getMountCount();
                var execBatch = http(http, server, "/exec", plainGroupBy, "batch");
                Assert.assertEquals(execBatch.body(), 200, execBatch.statusCode());
                TestUtils.assertContains(execBatch.body(), expectedJson);
                Assert.assertTrue(queryRuntime.getMountCount() > mountsBefore);

                mountsBefore = queryRuntime.getMountCount();
                var expBatch = http(http, server, "/exp", plainGroupBy, "batch");
                Assert.assertEquals(expBatch.body(), 200, expBatch.statusCode());
                Assert.assertEquals(expectedCsv, expBatch.body());
                Assert.assertTrue(queryRuntime.getMountCount() > mountsBefore);

                // 2. Explicit -c query_engine=batch on PGWire simple and extended runs on BATCH and mounts on queryHost.
                for (Connection conn : new Connection[]{pgBatchSimple, pgBatchExtended}) {
                    mountsBefore = queryRuntime.getMountCount();
                    Assert.assertEquals(expectedRows, pgGroupByRows(conn, plainGroupBy));
                    Assert.assertTrue(queryRuntime.getMountCount() > mountsBefore);
                    TestUtils.assertContains(pgExplain(conn, "EXPLAIN " + plainGroupBy), "Table Scan");
                }

                // 3. /*+ query_engine(batch) */ hint on LEGACY-default HTTP /exec, /exp, PGWire, and QWP.
                var execHint = httpNoEngine(http, server, "/exec", hintGroupBy);
                Assert.assertEquals(execHint.body(), 200, execHint.statusCode());
                TestUtils.assertContains(execHint.body(), expectedJson);
                TestUtils.assertContains(httpNoEngine(http, server, "/exec", "EXPLAIN " + hintGroupBy).body(), "Table Scan");

                var expHint = httpNoEngine(http, server, "/exp", hintGroupBy);
                Assert.assertEquals(expHint.body(), 200, expHint.statusCode());
                Assert.assertEquals(expectedCsv, expHint.body());

                for (Connection conn : new Connection[]{pgLegacySimple, pgLegacyExtended}) {
                    Assert.assertEquals(expectedRows, pgGroupByRows(conn, hintGroupBy));
                    TestUtils.assertContains(pgExplain(conn, "EXPLAIN " + hintGroupBy), "Table Scan");
                }

                // Repeated Bind/Execute of a prepared /*+ query_engine(batch) */ statement on a LEGACY-default
                // PGWire connection routes directly onto queryHost using the compiled factory engine.
                try (PreparedStatement ps = pgLegacyExtended.prepareStatement(hintGroupBy)) {
                    ps.unwrap(PGStatement.class).setPrepareThreshold(1);
                    for (int run = 0; run < 3; run++) {
                        mountsBefore = queryRuntime.getMountCount();
                        final StringSink actual = new StringSink();
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                actual.put(rs.getString(1)).put(',').put(rs.getLong(2)).put(',').put(rs.getLong(3)).put('\n');
                            }
                        }
                        Assert.assertEquals(expectedRows, actual.toString());
                        Assert.assertTrue("PGWire batch hint run " + run + " did not mount on queryHost", queryRuntime.getMountCount() > mountsBefore);
                    }
                }

                Assert.assertEquals(expectedRows, qwpGroupByRows(qwp, hintGroupBy));

                // 4. Prove /*+ query_engine(batch) */ on a LEGACY-default server actually fans out across parallel
                //    workers on sharedPoolQuery from HTTP /exec, PGWire, and QWP (QueryTaskGroup !isOwnerOnRuntime).
                final String[] channels = new String[]{"http", "pg", "qwp"};
                for (int channelIdx = 0; channelIdx < channels.length; channelIdx++) {
                    final String channel = channels[channelIdx];
                    // Distinct predicate per channel so HTTP and QWP do not share a cached TestLatchFunction
                    // that captured the previous iteration's Callback at compile time.
                    final String parallelHintScan = "SELECT /*+ query_engine(batch) */ x FROM batch_hint_src "
                            + "WHERE test_latched_counter() AND x % 10_000 = 0 AND " + (channelIdx + 1) + " = " + (channelIdx + 1)
                            + " ORDER BY x";
                    final AtomicReference<Thread> firstThread = new AtomicReference<>();
                    final CountDownLatch peerObserved = new CountDownLatch(1);
                    final AtomicBoolean isPeerLate = new AtomicBoolean();
                    final AtomicInteger batchSeen = new AtomicInteger();
                    final AtomicInteger legacySeen = new AtomicInteger();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean canReadAhead() {
                            return true;
                        }

                        @Override
                        public boolean onGet(Record record, int count) {
                            (record instanceof BatchRecord ? batchSeen : legacySeen).incrementAndGet();
                            final Thread current = Thread.currentThread();
                            if (firstThread.compareAndSet(null, current)) {
                                try {
                                    isPeerLate.set(!peerObserved.await(15, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    throw new AssertionError(e);
                                }
                            } else if (current != firstThread.get()) {
                                peerObserved.countDown();
                            }
                            return true;
                        }
                    });
                    try {
                        switch (channel) {
                            case "http" -> {
                                var resp = httpNoEngine(http, server, "/exec", parallelHintScan);
                                Assert.assertEquals(resp.body(), 200, resp.statusCode());
                                TestUtils.assertContains(resp.body(), "\"dataset\":[[10000],[20000],[30000],[40000]]");
                            }
                            case "pg" -> {
                                try (Statement s = pgLegacyExtended.createStatement();
                                     ResultSet rs = s.executeQuery(parallelHintScan)) {
                                    for (long expected = 10_000; expected <= 40_000; expected += 10_000) {
                                        Assert.assertTrue(rs.next());
                                        Assert.assertEquals(expected, rs.getLong(1));
                                    }
                                    Assert.assertFalse(rs.next());
                                }
                            }
                            case "qwp" ->
                                    Assert.assertEquals("10000\n20000\n30000\n40000\n", qwpLongOutcome(qwp, parallelHintScan));
                            default -> throw new AssertionError(channel);
                        }
                        Assert.assertFalse(channel + ": batch hint did not execute in parallel", isPeerLate.get());
                        Assert.assertTrue(channel + ": expected BatchRecord rows", batchSeen.get() > 0);
                        Assert.assertEquals(channel + ": unexpected LEGACY rows", 0, legacySeen.get());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
        });
    }

    @Test
    public void testKeepAliveAndQwpReturnToHomeRuntimeAfterBatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startWithEnvVariables(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "legacy",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_PG_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_CAIRO_SQL_PAGE_FRAME_MAX_ROWS", "1000",
                    "QDB_DEBUG_ENABLE_TEST_FACTORIES", "true",
                    "QDB_METRICS_ENABLED", "true"
            );
                 TestHttpClient keepAliveHttp = new TestHttpClient();
                 QwpQueryClient qwp = QwpQueryClient.fromConfig(
                         "ws::addr=127.0.0.1:" + server.getHttpServerPort() + ";max_batch_rows=128;"
                 ).withInitialCredit(1)) {
                keepAliveHttp.setKeepConnection(true);
                qwp.connect();
                final int rowCount = 60_000;
                final int bucketCount = 8;
                server.getEngine().execute(
                        "CREATE TABLE keepalive_par AS ("
                                + "SELECT x, ('k' || (x % " + bucketCount + "))::SYMBOL k, timestamp_sequence(0, 1_000_000) ts "
                                + "FROM long_sequence(" + rowCount + ")"
                                + ") TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL"
                );
                final long[] counts = new long[bucketCount];
                final long[] sums = new long[bucketCount];
                final long[] sumsPlusOne = new long[bucketCount];
                for (long x = 1; x <= rowCount; x++) {
                    final int bucket = (int) (x % bucketCount);
                    counts[bucket]++;
                    sums[bucket] += x;
                    sumsPlusOne[bucket] += x + 1;
                }
                final String expectedAsyncJson = formatExpectedJson(counts, sumsPlusOne);
                final String expectedAsyncCsv = formatExpectedCsv(counts, sumsPlusOne);
                final String expectedAsyncRows = formatExpectedRows(counts, sumsPlusOne);
                final String expectedVecJson = formatExpectedJson(counts, sums);
                final String expectedVecCsv = formatExpectedCsv(counts, sums);
                final String expectedVecRows = formatExpectedRows(counts, sums);

                final String batchSql = "SELECT count() FROM keepalive_par";
                final String asyncGroupBySql = "SELECT k, count() c, sum(x + 1) s FROM keepalive_par WHERE x > 0 GROUP BY k ORDER BY k";
                final String vectorGroupBySql = "SELECT k, count() c, sum(x) s FROM keepalive_par GROUP BY k ORDER BY k";

                final MessageBus bus = server.getEngine().getMessageBus();
                final var queryRuntime = server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();
                final var unorderedPubSeq = bus.getUnorderedPageFrameReducePubSeq();
                final var vectorPubSeq = bus.getVectorAggregatePubSeq();

                // 1. HTTP keep-alive (/exec and /exp): a BATCH request followed immediately on the same
                //    keep-alive connection by LEGACY parallel GROUP BY queries must return to the HTTP
                //    home runtime so LEGACY fans out instead of running single-threaded on queryHost.
                final Utf8StringSink out = new Utf8StringSink();
                for (String path : new String[]{"/exec", "/exp"}) {
                    long mountsBefore = queryRuntime.getMountCount();
                    keepAliveGet(keepAliveHttp, server.getHttpServerPort(), path, batchSql, "batch", out);
                    Assert.assertTrue(path + " BATCH request did not mount on queryHost", queryRuntime.getMountCount() > mountsBefore);

                    long pubBefore = unorderedPubSeq.current();
                    final String legacyBody = keepAliveGet(keepAliveHttp, server.getHttpServerPort(), path, asyncGroupBySql, "legacy", out);
                    if (path.equals("/exec")) {
                        TestUtils.assertContains(legacyBody, expectedAsyncJson);
                    } else {
                        Assert.assertEquals(expectedAsyncCsv, legacyBody);
                    }
                    Assert.assertTrue(path + " keep-alive follow-up LEGACY async group by did not fan out", unorderedPubSeq.current() > pubBefore);

                    // Repeat BATCH -> default (no query_engine param) LEGACY vectorized GROUP BY on the same socket.
                    mountsBefore = queryRuntime.getMountCount();
                    keepAliveGet(keepAliveHttp, server.getHttpServerPort(), path, batchSql, "batch", out);
                    Assert.assertTrue(path + " second BATCH request did not mount on queryHost", queryRuntime.getMountCount() > mountsBefore);

                    long vecBefore = vectorPubSeq.current();
                    final String defaultBody = keepAliveGet(keepAliveHttp, server.getHttpServerPort(), path, vectorGroupBySql, null, out);
                    if (path.equals("/exec")) {
                        TestUtils.assertContains(defaultBody, expectedVecJson);
                    } else {
                        Assert.assertEquals(expectedVecCsv, defaultBody);
                    }
                    Assert.assertTrue(path + " keep-alive follow-up LEGACY vectorized group by did not fan out", vectorPubSeq.current() > vecBefore);
                }

                // 2. QWP WebSocket: a /*+ query_engine(batch) */ query with credit pause migrates the
                //    connection onto queryHost in resumeStreaming(). Subsequent plain LEGACY queries on
                //    the same WebSocket must return to the HTTP home runtime and fan out in parallel.
                final var qwpMetrics = server.getEngine().getMetrics().qwpEgressMetrics();
                final long suspensionsBefore = qwpMetrics.creditSuspensionsCount();
                long mountsBefore = queryRuntime.getMountCount();
                final long[] batchStreamCount = {0};
                qwp.execute("SELECT /*+ query_engine(batch) */ x FROM keepalive_par WHERE x <= 512", new QwpColumnBatchHandler() {
                    @Override
                    public void onBatch(QwpColumnBatch batch) {
                        batchStreamCount[0] += batch.getRowCount();
                    }

                    @Override
                    public void onEnd(long totalRows) {
                        Assert.assertEquals(512, totalRows);
                    }

                    @Override
                    public void onError(byte status, String message) {
                        Assert.fail("QWP batch hint stream failed: " + message);
                    }
                });
                Assert.assertEquals(512, batchStreamCount[0]);
                Assert.assertTrue("expected QWP batch hint stream to suspend on credit", qwpMetrics.creditSuspensionsCount() > suspensionsBefore);
                Assert.assertTrue("expected QWP batch hint stream to migrate onto queryHost", queryRuntime.getMountCount() > mountsBefore);

                long pubBefore = unorderedPubSeq.current();
                Assert.assertEquals(expectedAsyncRows, qwpGroupByRows(qwp, asyncGroupBySql));
                Assert.assertTrue("QWP follow-up LEGACY async group by did not fan out", unorderedPubSeq.current() > pubBefore);

                long vecBefore = vectorPubSeq.current();
                Assert.assertEquals(expectedVecRows, qwpGroupByRows(qwp, vectorGroupBySql));
                Assert.assertTrue("QWP follow-up LEGACY vectorized group by did not fan out", vectorPubSeq.current() > vecBefore);

                // 3. Raw QWP WebSocket: a /*+ query_engine(batch) */ stream suspends on credit, resumes on
                //    queryHost when credit arrives, and a follow-up plain LEGACY query on the same socket
                //    returns to the HTTP home runtime and fans out in parallel.
                try (Socket raw = new Socket("127.0.0.1", server.getHttpServerPort())) {
                    raw.setSoTimeout(15_000);
                    QwpWireTestFixtures.performReadHandshake(raw);
                    until(raw, QwpEgressMsgKind.SERVER_INFO);
                    final long suspBefore = qwpMetrics.creditSuspensionsCount();
                    final long rawMountsBefore = queryRuntime.getMountCount();
                    raw.getOutputStream().write(QwpWireTestFixtures.maskedFrame(
                            WebSocketOpcode.BINARY,
                            QwpWireTestFixtures.buildQueryRequest(100, "SELECT /*+ query_engine(batch) */ x FROM keepalive_par", 1)
                    ));
                    raw.getOutputStream().flush();
                    Assert.assertEquals(100, requestId(until(raw, QwpEgressMsgKind.RESULT_BATCH)));
                    TestUtils.assertEventually(() -> Assert.assertTrue(qwpMetrics.creditSuspensionsCount() > suspBefore));
                    raw.getOutputStream().write(QwpWireTestFixtures.maskedFrame(
                            WebSocketOpcode.BINARY,
                            QwpWireTestFixtures.buildCreditFrame(100, 1024 * 1024)
                    ));
                    raw.getOutputStream().flush();
                    Assert.assertEquals(100, requestId(untilAnyBatchesThenEnd(raw, 100)));
                    Assert.assertTrue("raw QWP batch hint stream did not migrate onto queryHost", queryRuntime.getMountCount() > rawMountsBefore);

                    pubBefore = unorderedPubSeq.current();
                    qwp(raw, 101, asyncGroupBySql);
                    Assert.assertEquals(101, requestId(untilAnyBatchesThenEnd(raw, 101)));
                    Assert.assertTrue("raw QWP follow-up LEGACY async group by did not fan out", unorderedPubSeq.current() > pubBefore);

                    // 4. Deterministic pipelined QWP test: while a /*+ query_engine(batch) */ stream is
                    //    actively mounted on queryHost (after credit resumption), queue the next LEGACY
                    //    QUERY_REQUEST in the socket buffer before the batch stream completes so the
                    //    post-send serveNextRequests() turn sees it immediately without re-arming READ.
                    final CountDownLatch qwpOnQueryHost = new CountDownLatch(1);
                    final CountDownLatch releaseQwpBatch = new CountDownLatch(1);
                    final AtomicBoolean isQwpHeldOnQueryHost = new AtomicBoolean();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record record, int count) {
                            if (queryRuntime.isCurrentFiberOwned() && isQwpHeldOnQueryHost.compareAndSet(false, true)) {
                                qwpOnQueryHost.countDown();
                                try {
                                    Assert.assertTrue(releaseQwpBatch.await(15, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    throw new AssertionError(e);
                                }
                            }
                            return true;
                        }
                    });
                    try {
                        final long suspBeforePipelined = qwpMetrics.creditSuspensionsCount();
                        raw.getOutputStream().write(QwpWireTestFixtures.maskedFrame(
                                WebSocketOpcode.BINARY,
                                QwpWireTestFixtures.buildQueryRequest(
                                        102,
                                        "SELECT /*+ query_engine(batch) */ x FROM keepalive_par WHERE test_latched_counter()",
                                        1
                                )
                        ));
                        raw.getOutputStream().flush();
                        Assert.assertEquals(102, requestId(until(raw, QwpEgressMsgKind.RESULT_BATCH)));
                        TestUtils.assertEventually(() -> Assert.assertTrue(qwpMetrics.creditSuspensionsCount() > suspBeforePipelined));

                        raw.getOutputStream().write(QwpWireTestFixtures.maskedFrame(
                                WebSocketOpcode.BINARY,
                                QwpWireTestFixtures.buildCreditFrame(102, 1024 * 1024)
                        ));
                        raw.getOutputStream().flush();
                        Assert.assertTrue("QWP batch stream did not mount on queryHost after credit", qwpOnQueryHost.await(15, TimeUnit.SECONDS));

                        pubBefore = unorderedPubSeq.current();
                        qwp(raw, 103, asyncGroupBySql);
                        releaseQwpBatch.countDown();

                        Assert.assertEquals(102, requestId(untilAnyBatchesThenEnd(raw, 102)));
                        Assert.assertEquals(103, requestId(untilAnyBatchesThenEnd(raw, 103)));
                        Assert.assertTrue("pipelined QWP follow-up LEGACY async group by did not fan out", unorderedPubSeq.current() > pubBefore);
                    } finally {
                        releaseQwpBatch.countDown();
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }

                // 5. Deterministic pipelined HTTP keep-alive (/exec and /exp): hold Request 1 (BATCH)
                //    while mounted on queryHost, write Request 2 (LEGACY parallel GROUP BY) onto the
                //    same raw TCP socket before releasing Request 1 so Request 2 is already buffered
                //    when handleClientSend() enters serveNextRequests() on queryHost.
                for (String path : new String[]{"/exec", "/exp"}) {
                    final CountDownLatch httpOnQueryHost = new CountDownLatch(1);
                    final CountDownLatch releaseHttpBatch = new CountDownLatch(1);
                    final AtomicBoolean isHttpHeldOnQueryHost = new AtomicBoolean();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record record, int count) {
                            if (queryRuntime.isCurrentFiberOwned() && isHttpHeldOnQueryHost.compareAndSet(false, true)) {
                                httpOnQueryHost.countDown();
                                try {
                                    Assert.assertTrue(releaseHttpBatch.await(15, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    throw new AssertionError(e);
                                }
                            }
                            return true;
                        }
                    });
                    try (Socket rawHttp = new Socket("127.0.0.1", server.getHttpServerPort())) {
                        rawHttp.setSoTimeout(15_000);
                        final String req1 = "GET " + path + "?query="
                                + URLEncoder.encode(
                                "SELECT x FROM long_sequence(1) WHERE test_latched_counter() AND '" + path + "' = '" + path + "'",
                                StandardCharsets.UTF_8
                        )
                                + "&query_engine=batch HTTP/1.1\r\nHost: localhost\r\n\r\n";
                        final String req2 = "GET " + path + "?query="
                                + URLEncoder.encode(asyncGroupBySql, StandardCharsets.UTF_8)
                                + "&query_engine=legacy HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
                        rawHttp.getOutputStream().write(req1.getBytes(StandardCharsets.UTF_8));
                        rawHttp.getOutputStream().flush();
                        Assert.assertTrue(path + " BATCH request did not mount on queryHost", httpOnQueryHost.await(15, TimeUnit.SECONDS));

                        long pubBeforePipelined = unorderedPubSeq.current();
                        rawHttp.getOutputStream().write(req2.getBytes(StandardCharsets.UTF_8));
                        rawHttp.getOutputStream().flush();
                        releaseHttpBatch.countDown();

                        final String responses = new String(rawHttp.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                        if (path.equals("/exec")) {
                            TestUtils.assertContains(responses, expectedAsyncJson);
                        } else {
                            TestUtils.assertContains(responses, expectedAsyncCsv);
                        }
                        Assert.assertTrue(
                                path + " pipelined keep-alive follow-up LEGACY async group by did not fan out",
                                unorderedPubSeq.current() > pubBeforePipelined
                        );
                    } finally {
                        releaseHttpBatch.countDown();
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
        });
    }

    @Test
    public void testLegacyHintErrorsAndCacheEvictionOnBatchDefaultServer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startWithEnvVariables(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "batch",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_ENABLED", "false",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_HTTP_QUERY_CACHE_ENABLED", "true",
                    "QDB_METRICS_ENABLED", "true"
            );
                 TestHttpClient keepAliveHttp = new TestHttpClient()) {
                keepAliveHttp.setKeepConnection(true);
                final var engine = server.getEngine();
                engine.execute("CREATE TABLE hint_err_src (s STRING, n INT)");
                final var jsonMetrics = engine.getMetrics().jsonQueryMetrics();
                final var healthMetrics = engine.getMetrics().healthMetrics();
                final Utf8StringSink out = new Utf8StringSink();

                // Both queries fail on row 1 inside resumeSend() after returning from queryHost to the HTTP
                // home runtime, before any response header bytes are written:
                // 0: ImplicitCastException ("inconvertible value")
                // 1: non-cacheable CairoException ("arrays have different shapes")
                final String[] sqls = {
                        "SELECT /*+ query_engine(legacy) */ count() c FROM hint_err_src WHERE s::decimal(4,1) > 0",
                        "SELECT /*+ query_engine(legacy) */ count() c FROM hint_err_src WHERE dot_product(ARRAY[1.0, 2.0], CASE WHEN n > 0 THEN ARRAY[1.0, 2.0] ELSE ARRAY[1.0] END) > 0"
                };
                final String[] expectedErrors = {
                        "inconvertible value",
                        "arrays have different shapes"
                };
                final String[] badRows = {
                        "INSERT INTO hint_err_src VALUES ('abc', 1)",
                        "INSERT INTO hint_err_src VALUES ('1', 0)"
                };

                for (int i = 0; i < sqls.length; i++) {
                    final String sql = sqls[i];
                    final String expectedError = expectedErrors[i];

                    // 1. /exec: cache the plan on valid data, then fail twice on bad data -> HTTP 400 JSON
                    //    (not disconnect) and SelectCache eviction (first fail hits cache, second misses).
                    engine.execute("TRUNCATE TABLE hint_err_src");
                    engine.execute("INSERT INTO hint_err_src VALUES ('1', 1)");
                    long hits = jsonMetrics.cacheHitCounter().getValue();
                    long misses = jsonMetrics.cacheMissCounter().getValue();

                    Assert.assertEquals("200", keepAliveGetStatus(keepAliveHttp, server.getHttpServerPort(), "/exec", sql, null, out));
                    TestUtils.assertContains(out.toString(), "\"dataset\":[[1]]");
                    Assert.assertEquals(misses + 1, jsonMetrics.cacheMissCounter().getValue());

                    Assert.assertEquals("200", keepAliveGetStatus(keepAliveHttp, server.getHttpServerPort(), "/exec", sql, null, out));
                    TestUtils.assertContains(out.toString(), "\"dataset\":[[1]]");
                    Assert.assertEquals(hits + 1, jsonMetrics.cacheHitCounter().getValue());

                    engine.execute("TRUNCATE TABLE hint_err_src");
                    engine.execute(badRows[i]);

                    for (int attempt = 0; attempt < 2; attempt++) {
                        Assert.assertEquals("400", keepAliveGetStatus(keepAliveHttp, server.getHttpServerPort(), "/exec", sql, null, out));
                        TestUtils.assertContains(out.toString(), expectedError);
                    }
                    Assert.assertEquals("failed /exec legacy hint must evict cached plan", hits + 2, jsonMetrics.cacheHitCounter().getValue());
                    Assert.assertEquals("second failed /exec legacy hint must recompile after eviction", misses + 2, jsonMetrics.cacheMissCounter().getValue());

                    // 2. /exp: cache the plan on valid data, then fail twice on bad data -> HTTP 400 JSON
                    //    (not disconnect), keep-alive stays healthy, and shared SelectCache evicts the
                    //    failed plan (first /exp fail hits cache, second /exp fail misses cache).
                    engine.execute("TRUNCATE TABLE hint_err_src");
                    engine.execute("INSERT INTO hint_err_src VALUES ('1', 1)");
                    hits = jsonMetrics.cacheHitCounter().getValue();
                    misses = jsonMetrics.cacheMissCounter().getValue();
                    Assert.assertEquals("200", keepAliveGetStatus(keepAliveHttp, server.getHttpServerPort(), "/exp", sql, null, out));
                    Assert.assertEquals(misses + 1, jsonMetrics.cacheMissCounter().getValue());

                    engine.execute("TRUNCATE TABLE hint_err_src");
                    engine.execute(badRows[i]);

                    for (int attempt = 0; attempt < 2; attempt++) {
                        Assert.assertEquals("400", keepAliveGetStatus(keepAliveHttp, server.getHttpServerPort(), "/exp", sql, null, out));
                        TestUtils.assertContains(out.toString(), expectedError);
                    }
                    Assert.assertEquals("first failed /exp legacy hint must hit cached plan", hits + 1, jsonMetrics.cacheHitCounter().getValue());
                    Assert.assertEquals("second failed /exp legacy hint must recompile after eviction", misses + 2, jsonMetrics.cacheMissCounter().getValue());

                    // Keep-alive socket remains usable after the /exp 400 errors.
                    Assert.assertEquals("200", keepAliveGetStatus(keepAliveHttp, server.getHttpServerPort(), "/exp", "SELECT 42", null, out));
                    TestUtils.assertContains(out.toString(), "42");
                }

                Assert.assertEquals("expected zero unhandled errors", 0, healthMetrics.unhandledErrorsCount());
            }
        });
    }

    @Test
    public void testLegacyHintOnBatchDefaultServer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicInteger connectionHandoffs = new AtomicInteger();
            try (TestServerMain server = new TestServerMain(newBootstrapWithEnvVariables(root, Map.of(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "batch",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_PG_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_CAIRO_SQL_PAGE_FRAME_MAX_ROWS", "1000",
                    "QDB_METRICS_ENABLED", "true"
            )))) {
                QueryDispatchGate.install(server, request -> {
                    if (request.getTask() instanceof SqlConnectionFiberTask<?>) {
                        connectionHandoffs.incrementAndGet();
                    }
                    return false;
                });
                server.start();
                try (HttpClient http = HttpClient.newHttpClient();
                     Connection pgSimple = connectPgDefault(server, "simple");
                     Connection pgExtended = connectPgDefault(server, "extended");
                     QwpQueryClient qwp = QwpQueryClient.newPlainText("127.0.0.1", server.getHttpServerPort())) {
                    qwp.connect();
                    final int rowCount = 40_000;
                    final int bucketCount = 8;
                    server.getEngine().execute(
                            "CREATE TABLE legacy_hint_src AS ("
                                    + "SELECT x, ('k' || (x % " + bucketCount + "))::SYMBOL k, timestamp_sequence(0, 1_000_000) ts "
                                    + "FROM long_sequence(" + rowCount + ")"
                                    + ") TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL"
                    );
                    final long[] counts = new long[bucketCount];
                    final long[] sums = new long[bucketCount];
                    final long[] sumsPlusOne = new long[bucketCount];
                    for (long x = 1; x <= rowCount; x++) {
                        final int bucket = (int) (x % bucketCount);
                        counts[bucket]++;
                        sums[bucket] += x;
                        sumsPlusOne[bucket] += x + 1;
                    }
                    final String expectedJson = formatExpectedJson(counts, sumsPlusOne);
                    final String expectedCsv = formatExpectedCsv(counts, sumsPlusOne);
                    final String expectedRows = formatExpectedRows(counts, sumsPlusOne);
                    final String expectedVecJson = formatExpectedJson(counts, sums);
                    final String expectedVecCsv = formatExpectedCsv(counts, sums);
                    final String expectedVecRows = formatExpectedRows(counts, sums);
                    final String legacyHintSql = "SELECT /*+ query_engine(legacy) */ k, count() c, sum(x + 1) s "
                            + "FROM legacy_hint_src WHERE x > 0 GROUP BY k ORDER BY k";
                    final String legacyHintVecSql = "SELECT /*+ query_engine(legacy) */ k, count() c, sum(x) s "
                            + "FROM legacy_hint_src GROUP BY k ORDER BY k";

                    final MessageBus bus = server.getEngine().getMessageBus();
                    final var unorderedPubSeq = bus.getUnorderedPageFrameReducePubSeq();
                    final var vectorPubSeq = bus.getVectorAggregatePubSeq();

                    // HTTP /exec, /exp, and QWP return compiled LEGACY cursors off queryHost back to the HTTP
                    // home runtime before execution, so /*+ query_engine(legacy) */ fans out in parallel on all
                    // three HTTP-hosted protocols even on a BATCH-default server.
                    long pubBefore = unorderedPubSeq.current();
                    var execResp = httpNoEngine(http, server, "/exec", legacyHintSql);
                    Assert.assertEquals(execResp.body(), 200, execResp.statusCode());
                    TestUtils.assertContains(execResp.body(), expectedJson);
                    Assert.assertTrue("HTTP /exec legacy hint async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);
                    TestUtils.assertContains(httpNoEngine(http, server, "/exec", "EXPLAIN " + legacyHintSql).body(), "Group By workers: 2");

                    long vecBefore = vectorPubSeq.current();
                    var execVecResp = httpNoEngine(http, server, "/exec", legacyHintVecSql);
                    Assert.assertEquals(execVecResp.body(), 200, execVecResp.statusCode());
                    TestUtils.assertContains(execVecResp.body(), expectedVecJson);
                    Assert.assertTrue("HTTP /exec legacy hint vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);

                    pubBefore = unorderedPubSeq.current();
                    var expResp = httpNoEngine(http, server, "/exp", legacyHintSql);
                    Assert.assertEquals(expResp.body(), 200, expResp.statusCode());
                    Assert.assertEquals(expectedCsv, expResp.body());
                    Assert.assertTrue("HTTP /exp legacy hint async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    vecBefore = vectorPubSeq.current();
                    var expVecResp = httpNoEngine(http, server, "/exp", legacyHintVecSql);
                    Assert.assertEquals(expVecResp.body(), 200, expVecResp.statusCode());
                    Assert.assertEquals(expectedVecCsv, expVecResp.body());
                    Assert.assertTrue("HTTP /exp legacy hint vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);

                    pubBefore = unorderedPubSeq.current();
                    Assert.assertEquals(expectedRows, qwpGroupByRows(qwp, legacyHintSql));
                    Assert.assertTrue("QWP legacy hint async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    vecBefore = vectorPubSeq.current();
                    Assert.assertEquals(expectedVecRows, qwpGroupByRows(qwp, legacyHintVecSql));
                    Assert.assertTrue("QWP legacy hint vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);

                    // QWP row window (skipRows + maxRows) with /*+ query_engine(legacy) */ defers skipRowWindowStart()
                    // until after returning to the HTTP home runtime, preserving both exact window rows and fan-out.
                    pubBefore = unorderedPubSeq.current();
                    final StringSink windowRows = new StringSink();
                    qwp.execute(legacyHintSql, new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                                windowRows.put(batch.getString(0, row)).put(',')
                                        .put(batch.getLongValue(1, row)).put(',')
                                        .put(batch.getLongValue(2, row)).put('\n');
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                            Assert.assertEquals(3, totalRows);
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("QWP windowed legacy hint failed: " + message);
                        }
                    }, new QwpQueryOptions().skipRows(2).maxRows(3));
                    final StringSink expectedWindow = new StringSink();
                    for (int k = 2; k < 5; k++) {
                        expectedWindow.put('k').put(k).put(',').put(counts[k]).put(',').put(sumsPlusOne[k]).put('\n');
                    }
                    Assert.assertEquals(expectedWindow.toString(), windowRows.toString());
                    Assert.assertTrue("QWP windowed legacy hint did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    // PGWire returns /*+ query_engine(legacy) */ cursors off queryHost directly to the PG home
                    // runtime before execution, so simple and extended PG queries fan out in parallel.
                    pubBefore = unorderedPubSeq.current();
                    Assert.assertEquals(expectedRows, pgGroupByRows(pgSimple, legacyHintSql));
                    Assert.assertTrue("PGWire simple legacy hint did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    try (PreparedStatement ps = pgExtended.prepareStatement(legacyHintSql)) {
                        ps.unwrap(PGStatement.class).setPrepareThreshold(1);
                        for (int run = 0; run < 3; run++) {
                            // After run 0 prepares the named statement, subsequent Bind/Execute calls route
                            // directly to LEGACY on the PG worker pool without handing the connection to queryHost.
                            final int handoffsBefore = connectionHandoffs.get();
                            pubBefore = unorderedPubSeq.current();
                            final StringSink actual = new StringSink();
                            try (ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    actual.put(rs.getString(1)).put(',').put(rs.getLong(2)).put(',').put(rs.getLong(3)).put('\n');
                                }
                            }
                            Assert.assertEquals(expectedRows, actual.toString());
                            Assert.assertTrue("PGWire extended legacy hint run " + run + " did not publish parallel frames", unorderedPubSeq.current() > pubBefore);
                            if (run >= 1) {
                                Assert.assertEquals(
                                        "PGWire repeated Bind/Execute of legacy-hinted statement should not hand off connection to queryHost",
                                        handoffsBefore,
                                        connectionHandoffs.get()
                                );
                            }
                        }
                    }

                    // Empty statement over extended PGWire must not leave stale unnamedStatementQueryEngine state.
                    try (Statement emptyStmt = pgExtended.createStatement()) {
                        Assert.assertFalse(emptyStmt.execute(""));
                    }

                    // Mixed multi-statement PGWire scripts transition cleanly between BATCH on queryHost and
                    // LEGACY on the PG worker pool in both orders without losing parallel fan-out.
                    final String batchGroupBySql = "SELECT /*+ query_engine(batch) */ k, count() c, sum(x + 1) s "
                            + "FROM legacy_hint_src WHERE x > 0 GROUP BY k ORDER BY k";
                    try (Statement stmt = pgSimple.createStatement()) {
                        pubBefore = unorderedPubSeq.current();
                        Assert.assertTrue(stmt.execute("SELECT /*+ query_engine(batch) */ count() FROM legacy_hint_src; " + legacyHintSql));
                        try (ResultSet rs1 = stmt.getResultSet()) {
                            Assert.assertTrue(rs1.next());
                            Assert.assertEquals(rowCount, rs1.getLong(1));
                            Assert.assertFalse(rs1.next());
                        }
                        Assert.assertTrue(stmt.getMoreResults());
                        final StringSink actualSecond = new StringSink();
                        try (ResultSet rs2 = stmt.getResultSet()) {
                            while (rs2.next()) {
                                actualSecond.put(rs2.getString(1)).put(',').put(rs2.getLong(2)).put(',').put(rs2.getLong(3)).put('\n');
                            }
                        }
                        Assert.assertEquals(expectedRows, actualSecond.toString());
                        Assert.assertTrue("PGWire mixed batch->legacy script did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                        Assert.assertTrue(stmt.execute("SELECT /*+ query_engine(legacy) */ count() FROM legacy_hint_src; " + batchGroupBySql));
                        try (ResultSet rs1 = stmt.getResultSet()) {
                            Assert.assertTrue(rs1.next());
                            Assert.assertEquals(rowCount, rs1.getLong(1));
                            Assert.assertFalse(rs1.next());
                        }
                        Assert.assertTrue(stmt.getMoreResults());
                        final StringSink actualBatch = new StringSink();
                        try (ResultSet rs2 = stmt.getResultSet()) {
                            while (rs2.next()) {
                                actualBatch.put(rs2.getString(1)).put(',').put(rs2.getLong(2)).put(',').put(rs2.getLong(3)).put('\n');
                            }
                        }
                        Assert.assertEquals(expectedRows, actualBatch.toString());
                    }
                }
            }
        });
    }

    @Test
    public void testLegacyParallelQueriesFanOutAcrossAllProtocols() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicInteger connectionHandoffs = new AtomicInteger();
            final AtomicInteger nonConnectionDispatches = new AtomicInteger();
            try (TestServerMain server = new TestServerMain(newBootstrapWithEnvVariables(root, Map.of(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "legacy",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_PG_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_CAIRO_SQL_PAGE_FRAME_MAX_ROWS", "1000",
                    "QDB_METRICS_ENABLED", "true"
            )))) {
                QueryDispatchGate.install(server, request -> {
                    if (request.getTask() instanceof SqlConnectionFiberTask<?>) {
                        connectionHandoffs.incrementAndGet();
                    } else {
                        nonConnectionDispatches.incrementAndGet();
                    }
                    return false;
                });
                server.start();
                final int rowCount = 100_000;
                final int bucketCount = 8;
                server.getEngine().execute(
                        "CREATE TABLE legacy_par AS ("
                                + "SELECT x, ('k' || (x % " + bucketCount + "))::SYMBOL k, timestamp_sequence(0, 1_000_000) ts "
                                + "FROM long_sequence(" + rowCount + ")"
                                + ") TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL"
                );
                final long[] counts = new long[bucketCount];
                final long[] sums = new long[bucketCount];
                final long[] sumsPlusOne = new long[bucketCount];
                for (long x = 1; x <= rowCount; x++) {
                    final int bucket = (int) (x % bucketCount);
                    counts[bucket]++;
                    sums[bucket] += x;
                    sumsPlusOne[bucket] += x + 1;
                }
                final String expectedAsyncJson = formatExpectedJson(counts, sumsPlusOne);
                final String expectedAsyncCsv = formatExpectedCsv(counts, sumsPlusOne);
                final String expectedAsyncRows = formatExpectedRows(counts, sumsPlusOne);
                final String expectedVecJson = formatExpectedJson(counts, sums);
                final String expectedVecCsv = formatExpectedCsv(counts, sums);
                final String expectedVecRows = formatExpectedRows(counts, sums);

                // Exercises AsyncGroupByRecordCursor -> UnorderedPageFrameReduceQueue (PageFrameReduceDispatcher).
                final String asyncGroupBySql = "SELECT k, count() c, sum(x + 1) s FROM legacy_par WHERE x > 0 GROUP BY k ORDER BY k";
                // Exercises vectorized GroupByRecordCursorFactory -> VectorAggregateQueue (QueryParallelFiberDispatcher).
                final String vectorGroupBySql = "SELECT k, count() c, sum(x) s FROM legacy_par GROUP BY k ORDER BY k";

                final MessageBus bus = server.getEngine().getMessageBus();
                final PageFrameReduceDispatcher pageFrameDispatcher = bus.getPageFrameReduceDispatcher();
                final QueryParallelFiberDispatcher queryDispatcher = bus.getQueryParallelFiberDispatcher();
                Assert.assertNotNull(pageFrameDispatcher);
                Assert.assertNotNull(queryDispatcher);
                final var unorderedPubSeq = bus.getUnorderedPageFrameReducePubSeq();
                final var vectorPubSeq = bus.getVectorAggregatePubSeq();

                try (HttpClient http = HttpClient.newHttpClient();
                     Connection pgSimple = connectPgDefault(server, "simple");
                     Connection pgExtended = connectPgDefault(server, "extended");
                     QwpQueryClient qwp = QwpQueryClient.newPlainText("127.0.0.1", server.getHttpServerPort())) {
                    qwp.connect();

                    // 1. HTTP /exec (default LEGACY)
                    long pubBefore = unorderedPubSeq.current();
                    var execAsync = httpNoEngine(http, server, "/exec", asyncGroupBySql);
                    Assert.assertEquals(execAsync.body(), 200, execAsync.statusCode());
                    TestUtils.assertContains(execAsync.body(), expectedAsyncJson);
                    Assert.assertTrue("HTTP /exec LEGACY async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    long vecBefore = vectorPubSeq.current();
                    var execVec = httpNoEngine(http, server, "/exec", vectorGroupBySql);
                    Assert.assertEquals(execVec.body(), 200, execVec.statusCode());
                    TestUtils.assertContains(execVec.body(), expectedVecJson);
                    Assert.assertTrue("HTTP /exec LEGACY vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);
                    Assert.assertEquals("HTTP /exec LEGACY must not migrate connection onto queryHost", 0, connectionHandoffs.get());

                    // 2. HTTP /exp (default LEGACY)
                    pubBefore = unorderedPubSeq.current();
                    var expAsync = httpNoEngine(http, server, "/exp", asyncGroupBySql);
                    Assert.assertEquals(expAsync.body(), 200, expAsync.statusCode());
                    Assert.assertEquals(expectedAsyncCsv, expAsync.body());
                    Assert.assertTrue("HTTP /exp LEGACY async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    vecBefore = vectorPubSeq.current();
                    var expVec = httpNoEngine(http, server, "/exp", vectorGroupBySql);
                    Assert.assertEquals(expVec.body(), 200, expVec.statusCode());
                    Assert.assertEquals(expectedVecCsv, expVec.body());
                    Assert.assertTrue("HTTP /exp LEGACY vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);
                    Assert.assertEquals("HTTP /exp LEGACY must not migrate connection onto queryHost", 0, connectionHandoffs.get());

                    // 3. PGWire simple (default LEGACY)
                    pubBefore = unorderedPubSeq.current();
                    Assert.assertEquals(expectedAsyncRows, pgGroupByRows(pgSimple, asyncGroupBySql));
                    Assert.assertTrue("PGWire simple LEGACY async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    vecBefore = vectorPubSeq.current();
                    Assert.assertEquals(expectedVecRows, pgGroupByRows(pgSimple, vectorGroupBySql));
                    Assert.assertTrue("PGWire simple LEGACY vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);
                    Assert.assertEquals("PGWire simple LEGACY must not migrate connection onto queryHost", 0, connectionHandoffs.get());

                    // 4. PGWire extended prepared statements executed twice (default LEGACY)
                    try (PreparedStatement psAsync = pgExtended.prepareStatement(asyncGroupBySql);
                         PreparedStatement psVec = pgExtended.prepareStatement(vectorGroupBySql)) {
                        psAsync.unwrap(PGStatement.class).setPrepareThreshold(1);
                        psVec.unwrap(PGStatement.class).setPrepareThreshold(1);
                        for (int run = 0; run < 2; run++) {
                            pubBefore = unorderedPubSeq.current();
                            final StringSink actualAsync = new StringSink();
                            try (ResultSet rs = psAsync.executeQuery()) {
                                while (rs.next()) {
                                    actualAsync.put(rs.getString(1)).put(',').put(rs.getLong(2)).put(',').put(rs.getLong(3)).put('\n');
                                }
                            }
                            Assert.assertEquals(expectedAsyncRows, actualAsync.toString());
                            Assert.assertTrue("PGWire extended LEGACY async run " + run + " did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                            vecBefore = vectorPubSeq.current();
                            final StringSink actualVec = new StringSink();
                            try (ResultSet rs = psVec.executeQuery()) {
                                while (rs.next()) {
                                    actualVec.put(rs.getString(1)).put(',').put(rs.getLong(2)).put(',').put(rs.getLong(3)).put('\n');
                                }
                            }
                            Assert.assertEquals(expectedVecRows, actualVec.toString());
                            Assert.assertTrue("PGWire extended LEGACY vector run " + run + " did not publish parallel tasks", vectorPubSeq.current() > vecBefore);
                        }
                    }
                    Assert.assertEquals("PGWire extended LEGACY must not migrate connection onto queryHost", 0, connectionHandoffs.get());

                    // 5. QWP egress (default LEGACY)
                    pubBefore = unorderedPubSeq.current();
                    Assert.assertEquals(expectedAsyncRows, qwpGroupByRows(qwp, asyncGroupBySql));
                    Assert.assertTrue("QWP LEGACY async group by did not publish parallel frames", unorderedPubSeq.current() > pubBefore);

                    vecBefore = vectorPubSeq.current();
                    Assert.assertEquals(expectedVecRows, qwpGroupByRows(qwp, vectorGroupBySql));
                    Assert.assertTrue("QWP LEGACY vectorized group by did not publish parallel tasks", vectorPubSeq.current() > vecBefore);
                    Assert.assertEquals("QWP LEGACY must not migrate connection onto queryHost", 0, connectionHandoffs.get());

                    // Confirm both dispatchers actually launched worker fiber tasks on sharedPoolQuery.
                    Assert.assertTrue(
                            "expected PageFrameReduceDispatcher unordered ring dispatches",
                            pageFrameDispatcher.getRingProgressVersion(bus.getPageFrameReduceShardCount()) > 0
                    );
                    Assert.assertTrue("expected PageFrameReduceDispatcher created tasks", pageFrameDispatcher.getCreatedTaskCount() > 0);
                    Assert.assertTrue("expected QueryParallelFiberDispatcher vector aggregate tasks", queryDispatcher.getVectorAggregateCreatedTaskCount() > 0);
                    Assert.assertTrue("expected parallel worker tasks on sharedPoolQuery", nonConnectionDispatches.get() > 0);

                    // Sanity-check that the gate observer does observe a BATCH handoff on the same server.
                    var batchSanity = http(http, server, "/exec", vectorGroupBySql, "batch");
                    Assert.assertEquals(batchSanity.body(), 200, batchSanity.statusCode());
                    TestUtils.assertContains(batchSanity.body(), expectedVecJson);
                    Assert.assertTrue("expected BATCH request to hand off onto queryHost", connectionHandoffs.get() > 0);
                }
            }
        });
    }

    @Test
    public void testMissingConfiguredHostRejectsRequestsBeforeEffects() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // QWP queries run on the configured engine; HTTP and PG name theirs per request.
            for (String qwpEngine : new String[]{"legacy", "batch"}) {
                try (TestServerMain server = startServer(2, qwpEngine); HttpClient http = HttpClient.newHttpClient();
                     Connection simpleLegacy = connectPg(server, "simple", "legacy");
                     Connection extendedLegacy = connectPg(server, "extended", "legacy");
                     Connection simpleBatch = connectPg(server, "simple", "batch");
                     Connection extendedBatch = connectPg(server, "extended", "batch");
                     QwpQueryClient qwp = QwpQueryClient.newPlainText("127.0.0.1", server.getHttpServerPort())) {
                    qwp.connect();
                    server.getEngine().execute("create table if not exists host_loss (n long)");
                    final var bus = server.getEngine().getMessageBus();
                    final var host = bus.getQueryParallelFiberDispatcher();
                    Assert.assertNotNull(host);
                    Assert.assertTrue(bus.isQueryHostRequired());
                    assertPgReturns(simpleLegacy);
                    assertPgReturns(extendedLegacy);
                    assertPgReturns(simpleBatch);
                    assertPgReturns(extendedBatch);
                    bus.setQueryParallelFiberDispatcher(null);
                    try {
                        // BATCH mode rejects all protocol entrypoints before side effects when the query host is missing.
                        for (String path : new String[]{"/exec", "/exp"}) {
                            var batchResponse = http(http, server, path, path.equals("/exec") ? INSERT : "select 42", "batch");
                            Assert.assertEquals(batchResponse.body(), 503, batchResponse.statusCode());
                            TestUtils.assertContains(batchResponse.body(), MESSAGE);
                        }
                        for (Connection conn : new Connection[]{simpleBatch, extendedBatch}) {
                            try (var s = conn.createStatement()) {
                                SQLException ex = Assert.assertThrows(SQLException.class, () -> s.executeUpdate(INSERT));
                                TestUtils.assertContains(ex.getMessage(), MESSAGE);
                            }
                        }
                        if (qwpEngine.equals("batch")) {
                            TestUtils.assertContains(qwpOutcome(qwp, INSERT), MESSAGE);
                        } else {
                            // LEGACY QWP does not require the batch query-host handoff and continues serving.
                            Assert.assertEquals("42\n", qwpOutcome(qwp, "select 42"));
                        }

                        // LEGACY mode on HTTP and PGWire does not require the batch query-host handoff.
                        var legacyExec = http(http, server, "/exec", "select 42", "legacy");
                        Assert.assertEquals(legacyExec.body(), 200, legacyExec.statusCode());
                        TestUtils.assertContains(legacyExec.body(), "[[42]]");
                        var legacyExp = http(http, server, "/exp", "select 42", "legacy");
                        Assert.assertEquals(legacyExp.body(), 200, legacyExp.statusCode());
                        TestUtils.assertContains(legacyExp.body(), "42");
                        assertPgReturns(simpleLegacy);
                        assertPgReturns(extendedLegacy);

                        server.assertSql("select count() from host_loss", "count\n0\n");
                    } finally {
                        bus.setQueryParallelFiberDispatcher(host);
                    }
                    assertPgReturns(simpleLegacy);
                    assertPgReturns(extendedLegacy);
                    assertPgReturns(simpleBatch);
                    assertPgReturns(extendedBatch);

                    // Suspended BATCH portal fails when query host disappears; suspended LEGACY portal keeps serving.
                    extendedBatch.setAutoCommit(false);
                    try (var portal = extendedBatch.createStatement()) {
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
                    extendedBatch.rollback();
                    extendedBatch.setAutoCommit(true);

                    extendedLegacy.setAutoCommit(false);
                    try (var portal = extendedLegacy.createStatement()) {
                        portal.setFetchSize(1);
                        try (var rows = portal.executeQuery("select x from long_sequence(3)")) {
                            Assert.assertTrue(rows.next());
                            Assert.assertEquals(1, rows.getLong(1));
                            bus.setQueryParallelFiberDispatcher(null);
                            try {
                                Assert.assertTrue(rows.next());
                                Assert.assertEquals(2, rows.getLong(1));
                                Assert.assertTrue(rows.next());
                                Assert.assertEquals(3, rows.getLong(1));
                                Assert.assertFalse(rows.next());
                            } finally {
                                bus.setQueryParallelFiberDispatcher(host);
                            }
                        }
                    }
                    extendedLegacy.rollback();
                    extendedLegacy.setAutoCommit(true);

                    assertPgReturns(extendedBatch);
                    assertPgReturns(extendedLegacy);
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
                        if (engine.equals("batch")) {
                            socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, new byte[]{42}));
                            Assert.assertArrayEquals(new byte[]{(byte) (0x80 | WebSocketOpcode.PONG), 1, 42}, socket.getInputStream().readNBytes(3));
                            bus.setQueryParallelFiberDispatcher(null);
                            runtime.releaseReservedFiber(held[0], held[0].getReservationEpoch());
                            held[0] = null;
                            assertQwpError(socket, 10);
                        } else {
                            // LEGACY runs on the HTTP protocol worker without blocking on query-host admission.
                            Assert.assertEquals(10, requestId(until(socket, QwpEgressMsgKind.RESULT_END)));
                            socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.PING, new byte[]{42}));
                            Assert.assertArrayEquals(new byte[]{(byte) (0x80 | WebSocketOpcode.PONG), 1, 42}, socket.getInputStream().readNBytes(3));
                        }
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
                        if (engine.equals("batch")) {
                            assertQwpError(socket, 11);
                        } else {
                            // LEGACY resumes streaming after credit replenishment without needing queryHost.
                            Assert.assertEquals(11, requestId(untilAnyBatchesThenEnd(socket, 11)));
                        }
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
                var batchResponse = http(client, server, "/exec", INSERT, "batch");
                Assert.assertEquals(batchResponse.body(), 503, batchResponse.statusCode());
                TestUtils.assertContains(batchResponse.body(), MESSAGE);
                var legacyResponse = http(client, server, "/exec", "select 42", "legacy");
                Assert.assertEquals(legacyResponse.body(), 200, legacyResponse.statusCode());
                TestUtils.assertContains(legacyResponse.body(), "[[42]]");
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

    private static Connection connectPg(TestServerMain server, String mode, String engine) throws SQLException {
        var config = new Properties();
        config.setProperty("user", "admin");
        config.setProperty("password", "quest");
        config.setProperty("preferQueryMode", mode);
        config.setProperty("options", "-cquery_engine=" + engine);
        config.setProperty("socketTimeout", "5");
        return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + server.getPgWireServerPort() + "/qdb", config);
    }

    private static Connection connectPgDefault(TestServerMain server, String mode) throws SQLException {
        var config = new Properties();
        config.setProperty("user", "admin");
        config.setProperty("password", "quest");
        config.setProperty("preferQueryMode", mode);
        config.setProperty("socketTimeout", "15");
        return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + server.getPgWireServerPort() + "/qdb", config);
    }

    private static String formatExpectedCsv(long[] counts, long[] sums) {
        final StringSink sink = new StringSink();
        sink.put("\"k\",\"c\",\"s\"\r\n");
        for (int k = 0; k < counts.length; k++) {
            sink.put("\"k").put(k).put("\",").put(counts[k]).put(',').put(sums[k]).put("\r\n");
        }
        return sink.toString();
    }

    private static String formatExpectedJson(long[] counts, long[] sums) {
        final StringSink sink = new StringSink();
        sink.put("\"dataset\":[");
        for (int k = 0; k < counts.length; k++) {
            if (k > 0) {
                sink.put(',');
            }
            sink.put("[\"k").put(k).put("\",").put(counts[k]).put(',').put(sums[k]).put(']');
        }
        sink.put(']');
        return sink.toString();
    }

    private static String formatExpectedRows(long[] counts, long[] sums) {
        final StringSink sink = new StringSink();
        for (int k = 0; k < counts.length; k++) {
            sink.put('k').put(k).put(',').put(counts[k]).put(',').put(sums[k]).put('\n');
        }
        return sink.toString();
    }

    private static HttpResponse<String> http(HttpClient client, TestServerMain server, String path, String sql, String engine) throws Exception {
        String url = "http://127.0.0.1:" + server.getHttpServerPort() + path + "?query=" + URLEncoder.encode(sql, StandardCharsets.UTF_8)
                + "&query_engine=" + engine;
        return client.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> httpNoEngine(HttpClient client, TestServerMain server, String path, String sql) throws Exception {
        String url = "http://127.0.0.1:" + server.getHttpServerPort() + path + "?query=" + URLEncoder.encode(sql, StandardCharsets.UTF_8);
        return client.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String keepAliveGet(
            TestHttpClient client,
            int port,
            String path,
            String sql,
            String engine,
            Utf8StringSink out
    ) {
        Assert.assertEquals("200", keepAliveGetStatus(client, port, path, sql, engine, out));
        return out.toString();
    }

    private static String keepAliveGetStatus(
            TestHttpClient client,
            int port,
            String path,
            String sql,
            String engine,
            Utf8StringSink out
    ) {
        final var req = client.getHttpClient().newRequest("127.0.0.1", port);
        req.GET().url(path).query("query", sql);
        if (engine != null) {
            req.query("query_engine", engine);
        }
        @SuppressWarnings("resource") final var rsp = req.send();
        rsp.await();
        final String statusCode = Utf8s.toString(rsp.getStatusCode());
        out.clear();
        rsp.getResponse().copyTextTo(out);
        return statusCode;
    }

    private static String pgExplain(Connection conn, String sql) throws SQLException {
        final StringSink sink = new StringSink();
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                sink.put(rs.getString(1)).put('\n');
            }
        }
        return sink.toString();
    }

    private static String pgGroupByRows(Connection conn, String sql) throws SQLException {
        final StringSink sink = new StringSink();
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                sink.put(rs.getString(1)).put(',').put(rs.getLong(2)).put(',').put(rs.getLong(3)).put('\n');
            }
        }
        return sink.toString();
    }

    private static void qwp(Socket socket, int id, String sql) throws Exception {
        socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY,
                QwpWireTestFixtures.buildQueryRequest(id, sql)));
        socket.getOutputStream().flush();
    }

    private static String qwpGroupByRows(QwpQueryClient client, String sql) {
        final StringSink rows = new StringSink();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                    rows.put(batch.getString(0, row)).put(',')
                            .put(batch.getLongValue(1, row)).put(',')
                            .put(batch.getLongValue(2, row)).put('\n');
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("QWP query failed: " + message);
            }
        });
        return rows.toString();
    }

    private static String qwpLongOutcome(QwpQueryClient client, String sql) {
        final StringBuilder outcome = new StringBuilder();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                    outcome.append(batch.getLongValue(0, row)).append('\n');
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("QWP query failed: " + message);
            }
        });
        return outcome.toString();
    }

    /**
     * The rows of a single-column INT result, one per line, or the error the client reports.
     */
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

    private static byte[] untilAnyBatchesThenEnd(Socket socket, long id) throws Exception {
        for (int i = 0; i < 64; i++) {
            byte[] frame = QwpWireTestFixtures.readServerFrame(socket.getInputStream());
            final byte kind = frame[QwpConstants.HEADER_SIZE];
            Assert.assertNotEquals(new String(frame, StandardCharsets.UTF_8), QwpEgressMsgKind.QUERY_ERROR, kind);
            if (kind == QwpEgressMsgKind.RESULT_END) {
                return frame;
            }
            if (kind == QwpEgressMsgKind.RESULT_BATCH) {
                // Keep replenishing credit so the 50_000-row stream finishes cleanly.
                socket.getOutputStream().write(QwpWireTestFixtures.maskedFrame(
                        WebSocketOpcode.BINARY,
                        QwpWireTestFixtures.buildCreditFrame(id, 1024 * 1024)
                ));
                socket.getOutputStream().flush();
            }
        }
        throw new AssertionError("missing QWP RESULT_END for request " + id);
    }
}
