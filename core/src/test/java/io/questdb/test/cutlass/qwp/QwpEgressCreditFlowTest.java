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
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Unsafe;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Coverage for credit-based flow control on QWP egress.
 * <p>
 * The feature is byte-budgeted: the client advertises {@code initial_credit} in
 * its QUERY_REQUEST, the server streams at most that many result-payload bytes
 * before parking, and the client's I/O thread auto-replenishes by each batch's
 * size after the handler releases it.
 * <p>
 * Tests cover:
 * <ul>
 *   <li>Credit = 0 (default) - unbounded back-compat path.</li>
 *   <li>Tiny credit over many batches - the query still completes and every row
 *       arrives under client-driven replenishment.</li>
 *   <li>Credit below one batch - forces a suspend/resume round per batch,
 *       exercising the suspend -> CREDIT -> resume loop on the server.</li>
 *   <li>Mixed credit across queries on one connection - credit state resets
 *       between queries.</li>
 * </ul>
 */
public class QwpEgressCreditFlowTest extends AbstractQwpBootstrapTest {

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration(
                PropertyKey.HTTP_MIN_ENABLED.getPropertyPath() + "=false",
                PropertyKey.LINE_TCP_ENABLED.getPropertyPath() + "=false",
                PropertyKey.PG_ENABLED.getPropertyPath() + "=false"
        ));
        dbPath.parent().$();
        // setUpRandom (superclass @Before) draws sendChunk/recvChunk from
        // [1, 500]. A 1-byte draw streams this class's multi-MB payloads one byte per
        // dispatcher round-trip - millions of them, blowing the global timeout on slow
        // CI (the mac-other hang). Floor it: still fragments every batch, and credit
        // cycling tracks the credit budget not chunk size, so no coverage is lost.
        sendChunk = Math.max(sendChunk, 64);
        recvChunk = Math.max(recvChunk, 64);
    }

    @Test
    public void testBatchCreditParksProducersUntilReplenished() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            sendChunk = 1_000_000;
            try (TestServerMain server = startFragmented(
                    PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch",
                    PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "3",
                    PropertyKey.DEBUG_ENABLE_TEST_FACTORIES.getEnvVarName(), "true",
                    PropertyKey.METRICS_ENABLED.getEnvVarName(), "true"
            )) {
                server.execute("CREATE TABLE trades AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(90000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                final var queryHost = server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();
                final AtomicBoolean parked = new AtomicBoolean();
                final CountDownLatch readWhileParked = new CountDownLatch(1);
                // The head morsel starts only once a driver that runs on its own fiber is inside the batch of the
                // first row of a later partition, so that driver is mid-batch when the stream parks after the first
                // wire batch. The consumer, which runs drivers itself while the head is not ready, never holds: the
                // stream parks only once it has sent that batch. It waits for the hold instead, so that it cannot
                // claim every later morsel before a driver of its own fiber does.
                final CountDownLatch heldInBatch = new CountDownLatch(1);
                final CountDownLatch finishHeldBatch = new CountDownLatch(1);
                final AtomicLong heldRow = new AtomicLong();
                final AtomicReference<Thread> heldDriver = new AtomicReference<>();
                final AtomicBoolean isPauseObserved = new AtomicBoolean();
                final AtomicBoolean hasCrossedBatchWhilePaused = new AtomicBoolean();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(io.questdb.cairo.sql.Record rec, int count) {
                        if (parked.get()) {
                            readWhileParked.countDown();
                        }
                        final long x = rec.getLong(0);
                        if (x == 1) {
                            awaitHook(heldInBatch);
                        } else if (x % 3600 == 1) {
                            // only a driver's own fiber runs the task that takes the waits of its rows
                            if (TaskWait.current() == TaskWait.currentTaskSink() && heldRow.compareAndSet(0, x)) {
                                heldDriver.set(Thread.currentThread());
                                heldInBatch.countDown();
                                awaitHook(finishHeldBatch);
                            } else {
                                awaitHook(heldInBatch);
                            }
                        } else if (x == heldRow.get() + BatchRuntime.BATCH_ROW_COUNT && isPauseObserved.get()
                                && heldDriver.get() == Thread.currentThread()) {
                            // no batch holds more rows, so the held driver passed a batch boundary
                            hasCrossedBatchWhilePaused.set(true);
                        }
                        return x <= 1000 || x == 90000;
                    }
                });
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";max_batch_rows=256;"
                ).withInitialCredit(1)) {
                    client.connect();
                    final int[] rows = {0};
                    client.execute("SELECT x FROM trades WHERE test_latched_counter()", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            if (rows[0] == 0) {
                                try {
                                    TestUtils.assertEventually(() -> Assert.assertTrue(server.getEngine().getMetrics().qwpEgressMetrics().creditSuspensionsCount() > 0));
                                    // A pause stops production at each driver's next batch boundary: the driver
                                    // held mid-batch finishes that batch and no other, and once every producer
                                    // has left, none reads a row while the stream stays parked.
                                    isPauseObserved.set(true);
                                    finishHeldBatch.countDown();
                                    TestUtils.assertEventually(() -> Assert.assertEquals(0, queryHost.getOutstandingTaskCount()));
                                    Assert.assertFalse(hasCrossedBatchWhilePaused.get());
                                    parked.set(true);
                                    Assert.assertFalse(readWhileParked.await(150, TimeUnit.MILLISECONDS));
                                } catch (Exception e) {
                                    throw new AssertionError(e);
                                } finally {
                                    parked.set(false);
                                    isPauseObserved.set(false);
                                    finishHeldBatch.countDown();
                                }
                            }
                            final long address = batch.valuesAddr(0);
                            for (int i = 0; i < batch.getRowCount(); i++) {
                                rows[0]++;
                                Assert.assertEquals(rows[0] <= 1000 ? rows[0] : 90000, Unsafe.getLong(address + i * Long.BYTES));
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                            Assert.assertEquals(1001, totalRows);
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail(message);
                        }
                    });
                    Assert.assertEquals(1001, rows[0]);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testHttpSharesPlanWhileQwpWaitsForCredit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            sendChunk = 1_000_000;
            try (TestServerMain server = startFragmented(
                    PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch",
                    PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "2",
                    PropertyKey.HTTP_QUERY_CACHE_ENABLED.getEnvVarName(), "true",
                    PropertyKey.METRICS_ENABLED.getEnvVarName(), "true"
            ); QwpQueryClient client = QwpQueryClient.fromConfig(
                    "ws::addr=127.0.0.1:" + HTTP_PORT + ";max_batch_rows=128;"
            ).withInitialCredit(1);
                 HttpClient http = HttpClient.newHttpClient()) {
                final String query = "select x from long_sequence(1025)";
                final String params = "?query=" + URLEncoder.encode(query, StandardCharsets.UTF_8) + "&limit=2";
                final var metrics = server.getEngine().getMetrics().jsonQueryMetrics();
                final int[] rows = {0};
                client.connect();
                // a plan serves other requests once an execution of it has completed, as legacy's does
                client.execute(query, new QwpColumnBatchHandler() {
                    @Override
                    public void onBatch(QwpColumnBatch batch) {
                        rows[0] += batch.getRowCount();
                    }

                    @Override
                    public void onEnd(long totalRows) {
                        Assert.assertEquals(1025, totalRows);
                    }

                    @Override
                    public void onError(byte status, String message) {
                        Assert.fail(message);
                    }
                });
                Assert.assertEquals(1025, rows[0]);
                rows[0] = 0;
                client.execute(query, new QwpColumnBatchHandler() {
                    @Override
                    public void onBatch(QwpColumnBatch batch) {
                        if (rows[0] == 0) {
                            try {
                                TestUtils.assertEventually(() -> Assert.assertTrue(server.getEngine().getMetrics().qwpEgressMetrics().creditSuspensionsCount() > 0));
                                final long hits = metrics.cacheHitCounter().getValue();
                                for (String endpoint : new String[]{"exec", "exp"}) {
                                    final URI uri = URI.create("http://127.0.0.1:" + HTTP_PORT + "/" + endpoint + params);
                                    final HttpResponse<String> response = http.send(
                                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).GET().build(),
                                            HttpResponse.BodyHandlers.ofString()
                                    );
                                    Assert.assertEquals(response.body(), 200, response.statusCode());
                                    if (endpoint.equals("exec")) {
                                        Assert.assertTrue(response.body(), response.body().contains("\"dataset\":[[1],[2]]"));
                                    } else {
                                        Assert.assertTrue(response.body(), response.body().replace("\r", "").contains("1\n2\n"));
                                    }
                                }
                                Assert.assertEquals(hits + 2, metrics.cacheHitCounter().getValue());
                            } catch (Exception e) {
                                throw new AssertionError(e);
                            }
                        }
                        for (int i = 0; i < batch.getRowCount(); i++) {
                            Assert.assertEquals(++rows[0], Unsafe.getLong(batch.valuesAddr(0) + (long) i * Long.BYTES));
                        }
                    }

                    @Override
                    public void onEnd(long totalRows) {
                        Assert.assertEquals(1025, totalRows);
                    }

                    @Override
                    public void onError(byte status, String message) {
                        Assert.fail(message);
                    }
                });
                Assert.assertEquals(1025, rows[0]);
            }
        });
    }

    @Test
    public void testCreditFlowCompletesLargeQuery() throws Exception {
        // Initial credit is tiny (4 KiB) relative to the 500k-row payload
        // (several MB). The client's auto-replenish per batch must keep the
        // pipe moving to completion.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute(
                        "CREATE TABLE big AS (SELECT x AS id, CAST(x * 1.5 AS DOUBLE) AS v, " +
                                "x::TIMESTAMP AS ts " +
                                "FROM long_sequence(500000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("big");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";")
                        .withInitialCredit(4 * 1024)) {
                    client.connect();

                    final long[] idSum = {0};
                    final int[] rows = {0};
                    client.execute("SELECT * FROM big", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            int n = batch.getRowCount();
                            long base = batch.valuesAddr(0);
                            int[] idx = batch.nonNullIndex(0);
                            for (int r = 0; r < n; r++) {
                                idSum[0] += Unsafe.getLong(base + 8L * idx[r]);
                            }
                            rows[0] += n;
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("credit-flow query error: " + message);
                        }
                    });

                    Assert.assertEquals(500_000, rows[0]);
                    // sum(1..500000) = 500000*500001/2
                    Assert.assertEquals(500_000L * 500_001L / 2L, idSum[0]);
                }
            }
        });
    }

    @Test
    public void testCreditSuspensionAccumulatesQueryWait() throws Exception {
        // The pinned client returns a batch buffer only after onBatch returns. Holding the
        // first three buffers therefore withholds their CREDIT frames while the server retains
        // the live QWP page-frame cursor. Query tracing is the stable public timing surface.
        TestUtils.assertMemoryLeak(() -> {
            // This test deterministically creates credit wait only. Dedicated processor tests
            // cover matching-CREDIT resume ordering separately.
            sendChunk = 1_000_000;
            try (TestServerMain serverMain = startFragmented(
                    PropertyKey.QUERY_TRACING_ENABLED.getEnvVarName(), "true"
            )) {
                final String query = "SELECT * FROM qwp_wait_credit";
                serverMain.execute("CREATE TABLE qwp_wait_credit AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY DAY");
                serverMain.awaitTable("qwp_wait_credit");

                final int[] rows = {0};
                final int[] batches = {0};
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";")
                        .withInitialCredit(1)) {
                    client.connect();
                    client.execute(query, new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows[0] += batch.getRowCount();
                            if (++batches[0] <= 3) {
                                try {
                                    Thread.sleep(100);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    Assert.fail("interrupted while deliberately delaying CREDIT");
                                }
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                            Assert.assertEquals(500_000L, totalRows);
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("credit-flow query error: " + message);
                        }
                    });
                }

                Assert.assertEquals(500_000, rows[0]);
                Assert.assertTrue("expected multiple credit cycles", batches[0] > 3);
                TestUtils.assertEventually(() -> serverMain.assertSql(
                        "SELECT count() FROM _query_trace WHERE query_text = '" + query + "' "
                                + "AND client_wait_micros >= 200_000",
                        "count\n1\n"
                ), 20);
            }
        });
    }

    @Test
    public void testCreditFlowTinyCreditLotsOfRoundTrips() throws Exception {
        // Credit below the smallest batch - the server suspends after every batch
        // and waits for the client to replenish, exercising the CREDIT -> wake ->
        // emit -> suspend cycle hardest.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute(
                        "CREATE TABLE tiny AS (SELECT x AS id, x::TIMESTAMP AS ts FROM long_sequence(50000))"
                                + " TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("tiny");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";")
                        .withInitialCredit(1)) {
                    client.connect();

                    final int[] rows = {0};
                    client.execute("SELECT * FROM tiny", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("credit-flow query error: " + message);
                        }
                    });
                    Assert.assertEquals(50_000, rows[0]);
                }
            }
        });
    }

    @Test
    public void testCreditFlowZeroMeansUnbounded() throws Exception {
        // Sanity: default initial_credit (0) is the unbounded back-compat path.
        // Query runs without client-side CREDIT emission; server never checks.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute(
                        "CREATE TABLE un AS (SELECT x AS id, x::TIMESTAMP AS ts FROM long_sequence(10000))"
                                + " TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("un");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    final int[] rows = {0};
                    client.execute("SELECT * FROM un", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            rows[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("unbounded query error: " + message);
                        }
                    });
                    Assert.assertEquals(10_000, rows[0]);
                }
            }
        });
    }

    @Test
    public void testMultipleQueriesOnSameConnectionMixedCredit() throws Exception {
        // The connection must keep working across queries with different credit
        // configs - exercises credit-field reset in beginStreaming/endStreaming.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE a(id LONG, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO a SELECT x, x::TIMESTAMP FROM long_sequence(3000)");
                serverMain.awaitTable("a");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                                "ws::addr=127.0.0.1:" + HTTP_PORT + ";")
                        .withInitialCredit(8 * 1024)) {
                    client.connect();
                    for (int q = 0; q < 5; q++) {
                        final int queryIndex = q;
                        final int[] rows = {0};
                        client.execute("SELECT * FROM a", new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                rows[0] += batch.getRowCount();
                            }

                            @Override
                            public void onEnd(long totalRows) {
                            }

                            @Override
                            public void onError(byte status, String message) {
                                Assert.fail("query " + queryIndex + " error: " + message);
                            }
                        });
                        Assert.assertEquals(3000, rows[0]);
                    }
                }
            }
        });
    }

    private static void awaitHook(CountDownLatch latch) {
        try {
            Assert.assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }
}
