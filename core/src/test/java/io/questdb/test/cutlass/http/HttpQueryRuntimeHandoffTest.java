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

package io.questdb.test.cutlass.http;

import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class HttpQueryRuntimeHandoffTest extends AbstractBootstrapTest {
    @Test
    public void testBusyWriterRetriesOnSeparateRuntime() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain main = startDedicated()) {
                final var engine = main.getEngine();
                engine.execute("create table handoff_retry (x long)");
                final var queries = engine.getMetrics().jsonQueryMetrics();
                final AtomicInteger batch = new AtomicInteger();
                final AtomicInteger legacy = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record record, int count) {
                        (record instanceof BatchRecord ? batch : legacy).incrementAndGet();
                        return true;
                    }
                });
                try {
                    for (String mode : new String[]{"batch", "legacy"}) {
                        final long starts = queries.startedQueriesCount();
                        final CompletableFuture<String> response;
                        try (TableWriter ignored = engine.getWriter(engine.verifyTableName("handoff_retry"), "held across HTTP retry")) {
                            response = CompletableFuture.supplyAsync(() -> {
                                try (TestHttpClient client = new TestHttpClient()) {
                                    final Utf8StringSink out = new Utf8StringSink();
                                    final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                                    params.put("query_engine", mode);
                                    client.toSink0("127.0.0.1", main.getHttpServerPort(), "/exec",
                                            "insert into handoff_retry select 42 from long_sequence(1) where test_latched_counter()",
                                            out, null, null, null, params, "200");
                                    return out.toString();
                                }
                            });
                            TestUtils.assertEventually(() -> Assert.assertTrue(queries.startedQueriesCount() >= starts + 2));
                            Assert.assertFalse(response.isDone());
                        }
                        TestUtils.assertContains(response.get(10, TimeUnit.SECONDS), "OK");
                        Assert.assertEquals(1, batch.get());
                        Assert.assertEquals(mode.equals("batch") ? 0 : 1, legacy.get());
                    }
                    main.assertSql("select count(), sum(x) from handoff_retry", "count\tsum\n2\t84\n");
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testFailedExecutionTakesItsPlanOutOfTheSelectCache() throws Exception {
        // A plan enters the select cache when its request ends without a compilation-class error, and leaves it
        // when an execution fails with one, as legacy's factory does: both engines see the same hits and misses.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain main = startDedicated(); TestHttpClient client = new TestHttpClient()) {
                final var engine = main.getEngine();
                engine.execute("create table cache_cast (s string)");
                engine.execute("insert into cache_cast values ('1')");
                final var metrics = engine.getMetrics().jsonQueryMetrics();
                client.setKeepConnection(true);
                final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                final Utf8StringSink out = new Utf8StringSink();
                for (String mode : new String[]{"legacy", "batch"}) {
                    params.put("query_engine", mode);
                    final String sql = "select s::decimal(4,1) v from cache_cast where s <> '" + mode + "'";
                    final long hits = metrics.cacheHitCounter().getValue();
                    final long misses = metrics.cacheMissCounter().getValue();
                    client.toSink0("127.0.0.1", main.getHttpServerPort(), "/exec", sql, out, null, null, null, params, "200");
                    TestUtils.assertContains(out.toString(), "\"dataset\":[[\"1.0\"]]");
                    Assert.assertEquals(mode, misses + 1, metrics.cacheMissCounter().getValue());
                    client.toSink0("127.0.0.1", main.getHttpServerPort(), "/exec", sql, out, null, null, null, params, "200");
                    TestUtils.assertContains(out.toString(), "\"dataset\":[[\"1.0\"]]");
                    Assert.assertEquals(mode, hits + 1, metrics.cacheHitCounter().getValue());
                    engine.execute("insert into cache_cast values ('abc')");
                    for (int attempt = 0; attempt < 2; attempt++) {
                        client.toSink0("127.0.0.1", main.getHttpServerPort(), "/exec", sql, out, null, null, null, params, null);
                        TestUtils.assertContains(out.toString(), "inconvertible value");
                    }
                    Assert.assertEquals(mode, hits + 2, metrics.cacheHitCounter().getValue());
                    Assert.assertEquals(mode, misses + 2, metrics.cacheMissCounter().getValue());
                    engine.execute("truncate table cache_cast");
                    engine.execute("insert into cache_cast values ('1')");
                }
            }
        });
    }

    @Test
    public void testJsonAndCsvKeepTheRequestedEngineOnTheQueryHost() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain main = startDedicated(); TestHttpClient client = new TestHttpClient()) {
                final var queryHost = main.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();
                final AtomicBoolean isQueryHostExpected = new AtomicBoolean();
                final AtomicInteger batchRowCount = new AtomicInteger();
                final AtomicInteger legacyRowCount = new AtomicInteger();
                final AtomicInteger wrongHost = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record row, int count) {
                        if (queryHost.isCurrentFiberOwned() != isQueryHostExpected.get()) {
                            wrongHost.incrementAndGet();
                        }
                        (row instanceof BatchRecord ? batchRowCount : legacyRowCount).incrementAndGet();
                        return true;
                    }
                });
                try {
                    client.setKeepConnection(true);
                    final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    final Utf8StringSink out = new Utf8StringSink();
                    final int rows = 4097;
                    final String sql = "select x from long_sequence(" + rows + ") where test_latched_counter()";
                    for (int pass = 0; pass < 2; pass++) {
                        for (String path : new String[]{"/exec", "/exp"}) {
                            final boolean batch = (pass == 0) == path.equals("/exec");
                            isQueryHostExpected.set(batch);
                            batchRowCount.set(0);
                            legacyRowCount.set(0);
                            wrongHost.set(0);
                            params.put("query_engine", batch ? "batch" : "legacy");
                            client.toSink0("127.0.0.1", main.getHttpServerPort(), path, sql, out, null, null, null, params, "200");
                            if (path.equals("/exec")) {
                                final StringBuilder expected = new StringBuilder("\"dataset\":[");
                                for (int n = 1; n <= rows; n++) {
                                    if (n > 1) {
                                        expected.append(',');
                                    }
                                    expected.append('[').append(n).append(']');
                                }
                                TestUtils.assertContains(out.toString(), expected.append(']').toString());
                            } else {
                                final String[] lines = out.toString().split("\\R");
                                Assert.assertEquals(rows + 1, lines.length);
                                for (int n = 1; n <= rows; n++) {
                                    Assert.assertEquals(Integer.toString(n), lines[n]);
                                }
                            }
                            Assert.assertEquals(path + " ran on unexpected runtime [batch=" + batch + ']', 0, wrongHost.get());
                            Assert.assertEquals(batch ? rows : 0, batchRowCount.get());
                            Assert.assertEquals(batch ? 0 : rows, legacyRowCount.get());
                        }
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testSchedParallelScanWakesParkedPeersAtLaunch() throws Exception {
        // The query workers park for a minute when idle, so only a wake at launch lets a peer run a driver: the thread
        // that evaluates the first row waits for a row from another thread before it goes on.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain main = startWithEnvVariables(
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_ENABLED", "false",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_SHARED_NETWORK_WORKER_COUNT", "0",
                    "QDB_SHARED_WRITE_WORKER_COUNT", "0",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "4",
                    "QDB_SHARED_WORKER_NAP_THRESHOLD", "1",
                    "QDB_SHARED_WORKER_SLEEP_THRESHOLD", "1",
                    "QDB_SHARED_WORKER_SLEEP_TIMEOUT", "60000",
                    "QDB_DEBUG_ENABLE_TEST_FACTORIES", "true"
            ); TestHttpClient client = new TestHttpClient()) {
                main.getEngine().execute("CREATE TABLE sched_scan AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(400_000)) "
                        + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                final WorkerPool queryPool = main.getWorkerPoolManager().getSharedPoolQuery();
                final AtomicReference<Thread> first = new AtomicReference<>();
                final CountDownLatch peerRow = new CountDownLatch(1);
                final AtomicBoolean isPeerLate = new AtomicBoolean();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public boolean onGet(Record record, int count) {
                        final Thread current = Thread.currentThread();
                        if (first.compareAndSet(null, current)) {
                            try {
                                isPeerLate.set(!peerRow.await(30, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        } else if (current != first.get()) {
                            peerRow.countDown();
                        }
                        return true;
                    }
                });
                try {
                    TestUtils.assertEventually(() -> Assert.assertEquals(4, queryPool.getReadyWorkerCountForTesting()));
                    final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query_engine", "batch");
                    final Utf8StringSink out = new Utf8StringSink();
                    client.toSink0("127.0.0.1", main.getHttpServerPort(), "/exec",
                            "SELECT x FROM sched_scan WHERE test_latched_counter() AND x % 100_000 = 0", out, null, null, null, params, "200");
                    TestUtils.assertContains(out.toString(), "\"dataset\":[[100000],[200000],[300000],[400000]]");
                    Assert.assertFalse("no peer ran a driver while the first row waited", isPeerLate.get());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    private static TestServerMain startDedicated() {
        return startWithEnvVariables(
                "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                "QDB_HTTP_MIN_ENABLED", "false",
                "QDB_PG_ENABLED", "false",
                "QDB_LINE_TCP_ENABLED", "false",
                "QDB_HTTP_WORKER_COUNT", "1",
                "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                "QDB_HTTP_QUERY_CACHE_ENABLED", "true",
                "QDB_HTTP_SEND_BUFFER_SIZE", "1024",
                "QDB_DEBUG_ENABLE_TEST_FACTORIES", "true",
                "QDB_DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE", "128",
                "QDB_METRICS_ENABLED", "true"
        );
    }

}
