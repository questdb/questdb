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
import io.questdb.cairo.sql.Record;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.LongList;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exercises QWP WebSocket queries with fiber-enabled HTTP dispatch.
 */
public class QwpEgressFiberTest extends AbstractReusedServerQwpEgressTest {

    @Test
    public void testQueryOverWebSocketOnFiber() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startServerWithRetry(
                    PropertyKey.HTTP_WORKER_FIBER_ENABLED.getEnvVarName(), "true"
            )) {
                serverMain.execute("CREATE TABLE fiber_t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO fiber_t VALUES (1, 1::TIMESTAMP), (2, 2::TIMESTAMP), (3, 3::TIMESTAMP)");
                serverMain.awaitTable("fiber_t");

                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    final long[] totalRowsSeen = {-1};
                    final long[] sumSeen = {0};
                    client.execute(
                            "SELECT x FROM fiber_t ORDER BY x",
                            new QwpColumnBatchHandler() {
                                @Override
                                public void onBatch(QwpColumnBatch batch) {
                                    Assert.assertEquals(1, batch.getColumnCount());
                                    for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                                        sumSeen[0] += batch.getLongValue(0, r);
                                    }
                                }

                                @Override
                                public void onEnd(long totalRows) {
                                    totalRowsSeen[0] = totalRows;
                                }

                                @Override
                                public void onError(byte status, String message) {
                                    Assert.fail("query failed: " + message);
                                }
                            }
                    );
                    Assert.assertEquals(3, totalRowsSeen[0]);
                    Assert.assertEquals(6, sumSeen[0]);
                }
            }
        });
    }

    @Test
    public void testSchedParallelScanWakesParkedPeersAtLaunch() throws Exception {
        // The query workers park for a minute when idle, so only a wake at launch lets a peer run a driver: the thread
        // that evaluates the first row waits for a row from another thread before it goes on.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startServerWithRetry(
                    PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch",
                    PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1",
                    PropertyKey.SHARED_NETWORK_WORKER_COUNT.getEnvVarName(), "0",
                    PropertyKey.SHARED_WRITE_WORKER_COUNT.getEnvVarName(), "0",
                    PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "4",
                    PropertyKey.SHARED_WORKER_NAP_THRESHOLD.getEnvVarName(), "1",
                    PropertyKey.SHARED_WORKER_SLEEP_THRESHOLD.getEnvVarName(), "1",
                    PropertyKey.SHARED_WORKER_SLEEP_TIMEOUT.getEnvVarName(), "60000",
                    PropertyKey.DEBUG_ENABLE_TEST_FACTORIES.getEnvVarName(), "true"
            )) {
                serverMain.getEngine().execute("CREATE TABLE sched_scan AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(400_000)) "
                        + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                final WorkerPool queryPool = serverMain.getWorkerPoolManager().getSharedPoolQuery();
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
                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    TestUtils.assertEventually(() -> Assert.assertEquals(4, queryPool.getReadyWorkerCountForTesting()));
                    final LongList values = new LongList();
                    client.execute(
                            "SELECT x FROM sched_scan WHERE test_latched_counter() AND x % 100_000 = 0",
                            new QwpColumnBatchHandler() {
                                @Override
                                public void onBatch(QwpColumnBatch batch) {
                                    for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                                        values.add(batch.getLongValue(0, r));
                                    }
                                }

                                @Override
                                public void onEnd(long totalRows) {
                                }

                                @Override
                                public void onError(byte status, String message) {
                                    Assert.fail("query failed: " + message);
                                }
                            }
                    );
                    Assert.assertEquals("[100000,200000,300000,400000]", values.toString());
                    Assert.assertFalse("no peer ran a driver while the first row waited", isPeerLate.get());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }
}
