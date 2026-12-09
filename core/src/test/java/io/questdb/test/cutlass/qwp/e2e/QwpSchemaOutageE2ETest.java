/*******************************************************************************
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

package io.questdb.test.cutlass.qwp.e2e;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.Sender;
import io.questdb.client.SenderConnectionEvent;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.temporal.ChronoUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Drives the real {@code java-questdb-client} against a real QWP ingress that
 * gets stopped and restarted, and pins the {@code schema_mode} contract for a
 * table the sender has never seen while the wire is down:
 * <ul>
 *   <li>{@code auto} (the default) writes the row with the legacy contract
 *       without waiting, queues it in store-and-forward, and the row lands
 *       when the server returns; the next batch for that table adopts the
 *       schema contract again.</li>
 *   <li>{@code strict} waits out {@code schema_wait_millis} and fails typed,
 *       then works again once the server is back.</li>
 * </ul>
 */
public class QwpSchemaOutageE2ETest extends AbstractCairoTest {
    private static final String KNOWN_TABLE = "schema_outage_known";
    private static final String UNSEEN_TABLE = "schema_outage_unseen";

    @Test
    public void testAutoWritesUnseenTableWhileServerIsDown() throws Exception {
        assertMemoryLeak(() -> {
            createKnownTable();
            int port = RestartableQwpServer.pickFreePort();
            String sfDir = temp.newFolder("qwp-schema-outage-auto").getAbsolutePath();
            CountDownLatch disconnected = new CountDownLatch(1);
            CountDownLatch reconnected = new CountDownLatch(1);

            try (RestartableQwpServer server = new RestartableQwpServer(engine, configuration, port)) {
                server.start();
                try (Sender sender = sender(port, sfDir, "", disconnected, reconnected)) {
                    sender.table(KNOWN_TABLE).longColumn("id", 1).atNow();
                    sender.flush();
                    Assert.assertTrue("known-table row was not acked before the outage", sender.drain(30_000));

                    server.stop();
                    Assert.assertTrue("sender did not observe the outage", disconnected.await(10, TimeUnit.SECONDS));

                    // The wire is down and the table is not cached. The row must not
                    // wait out the 30 s default schema budget; the bound below is
                    // generous only to keep the assertion stable on slow CI hosts.
                    long startNanos = System.nanoTime();
                    sender.table(UNSEEN_TABLE).longColumn("id", 1).stringColumn("marker", "offline").atNow();
                    sender.flush();
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue("offline row blocked for " + elapsedMillis + " ms", elapsedMillis < 10_000);

                    server.start();
                    Assert.assertTrue("sender did not reconnect", reconnected.await(10, TimeUnit.SECONDS));
                    // The first row after the flush looks the table up on the fresh
                    // connection and adopts the schema contract.
                    sender.table(UNSEEN_TABLE).longColumn("id", 2).stringColumn("marker", "online").atNow();
                    sender.flush();
                    Assert.assertTrue("rows were not acked after the restart", sender.drain(30_000));
                }

                drainWalQueue();
                engine.awaitTable(UNSEEN_TABLE, 30, TimeUnit.SECONDS);
                TestUtils.assertEventually(() -> {
                    drainWalQueue();
                    assertQuery("SELECT id, marker FROM " + UNSEEN_TABLE)
                            .noLeakCheck()
                            .expectSize()
                            .returns(
                                    "id\tmarker\n"
                                            + "1\toffline\n"
                                            + "2\tonline\n"
                            );
                });
            }
        });
    }

    @Test
    public void testStrictFailsUnseenTableWhileServerIsDownAndRecovers() throws Exception {
        assertMemoryLeak(() -> {
            createKnownTable();
            int port = RestartableQwpServer.pickFreePort();
            String sfDir = temp.newFolder("qwp-schema-outage-strict").getAbsolutePath();
            CountDownLatch disconnected = new CountDownLatch(1);
            CountDownLatch reconnected = new CountDownLatch(1);

            try (RestartableQwpServer server = new RestartableQwpServer(engine, configuration, port)) {
                server.start();
                try (Sender sender = sender(port, sfDir, "schema_mode=strict;schema_wait_millis=1500;", disconnected, reconnected)) {
                    sender.table(KNOWN_TABLE).longColumn("id", 1).atNow();
                    sender.flush();
                    Assert.assertTrue("known-table row was not acked before the outage", sender.drain(30_000));

                    server.stop();
                    Assert.assertTrue("sender did not observe the outage", disconnected.await(10, TimeUnit.SECONDS));

                    LineSenderSchemaException e = Assert.assertThrows(
                            LineSenderSchemaException.class,
                            () -> sender.table(UNSEEN_TABLE)
                    );
                    Assert.assertEquals(LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE, e.getReason());
                    Assert.assertTrue(e.isRetryable());
                    // The known table's snapshot is cached, so it stays writable offline.
                    sender.table(KNOWN_TABLE).longColumn("id", 2).atNow();

                    server.start();
                    // The 1500 ms budget covers the lookup, not the reconnect.
                    Assert.assertTrue("sender did not reconnect", reconnected.await(10, TimeUnit.SECONDS));
                    sender.table(UNSEEN_TABLE).longColumn("id", 1).stringColumn("marker", "online").atNow();
                    sender.flush();
                    Assert.assertTrue("rows were not acked after the restart", sender.drain(30_000));
                }

                drainWalQueue();
                engine.awaitTable(UNSEEN_TABLE, 30, TimeUnit.SECONDS);
                TestUtils.assertEventually(() -> {
                    drainWalQueue();
                    assertQuery("SELECT id, marker FROM " + UNSEEN_TABLE)
                            .noLeakCheck()
                            .expectSize()
                            .returns("id\tmarker\n1\tonline\n");
                    assertQuery("SELECT id FROM " + KNOWN_TABLE)
                            .noLeakCheck()
                            .expectSize()
                            .returns("id\n1\n2\n");
                });
            }
        });
    }

    @Test
    public void testAutoDoesNotStallProducerDuringReconnectReplayBacklog() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE replay_t1 (id INT, payload STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE replay_t2 (id LONG, payload STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE replay_t3 (id LONG, payload STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            int port = RestartableQwpServer.pickFreePort();
            String sfDir = temp.newFolder("qwp-schema-outage-replay").getAbsolutePath();
            CountDownLatch disconnected = new CountDownLatch(1);
            CountDownLatch reconnected = new CountDownLatch(1);
            AtomicLong clock = new AtomicLong();
            String payload = "x".repeat(200);
            int offlineRowsPerTable = 2_000;
            int onlineRowsPerTable = 200;

            try (RestartableQwpServer server = new RestartableQwpServer(engine, configuration, port)) {
                server.start();
                try (Sender sender = Sender.builder("ws::addr=localhost:" + port + ";sf_dir=" + sfDir
                                + ";reconnect_initial_backoff_millis=10;reconnect_max_backoff_millis=100;"
                                + "auto_flush_rows=200;auto_flush_bytes=0;auto_flush_interval=2147483646;"
                                + "schema_mode=auto;schema_wait_millis=30000;")
                        .connectionListener(event -> {
                            if (event.getKind() == SenderConnectionEvent.Kind.DISCONNECTED) {
                                disconnected.countDown();
                            } else if (event.getKind() == SenderConnectionEvent.Kind.RECONNECTED) {
                                reconnected.countDown();
                            }
                        })
                        .build()) {
                    ((QwpWebSocketSender) sender).setNanoClockForTesting(clock::get);
                    for (String table : new String[]{"replay_t1", "replay_t2", "replay_t3"}) {
                        sender.table(table).longColumn("id", 0).stringColumn("payload", payload)
                                .at(1, ChronoUnit.MICROS);
                    }
                    sender.flush();
                    Assert.assertTrue("initial rows were not acked", sender.drain(30_000));

                    server.stop();
                    Assert.assertTrue("sender did not observe the outage", disconnected.await(10, TimeUnit.SECONDS));

                    // Advance past DEFAULT_SCHEMA_TTL_MILLIS and buffer a multi-frame backlog while offline.
                    long maxAgeNanos = TimeUnit.MILLISECONDS.toNanos(QwpWebSocketSender.DEFAULT_SCHEMA_TTL_MILLIS);
                    clock.set(maxAgeNanos + 1);
                    for (int i = 1; i <= offlineRowsPerTable; i++) {
                        for (String table : new String[]{"replay_t1", "replay_t2", "replay_t3"}) {
                            sender.table(table).longColumn("id", i).stringColumn("payload", payload)
                                    .at(i + 1L, ChronoUnit.MICROS);
                        }
                    }
                    sender.flush();

                    server.start();
                    Assert.assertTrue("sender did not reconnect", reconnected.await(10, TimeUnit.SECONDS));

                    // Advance the clock again so any aged confirmation from the outage is expired,
                    // and verify table() does not stall while the SF replay runs.
                    clock.set(3 * maxAgeNanos + 1);
                    long maxTableCallMillis = 0;
                    for (int i = 1; i <= onlineRowsPerTable; i++) {
                        for (String table : new String[]{"replay_t1", "replay_t2", "replay_t3"}) {
                            long startNanos = System.nanoTime();
                            sender.table(table);
                            long callMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                            if (callMillis > maxTableCallMillis) {
                                maxTableCallMillis = callMillis;
                            }
                            sender.longColumn("id", offlineRowsPerTable + i)
                                    .stringColumn("payload", payload)
                                    .at(offlineRowsPerTable + i + 1L, ChronoUnit.MICROS);
                        }
                    }
                    sender.flush();
                    Assert.assertTrue("table() stalled during reconnect replay: " + maxTableCallMillis + " ms",
                            maxTableCallMillis < 5_000);
                    Assert.assertTrue("rows were not acked after replay", sender.drain(60_000));

                    // After catch-up finishes, aged schemas recheck again and observe DDL changes.
                    execute("ALTER TABLE replay_t1 ALTER COLUMN id TYPE LONG");
                    drainWalQueue();
                    clock.set(5 * maxAgeNanos + 2);
                    sender.table("replay_t1")
                            .longColumn("id", 3_000_000_000L)
                            .stringColumn("payload", payload)
                            .at(offlineRowsPerTable + onlineRowsPerTable + 2L, ChronoUnit.MICROS);
                    sender.flush();
                    Assert.assertTrue("post-alter row was not acked", sender.drain(30_000));
                }

                long expectedT1Count = 1 + offlineRowsPerTable + onlineRowsPerTable + 1;
                long expectedOtherCount = 1 + offlineRowsPerTable + onlineRowsPerTable;
                TestUtils.assertEventually(() -> {
                    drainWalQueue();
                    assertQuery("SELECT count(), max(id) FROM replay_t1")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\tmax\n" + expectedT1Count + "\t3000000000\n");
                    for (String table : new String[]{"replay_t2", "replay_t3"}) {
                        assertQuery("SELECT count() FROM " + table)
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n" + expectedOtherCount + "\n");
                    }
                });
            }
        });
    }

    private static Sender sender(
            int port,
            String sfDir,
            String extraConfig,
            CountDownLatch disconnected,
            CountDownLatch reconnected
    ) {
        return Sender.builder("ws::addr=localhost:" + port + ";sf_dir=" + sfDir
                        + ";reconnect_initial_backoff_millis=10;reconnect_max_backoff_millis=100;"
                        + "auto_flush_rows=2147483647;auto_flush_bytes=0;auto_flush_interval=2147483646;"
                        + extraConfig)
                .connectionListener(event -> {
                    if (event.getKind() == SenderConnectionEvent.Kind.DISCONNECTED) {
                        disconnected.countDown();
                    } else if (event.getKind() == SenderConnectionEvent.Kind.RECONNECTED) {
                        reconnected.countDown();
                    }
                })
                .build();
    }

    private void createKnownTable() throws Exception {
        execute("CREATE TABLE " + KNOWN_TABLE + " (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }
}
