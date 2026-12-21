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

package io.questdb.test.cutlass.qwp.udp;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpUdpSender;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.cutlass.qwp.server.DefaultQwpUdpReceiverConfiguration;
import io.questdb.cutlass.qwp.server.LinuxMMQwpUdpReceiver;
import io.questdb.cutlass.qwp.server.QwpUdpReceiver;
import io.questdb.cutlass.qwp.server.QwpUdpReceiverConfiguration;
import io.questdb.griffin.SqlException;
import io.questdb.network.Net;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@RunWith(Parameterized.class)
public class QwpUdpInsertTest extends AbstractCairoTest {

    private static final int LOCALHOST = Net.parseIPv4("127.0.0.1");
    private static final int PORT = 19_002;
    // Commits only when the receiver closes.
    private static final QwpUdpReceiverConfiguration CLOSE_COMMIT_CONF = new DefaultQwpUdpReceiverConfiguration() {
        @Override
        public long getCommitInterval() {
            return TimeUnit.HOURS.toMillis(1);
        }

        @Override
        public int getMaxUncommittedDatagrams() {
            return Integer.MAX_VALUE;
        }

        @Override
        public int getPort() {
            return PORT;
        }

        @Override
        public boolean isOwnThread() {
            return false;
        }
    };
    private static final QwpUdpReceiverConfiguration LOW_COMMIT_RATE_CONF = new DefaultQwpUdpReceiverConfiguration() {
        @Override
        public int getMaxUncommittedDatagrams() {
            return 1;
        }

        @Override
        public int getPort() {
            return PORT;
        }

        @Override
        public boolean isOwnThread() {
            return false;
        }
    };
    private static final QwpUdpReceiverConfiguration RCVR_CONF = new DefaultQwpUdpReceiverConfiguration() {
        @Override
        public int getMaxUncommittedDatagrams() {
            return 10;
        }

        @Override
        public int getPort() {
            return PORT;
        }

        @Override
        public boolean isOwnThread() {
            return false;
        }
    };
    private static final QwpUdpReceiverConfiguration TIMER_COMMIT_CONF = new DefaultQwpUdpReceiverConfiguration() {
        @Override
        public long getCommitInterval() {
            return 50;
        }

        @Override
        public int getMaxUncommittedDatagrams() {
            return Integer.MAX_VALUE;
        }

        @Override
        public int getPort() {
            return PORT;
        }

        @Override
        public boolean isOwnThread() {
            return false;
        }
    };
    private final ReceiverFactory receiverFactory;

    @SuppressWarnings("unused")
    public QwpUdpInsertTest(String name, ReceiverFactory factory) {
        this.receiverFactory = factory;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        List<Object[]> params = new ArrayList<>();
        params.add(new Object[]{"base", (ReceiverFactory) QwpUdpReceiver::new});
        if (Os.isLinux()) {
            params.add(new Object[]{"recvmmsg", (ReceiverFactory) LinuxMMQwpUdpReceiver::new});
        }
        return params;
    }

    // QWP UDP writes through the WAL, so on an ADAPTIVE instance the rows the receiver committed survive a clean
    // restart, whose close takes a save point, and a crash, which rewinds the table to its last save point and
    // replays them from the WAL. Each time the last batch is beyond the periodic save point.
    @Test
    public void testAdaptiveCommittedRowsSurviveRestartAndCrash() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // After the first apply batch of a start, no periodic save point.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 3_600_000L);
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 0);
        assertMemoryLeak(() -> {
            CairoEngine e = engine;
            try {
                e.execute("create table qwp_adaptive (ts timestamp, v long) timestamp(ts) partition by DAY WAL");
                for (int restart = 0; restart < 2; restart++) {
                    final boolean crash = restart == 1;
                    sendAdaptiveBatch(e, 2 * restart);
                    sendAdaptiveBatch(e, 2 * restart + 1);
                    final String expected = adaptiveRows(e);
                    final SeqTxnTracker tracker = adaptiveTracker(e);
                    Assert.assertTrue("the last batch must be beyond the save point", tracker.getDurableEpochSeqTxn() < tracker.getSeqTxn());
                    // A crash: the close takes no save point.
                    setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, crash ? "false" : "true");
                    e = restartAdaptive(e);
                    Assert.assertEquals(crash ? 1 : 0, adaptiveTracker(e).getRecoveryIncarnation());
                    Assert.assertEquals(expected, adaptiveRows(e));
                }
                Assert.assertEquals(
                        """
                                ts\tv
                                2024-01-01T00:00:00.000000Z\t0
                                2024-01-01T01:00:00.000000Z\t1
                                2024-01-02T00:00:00.000000Z\t10
                                2024-01-02T01:00:00.000000Z\t11
                                2024-01-03T00:00:00.000000Z\t20
                                2024-01-03T01:00:00.000000Z\t21
                                2024-01-04T00:00:00.000000Z\t30
                                2024-01-04T01:00:00.000000Z\t31
                                """,
                        adaptiveRows(e)
                );
            } finally {
                if (e != engine) {
                    e.close();
                }
            }
        });
    }

    @Test
    public void testAutoCreatedMultiDimArrayColumnReadsBack() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_udp_array_exec (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_exec")
                            .doubleArray("arr", cube())
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_exec")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    arr
                                    [[[1.0,2.0],[3.0,4.0]],[[5.0,6.0],[7.0,8.0]]]
                                    """
                    );
        });
    }

    @Test
    public void testAutoCreatedTableWithMultiDimArrayReadsBack() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_new_table")
                            .doubleArray("arr", cube())
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_new_table")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    arr
                                    [[[1.0,2.0],[3.0,4.0]],[[5.0,6.0],[7.0,8.0]]]
                                    """
                    );
        });
    }

    @Test
    public void testAutoFlushManyColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(300)) {
                    for (int i = 0; i < 20; i++) {
                        sender.table("auto_many_types")
                                .symbol("host", "srv-" + (i % 3))
                                .longColumn("id", i)
                                .doubleColumn("temp", 20.0 + i * 0.1)
                                .stringColumn("note", "row-" + i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM auto_many_types")
                    .noLeakCheck()
                    .returnsOnce("count\n20\n");
            assertQuery("SELECT host, id, temp, note FROM auto_many_types ORDER BY timestamp LIMIT 1")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    host\tid\ttemp\tnote
                                    srv-0\t0\t20.0\trow-0
                                    """
                    );
            assertQuery("SELECT host, id, temp, note FROM auto_many_types ORDER BY timestamp DESC LIMIT 1")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    host\tid\ttemp\tnote
                                    srv-1\t19\t21.9\trow-19
                                    """
                    );
        });
    }

    @Test
    public void testAutoFlushMultipleSplitsValueCorrectness() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(200)) {
                    for (int i = 0; i < 100; i++) {
                        sender.table("auto_splits")
                                .longColumn("id", i)
                                .doubleColumn("val", i * 1.5)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), sum(id) AS sum_id, min(id) AS min_id, max(id) AS max_id FROM auto_splits")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    count\tsum_id\tmin_id\tmax_id
                                    100\t4950\t0\t99
                                    """
                    );
        });
    }

    @Test
    public void testAutoFlushSingleRowExceedsMtu() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpSender sender = newSender(100)) {
                sender.table("exceed_mtu")
                        .stringColumn("big", "x".repeat(200));
                try {
                    sender.at(1_000_000L, ChronoUnit.MICROS);
                    Assert.fail("expected LineSenderException");
                } catch (LineSenderException e) {
                    Assert.assertTrue(e.getMessage().contains("single row exceeds maximum datagram size"));
                }
            }
        });
    }

    @Test
    public void testAutoFlushSingleRowExceedsMtuAfterReplay() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpSender sender = newSender(200)) {
                // Add 2 small committed rows that fit within 200 bytes
                sender.table("exceed_replay")
                        .longColumn("id", 1L)
                        .at(1_000_000L, ChronoUnit.MICROS);
                sender.table("exceed_replay")
                        .longColumn("id", 2L)
                        .at(2_000_000L, ChronoUnit.MICROS);
                // Start a row with a very large string that alone exceeds 200 bytes.
                // at() triggers maybeAutoFlush() -> cancel + flush + replay.
                // After replay, the single replayed row still exceeds the limit.
                sender.table("exceed_replay")
                        .longColumn("id", 3L)
                        .stringColumn("big", "x".repeat(200));
                try {
                    sender.at(3_000_000L, ChronoUnit.MICROS);
                    Assert.fail("expected LineSenderException");
                } catch (LineSenderException e) {
                    Assert.assertTrue(e.getMessage().contains("single row exceeds maximum datagram size"));
                }
            }
        });
    }

    @Test
    public void testAutoFlushSmallMtu() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(200)) {
                    for (int i = 0; i < 50; i++) {
                        sender.table("auto_small")
                                .doubleColumn("value", i * 1.1)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
                Assert.assertTrue(
                        "expected multiple datagrams, got " + receiver.getProcessedCount(),
                        receiver.getProcessedCount() > 1
                );
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM auto_small")
                    .noLeakCheck()
                    .returnsOnce("count\n50\n");
        });
    }

    @Test
    public void testAutoFlushValueCorrectness() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(200)) {
                    for (int i = 0; i < 50; i++) {
                        sender.table("auto_values")
                                .doubleColumn("value", i * 2.5)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT min(value) AS min_val, max(value) AS max_val FROM auto_values")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    min_val\tmax_val
                                    0.0\t122.5
                                    """
                    );
            assertQuery("SELECT value FROM auto_values ORDER BY timestamp LIMIT 1")
                    .noLeakCheck()
                    .returnsOnce("value\n0.0\n");
            assertQuery("SELECT value FROM auto_values ORDER BY timestamp DESC LIMIT 1")
                    .noLeakCheck()
                    .returnsOnce("value\n122.5\n");
        });
    }

    @Test
    public void testAutoFlushWithAtNow() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(200)) {
                    for (int i = 0; i < 30; i++) {
                        sender.table("auto_at_now")
                                .longColumn("id", i)
                                .doubleColumn("val", i * 0.5);
                        sender.atNow();
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), min(id) AS min_id, max(id) AS max_id FROM auto_at_now")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    count\tmin_id\tmax_id
                                    30\t0\t29
                                    """
                    );
        });
    }

    @Test
    public void testAutoFlushWithString() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(300)) {
                    for (int i = 0; i < 50; i++) {
                        sender.table("auto_string")
                                .stringColumn("msg", "hello-" + i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
                Assert.assertTrue(
                        "expected multiple datagrams, got " + receiver.getProcessedCount(),
                        receiver.getProcessedCount() > 1
                );
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM auto_string")
                    .noLeakCheck()
                    .returnsOnce("count\n50\n");
        });
    }

    @Test
    public void testAutoFlushWithSymbol() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(200)) {
                    for (int i = 0; i < 50; i++) {
                        sender.table("auto_sym")
                                .symbol("host", "srv-" + (i % 5))
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
                Assert.assertTrue(
                        "expected multiple datagrams, got " + receiver.getProcessedCount(),
                        receiver.getProcessedCount() > 1
                );
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM auto_sym")
                    .noLeakCheck()
                    .returnsOnce("count\n50\n");
        });
    }

    @Test
    public void testCancelRowAfterAutoFlush() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(200)) {
                    // Fill up enough rows to ensure auto-flush triggers on the next at()
                    for (int i = 0; i < 10; i++) {
                        sender.table("cancel_after_af")
                                .longColumn("id", i)
                                .doubleColumn("val", i * 1.0)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    // Start a new row, then cancel it
                    sender.table("cancel_after_af")
                            .longColumn("id", 999L)
                            .doubleColumn("val", 999.0);
                    sender.cancelRow();
                    // Add one more valid row
                    sender.table("cancel_after_af")
                            .longColumn("id", 10L)
                            .doubleColumn("val", 10.0)
                            .at(1_000_010L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), max(id) AS max_id FROM cancel_after_af")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    count\tmax_id
                                    11\t10
                                    """
                    );
        });
    }

    @Test
    public void testCancelRowBetweenCompleteRows() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    // Row 1 -- complete
                    sender.table("cancel_between")
                            .longColumn("id", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    // Row 2 -- partial, then cancelled
                    sender.table("cancel_between")
                            .longColumn("id", 99L)
                            .doubleColumn("noise", 123.456);
                    sender.cancelRow();
                    // Row 3 -- complete
                    sender.table("cancel_between")
                            .longColumn("id", 3L)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT id FROM cancel_between ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    id
                                    1
                                    3
                                    """
                    );
        });
    }

    @Test
    public void testCancelRowDiscardsPartialRow() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    // Partial row -- cancelled
                    sender.table("cancel_partial")
                            .longColumn("id", 42L)
                            .stringColumn("note", "discard me");
                    sender.cancelRow();
                    // Complete row
                    sender.table("cancel_partial")
                            .longColumn("id", 1L)
                            .stringColumn("note", "keep me")
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT id, note FROM cancel_partial ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    id\tnote
                                    1\tkeep me
                                    """
                    );
        });
    }

    @Test
    public void testCancelRowNoOpWhenNoRowInProgress() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("cancel_noop");
                    sender.cancelRow();
                    // Normal row after no-op cancel
                    sender.table("cancel_noop")
                            .longColumn("id", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT id FROM cancel_noop")
                    .noLeakCheck()
                    .returnsOnce("id\n1\n");
        });
    }

    @Test
    public void testCloseFlushes() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                // No explicit flush -- sender close should flush
                try (QwpUdpSender sender = newSender()) {
                    sender.table("close_flush")
                            .symbol("host", "srv-1")
                            .doubleColumn("usage", 50.0)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("close_flush")
                            .symbol("host", "srv-2")
                            .doubleColumn("usage", 60.0)
                            .at(2_000_000L, ChronoUnit.MICROS);
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM close_flush")
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
        });
    }

    @Test
    public void testCommitIntervalDelaysSparseDatagramCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table timer_commit (ts timestamp, v long) timestamp(ts) partition by DAY WAL WITH maxUncommittedRows=1000, o3MaxLag=1s");

            // Freeze the engine clock so the commit-interval timer is driven
            // explicitly by the test rather than by wall-clock time. Both the
            // receiver and the per-table commit deadline read this same clock,
            // so while it is frozen the interval-based commit provably cannot
            // fire. This removes the race where a slow agent lets the short
            // commit interval elapse inside the very runSerially() call that
            // first processes the datagram, committing the row before the test
            // can observe it still buffered.
            final long baseMicros = 1_700_000_000_000_000L;
            setCurrentMicros(baseMicros);

            try (QwpUdpReceiver receiver = receiverFactory.create(TIMER_COMMIT_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("timer_commit")
                            .longColumn("v", 1)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }

                // UDP loopback delivery is not synchronous with send(): the datagram may
                // still be in flight through the kernel after the sender has closed. Spin
                // until the receiver observes it. The clock is frozen, so no interval-based
                // commit can fire during this wait.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                boolean received = false;
                while (System.nanoTime() < deadline) {
                    if (receiver.runSerially()) {
                        received = true;
                        break;
                    }
                    Os.pause();
                }
                Assert.assertTrue("receiver did not process the datagram", received);
                drainWalQueue();
                assertQuery("SELECT count() FROM timer_commit")
                        .noLeakCheck()
                        .returnsOnce("count\n0\n");

                // Advance the clock past the commit interval; the next serial run
                // fires the interval-based commit and the row becomes visible.
                setCurrentMicros(baseMicros + TimeUnit.SECONDS.toMicros(1));
                receiver.runSerially();
                drainWalQueue();
                assertQuery("SELECT count() FROM timer_commit")
                        .noLeakCheck()
                        .returnsOnce("count\n1\n");
            }
        });
    }

    @Test
    public void testDatagramTriggeredCommitResetsUncommittedDatagramCount() throws Exception {
        final QwpUdpReceiverConfiguration conf = new DefaultQwpUdpReceiverConfiguration() {
            @Override
            public long getCommitInterval() {
                return TimeUnit.SECONDS.toMillis(5);
            }

            @Override
            public int getMaxUncommittedDatagrams() {
                return 2;
            }

            @Override
            public int getPort() {
                return PORT;
            }

            @Override
            public boolean isOwnThread() {
                return false;
            }
        };

        assertMemoryLeak(() -> {
            execute("create table datagram_trigger_reset (ts timestamp, v long) timestamp(ts) partition by DAY WAL WITH maxUncommittedRows=2, o3MaxLag=1s");

            try (InspectingQwpUdpReceiver receiver = new InspectingQwpUdpReceiver(conf, engine)) {
                sendSingleRow(1L, 1_000_000L);
                drainReceiver(receiver);
                drainWalQueue();
                assertQuery("SELECT count() FROM datagram_trigger_reset")
                        .noLeakCheck()
                        .returnsOnce("count\n0\n");
                Assert.assertEquals(1, receiver.getTotalCount());

                sendSingleRow(2L, 2_000_000L);
                drainReceiver(receiver);
                drainWalQueue();
                assertQuery("SELECT count() FROM datagram_trigger_reset")
                        .noLeakCheck()
                        .returnsOnce("count\n2\n");
                Assert.assertEquals(0, receiver.getTotalCount());

                sendSingleRow(3L, 3_000_000L);
                drainReceiver(receiver);
                drainWalQueue();
                assertQuery("SELECT count() FROM datagram_trigger_reset")
                        .noLeakCheck()
                        .returnsOnce("count\n2\n");
                Assert.assertEquals(1, receiver.getTotalCount());
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM datagram_trigger_reset")
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
        });
    }

    @Test
    public void testDeferredArrayColumnDimensionalityMismatchRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_udp_array_deferred_schema_mismatch (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_deferred_schema_mismatch");
                    sender.stageNullDoubleArrayForTest("arr");
                    sender.at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT * FROM qwp_udp_array_deferred_schema_mismatch")
                    .noLeakCheck()
                    .returnsOnce("ts\n1970-01-01T00:00:01.000000Z\n");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_deferred_schema_mismatch")
                            .doubleArray("arr", new double[]{1.0, 2.0})
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_deferred_schema_mismatch ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("arr\nnull\n[1.0,2.0]\n");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_deferred_schema_mismatch")
                            .doubleArray("arr", new double[][]{{3.0, 4.0}})
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM qwp_udp_array_deferred_schema_mismatch")
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
            assertQuery("SELECT arr FROM qwp_udp_array_deferred_schema_mismatch ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("arr\nnull\n[1.0,2.0]\n");
        });
    }

    @Test
    public void testExistingArrayColumnDimensionalityMismatchRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_udp_array_schema_mismatch (arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_schema_mismatch")
                            .doubleArray("arr", new double[][]{{1.0, 2.0}})
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM qwp_udp_array_schema_mismatch")
                    .noLeakCheck()
                    .returnsOnce("count\n0\n");
            assertQuery("SELECT \"column\" FROM table_columns('qwp_udp_array_schema_mismatch') ORDER BY \"column\"")
                    .noLeakCheck()
                    .returnsOnce("column\narr\nts\n");
        });
    }

    @Test
    public void testManyDatagramsWithLowCommitRate() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    for (int i = 0; i < 20; i++) {
                        sender.table("low_commit")
                                .longColumn("v", i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                        sender.flush();
                    }
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), sum(v) FROM low_commit")
                    .noLeakCheck()
                    .returnsOnce("count\tsum\n20\t190\n");
        });
    }

    @Test
    public void testMixedArrayDimensionalityBatchRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_udp_array_mixed_dims (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_mixed_dims")
                            .doubleArray("arr", new double[]{1.0, 2.0})
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("qwp_udp_array_mixed_dims")
                            .doubleArray("arr", new double[][]{{3.0, 4.0}})
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM qwp_udp_array_mixed_dims")
                    .noLeakCheck()
                    .returnsOnce("count\n0\n");
            assertQuery(
                    """
                            SELECT "column" FROM table_columns('qwp_udp_array_mixed_dims') ORDER BY "column"
                            """
            )
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    column
                                    ts
                                    """
                    );
        });
    }

    @Test
    public void testMixedNullAndNonNullArrayRowsAutoCreateTable() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_mixed_batch_new_table");
                    sender.stageNullDoubleArrayForTest("arr");
                    sender.at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("qwp_udp_array_mixed_batch_new_table")
                            .doubleArray("arr", cube())
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_mixed_batch_new_table ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("arr\nnull\n[[[1.0,2.0],[3.0,4.0]],[[5.0,6.0],[7.0,8.0]]]\n");
        });
    }

    @Test
    public void testMixedNullAndNonNullArrayRowsExistingTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_udp_array_mixed_batch_existing (arr DOUBLE[][][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_mixed_batch_existing");
                    sender.stageNullDoubleArrayForTest("arr");
                    sender.at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("qwp_udp_array_mixed_batch_existing")
                            .doubleArray("arr", cube())
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_mixed_batch_existing ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("arr\nnull\n[[[1.0,2.0],[3.0,4.0]],[[5.0,6.0],[7.0,8.0]]]\n");
        });
    }

    @Test
    public void testMultiRow() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    for (int i = 0; i < 10; i++) {
                        sender.table("multi_row")
                                .longColumn("value", i * 10L)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), sum(value) FROM multi_row")
                    .noLeakCheck()
                    .returnsOnce("count\tsum\n10\t450\n");
        });
    }

    @Test
    public void testMultiTable() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    for (int i = 0; i < 3; i++) {
                        sender.table("table_a")
                                .longColumn("x", i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    for (int i = 0; i < 5; i++) {
                        sender.table("table_b")
                                .longColumn("y", i * 100L)
                                .at(2_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM table_a")
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            assertQuery("SELECT count() FROM table_b")
                    .noLeakCheck()
                    .returnsOnce("count\n5\n");
        });
    }

    @Test
    public void testMultiTableDifferentSchemas() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("schema_a")
                            .symbol("region", "us-east")
                            .doubleColumn("temp", 22.5)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("schema_b")
                            .longColumn("count", 42L)
                            .stringColumn("label", "alpha")
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT region, temp FROM schema_a")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    region\ttemp
                                    us-east\t22.5
                                    """
                    );
            assertQuery("SELECT count, label FROM schema_b")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    count\tlabel
                                    42\talpha
                                    """
                    );
        });
    }

    @Test
    public void testMultiTableInterleavedRows() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("interleave_a")
                            .longColumn("x", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("interleave_b")
                            .longColumn("y", 10L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.table("interleave_a")
                            .longColumn("x", 2L)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.table("interleave_b")
                            .longColumn("y", 20L)
                            .at(4_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT x FROM interleave_a ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    x
                                    1
                                    2
                                    """
                    );
            assertQuery("SELECT y FROM interleave_b ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    y
                                    10
                                    20
                                    """
                    );
        });
    }

    @Test
    public void testMultiTableSeparateFlushes() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("sep_flush_a")
                            .longColumn("v", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("sep_flush_a")
                            .longColumn("v", 2L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();

                    sender.table("sep_flush_b")
                            .longColumn("v", 10L)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.table("sep_flush_b")
                            .longColumn("v", 20L)
                            .at(4_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), sum(v) FROM sep_flush_a")
                    .noLeakCheck()
                    .returnsOnce("count\tsum\n2\t3\n");
            assertQuery("SELECT count(), sum(v) FROM sep_flush_b")
                    .noLeakCheck()
                    .returnsOnce("count\tsum\n2\t30\n");
        });
    }

    @Test
    public void testMultiTableSwitchBackToSameTable() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("switchback_a")
                            .longColumn("x", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("switchback_b")
                            .longColumn("y", 10L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    // Switch back to table_a
                    sender.table("switchback_a")
                            .longColumn("x", 2L)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT x FROM switchback_a ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    x
                                    1
                                    2
                                    """
                    );
            assertQuery("SELECT count() FROM switchback_b")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testMultipleDatagrams() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    // First datagram
                    sender.table("multi_dgram")
                            .longColumn("v", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();

                    // Second datagram
                    sender.table("multi_dgram")
                            .longColumn("v", 2L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();

                    // Third datagram
                    sender.table("multi_dgram")
                            .longColumn("v", 3L)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count(), sum(v) FROM multi_dgram")
                    .noLeakCheck()
                    .returnsOnce("count\tsum\n3\t6\n");
        });
    }

    @Test
    public void testNullOnlyArrayColumnCreationIsDeferredDuringTableAutoCreate() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_new_table_deferred");
                    sender.stageNullDoubleArrayForTest("arr");
                    sender.at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT * FROM qwp_udp_array_new_table_deferred")
                    .noLeakCheck()
                    .returnsOnce("timestamp\n1970-01-01T00:00:01.000000Z\n");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_new_table_deferred")
                            .doubleArray("arr", cube())
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_new_table_deferred ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("arr\nnull\n[[[1.0,2.0],[3.0,4.0]],[[5.0,6.0],[7.0,8.0]]]\n");
        });
    }

    @Test
    public void testNullOnlyArrayColumnCreationIsDeferredUntilFirstNonNullBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_udp_array_deferred (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_deferred");
                    sender.stageNullDoubleArrayForTest("arr");
                    sender.at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT * FROM qwp_udp_array_deferred")
                    .noLeakCheck()
                    .returnsOnce("ts\n1970-01-01T00:00:01.000000Z\n");

            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("qwp_udp_array_deferred")
                            .doubleArray("arr", cube())
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT arr FROM qwp_udp_array_deferred ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("arr\nnull\n[[[1.0,2.0],[3.0,4.0]],[[5.0,6.0],[7.0,8.0]]]\n");
        });
    }

    @Test
    public void testNullableColumn() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    // Row with string
                    sender.table("nullable_test")
                            .longColumn("id", 1L)
                            .stringColumn("note", "hello")
                            .at(1_000_000L, ChronoUnit.MICROS);
                    // Row without string (null)
                    sender.table("nullable_test")
                            .longColumn("id", 2L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    // Row with string again
                    sender.table("nullable_test")
                            .longColumn("id", 3L)
                            .stringColumn("note", "world")
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT id, note FROM nullable_test ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    id\tnote
                                    1\thello
                                    2\t
                                    3\tworld
                                    """
                    );
        });
    }

    @Test
    public void testNullableDouble() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("nullable_double")
                            .longColumn("id", 1L)
                            .doubleColumn("temperature", 36.6)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("nullable_double")
                            .longColumn("id", 2L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.table("nullable_double")
                            .longColumn("id", 3L)
                            .doubleColumn("temperature", 38.1)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT id, temperature FROM nullable_double ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    id\ttemperature
                                    1\t36.6
                                    2\tnull
                                    3\t38.1
                                    """
                    );
        });
    }

    @Test
    public void testNullableLong() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("nullable_long")
                            .longColumn("id", 1L)
                            .longColumn("count", 100L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.table("nullable_long")
                            .longColumn("id", 2L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.table("nullable_long")
                            .longColumn("id", 3L)
                            .longColumn("count", 300L)
                            .at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT id, count FROM nullable_long ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    id\tcount
                                    1\t100
                                    2\tnull
                                    3\t300
                                    """
                    );
        });
    }

    @Test
    public void testSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("single_row")
                            .symbol("host", "srv-1")
                            .doubleColumn("usage", 73.2)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT * FROM single_row")
                    .noLeakCheck()
                    .returnsOnce(
                            """
                                    host\tusage\ttimestamp
                                    srv-1\t73.2\t1970-01-01T00:00:01.000000Z
                                    """
                    );
        });
    }

    @Test
    public void testSpellingsOfOneTableShareOneWriter() throws Exception {
        // The sender sends a datagram per spelling of a table name, and the engine resolves
        // "udp_tä" and "UDP_TÄ" to one table. The receiver folded only ASCII case, kept a
        // writer per non-ASCII spelling, and committed the rows once per writer.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"udp_tä\" (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("udp_tä");
            final long txnBefore = engine.getTableSequencerAPI().lastTxn(token);
            try (QwpUdpReceiver receiver = receiverFactory.create(CLOSE_COMMIT_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    for (int i = 0; i < 6; i++) {
                        sender.table((i & 1) == 0 ? "udp_tä" : "UDP_TÄ")
                                .longColumn("v", i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (receiver.getProcessedCount() < 2 && System.nanoTime() < deadline) {
                    receiver.runSerially();
                    Os.pause();
                }
                Assert.assertEquals("a datagram per spelling", 2, receiver.getProcessedCount());
                Assert.assertEquals("one writer", 1, receiver.getCachedTableCount());
                Assert.assertEquals("nothing commits before close", txnBefore, engine.getTableSequencerAPI().lastTxn(token));
            }
            Assert.assertEquals("one transaction", txnBefore + 1, engine.getTableSequencerAPI().lastTxn(token));
            drainWalQueue();
            assertQuery("SELECT count(), sum(v) FROM \"UDP_Tä\"")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n6\t15\n");
        });
    }

    @Test
    public void testSymbolRoundTrip() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    for (int i = 0; i < 5; i++) {
                        sender.table("sym_trip")
                                .symbol("region", "region-" + i)
                                .longColumn("val", i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM sym_trip")
                    .noLeakCheck()
                    .returnsOnce("count\n5\n");
            assertQuery("SELECT count_distinct(region) AS count_distinct FROM sym_trip")
                    .noLeakCheck()
                    .returnsOnce("count_distinct\n5\n");
        });
    }

    @Test
    public void testTableSwitchTriggersFlush() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender(65_535)) {
                    // Add rows to table "a"
                    for (int i = 0; i < 3; i++) {
                        sender.table("switch_a")
                                .longColumn("x", i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    // This table switch should flush "switch_a" immediately
                    sender.table("switch_b");

                    // Drain and assert switch_a arrived before any explicit flush
                    drainReceiver(receiver);
                    drainWalQueue();
                    assertQuery("SELECT count(), sum(x) FROM switch_a")
                            .noLeakCheck()
                            .returnsOnce("count\tsum\n3\t3\n");

                    // Now complete switch_b and flush it separately
                    sender.longColumn("y", 100L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM switch_b")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testUdpAlterColumnTypeRefreshesCachedTableUpdateDetails() throws Exception {
        // ALTER COLUMN ... TYPE keeps the table's TableToken and only bumps its
        // metadata version. Staleness was judged by token identity alone, which
        // catches a DROP but never an ALTER -- so the cached details, and the
        // writer they hold, kept the old column type. On UDP that is unbounded:
        // the receiver has ONE cache for every sender and no reconnect to heal
        // it, so a single ALTER silently corrupts or refuses that column's rows
        // from then on.
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                execute("CREATE TABLE alter_type (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                try (QwpUdpSender sender = newSender()) {
                    sender.table("alter_type").longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                execute("ALTER TABLE alter_type ALTER COLUMN v TYPE DOUBLE");
                drainWalQueue();

                // A fresh sender, so the CLIENT's per-buffer type binding is new
                // and the only stale view left is the receiver's cached one.
                // The 2.5 value MUST stay non-integral: a stale LONG writer
                // refuses a precision-losing double, so the datagram drops and
                // unfixed code goes red. The integral 3.0 covers the other
                // failure half -- unfixed code silently coerces it to LONG 3.
                // Both rows travel in one datagram to avoid a receive race.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("alter_type").doubleColumn("v", 2.5).at(2_000_000L, ChronoUnit.MICROS);
                    sender.table("alter_type").doubleColumn("v", 3.0).at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                assertQuery("SELECT v FROM alter_type ORDER BY timestamp")
                        .noLeakCheck()
                        .expectSize()
                        .returns("v\n1.0\n2.5\n3.0\n");
            }
        });
    }

    @Test
    public void testUdpDropEvictsOnlyDroppedTableCoCachedTableSurvives() throws Exception {
        // A dropped table must be evicted without disturbing other tables cached
        // in the same receiver: the survivor keeps its data and remains writable.
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("surv_keep").symbol("host", "k0").doubleColumn("v", 1.0).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                    sender.table("surv_drop").symbol("host", "d0").doubleColumn("v", 2.0).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver, 2);
                drainWalQueue();
                Assert.assertEquals("both tables cached", 2, receiver.getCachedTableCount());

                execute("DROP TABLE surv_drop");
                drainWalQueue();

                // Write the survivor again -> drives a commit cycle that must evict
                // the dropped table only.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("surv_keep").symbol("host", "k1").doubleColumn("v", 3.0).at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                Assert.assertEquals("only the survivor remains cached", 1, receiver.getCachedTableCount());
                assertQuery("SELECT count() FROM surv_keep")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n2\n");
            }
        });
    }

    @Test
    public void testUdpDroppedTableEvictedByIntervalCommitPath() throws Exception {
        // The datagram-triggered commit path (commitAllBestEffort) is covered by
        // the tests above; this covers the sibling interval path (commitWalTables)
        // in the storm condition it actually guards against: a FULLY COMMITTED then
        // dropped table (zero uncommitted rows). In that case commit() short-circuits
        // without a CommitFailedException.isTableDropped(), so the pre-existing
        // eviction never fires - only the new token-staleness guard evicts it. We
        // co-cache an active table so the interval timer keeps calling
        // commitWalTables, which must then evict the dropped table.
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(TIMER_COMMIT_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("timer_active").symbol("host", "a0").doubleColumn("v", 1.0).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                    sender.table("timer_drop").symbol("host", "d0").doubleColumn("v", 2.0).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                // Receive both datagrams first so both tables are autocreated;
                // otherwise assertQuery below could hit a not-yet-created table
                // and throw a CairoException that assertEventually does not catch.
                drainReceiver(receiver, 2);
                // Let the interval timer commit both tables (both now zero-uncommitted).
                TestUtils.assertEventually(() -> {
                    receiver.runSerially();
                    drainWalQueue();
                    assertQuery("SELECT count() FROM timer_drop").noLeakCheck()
                            .expectSize()
                            .noRandomAccess().returns("count\n1\n");
                    assertQuery("SELECT count() FROM timer_active").noLeakCheck()
                            .expectSize()
                            .noRandomAccess().returns("count\n1\n");
                }, 10);
                Assert.assertEquals("both tables cached", 2, receiver.getCachedTableCount());

                execute("DROP TABLE timer_drop");
                drainWalQueue();

                // Keep the active table producing so the interval timer keeps firing
                // commitWalTables; that cycle must evict the dropped (zero-row) table.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("timer_active").symbol("host", "a1").doubleColumn("v", 3.0).at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                // Eviction of the dropped table and the survivor's interval
                // commit happen on independent schedules: the staleness check
                // fires on every pass, the commit only when the 50 ms interval
                // elapses. Assert both inside one eventually-loop so the test
                // does not exit between the two.
                TestUtils.assertEventually(() -> {
                    receiver.runSerially();
                    Assert.assertEquals("interval commit path should evict the dropped table", 1, receiver.getCachedTableCount());
                    drainWalQueue();
                    assertQuery("SELECT count() FROM timer_active")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n2\n");
                }, 10);
            }
        });
    }

    @Test
    public void testUdpDroppedTableIsEvictedFromCacheNotRetriedForever() throws Exception {
        // A fully committed TUD has zero pending rows, so commit() returns without
        // surfacing CommitFailedException.isTableDropped(). The token check must
        // still evict the dropped table on the next commit cycle.
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("storm_dropped")
                            .symbol("host", "h0")
                            .doubleColumn("v", 1.0)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();
                assertQuery("SELECT count() FROM storm_dropped")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
                Assert.assertEquals("dropped table should be cached before the drop", 1, receiver.getCachedTableCount());

                // Drop the table but do NOT write it again. The stale TUD lingers
                // in the cache until a commit cycle evicts it.
                execute("DROP TABLE storm_dropped");
                drainWalQueue();

                // Drive a commit cycle by writing an unrelated table. With
                // maxUncommittedDatagrams=1 this datagram forces commitAllBestEffort,
                // which iterates the stale storm_dropped TUD and must evict it.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("storm_other")
                            .symbol("host", "h1")
                            .doubleColumn("v", 2.0)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                // Only storm_other remains; storm_dropped was evicted (not retained
                // and retried forever).
                Assert.assertEquals("dropped table's stale TUD should be evicted", 1, receiver.getCachedTableCount());
                assertQuery("SELECT count() FROM storm_other")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
            }
        });
    }

    @Test
    public void testUdpExternallyRecreatedTableReplacesStaleCachedWriter() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("recreate_external")
                            .longColumn("v", 1L)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                execute("DROP TABLE recreate_external");
                execute("CREATE TABLE recreate_external (v LONG, timestamp TIMESTAMP) " +
                        "TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                try (QwpUdpSender sender = newSender()) {
                    sender.table("recreate_external")
                            .longColumn("v", 2L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }

            drainWalQueue();
            assertQuery("SELECT v FROM recreate_external")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n2\n");
        });
    }

    @Test
    public void testUdpMultipleDroppedTablesEvictedInSingleCommitCycle() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    for (int i = 0; i < 3; i++) {
                        sender.table("multi_drop_" + i)
                                .longColumn("v", i)
                                .at(1_000_000L + i, ChronoUnit.MICROS);
                        sender.flush();
                    }
                }
                drainReceiver(receiver, 3);
                Assert.assertEquals(3, receiver.getCachedTableCount());

                for (int i = 0; i < 3; i++) {
                    execute("DROP TABLE multi_drop_" + i);
                }
                drainWalQueue();

                try (QwpUdpSender sender = newSender()) {
                    sender.table("multi_drop_survivor")
                            .longColumn("v", 1L)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                Assert.assertEquals(1, receiver.getCachedTableCount());
            }
        });
    }

    @Test
    public void testUdpReinsertAfterDropDoesNotDistressStaleCachedWriter() throws Exception {
        // After DROP, the name-keyed cache can retain a TUD bound to the old WAL
        // writer. The next datagram must evict that TUD and create a fresh writer.
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("reinsert_after_drop")
                            .symbol("host", "h0")
                            .doubleColumn("v", 1.0)
                            .at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();
                assertQuery("SELECT count() FROM reinsert_after_drop")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");

                // Drop the table out from under the receiver's cached TUD.
                execute("DROP TABLE reinsert_after_drop");
                drainWalQueue();

                // Write again through the same receiver. This datagram recreates
                // the table after the cache evicts the stale TUD.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("reinsert_after_drop")
                            .symbol("host", "h1")
                            .doubleColumn("v", 2.0)
                            .at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                assertQuery("SELECT count() FROM reinsert_after_drop")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
            }
        });
    }

    @Test
    public void testUdpRenameAndRecreateRoutesRowsToNewTable() throws Exception {
        // C1 regression: after RENAME TABLE t TO t2 + CREATE TABLE t, the cached
        // entry for "t" is still bound to what is now t2's writer. The staleness
        // gate alone reports "not stale" (the dir still resolves), and goActive()
        // would replay the rename into the writer, defeating the sequencer's
        // token check -- rows sent for "t" would land in t2. The cache must
        // instead evict the entry and rebuild it against the new "t".
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                execute("CREATE TABLE ren (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                try (QwpUdpSender sender = newSender()) {
                    sender.table("ren").longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                execute("RENAME TABLE ren TO ren_old");
                execute("CREATE TABLE ren (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                drainWalQueue();

                try (QwpUdpSender sender = newSender()) {
                    sender.table("ren").longColumn("v", 2).at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                assertQuery("SELECT v FROM ren")
                        .noLeakCheck()
                        .expectSize()
                        .returns("v\n2\n");
                assertQuery("SELECT v FROM ren_old")
                        .noLeakCheck()
                        .expectSize()
                        .returns("v\n1\n");
            }
        });
    }

    @Test
    public void testUdpRenameAndRecreateSalvagesBufferedRows() throws Exception {
        // Companion to testUdpRenameAndRecreateRoutesRowsToNewTable that PINS
        // the salvage premise: v=1 is still buffered (uncommitted) when the
        // rename+recreate lands, so the eviction on the next lookup must
        // salvage it into the renamed table rather than discard it.
        //
        // LOW_COMMIT_RATE_CONF does not work here: its getMaxUncommittedDatagrams()
        // = 1 force-commits after every datagram that leaves rows buffered, so
        // v=1 is already committed and WAL-applied before the rename and the
        // premise assertion below fails with count=1 (confirmed experimentally).
        // This local config disables both commit triggers -- a nearly-infinite
        // commit interval and an effectively unbounded uncommitted-datagram
        // count -- so v=1 provably stays buffered until the receiver closes.
        QwpUdpReceiverConfiguration bufferedConf = new DefaultQwpUdpReceiverConfiguration() {
            @Override
            public long getCommitInterval() {
                return Long.MAX_VALUE / 4;
            }

            @Override
            public int getMaxUncommittedDatagrams() {
                return Integer.MAX_VALUE;
            }

            @Override
            public int getPort() {
                return PORT;
            }

            @Override
            public boolean isOwnThread() {
                return false;
            }
        };
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(bufferedConf, engine)) {
                execute("CREATE TABLE sal_udp (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                try (QwpUdpSender sender = newSender()) {
                    sender.table("sal_udp").longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                drainWalQueue();

                // Pin the premise: nothing is committed yet -- v=1 is buffered in
                // the cached writer. If this fails, the receiver config commits
                // too eagerly and the salvage path is not being exercised.
                assertQuery("SELECT count() FROM sal_udp")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n0\n");

                execute("RENAME TABLE sal_udp TO sal_udp_old");
                execute("CREATE TABLE sal_udp (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                drainWalQueue();

                // The next datagram's lookup finds the entry stale (old name
                // re-used), salvages v=1 into sal_udp_old and rebuilds against
                // the new sal_udp.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("sal_udp").longColumn("v", 2).at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
            }
            // Receiver close commits v=2 best-effort; drain and assert the split.
            drainWalQueue();
            assertQuery("SELECT v FROM sal_udp_old")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n1\n");
            assertQuery("SELECT v FROM sal_udp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n2\n");
        });
    }

    @Test
    public void testUdpSegmentRollFailureOnIdleTableHeals() throws Exception {
        // A failed segment roll distresses the cached writer while it holds no rows.
        // The next lookup evicts it, so only two datagrams are lost.
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 1);
        final AtomicBoolean isMkdirsFailing = new AtomicBoolean();
        ff = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                if (Utf8s.containsAscii(path, "udp_roll_fail") && isMkdirsFailing.compareAndSet(true, false)) {
                    return -1;
                }
                return super.mkdirs(path, mode);
            }
        };
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                // Datagram 1 creates the table and commits; the commit fills the
                // one-row segment, so the writer rolls it on its next row.
                sendRollFailRow(receiver, 1);
                Assert.assertEquals(1, receiver.getCachedTableCount());
                final long parseErrorsBefore = receiver.getDroppedParseErrorCount();
                final long staleBefore = receiver.getDroppedStaleTableCount();

                // Datagram 2 fails the segment roll and distresses the writer.
                isMkdirsFailing.set(true);
                sendRollFailRow(receiver, 2);
                Assert.assertFalse("test setup: the segment roll must fail", isMkdirsFailing.get());
                Assert.assertEquals(parseErrorsBefore + 1, receiver.getDroppedParseErrorCount());

                // Datagram 3 finds the distressed writer: the lookup evicts it
                // and refuses the datagram.
                sendRollFailRow(receiver, 3);
                Assert.assertEquals(staleBefore + 1, receiver.getDroppedStaleTableCount());
                Assert.assertEquals(0, receiver.getCachedTableCount());

                // Datagram 4 lands through a fresh writer.
                sendRollFailRow(receiver, 4);
                Assert.assertEquals(parseErrorsBefore + 1, receiver.getDroppedParseErrorCount());
                Assert.assertEquals(staleBefore + 1, receiver.getDroppedStaleTableCount());
            }
            drainWalQueue();
            assertQuery("SELECT v FROM udp_roll_fail")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v
                            1
                            4
                            """);
        });
    }

    @Test
    public void testUdpStaleTableWithBufferedRowsDropsDatagramAndHeals() throws Exception {
        // M4: end-to-end through processDatagram. A datagram buffers rows for a
        // table that is then DROPped WITHOUT a commit, so the cached TUD still
        // holds uncommitted rows. The next datagram for that name hits the
        // stale-TUD eviction throw; processDatagram drops the whole datagram
        // (no ack on UDP) and counts it as a stale-table drop (M6). A later
        // datagram recreates the table and its row lands (drop-and-heal).
        assertMemoryLeak(() -> {
            // RCVR_CONF keeps up to 10 datagrams uncommitted, so a single
            // datagram leaves its rows buffered (LOW_COMMIT_RATE_CONF would
            // force-commit after every datagram).
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                try (QwpUdpSender sender = newSender()) {
                    sender.table("udp_heal").symbol("host", "h0").doubleColumn("v", 1.0).at(1_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver, 1);
                Assert.assertEquals(1, receiver.getCachedTableCount());

                // Drop the table while its buffered row is still uncommitted.
                execute("DROP TABLE udp_heal");
                drainWalQueue();

                // Next datagram for the same name: the stale TUD still holds the
                // buffered row, so getTableUpdateDetails throws, the datagram is
                // dropped, and the stale TUD is evicted.
                long staleBefore = receiver.getDroppedStaleTableCount();
                try (QwpUdpSender sender = newSender()) {
                    sender.table("udp_heal").symbol("host", "h1").doubleColumn("v", 2.0).at(2_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver);
                Assert.assertEquals("stale-table drop must be counted separately",
                        staleBefore + 1, receiver.getDroppedStaleTableCount());
                Assert.assertEquals("stale TUD must be evicted", 0, receiver.getCachedTableCount());

                // Heal: a later datagram recreates the table and buffers its row.
                try (QwpUdpSender sender = newSender()) {
                    sender.table("udp_heal").symbol("host", "h2").doubleColumn("v", 3.0).at(3_000_000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver, 1);
                Assert.assertEquals(1, receiver.getCachedTableCount());
            }
            // close() commits buffered rows best-effort, so the healed row lands
            // while the rolled-back (v=1) and dropped-datagram (v=2) rows do not.
            drainWalQueue();
            assertQuery("SELECT v FROM udp_heal")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n3.0\n");
        });
    }

    @Test
    public void testUdpRepeatedDropRecreateChurnAlwaysLands() throws Exception {
        // The original footgun: a table repeatedly autocreated via UDP and
        // dropped under the SAME name through one long-lived receiver. Before the
        // fix, the first drop poisoned the name's cache entry permanently and
        // every later write was silently lost. Expected: every churn iteration
        // lands its row into a fresh table.
        assertMemoryLeak(() -> {
            try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, engine)) {
                for (int iter = 0; iter < 3; iter++) {
                    try (QwpUdpSender sender = newSender()) {
                        sender.table("churn_repeat")
                                .symbol("host", "h" + iter)
                                .doubleColumn("v", iter)
                                .at(1_000_000L + iter, ChronoUnit.MICROS);
                        sender.flush();
                    }
                    drainReceiver(receiver);
                    drainWalQueue();
                    assertQuery("SELECT count() FROM churn_repeat")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n1\n");

                    execute("DROP TABLE churn_repeat");
                    drainWalQueue();
                }
            }
        });
    }

    @Test
    public void testViewBlockOutsideFrozenZoneDropsOnlyItsDatagram() throws Exception {
        // A view block in the managed zone is refused as it appends: the receiver drops its datagram from that block
        // on and counts it. The datagram's earlier blocks and the other datagrams' rows stay buffered and commit, the
        // view's frozen-zone rows included.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES (1.0, '2024-09-10T09:10'), (2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW v AS (SELECT last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            // base max 12:00 and the limit put the boundary bucket floor at 11:00
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
            try (QwpUdpReceiver receiver = receiverFactory.create(RCVR_CONF, engine)) {
                final long parseErrorsBefore = receiver.getDroppedParseErrorCount();
                try (QwpUdpSender sender = newSender()) {
                    sender.table("v").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                    sender.flush();
                }
                drainReceiver(receiver, 1);
                try (QwpUdpSender sender = newSender()) {
                    sender.table("t").longColumn("val", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    sender.table("v").doubleColumn("price", 95.0).at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    sender.flush();
                }
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (receiver.getDroppedParseErrorCount() == parseErrorsBefore && System.nanoTime() < deadline) {
                    receiver.runSerially();
                    Os.pause();
                }
                Assert.assertEquals(parseErrorsBefore + 1, receiver.getDroppedParseErrorCount());
                Assert.assertEquals(2, receiver.getCachedTableCount());
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT val FROM t").noLeakCheck().expectSize().returns("val\n1\n");
            assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                    price\tts
                    7.0\t2024-09-10T08:00:00.000000Z
                    1.0\t2024-09-10T09:00:00.000000Z
                    2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    private static double[][][] cube() {
        return new double[][][]{
                {
                        {1.0, 2.0},
                        {3.0, 4.0}
                },
                {
                        {5.0, 6.0},
                        {7.0, 8.0}
                }
        };
    }

    // Keyed on the receiver's datagram counters, not runSerially()'s return:
    // the interval-commit branch also returns true, so with interleaved DDL
    // the boolean could report "received" before any datagram was handled.
    // processedCount + totalDroppedCount increases exactly once per handled
    // datagram, making progress unambiguous.
    private static String adaptiveRows(CairoEngine e) throws SqlException {
        final StringSink sink = new StringSink();
        e.print("select * from qwp_adaptive", sink);
        return sink.toString();
    }

    private static SeqTxnTracker adaptiveTracker(CairoEngine e) {
        return e.getTableSequencerAPI().getTxnTracker(e.verifyTableName("qwp_adaptive"));
    }

    private static void drainReceiver(QwpUdpReceiver receiver) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        long handledBefore = receiver.getProcessedCount() + receiver.getTotalDroppedCount();
        boolean hasEverProgressed = false;
        while (System.nanoTime() < deadline) {
            receiver.runSerially();
            long handledNow = receiver.getProcessedCount() + receiver.getTotalDroppedCount();
            if (handledNow > handledBefore) {
                handledBefore = handledNow;
                hasEverProgressed = true;
            } else if (hasEverProgressed) {
                break;
            }
            Os.pause();
        }
        Assert.assertTrue("timeout: receiver did not process any datagrams", hasEverProgressed);
    }

    // Deterministic drain for multi-datagram tests: the single-gap drainReceiver
    // above can break after only the first of several back-to-back datagrams is
    // processed (the second lands after the first empty poll). When a test knows
    // how many tables it expects cached, drain until that count is reached
    // instead of guessing at inter-datagram timing.
    private static void drainReceiver(QwpUdpReceiver receiver, int minCachedTables) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            receiver.runSerially();
            if (receiver.getCachedTableCount() >= minCachedTables) {
                return;
            }
            Os.pause();
        }
        Assert.assertTrue(
                "timeout: receiver cached " + receiver.getCachedTableCount() + " tables, expected " + minCachedTables,
                receiver.getCachedTableCount() >= minCachedTables
        );
    }

    private static void sendRollFailRow(QwpUdpReceiver receiver, long value) {
        try (QwpUdpSender sender = newSender()) {
            sender.table("udp_roll_fail").longColumn("v", value).at(value * 1_000_000L, ChronoUnit.MICROS);
            sender.flush();
        }
        drainReceiver(receiver);
    }

    private static QwpUdpSender newSender(int maxDatagramSize) {
        return new QwpUdpSender(NetworkFacadeImpl.INSTANCE, 0, LOCALHOST, PORT, 0, maxDatagramSize);
    }

    private static QwpUdpSender newSender() {
        return new QwpUdpSender(NetworkFacadeImpl.INSTANCE, 0, LOCALHOST, PORT, 0);
    }

    // A start in a fresh engine, which runs startup recovery, then applies the WAL.
    private static CairoEngine restartAdaptive(CairoEngine e) {
        e.releaseAllReaders();
        e.releaseAllWriters();
        e.releaseInactive();
        if (e != engine) {
            e.close();
        }
        final CairoEngine restarted = new CairoEngine(configuration);
        TestUtils.drainWalQueue(restarted);
        return restarted;
    }

    private static void sendSingleRow(long value, long timestampMicros) {
        try (QwpUdpSender sender = newSender()) {
            sender.table("datagram_trigger_reset")
                    .longColumn("v", value)
                    .at(timestampMicros, ChronoUnit.MICROS);
            sender.flush();
        }
    }

    // Two rows on day 1 + batch in one datagram, committed by the receiver, then applied.
    private void sendAdaptiveBatch(CairoEngine e, int batch) {
        try (QwpUdpReceiver receiver = receiverFactory.create(LOW_COMMIT_RATE_CONF, e)) {
            try (QwpUdpSender sender = newSender()) {
                for (int i = 0; i < 2; i++) {
                    sender.table("qwp_adaptive")
                            .longColumn("v", batch * 10L + i)
                            .at(1_704_067_200_000_000L + batch * 86_400_000_000L + i * 3_600_000_000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }
            drainReceiver(receiver);
        }
        TestUtils.drainWalQueue(e);
    }

    @FunctionalInterface
    public interface ReceiverFactory {
        QwpUdpReceiver create(QwpUdpReceiverConfiguration config, CairoEngine engine);
    }

    private static class InspectingQwpUdpReceiver extends QwpUdpReceiver {
        private InspectingQwpUdpReceiver(QwpUdpReceiverConfiguration configuration, CairoEngine engine) {
            super(configuration, engine);
        }

        private long getTotalCount() {
            return totalCount;
        }
    }
}
