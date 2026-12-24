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

package io.questdb.test;

import io.questdb.Bootstrap;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.http.client.HttpClient;
import io.questdb.client.cutlass.http.client.HttpClientFactory;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.ExhaustedReaderPool;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import static io.questdb.test.AbstractCairoTest.parseFloorPartialTimestamp;

/**
 * Backfill into a read-only partition of a materialized view over each ingestion protocol, driven by its real client.
 * A storage policy (Enterprise) seals view partitions, and the WAL apply skips the rows that land in one, so the view's
 * pre-commit check refuses rows that can fall into one: ILP/HTTP, QWP and pg-wire check a request's or a transaction's
 * view rows before any of its tables commits, and ILP/TCP refuses the view's commit. The refusal carries the
 * schema-mismatch marker, as the same rows would be refused again: ILP/HTTP answers it with a 400 that the sender does
 * not retry, and QWP with a terminal SCHEMA_MISMATCH. Rows in a writable partition of the view's frozen zone land.
 * Queries can hold every pooled reader of the view. The check needs none of them, so each protocol answers the same
 * then, and a load over /exec or /imp, which commits in batches, stores each row once. The check opens a reader of the
 * view, or reads the view's files, only when a read-only partition can hold the rows by what the view's WAL writer
 * knows, so most requests open none.
 * <p>
 * The server's engine seals a view partition the way Enterprise does, as {@code MatViewSealedZoneTest} does: an event
 * in the view's WAL whose apply sets the partition's read-only flag, see {@link SealingEngine}.
 */
public class ServerMainMatViewSealedBackfillTest extends AbstractBootstrapTest {
    private static final Log LOG = LogFactory.getLog(ServerMainMatViewSealedBackfillTest.class);
    // A WAL event type of a downstream distribution, see WalTxnType. Its apply makes the partition at the timestamp in
    // its payload read-only, as Enterprise's PARTITION_SEAL does.
    private static final byte SEAL_TXN_TYPE = 64;
    // view v's refusal of a row at 05:00 on its sealed day
    private static final String SEALED_REFUSAL = "backfill rows fall into a read-only partition of materialized view [view=v, "
            + "minRowTs=2024-09-09T05:00:00.000000Z, maxRowTs=2024-09-09T05:00:00.000000Z, partitionTs=2024-09-09T00:00:00.000000Z]";
    // view v's refusal of rows from 05:00 to 17:00 on its sealed day
    private static final String SEALED_DAY_REFUSAL = "backfill rows fall into a read-only partition of materialized view [view=v, "
            + "minRowTs=2024-09-09T05:00:00.000000Z, maxRowTs=2024-09-09T17:00:00.000000Z, partitionTs=2024-09-09T00:00:00.000000Z]";
    // the pooled readers of a table at the server's default settings, 10 segments of 32
    private static final int READER_POOL_CAPACITY = 320;
    // What the apply of the next seal waits for right before its commit, or null, see applySeal().
    private static final AtomicReference<CountDownLatch> beforeSealCommit = new AtomicReference<>();
    // How often an INSERT of the thread that started the server found no free reader of a view, see SealingEngine.
    private static final AtomicInteger busyViewReaders = new AtomicInteger();
    // How often the server's threads asked for a reader of a view, see SealingEngine.
    private static final AtomicInteger viewReaderOpens = new AtomicInteger();

    @Override
    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration(
                // count() reads as count, as in the servers that startWithEnvVariables() starts
                PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getPropertyPath() + "=false",
                // test_latched_counter()
                PropertyKey.DEBUG_ENABLE_TEST_FACTORIES.getPropertyPath() + "=true"
        ));
        dbPath.parent().$();
    }

    @Test
    public void testBackfillClientsOpenNoViewReader() throws Exception {
        // Each client sends two requests with a row of 2024-09-09 each, on one connection, the second one once the
        // view's WAL has applied the first. The check of a request's rows runs as the view commits, and over ILP/HTTP,
        // pg-wire and QWP also before any table commits. While the view has no read-only partition, as the refresh that
        // built it found, no check opens a reader of the view. Then an earlier day is sealed ahead of each client: the
        // first check of its first request opens a reader, and what it finds serves all checks after it.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createView(serverMain, engine, "DAY", "select 'a', x::double, timestamp_sequence('2024-09-01T12:00', 86_400_000_000L) from long_sequence(10)");
                final StringSink expectedRows = new StringSink();
                expectedRows.put("price\tts\n");
                for (boolean isSealing : new boolean[]{false, true}) {
                    try (Sender sender = newHttpSender(serverMain)) {
                        sendTwoRequests(engine, "ILP/HTTP", isSealing ? "2024-09-01" : null, expectedRows, price -> {
                            writeViewRow(sender, price, "2024-09-09T05:00");
                            sender.flush();
                        });
                    }
                    try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                        sendTwoRequests(engine, "ILP/TCP", isSealing ? "2024-09-02" : null, expectedRows, price -> {
                            final long viewSeqTxn = seqTxn(engine, "v");
                            writeViewRow(sender, price, "2024-09-09T05:00");
                            sender.flush();
                            awaitSeqTxn(engine, "v", viewSeqTxn + 1);
                        });
                    }
                    try (
                            Connection connection = getConnection("admin", "quest", serverMain.getPgWireServerPort());
                            PreparedStatement insert = connection.prepareStatement("INSERT INTO v VALUES ('s', ?, '2024-09-09T05:00')")
                    ) {
                        sendTwoRequests(engine, "pg-wire INSERT", isSealing ? "2024-09-03" : null, expectedRows, price -> {
                            insert.setDouble(1, price);
                            Assert.assertEquals(1, insert.executeUpdate());
                        });
                        connection.setAutoCommit(false);
                        sendTwoRequests(engine, "pg-wire COMMIT", isSealing ? "2024-09-04" : null, expectedRows, price -> {
                            insert.setDouble(1, price);
                            Assert.assertEquals(1, insert.executeUpdate());
                            connection.commit();
                        });
                    }
                    final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
                    try (QwpWebSocketSender sender = newQwpSender("localhost:" + serverMain.getHttpServerPort(), errors::add)) {
                        sendTwoRequests(engine, "QWP", isSealing ? "2024-09-05" : null, expectedRows, price -> {
                            writeViewRow(sender, price, "2024-09-09T05:00");
                            Assert.assertTrue("the frame must be acknowledged", sender.awaitAckedFsn(sender.flushAndGetSequence(), 30_000));
                        });
                    }
                    Assert.assertTrue("errors: " + errors, errors.isEmpty());
                    try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
                        sendTwoRequests(engine, "/exec", isSealing ? "2024-09-06" : null, expectedRows, price -> Assert.assertEquals(
                                "200 {\"dml\":\"OK\"}",
                                ServerMainMatViewBackfillTest.execOverHttp(httpClient, serverMain, "INSERT INTO v VALUES ('s', " + price + ", '2024-09-09T05:00')")
                        ));
                        sendTwoRequests(engine, "/imp", isSealing ? "2024-09-07" : null, expectedRows, price -> TestUtils.assertContains(
                                importRow(httpClient, serverMain, price, "2024-09-09T05:00:00.000000Z"),
                                "{\"status\":\"OK\",\"location\":\"v\",\"rowsRejected\":0,\"rowsImported\":1,"
                        ));
                    }
                }
                serverMain.assertSql("select price, ts from v where sym = 's' order by price", expectedRows.toString());
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\nvalid\t\n"
                );
            }
        });
    }

    @Test
    public void testConcurrentBackfillAndSealFuzz() throws Exception {
        // INSERTs write rows into random hours of the view, which is partitioned by hour, while the server's workers
        // apply the view's WAL: the rows, the refreshes of new base rows, and a seal of one more hour before every
        // eighth INSERT, which then goes for that hour. Queries hold every pooled reader of the view during some of the
        // INSERTs, so that their checks read the view's partitions from the files that the workers commit to meanwhile.
        // Oracle: an INSERT into an hour without a sequenced seal lands, and the view holds its row once, whatever
        // seals later. One into an hour whose seal applied before the INSERT started is refused. While a seal waits to
        // be applied, the INSERT either lands or is refused, but the view never holds its row, as the seal applies
        // first. Every other seal commits only after an INSERT into its hour has landed, whose check found the hour
        // writable. The next INSERT into the hour, once the seal has applied, is refused all the same.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int steps = 100 * Integer.getInteger("questdb.fuzz.matview.backfill.rounds", 3);
        final int hourCount = steps / 4;
        createDummyConfiguration(
                // A refresh that finds no free reader of the view backs off, by default for a second and at most ten
                // times, after which the view would turn invalid.
                PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_LIMIT.getPropertyPath() + "=" + Integer.MAX_VALUE,
                PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT.getPropertyPath() + "=1",
                // 32 readers of a table, which take less time to exhaust than the default 320
                PropertyKey.CAIRO_READER_POOL_MAX_SEGMENTS.getPropertyPath() + "=1"
        );
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createView(serverMain, engine, "HOUR", "select 'a', 0.0, timestamp_sequence('2020-01-01', 3_600_000_000L) from long_sequence(" + hourCount + ")");
                final TableToken viewToken = engine.verifyTableName("v");
                final SeqTxnTracker viewTxnTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
                final long firstHour = parseFloorPartialTimestamp("2020-01-01");
                // the view's last two hours do not lie in its frozen zone
                final int frozenHourCount = hourCount - 2;
                // the seqTxn of each hour's seal, or 0
                final long[] sealSeqTxns = new long[frozenHourCount];
                final StringSink expectedRows = new StringSink();
                expectedRows.put("price\tts\n");
                long baseTs = firstHour + (hourCount - 1) * Micros.HOUR_MICROS;
                int sealCount = 0;
                int landedCount = 0;
                int landedBeforeSealAppliedCount = 0;
                int refusedCount = 0;
                for (int i = 0; i < steps; i++) {
                    int hour = rnd.nextInt(frozenHourCount);
                    boolean isPoolFull = rnd.nextInt(4) == 0;
                    if (i % 8 == 0) {
                        while (sealSeqTxns[hour] > 0) {
                            hour = (hour + 1) % frozenHourCount;
                        }
                        final long hourTs = firstHour + hour * Micros.HOUR_MICROS;
                        if (sealCount % 2 == 0) {
                            final CountDownLatch isBackfilled = new CountDownLatch(1);
                            beforeSealCommit.set(isBackfilled);
                            try {
                                sealSeqTxns[hour] = appendSeal(engine, hourTs);
                                Assert.assertFalse(
                                        "refused, though the seal of the hour waits for its commit [i=" + i + ", hour=" + hour + ", isPoolFull=" + isPoolFull + ']',
                                        isBackfillRefused(serverMain, viewToken, isPoolFull, steps + i, hourTs)
                                );
                            } finally {
                                isBackfilled.countDown();
                            }
                            // this step's INSERT meets a seal that has applied, without free readers and with them in turn
                            awaitApplied(engine, "v");
                            isPoolFull = sealCount % 4 == 0;
                        } else {
                            sealSeqTxns[hour] = appendSeal(engine, hourTs);
                        }
                        sealCount++;
                    } else if (rnd.nextInt(8) == 0) {
                        baseTs += Micros.HOUR_MICROS;
                        serverMain.execute("insert into base_price values ('a', 0.0, " + baseTs + "::timestamp)");
                    }

                    final long ts = firstHour + hour * Micros.HOUR_MICROS + rnd.nextInt(60) * Micros.MINUTE_MICROS;
                    final long sealSeqTxn = sealSeqTxns[hour];
                    final boolean isSealApplied = sealSeqTxn > 0 && viewTxnTracker.getWriterTxn() >= sealSeqTxn;
                    final boolean isRefused = isBackfillRefused(serverMain, viewToken, isPoolFull, i, ts);
                    final String step = "[i=" + i + ", hour=" + hour + ", sealSeqTxn=" + sealSeqTxn + ", isPoolFull=" + isPoolFull + ']';
                    if (sealSeqTxn == 0) {
                        Assert.assertFalse("refused, though no seal of the hour is sequenced " + step, isRefused);
                        expectedRows.put(i).put(".0\t").put(Micros.toUSecString(ts)).put('\n');
                        landedCount++;
                    } else if (isRefused) {
                        refusedCount++;
                    } else {
                        Assert.assertFalse("landed, though the seal of the hour has applied " + step, isSealApplied);
                        landedBeforeSealAppliedCount++;
                    }
                }
                LOG.info().$("fuzz: backfills while seals apply [seals=").$(sealCount)
                        .$(", landed=").$(landedCount)
                        .$(", landedBeforeSealApplied=").$(landedBeforeSealAppliedCount)
                        .$(", refused=").$(refusedCount)
                        .$(", checksWithoutFreeReader=").$(busyViewReaders.get())
                        .I$();
                // the INSERTs that met a seal that had applied, half of them without a free reader
                Assert.assertTrue(refusedCount >= sealCount / 2);
                Assert.assertTrue(busyViewReaders.get() >= sealCount / 4);

                awaitApplied(engine, "v");
                serverMain.assertSql("select price, ts from v where sym = 's' order by price", expectedRows.toString());
                serverMain.assertSql("select count() sealed from table_partitions('v') where readOnly", "sealed\n" + sealCount + '\n');
                // a refresh of the last base rows can still run
                TestUtils.assertEventually(() -> serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\nvalid\t\n"
                ));
            }
        });
    }

    @Test
    public void testHttpExecBatchedInsertWithFullViewReaderPoolLandsOnce() throws Exception {
        // An INSERT over /exec commits every two rows, and queries take every pooled reader of the view after its first
        // commit, whose rows lie after the sealed day. The rows of the later commits lie before it, so the check of the
        // second one looks for a reader. It must not fail as busy: the server takes that for a statement that wrote
        // nothing yet and runs it again, which stores the committed rows twice, and answers OK.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                execBatchedInsertWithFullViewReaderPool(
                        serverMain,
                        "INSERT BATCH 2 INTO v SELECT 's', x::DOUBLE, dateadd('h', x::INT, (CASE WHEN x < 3 THEN '2024-09-10' ELSE '2024-09-08' END)::TIMESTAMP) FROM long_sequence(5) WHERE test_latched_counter()",
                        "200 {\"dml\":\"OK\"}",
                        5
                );
                Assert.assertEquals(viewSeqTxn + 3, seqTxn(engine, "v"));
                awaitApplied(engine, "v");
                serverMain.assertSql("select price, ts from v where sym = 's' order by price, ts", """
                        price\tts
                        1.0\t2024-09-10T01:00:00.000000Z
                        2.0\t2024-09-10T02:00:00.000000Z
                        3.0\t2024-09-08T03:00:00.000000Z
                        4.0\t2024-09-08T04:00:00.000000Z
                        5.0\t2024-09-08T05:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testHttpExecBatchedInsertWithFullViewReaderPoolStopsAtSealedPartition() throws Exception {
        // An INSERT over /exec commits every two rows, and rows 3 and 4 lie on the sealed day. Queries take every
        // pooled reader of the view after the first commit, and the second one is refused all the same: the client gets
        // the refusal, the server neither runs the statement again nor reads its fifth row, and the first two rows
        // stay.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                final String insertSql = "INSERT BATCH 2 INTO v SELECT 's', x::DOUBLE, timestamp_sequence('2024-09-08T05:00', 43_200_000_000L) FROM long_sequence(5) WHERE test_latched_counter()";
                execBatchedInsertWithFullViewReaderPool(
                        serverMain,
                        insertSql,
                        "400 {\"query\":\"" + insertSql + "\",\"error\":\"" + SEALED_DAY_REFUSAL + "\",\"position\":0}",
                        4
                );
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                assertFirstBatchBackfilled(serverMain, engine);
            }
        });
    }

    @Test
    public void testHttpImportWithFullViewReaderPoolLandsOnce() throws Exception {
        // An import commits every two rows, and queries take every pooled reader of the view after its first commit,
        // whose rows lie after the sealed day. The rows of the later commits lie before it, so the check of the second
        // one looks for a reader. It must not fail as busy: the server takes that for a chunk of the file that wrote
        // nothing yet and parses it again without the rows it discarded, which are lost, and answers OK.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                final String answer = importWithFullViewReaderPool(
                        serverMain,
                        "2024-09-10T00:00", "2024-09-10T01:00", "2024-09-08T02:00", "2024-09-08T03:00", "2024-09-08T04:00", "2024-09-08T05:00"
                );
                TestUtils.assertContains(answer, "{\"status\":\"OK\",\"location\":\"v\",\"rowsRejected\":0,\"rowsImported\":6,\"header\":true,"
                        + "\"partitionBy\":\"DAY\",\"timestamp\":\"ts\",\"columns\":["
                        + "{\"name\":\"sym\",\"type\":\"SYMBOL\",\"size\":4,\"errors\":0},"
                        + "{\"name\":\"price\",\"type\":\"DOUBLE\",\"size\":8,\"errors\":0},"
                        + "{\"name\":\"ts\",\"type\":\"TIMESTAMP\",\"size\":8,\"errors\":0}]}");
                Assert.assertEquals(viewSeqTxn + 3, seqTxn(engine, "v"));
                awaitApplied(engine, "v");
                serverMain.assertSql("select price, ts from v where sym = 's' order by price, ts", """
                        price\tts
                        1.0\t2024-09-10T00:00:00.000000Z
                        2.0\t2024-09-10T01:00:00.000000Z
                        3.0\t2024-09-08T02:00:00.000000Z
                        4.0\t2024-09-08T03:00:00.000000Z
                        5.0\t2024-09-08T04:00:00.000000Z
                        6.0\t2024-09-08T05:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testHttpImportWithFullViewReaderPoolStopsAtSealedPartition() throws Exception {
        // An import commits every two rows, and rows 3 and 4 lie on the sealed day. Queries take every pooled reader of
        // the view after the first commit, and the second one is refused all the same: the import fails with the
        // refusal, the first two rows stay, and none after them is written.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                final String answer = importWithFullViewReaderPool(
                        serverMain,
                        "2024-09-08T05:00", "2024-09-08T17:00", "2024-09-09T05:00", "2024-09-09T17:00", "2024-09-10T05:00", "2024-09-10T06:00"
                );
                TestUtils.assertContains(answer, "{\"status\":\"" + SEALED_DAY_REFUSAL + "\"}");
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                assertFirstBatchBackfilled(serverMain, engine);
            }
        });
    }

    @Test
    public void testIlpHttpRowInDaySealedAfterFlushRefusedBeforeOtherTables() throws Exception {
        // A sender's flush writes a plain table's row and a view row of 2024-09-08, before the sealed day, and lands.
        // Then 2024-09-08 is sealed too, and the same flush on the same connection is refused before any table commits,
        // although the first one's check found the day writable.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                try (Sender sender = newHttpSender(serverMain)) {
                    writePlainRow(sender);
                    writeViewRow(sender, 6.0, "2024-09-08T05:00");
                    sender.flush();
                    Assert.assertEquals(tSeqTxn + 1, seqTxn(engine, "t"));
                    Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));

                    seal(engine, "2024-09-08");
                    Assert.assertEquals(viewSeqTxn + 2, seqTxn(engine, "v"));
                    writePlainRow(sender);
                    writeViewRow(sender, 6.0, "2024-09-08T05:00");
                    try {
                        sender.flush();
                        Assert.fail("the request must be refused");
                    } catch (LineSenderException e) {
                        Assert.assertFalse(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: v, errno: -1, "
                                + "error: backfill rows fall into a read-only partition of materialized view [view=v, "
                                + "minRowTs=2024-09-08T05:00:00.000000Z, maxRowTs=2024-09-08T05:00:00.000000Z, "
                                + "partitionTs=2024-09-08T00:00:00.000000Z] [http-status=400, id: ");
                    }
                    sender.reset();
                }
                Assert.assertEquals(tSeqTxn + 1, seqTxn(engine, "t"));
                Assert.assertEquals(viewSeqTxn + 2, seqTxn(engine, "v"));
                awaitCount(serverMain, "select count() from t", 1);
                serverMain.assertSql("select price, ts from v where sym = 's'", "price\tts\n6.0\t2024-09-08T05:00:00.000000Z\n");
            }
        });
    }

    @Test
    public void testIlpHttpRowInSealedPartitionRefusedBeforeOtherTables() throws Exception {
        assertIlpHttpRefusesRowInSealedPartition(false);
    }

    @Test
    public void testIlpHttpRowInSealedPartitionRefusedWithFullViewReaderPool() throws Exception {
        assertIlpHttpRefusesRowInSealedPartition(true);
    }

    @Test
    public void testIlpTcpRowInSealedPartitionRefusedAtCommit() throws Exception {
        assertIlpTcpRefusesRowInSealedPartition(false);
    }

    @Test
    public void testIlpTcpRowInSealedPartitionRefusedWithFullViewReaderPool() throws Exception {
        assertIlpTcpRefusesRowInSealedPartition(true);
    }

    @Test
    public void testPgWirePreparedInsertWithFullViewReaderPoolLandsOnce() throws Exception {
        // While queries hold every pooled reader of the view, each execution of a prepared INSERT commits its row, the
        // first one before the sealed day and the second one after it, so that a check of each looks for a reader.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                try (
                        ExhaustedReaderPool ignored = exhaustViewReaderPool(engine);
                        Connection connection = getConnection("admin", "quest", serverMain.getPgWireServerPort());
                        PreparedStatement insert = connection.prepareStatement("INSERT INTO v VALUES ('s', ?, ?)")
                ) {
                    for (int i = 1; i <= 2; i++) {
                        insert.setDouble(1, i);
                        insert.setString(2, i == 1 ? "2024-09-08T01:00:00.000000Z" : "2024-09-10T02:00:00.000000Z");
                        viewReaderOpens.set(0);
                        Assert.assertEquals(1, insert.executeUpdate());
                        Assert.assertEquals(1, viewReaderOpens.get());
                        Assert.assertEquals(viewSeqTxn + i, seqTxn(engine, "v"));
                    }
                }
                awaitApplied(engine, "v");
                serverMain.assertSql("select price, ts from v where sym = 's' order by price, ts", """
                        price\tts
                        1.0\t2024-09-08T01:00:00.000000Z
                        2.0\t2024-09-10T02:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testPgWireRowInSealedPartitionRefusedBeforeOtherTables() throws Exception {
        assertPgWireRefusesRowInSealedPartition(false);
    }

    @Test
    public void testPgWireRowInSealedPartitionRefusedWithFullViewReaderPool() throws Exception {
        assertPgWireRefusesRowInSealedPartition(true);
    }

    @Test
    public void testQwpRowInSealedPartitionRefusedBeforeOtherTables() throws Exception {
        assertQwpRefusesRowInSealedPartition(false);
    }

    @Test
    public void testQwpRowInSealedPartitionRefusedWithFullViewReaderPool() throws Exception {
        assertQwpRefusesRowInSealedPartition(true);
    }

    // How often an INSERT of the thread that started the server found no free reader of a view.
    static int getBusyViewReaders() {
        return busyViewReaders.get();
    }

    // Seals the partition of view v that starts at the given day, through the view's WAL, and waits until the seal has
    // applied.
    static void seal(CairoEngine engine, String day) {
        appendSeal(engine, parseFloorPartialTimestamp(day));
        awaitApplied(engine, "v");
    }

    // Starts the server with an engine that seals partitions and counts the opens of a view's reader.
    static TestServerMain startSealingServer() {
        busyViewReaders.set(0);
        viewReaderOpens.set(0);
        final TestServerMain serverMain = new TestServerMain(new Bootstrap(getServerMainArgs()) {
            @Override
            public CairoEngine newCairoEngine() {
                return new SealingEngine(getConfiguration().getCairoConfiguration(), getDurabilityFailureHandler());
            }
        });
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            serverMain.close();
            throw th;
        }
    }

    // Sequences a seal of the partition of view v at the timestamp in the view's WAL, and returns its seqTxn.
    private static long appendSeal(CairoEngine engine, long partitionTimestamp) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("v"))) {
            return walWriter.appendCustomEvent(SEAL_TXN_TYPE, mem -> mem.putLong(partitionTimestamp));
        }
    }

    // The engine's WalTxnTypeHandler: makes the partition at the event's timestamp read-only, and commits the change
    // with the event's seqTxn, as Enterprise's PARTITION_SEAL does.
    private static int applySeal(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
        Assert.assertEquals(SEAL_TXN_TYPE, walTxnType);
        final long partitionTimestamp = Unsafe.getLong(cursor.getUnknownInfo().getPayloadAddr());
        final TxWriter txWriter = writer.getTxWriter();
        txWriter.setPartitionReadOnlyByTimestamp(partitionTimestamp, true);
        txWriter.bumpPartitionTableVersion();
        final CountDownLatch beforeCommit = beforeSealCommit.getAndSet(null);
        if (beforeCommit != null) {
            Assert.assertTrue("timed out before the commit of a seal", TestUtils.unchecked(() -> beforeCommit.await(60, TimeUnit.SECONDS)));
        }
        writer.commitSeqTxn(seqTxn);
        return 0;
    }

    // Plain table t took one row, and view v took the backfilled row in its writable day of the frozen zone, each in
    // one transaction.
    private static void assertBackfilled(TestServerMain serverMain, CairoEngine engine, long tSeqTxn, long viewSeqTxn) {
        Assert.assertEquals(tSeqTxn + 1, seqTxn(engine, "t"));
        awaitCount(serverMain, "select count() from t", 1);
        assertBackfilledView(serverMain, engine, viewSeqTxn);
    }

    // View v took the backfilled row in its writable day of the frozen zone in one transaction, and kept its sealed day
    // as it was. The view stays valid.
    private static void assertBackfilledView(TestServerMain serverMain, CairoEngine engine, long viewSeqTxn) {
        Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
        awaitApplied(engine, "v");
        serverMain.assertSql("select sym, price, ts from v order by ts", """
                sym\tprice\tts
                s\t6.0\t2024-09-08T05:00:00.000000Z
                a\t1.0\t2024-09-08T09:00:00.000000Z
                a\t2.0\t2024-09-09T09:00:00.000000Z
                a\t3.0\t2024-09-10T09:00:00.000000Z
                a\t4.0\t2024-09-10T12:00:00.000000Z
                """);
        serverMain.assertSql("select name, readOnly from table_partitions('v') order by name", """
                name\treadOnly
                2024-09-08\tfalse
                2024-09-09\ttrue
                2024-09-10\tfalse
                """);
        serverMain.assertSql(
                "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                "view_status\tinvalidation_reason\nvalid\t\n"
        );
    }

    // View v holds the two rows, at 05:00 and 17:00 of its writable first day, of a backfill that failed at its second
    // batch, once each, and no other row of the backfill.
    private static void assertFirstBatchBackfilled(TestServerMain serverMain, CairoEngine engine) {
        awaitApplied(engine, "v");
        serverMain.assertSql("select price, ts from v where sym = 's' order by ts, price", """
                price\tts
                1.0\t2024-09-08T05:00:00.000000Z
                2.0\t2024-09-08T17:00:00.000000Z
                """);
    }

    // A request that writes a plain table's row and a view row in the sealed day is refused before any table commits,
    // as a client error that the sender does not send again, and so is a request whose view rows lie on both sides of
    // the sealed day. The first request with the view row in a writable day of the frozen zone lands.
    // isViewReaderPoolFull says whether queries hold every pooled reader of the view while the client writes.
    private static void assertIlpHttpRefusesRowInSealedPartition(boolean isViewReaderPoolFull) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                try (
                        ExhaustedReaderPool ignored = isViewReaderPoolFull ? exhaustViewReaderPool(engine) : null;
                        Sender sender = newHttpSender(serverMain)
                ) {
                    writePlainRow(sender);
                    writeViewRow(sender, 5.0, "2024-09-09T05:00");
                    try {
                        sender.flush();
                        Assert.fail("the request must be refused");
                    } catch (LineSenderException e) {
                        Assert.assertFalse(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: v, errno: -1, "
                                + "error: " + SEALED_REFUSAL + " [http-status=400, id: ");
                        TestUtils.assertContains(e.getMessage(), ", code: invalid]");
                    }
                    Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    // The check knows only the range of the request's view rows, so rows on both sides of the sealed
                    // day, none in it, are refused too.
                    sender.reset();
                    writeViewRow(sender, 7.0, "2024-09-08T05:00");
                    writeViewRow(sender, 8.0, "2024-09-10T05:00");
                    try {
                        sender.flush();
                        Assert.fail("the request must be refused");
                    } catch (LineSenderException e) {
                        Assert.assertFalse(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: v, errno: -1, "
                                + "error: backfill rows fall into a read-only partition of materialized view [view=v, "
                                + "minRowTs=2024-09-08T05:00:00.000000Z, maxRowTs=2024-09-10T05:00:00.000000Z, "
                                + "partitionTs=2024-09-09T00:00:00.000000Z] [http-status=400, id: ");
                    }
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    sender.reset();
                    writePlainRow(sender);
                    writeViewRow(sender, 6.0, "2024-09-08T05:00");
                    sender.flush();
                }
                assertBackfilled(serverMain, engine, tSeqTxn, viewSeqTxn);
            }
        });
    }

    // ILP/TCP commits each table on its own, so the view's commit refuses the row in the sealed day. The commit
    // interval commits the row outside any line: the connection stays open, the server logs the refusal as an error
    // without a stack trace, and the sender's next row, in a writable day of the frozen zone, lands.
    // isViewReaderPoolFull says whether queries hold every pooled reader of the view while the client writes.
    private static void assertIlpTcpRefusesRowInSealedPartition(boolean isViewReaderPoolFull) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (
                        ExhaustedReaderPool viewReaderPool = isViewReaderPoolFull ? exhaustViewReaderPool(engine) : null;
                        Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()
                ) {
                    writeViewRow(sender, 5.0, "2024-09-09T05:00");
                    sender.flush();
                    capture.waitForRegex("Z E \\S+ commit failed \\[table=v~\\d+,ex=" + Pattern.quote(SEALED_REFUSAL) + ']');
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                    writeViewRow(sender, 6.0, "2024-09-08T05:00");
                    sender.flush();
                    // the readers come back only once the server has committed the row, so its check ran without one
                    awaitSeqTxn(engine, "v", viewSeqTxn + 1);
                    Misc.free(viewReaderPool);
                    awaitCount(serverMain, "select count() from v where sym = 's'", 1);
                }
                capture.drain();
                assertLogCount(
                        capture,
                        "Z E i\\.q\\.c\\.w\\.WalWriter pre-commit check refused the transaction, discarding its rows \\[table=v~\\d+, "
                                + Pattern.quote("rows=1, minTs=2024-09-09T05:00:00.000000Z, maxTs=2024-09-09T05:00:00.000000Z, reason=" + SEALED_REFUSAL + ']'),
                        1
                );
                assertLogCount(
                        capture,
                        "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails could not commit \\[table=v~\\d+, e=" + Pattern.quote(SEALED_REFUSAL) + "]\\r?\\n",
                        1
                );
                assertLogCount(capture, "could not commit \\[table=v~\\d+, e=[^\\n]*\\n\\s+at ", 0);
                assertLogCount(capture, "could not process line data", 0);
                assertLogCount(capture, "Z C i\\.q\\.c\\.l\\.t\\.", 0);
                // the refused row never reached the view's WAL, so the apply skipped no row of the sealed day
                assertLogCount(capture, "o3 ignoring write on read-only partition", 0);
                assertBackfilledView(serverMain, engine, viewSeqTxn);
            } finally {
                capture.stop();
            }
        });
    }

    private static void assertLogCount(LogCapture capture, String regex, int expectedCount) {
        Assert.assertEquals(regex, expectedCount, capture.countLoggedRE(regex));
    }

    // COMMIT refuses a transaction whose view row falls into the sealed day before any of its tables commits, and a
    // repeated refusal behaves the same. The connection then commits the transaction with the view row in a writable
    // day of the frozen zone. isViewReaderPoolFull says whether queries hold every pooled reader of the view while
    // the client writes.
    private static void assertPgWireRefusesRowInSealedPartition(boolean isViewReaderPoolFull) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                try (
                        ExhaustedReaderPool ignored = isViewReaderPoolFull ? exhaustViewReaderPool(engine) : null;
                        Connection connection = getConnection("admin", "quest", serverMain.getPgWireServerPort())
                ) {
                    connection.setAutoCommit(false);
                    for (int i = 0; i < 2; i++) {
                        try (Statement statement = connection.createStatement()) {
                            Assert.assertEquals(1, statement.executeUpdate("INSERT INTO t VALUES (1, '2024-09-10T00:00')"));
                            Assert.assertEquals(1, statement.executeUpdate("INSERT INTO v VALUES ('s', 5.0, '2024-09-09T05:00')"));
                        }
                        try {
                            connection.commit();
                            Assert.fail("COMMIT must fail on a view row in the sealed day");
                        } catch (PSQLException e) {
                            Assert.assertNotNull(e.getServerErrorMessage());
                            TestUtils.assertEquals(SEALED_REFUSAL, e.getServerErrorMessage().getMessage());
                        }
                        connection.rollback();
                        Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                        Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                    }
                    try (Statement statement = connection.createStatement()) {
                        Assert.assertEquals(1, statement.executeUpdate("INSERT INTO t VALUES (1, '2024-09-10T00:00')"));
                        Assert.assertEquals(1, statement.executeUpdate("INSERT INTO v VALUES ('s', 6.0, '2024-09-08T05:00')"));
                    }
                    connection.commit();
                }
                assertBackfilled(serverMain, engine, tSeqTxn, viewSeqTxn);
            }
        });
    }

    // A frame that writes a plain table's row and a view row in the sealed day is refused before any table commits,
    // with a terminal SCHEMA_MISMATCH: the sender gives up on the frame without sending it again. A new sender's
    // frame with the view row in a writable day of the frozen zone lands. isViewReaderPoolFull says whether queries
    // hold every pooled reader of the view while the client writes.
    private static void assertQwpRefusesRowInSealedPartition(boolean isViewReaderPoolFull) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                final String httpAddress = "localhost:" + serverMain.getHttpServerPort();
                try (ExhaustedReaderPool ignored = isViewReaderPoolFull ? exhaustViewReaderPool(engine) : null) {
                    final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
                    final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
                    final QwpWebSocketSender refusedSender = newQwpSender(httpAddress, err -> {
                        errors.add(err);
                        if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                            terminalFut.complete(err);
                        }
                    });
                    try {
                        writePlainRow(refusedSender);
                        writeViewRow(refusedSender, 5.0, "2024-09-09T05:00");
                        try {
                            refusedSender.flushAndGetSequence();
                        } catch (LineSenderServerException e) {
                            // the I/O thread latched the terminal before the flush's own error poll ran
                        }
                        final SenderError terminal = terminalFut.get(30, TimeUnit.SECONDS);
                        Assert.assertEquals("errors: " + errors, 1, errors.size());
                        // the rows went out as the sender's only frame
                        Assert.assertEquals(0, terminal.getFromFsn());
                        Assert.assertEquals(0, terminal.getToFsn());
                        Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
                        Assert.assertEquals(SEALED_REFUSAL, terminal.getServerMessage());
                    } finally {
                        try {
                            refusedSender.close();
                        } catch (LineSenderServerException e) {
                            // the latched terminal, asserted above
                        }
                    }
                    Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    final CopyOnWriteArrayList<SenderError> acceptedErrors = new CopyOnWriteArrayList<>();
                    try (QwpWebSocketSender sender = newQwpSender(httpAddress, acceptedErrors::add)) {
                        writePlainRow(sender);
                        writeViewRow(sender, 6.0, "2024-09-08T05:00");
                        final long fsn = sender.flushAndGetSequence();
                        Assert.assertTrue("the frame must be acknowledged", sender.awaitAckedFsn(fsn, 30_000));
                    }
                    Assert.assertTrue("errors: " + acceptedErrors, acceptedErrors.isEmpty());
                }
                assertBackfilled(serverMain, engine, tSeqTxn, viewSeqTxn);
            }
        });
    }

    // Waits until the table's WAL has applied every transaction it sequenced.
    private static void awaitApplied(CairoEngine engine, String tableName) {
        final SeqTxnTracker txnTracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName(tableName));
        final long deadline = System.currentTimeMillis() + 60_000;
        while (txnTracker.getWriterTxn() < txnTracker.getSeqTxn()) {
            Assert.assertTrue("the WAL did not apply in time [table=" + tableName + ']', System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
    }

    private static void awaitCount(TestServerMain serverMain, String countSql, long expectedCount) {
        final String expected = "count\n" + expectedCount + '\n';
        final long deadline = System.currentTimeMillis() + 60_000;
        while (true) {
            try {
                serverMain.assertSql(countSql, expected);
                return;
            } catch (AssertionError e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Os.sleep(50);
            }
        }
    }

    // Waits until no thread holds a WAL writer, as one goes back to its pool only some time after its client has gone.
    private static void awaitWalWritersReleased(CairoEngine engine) {
        final long deadline = System.currentTimeMillis() + 60_000;
        while (engine.getBusyWalWriterCount() > 0) {
            Assert.assertTrue("busy WAL writers: " + engine.getBusyWalWriterCount(), System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
    }

    // Waits until the table's WAL has the transaction.
    private static void awaitSeqTxn(CairoEngine engine, String tableName, long expectedSeqTxn) {
        final long deadline = System.currentTimeMillis() + 60_000;
        while (seqTxn(engine, tableName) < expectedSeqTxn) {
            Assert.assertTrue("no commit in time [table=" + tableName + ", seqTxn=" + expectedSeqTxn + ']', System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
    }

    // A WAL base table with the rows that baseRows, the tail of an INSERT, gives it, and a view v of its 1h buckets
    // with REFRESH LIMIT 1 HOUR. Plain WAL table t, created first, takes other rows. No refresh runs once this returns,
    // unless the base table gets new rows.
    private static void createView(TestServerMain serverMain, CairoEngine engine, String partitionBy, String baseRows) {
        // t has a lower table id than the view, so a transaction that writes both commits t first
        serverMain.execute("create table t (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.awaitTable("t");
        serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.execute("insert into base_price " + baseRows);
        serverMain.awaitTxn("base_price", 1);
        serverMain.execute("create materialized view v as (select sym, last(price) price, ts from base_price sample by 1h) partition by " + partitionBy);
        final TableToken viewToken = engine.verifyTableName("v");
        final long deadline = System.currentTimeMillis() + 60_000;
        while (true) {
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            if (viewState != null && viewState.getLastRefreshBaseTxn() >= 1) {
                break;
            }
            Assert.assertTrue("the view did not refresh in time", System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
        serverMain.execute("alter materialized view v set refresh limit 1 hour");
        while (!engine.isBackfillableMatView(viewToken)) {
            Assert.assertTrue("SET REFRESH LIMIT did not apply in time", System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
    }

    // The view of createView() over a row on each of 2024-09-08 to 2024-09-10, two on the last: base max 12:00 puts the
    // boundary bucket floor at 11:00 on 2024-09-10, so the view's first two days lie in its frozen zone. The view's day
    // 2024-09-09 is sealed.
    private static void createViewWithSealedDay(TestServerMain serverMain, CairoEngine engine) {
        createView(serverMain, engine, "DAY", """
                values
                ('a', 1.0, '2024-09-08T09:10'), ('a', 2.0, '2024-09-09T09:10'), ('a', 3.0, '2024-09-10T09:10'), ('a', 4.0, '2024-09-10T12:00')
                """);
        seal(engine, "2024-09-09");
        serverMain.assertSql("select name, readOnly from table_partitions('v') order by name", """
                name\treadOnly
                2024-09-08\tfalse
                2024-09-09\ttrue
                2024-09-10\tfalse
                """);
    }

    // Runs the INSERT, whose SELECT calls test_latched_counter() for each row and which commits every two rows, over
    // /exec. Queries take every pooled reader of view v as the statement reads its third row, after the first commit.
    // They give them back once the client has its answer, or as the statement reads a sixth row, which only a second
    // run of it does. Asserts the answer, as "<status> <body>", the number of rows that the statement read, and that
    // the check of one commit after the first looked for a reader.
    private static void execBatchedInsertWithFullViewReaderPool(
            TestServerMain serverMain,
            String insertSql,
            String expectedAnswer,
            int expectedRowsRead
    ) {
        final CairoEngine engine = serverMain.getEngine();
        final AtomicReference<ExhaustedReaderPool> viewReaderPool = new AtomicReference<>();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                if (count == 3) {
                    viewReaderPool.set(exhaustViewReaderPool(engine));
                    viewReaderOpens.set(0);
                } else if (count == 6) {
                    Misc.free(viewReaderPool.getAndSet(null));
                }
                return true;
            }
        });
        try {
            Assert.assertEquals(expectedAnswer, ServerMainMatViewBackfillTest.execOverHttp(serverMain, insertSql));
            Assert.assertEquals(expectedRowsRead, TestLatchedCounterFunctionFactory.getCount());
            Assert.assertNotNull("the readers must be taken until the answer", viewReaderPool.get());
            Assert.assertEquals(1, viewReaderOpens.get());
        } finally {
            Misc.free(viewReaderPool.getAndSet(null));
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    // Takes every pooled reader of view v, as queries over it can.
    private static ExhaustedReaderPool exhaustViewReaderPool(CairoEngine engine) {
        final ExhaustedReaderPool viewReaderPool = new ExhaustedReaderPool(engine, engine.verifyTableName("v"));
        final long deadline = System.currentTimeMillis() + 60_000;
        while (viewReaderPool.size() < READER_POOL_CAPACITY) {
            // the server still reads the view
            Assert.assertTrue("taken readers: " + viewReaderPool.size(), System.currentTimeMillis() < deadline);
            Os.sleep(1);
            viewReaderPool.takeFreeReaders();
        }
        return viewReaderPool;
    }

    // Imports a CSV row into view v over /imp, on the client's connection, and returns the answer, as "<status>
    // <body>".
    private static String importRow(HttpClient httpClient, TestServerMain serverMain, long price, String timestamp) {
        final HttpClient.Request request = httpClient.newRequest("localhost", serverMain.getHttpServerPort());
        return ServerMainMatViewBackfillTest.sendRequest(request.POST()
                .url("/imp?name=v&fmt=json&forceHeader=true")
                .header("Content-Type", "multipart/form-data; boundary=backfill")
                .withContent()
                .putAscii("--backfill\r\nContent-Disposition: form-data; name=\"data\"; filename=\"backfill.csv\"\r\nContent-Type: text/csv\r\n\r\n")
                .putAscii("sym,price,ts\ns,").putAscii(price + ".0,").putAscii(timestamp).putAscii("\n\r\n--backfill--\r\n"));
    }

    // Imports six CSV rows at the timestamps into view v over /imp, which commits every two rows, as two pieces of
    // three. Queries take every pooled reader of the view between the pieces, after the first commit. They give them
    // back once the client has its answer, or after five seconds without one. Asserts that the check of one commit
    // after the first looked for a reader, and returns the answer.
    private static String importWithFullViewReaderPool(TestServerMain serverMain, String... timestamps) throws Exception {
        final CairoEngine engine = serverMain.getEngine();
        final long viewSeqTxn = seqTxn(engine, "v");
        final StringBuilder firstPiece = new StringBuilder("""
                --backfill\r
                Content-Disposition: form-data; name="data"; filename="backfill.csv"\r
                Content-Type: text/csv\r
                \r
                sym,price,ts
                """);
        final StringBuilder lastPiece = new StringBuilder();
        for (int i = 0; i < timestamps.length; i++) {
            (i < 3 ? firstPiece : lastPiece).append("s,").append(i + 1).append(".0,").append(timestamps[i]).append(":00.000000Z\n");
        }
        lastPiece.append("\r\n--backfill--\r\n");
        try (Socket socket = new Socket("localhost", serverMain.getHttpServerPort())) {
            final OutputStream out = socket.getOutputStream();
            out.write(("POST /imp?name=v&fmt=json&forceHeader=true&maxUncommittedRows=2 HTTP/1.1\r\n"
                    + "Host: localhost\r\n"
                    + "Connection: close\r\n"
                    + "Content-Type: multipart/form-data; boundary=backfill\r\n"
                    + "Content-Length: " + (firstPiece.length() + lastPiece.length()) + "\r\n"
                    + "\r\n"
                    + firstPiece).getBytes(StandardCharsets.UTF_8));
            awaitSeqTxn(engine, "v", viewSeqTxn + 1);
            try (ExhaustedReaderPool ignored = exhaustViewReaderPool(engine)) {
                viewReaderOpens.set(0);
                out.write(lastPiece.toString().getBytes(StandardCharsets.UTF_8));
                socket.setSoTimeout(5_000);
                final String answer = new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                Assert.assertEquals(1, viewReaderOpens.get());
                return answer;
            } catch (SocketTimeoutException e) {
                // the import waits for a reader, and goes on now
                socket.setSoTimeout(60_000);
                return new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            }
        }
    }

    // Backfills view v, which has a partition for each hour, with one row, while queries hold every pooled reader of the
    // view if isPoolFull. Returns whether the view refused the row for the read-only partition of its hour.
    private static boolean isBackfillRefused(TestServerMain serverMain, TableToken viewToken, boolean isPoolFull, int price, long ts) {
        try (ExhaustedReaderPool ignored = isPoolFull ? new ExhaustedReaderPool(serverMain.getEngine(), viewToken) : null) {
            serverMain.execute("insert into v values ('s', " + price + ", " + ts + "::timestamp)");
            return false;
        } catch (CairoException e) {
            final String rowTs = Micros.toUSecString(ts);
            TestUtils.assertEquals(
                    "backfill rows fall into a read-only partition of materialized view [view=v, minRowTs=" + rowTs + ", maxRowTs=" + rowTs
                            + ", partitionTs=" + Micros.toUSecString(ts - ts % Micros.HOUR_MICROS) + ']',
                    e.getFlyweightMessage()
            );
            return true;
        }
    }

    private static Sender newHttpSender(TestServerMain serverMain) {
        return Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build();
    }

    // A QWP sender whose frames go out on flushAndGetSequence() alone: the WebSocket transport refuses
    // disableAutoFlush(), so the sender turns off each trigger, rows and bytes with 0 and the interval with
    // Integer.MAX_VALUE. It gives up on a refused frame at once.
    private static QwpWebSocketSender newQwpSender(String httpAddress, SenderErrorHandler errorHandler) {
        return (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                .address(httpAddress)
                .autoFlushRows(0)
                .autoFlushBytes(0)
                .autoFlushIntervalMillis(Integer.MAX_VALUE)
                .maxFrameRejections(1)
                .poisonMinEscalationWindowMillis(0)
                .errorHandler(errorHandler)
                .build();
    }

    // Runs two of a client's requests, each of which gives view v one row at 2024-09-09T05:00, and waits until the
    // view's WAL has applied the row. Without a sealed day, none of the server's checks opens a reader of the view.
    // Otherwise the view's partition of the day is sealed first, and the first request opens a reader once.
    private static void sendTwoRequests(
            CairoEngine engine,
            String client,
            @Nullable String sealedDay,
            StringSink expectedRows,
            BackfillRequest request
    ) throws Exception {
        // the first request takes the view's pooled WAL writer that the client before it used, and so does the second
        // one
        awaitWalWritersReleased(engine);
        if (sealedDay != null) {
            seal(engine, sealedDay);
        }
        for (int i = 0; i < 2; i++) {
            final long viewSeqTxn = seqTxn(engine, "v");
            viewReaderOpens.set(0);
            // a price of its own
            request.send(viewSeqTxn);
            Assert.assertEquals("opens of the view's reader: " + client + ", request " + i, sealedDay != null && i == 0 ? 1 : 0, viewReaderOpens.get());
            Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
            awaitApplied(engine, "v");
            expectedRows.put(viewSeqTxn).put(".0\t2024-09-09T05:00:00.000000Z\n");
        }
    }

    private static long seqTxn(CairoEngine engine, String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    private static void writePlainRow(Sender sender) {
        sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
    }

    private static void writeViewRow(Sender sender, double price, String timestamp) {
        sender.table("v").symbol("sym", "s").doubleColumn("price", price).at(parseFloorPartialTimestamp(timestamp), ChronoUnit.MICROS);
    }

    private interface BackfillRequest {
        void send(long price) throws Exception;
    }

    // Seals partitions, see applySeal(), and counts the calls of the getReader() through which the backfill check and
    // the refresh job open a view's reader: all of those on the server's threads, and, on the thread that started the
    // server, those that found no free reader. Queries, and ExhaustedReaderPool, take readers through another overload.
    private static class SealingEngine extends CairoEngine {
        private final Thread testThread = Thread.currentThread();

        private SealingEngine(CairoConfiguration configuration, @NotNull DurabilityFailureHandler durabilityFailureHandler) {
            super(configuration, new QdbrWalLocker(), true, durabilityFailureHandler);
        }

        @Override
        public TableReader getReader(TableToken tableToken) {
            if (!tableToken.isMatView()) {
                return super.getReader(tableToken);
            }
            final boolean isTestThread = Thread.currentThread() == testThread;
            if (!isTestThread) {
                viewReaderOpens.incrementAndGet();
            }
            try {
                return super.getReader(tableToken);
            } catch (EntryUnavailableException e) {
                if (isTestThread) {
                    busyViewReaders.incrementAndGet();
                }
                throw e;
            }
        }

        @Override
        public WalTxnTypeHandler getWalTxnTypeHandler() {
            return ServerMainMatViewSealedBackfillTest::applySeal;
        }
    }
}
