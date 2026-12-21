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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.Statement;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static io.questdb.test.AbstractCairoTest.parseFloorPartialTimestamp;

/**
 * Backfill into a read-only partition of a materialized view over each ingestion protocol, driven by its real client.
 * A storage policy (Enterprise) seals view partitions, and the WAL apply skips the rows that land in one, so the view's
 * pre-commit check refuses rows that can fall into one: ILP/HTTP, QWP and pg-wire check a request's or a transaction's
 * view rows before any of its tables commits, and ILP/TCP refuses the view's commit. The refusal carries the
 * schema-mismatch marker, as the same rows would be refused again: ILP/HTTP answers it with a 400 that the sender does
 * not retry, and QWP with a terminal SCHEMA_MISMATCH. Rows in a writable partition of the view's frozen zone land.
 * <p>
 * The server's engine seals a view partition the way Enterprise does, as {@code MatViewSealedZoneTest} does: an event
 * in the view's WAL whose apply sets the partition's read-only flag.
 */
public class ServerMainMatViewSealedBackfillTest extends AbstractBootstrapTest {
    // A WAL event type of a downstream distribution, see WalTxnType. Its apply makes the partition at the timestamp in
    // its payload read-only, as Enterprise's PARTITION_SEAL does.
    private static final byte SEAL_TXN_TYPE = 64;
    // view v's refusal of a row at 05:00 on its sealed day
    private static final String SEALED_REFUSAL = "backfill rows fall into a read-only partition of materialized view [view=v, "
            + "minRowTs=2024-09-09T05:00:00.000000Z, maxRowTs=2024-09-09T05:00:00.000000Z, partitionTs=2024-09-09T00:00:00.000000Z]";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // count() reads as count, as in the servers that startWithEnvVariables() starts
        TestUtils.unchecked(() -> createDummyConfiguration(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getPropertyPath() + "=false"));
        dbPath.parent().$();
    }

    @Test
    public void testIlpHttpRowInSealedPartitionRefusedBeforeOtherTables() throws Exception {
        // A request that writes a plain table's row and a view row in the sealed day is refused before any table
        // commits, as a client error that the sender does not send again, and so is a request whose view rows lie on
        // both sides of the sealed day. The first request with the view row in a writable day of the frozen zone
        // lands.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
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

    @Test
    public void testIlpTcpRowInSealedPartitionRefusedAtCommit() throws Exception {
        // ILP/TCP commits each table on its own, so the view's commit refuses the row in the sealed day. The commit
        // interval commits the row outside any line: the connection stays open, the server logs the refusal as an
        // error without a stack trace, and the sender's next row, in a writable day of the frozen zone, lands.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                    writeViewRow(sender, 5.0, "2024-09-09T05:00");
                    sender.flush();
                    capture.waitForRegex("Z E \\S+ commit failed \\[table=v~\\d+,ex=" + Pattern.quote(SEALED_REFUSAL) + ']');
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
                    writeViewRow(sender, 6.0, "2024-09-08T05:00");
                    sender.flush();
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

    @Test
    public void testPgWireRowInSealedPartitionRefusedBeforeOtherTables() throws Exception {
        // COMMIT refuses a transaction whose view row falls into the sealed day before any of its tables commits, and
        // a repeated refusal behaves the same. The connection then commits the transaction with the view row in a
        // writable day of the frozen zone.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                try (Connection connection = getConnection("admin", "quest", serverMain.getPgWireServerPort())) {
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

    @Test
    public void testQwpRowInSealedPartitionRefusedBeforeOtherTables() throws Exception {
        // A frame that writes a plain table's row and a view row in the sealed day is refused before any table
        // commits, with a terminal SCHEMA_MISMATCH: the sender gives up on the frame without sending it again. A new
        // sender's frame with the view row in a writable day of the frozen zone lands.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createViewWithSealedDay(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final long viewSeqTxn = seqTxn(engine, "v");
                final String httpAddress = "localhost:" + serverMain.getHttpServerPort();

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
                assertBackfilled(serverMain, engine, tSeqTxn, viewSeqTxn);
            }
        });
    }

    // The engine's WalTxnTypeHandler: makes the partition at the event's timestamp read-only, and commits the change
    // with the event's seqTxn, as Enterprise's PARTITION_SEAL does.
    private static int applySeal(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
        Assert.assertEquals(SEAL_TXN_TYPE, walTxnType);
        final long partitionTimestamp = Unsafe.getLong(cursor.getUnknownInfo().getPayloadAddr());
        final TxWriter txWriter = writer.getTxWriter();
        txWriter.setPartitionReadOnlyByTimestamp(partitionTimestamp, true);
        txWriter.bumpPartitionTableVersion();
        writer.commitSeqTxn(seqTxn);
        return 0;
    }

    // Plain table t took one row, and view v took the backfilled row in its writable day of the frozen zone, each in one
    // transaction.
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

    private static void assertLogCount(LogCapture capture, String regex, int expectedCount) {
        Assert.assertEquals(regex, expectedCount, capture.countLoggedRE(regex));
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

    // A WAL base table with a row on each of 2024-09-08 to 2024-09-10, two on the last, and a view v of its 1h buckets,
    // partitioned by day, with REFRESH LIMIT 1 HOUR: base max 12:00 puts the boundary bucket floor at 11:00 on
    // 2024-09-10, so the view's first two days lie in its frozen zone. The view's day 2024-09-09 is sealed. Plain WAL
    // table t, created first, takes other rows.
    private static void createViewWithSealedDay(TestServerMain serverMain, CairoEngine engine) {
        // t has a lower table id than the view, so a transaction that writes both commits t first
        serverMain.execute("create table t (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.awaitTable("t");
        serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.execute("""
                insert into base_price values
                ('a', 1.0, '2024-09-08T09:10'), ('a', 2.0, '2024-09-09T09:10'), ('a', 3.0, '2024-09-10T09:10'), ('a', 4.0, '2024-09-10T12:00')
                """);
        serverMain.awaitTxn("base_price", 1);
        serverMain.execute("create materialized view v as (select sym, last(price) price, ts from base_price sample by 1h) partition by day");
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
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            final long sealedDay = parseFloorPartialTimestamp("2024-09-09");
            walWriter.appendCustomEvent(SEAL_TXN_TYPE, mem -> mem.putLong(sealedDay));
        }
        awaitApplied(engine, "v");
        serverMain.assertSql("select name, readOnly from table_partitions('v') order by name", """
                name\treadOnly
                2024-09-08\tfalse
                2024-09-09\ttrue
                2024-09-10\tfalse
                """);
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

    private static long seqTxn(CairoEngine engine, String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    // Starts the server with an engine that seals partitions, see applySeal().
    private static TestServerMain startSealingServer() {
        final TestServerMain serverMain = new TestServerMain(new Bootstrap(getServerMainArgs()) {
            @Override
            public CairoEngine newCairoEngine() {
                return new CairoEngine(getConfiguration().getCairoConfiguration(), new QdbrWalLocker(), true, getDurabilityFailureHandler()) {
                    @Override
                    public WalTxnTypeHandler getWalTxnTypeHandler() {
                        return ServerMainMatViewSealedBackfillTest::applySeal;
                    }
                };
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

    private static void writePlainRow(Sender sender) {
        sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
    }

    private static void writeViewRow(Sender sender, double price, String timestamp) {
        sender.table("v").symbol("sym", "s").doubleColumn("price", price).at(parseFloorPartialTimestamp(timestamp), ChronoUnit.MICROS);
    }
}
