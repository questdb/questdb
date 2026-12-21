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

package io.questdb.test.cutlass.qwp.e2e;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.Sender;
import io.questdb.client.SenderConnectionEvent;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Compact end-to-end fuzz test driving the real {@code java-questdb-client}
 * against a real {@link RestartableQwpServer} with store-and-forward,
 * {@code ALTER COLUMN TYPE} widenings, {@code SCHEMA_CHANGED} retries,
 * {@code cancelRow()}/{@code reset()}, server bounces, and SF slot reopen.
 * <p>
 * Runs 2 iterations by default (one {@code auto}, one {@code strict}) to keep
 * CI fast; raise locally via {@code -Dquestdb.fuzz.runs=N}.
 */
public class QwpSchemaRestartSfFuzzE2ETest extends AbstractCairoTest {
    private static final Log LOG = LogFactory.getLog(QwpSchemaRestartSfFuzzE2ETest.class);
    private static final int RUNS = Integer.getInteger("questdb.fuzz.runs", 2);
    private static final long[] TTL_CHOICES = {50L, 1_000L, Long.MAX_VALUE};
    private static final int[] AUTO_FLUSH_CHOICES = {2, 5, Integer.MAX_VALUE};

    @Test
    public void testSchemaAwareRestartAndStoreAndForwardFuzz() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            for (int run = 0; run < RUNS; run++) {
                String mode = run == 0 ? "auto" : (run == 1 ? "strict" : (rnd.nextBoolean() ? "auto" : "strict"));
                runIteration(rnd, run, mode);
            }
        });
    }

    private void runIteration(Rnd rnd, int run, String mode) throws Exception {
        String t0 = "sf_fuzz_t0_" + run;
        String t1 = "sf_fuzz_t1_" + run;
        execute("CREATE TABLE " + t0 + " (row_id LONG, sym SYMBOL, v INT, ts TIMESTAMP) "
                + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, row_id)");
        execute("CREATE TABLE " + t1 + " (row_id LONG, sym SYMBOL, v FLOAT, ts TIMESTAMP) "
                + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, row_id)");

        long ttlMillis = TTL_CHOICES[rnd.nextInt(TTL_CHOICES.length)];
        boolean isTransactional = rnd.nextBoolean();
        int autoFlushRows = AUTO_FLUSH_CHOICES[rnd.nextInt(AUTO_FLUSH_CHOICES.length)];
        String sfDir = temp.newFolder("qwp-schema-e2e-fuzz-" + run).getAbsolutePath();
        int port = RestartableQwpServer.pickFreePort();
        String runDesc = "run=" + run + " mode=" + mode + " tx=" + isTransactional
                + " ttl=" + ttlMillis + " autoFlush=" + autoFlushRows;

        AtomicLong clock = new AtomicLong(0L);
        AtomicReference<CountDownLatch> disconnectedRef = new AtomicReference<>(new CountDownLatch(1));
        AtomicReference<CountDownLatch> reconnectedRef = new AtomicReference<>(new CountDownLatch(1));

        Map<Long, ExpectedRow> committedRows = new HashMap<>();
        List<ExpectedRow> deferredRows = new ArrayList<>();
        List<ExpectedRow> bufferedRows = new ArrayList<>();
        Set<Long> mustNotAppear = new HashSet<>();
        long nextRowId = 1L;
        int t0Stage = 0;
        int t1Stage = 0;
        int restartsDone = 0;
        int reopensDone = 0;
        int altersDone = 0;

        try (RestartableQwpServer server = new RestartableQwpServer(engine, configuration, port)) {
            server.start();
            Sender sender = openSender(
                    port, sfDir, mode, isTransactional, ttlMillis, autoFlushRows, clock, disconnectedRef, reconnectedRef
            );
            try {
                nextRowId = primeSchemas(
                        sender, t0, t1, t0Stage, t1Stage, nextRowId, runDesc, bufferedRows, deferredRows, committedRows
                );

                int steps = 25 + rnd.nextInt(15);
                for (int step = 0; step < steps; step++) {
                    int op = rnd.nextInt(100);
                    if (op < 44) {
                        boolean isT0 = rnd.nextBoolean();
                        String table = isT0 ? t0 : t1;
                        int stage = isT0 ? t0Stage : t1Stage;
                        long rowId = nextRowId++;
                        String sym = "sym_" + rnd.nextInt(8);
                        writeWithSchemaChangedRetry(
                                sender, table, rowId, sym, stage, isT0, mode, isTransactional,
                                runDesc, bufferedRows, deferredRows, committedRows, mustNotAppear
                        );
                    } else if (op < 56) {
                        boolean isT0 = rnd.nextBoolean();
                        String table = isT0 ? t0 : t1;
                        int stage = isT0 ? t0Stage : t1Stage;
                        long rowId = nextRowId++;
                        mustNotAppear.add(rowId);
                        long fsnBefore = globalPublishedFsn(sender);
                        final Sender currentSender = sender;
                        LineSenderSchemaException e = Assert.assertThrows(
                                LineSenderSchemaException.class,
                                () -> writeInvalidValue(currentSender, table, rowId, stage, isT0)
                        );
                        if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                            Assert.assertEquals(runDesc + " SCHEMA_UNAVAILABLE in auto mode", "strict", mode);
                        }
                        if (globalPublishedFsn(sender) > fsnBefore) {
                            onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                        }
                    } else if (op < 64) {
                        String table = rnd.nextBoolean() ? t0 : t1;
                        long rowId = nextRowId++;
                        mustNotAppear.add(rowId);
                        long fsnBefore = globalPublishedFsn(sender);
                        sender.table(table).longColumn("row_id", rowId).symbol("sym", "cancelled");
                        sender.cancelRow();
                        if (globalPublishedFsn(sender) > fsnBefore) {
                            onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                        }
                    } else if (op < 74) {
                        sender.flush();
                        commitPending(bufferedRows, deferredRows, committedRows);
                    } else if (op < 80) {
                        // Exact oracle: every row still in bufferedRows is guaranteed unflushed.
                        for (int i = 0, n = bufferedRows.size(); i < n; i++) {
                            mustNotAppear.add(bufferedRows.get(i).rowId);
                        }
                        bufferedRows.clear();
                        sender.reset();
                    } else if (op < 86) {
                        if (ttlMillis < Long.MAX_VALUE / 1_000_000L) {
                            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(ttlMillis) + 1L);
                        } else {
                            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1_001L));
                        }
                    } else if (op < 92) {
                        int[] updated = alterRandomColumn(rnd, t0, t1, t0Stage, t1Stage);
                        if (updated[0] != t0Stage || updated[1] != t1Stage) {
                            t0Stage = updated[0];
                            t1Stage = updated[1];
                            altersDone++;
                        }
                    } else if (op < 96 && restartsDone < 2) {
                        restartsDone++;
                        nextRowId = bounceServerWithOfflineWrite(
                                server, sender, t1, t1Stage, nextRowId, runDesc,
                                disconnectedRef, reconnectedRef, bufferedRows, deferredRows, committedRows
                        );
                    } else if (reopensDone < 1) {
                        reopensDone++;
                        long[] idHolder = {nextRowId};
                        sender = reopenSfWithUnackedFrame(
                                server, sender, port, sfDir, mode, isTransactional, ttlMillis, autoFlushRows,
                                t0, t1, t0Stage, t1Stage, idHolder, runDesc, clock,
                                disconnectedRef, reconnectedRef, bufferedRows, deferredRows, committedRows
                        );
                        nextRowId = idHolder[0];
                    }
                }

                // Guarantee at least one ALTER, one restart, and one unacked-SF reopen per run.
                if (altersDone == 0) {
                    int[] updated = alterRandomColumn(rnd, t0, t1, t0Stage, t1Stage);
                    t0Stage = updated[0];
                    t1Stage = updated[1];
                }
                if (restartsDone == 0) {
                    nextRowId = bounceServerWithOfflineWrite(
                            server, sender, t1, t1Stage, nextRowId, runDesc,
                            disconnectedRef, reconnectedRef, bufferedRows, deferredRows, committedRows
                    );
                }
                if (reopensDone == 0) {
                    long[] idHolder = {nextRowId};
                    sender = reopenSfWithUnackedFrame(
                            server, sender, port, sfDir, mode, isTransactional, ttlMillis, autoFlushRows,
                            t0, t1, t0Stage, t1Stage, idHolder, runDesc, clock,
                            disconnectedRef, reconnectedRef, bufferedRows, deferredRows, committedRows
                    );
                    nextRowId = idHolder[0];
                }

                sender.flush();
                commitPending(bufferedRows, deferredRows, committedRows);
                Assert.assertTrue(runDesc + " final drain timed out", sender.drain(30_000));
            } finally {
                sender.close();
            }
        }

        verifyTable(runDesc, t0, committedRows, mustNotAppear);
        verifyTable(runDesc, t1, committedRows, mustNotAppear);

        execute("DROP TABLE " + t0);
        execute("DROP TABLE " + t1);
        drainWalQueue();
    }

    private int[] alterRandomColumn(Rnd rnd, String t0, String t1, int t0Stage, int t1Stage) throws Exception {
        boolean canAlterT0 = t0Stage < 2;
        boolean canAlterT1 = t1Stage < 1;
        if (!canAlterT0 && !canAlterT1) {
            return new int[]{t0Stage, t1Stage};
        }
        boolean isPickT0 = canAlterT0 && (!canAlterT1 || rnd.nextBoolean());
        if (isPickT0) {
            String targetType = t0Stage == 0 ? "LONG" : "DOUBLE";
            execute("ALTER TABLE " + t0 + " ALTER COLUMN v TYPE " + targetType);
            drainWalQueue();
            return new int[]{t0Stage + 1, t1Stage};
        }
        execute("ALTER TABLE " + t1 + " ALTER COLUMN v TYPE DOUBLE");
        drainWalQueue();
        return new int[]{t0Stage, t1Stage + 1};
    }

    private static long bounceServerWithOfflineWrite(
            RestartableQwpServer server,
            Sender sender,
            String t1,
            int t1Stage,
            long nextRowId,
            String runDesc,
            AtomicReference<CountDownLatch> disconnectedRef,
            AtomicReference<CountDownLatch> reconnectedRef,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) throws Exception {
        CountDownLatch disc = new CountDownLatch(1);
        CountDownLatch recon = new CountDownLatch(1);
        disconnectedRef.set(disc);
        reconnectedRef.set(recon);
        server.stop();
        Assert.assertTrue(runDesc + " sender did not disconnect", disc.await(10, TimeUnit.SECONDS));

        long offlineRowId = nextRowId++;
        ExpectedRow offlineRow = writeValidRow(sender, t1, offlineRowId, "sym_off", t1Stage, false);
        bufferedRows.add(offlineRow);
        sender.flush();
        commitPending(bufferedRows, deferredRows, committedRows);

        server.start();
        Assert.assertTrue(runDesc + " sender did not reconnect", recon.await(15, TimeUnit.SECONDS));
        return nextRowId;
    }

    private static Sender reopenSfWithUnackedFrame(
            RestartableQwpServer server,
            Sender sender,
            int port,
            String sfDir,
            String mode,
            boolean isTransactional,
            long ttlMillis,
            int autoFlushRows,
            String t0,
            String t1,
            int t0Stage,
            int t1Stage,
            long[] nextRowIdHolder,
            String runDesc,
            AtomicLong clock,
            AtomicReference<CountDownLatch> disconnectedRef,
            AtomicReference<CountDownLatch> reconnectedRef,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) throws Exception {
        // Stop server so the flushed frame genuinely persists unacked in sf_dir before close.
        CountDownLatch disc = new CountDownLatch(1);
        disconnectedRef.set(disc);
        server.stop();
        Assert.assertTrue(runDesc + " sender did not disconnect before SF reopen", disc.await(10, TimeUnit.SECONDS));

        long persistedRowId = nextRowIdHolder[0]++;
        ExpectedRow persistedRow = writeValidRow(sender, t1, persistedRowId, "sym_sf_reopen", t1Stage, false);
        bufferedRows.add(persistedRow);
        sender.flush();
        commitPending(bufferedRows, deferredRows, committedRows);
        sender.close();

        server.start();
        Sender reopened = openSender(
                port, sfDir, mode, isTransactional, ttlMillis, autoFlushRows, clock, disconnectedRef, reconnectedRef
        );
        Assert.assertTrue(runDesc + " SF reopen recovery drain timed out", reopened.drain(15_000));
        nextRowIdHolder[0] = primeSchemas(
                reopened, t0, t1, t0Stage, t1Stage, nextRowIdHolder[0], runDesc,
                bufferedRows, deferredRows, committedRows
        );
        return reopened;
    }

    private static long globalPublishedFsn(Sender sender) {
        QwpWebSocketSender ws = (QwpWebSocketSender) sender;
        return ws.getFsnEpochBaseForTesting() + ws.getCursorEngineForTesting().publishedFsn();
    }

    private static void onSenderPublished(
            Sender sender,
            boolean isTransactional,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) {
        QwpWebSocketSender ws = (QwpWebSocketSender) sender;
        if (isTransactional && ws.hasDeferredMessagesForTesting()) {
            deferredRows.addAll(bufferedRows);
            bufferedRows.clear();
        } else {
            commitPending(bufferedRows, deferredRows, committedRows);
        }
    }

    private static void commitPending(
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) {
        for (int i = 0, n = deferredRows.size(); i < n; i++) {
            ExpectedRow row = deferredRows.get(i);
            committedRows.put(row.rowId, row);
        }
        deferredRows.clear();
        for (int i = 0, n = bufferedRows.size(); i < n; i++) {
            ExpectedRow row = bufferedRows.get(i);
            committedRows.put(row.rowId, row);
        }
        bufferedRows.clear();
    }

    private static long primeSchemas(
            Sender sender,
            String t0,
            String t1,
            int t0Stage,
            int t1Stage,
            long nextRowId,
            String runDesc,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) {
        bufferedRows.add(writeValidRow(sender, t0, nextRowId++, "sym_0", t0Stage, true));
        bufferedRows.add(writeValidRow(sender, t1, nextRowId++, "sym_1", t1Stage, false));
        sender.flush();
        commitPending(bufferedRows, deferredRows, committedRows);
        Assert.assertTrue(runDesc + " prime drain failed", sender.drain(15_000));
        return nextRowId;
    }

    private static Sender openSender(
            int port,
            String sfDir,
            String mode,
            boolean isTransactional,
            long ttlMillis,
            int autoFlushRows,
            AtomicLong clock,
            AtomicReference<CountDownLatch> disconnectedRef,
            AtomicReference<CountDownLatch> reconnectedRef
    ) {
        String cfg = "ws::addr=localhost:" + port
                + ";sf_dir=" + sfDir
                + ";sender_id=e2e_fuzz"
                + ";schema_mode=" + mode
                + ";schema_ttl_millis=" + ttlMillis
                + ";schema_wait_millis=5000"
                + ";transaction=" + (isTransactional ? "on" : "off")
                + ";auto_flush_rows=" + autoFlushRows
                + ";auto_flush_bytes=0;auto_flush_interval=off"
                + ";reconnect_initial_backoff_millis=10;reconnect_max_backoff_millis=50"
                + ";close_flush_timeout_millis=0;";
        Sender sender = Sender.builder(cfg)
                .connectionListener(event -> {
                    if (event.getKind() == SenderConnectionEvent.Kind.DISCONNECTED) {
                        disconnectedRef.get().countDown();
                    } else if (event.getKind() == SenderConnectionEvent.Kind.RECONNECTED) {
                        reconnectedRef.get().countDown();
                    }
                })
                .build();
        QwpWebSocketSender ws = (QwpWebSocketSender) sender;
        ws.setNanoClockForTesting(clock::get);
        ws.setBacklogNanoClockForTesting(clock::get);
        return sender;
    }

    private static void writeWithSchemaChangedRetry(
            Sender sender,
            String table,
            long rowId,
            String sym,
            int stage,
            boolean isT0,
            String mode,
            boolean isTransactional,
            String runDesc,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows,
            Set<Long> mustNotAppear
    ) {
        for (int attempt = 0; attempt < 2; attempt++) {
            long fsnBefore = globalPublishedFsn(sender);
            try {
                sender.table(table);
                long fsnAfterTable = globalPublishedFsn(sender);
                if (fsnAfterTable > fsnBefore) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                ExpectedRow row = populateRow(sender, table, rowId, sym, stage, isT0);
                long fsnAfterAt = globalPublishedFsn(sender);
                bufferedRows.add(row);
                if (fsnAfterAt > fsnAfterTable) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                return;
            } catch (LineSenderSchemaException e) {
                if (globalPublishedFsn(sender) > fsnBefore) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_CHANGED && attempt == 0) {
                    continue;
                }
                if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                    Assert.assertEquals(runDesc + " SCHEMA_UNAVAILABLE in auto mode", "strict", mode);
                }
                mustNotAppear.add(rowId);
                return;
            }
        }
        mustNotAppear.add(rowId);
    }

    private static ExpectedRow writeValidRow(
            Sender sender,
            String table,
            long rowId,
            String sym,
            int stage,
            boolean isT0
    ) {
        sender.table(table);
        return populateRow(sender, table, rowId, sym, stage, isT0);
    }

    private static ExpectedRow populateRow(
            Sender sender,
            String table,
            long rowId,
            String sym,
            int stage,
            boolean isT0
    ) {
        long tsMicros = rowId * 1_000L;
        if (isT0) {
            if (stage == 0) {
                int v = (int) rowId;
                sender.longColumn("row_id", rowId).symbol("sym", sym)
                        .longColumn("v", v).at(tsMicros, ChronoUnit.MICROS);
                return new ExpectedRow(table, rowId, sym, v);
            }
            if (stage == 1) {
                long v = 3_000_000_000L + rowId;
                sender.longColumn("row_id", rowId).symbol("sym", sym)
                        .longColumn("v", v).at(tsMicros, ChronoUnit.MICROS);
                return new ExpectedRow(table, rowId, sym, v);
            }
            double v = rowId + 0.5;
            sender.longColumn("row_id", rowId).symbol("sym", sym)
                    .doubleColumn("v", v).at(tsMicros, ChronoUnit.MICROS);
            return new ExpectedRow(table, rowId, sym, v);
        }
        // Dyadic fraction: exact in both FLOAT and DOUBLE across widening.
        double v = (rowId % 1_000L) + 0.5;
        sender.longColumn("row_id", rowId).symbol("sym", sym)
                .doubleColumn("v", v).at(tsMicros, ChronoUnit.MICROS);
        return new ExpectedRow(table, rowId, sym, v);
    }

    private static void writeInvalidValue(
            Sender sender,
            String table,
            long rowId,
            int stage,
            boolean isT0
    ) {
        long tsMicros = rowId * 1_000L;
        if (isT0 && stage == 0) {
            sender.table(table).longColumn("row_id", rowId).symbol("sym", "bad")
                    .longColumn("v", 3_000_000_000L + rowId).at(tsMicros, ChronoUnit.MICROS);
            return;
        }
        sender.table(table).longColumn("row_id", rowId).symbol("sym", "bad")
                .stringColumn("v", "not_a_number_" + rowId).at(tsMicros, ChronoUnit.MICROS);
    }

    private void verifyTable(
            String runDesc,
            String table,
            Map<Long, ExpectedRow> committedRows,
            Set<Long> mustNotAppear
    ) throws Exception {
        Set<Long> expectedIdsForTable = new HashSet<>();
        for (ExpectedRow row : committedRows.values()) {
            if (table.equals(row.table)) {
                expectedIdsForTable.add(row.rowId);
            }
        }
        TestUtils.assertEventually(() -> {
            drainWalQueue();
            Map<Long, ExpectedRow> actualRows = new HashMap<>();
            try (RecordCursorFactory factory = select("SELECT row_id, sym, v::DOUBLE FROM " + table);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Record r = cursor.getRecord();
                while (cursor.hasNext()) {
                    long rowId = r.getLong(0);
                    CharSequence sym = r.getSymA(1);
                    double v = r.getDouble(2);
                    ExpectedRow prev = actualRows.put(
                            rowId, new ExpectedRow(table, rowId, sym != null ? sym.toString() : null, v)
                    );
                    Assert.assertNull(runDesc + " table=" + table + " duplicate row_id=" + rowId, prev);
                }
            }
            for (Long id : expectedIdsForTable) {
                Assert.assertTrue(runDesc + " table=" + table + " missing row_id=" + id,
                        actualRows.containsKey(id));
            }
            for (Map.Entry<Long, ExpectedRow> entry : actualRows.entrySet()) {
                long rowId = entry.getKey();
                ExpectedRow actual = entry.getValue();
                Assert.assertFalse(runDesc + " table=" + table + " discarded row_id landed: " + rowId,
                        mustNotAppear.contains(rowId));
                ExpectedRow expected = committedRows.get(rowId);
                Assert.assertNotNull(runDesc + " table=" + table + " unexpected row_id: " + rowId, expected);
                Assert.assertEquals(runDesc + " row_id=" + rowId + " sym", expected.sym, actual.sym);
                Assert.assertEquals(runDesc + " row_id=" + rowId + " v",
                        expected.expectedDouble, actual.expectedDouble, 0.0);
            }
        }, 30);
    }

    private static final class ExpectedRow {
        final String table;
        final long rowId;
        final String sym;
        final double expectedDouble;

        ExpectedRow(String table, long rowId, String sym, double expectedDouble) {
            this.table = table;
            this.rowId = rowId;
            this.sym = sym;
            this.expectedDouble = expectedDouble;
        }
    }
}
