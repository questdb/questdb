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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.wal.WalSkips;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.stream.Stream;

/**
 * The SKIP record that {@code RESUME WAL FROM TXN} writes to the sequencer log ({@link WalUtils#SKIP_WAL_ID}), and
 * what WAL apply does with it. {@link DataFiles} plays another node: it brings the table's data files back to an
 * earlier transaction while the log keeps everything, as on a replica that is behind the log it downloaded.
 */
@RunWith(Parameterized.class)
public class WalSkipRecordTest extends AbstractCairoTest {
    private static final AtomicBoolean isReplica = new AtomicBoolean();
    private static final AtomicBoolean isRoleSwitchInProgress = new AtomicBoolean();
    private final String commitMode;
    private final int seqPartTxnCount;

    public WalSkipRecordTest(int seqPartTxnCount, String commitMode) {
        this.seqPartTxnCount = seqPartTxnCount;
        this.commitMode = commitMode;
    }

    // Both log formats: 0 is V1, and a V2 log with 3 records in a part has a skip and its record in different parts.
    @Parameterized.Parameters(name = "seqPart={0}, commitMode={1}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][]{{0, "nosync"}, {3, "nosync"}, {0, "adaptive"}, {3, "sync"}});
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public boolean isReadOnlyMode() {
                return isReplica.get() || super.isReadOnlyMode();
            }

            @Override
            public boolean isRoleSwitchInProgress() {
                return isRoleSwitchInProgress.get();
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Override
    public void setUp() {
        isReplica.set(false);
        isRoleSwitchInProgress.set(false);
        super.setUp();
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, seqPartTxnCount);
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
    }

    @Test
    public void testAppliedBeforeRecordSuspends() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            final DataFiles empty = new DataFiles(token);
            insert(1);
            insert(2);
            insert(3);
            // The other node applies all three, then it receives the record.
            drainWalQueue();
            final DataFiles ahead = new DataFiles(token);
            empty.restore();
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 3");
            insert(5);
            drainWalQueue();
            assertIds(3, 5);

            ahead.restore();
            drainWalQueue();
            assertDiverged(token, 3, 1, 2, 4);
            // The operator can accept the difference.
            execute("ALTER TABLE t RESUME WAL FROM TXN 5");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(1, 2, 3, 5);
        });
    }

    @Test
    public void testCrashBetweenRecordAndSkip() throws Exception {
        final AtomicBoolean isFailing = new AtomicBoolean();
        assertMemoryLeak(new SkipFileFault(isFailing), () -> {
            final TableToken token = createTable();
            insert(1);
            drainWalQueue();
            suspend(token);
            insert(2);
            insert(3);
            failResume(isFailing, 3);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            assertRecords(token, 4, 2, 2);

            // A retry finds the record and does not write another one.
            failResume(isFailing, 3);
            assertRecords(token, 4, 2, 2);

            // The node restarts instead: WAL apply finds the record too.
            restart();
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(1, 3);
            assertRecords(token, 4, 2, 2);
            assertCaughtUp(token, 4);
        });
    }

    @Test
    public void testFailedSkipDoesNotCountAsSkipped() throws Exception {
        final AtomicBoolean isFailing = new AtomicBoolean();
        assertMemoryLeak(new SkipFileCloseFault(isFailing), () -> {
            final TableToken token = createTable();
            final DataFiles empty = new DataFiles(token);
            insert(1);
            insert(2);
            insert(3);
            // A replica writes no record. Its skip fails after it wrote the file, and the operator gives up on it.
            isReplica.set(true);
            suspend(token);
            isFailing.set(true);
            try {
                engine.getTableSequencerAPI().resumeTable(token, 3);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "simulated close failure");
            }
            Assert.assertFalse(isFailing.get());
            engine.getTableSequencerAPI().resumeTable(token, 0);
            drainWalQueue();
            assertIds(1, 2, 3);
            final DataFiles replica = new DataFiles(token);

            // The primary skips the same transactions, and the replica gets the record.
            isReplica.set(false);
            empty.restore();
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 3");
            replica.restore();
            drainWalQueue();
            assertDiverged(token, 3, 1, 2, 4);
        });
    }

    @Test
    public void testFileGoesOnceRecordApplied() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            Assert.assertTrue(Files.exists(tableDir(token).resolve(WalSkips.FILE_NAME)));
            Assert.assertFalse(Files.exists(tableDir(token).resolve(WalUtils.SEQ_DIR).resolve(WalSkips.FILE_NAME)));
            drainWalQueue();
            assertIds(2);
            if (!"adaptive".equals(commitMode)) {
                Assert.assertFalse(Files.exists(tableDir(token).resolve(WalSkips.FILE_NAME)));
            }
        });
    }

    @Test
    public void testFileLossSuspends() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            restart();
            Files.delete(tableDir(token).resolve(WalSkips.FILE_NAME));
            drainWalQueue();
            // Transaction 1 is behind the table's transaction and nothing says that the table skipped it.
            assertDiverged(token, 2, 1, 1, 3);
        });
    }

    @Test
    public void testFilesPastTableTxnDoNotCount() throws Exception {
        // The file is written before the skip commits. A crash in between leaves it ahead of the table; when the
        // record is lost too, the transactions apply, and the file must not say otherwise.
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            final DataFiles empty = new DataFiles(token);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            restart();
            final byte[] file = Files.readAllBytes(tableDir(token).resolve(WalSkips.FILE_NAME));
            empty.restore();
            Files.write(tableDir(token).resolve(WalSkips.FILE_NAME), file);
            // The table opens at transaction 0 with the file of transaction 1, and finds the record in the log.
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(2);
        });
    }

    @Test
    public void testRecordFoundWhileSuspended() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            final DataFiles empty = new DataFiles(token);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            empty.restore();

            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            tracker.initTxns(0, 3, false);
            // Suspended for another reason than a failed apply: the record does not matter.
            suspend(token);
            engine.getTableSequencerAPI().resumeTableIfSkipRecorded(token);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            // The failed run saw the record already, and failed nevertheless.
            tracker.setSkipScanSeqTxn(3);
            engine.getTableSequencerAPI().resumeTableIfSkipRecorded(token);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            // The operator's SUSPEND WAL stays.
            tracker.setSkipScanSeqTxn(2);
            engine.getTableSequencerAPI().setHardSuspended(token, true);
            engine.getTableSequencerAPI().resumeTableIfSkipRecorded(token);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            engine.getTableSequencerAPI().setHardSuspended(token, false);
            // The record came after the failed run.
            engine.getTableSequencerAPI().resumeTableIfSkipRecorded(token);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            drainWalQueue();
            assertIds(2);
        });
    }

    @Test
    public void testRecordFoundWhileSuspendedAfterScanMoved() throws Exception {
        final AtomicReference<Runnable> onLogOpen = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final Runnable action = onLogOpen.get();
                if (action != null && Utf8s.containsAscii(name, WalUtils.SEQ_DIR)) {
                    onLogOpen.set(null);
                    action.run();
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            final DataFiles empty = new DataFiles(token);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            empty.restore();

            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            tracker.initTxns(0, 3, false);
            suspend(token);
            tracker.setSkipScanSeqTxn(1);
            // While this call reads the log, another one finishes that read it when it had two transactions.
            onLogOpen.set(() -> tracker.setSkipScanSeqTxn(2));
            engine.getTableSequencerAPI().resumeTableIfSkipRecorded(token);
            Assert.assertNull("the log was read", onLogOpen.get());
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            drainWalQueue();
            assertIds(2);
        });
    }

    @Test
    public void testRecordIsDurableBeforeSkip() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // Longer than the test: only the resume itself flushes the log.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, "60s");
        final FlushesBeforeSkipFile ff = new FlushesBeforeSkipFile();
        assertMemoryLeak(ff, () -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            ff.flushes = 0;
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            // V2 flushes the part and the header.
            Assert.assertEquals(seqPartTxnCount > 0 ? 2 : 1, ff.flushesBeforeSkipFile);
        });
    }

    @Test
    public void testRestoreOfCheckpointBetweenSkipAndRecord() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            execute("CHECKPOINT CREATE");
            try {
                restart();
                // What the restore brings back must include the file: transaction 1 is skipped in the checkpoint.
                Files.delete(tableDir(token).resolve(WalSkips.FILE_NAME));
                Files.createFile(Paths.get(configuration.getInstallRoot().toString(), TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME));
                engine.checkpointRecover();
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                assertIds(2);
            } finally {
                engine.checkpointRelease();
            }
        });
    }

    @Test
    public void testRestoreOfCheckpointCopiedAfterRecordApplied() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            execute("CHECKPOINT CREATE");
            try {
                // The table goes on past the record before the operator copies its directory, which has to hold the
                // file for the transaction the checkpoint is at.
                drainWalQueue();
                assertIds(2);
                Assert.assertTrue(Files.exists(tableDir(token).resolve(WalSkips.FILE_NAME)));
                restart();
                Files.createFile(Paths.get(configuration.getInstallRoot().toString(), TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME));
                engine.checkpointRecover();
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                assertIds(2);
            } finally {
                engine.checkpointRelease();
            }
        });
    }

    @Test
    public void testRestartBetweenSkipAndRecord() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            restart();
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(2);
            assertCaughtUp(token, 3);
        });
    }

    @Test
    public void testResumeDuringDemoteIsRefused() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            final Lock demoteLock = engine.getRoleSwitchWriteLock();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final Thread resume = new Thread(() -> {
                try {
                    engine.getTableSequencerAPI().resumeTable(token, 2);
                } catch (Throwable th) {
                    error.set(th);
                } finally {
                    io.questdb.std.str.Path.clearThreadLocals();
                }
            });
            demoteLock.lock();
            try {
                resume.start();
                // It has read the role once it waits for the lock.
                TestUtils.assertEventually(() -> Assert.assertTrue(
                        resume.getState() == Thread.State.WAITING || resume.getState() == Thread.State.TIMED_WAITING
                ));
                isReplica.set(true);
            } finally {
                demoteLock.unlock();
            }
            resume.join();
            Assert.assertTrue(String.valueOf(error.get()), error.get() instanceof CairoException e && e.isReadOnlyAccessRefusal());
            Assert.assertEquals(2, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
        });
    }

    @Test
    public void testResumeDuringRoleSwitchIsRefused() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            // A demote or a promote that has not settled: the node is read-only, and may end as a primary.
            isReplica.set(true);
            isRoleSwitchInProgress.set(true);
            try {
                execute("ALTER TABLE t RESUME WAL FROM TXN 2");
                Assert.fail();
            } catch (CairoException e) {
                Assert.assertTrue(e.isReadOnlyAccessRefusal());
            }
            Assert.assertEquals(2, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            // A plain RESUME WAL skips nothing.
            execute("ALTER TABLE t RESUME WAL");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            // Settled as the primary it was: the skip is recorded.
            suspend(token);
            isReplica.set(false);
            isRoleSwitchInProgress.set(false);
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            assertRecords(token, 3, 1, 1);
            drainWalQueue();
            assertIds(2);
        });
    }

    @Test
    public void testResumePastLastTxn() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            insert(2);
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 3");
            assertRecords(token, 3, 1, 2);
            insert(4);
            drainWalQueue();
            assertIds(4);
            assertCaughtUp(token, 4);
        });
    }

    @Test
    public void testSkipOfMissingWalFiles() throws Exception {
        // The skipped transaction cannot be read: neither the skip nor the lookahead may open its files.
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            engine.releaseInactive();
            restart();
            final int walId;
            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, 0)) {
                Assert.assertTrue(cursor.hasNext());
                walId = cursor.getWalId();
            }
            final DataFiles empty = new DataFiles(token);
            insert(2);
            restart();
            deleteRecursively(tableDir(token).resolve(WalUtils.WAL_NAME_BASE + walId));
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            execute("ALTER TABLE t RESUME WAL FROM TXN 2");
            drainWalQueue();
            assertIds(2);

            empty.restore();
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(2);
        });
    }

    @Test
    public void testSkipsAtEveryPosition() throws Exception {
        // The primary applies up to the skipped range, the other node starts from any transaction before it.
        assertMemoryLeak(() -> {
            for (int from = 1; from <= 5; from++) {
                for (int to = from; to <= 5; to++) {
                    execute("DROP TABLE IF EXISTS t");
                    drainWalQueue();
                    final TableToken token = createTable();
                    final DataFiles empty = new DataFiles(token);
                    final LongList expected = new LongList();
                    for (int id = 1; id < from; id++) {
                        insert(id);
                        expected.add(id);
                    }
                    drainWalQueue();
                    suspend(token);
                    for (int id = from; id <= 5; id++) {
                        insert(id);
                        if (id > to) {
                            expected.add(id);
                        }
                    }
                    execute("ALTER TABLE t RESUME WAL FROM TXN " + (to + 1));
                    assertRecords(token, 6, from, to);
                    insert(7);
                    expected.add(7);
                    drainWalQueue();
                    assertIds(expected);

                    empty.restore();
                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                    assertIds(expected);
                    assertCaughtUp(token, 7);
                }
            }
        });
    }

    @Test
    public void testSkippedRecordIsStillChecked() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            final DataFiles empty = new DataFiles(token);
            insert(1);
            insert(2);
            drainWalQueue();
            final DataFiles ahead = new DataFiles(token);
            insert(3);
            insert(4);
            empty.restore();
            suspend(token);
            execute("ALTER TABLE t RESUME WAL FROM TXN 3");
            // The second skip has the record of the first one, transaction 5, in its range.
            suspend(token);
            insert(6);
            execute("ALTER TABLE t RESUME WAL FROM TXN 7");
            insert(8);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(8);
            assertCaughtUp(token, 8);

            // A node that applied what the first record skips finds out, although the second one skips the record.
            ahead.restore();
            drainWalQueue();
            assertDiverged(token, 4, 1, 2, 5);
        });
    }

    @Test
    public void testSkippedReplacementKeepsEarlierRows() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            final DataFiles empty = new DataFiles(token);
            insert(1);
            insert(2);
            drainWalQueue();
            suspend(token);
            execute("TRUNCATE TABLE t");
            insert(4);
            execute("ALTER TABLE t RESUME WAL FROM TXN 4");
            drainWalQueue();
            assertIds(1, 2, 4);
            // The other node must not leave out the rows before a TRUNCATE that never applies.
            empty.restore();
            drainWalQueue();
            assertIds(1, 2, 4);
        });
    }

    @Test
    public void testSkippedSchemaChangeIsSkippedEverywhere() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createTable();
            insert(1);
            final DataFiles empty = new DataFiles(token);
            drainWalQueue();
            suspend(token);
            insert(2);
            execute("ALTER TABLE t ADD COLUMN x INT");
            execute("ALTER TABLE t RESUME WAL FROM TXN 4");
            drainWalQueue();
            assertIds(1);
            empty.restore();
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertIds(1);
            assertCaughtUp(token, 4);
        });
    }

    private static TableToken createTable() throws Exception {
        execute("CREATE TABLE t (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        return engine.verifyTableName("t");
    }

    private static void deleteRecursively(Path path) throws IOException {
        try (Stream<Path> files = Files.walk(path)) {
            final List<Path> list = files.sorted(Comparator.reverseOrder()).toList();
            for (int i = 0, n = list.size(); i < n; i++) {
                Files.delete(list.get(i));
            }
        }
    }

    private static void failResume(AtomicBoolean isFailing, int fromTxn) throws Exception {
        isFailing.set(true);
        try {
            execute("ALTER TABLE t RESUME WAL FROM TXN " + fromTxn);
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), WalSkips.FILE_NAME);
        } finally {
            isFailing.set(false);
        }
    }

    private static void insert(int id) throws Exception {
        execute("INSERT INTO t (id, sym, ts) VALUES (" + id + ", 's" + id + "', '2024-01-01T00:00:0" + id + ".000000Z')");
    }

    private static void restart() {
        engine.clear();
    }

    private static void suspend(TableToken token) {
        engine.getTableSequencerAPI().suspendTable(token, ErrorTag.NONE, "test");
    }

    private static Path tableDir(TableToken token) {
        return Paths.get(root, token.getDirName());
    }

    private void assertCaughtUp(TableToken token, long seqTxn) throws Exception {
        assertQuery("SELECT writerTxn, sequencerTxn, suspended FROM wal_tables() WHERE name = '" + token.getTableName() + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("writerTxn\tsequencerTxn\tsuspended\n" + seqTxn + "\t" + seqTxn + "\tfalse\n");
    }

    private void assertDiverged(TableToken token, long writerTxn, long from, long to, long recordTxn) throws Exception {
        assertQuery("SELECT writerTxn, suspended, errorMessage FROM wal_tables() WHERE name = '" + token.getTableName() + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("writerTxn\tsuspended\terrorMessage\n" + writerTxn + "\ttrue\t"
                        + "table has applied transactions that were skipped on the primary with RESUME WAL FROM TXN, "
                        + "its data differs, rebuild the table on this node [table=t, skipFrom=" + from + ", skipTo=" + to
                        + ", seqTxn=" + recordTxn + "]\n");
    }

    private void assertIds(long... ids) throws Exception {
        assertIds(new LongList(ids));
    }

    private void assertIds(LongList ids) throws Exception {
        final StringBuilder expected = new StringBuilder("id\tsym\n");
        for (int i = 0, n = ids.size(); i < n; i++) {
            expected.append(ids.getQuick(i)).append("\ts").append(ids.getQuick(i)).append('\n');
        }
        assertQuery("SELECT id, sym FROM t").noLeakCheck().expectSize().returns(expected.toString());
    }

    private void assertRecords(TableToken token, long lastTxn, long from, long to) {
        try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, 0)) {
            Assert.assertEquals(lastTxn, cursor.getMaxTxn());
            while (cursor.hasNext()) {
                if (cursor.getTxn() == lastTxn) {
                    Assert.assertEquals(WalUtils.SKIP_WAL_ID, cursor.getWalId());
                    Assert.assertEquals(from, WalSkips.getSkipFrom(cursor));
                    Assert.assertEquals(to, WalSkips.getSkipTo(cursor));
                } else {
                    Assert.assertNotEquals(WalUtils.SKIP_WAL_ID, cursor.getWalId());
                }
            }
        }
    }

    // The table directory without its log and its WAL.
    private static class DataFiles {
        private final Path copy;
        private final Path dir;

        DataFiles(TableToken token) throws IOException {
            engine.clear();
            dir = tableDir(token);
            copy = Files.createTempDirectory(temp.getRoot().toPath(), "data");
            copyData(dir, copy);
        }

        private static void copyData(Path src, Path dst) throws IOException {
            final File[] files = src.toFile().listFiles();
            Assert.assertNotNull(files);
            for (File file : files) {
                if (isData(file)) {
                    try (Stream<Path> tree = Files.walk(file.toPath())) {
                        final List<Path> list = tree.toList();
                        for (int i = 0, n = list.size(); i < n; i++) {
                            Files.copy(list.get(i), dst.resolve(src.relativize(list.get(i))));
                        }
                    }
                }
            }
        }

        private static boolean isData(File file) {
            return !file.getName().equals(WalUtils.SEQ_DIR) && !(file.isDirectory() && file.getName().startsWith(WalUtils.WAL_NAME_BASE));
        }

        void restore() throws IOException {
            engine.clear();
            final File[] files = dir.toFile().listFiles();
            Assert.assertNotNull(files);
            for (File file : files) {
                if (isData(file)) {
                    deleteRecursively(file.toPath());
                }
            }
            copyData(copy, dir);
        }
    }

    // Counts the flushes until the table writes down what it skips, which it does before it skips.
    private static class FlushesBeforeSkipFile extends TestFilesFacadeImpl {
        private int flushes;
        private int flushesBeforeSkipFile = -1;

        @Override
        public void fdatasync(long fd) {
            flushes++;
            super.fdatasync(fd);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            if (flushesBeforeSkipFile < 0 && Utf8s.endsWithAscii(name, WalSkips.FILE_NAME)) {
                flushesBeforeSkipFile = flushes;
            }
            return super.openRW(name, opts);
        }
    }

    // Fails once, when the file is on the disk already.
    private static class SkipFileCloseFault extends TestFilesFacadeImpl {
        private final AtomicBoolean isFailing;
        private long skipFileFd = -1;

        SkipFileCloseFault(AtomicBoolean isFailing) {
            this.isFailing = isFailing;
        }

        @Override
        public boolean close(long fd) {
            final boolean isClosed = super.close(fd);
            if (fd > -1 && fd == skipFileFd) {
                skipFileFd = -1;
                if (isFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("simulated close failure");
                }
            }
            return isClosed;
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            if (isFailing.get() && Utf8s.endsWithAscii(name, WalSkips.FILE_NAME)) {
                skipFileFd = fd;
            }
            return fd;
        }
    }

    private static class SkipFileFault extends TestFilesFacadeImpl {
        private final AtomicBoolean isFailing;

        SkipFileFault(AtomicBoolean isFailing) {
            this.isFailing = isFailing;
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            if (isFailing.get() && Utf8s.endsWithAscii(name, WalSkips.FILE_NAME)) {
                return -1;
            }
            return super.openRW(name, opts);
        }
    }
}
