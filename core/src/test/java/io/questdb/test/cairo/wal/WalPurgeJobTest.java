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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxnScoreboard;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FindVisitor;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectUtf8StringZ;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.META_FILE_NAME;
import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;
import static io.questdb.cairo.wal.WalUtils.SEQ_DIR;

public class WalPurgeJobTest extends AbstractCairoTest {
    private final FilesFacade ff = TestFilesFacadeImpl.INSTANCE;

    @Before
    public void setUp() {
        super.setUp();
        engine.setWalDirectoryPolicy(
                new DefaultWalDirectoryPolicy() {
                    @Override
                    public boolean isInUse(Path path) {
                        int size = path.size();
                        try {
                            return ff.exists(path.concat(".pending").concat("test.pending").$());
                        } finally {
                            path.trimTo(size);
                        }
                    }
                }
        );
    }

    @Test
    public void testChunkedSequencerPartsRemoved() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        assertMemoryLeak(() -> {
            int txnChunkSize = 10;
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);

            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            TableToken tableToken = engine.verifyTableName(tableName);

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            int txns = (int) (2.5 * txnChunkSize);
            for (int i = 0; i < txns; i++) {
                execute("insert into " + tableName + " values (" + i + ", '2022-02-24')");
            }

            assertSeqPartExistence(true, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            assertSeqPartExistence(true, tableToken, 2);
            assertWalExistence(true, tableToken, 1);

            drainPurgeJob();

            assertSeqPartExistence(true, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            assertSeqPartExistence(true, tableToken, 2);
            assertWalExistence(true, tableToken, 1);

            drainWalQueue();
            drainPurgeJob();

            assertExistence(true, tableToken);
            assertSeqPartExistence(false, tableToken, 0);
            assertSeqPartExistence(false, tableToken, 1);
            assertSeqPartExistence(true, tableToken, 2);
            assertWalExistence(true, tableToken, 1);

            engine.releaseAllWalWriters();
            drainPurgeJob();

            assertWalExistence(false, tableToken, 1);
        });
    }

    @Test
    public void testClosedButUnappliedSegment() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        // Test two segment with changes committed to the sequencer, but never applied to the table.
        // The WAL is closed but nothing can be purged.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");
            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            execute("alter table " + tableName + " add column s1 string");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z', 'x')");
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);
            assertWalLocked(tableName, 1);
            // Current segment (1) is locked by the writer
            assertSegmentLocked(tableName, 1, 1);

            // Release WAL and segments.
            engine.releaseInactive();
            assertWalNotLocked(tableName, 1);

            // The segments are not going to be cleaned up despite being both unlocked.
            drainPurgeJob();
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // Idempotency check
            for (int count = 0; count < 1000; ++count) {
                drainPurgeJob();
                assertWalExistence(true, tableName, 1);
                assertSegmentExistence(true, tableName, 1, 0);
                assertSegmentExistence(true, tableName, 1, 1);
            }

            // After draining, it's all deleted.
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts\ts1
                            1\t2022-02-24T00:00:00.000000Z\t
                            2\t2022-02-24T00:00:01.000000Z\tx
                            """);
            drainPurgeJob();
            assertWalExistence(false, tableName, 1);
            assertSegmentExistence(false, tableName, 1, 0);
            assertSegmentExistence(false, tableName, 1, 1);
        });
    }

    @Test
    public void testDirectorySequencerRace() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        // We need to enter a state where `tableName`:
        //   * Has two WAL directories, wal1 and wal2.
        //   * Both wal1 and wal2 have an inactive segment 0 and an active segment 1.
        //   * The sequencer is tracking both WALs and all segments.
        //
        // However, to simulate a race condition, during the `purgeWalSegments()` scan we
        // fudge the `FilesFacade` to only list wal0 (and not wal1).
        // This means that the logic will encounter (and ignore) wal1.
        //
        // We will then assert that only wal1/0 is cleaned and wal2/0 is not.

        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            assertWalExistence(true, tableName, 1);

            // A test FilesFacade that hides the "wal2" directory.
            String dirNamePath = Files.SEPARATOR + Chars.toString(engine.verifyTableName(tableName).getDirName());
            FilesFacade testFF = new TestFilesFacadeImpl() {
                @Override
                public void iterateDir(LPSZ path, FindVisitor func) {
                    if (Utf8s.endsWithAscii(path, dirNamePath)) {
                        final DirectUtf8StringZ name = new DirectUtf8StringZ();
                        super.iterateDir(path, (long pUtf8NameZ, int type) -> {
                            name.of(pUtf8NameZ);
                            if (!name.toString().equals("wal2")) {
                                func.onFind(pUtf8NameZ, type);
                            }
                        });
                    } else {
                        super.iterateDir(path, func);
                    }
                }
            };

            try (WalWriter walWriter1 = getWalWriter(tableName)) {
                // Assert we've obtained a writer to wal1 and we're not already on wal2.
                assertWalExistence(true, tableName, 1);
                assertWalExistence(false, tableName, 2);
                assertSegmentExistence(true, tableName, 1, 0);
                assertSegmentExistence(false, tableName, 1, 1);
                assertSegmentLocked(tableName, 1, 0);

                addColumn(walWriter1, "i1");
                TableWriter.Row row2 = walWriter1.newRow(MicrosTimestampDriver.floor("2022-02-25"));
                row2.putLong(0, 2);
                row2.putInt(2, 2);
                row2.append();

                // We assert that we've created a new segment.
                assertSegmentExistence(true, tableName, 1, 0);
                assertSegmentExistence(true, tableName, 1, 1);
                // Current segment (1) is locked
                assertSegmentLocked(tableName, 1, 1);

                // We commit the segment to the sequencer.
                walWriter1.commit();

                try (WalWriter walWriter2 = getWalWriter(tableName)) {
                    assertWalExistence(true, tableName, 1);
                    assertWalExistence(true, tableName, 2);
                    assertSegmentExistence(true, tableName, 2, 0);
                    assertSegmentExistence(false, tableName, 2, 1);

                    TableWriter.Row row3 = walWriter2.newRow(MicrosTimestampDriver.floor("2022-02-26"));
                    row3.putLong(0, 3);
                    row3.putInt(2, 3);
                    row3.append();
                    walWriter2.commit();

                    addColumn(walWriter2, "i2");
                    TableWriter.Row row4 = walWriter2.newRow(MicrosTimestampDriver.floor("2022-02-27"));
                    row4.putLong(0, 4);
                    row4.putInt(2, 4);
                    row4.putInt(3, 4);
                    row4.append();

                    assertSegmentExistence(true, tableName, 2, 0);
                    assertSegmentExistence(true, tableName, 2, 1);
                    // Current segment (1) is locked
                    assertSegmentLocked(tableName, 2, 1);

                    walWriter2.commit();

                    drainWalQueue();

                    assertQuery(tableName)
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    x\tts\ti1\ti2
                                    1\t2022-02-24T00:00:00.000000Z\tnull\tnull
                                    2\t2022-02-25T00:00:00.000000Z\t2\tnull
                                    3\t2022-02-26T00:00:00.000000Z\t3\tnull
                                    4\t2022-02-27T00:00:00.000000Z\t4\t4
                                    """);

                    assertWalExistence(true, tableName, 1);
                    assertSegmentExistence(true, tableName, 1, 0);
                    assertSegmentExistence(true, tableName, 1, 1);
                    assertSegmentLocked(tableName, 1, 1);  // wal1/1 locked
                    assertWalExistence(true, tableName, 2);
                    assertSegmentExistence(true, tableName, 2, 0);
                    assertSegmentExistence(true, tableName, 2, 1);
                    assertSegmentLocked(tableName, 2, 1);  // wal2/1 locked
                    TestUtils.drainPurgeJob(engine, testFF);
                    assertSegmentLocked(tableName, 1, 1);
                    assertWalExistence(true, tableName, 1);
                    assertSegmentExistence(false, tableName, 1, 0);  // DELETED
                    assertSegmentExistence(true, tableName, 1, 1);  // wal1/1 kept
                    assertSegmentLocked(tableName, 1, 1);  // wal1/1 locked
                    assertWalExistence(true, tableName, 2);
                    assertSegmentExistence(false, tableName, 2, 0);  // DELETED
                    assertSegmentExistence(true, tableName, 2, 1);  // wal2/1 kept
                    assertSegmentLocked(tableName, 2, 1);  // wal2/1 locked
                }
            }
        });
    }

    @Test
    public void testDroppedTablePendingSequencer() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            TableToken tableToken = engine.verifyTableName(tableName);

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            createPendingFile(tableToken);
            execute("drop table " + tableName);

            drainWalQueue();
            drainPurgeJob();

            assertExistence(true, tableToken);

            engine.releaseAllWalWriters();

            drainPurgeJob();
            assertExistence(true, tableToken);
            assertWalExistence(false, tableToken, 1);

            removePendingFile(tableToken);
            drainPurgeJob();
            assertExistence(false, tableToken);
        });
    }

    @Test
    public void testDroppedTablePurgeRemovesTxnScoreboard() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z')");
            execute("insert into " + tableName + " values (3, '2022-02-24T00:00:02.000000Z')");
            drainWalQueue();

            // Populate the pooled scoreboard with max txn >= 3.
            assertQuery("select count() from " + tableName).noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
            TableToken tableToken = engine.verifyTableName(tableName);

            execute("drop table " + tableName);
            drainWalQueue();
            engine.releaseAllWalWriters();
            drainPurgeJob();
            assertExistence(false, tableToken);

            // Re-acquiring the scoreboard for the same dirName without releaseInactive()
            // must yield a fresh scoreboard that admits txn=1 instead of timing out readers.
            try (TxnScoreboard scoreboard = engine.getTxnScoreboardPool().getTxnScoreboard(tableToken)) {
                Assert.assertTrue("dropped WAL table left stale TxnScoreboard in pool", scoreboard.acquireTxn(0, 1, 1));
                scoreboard.releaseTxn(0, 1);
            }
        });
    }

    @Test
    public void testGetTableMetadataNpeForDroppedTable() throws Exception {
        // Regression test for a race where WalPurgeJob calls getTableMetadata()
        // for a table that is concurrently dropped. A concurrent drop can close
        // the metadata pool tenant's txFile during refresh, causing NPE rather
        // than CairoException. fetchSequencerPairs() must catch NPE for dropped
        // tables and return gracefully.
        //
        // We simulate this by clearing the metadata pool cache and intercepting
        // FilesFacade.openRO: when the pool tries to re-create the metadata
        // tenant, we drop the table and throw NPE.
        String tableDirName = testName.getMethodName() + "~1";
        AtomicBoolean shouldFail = new AtomicBoolean(false);
        FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ path) {
                if (shouldFail.compareAndSet(true, false)
                        && Utf8s.containsAscii(path, tableDirName)
                        && Utf8s.endsWithAscii(path, META_FILE_NAME)) {
                    // Simulate concurrent drop: drop the table, then throw NPE
                    // like what happens when the metadata pool tenant's txFile
                    // is closed during a concurrent drop's notifyDropped().
                    try {
                        execute("drop table " + testName.getMethodName());
                    } catch (Exception ignored) {
                    }
                    throw new NullPointerException("simulated: txFile is null during concurrent drop");
                }
                return super.openRO(path);
            }
        };

        assertMemoryLeak(testFf, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            drainWalQueue();

            // Clear metadata pool so next getTableMetadata() creates a fresh tenant,
            // which goes through FilesFacade (openRO for _meta file) where we intercept.
            engine.releaseAllReaders();

            shouldFail.set(true);

            // This should not throw despite the NPE during metadata access:
            // fetchSequencerPairs catches NPE, detects the table is dropped, and returns.
            drainPurgeJob();
            drainWalQueue();
            engine.releaseAllWalWriters();
            drainPurgeJob();
        });
    }

    @Test
    public void testGetTableMetadataNpeForNonDroppedTableRethrows() throws Exception {
        // When getTableMetadata() throws NPE and the table is NOT dropped,
        // fetchSequencerPairs() re-throws. NPE bypasses the CairoException
        // catch in forAllWalTables(), so it propagates to the caller.
        String tableDirName = testName.getMethodName() + "~1";
        AtomicBoolean shouldFail = new AtomicBoolean(false);
        FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ path) {
                if (shouldFail.compareAndSet(true, false)
                        && Utf8s.containsAscii(path, tableDirName)
                        && Utf8s.endsWithAscii(path, META_FILE_NAME)) {
                    throw new NullPointerException("simulated: non-drop-related NPE");
                }
                return super.openRO(path);
            }
        };

        assertMemoryLeak(testFf, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            drainWalQueue();
            engine.releaseAllReaders();
            shouldFail.set(true);

            // NPE must propagate because the table is not dropped.
            try {
                drainPurgeJob();
                Assert.fail("Expected NullPointerException to propagate");
            } catch (NullPointerException e) {
                TestUtils.assertContains(e.getMessage(), "simulated");
            }
        });
    }

    @Test
    public void testGetTableMetadataPoolSlotReleasedAfterNpe() throws Exception {
        // When newTenant() in AbstractMultiTenantPool.get0() throws a
        // non-CairoException, the pool slot must be released so subsequent
        // getTableMetadata() calls can succeed.
        String tableDirName = testName.getMethodName() + "~1";
        AtomicBoolean shouldThrowNpe = new AtomicBoolean(false);
        FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ path) {
                if (shouldThrowNpe.compareAndSet(true, false)
                        && Utf8s.containsAscii(path, tableDirName)
                        && Utf8s.endsWithAscii(path, META_FILE_NAME)) {
                    throw new NullPointerException("simulated: pool slot leak test");
                }
                return super.openRO(path);
            }
        };

        assertMemoryLeak(testFf, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            drainWalQueue();
            engine.releaseAllReaders();
            shouldThrowNpe.set(true);

            // First call throws NPE during tenant creation in get0().
            TableToken tableToken = engine.verifyTableName(tableName);
            try {
                engine.getTableMetadata(tableToken).close();
                Assert.fail("Expected NullPointerException");
            } catch (NullPointerException e) {
                Assert.assertTrue(e.getMessage().contains("simulated"));
            }

            // Second call must succeed, proving the pool slot was released
            // by the Throwable catch in get0() and not permanently leaked.
            try (var metadata = engine.getTableMetadata(tableToken)) {
                Assert.assertTrue(metadata.getColumnCount() > 0);
            }
        });
    }

    @Test
    public void testGracefulBailWhenEngineClosing() throws Exception {
        // Regression test for a teardown race: during a primary->replica demote, ServerMain.close()
        // signals the engine closing, bounds the worker-pool halt, then frees the sequencer/metadata
        // mappings even if a WalPurgeJob worker is still mid-sweep. A worker that opens a TxReader on
        // the sequencer tx-log while the engine concurrently tears it down closes an already-evicted fd
        // and double-unmaps a tx-log region, which trips the FD_PARANOIA assert / the native-mem
        // counter under -ea.
        //
        // The fix makes fetchSequencerPairs() bail cleanly once engine.isClosing() is observed, mirroring
        // how the same job already skips a table that was dropped underneath it. This test sets the engine
        // closing flag and asserts the sweep does NOT open the table _txn reader (the crash site). It also
        // asserts the sweep does not throw. Before the fix the sweep opens the _txn reader; after the fix
        // it skips it. The closing flag is reset in a finally so the shared engine stays usable.
        final String tableName = testName.getMethodName();
        final String tableDirName = tableName + "~1";
        final AtomicInteger txnReaderOpens = new AtomicInteger();
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ path) {
                // The crash-site reader: WalPurgeJob.setTxnPath builds <dbRoot>/<table>/_txn (NOT under
                // the sequencer SEQ_DIR). Count only that open.
                if (Utf8s.containsAscii(path, tableDirName)
                        && !Utf8s.containsAscii(path, SEQ_DIR)
                        && Utf8s.endsWithAscii(path, TXN_FILE_NAME)) {
                    txnReaderOpens.incrementAndGet();
                }
                return super.openRO(path);
            }
        };

        assertMemoryLeak(testFf, () -> {
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            drainWalQueue();

            // Sanity: with the engine NOT closing the sweep opens the _txn reader, proving the test's
            // matcher actually catches the crash-site open (otherwise the closing-case assertion below
            // would pass vacuously).
            txnReaderOpens.set(0);
            TestUtils.drainPurgeJob(engine, testFf);
            Assert.assertTrue(
                    "control: a normal sweep must open the table _txn reader for the matcher to be valid",
                    txnReaderOpens.get() > 0
            );

            // Now flip the engine to the closing state and sweep again. The fixed sweep must bail before
            // opening the _txn reader (the torn-down mapping). The unfixed sweep opens it -> RED.
            txnReaderOpens.set(0);
            engine.setClosing(true);
            try {
                TestUtils.drainPurgeJob(engine, testFf);
            } finally {
                engine.setClosing(false);
            }
            Assert.assertEquals(
                    "WAL purge sweep must not open the sequencer tx-log reader once the engine is closing"
                            + " -- it would race the engine teardown into an evicted file descriptor",
                    0,
                    txnReaderOpens.get()
            );
        });
    }

    @Test
    public void testInterval() throws Exception {
        AtomicInteger counter = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long findFirst(LPSZ path) {
                // Count SWEEPS, not directory scans. A sweep scans the table directory and, under the
                // V2 sequencer, the _txn_parts directory as well -- so counting every findFirst would
                // count 2 per sweep and measure the format rather than the interval this test is about.
                if (!Utf8s.containsAscii(path, WalUtils.TXNLOG_PARTS_DIR)) {
                    counter.incrementAndGet();
                }
                return super.findFirst(path);
            }
        };

        assertMemoryLeak(ff, () -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            final long interval = engine.getConfiguration().getWalPurgeInterval() * 1000;  // ms to us.
            setCurrentMicros(interval + 1);  // Set to some point in time that's not 0.

            try (WalPurgeJob walPurgeJob = new WalPurgeJob(engine, ff, configuration.getMicrosecondClock())) {
                counter.set(0);

                walPurgeJob.delayByHalfInterval();
                walPurgeJob.run();
                Assert.assertEquals(0, counter.get());
                setCurrentMicros(currentMicros + interval / 2 + 1);
                walPurgeJob.run();
                Assert.assertEquals(1, counter.get());
                setCurrentMicros(currentMicros + interval / 2 + 1);
                walPurgeJob.run();
                walPurgeJob.run();
                walPurgeJob.run();
                Assert.assertEquals(1, counter.get());
                setCurrentMicros(currentMicros + interval);
                walPurgeJob.run();
                Assert.assertEquals(2, counter.get());
                setCurrentMicros(currentMicros + 10 * interval);
                walPurgeJob.run();
                Assert.assertEquals(3, counter.get());
            }
        });
    }

    @Test
    public void testLastSegmentUnlockedPrevLocked() {
        /*
          Test WAL purge logic when a writer is active (isLocked=false).

          isLocked=false means either:
          - A writer is present (lockPurge returned maxSegmentLocked != SEG_NONE_ID), OR
          - Some segments have pending tasks

          WAL 1: segments 1-7, writer active at segment 6, maxSegmentLocked = 5
          WAL 2: segments 0-4, writer active at segment 4, maxSegmentLocked = 3
          WAL 3: segments 0-3, writer active at segment 3, maxSegmentLocked = 2
          WAL 4: segments 0-6, writer active at segment 6, maxSegmentLocked = 5

          nextToApply: (1,1), (2,0), (3,0), (4,0)

          Nothing should be deleted since nextToApply matches the first segment of each WAL.
         */
        TestDeleter deleter = new TestDeleter();
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        // WAL 1: segments 1-7, writer active, maxSegmentLocked = 5
        int idx1 = logic.trackDiscoveredWal(1);
        logic.trackDiscoveredSegment(1, true);   // purgeable
        logic.trackDiscoveredSegment(2, true);   // purgeable
        logic.trackDiscoveredSegment(3, true);   // purgeable
        logic.trackDiscoveredSegment(4, true);   // purgeable
        logic.trackDiscoveredSegment(5, true);   // purgeable
        logic.trackDiscoveredSegment(6, false);  // writer active here
        logic.trackDiscoveredSegment(7, false);  // writer active here
        logic.endWalTracking(idx1, 5, false);    // isLocked=false: writer is active

        // WAL 2: segments 0-4, writer active, maxSegmentLocked = 3
        int idx2 = logic.trackDiscoveredWal(2);
        logic.trackDiscoveredSegment(0, true);   // purgeable
        logic.trackDiscoveredSegment(1, true);   // purgeable
        logic.trackDiscoveredSegment(2, true);   // purgeable
        logic.trackDiscoveredSegment(3, true);   // purgeable
        logic.trackDiscoveredSegment(4, false);  // writer active here
        logic.endWalTracking(idx2, 3, false);    // isLocked=false: writer is active

        // WAL 3: segments 0-3, writer active, maxSegmentLocked = 2
        int idx3 = logic.trackDiscoveredWal(3);
        logic.trackDiscoveredSegment(0, true);   // purgeable
        logic.trackDiscoveredSegment(1, true);   // purgeable
        logic.trackDiscoveredSegment(2, true);   // purgeable
        logic.trackDiscoveredSegment(3, false);  // writer active here
        logic.endWalTracking(idx3, 2, false);    // isLocked=false: writer is active

        // WAL 4: segments 0-6, writer active, maxSegmentLocked = 5
        int idx4 = logic.trackDiscoveredWal(4);
        logic.trackDiscoveredSegment(0, true);   // purgeable
        logic.trackDiscoveredSegment(1, true);   // purgeable
        logic.trackDiscoveredSegment(2, true);   // purgeable
        logic.trackDiscoveredSegment(3, true);   // purgeable
        logic.trackDiscoveredSegment(4, true);   // purgeable
        logic.trackDiscoveredSegment(5, true);   // purgeable
        logic.trackDiscoveredSegment(6, false);  // writer active here
        logic.endWalTracking(idx4, 5, false);    // isLocked=false: writer is active

        logic.trackNextToApplySegment(1, 1);
        logic.trackNextToApplySegment(2, 0);
        logic.trackNextToApplySegment(3, 0);
        logic.trackNextToApplySegment(4, 0);
        logic.run();

        int evIndex = 0;
        assertNoMoreEvents(deleter, evIndex);
    }

    @Test
    public void testLastSegmentUnlockedPrevLocked2() {
        /*
          Test WAL purge logic when a writer is active (isLocked=false).

          WAL 1: segments 1-3, writer active at segment 2, maxSegmentLocked = 1
          WAL 2: segment 0 only, writer active at segment 0, maxSegmentLocked = -1 (nothing purgeable)

          nextToApply: (1,1), (2,0)

          Nothing should be deleted since nextToApply matches the first segment of each WAL.
         */
        TestDeleter deleter = new TestDeleter();
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        // WAL 1: segments 1-3, writer active, maxSegmentLocked = 1
        int idx1 = logic.trackDiscoveredWal(1);
        logic.trackDiscoveredSegment(1, true);   // purgeable
        logic.trackDiscoveredSegment(2, false);  // writer active here
        logic.trackDiscoveredSegment(3, false);  // writer active here
        logic.endWalTracking(idx1, 1, false);   // isLocked=false: writer is active

        // WAL 2: segment 0, writer active at segment 0, maxSegmentLocked = -1
        int idx2 = logic.trackDiscoveredWal(2);
        logic.trackDiscoveredSegment(0, false);  // writer active here
        logic.endWalTracking(idx2, -1, false);   // isLocked=false: writer is active, nothing purgeable

        logic.trackNextToApplySegment(1, 1);
        logic.trackNextToApplySegment(2, 0);
        logic.run();

        int evIndex = 0;
        assertNoMoreEvents(deleter, evIndex);
    }

    @Test
    public void testLogicReleaseLocksContinuesWhenErrorLoggingFails() {
        TestDeleter deleter = new TestDeleter() {
            @Override
            public void unlock(int walId) {
                if (walId == 1) {
                    throw new RuntimeException("unlock failed") {
                        @Override
                        public String getMessage() {
                            throw new RuntimeException("message failed");
                        }
                    };
                }
                if (walId == 2) {
                    throw new RuntimeException("second unlock failed");
                }
                super.unlock(walId);
            }
        };
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        logic.endWalTracking(logic.trackDiscoveredWal(1), WalUtils.SEG_NONE_ID, true);
        logic.endWalTracking(logic.trackDiscoveredWal(2), WalUtils.SEG_NONE_ID, true);
        logic.endWalTracking(logic.trackDiscoveredWal(3), WalUtils.SEG_NONE_ID, true);

        logic.releaseLocks();

        Assert.assertEquals(1, deleter.unlocked.size());
        Assert.assertEquals(3, deleter.unlocked.getQuick(0));
    }

    @Test
    public void testLogicDoesNotRetryNativeUnlockWhenDiagnosticLoggingFails() throws Exception {
        final AtomicBoolean failDiagnostic = new AtomicBoolean();
        final AtomicInteger diagnosticAttempts = new AtomicInteger();
        final AtomicInteger nativeUnlocks = new AtomicInteger();
        final AtomicInteger unlockAttempts = new AtomicInteger();
        final RuntimeException diagnosticFailure = new RuntimeException("diagnostic failure");
        final TableToken tableToken = new TableToken("test", "test~1", null, 42, true, false, false) {
            @Override
            public void toSink(CharSink<?> sink) {
                if (failDiagnostic.get()) {
                    diagnosticAttempts.incrementAndGet();
                    throw diagnosticFailure;
                }
                super.toSink(sink);
            }
        };

        class CountingWalLocker extends QdbrWalLocker {
            private boolean isLocked;

            public void forceUnlock(TableToken token, int walId) {
                if (isLocked) {
                    super.unlockPurge(token, walId);
                    isLocked = false;
                }
            }

            @Override
            public int lockPurge(TableToken token, int walId) {
                final int maxSegmentLocked = super.lockPurge(token, walId);
                isLocked = true;
                return maxSegmentLocked;
            }

            @Override
            public void unlockPurge(TableToken token, int walId) {
                unlockAttempts.incrementAndGet();
                if (isLocked) {
                    super.unlockPurge(token, walId);
                    isLocked = false;
                    nativeUnlocks.incrementAndGet();
                }
            }
        }

        final WalLocker originalWalLocker = engine.getWalLocker();
        try (CountingWalLocker countingWalLocker = new CountingWalLocker()) {
            engine.setWalLocker(countingWalLocker);
            try (WalPurgeJob job = new WalPurgeJob(engine)) {
                final Field tableTokenField = WalPurgeJob.class.getDeclaredField("tableToken");
                tableTokenField.setAccessible(true);
                tableTokenField.set(job, tableToken);
                final Field logicField = WalPurgeJob.class.getDeclaredField("logic");
                logicField.setAccessible(true);
                final WalPurgeJob.Logic logic = (WalPurgeJob.Logic) logicField.get(job);

                Assert.assertEquals(WalUtils.SEG_NONE_ID, countingWalLocker.lockPurge(tableToken, 1));
                try {
                    logic.reset(tableToken);
                    logic.endWalTracking(logic.trackDiscoveredWal(1), 0, true);

                    failDiagnostic.set(true);
                    try {
                        logic.run();
                    } finally {
                        failDiagnostic.set(false);
                    }

                    Assert.assertEquals(1, diagnosticAttempts.get());
                    Assert.assertEquals(1, unlockAttempts.get());
                    Assert.assertEquals(1, nativeUnlocks.get());
                    Assert.assertFalse(countingWalLocker.isWalLocked(tableToken, 1));
                } finally {
                    countingWalLocker.forceUnlock(tableToken, 1);
                }
            } finally {
                engine.setWalLocker(originalWalLocker);
            }
        }
    }

    @Test
    public void testLogicReleaseLocksHandlesOversizedSegmentCount() throws ReflectiveOperationException {
        // A corrupt segment count must not push the unlock cursor past the end of the
        // tracking list. Without the candidate <= n clamp, i + 3 + nSegments overflows int
        // to a negative index and the next getQuick() reads out of bounds. The walk must
        // still unlock every valid WAL and terminate.
        TestDeleter deleter = new TestDeleter();
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        logic.endWalTracking(logic.trackDiscoveredWal(1), WalUtils.SEG_NONE_ID, true);
        // trackDiscoveredWal returns the max-segment-locked slot; the segment count sits one past it.
        final int corruptSegmentCountIdx = logic.trackDiscoveredWal(2) + 1;

        Field discoveredField = WalPurgeJob.Logic.class.getDeclaredField("discovered");
        discoveredField.setAccessible(true);
        ((LongList) discoveredField.get(logic)).setQuick(corruptSegmentCountIdx, Integer.MAX_VALUE);

        logic.releaseLocks();

        Assert.assertEquals(2, deleter.unlocked.size());
        Assert.assertEquals(1, deleter.unlocked.getQuick(0));
        Assert.assertEquals(2, deleter.unlocked.getQuick(1));
    }

    @Test
    public void testLogicReleaseLocksHandlesTruncatedWalEntry() throws ReflectiveOperationException {
        TestDeleter deleter = new TestDeleter();
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        logic.trackDiscoveredWal(1);
        Field discoveredField = WalPurgeJob.Logic.class.getDeclaredField("discovered");
        discoveredField.setAccessible(true);
        ((LongList) discoveredField.get(logic)).setPos(1);

        logic.releaseLocks();

        Assert.assertEquals(1, deleter.unlocked.size());
        Assert.assertEquals(1, deleter.unlocked.getQuick(0));
    }

    @Test
    public void testLogicReleaseLocksSwallowsUnlockFailure() {
        TestDeleter deleter = new TestDeleter() {
            @Override
            public void unlock(int walId) {
                if (walId == 2) {
                    throw new RuntimeException("unlock failed");
                }
                super.unlock(walId);
            }
        };
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        logic.endWalTracking(logic.trackDiscoveredWal(1), WalUtils.SEG_NONE_ID, true);
        logic.endWalTracking(logic.trackDiscoveredWal(2), WalUtils.SEG_NONE_ID, true);
        logic.trackSeqPart(7);
        logic.endWalTracking(logic.trackDiscoveredWal(3), WalUtils.SEG_NONE_ID, true);

        logic.releaseLocks();

        Assert.assertEquals(2, deleter.unlocked.size());
        Assert.assertEquals(1, deleter.unlocked.getQuick(0));
        Assert.assertEquals(3, deleter.unlocked.getQuick(1));
    }

    @Test
    public void testLogicReservesWalHeaderAtomically() throws NoSuchFieldException {
        final OutOfMemoryError capacityFailure = new OutOfMemoryError("capacity failure");
        final LongList discovered = new LongList(1) {
            @Override
            public void checkCapacity(int capacity) {
                if (capacity == 3) {
                    throw capacityFailure;
                }
                super.checkCapacity(capacity);
            }
        };
        final TestDeleter deleter = new TestDeleter();
        final WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        logic.reset(newTestTableToken());

        final Field discoveredField = WalPurgeJob.Logic.class.getDeclaredField("discovered");
        Unsafe.putObject(logic, Unsafe.objectFieldOffset(discoveredField), discovered);

        final OutOfMemoryError error = Assert.assertThrows(
                OutOfMemoryError.class,
                () -> logic.trackDiscoveredWal(1)
        );
        Assert.assertSame(capacityFailure, error);
        Assert.assertEquals(0, discovered.size());

        logic.releaseLocks();
        Assert.assertEquals(0, deleter.unlocked.size());
    }

    @Test
    public void testLogicReleasesLocksWhenDeleteThrows() {
        TestDeleter deleter = new TestDeleter() {
            @Override
            public void deleteWalDirectory(int walId) {
                if (walId == 2) {
                    throw new RuntimeException("delete failed");
                }
                super.deleteWalDirectory(walId);
            }
        };
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        logic.endWalTracking(logic.trackDiscoveredWal(1), WalUtils.SEG_NONE_ID, true);
        logic.endWalTracking(logic.trackDiscoveredWal(2), WalUtils.SEG_NONE_ID, true);
        logic.trackSeqPart(7);
        logic.endWalTracking(logic.trackDiscoveredWal(3), WalUtils.SEG_NONE_ID, true);

        try {
            logic.run();
            Assert.fail("expected delete failure to propagate");
        } catch (RuntimeException e) {
            Assert.assertEquals("delete failed", e.getMessage());
        }

        Assert.assertEquals(1, deleter.events.size());
        Assert.assertEquals(new DeletionEvent(1), deleter.events.get(0));
        Assert.assertEquals(3, deleter.unlocked.size());
        Assert.assertEquals(1, deleter.unlocked.getQuick(0));
        Assert.assertEquals(2, deleter.unlocked.getQuick(1));
        Assert.assertEquals(3, deleter.unlocked.getQuick(2));
    }

    @Test
    public void testLogicReleasesRemainingLocksWhenUnlockThrows() {
        final AtomicBoolean isFirstUnlockAttempt = new AtomicBoolean(true);
        TestDeleter deleter = new TestDeleter() {
            @Override
            public void unlock(int walId) {
                if (walId == 1 && isFirstUnlockAttempt.compareAndSet(true, false)) {
                    throw new RuntimeException("unlock failed");
                }
                super.unlock(walId);
            }
        };
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        TableToken tableToken = newTestTableToken();
        logic.reset(tableToken);

        logic.endWalTracking(logic.trackDiscoveredWal(1), WalUtils.SEG_NONE_ID, true);
        logic.endWalTracking(logic.trackDiscoveredWal(2), WalUtils.SEG_NONE_ID, true);

        try {
            logic.run();
            Assert.fail("expected unlock failure to propagate");
        } catch (RuntimeException e) {
            Assert.assertEquals("unlock failed", e.getMessage());
        }

        Assert.assertEquals(1, deleter.events.size());
        Assert.assertEquals(new DeletionEvent(1), deleter.events.get(0));
        Assert.assertEquals(2, deleter.unlocked.size());
        Assert.assertEquals(1, deleter.unlocked.getQuick(0));
        Assert.assertEquals(2, deleter.unlocked.getQuick(1));
    }

    @Test
    public void testLogicReleasesLocksWhenSleepFails() {
        final Error sleepFailure = new Error("sleep failed");
        final TestDeleter deleter = new TestDeleter();
        final WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 1) {
            @Override
            protected void sleepBeforeDelete() {
                throw sleepFailure;
            }
        };
        logic.reset(newTestTableToken());
        logic.endWalTracking(logic.trackDiscoveredWal(1), WalUtils.SEG_NONE_ID, true);
        logic.endWalTracking(logic.trackDiscoveredWal(2), WalUtils.SEG_NONE_ID, true);

        final Error error = Assert.assertThrows(Error.class, logic::run);

        Assert.assertSame(sleepFailure, error);
        Assert.assertEquals(0, deleter.events.size());
        Assert.assertEquals(2, deleter.unlocked.size());
        Assert.assertEquals(1, deleter.unlocked.getQuick(0));
        Assert.assertEquals(2, deleter.unlocked.getQuick(1));
    }

    @Test
    public void testLogicWaitsBeforeDelete() {
        final int waitMs = 500;
        TestDeleter deleter = new TestDeleter();
        WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, waitMs);
        TableToken tableToken = newTestTableToken();

        logic.reset(tableToken);
        int idx = logic.trackDiscoveredWal(1);
        logic.endWalTracking(idx, WalUtils.SEG_NONE_ID, true);
        long time = System.nanoTime();
        logic.run();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - time);
        Assert.assertTrue("run waited only " + elapsedMs + "ms", elapsedMs >= waitMs);
        Assert.assertEquals(1, deleter.events.size());
        Assert.assertEquals(new DeletionEvent(1), deleter.events.get(0));
    }

    @Test
    public void testNoWalDeletionWhenEngineClosesMidSweep() throws Exception {
        // Regression test for a data-loss hole in the engine-close tolerance: a replica downloads a WAL
        // segment ahead of WAL apply, then a primary->replica demote starts closing the engine while a
        // WalPurgeJob worker is mid-sweep. fetchSequencerPairs() must bail without touching the torn-down
        // sequencer mappings, so it returns before populating the next-to-apply set. If broadSweep() then
        // still runs the deletion pass, every discovered segment looks "already applied" (next-to-apply is
        // empty) and the whole WAL directory is deleted -- including the downloaded-but-unapplied segment.
        // That suspends the table once apply reaches the missing seqTxn (the ReplicationFuzzTest symptom).
        //
        // The fix makes broadSweep() skip the deletion pass (release the locks and stop) once it observes
        // engine.isClosing() after the sweep, since a sweep that never tracked next-to-apply must never
        // delete. This test reproduces the race deterministically: it flips the engine to closing DURING
        // the sweep's discovery phase (after broadSweep's own entry guard has already let the sweep in),
        // then asserts the unapplied WAL and both its segments survive and the data still applies. Before
        // the fix the closing sweep deletes wal1; after the fix it leaves it untouched.
        final String tableName = testName.getMethodName();
        final String tableDirName = tableName + "~1";
        final AtomicBoolean armed = new AtomicBoolean(false);
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long findFirst(LPSZ path) {
                // Discovery scans the table's WAL directories. This runs after broadSweep's entry guard
                // (which saw isClosing()==false) but before fetchSequencerPairs(), so flipping the flag
                // here opens exactly the mid-sweep race window the fix must tolerate.
                if (armed.get() && Utf8s.containsAscii(path, tableDirName)) {
                    engine.setClosing(true);
                }
                return super.findFirst(path);
            }
        };

        assertMemoryLeak(testFf, () -> {
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");
            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            execute("alter table " + tableName + " add column s1 string");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z', 'x')");

            // Release the writer so both segments are unlocked, but leave the txns UNAPPLIED. The sequencer
            // still tracks segment 0 as next-to-apply, so a normal sweep must protect the WAL.
            engine.releaseInactive();
            assertWalNotLocked(tableName, 1);
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // Control: a normal (not-closing) sweep leaves the unapplied WAL alone. This proves the witness
            // is not vacuous -- the WAL is genuinely on disk and protected by next-to-apply tracking.
            TestUtils.drainPurgeJob(engine, testFf);
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // Arm the mid-sweep flip and sweep again. The fixed sweep observes isClosing() after discovery
            // and bails without deleting; the unfixed sweep deletes wal1 with the unapplied segment.
            armed.set(true);
            try {
                TestUtils.drainPurgeJob(engine, testFf);
            } finally {
                armed.set(false);
                engine.setClosing(false);
            }
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // The unapplied txns must still apply after the engine reopens -- no data was lost.
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts\ts1
                            1\t2022-02-24T00:00:00.000000Z\t
                            2\t2022-02-24T00:00:01.000000Z\tx
                            """);
        });
    }

    @Test
    public void testOneSegment() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            drainWalQueue();

            assertWalExistence(true, tableName, 1);

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            2\t2022-02-24T00:00:01.000000Z
                            3\t2022-02-24T00:00:02.000000Z
                            4\t2022-02-24T00:00:03.000000Z
                            5\t2022-02-24T00:00:04.000000Z
                            """);

            drainPurgeJob();

            assertSegmentExistence(true, tableName, 1, 0);
            assertWalExistence(true, tableName, 1);

            engine.releaseInactive();

            drainPurgeJob();

            assertSegmentExistence(false, tableName, 1, 0);
            assertWalExistence(false, tableName, 1);
        });
    }

    @Test
    public void testPendingSegmentTasks() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        assertMemoryLeak(() -> {
            // Creating a table creates a new WAL with a first segment.
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");
            assertWalExistence(true, tableName, 1);
            assertWalLocked(tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentLocked(tableName, 1, 0);
            assertSegmentExistence(false, tableName, 1, 1);

            // Create a second segment.
            execute("alter table " + tableName + " add column sss string");
            execute("insert into " + tableName + " values (6, '2022-02-24T00:00:05.000000Z', 'x')");
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            final File segment1DirPath = assertSegmentExistence(true, tableName, 1, 1);
            assertSegmentExistence(false, tableName, 1, 2);
            assertSegmentLocked(tableName, 1, 1);

            // We write a marker file to prevent the second segment "wal1/1" from being reaped.
            final File pendingDirPath = new File(segment1DirPath, WalUtils.WAL_PENDING_FS_MARKER);
            Assert.assertTrue(pendingDirPath.mkdirs());
            final File pendingFilePath = new File(pendingDirPath, "test.pending");
            Assert.assertTrue(pendingFilePath.createNewFile());

            // Create a third segment.
            execute("alter table " + tableName + " add column ttt string");
            execute("insert into " + tableName + " values (7, '2022-02-24T00:00:06.000000Z', 'x', 'y')");
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);
            assertSegmentExistence(true, tableName, 1, 2);
            assertSegmentExistence(false, tableName, 1, 3);

            drainWalQueue();
            engine.releaseInactive();

            assertWalExistence(true, tableName, 1);
            assertWalNotLocked(tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);
            assertSegmentExistence(true, tableName, 1, 2);

            drainPurgeJob();

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(false, tableName, 1, 0); // Only the first segment is reaped.
            assertSegmentExistence(true, tableName, 1, 1);
            assertSegmentExistence(false, tableName, 1, 2);

            // We remove the marker file to allow the second segment "wal1/1" to be reaped.
            // Since all changes are applied and the wal is unlocked, the whole WAL is reaped.
            Assert.assertTrue(pendingFilePath.delete());

            drainPurgeJob();

            assertWalExistence(false, tableName, 1);
        });
    }

    @Test
    public void testPendingSegmentTasksOnDeletedTable() throws Exception {
        assertMemoryLeak(() -> {
            // Creating a table creates a new WAL with a first segment.
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");
            TableToken tableToken = engine.verifyTableName(tableName);
            assertWalExistence(true, tableName, 1);
            assertWalLocked(tableName, 1);
            final File segment0DirPath = assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentLocked(tableName, 1, 0);
            assertSegmentExistence(false, tableName, 1, 1);

            // We write a marker file to prevent the segment "wal1/0" from being reaped.
            final File pendingDirPath = new File(segment0DirPath, WalUtils.WAL_PENDING_FS_MARKER);
            Assert.assertTrue(pendingDirPath.mkdirs());
            final File pendingFilePath = new File(pendingDirPath, "test.pending");
            Assert.assertTrue(pendingFilePath.createNewFile());

            // Drop the table and apply all outstanding operations.
            execute("drop table " + tableName);
            drainWalQueue();
            engine.releaseInactive();
            drainPurgeJob();

            // The table, wal and the segment are intact, but unlocked.
            assertTableExistence(true, tableToken);
            assertWalExistence(true, tableToken, 1);
            assertWalNotLocked(tableToken, 1);
            assertSegmentExistence(true, tableToken, 1, 0);

            // We remove the marker file to allow the segment directory, wal and the whole table dir to be reaped.
            Assert.assertTrue(pendingFilePath.delete());

            drainPurgeJob();
            assertWalExistence(false, tableToken, 1);
            assertTableExistence(false, tableToken);
        });
    }

    @Test
    public void testPurgedSequencerPartsAreReported() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        final LongList purgedParts = new LongList();
        final ObjList<String> purgedPartSeqDirs = new ObjList<>();
        final AtomicBoolean isPartOnePinned = new AtomicBoolean(true);
        engine.setWalDirectoryPolicy(
                new DefaultWalDirectoryPolicy() {
                    @Override
                    public boolean isSeqPartInUse(Path seqDirPath, long partId) {
                        return partId == 1 && isPartOnePinned.get();
                    }

                    @Override
                    public void onSequencerPartPurged(Path seqDirPath, long partId) {
                        purgedParts.add(partId);
                        purgedPartSeqDirs.add(Utf8s.toString(seqDirPath));
                    }
                }
        );
        final AtomicBoolean isPartRemovalFailing = new AtomicBoolean(true);
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (isPartRemovalFailing.get() && Utf8s.containsAscii(name, WalUtils.TXNLOG_PARTS_DIR)) {
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
            final String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Parts 0 and 1 hold 10 transactions each, part 2 is the current one.
            for (int i = 0; i < 25; i++) {
                execute("INSERT INTO " + tableName + " VALUES (" + i + ", '2022-02-24')");
            }
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName(tableName);

            // A part the purge failed to delete is still there, so it is not reported.
            TestUtils.drainPurgeJob(engine, testFf);
            assertSeqPartExistence(true, tableToken, 0);
            Assert.assertEquals("[]", purgedParts.toString());

            isPartRemovalFailing.set(false);
            TestUtils.drainPurgeJob(engine, testFf);
            assertSeqPartExistence(false, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            Assert.assertEquals("[0]", purgedParts.toString());
            try (Path seqDir = new Path()) {
                seqDir.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat(SEQ_DIR);
                Assert.assertEquals(Utf8s.toString(seqDir), purgedPartSeqDirs.getQuick(0));
            }

            isPartOnePinned.set(false);
            TestUtils.drainPurgeJob(engine, testFf);
            assertSeqPartExistence(false, tableToken, 1);
            assertSeqPartExistence(true, tableToken, 2);
            Assert.assertEquals("[0,1]", purgedParts.toString());
        });
    }

    @Test
    public void testDroppedTableWithChunkedSequencerPartsPurged() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        final LongList purgedParts = new LongList();
        final AtomicBoolean isPartOnePinned = new AtomicBoolean(true);
        engine.setWalDirectoryPolicy(
                new DefaultWalDirectoryPolicy() {
                    @Override
                    public boolean isSeqPartInUse(Path seqDirPath, long partId) {
                        return partId == 1 && isPartOnePinned.get();
                    }

                    @Override
                    public void onSequencerPartPurged(Path seqDirPath, long partId) {
                        purgedParts.add(partId);
                    }
                }
        );
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            final String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 0; i < 5; i++) {
                execute("INSERT INTO " + tableName + " VALUES (" + i + ", '2022-02-24')");
            }
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName(tableName);
            assertSeqPartExistence(true, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            assertSeqPartExistence(true, tableToken, 2);

            try (TableReader ignored = getReader(tableToken)) {
                execute("DROP TABLE " + tableName);
                drainWalQueue();
                // Table files still exist while a reader is open; sequencer parts must stay intact.
                drainPurgeJob();
                assertSeqPartExistence(true, tableToken, 0);
                assertSeqPartExistence(true, tableToken, 1);
                assertSeqPartExistence(true, tableToken, 2);
                assertTableExistence(true, tableToken);
                Assert.assertEquals("[]", purgedParts.toString());
            }

            // Once the reader closes and ApplyWal2TableJob removes table files, BackupSeqPartLock
            // must still protect sequencer parts and the dropped directory.
            drainWalQueue();
            engine.getBackupSeqPartLock().onLocked();
            engine.getBackupSeqPartLock().lock(tableToken, 1);
            try {
                drainPurgeJob();
                assertSeqPartExistence(true, tableToken, 0);
                assertSeqPartExistence(true, tableToken, 1);
                assertSeqPartExistence(true, tableToken, 2);
                assertTableExistence(true, tableToken);
                Assert.assertTrue(engine.isTableDropped(tableToken));
                Assert.assertEquals("[]", purgedParts.toString());
            } finally {
                engine.getBackupSeqPartLock().clear();
            }

            // Unpinned parts are deleted while the pinned part retains the dropped table.
            drainPurgeJob();
            assertSeqPartExistence(false, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            assertSeqPartExistence(false, tableToken, 2);
            assertTableExistence(true, tableToken);
            Assert.assertTrue(engine.isTableDropped(tableToken));
            purgedParts.sort();
            Assert.assertEquals("[0,2]", purgedParts.toString());

            // Releasing the last pin purges the remaining sequencer part, directory, and token.
            isPartOnePinned.set(false);
            drainPurgeJob();
            assertTableExistence(false, tableToken);
            Assert.assertFalse(engine.isTableDropped(tableToken));
            purgedParts.sort();
            Assert.assertEquals("[0,1,2]", purgedParts.toString());
        });
    }

    @Test
    public void testDroppedTableWithChunkedSequencerPartsHonorsSequencerInUseAndRemoveFailure() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        final LongList purgedParts = new LongList();
        final AtomicBoolean isSequencerInUse = new AtomicBoolean(true);
        // Overrides only isInUse(Path), leaving default isSeqPartInUse == false.
        engine.setWalDirectoryPolicy(
                new DefaultWalDirectoryPolicy() {
                    @Override
                    public boolean isInUse(Path path) {
                        return isSequencerInUse.get() && Utf8s.endsWithAscii(path, SEQ_DIR);
                    }

                    @Override
                    public void onSequencerPartPurged(Path seqDirPath, long partId) {
                        purgedParts.add(partId);
                    }
                }
        );
        final AtomicBoolean failPartRemove = new AtomicBoolean(true);
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (failPartRemove.get() && Utf8s.containsAscii(name, WalUtils.TXNLOG_PARTS_DIR)) {
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            final String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 0; i < 3; i++) {
                execute("INSERT INTO " + tableName + " VALUES (" + i + ", '2022-02-24')");
            }
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName(tableName);
            execute("DROP TABLE " + tableName);
            drainWalQueue();

            assertSeqPartExistence(true, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);

            // While isInUse(txn_seq) is true, sequencer parts must not be purged even though
            // default isSeqPartInUse returns false.
            TestUtils.drainPurgeJob(engine, testFf);
            assertSeqPartExistence(true, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            assertTableExistence(true, tableToken);
            Assert.assertTrue(engine.isTableDropped(tableToken));
            Assert.assertEquals("[]", purgedParts.toString());

            // Once isInUse(txn_seq) clears, a failing removeQuiet on _txn_parts must defer
            // directory/token removal instead of rmdir'ing past onSequencerPartPurged.
            isSequencerInUse.set(false);
            TestUtils.drainPurgeJob(engine, testFf);
            assertSeqPartExistence(true, tableToken, 0);
            assertSeqPartExistence(true, tableToken, 1);
            assertTableExistence(true, tableToken);
            Assert.assertTrue(engine.isTableDropped(tableToken));
            Assert.assertEquals("[]", purgedParts.toString());

            // Once removeQuiet succeeds, parts are reported and the dropped table is fully purged.
            failPartRemove.set(false);
            TestUtils.drainPurgeJob(engine, testFf);
            assertTableExistence(false, tableToken);
            Assert.assertFalse(engine.isTableDropped(tableToken));
            purgedParts.sort();
            Assert.assertEquals("[0,1]", purgedParts.toString());
        });
    }

    @Test
    public void testLogicHasUnpurgedSeqParts() {
        final AtomicBoolean partOneInUse = new AtomicBoolean(true);
        final LongList deletedParts = new LongList();
        final WalPurgeJob.Deleter deleter = new TestDeleter() {
            @Override
            public void deleteSequencerPart(long seqPart) {
                deletedParts.add(seqPart);
            }

            @Override
            public boolean isSeqPartInUse(long seqPart) {
                return seqPart == 1 && partOneInUse.get();
            }
        };
        final WalPurgeJob.Logic logic = new WalPurgeJob.Logic(deleter, 0);
        final TableToken token = newTestTableToken();

        // Part >= currentSeqPart leaves hasUnpurgedSeqParts true.
        logic.reset(token);
        logic.trackSeqPart(0);
        logic.trackCurrentSeqPart(0);
        logic.run();
        Assert.assertTrue(logic.hasUnpurgedSeqParts());
        Assert.assertEquals("[]", deletedParts.toString());

        // Part == backupLockedPart leaves hasUnpurgedSeqParts true.
        logic.reset(token);
        logic.trackSeqPart(0);
        logic.trackCurrentSeqPart(Long.MAX_VALUE);
        logic.trackBackupLockedPart(0);
        logic.run();
        Assert.assertTrue(logic.hasUnpurgedSeqParts());
        Assert.assertEquals("[]", deletedParts.toString());

        // Pinned part via isSeqPartInUse leaves hasUnpurgedSeqParts true while unpinned part deletes.
        logic.reset(token);
        logic.trackSeqPart(0);
        logic.trackSeqPart(1);
        logic.trackCurrentSeqPart(Long.MAX_VALUE);
        logic.run();
        Assert.assertTrue(logic.hasUnpurgedSeqParts());
        Assert.assertEquals("[0]", deletedParts.toString());

        // When all parts are eligible and unpinned, hasUnpurgedSeqParts is false.
        deletedParts.clear();
        partOneInUse.set(false);
        logic.reset(token);
        logic.trackSeqPart(1);
        logic.trackCurrentSeqPart(Long.MAX_VALUE);
        logic.run();
        Assert.assertFalse(logic.hasUnpurgedSeqParts());
        Assert.assertEquals("[1]", deletedParts.toString());
    }

    @Test
    public void testRemoveWalLockFailure() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        AtomicBoolean allowRemove = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                if (!allowRemove.get()) {
                    return 5;  // Access denied.
                } else {
                    return super.errno();
                }
            }

            @Override
            public boolean rmdir(Path name, boolean lazy) {
                if (!allowRemove.get()) {
                    return false;
                } else {
                    return super.rmdir(name, lazy);
                }
            }
        };

        assertMemoryLeak(ff, () -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");

            drainWalQueue();

            allowRemove.set(true);
            engine.releaseInactive();

            allowRemove.set(false);
            TestUtils.drainPurgeJob(engine, ff);
            assertWalExistence(true, tableName, 1);

            allowRemove.set(true);
            TestUtils.drainPurgeJob(engine, ff);
            assertWalExistence(false, tableName, 1);
        });
    }

    @Test
    public void testRmWalDirFailure() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        String tableName = testName.getMethodName();
        execute("create table " + tableName + "("
                + "x long,"
                + "ts timestamp"
                + ") timestamp(ts) partition by DAY WAL");

        execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");

        drainWalQueue();

        engine.releaseInactive();

        AtomicBoolean canDelete = new AtomicBoolean(false);
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean rmdir(Path path, boolean lazy) {
                if (Utf8s.endsWithAscii(path, Files.SEPARATOR + WalUtils.WAL_NAME_BASE + "1") && !canDelete.get()) {
                    return false;
                } else {
                    return super.rmdir(path, lazy);
                }
            }
        };

        TestUtils.drainPurgeJob(engine, ff);

        assertWalExistence(true, tableName, 1);

        canDelete.set(true);
        TestUtils.drainPurgeJob(engine, ff);

        assertWalExistence(false, tableName, 1);
    }

    @Test
    public void testRollback() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        String tableName = testName.getMethodName();
        execute("create table " + tableName + "("
                + "x long,"
                + "ts timestamp"
                + ") timestamp(ts) partition by DAY WAL");

        execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");

        try (WalWriter walWriter1 = getWalWriter(tableName)) {
            // Alter is committed.
            addColumn(walWriter1, "i1");

            // Row insert is rolled back.
            TableWriter.Row row = walWriter1.newRow(MicrosTimestampDriver.floor("2022-02-25"));
            row.putLong(0, 2);
            row.putLong(2, 2);
            row.append();
            walWriter1.rollback();
        }

        assertWalExistence(true, tableName, 1);
        assertSegmentExistence(true, tableName, 1, 0);
        assertWalExistence(false, tableName, 2);

        drainWalQueue();
        engine.releaseInactive();
        drainPurgeJob();
        assertQuery(tableName)
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns("""
                        x\tts\ti1
                        1\t2022-02-24T00:00:00.000000Z\tnull
                        """);
        assertWalExistence(false, tableName, 1);
    }

    @Test
    public void testSegmentDirnamePattern() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior
        // We create a directory called "stuff" inside the wal1 and ensure it's not deleted.
        // This tests that non-numeric directories aren't matched.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");
            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");

            drainWalQueue();
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertWalLocked(tableName, 1);
            assertSegmentLocked(tableName, 1, 0);  // Segment 0 is locked.

            execute("alter table " + tableName + " add column s1 string");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z', 'x')");
            assertWalLocked(tableName, 1);
            assertSegmentExistence(true, tableName, 1, 1);
            // Current segment (1) is locked
            assertSegmentLocked(tableName, 1, 1);

            CharSequence root = engine.getConfiguration().getDbRoot();
            try (Path path = new Path()) {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                path.of(root).concat(engine.verifyTableName(tableName)).concat("wal1").concat("stuff");
                ff.mkdir(path.$(), configuration.getMkDirMode());
                Assert.assertTrue(path.toString(), ff.exists(path.$()));

                drainPurgeJob();
                // Segment 0 was purged/deleted
                assertSegmentExistence(false, tableName, 1, 0);

                // "stuff" is untouched.
                Assert.assertTrue(path.toString(), ff.exists(path.$()));

                // After draining, releasing and purging, it's all deleted.
                drainWalQueue();
                engine.releaseInactive();
                drainPurgeJob();

                Assert.assertFalse(path.toString(), ff.exists(path.$()));
                assertWalExistence(false, tableName, 1);
            }
        });
    }

    @Test
    public void testSegmentLockedWhenSweeping() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior

        AtomicReference<WalWriter> walWriter1Ref = new AtomicReference<>();
        FilesFacade testFF = new TestFilesFacadeImpl() {

            @Override
            public boolean close(long fd) {
                if (fd > -1 && fd == this.fd) {
                    // Create another 2 segments after Sequencer transaction scan
                    if (walWriter1Ref.get() != null) {
                        walWriter1Ref.get().commit();
                        addColumnAndRow(walWriter1Ref.get(), "i1");
                    }
                    this.fd = -1;
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, TXN_FILE_NAME)) {
                    return this.fd = super.openRO(name);
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(testFF, () -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            drainWalQueue();

            try (WalWriter walWriter1 = getWalWriter(tableName)) {
                TableWriter.Row row = walWriter1.newRow(MicrosTimestampDriver.floor("2022-02-24"));
                row.putLong(0, 11);
                row.append();

                walWriter1Ref.set(walWriter1);
                // This will create new segments 1 and 2 in wal1 after Sequencer transaction scan in overridden FilesFacade
                drainPurgeJob();
                walWriter1Ref.set(null);

                assertSegmentExistence(true, tableName, walWriter1.getWalId(), 0);
                assertSegmentExistence(true, tableName, walWriter1.getWalId(), 1);

                drainWalQueue();

                assertQuery(tableName)
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                x\tts\ti1
                                1\t2022-02-24T00:00:00.000000Z\tnull
                                11\t2022-02-24T00:00:00.000000Z\tnull
                                2\t2022-02-25T00:00:00.000000Z\t2
                                """);


                // All applied, all segments can be deleted.
                walWriter1.close();
                drainPurgeJob();

                assertSegmentExistence(false, tableName, walWriter1.getWalId(), 0);
                assertSegmentExistence(true, tableName, walWriter1.getWalId(), 1);

                releaseInactive(engine);
                drainPurgeJob();
                assertWalExistence(false, tableName, walWriter1.getWalId());
            }
        });
    }

    @Test
    public void testSegmentScanFailureReleasesLocks() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        final String tableName = testName.getMethodName();
        final String tableDirName = tableName + "~1";
        final AtomicBoolean isArmed = new AtomicBoolean(false);
        final RuntimeException segmentScanFailure = new RuntimeException("segment scan failure");
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            private final DirectUtf8StringZ segmentName = new DirectUtf8StringZ();
            private boolean hasScannedSegment;
            private long segmentScanPtr = -1;

            @Override
            public long findFirst(LPSZ path) {
                long ptr = super.findFirst(path);
                if (isArmed.get() && Utf8s.containsAscii(path, tableDirName) && Utf8s.endsWithAscii(path, "wal1")) {
                    hasScannedSegment = false;
                    segmentScanPtr = ptr;
                }
                return ptr;
            }

            @Override
            public int findNext(long findPtr) {
                if (findPtr == segmentScanPtr && hasScannedSegment) {
                    segmentScanPtr = -1;
                    throw segmentScanFailure;
                }
                return super.findNext(findPtr);
            }

            @Override
            public int findType(long findPtr) {
                final int type = super.findType(findPtr);
                if (findPtr == segmentScanPtr && type == Files.DT_DIR) {
                    try {
                        Numbers.parseInt(segmentName.of(super.findName(findPtr)));
                        hasScannedSegment = true;
                    } catch (NumericException ignored) {
                    }
                }
                return type;
            }
        };

        assertMemoryLeak(testFf, () -> {
            execute("""
                    CREATE TABLE %s (
                        x LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """.formatted(tableName));
            execute("""
                    INSERT INTO %s VALUES (1, '2022-02-24T00:00:00.000000Z')
                    """.formatted(tableName));
            // ALTER starts a new WAL segment, so the INSERT statements intentionally straddle it.
            execute("""
                    ALTER TABLE %s ADD COLUMN s1 STRING
                    """.formatted(tableName));
            execute("""
                    INSERT INTO %s VALUES (2, '2022-02-24T00:00:01.000000Z', 'x')
                    """.formatted(tableName));

            // Release the writer so the purge job acquires an exclusive lock. The
            // injected failure happens after the scan records one segment.
            engine.releaseInactive();
            assertWalNotLocked(tableName, 1);
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // Cleanup must release the acquired lock without masking the scan failure,
            // and the partial entry must not retain the delete-everything encoding.
            isArmed.set(true);
            try (WalPurgeJob job = new WalPurgeJob(
                    engine,
                    testFf,
                    engine.getConfiguration().getMicrosecondClock()
            )) {
                try {
                    RuntimeException e = Assert.assertThrows(RuntimeException.class, () -> job.drain(0));
                    Assert.assertSame(segmentScanFailure, e);
                } finally {
                    isArmed.set(false);
                }

                Field logicField = WalPurgeJob.class.getDeclaredField("logic");
                logicField.setAccessible(true);
                WalPurgeJob.Logic logic = (WalPurgeJob.Logic) logicField.get(job);
                Field discoveredField = WalPurgeJob.Logic.class.getDeclaredField("discovered");
                discoveredField.setAccessible(true);
                LongList discovered = (LongList) discoveredField.get(logic);
                Assert.assertEquals(-WalUtils.SEG_NONE_ID - 1L, discovered.getQuick(1));
                Assert.assertEquals(1, discovered.getQuick(2));
                Assert.assertTrue(discovered.getQuick(3) > -1);
            }
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // The failed sweep must not have leaked purge locks or corrupted tracking:
            // once applied and released, a clean sweep purges the WAL.
            drainWalQueue();
            engine.releaseInactive();
            TestUtils.drainPurgeJob(engine, testFf);
            assertWalExistence(false, tableName, 1);
        });
    }

    @Test
    public void testSegmentsCreatedWhenSweeping() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // deterministic: adaptive adds a non-deterministic epoch (wall-clock lastEpochTs) / epoch-gated purge; this test asserts mode-independent behavior

        AtomicReference<WalWriter> walWriter1Ref = new AtomicReference<>();
        FilesFacade testFF = new TestFilesFacadeImpl() {

            @Override
            public boolean close(long fd) {
                if (fd > -1 && fd == this.fd) {
                    // Create another 2 segments after Sequencer transaction scan
                    if (walWriter1Ref.get() != null) {
                        addColumnAndRow(walWriter1Ref.get(), "i1");
                        addColumnAndRow(walWriter1Ref.get(), "i2");
                    }
                    this.fd = -1;
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, TXN_FILE_NAME)) {
                    return this.fd = super.openRO(name);
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(testFF, () -> {
            final String tableName = testName.getMethodName();
            execute(
                    "create table " + tableName + "("
                            + "x long,"
                            + "ts timestamp"
                            + ") timestamp(ts) partition by DAY WAL"
            );

            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            drainWalQueue();

            try (WalWriter walWriter1 = getWalWriter(tableName)) {
                walWriter1Ref.set(walWriter1);
                // This will create new segments 1 and 2 in wal1 after Sequencer transaction scan in overridden FilesFacade
                drainPurgeJob();
                walWriter1Ref.set(null);

                assertSegmentExistence(true, tableName, walWriter1.getWalId(), 1);
                assertSegmentExistence(true, tableName, walWriter1.getWalId(), 2);

                drainWalQueue();

                assertQuery(tableName)
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                x\tts\ti1\ti2
                                1\t2022-02-24T00:00:00.000000Z\tnull\tnull
                                2\t2022-02-25T00:00:00.000000Z\t2\tnull
                                2\t2022-02-25T00:00:00.000000Z\t2\tnull
                                """);


                // All applied, all segments can be deleted.
                walWriter1.close();
                drainPurgeJob();

                assertSegmentExistence(false, tableName, walWriter1.getWalId(), 1);
                assertSegmentExistence(true, tableName, walWriter1.getWalId(), 2);

                releaseInactive(engine);
                drainPurgeJob();
                assertWalExistence(false, tableName, walWriter1.getWalId());
            }
        });
    }

    @Test
    public void testSequencerProbeFailureClosesTableListing() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: the probe fails before any purge decision
        final String tableName = testName.getMethodName();
        final String tableDirName = tableName + "~1";
        final AtomicBoolean isArmed = new AtomicBoolean(false);
        final AtomicInteger openTableListings = new AtomicInteger();
        final RuntimeException probeFailure = new RuntimeException("sequencer probe failure");
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            private long tableListingPtr = -1;

            @Override
            public long findClose(long findPtr) {
                if (findPtr == tableListingPtr) {
                    tableListingPtr = -1;
                    openTableListings.decrementAndGet();
                }
                return super.findClose(findPtr);
            }

            @Override
            public long findFirst(LPSZ path) {
                final long ptr = super.findFirst(path);
                if (isArmed.get() && ptr > 0 && Utf8s.endsWithAscii(path, tableDirName)) {
                    tableListingPtr = ptr;
                    openTableListings.incrementAndGet();
                }
                return ptr;
            }
        };
        engine.setWalDirectoryPolicy(
                new DefaultWalDirectoryPolicy() {
                    @Override
                    public boolean isInUse(Path path) {
                        if (isArmed.get() && Utf8s.endsWithAscii(path, SEQ_DIR)) {
                            throw probeFailure;
                        }
                        return false;
                    }
                }
        );

        assertMemoryLeak(testFf, () -> {
            execute("CREATE TABLE " + tableName + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO " + tableName + " VALUES (1, '2022-02-24T00:00:00.000000Z')");
            engine.releaseInactive();
            assertWalExistence(true, tableName, 1);

            // The sequencer probe fails while the purge walks the table directory: the listing must still close.
            isArmed.set(true);
            try (WalPurgeJob job = new WalPurgeJob(
                    engine,
                    testFf,
                    engine.getConfiguration().getMicrosecondClock()
            )) {
                try {
                    RuntimeException e = Assert.assertThrows(RuntimeException.class, () -> job.drain(0));
                    Assert.assertSame(probeFailure, e);
                } finally {
                    isArmed.set(false);
                }
            }
            Assert.assertEquals("table directory listings left open", 0, openTableListings.get());
        });
    }

    @Test
    public void testTrackingFailureReleasesLock() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("""
                    CREATE TABLE %s (
                        x LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """.formatted(tableName));
            execute("INSERT INTO " + tableName + " VALUES (1, '2022-02-24T00:00:00.000000Z')");

            engine.releaseInactive();
            assertWalExistence(true, tableName, 1);
            assertWalNotLocked(tableName, 1);

            final OutOfMemoryError trackingFailure = new OutOfMemoryError("tracking failure");
            try (WalPurgeJob job = new WalPurgeJob(engine)) {
                final WalPurgeJob.Logic failingLogic = new WalPurgeJob.Logic(new TestDeleter(), 0) {
                    @Override
                    public int trackDiscoveredWal(int walId) {
                        throw trackingFailure;
                    }
                };
                final Field logicField = WalPurgeJob.class.getDeclaredField("logic");
                Unsafe.putObject(job, Unsafe.objectFieldOffset(logicField), failingLogic);

                final OutOfMemoryError error = Assert.assertThrows(OutOfMemoryError.class, () -> job.drain(0));
                Assert.assertSame(trackingFailure, error);
            }

            assertWalNotLocked(tableName, 1);
        });
    }

    @Test
    public void testTrackingFailurePreservesUnlockFailure() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("""
                    CREATE TABLE %s (
                        x LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """.formatted(tableName));
            execute("INSERT INTO " + tableName + " VALUES (1, '2022-02-24T00:00:00.000000Z')");

            engine.releaseInactive();
            final TableToken tableToken = engine.verifyTableName(tableName);
            final OutOfMemoryError trackingFailure = new OutOfMemoryError("tracking failure");
            final RuntimeException unlockFailure = new RuntimeException("unlock failure");
            final AtomicBoolean failUnlock = new AtomicBoolean();
            final AtomicInteger unlockAttempts = new AtomicInteger();
            final WalLocker originalWalLocker = engine.getWalLocker();

            try (QdbrWalLocker failingWalLocker = new QdbrWalLocker() {
                @Override
                public void unlockPurge(TableToken token, int walId) {
                    super.unlockPurge(token, walId);
                    if (failUnlock.compareAndSet(true, false)) {
                        unlockAttempts.incrementAndGet();
                        throw unlockFailure;
                    }
                }
            }) {
                engine.setWalLocker(failingWalLocker);
                try (WalPurgeJob job = new WalPurgeJob(engine)) {
                    final WalPurgeJob.Logic failingLogic = new WalPurgeJob.Logic(new TestDeleter(), 0) {
                        @Override
                        public int trackDiscoveredWal(int walId) {
                            throw trackingFailure;
                        }
                    };
                    final Field logicField = WalPurgeJob.class.getDeclaredField("logic");
                    Unsafe.putObject(job, Unsafe.objectFieldOffset(logicField), failingLogic);

                    failUnlock.set(true);
                    final OutOfMemoryError error;
                    try {
                        error = Assert.assertThrows(OutOfMemoryError.class, () -> job.drain(0));
                    } finally {
                        failUnlock.set(false);
                    }

                    Assert.assertSame(trackingFailure, error);
                    Assert.assertEquals(1, error.getSuppressed().length);
                    Assert.assertSame(unlockFailure, error.getSuppressed()[0]);
                    Assert.assertEquals(1, unlockAttempts.get());
                    Assert.assertFalse(failingWalLocker.isWalLocked(tableToken, 1));
                } finally {
                    engine.setWalLocker(originalWalLocker);
                }
            }
        });
    }

    @Test
    public void testTwoSegments() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        assertMemoryLeak(() -> {
            // Creating a table creates a new WAL with a single segment.
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");
            assertWalExistence(true, tableName, 1);
            assertWalLocked(tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentLocked(tableName, 1, 0);
            assertSegmentExistence(false, tableName, 1, 1);

            // Altering the table doesn't create a new segment yet.
            execute("alter table " + tableName + " add column sss string");
            assertSegmentExistence(false, tableName, 1, 1);

            // Inserting data with the added column creates a new segment.
            execute("insert into " + tableName + " values (6, '2022-02-24T00:00:05.000000Z', 'x')");
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // Purging does nothing as the WAL has not been drained yet.
            drainPurgeJob();
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // After draining the wal queue, all the WAL data is still there.
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts\tsss
                            1\t2022-02-24T00:00:00.000000Z\t
                            2\t2022-02-24T00:00:01.000000Z\t
                            3\t2022-02-24T00:00:02.000000Z\t
                            4\t2022-02-24T00:00:03.000000Z\t
                            5\t2022-02-24T00:00:04.000000Z\t
                            6\t2022-02-24T00:00:05.000000Z\tx
                            """);
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);

            // Purging will now clean up the inactive segmentId==0, but leave segmentId==1
            drainPurgeJob();
            assertWalExistence(true, tableName, 1);
            assertWalLocked(tableName, 1);
            assertSegmentExistence(false, tableName, 1, 0);
            assertSegmentExistence(true, tableName, 1, 1);
            assertSegmentLocked(tableName, 1, 1);

            // Releasing inactive writers and purging will also delete the wal directory.
            engine.releaseInactive();
            drainPurgeJob();
            assertWalExistence(false, tableName, 1);
            assertWalNotLocked(tableName, 1);
        });
    }

    @Test
    public void testUntrackedSegment() throws Exception {
        // Test a segment that was created but never tracked by the sequencer.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");
            assertWalExistence(false, tableName, 1);
            getTableWriterAPI(tableName).close();

            assertWalExistence(true, tableName, 1);
            assertWalLocked(tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            // Released before committing anything to the sequencer.
            engine.releaseInactive();

            drainPurgeJob();
            assertWalExistence(false, tableName, 1);
            assertWalNotLocked(tableName, 1);
        });
    }

    @Test
    public void testWalDirnamePatterns() throws Exception {
        // We create a directory called "waldo" inside the table dir and ensure it's not deleted.
        // This tests that the directory isn't matched.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            CharSequence root = engine.getConfiguration().getDbRoot();
            try (Path path = new Path()) {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                TableToken tableToken = engine.verifyTableName(tableName);
                path.of(root).concat(tableToken).$();
                Assert.assertTrue(path.toString(), ff.exists(path.$()));
                path.of(root).concat(tableToken).concat("waldo");
                ff.mkdir(path.$(), configuration.getMkDirMode());
                Assert.assertTrue(path.toString(), ff.exists(path.$()));

                // Purging will not delete waldo: Wal name not matched.
                drainPurgeJob();
                Assert.assertTrue(path.toString(), ff.exists(path.$()));

                // idempotency check.
                for (int count = 0; count < 1000; ++count) {
                    drainPurgeJob();
                    Assert.assertTrue(path.toString(), ff.exists(path.$()));
                }

                path.of(root).concat(tableToken).concat("wal1000");
                ff.mkdir(path.$(), configuration.getMkDirMode());
                Assert.assertTrue(path.toString(), ff.exists(path.$()));

                // Purging will delete wal1000: Wal name matched and the WAL has no lock.
                drainPurgeJob();
                Assert.assertFalse(path.toString(), ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testWalPurgeJobLock() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            drainWalQueue();

            assertWalExistence(true, tableName, 1);

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            2\t2022-02-24T00:00:01.000000Z
                            3\t2022-02-24T00:00:02.000000Z
                            4\t2022-02-24T00:00:03.000000Z
                            5\t2022-02-24T00:00:04.000000Z
                            """);

            engine.releaseInactive();

            final long interval = engine.getConfiguration().getWalPurgeInterval() * 1000;  // ms to us.
            setCurrentMicros(interval + 1);  // Set to some point in time that's not 0.
            try (WalPurgeJob job = new WalPurgeJob(engine)) {
                try {
                    Assert.assertTrue(engine.tryLockWalPurgeJob(0, TimeUnit.SECONDS));
                    job.drain(0);
                } finally {
                    engine.unlockWalPurgeJob();
                    assertSegmentExistence(true, tableName, 1, 0);
                    assertWalExistence(true, tableName, 1);
                }

                setCurrentMicros(currentMicros + 2 * interval);
                job.drain(0);

                assertSegmentExistence(false, tableName, 1, 0);
                assertWalExistence(false, tableName, 1);
            }
        });
    }

    @Test
    public void testWalPurgedAfterUpdateZeroRecordsTransaction() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // mode-independent: adaptive keeps the WAL until a second save point
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " as (" +
                    "select x, " +
                    " timestamp_sequence('2022-02-24', 1000000L) ts " +
                    " from long_sequence(5)" +
                    ") timestamp(ts) partition by DAY WAL");

            update("update " + tableName + " set x = 1 where x < 0");

            drainWalQueue();

            assertWalExistence(true, tableName, 1);

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            1\t2022-02-24T00:00:00.000000Z
                            2\t2022-02-24T00:00:01.000000Z
                            3\t2022-02-24T00:00:02.000000Z
                            4\t2022-02-24T00:00:03.000000Z
                            5\t2022-02-24T00:00:04.000000Z
                            """);

            engine.releaseInactive();

            drainPurgeJob();

            assertSegmentExistence(false, tableName, 1, 0);
            assertWalExistence(false, tableName, 1);
        });
    }

    /**
     * Verifies the adaptive WAL-purge floor: with commit.mode=adaptive, WAL segments for seqTxns
     * above the lowest save point on disk are retained, so the WAL goes only after a second save point.
     * Also verifies that with commit.mode=nosync the durableEpochSeqTxn field is ignored.
     */
    @Test
    public void testAdaptiveDurableEpochPurgeFloor() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // Disable the automatic apply-worker epoch (Plan 3B) so this test drives durableEpochSeqTxn
        // MANUALLY and exercises the WAL-purge floor (Task D) in isolation; otherwise the worker
        // would auto-advance the floor to the applied seqTxn during drainWalQueue.
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, -1);

        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            // Commit several transactions into the WAL.
            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z')");
            execute("insert into " + tableName + " values (3, '2022-02-24T00:00:02.000000Z')");

            // Apply all WAL txns to the table so readerSeqTxn advances.
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName(tableName);

            // Confirm there is a WAL segment on disk.
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            // Grab the tracker and set durableEpochSeqTxn to 0 (default — retain all WAL).
            // With epoch=0, purge must retain the WAL segment even though all txns are applied.
            final io.questdb.cairo.wal.seq.SeqTxnTracker tracker =
                    engine.getTableSequencerAPI().getTxnTracker(tableToken);
            Assert.assertEquals("fresh tracker should have durableEpochSeqTxn=0", 0, tracker.getDurableEpochSeqTxn());

            engine.releaseInactive();

            // RED assertion: without the floor the segment would be purged; with it, it must be retained.
            drainPurgeJob();

            // Epoch still 0 → no WAL should be purged (adaptive retains all).
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            // A save point at the applied cut: recovery still falls back to the creation baseline if this one is
            // damaged, so the WAL after the baseline stays.
            try (TableWriter writer = getWriter(tableToken)) {
                writer.advanceDurableEpoch(1L);
            }
            Assert.assertTrue("the save point moves the tracker floor", tracker.getDurableEpochSeqTxn() > 0);
            engine.releaseInactive();
            drainPurgeJob();
            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            // A second save point at the same cut replaces the baseline, so both name the applied cut.
            try (TableWriter writer = getWriter(tableToken)) {
                writer.advanceDurableEpoch(2L);
            }
            engine.releaseInactive();
            drainPurgeJob();

            assertSegmentExistence(false, tableName, 1, 0);
            assertWalExistence(false, tableName, 1);
        });
    }

    /**
     * A table whose tracker holds a save point pin keeps the WAL from its save point in any mode. On a start outside
     * adaptive only a refused conversion to non-WAL keeps its save point and pin, and the next start rewinds the
     * table to that save point and replays the WAL after it.
     */
    @Test
    public void testNosyncModeKeepsDurableEpochFloorOfPinnedTable() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");

        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z')");

            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName(tableName);
            final io.questdb.cairo.wal.seq.SeqTxnTracker tracker =
                    engine.getTableSequencerAPI().getTxnTracker(tableToken);
            tracker.setPinnedEpoch(1, true, -1, 0);
            tracker.setDurableEpochSeqTxn(0);

            engine.releaseInactive();
            drainPurgeJob();

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            tracker.clearPinnedEpoch();
            drainPurgeJob();

            assertSegmentExistence(false, tableName, 1, 0);
            assertWalExistence(false, tableName, 1);
        });
    }

    /**
     * Verifies that with commit.mode=nosync the durableEpochSeqTxn field in the tracker
     * is NOT consulted — purge proceeds to the applied seqTxn as usual.
     */
    @Test
    public void testNosyncModeIgnoresDurableEpochFloor() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");

        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
            execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z')");

            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName(tableName);

            assertWalExistence(true, tableName, 1);
            assertSegmentExistence(true, tableName, 1, 0);

            // Set durableEpochSeqTxn=0 on the tracker — under nosync mode this should NOT floor purge.
            final io.questdb.cairo.wal.seq.SeqTxnTracker tracker =
                    engine.getTableSequencerAPI().getTxnTracker(tableToken);
            tracker.setDurableEpochSeqTxn(0);

            engine.releaseInactive();

            // Under nosync, WAL is purgeable once applied regardless of durableEpochSeqTxn.
            drainPurgeJob();

            assertSegmentExistence(false, tableName, 1, 0);
            assertWalExistence(false, tableName, 1);
        });
    }

    /**
     * G1 coexistence fix: on a replica (LocalDurabilityPolicy.REPLICA_SKIP) the adaptive apply-side durable
     * epoch is never advanced (durableEpochSeqTxn stays 0), so the epoch-based WAL-purge floor must NOT
     * apply. Otherwise the floor is permanently pinned at 0 and WAL segments accumulate forever on the
     * replica — the standard cluster-uniform ADAPTIVE deployment. The floor is a local-durability (primary)
     * concern; a replica's retention is governed by the upload/download/apply floors instead.
     */
    @Test
    public void testReplicaSkipIgnoresDurableEpochPurgeFloor() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // Epoch eligible on every apply batch, so the ONLY thing keeping durableEpochSeqTxn at 0 is the
        // REPLICA_SKIP policy gate (mirrors a live replica), not a disabled cadence.
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);

        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("create table " + tableName + "("
                    + "x long,"
                    + "ts timestamp"
                    + ") timestamp(ts) partition by DAY WAL");

            // Model a replica: install REPLICA_SKIP before applying so the apply-side epoch is skipped.
            engine.setLocalDurabilityPolicy(io.questdb.cairo.wal.LocalDurabilityPolicy.REPLICA_SKIP);
            try {
                execute("insert into " + tableName + " values (1, '2022-02-24T00:00:00.000000Z')");
                execute("insert into " + tableName + " values (2, '2022-02-24T00:00:01.000000Z')");
                execute("insert into " + tableName + " values (3, '2022-02-24T00:00:02.000000Z')");

                // Apply all WAL txns; under REPLICA_SKIP the durable-epoch frontier must stay pinned at 0.
                drainWalQueue();

                final TableToken tableToken = engine.verifyTableName(tableName);
                final io.questdb.cairo.wal.seq.SeqTxnTracker tracker =
                        engine.getTableSequencerAPI().getTxnTracker(tableToken);
                Assert.assertEquals("REPLICA_SKIP must leave durableEpochSeqTxn pinned at 0",
                        0, tracker.getDurableEpochSeqTxn());

                assertWalExistence(true, tableName, 1);
                assertSegmentExistence(true, tableName, 1, 0);

                engine.releaseInactive();

                // All txns are applied and this node is a replica, so the fully-applied WAL segment is
                // reclaimable: the epoch floor (pinned at 0) must NOT retain it. RED before the fix
                // (WalPurgeJob clamps to durableEpochSeqTxn=0 whenever effective mode == ADAPTIVE).
                drainPurgeJob();

                assertSegmentExistence(false, tableName, 1, 0);
                assertWalExistence(false, tableName, 1);
            } finally {
                engine.setLocalDurabilityPolicy(io.questdb.cairo.wal.LocalDurabilityPolicy.ALWAYS_ON);
            }
        });
    }

    private static void addColumnAndRow(WalWriter writer, String columnName) {
        TestUtils.unchecked(() -> {
            addColumn(writer, columnName);
            TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2022-02-25"));
            row.putLong(0, 2);
            row.putInt(2, 2);
            row.append();
            writer.commit();
        });
    }

    private static TableToken newTestTableToken() {
        return new TableToken("test", "test~1", null, 42, true, false, false);
    }

    private void assertExistence(boolean exists, TableToken tableToken) {
        final CharSequence root = engine.getConfiguration().getDbRoot();
        try (Path path = new Path()) {
            path.of(root).concat(tableToken).concat(WalUtils.SEQ_DIR).$();
            Assert.assertEquals(Utf8s.toString(path), exists, TestFilesFacadeImpl.INSTANCE.exists(path.$()));
        }
    }

    private void assertNoMoreEvents(TestDeleter deleter, int evIndex) {
        if (deleter.events.size() > evIndex) {
            StringBuilder sb = new StringBuilder();
            for (int i = evIndex; i < deleter.events.size(); i++) {
                sb.append(deleter.events.get(i)).append(", ");
            }
            Assert.fail("Unexpected events: " + sb);
        }
    }

    private void assertSeqPartExistence(boolean exists, TableToken tableToken, int partNo) {
        Path path = Path.getThreadLocal(engine.getConfiguration().getDbRoot());
        path.of(root).concat(tableToken).concat(SEQ_DIR).concat(WalUtils.TXNLOG_PARTS_DIR).concat(String.valueOf(partNo)).$();
        Assert.assertEquals(Utf8s.toString(path), exists, TestFilesFacadeImpl.INSTANCE.exists(path.$()));
    }

    private void createPendingFile(TableToken tableToken) {
        final CharSequence root = engine.getConfiguration().getDbRoot();
        try (Path path = new Path()) {
            path.of(root).concat(tableToken).concat(WalUtils.SEQ_DIR).concat(WalUtils.WAL_PENDING_FS_MARKER);
            ff.mkdir(path.$(), configuration.getMkDirMode());
            path.concat("test.pending");
            ff.touch(path.$());
        }
    }

    private void removePendingFile(TableToken tableToken) {
        final CharSequence root = engine.getConfiguration().getDbRoot();
        try (Path path = new Path()) {
            path.of(root).concat(tableToken).concat(WalUtils.SEQ_DIR).concat(WalUtils.WAL_PENDING_FS_MARKER);
            path.concat("test.pending");
            ff.remove(path.$());
        }
    }

    static void addColumn(WalWriter writer, String columnName) {
        writer.addColumn(columnName, ColumnType.INT, AllowAllSecurityContext.INSTANCE);
    }

    private static class DeletionEvent {
        final Integer segmentId;
        final int walId;

        public DeletionEvent(int walId) {
            this.walId = walId;
            this.segmentId = null;
        }

        public DeletionEvent(int walId, int segmentId) {
            this.walId = walId;
            this.segmentId = segmentId;
        }

        @Override
        public boolean equals(Object obj) {
            if (obj instanceof DeletionEvent other) {
                return walId == other.walId && Objects.equals(segmentId, other.segmentId);
            }
            return false;
        }

        @Override
        public String toString() {
            if (segmentId == null) {
                return "wal" + walId;
            } else {
                return "wal" + walId + "/" + segmentId;
            }
        }
    }

    private static class TestDeleter implements WalPurgeJob.Deleter {
        public final ObjList<DeletionEvent> events = new ObjList<>();
        public final IntList unlocked = new IntList();

        @Override
        public void deleteSegmentDirectory(int walId, int segmentId) {
            events.add(new DeletionEvent(walId, segmentId));
        }

        @Override
        public void deleteSequencerPart(long seqPart) {
            Assert.fail();
        }

        @Override
        public void deleteWalDirectory(int walId) {
            events.add(new DeletionEvent(walId));
        }

        @Override
        public void unlock(int walId) {
            unlocked.add(walId);
        }
    }
}
