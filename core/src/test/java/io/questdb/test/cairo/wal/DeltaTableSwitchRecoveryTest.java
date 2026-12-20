/*******************************************************************************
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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableFlagResolverImpl;
import io.questdb.cairo.TableNameRegistryRO;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.wal.UnsupportedWalTxnTypeHandler;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.mp.MCSequence;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Proxy;

import static io.questdb.cairo.wal.WalUtils.DELTA_TABLE_SWITCH_WAL_ID;
import static io.questdb.cairo.wal.WalUtils.SEQ_DIR;
import static io.questdb.cairo.wal.WalUtils.TXNLOG_PARTS_DIR;

/**
 * Tests publication/recovery on empty tables, without pretending to implement F2's writer.
 */
public class DeltaTableSwitchRecoveryTest extends AbstractCairoTest {
    private static final FilesFacade FAULT_FF = new TestFilesFacadeImpl() {
        @Override
        public void fdatasync(long fd) {
            if (failNextFdatasync) {
                if (skipFdatasyncCount > 0) {
                    skipFdatasyncCount--;
                } else {
                    failNextFdatasync = false;
                    throw CairoException.critical(0).put("injected fdatasync failure");
                }
            }
            super.fdatasync(fd);
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (snapshotSyncArmed) {
                snapshotSyncArmed = false;
                failSnapshotSync = false;
                throw CairoException.critical(0).put("injected snapshot sync failure");
            }
            super.msync(addr, len, async);
        }

        @Override
        public long openRO(LPSZ name) {
            if (failOpenPath != null && Utf8s.containsAscii(name, failOpenPath)) {
                return -1;
            }
            return super.openRO(name);
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            if (failurePath != null && Utf8s.containsAscii(from, failurePath)) {
                return Files.FILES_RENAME_ERR_OTHER;
            }
            return super.rename(from, to);
        }
    };
    private static boolean failNextFdatasync;
    private static String failOpenPath;
    private static boolean failProvider;
    private static boolean failSnapshotSync;
    private static String failurePath;
    private static int skipFdatasyncCount;
    private static boolean snapshotSyncArmed;
    private static long switchCommitPackStartTxn;
    private static int hookCalls;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public FilesFacade getFilesFacade() {
                return FAULT_FF;
            }
        };
        engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return new WalTxnTypeHandler() {
                    @Override
                    public void applyDeltaTableSwitch(TableWriter writer, long seqTxn) {
                        Assert.assertEquals(0, writer.getTxWriter().getPartitionCount());
                        hookCalls++;
                        switchCommitPackStartTxn = getTableSequencerAPI().getPackStartTxn(writer.getTableToken());
                        writer.completeDeltaTableSwitch(seqTxn);
                    }

                    @Override
                    public int applyUnknownWalTxn(byte type, TableWriter writer, WalEventCursor cursor, long seqTxn) {
                        return UnsupportedWalTxnTypeHandler.INSTANCE.applyUnknownWalTxn(type, writer, cursor, seqTxn);
                    }
                };
            }

            @Override
            public boolean isDeltaTableSupported() {
                return true;
            }

            @Override
            protected TableWriterAPI createDeltaTableWriter(TableToken token, String reason) {
                if (failProvider) {
                    throw CairoException.critical(0).put("injected provider initialization failure");
                }
                snapshotSyncArmed = failSnapshotSync;
                return (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(), new Class<?>[]{TableWriterAPI.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("close")) {
                                return null;
                            }
                            throw new UnsupportedOperationException("F1 recovery fixture cannot write");
                        }
                );
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        failNextFdatasync = false;
        failOpenPath = null;
        failProvider = false;
        failSnapshotSync = false;
        failurePath = null;
        skipFdatasyncCount = 0;
        snapshotSyncArmed = false;
        switchCommitPackStartTxn = -1;
        hookCalls = 0;
        super.setUp();
    }

    @Test
    public void testAppliedSwitchWithWalModeIsFoundAfterTrackerReopenV1() throws Exception {
        testAppliedSwitch(0);
    }

    @Test
    public void testAppliedSwitchWithWalModeIsFoundAfterTrackerReopenV2() throws Exception {
        testAppliedSwitch(2);
    }

    @Test
    public void testFailedBoundaryFlushIsRestoredBeforeSwitchV1() throws Exception {
        testFailedBoundaryFlush(0);
    }

    @Test
    public void testFailedBoundaryFlushIsRestoredBeforeSwitchV2() throws Exception {
        testFailedBoundaryFlush(2);
    }

    @Test
    public void testInterruptedMetadataSwap() throws Exception {
        testPublicationFailure("_meta.swp");
    }

    @Test
    public void testInterruptedRegistrySnapshot() throws Exception {
        testPublicationFailure("tables.d.tmp");
    }

    @Test
    public void testProviderFailureRetainsGateUntilResume() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            long seqTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            failProvider = true;
            drainWalQueue();
            assertPending(token, seqTxn);
            try (TableReader reader = engine.getReader(token); TableReaderMetadata metadata = new TableReaderMetadata(configuration, token)) {
                Assert.assertEquals(seqTxn, reader.getTxFile().getSeqTxn());
                metadata.loadMetadata();
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, metadata.getWriteMode());
            }
            failProvider = false;
            engine.getTableSequencerAPI().releaseAll();
            engine.getTableSequencerAPI().resumeTable(token, -1);
            drainWalQueue();
            assertCompleted(token, seqTxn);
            Assert.assertEquals(2, hookCalls);
        });
    }

    @Test
    public void testPurgeRetainsAppliedSwitchWhileModeIsPendingV2() throws Exception {
        testPurgeRetainsAppliedSwitch(false);
    }

    @Test
    public void testPurgeRetainsAppliedSwitchWhileProviderIsPendingV2() throws Exception {
        testPurgeRetainsAppliedSwitch(true);
    }

    @Test
    public void testSnapshotSyncFailureKeepsUnrelatedRegistryWrites() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            long seqTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            failSnapshotSync = true;
            drainWalQueue();
            assertPending(token, seqTxn);
            execute("CREATE TABLE unrelated (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (TableNameRegistryRO registry = new TableNameRegistryRO(
                    engine, new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            )) {
                registry.reload();
                Assert.assertNotNull(registry.getTableToken("unrelated"));
                Assert.assertFalse(registry.getTableToken("x").isDelta());
            }
            engine.getTableSequencerAPI().resumeTable(token, -1);
            drainWalQueue();
            assertCompleted(token, seqTxn);
        });
    }

    private static void assertCompleted(TableToken token, long seqTxn) {
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
        Assert.assertTrue(engine.getDeltaTableCoordinator().isSwitchComplete(token, seqTxn));
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
        TableToken current = engine.verifyTableName(token.getTableName());
        Assert.assertEquals(token, current);
        Assert.assertTrue(current.isDelta());
        Assert.assertThrows(CairoException.class, () -> engine.getWalWriter(token));
        // Assert on-disk _meta format version and write mode directly rather than through the Delta token.
        try (Path metaPath = new Path()) {
            metaPath.of(configuration.getDbRoot()).concat(current).concat(TableUtils.META_FILE_NAME);
            final long fd = configuration.getFilesFacade().openRO(metaPath.$());
            Assert.assertTrue("missing on-disk _meta", fd > -1);
            try {
                Assert.assertEquals(
                        TableUtils.META_FORMAT_VERSION_DELTA,
                        configuration.getFilesFacade().readNonNegativeInt(fd, TableUtils.META_OFFSET_VERSION)
                );
                Assert.assertEquals(
                        TableWriteMode.DELTA_RUNS,
                        configuration.getFilesFacade().readNonNegativeInt(fd, TableUtils.META_OFFSET_WRITE_MODE)
                );
            } finally {
                configuration.getFilesFacade().close(fd);
            }
        }
        try (TableReader reader = engine.getReader(current)) {
            Assert.assertEquals(seqTxn, reader.getTxFile().getSeqTxn());
            Assert.assertEquals(0, reader.getMetadata().getMetadataVersion());
            Assert.assertEquals(TableWriteMode.DELTA_RUNS, reader.getMetadata().getWriteMode());
            Assert.assertEquals(0, reader.size());
        }
        try (TableNameRegistryRO registry = new TableNameRegistryRO(
                engine, new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
        )) {
            registry.reload();
            Assert.assertEquals(token, registry.getTableToken(token.getTableName()));
            Assert.assertTrue(registry.getTableToken(token.getTableName()).isDelta());
        }
        Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
        Assert.assertEquals(-1, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
        Assert.assertEquals(0, engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token)));
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
    }

    private static void assertPending(TableToken token, long seqTxn) {
        Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
        Assert.assertFalse(engine.getDeltaTableCoordinator().isSwitchComplete(token, seqTxn));
        Assert.assertFalse(engine.verifyTableName(token.getTableName()).isDelta());
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
        Assert.assertThrows(CairoException.class, () -> engine.getTableWriterAPI(token, "refused"));
    }

    // A restart loses the queued notifications.
    private static void dropWalTxnNotifications() {
        final MCSequence subSeq = engine.getMessageBus().getWalTxnNotificationSubSequence();
        while (true) {
            final long cursor = subSeq.next();
            if (cursor > -1) {
                subSeq.done(cursor);
            } else if (cursor == -1) {
                break;
            }
        }
    }

    private TableToken createTable() throws Exception {
        execute("CREATE TABLE x (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        TableToken token = engine.verifyTableName("x");
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals(TableWriteMode.WAL_SEGMENTS, reader.getMetadata().getWriteMode());
        }
        return token;
    }

    private void testAppliedSwitch(int journalPartSize) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, journalPartSize);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            TableToken token = createTable();
            long seqTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            // Reproduce a crash after durable table activation but before the mode-only swap.
            try (TableWriter writer = engine.getWriter(token, "crash fixture")) {
                writer.commitSeqTxn(seqTxn);
            }
            engine.releaseAllWriters();
            // As after a restart: no queued notification, no open sequencer and an uninitialised tracker. The table
            // looks fully applied; the scan in drainWalQueue() finds the switch through the log header's pack boundary.
            dropWalTxnNotifications();
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            engine.getTableSequencerAPI().updateWriterTxns(token, SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
            drainWalQueue();
            assertCompleted(token, seqTxn);
            Assert.assertEquals(1, hookCalls);
        });
    }

    @Test
    public void testReloadFailurePreservesPendingDeltaSwitch() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            TableToken token = createTable();
            long switchTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            Assert.assertEquals(1, switchTxn);
            failOpenPath = TXNLOG_PARTS_DIR;
            try {
                Assert.assertThrows(CairoException.class, () -> engine.getTableSequencerAPI().reload(token));
            } finally {
                failOpenPath = null;
            }
            // Pending switch must not be lost after a failed reload.
            Assert.assertEquals(switchTxn, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
            drainWalQueue();
            assertCompleted(token, switchTxn);
        });
    }

    @Test
    public void testSwitchRecordCrcSurvivesAdaptiveModeFlipV2() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            TableToken token = createTable();
            // Txn 1 in ADAPTIVE initializes unsyncedFrom = 2 on the V2 header.
            execute("INSERT INTO x VALUES ('a', '2020-01-01')");
            drainWalQueue();
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());

            // Flip to NOSYNC (negates unsyncedFrom to -2) and append SWITCH at txn 2 without moving unsyncedFrom.
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            long switchTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            Assert.assertEquals(2, switchTxn);
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());

            // Flip back to ADAPTIVE: reopen scans from |unsyncedFrom| = 2 <= maxTxn = 2 and checks SWITCH's CRC.
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            Assert.assertEquals(switchTxn, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertEquals(switchTxn, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
            execute("DROP TABLE x");
            drainWalQueue();
        });
    }

    @Test
    public void testUnappliedNonStructuralAlterBlocksSwitchUntilApplied() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            execute("INSERT INTO x VALUES ('a', '2020-01-01')");
            drainWalQueue();

            // Non-structural ALTER (SET TTL) does not bump metadataVersion, yet must gate beginDeltaTableSwitch.
            execute("ALTER TABLE x SET TTL 1 DAY");
            final long[] validatedSeqTxn = new long[1];
            final long structureVersion = engine.getDeltaTableCoordinator().validateSwitch(token, validatedSeqTxn);
            Assert.assertEquals(1, validatedSeqTxn[0]);
            Assert.assertEquals(
                    TableSequencerAPI.DELTA_SWITCH_SCHEMA_PENDING,
                    engine.getTableSequencerAPI().beginDeltaTableSwitch(token, structureVersion, validatedSeqTxn[0])
            );
            Assert.assertEquals(-1, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().getPackStartTxn(token));

            // Once applied, validation rejects TTL before any SWITCH record is minted.
            drainWalQueue();
            final CairoException err = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().validateSwitch(token, validatedSeqTxn)
            );
            TestUtils.assertContains(err.getFlyweightMessage(), "TTL is not supported for Delta tables");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(-1, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().getPackStartTxn(token));
        });
    }

    private void testFailedBoundaryFlush(int journalPartSize) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, journalPartSize);
            TableToken token = createTable();
            // The SWITCH record is flushed, then its boundary flush fails and leaves the boundary unset.
            if (configuration.getCommitMode() == CommitMode.ADAPTIVE) {
                skipFdatasyncCount = journalPartSize > 0 ? 2 : 1;
            } else {
                skipFdatasyncCount = 0;
            }
            failNextFdatasync = true;
            try {
                engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
                Assert.fail("the boundary flush must fail");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected fdatasync failure");
            } finally {
                failNextFdatasync = false;
                skipFdatasyncCount = 0;
            }
            final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
            Assert.assertEquals(1, seqTxn);
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().getPackStartTxn(token));
            drainWalQueue();
            assertCompleted(token, seqTxn);
            Assert.assertEquals("the boundary must be set before the table commits the switch", seqTxn + 1, switchCommitPackStartTxn);
            Assert.assertEquals(seqTxn + 1, engine.getTableSequencerAPI().getPackStartTxn(token));
        });
    }

    private void testPublicationFailure(String sourceName) throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            long seqTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            failurePath = sourceName;
            drainWalQueue();
            assertPending(token, seqTxn);
            failurePath = null;
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertFalse(engine.verifyTableName("x").isDelta());
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            engine.getTableSequencerAPI().resumeTable(token, -1);
            drainWalQueue();
            assertCompleted(token, seqTxn);
            Assert.assertEquals(2, hookCalls);
        });
    }

    private void testPurgeRetainsAppliedSwitch(boolean isProviderPending) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            TableToken token = createTable();
            for (int i = 0; i < 4; i++) {
                execute("ALTER TABLE x SET PARAM maxUncommittedRows = " + (100 + i));
            }
            drainWalQueue();
            Assert.assertEquals(4, engine.getTableSequencerAPI().lastTxn(token));
            long seqTxn = engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token));
            Assert.assertEquals(5, seqTxn);
            if (isProviderPending) {
                failProvider = true;
                drainWalQueue();
                assertPending(token, seqTxn);
            } else {
                // Crash boundary: table activation persisted, but mode still WAL.
                try (TableWriter writer = engine.getWriter(token, "crash before mode")) {
                    writer.commitSeqTxn(seqTxn);
                }
            }
            engine.releaseAllWriters();
            engine.releaseAllWalWriters();
            try (TableReader reader = engine.getReader(token); Path path = new Path()) {
                Assert.assertEquals(seqTxn, reader.getTxFile().getSeqTxn());
                path.of(root).concat(token).concat(SEQ_DIR).concat(TXNLOG_PARTS_DIR);
                int rootLen = path.size();
                for (int part = 0; part < 3; part++) {
                    Assert.assertTrue(configuration.getFilesFacade().exists(path.trimTo(rootLen).concat(Integer.toString(part)).$()));
                }
                drainPurgeJob();
                Assert.assertFalse("an old part below the adaptive recovery floor must be purged",
                        configuration.getFilesFacade().exists(path.trimTo(rootLen).concat("0").$()));
                // Adaptive commit may also retain part 1 for its older save point. The switch part itself must
                // survive regardless: mode/provider publication still needs the sequencer record after restart.
                Assert.assertTrue("the SWITCH part must survive",
                        configuration.getFilesFacade().exists(path.trimTo(rootLen).concat("2").$()));
            }
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token));
            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, seqTxn - 1)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(seqTxn, cursor.getTxn());
                Assert.assertEquals(DELTA_TABLE_SWITCH_WAL_ID, cursor.getWalId());
                Assert.assertFalse(cursor.hasNext());
            }
            failProvider = false;
            engine.getTableSequencerAPI().resumeTable(token, -1);
            drainWalQueue();
            Assert.assertTrue(engine.getDeltaTableCoordinator().isSwitchComplete(token, seqTxn));
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().beginDeltaTableSwitch(token, TestUtils.getSequencerMetadataVersion(engine, token)));
        });
    }
}
