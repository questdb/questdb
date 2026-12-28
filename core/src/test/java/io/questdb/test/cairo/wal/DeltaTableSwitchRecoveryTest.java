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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableFlagResolverImpl;
import io.questdb.cairo.TableModeState;
import io.questdb.cairo.TableNameRegistryRO;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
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
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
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
 * Tests WAL-to-Delta switch publication, crash recovery, and boot scan on empty tables.
 */
public class DeltaTableSwitchRecoveryTest extends AbstractCairoTest {
    private static final FilesFacade FAULT_FF = new TestFilesFacadeImpl() {
        @Override
        public int errno() {
            if (isLastOpenRwDenied) {
                return 13; // EACCES
            }
            return super.errno();
        }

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
            if (failSwitchWriteOf != null) {
                modeDuringSwitchWrite = engine.getTableModeState(failSwitchWriteOf);
                failSwitchWriteOf = null;
                throw CairoException.critical(0).put("injected switch write failure");
            }
            if (snapshotSyncArmed) {
                snapshotSyncArmed = false;
                failSnapshotSync = false;
                throw CairoException.critical(0).put("injected snapshot sync failure");
            }
            super.msync(addr, len, async);
        }

        @Override
        public long openRO(LPSZ name) {
            isLastOpenRwDenied = false;
            if (failOpenPath != null && Utf8s.containsAscii(name, failOpenPath)) {
                return -1;
            }
            return super.openRO(name);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            if (failOpenRwPath != null && Utf8s.containsAscii(name, failOpenRwPath)) {
                isLastOpenRwDenied = true;
                return -1;
            }
            isLastOpenRwDenied = false;
            return super.openRW(name, opts);
        }

        @Override
        public long openRWExisting(LPSZ name) {
            if (failOpenRwPath != null && Utf8s.containsAscii(name, failOpenRwPath)) {
                isLastOpenRwDenied = true;
                return -1;
            }
            isLastOpenRwDenied = false;
            return super.openRWExisting(name);
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            if (failurePath != null && Utf8s.containsAscii(from, failurePath)) {
                return Files.FILES_RENAME_ERR_OTHER;
            }
            return super.rename(from, to);
        }
    };
    private static RuntimeException busyProviderException;
    private static boolean failNextFdatasync;
    private static String failOpenPath;
    private static String failOpenRwPath;
    private static boolean failProvider;
    private static boolean failSnapshotSync;
    private static TableToken failSwitchWriteOf;
    private static String failurePath;
    private static int hookCalls;
    private static volatile boolean isLastOpenRwDenied;
    private static TableModeState modeDuringSwitchWrite;
    private static int skipFdatasyncCount;
    private static boolean snapshotSyncArmed;
    private static long switchCommitPackStartTxn;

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
                if (busyProviderException != null) {
                    throw busyProviderException;
                }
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
                            throw new UnsupportedOperationException("OSS recovery fixture cannot write");
                        }
                );
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        busyProviderException = null;
        failNextFdatasync = false;
        failOpenPath = null;
        failOpenRwPath = null;
        failProvider = false;
        failSnapshotSync = false;
        failSwitchWriteOf = null;
        failurePath = null;
        isLastOpenRwDenied = false;
        modeDuringSwitchWrite = null;
        skipFdatasyncCount = 0;
        snapshotSyncArmed = false;
        switchCommitPackStartTxn = -1;
        hookCalls = 0;
        super.setUp();
    }

    @Test
    public void testAppliedSwitchWithWalModeIsFoundAfterBootRecoveryV1() throws Exception {
        testAppliedSwitch(0);
    }

    @Test
    public void testAppliedSwitchWithWalModeIsFoundAfterBootRecoveryV2() throws Exception {
        testAppliedSwitch(2);
    }

    @Test
    public void testBusyWriterRetriesViaCheckMissingTransactionsAndConfigSuspendedSkips() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = 1_000_000_000L;
            final TableToken token = createTable();
            final long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            final long countBeforeBusy = engine.getUnpublishedWalTxnCount();

            busyProviderException = EntryUnavailableException.instance("injected busy writer");
            drainApplyOnly();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
            Assert.assertEquals(1, hookCalls);
            Assert.assertTrue(
                    "busy finishSwitch must wake CheckWalTransactionsJob without waiting sequencerCheckInterval",
                    engine.getUnpublishedWalTxnCount() > countBeforeBusy
            );

            try (CheckWalTransactionsJob checkJob = new CheckWalTransactionsJob(engine)) {
                // Config-suspended tables must not be republished by checkMissingWalTransactions.
                node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, token.getDirName());
                try {
                    currentMicros += (configuration.getSequencerCheckMinInterval() + 1) * 1000L;
                    checkJob.runSerially();
                    drainApplyOnly();
                    Assert.assertEquals(1, hookCalls);
                    Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
                }

                // Clearing config suspension and busy state completes via the initialised-tracker scan arm.
                busyProviderException = null;
                engine.notifyWalTxnRepublisher();
                currentMicros += (configuration.getSequencerCheckMinInterval() + 1) * 1000L;
                Assert.assertTrue(checkJob.runSerially());
                drainApplyOnly();
            }

            assertCompleted(token, seqTxn);
            Assert.assertEquals(2, hookCalls);
        });
    }

    @Test
    public void testBusyWriterRetriesViaRepublishFromTrackers() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = 1_000_000_000L;
            final TableToken token = createTable();
            final long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);

            busyProviderException = EntryLockedException.instance("injected reader lock");
            drainApplyOnly();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
            Assert.assertEquals(1, hookCalls);

            try (CheckWalTransactionsJob checkJob = new CheckWalTransactionsJob(engine)) {
                // Consume the initial unpublishedWalTxnCount scan so the next poll takes republishNotificationsFromTrackers.
                currentMicros += (configuration.getSequencerCheckMinInterval() + 1) * 1000L;
                Assert.assertTrue(checkJob.runSerially());
                dropWalTxnNotifications();

                busyProviderException = null;
                currentMicros += (configuration.getSequencerCheckInterval() + 1) * 1000L;
                checkJob.runSerially();
                drainApplyOnly();
            }

            assertCompleted(token, seqTxn);
            Assert.assertEquals(2, hookCalls);
        });
    }

    @Test
    public void testBusyWriterRetriesViaUninitialisedTrackerScan() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = 1_000_000_000L;
            final TableToken token = createTable();
            final long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);

            busyProviderException = EntryUnavailableException.instance("injected busy writer");
            drainApplyOnly();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            Assert.assertEquals(1, hookCalls);

            // Evict the tracker so checkMissingWalTransactions exercises the uninitialised-tracker TxReader arm.
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertFalse(engine.getTableSequencerAPI().isTxnTrackerInitialised(token));

            busyProviderException = null;
            try (CheckWalTransactionsJob checkJob = new CheckWalTransactionsJob(engine)) {
                currentMicros += (configuration.getSequencerCheckMinInterval() + 1) * 1000L;
                Assert.assertTrue(checkJob.runSerially());
                drainApplyOnly();
            }

            assertCompleted(token, seqTxn);
            Assert.assertEquals(2, hookCalls);
        });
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
    public void testFailedSwitchWriteReturnsTableToWalV1() throws Exception {
        testFailedSwitchWrite(0);
    }

    @Test
    public void testFailedSwitchWriteReturnsTableToWalV2() throws Exception {
        testFailedSwitchWrite(2);
    }

    @Test
    public void testInterruptedMetadataSwap() throws Exception {
        testPublicationFailure("_meta.swp");
    }

    @Test
    public void testPendingSwitchSurvivesBootV1() throws Exception {
        testPendingSwitchSurvivesBoot(0);
    }

    @Test
    public void testPendingSwitchSurvivesBootV2() throws Exception {
        testPendingSwitchSurvivesBoot(2);
    }

    @Test
    public void testProviderFailureRetainsGateUntilResume() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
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
    public void testReloadFailurePreservesPendingDeltaSwitch() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            TableToken token = createTable();
            long switchTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            Assert.assertEquals(1, switchTxn);
            failOpenPath = TXNLOG_PARTS_DIR;
            try {
                Assert.assertThrows(CairoException.class, () -> engine.getTableSequencerAPI().reload(token));
            } finally {
                failOpenPath = null;
            }
            Assert.assertEquals(new TableModeState.SwitchPending(switchTxn), engine.getTableModeState(token));
            drainWalQueue();
            assertCompleted(token, switchTxn);
        });
    }

    @Test
    public void testSnapshotSyncFailureKeepsUnrelatedRegistryWrites() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            failSnapshotSync = true;
            drainWalQueue();
            assertPending(token, seqTxn);
            execute("CREATE TABLE unrelated (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (TableNameRegistryRO registry = new TableNameRegistryRO(
                    engine, new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            )) {
                registry.reload();
                Assert.assertNotNull(registry.getTableToken("unrelated"));
            }
            // In-memory mode stayed SwitchPending until the failed sync is retried via resume.
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            engine.getTableSequencerAPI().resumeTable(token, -1);
            drainWalQueue();
            assertCompleted(token, seqTxn);
        });
    }

    @Test
    public void testSwitchRecordCrcSurvivesAdaptiveModeFlipV2() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 2);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            TableToken token = createTable();
            execute("INSERT INTO x VALUES ('a', '2020-01-01')");
            drainWalQueue();
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());

            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            long switchTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            Assert.assertEquals(2, switchTxn);
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());

            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            Assert.assertEquals(switchTxn, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertEquals(new TableModeState.SwitchPending(switchTxn), engine.getTableModeState(token));
            execute("DROP TABLE x");
            drainWalQueue();
        });
    }

    @Test
    public void testUnappliedNonStructuralAlterRefusesSwitchUntilApplied() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            execute("INSERT INTO x VALUES ('a', '2020-01-01')");
            drainWalQueue();

            // Non-structural ALTER (SET TTL) bumps lastTxn without changing metadataVersion.
            // Simplified ADR-2 refuses entry whenever appliedTxn != lastTxn.
            execute("ALTER TABLE x SET TTL 1 DAY");
            CairoException pendingErr = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().beginSwitch(token)
            );
            TestUtils.assertContains(pendingErr.getFlyweightMessage(), "WAL transactions are pending");
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().getPackStartTxn(token));

            // Once applied, validation rejects TTL before any SWITCH record is minted.
            drainWalQueue();
            CairoException err = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getDeltaTableCoordinator().beginSwitch(token)
            );
            TestUtils.assertContains(err.getFlyweightMessage(), "TTL is not supported for Delta tables");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().getPackStartTxn(token));
        });
    }

    @Test
    public void testUnwritablePendingSwitchTableDoesNotBlockBootAndKeepsSwitchPending() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken x = createTable();
            execute("CREATE TABLE y (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken y = engine.verifyTableName("y");
            execute("INSERT INTO y VALUES ('a', '2020-01-01')");
            drainWalQueue();

            final long switchTxn = engine.getDeltaTableCoordinator().beginSwitch(x);
            Assert.assertEquals(1, switchTxn);

            // Simulate restart with x's sequencer directory unwritable (EACCES).
            dropWalTxnNotifications();
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(x));

            failOpenRwPath = x.getDirName();
            try {
                // Boot scan must not abort startup; unrelated table y must remain usable.
                engine.getTableSequencerAPI().recoverPendingDeltaTableSwitches();
                Assert.assertEquals(new TableModeState.SwitchPending(switchTxn), engine.getTableModeState(x));
                Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(y));

                execute("INSERT INTO y VALUES ('b', '2020-01-02')");
                drainWalQueue();
                assertQuery("SELECT sym FROM y ORDER BY ts").noLeakCheck().expectSize().returns("sym\na\nb\n");

                // SwitchPending gates must still block DDL, views, checkpoints, and writes on x while its log is unwritable.
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> execute("INSERT INTO x VALUES ('z', '2020-01-01')")).getFlyweightMessage(),
                        "could not open read-write"
                );
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> execute("CREATE MATERIALIZED VIEW mv_x AS (SELECT ts, count() AS cnt FROM x SAMPLE BY 1h) PARTITION BY DAY")).getFlyweightMessage(),
                        "Delta tables are not allowed as base tables"
                );
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> execute("CHECKPOINT CREATE")).getFlyweightMessage(),
                        "Delta table switch is pending"
                );
            } finally {
                failOpenRwPath = null;
            }

            // Once permissions are restored, RESUME WAL clears the suspension recorded while broken and completes the switch.
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(x));
            execute("ALTER TABLE x RESUME WAL");
            drainWalQueue();
            assertCompleted(x, switchTxn);
            // Drop x so stock OSS CHECKPOINT CREATE below exercises only x2's pending-switch gate.
            execute("DROP TABLE x");

            // Second table: missing sequencer metadata (_meta and _meta.0 -> ENOENT / isFileCannotRead) still
            // retains SwitchPending on a live table and allows DROP TABLE as an escape hatch.
            execute("CREATE TABLE x2 (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken x2 = engine.verifyTableName("x2");
            final long switchTxn2 = engine.getDeltaTableCoordinator().beginSwitch(x2);
            dropWalTxnNotifications();
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertTrue(engine.reloadTableNames());

            try (Path p = new Path()) {
                p.of(root).concat(x2).concat(SEQ_DIR);
                final int seqLen = p.size();
                Assert.assertTrue(configuration.getFilesFacade().removeQuiet(p.concat(TableUtils.META_FILE_NAME).$()));
                Assert.assertTrue(configuration.getFilesFacade().removeQuiet(p.trimTo(seqLen).concat(TableUtils.META_FILE_NAME).put(".0").$()));
            }
            engine.getTableSequencerAPI().recoverPendingDeltaTableSwitches();
            Assert.assertEquals(new TableModeState.SwitchPending(switchTxn2), engine.getTableModeState(x2));
            Assert.assertThrows(CairoException.class, () -> execute("CHECKPOINT CREATE"));
            Assert.assertThrows(CairoException.class, () -> execute("DROP TABLE x2"));
            Assert.assertTrue(engine.isTableDropped(x2));

            // Dropping the broken pending table clears SwitchPending and unblocks CHECKPOINT CREATE.
            execute("CHECKPOINT CREATE");
            execute("CHECKPOINT RELEASE");
        });
    }

    private static void assertCompleted(TableToken token, long seqTxn) {
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
        Assert.assertTrue(engine.getDeltaTableCoordinator().isSwitchComplete(token, seqTxn));
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
        TableToken current = engine.verifyTableName(token.getTableName());
        Assert.assertEquals(token, current);
        Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(current));
        Assert.assertThrows(CairoException.class, () -> engine.getWalWriter(token));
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
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, registry.getTableModeState(token));
        }
        engine.getTableNameRegistry().reconcile();
        Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
        Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
        Assert.assertEquals(0, engine.getDeltaTableCoordinator().beginSwitch(token));
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
    }

    private static void assertPending(TableToken token, long seqTxn) {
        Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
        Assert.assertFalse(engine.getDeltaTableCoordinator().isSwitchComplete(token, seqTxn));
        Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
        Assert.assertThrows(CairoException.class, () -> engine.getTableWriterAPI(token, "refused"));
    }

    private static void drainApplyOnly() {
        try (ApplyWal2TableJob walApplyJob = new ApplyWal2TableJob(engine, 0)) {
            walApplyJob.drain(0);
        }
    }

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
            long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            // Reproduce a crash after durable table activation (_txn = S) but before finishSwitch.
            try (TableWriter writer = engine.getWriter(token, "crash fixture")) {
                writer.commitSeqTxn(seqTxn);
            }
            engine.releaseAllWriters();
            // Simulate cold restart: clear notifications, release sequencers, reload registry (which resets
            // in-memory TableModeState to WalSegments because tables.d lacks FLAG_DELTA), reset tracker,
            // then invoke boot recovery scan.
            dropWalTxnNotifications();
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            engine.getTableSequencerAPI().updateWriterTxns(token, SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
            engine.getTableSequencerAPI().recoverPendingDeltaTableSwitches();
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            drainWalQueue();
            assertCompleted(token, seqTxn);
            Assert.assertEquals(1, hookCalls);
        });
    }

    private void testFailedBoundaryFlush(int journalPartSize) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, journalPartSize);
            TableToken token = createTable();
            if (configuration.getCommitMode() == CommitMode.ADAPTIVE) {
                skipFdatasyncCount = journalPartSize > 0 ? 2 : 1;
            } else {
                skipFdatasyncCount = 0;
            }
            failNextFdatasync = true;
            try {
                engine.getDeltaTableCoordinator().beginSwitch(token);
                Assert.fail("the boundary flush must fail");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected fdatasync failure");
            } finally {
                failNextFdatasync = false;
                skipFdatasyncCount = 0;
            }
            final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
            Assert.assertEquals(1, seqTxn);
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().getPackStartTxn(token));
            // Also verify cold boot recovery finds the pre-header-sync SWITCH tail without packStartTxn set.
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            engine.getTableSequencerAPI().recoverPendingDeltaTableSwitches();
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            drainWalQueue();
            assertCompleted(token, seqTxn);
            Assert.assertEquals("the boundary must be set before the table commits the switch", seqTxn + 1, switchCommitPackStartTxn);
            Assert.assertEquals(seqTxn + 1, engine.getTableSequencerAPI().getPackStartTxn(token));
        });
    }

    private void testFailedSwitchWrite(int journalPartSize) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, journalPartSize);
            TableToken token = createTable();
            failSwitchWriteOf = token;
            CairoException error = Assert.assertThrows(CairoException.class, () -> engine.getDeltaTableCoordinator().beginSwitch(token));
            TestUtils.assertContains(error.getFlyweightMessage(), "injected switch write failure");
            Assert.assertEquals("writes must be refused before the SWITCH is durable", new TableModeState.SwitchPending(1), modeDuringSwitchWrite);

            // No SWITCH was accepted, so the table goes on as a WAL table.
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(token));
            execute("INSERT INTO x VALUES ('a', '2020-01-01')");
            drainWalQueue();
            assertQuery("SELECT sym FROM x").expectSize().returns("sym\na\n");
            Assert.assertEquals(2, engine.getDeltaTableCoordinator().beginSwitch(token));
            Assert.assertEquals(new TableModeState.SwitchPending(2), engine.getTableModeState(token));
        });
    }

    private void testPendingSwitchSurvivesBoot(int journalPartSize) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, journalPartSize);
            TableToken token = createTable();
            long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            dropWalTxnNotifications();
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            engine.closeNameRegistry();
            engine.reloadTableNames(null);
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(token));

            // completeInit() restores the switch and leaves the sequencer open. Then load() reloads the registry.
            engine.getTableSequencerAPI().recoverPendingDeltaTableSwitches();
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            engine.load();
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
            Assert.assertThrows(CairoException.class, () -> execute("INSERT INTO x VALUES ('a', '2020-01-01')"));

            drainWalQueue();
            assertCompleted(token, seqTxn);
            engine.closeNameRegistry();
            engine.reloadTableNames(null);
            Assert.assertEquals("tables.d must carry the Delta flag", TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
        });
    }

    private void testPublicationFailure(String sourceName) throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createTable();
            long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            failurePath = sourceName;
            drainWalQueue();
            assertPending(token, seqTxn);
            failurePath = null;
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            Assert.assertTrue(engine.reloadTableNames());
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            engine.getTableSequencerAPI().recoverPendingDeltaTableSwitches();
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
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
            long seqTxn = engine.getDeltaTableCoordinator().beginSwitch(token);
            Assert.assertEquals(5, seqTxn);
            if (isProviderPending) {
                failProvider = true;
                drainWalQueue();
                assertPending(token, seqTxn);
            } else {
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
                Assert.assertTrue("the SWITCH part must survive",
                        configuration.getFilesFacade().exists(path.trimTo(rootLen).concat("2").$()));
            }
            engine.getTxnScoreboardPool().remove(token);
            Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
            Assert.assertEquals(new TableModeState.SwitchPending(seqTxn), engine.getTableModeState(token));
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
            Assert.assertEquals(0, engine.getDeltaTableCoordinator().beginSwitch(token));
        });
    }
}
