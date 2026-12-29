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
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.SequencerMetadata;
import io.questdb.cairo.wal.seq.TableSequencerImpl;
import io.questdb.cairo.wal.seq.TableTransactionLog;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class TableSequencerImplTest extends AbstractCairoTest {
    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_RECREATE_DISTRESSED_SEQUENCER_ATTEMPTS, Integer.MAX_VALUE);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCanReadStructureVersionV1() {
        testTableTransactionLogCanReadStructureVersion();
    }

    @Test
    public void testCanReadStructureVersionV2() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, rnd.nextInt(20) + 10);
        testTableTransactionLogCanReadStructureVersion();
    }

    @Test
    public void testCloseDroppedSequencerOutsideWriteLock() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE close_dropped (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("close_dropped");
            final var api = engine.getTableSequencerAPI();
            final var field = api.getClass().getDeclaredField("seqRegistry");
            field.setAccessible(true);
            @SuppressWarnings("unchecked") final var registry = (ConcurrentHashMap<TableSequencerImpl>) field.get(api);
            final TableSequencerImpl entry = registry.get(token.getDirName());
            // Leave a dropped entry in the pool: close() now takes its conditional checkClose path.
            // There is no other thread; production dropTable normally closes the entry itself.
            entry.dropTable();
            Assert.assertFalse(entry.isClosed());
            api.closeSequencer(token);
            Assert.assertTrue(entry.isClosed());
            Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
        });
    }

    @Test
    public void testConstructorWriteLockOwnershipBeforePublication() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean observed = new AtomicBoolean();
            final var listener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void tableCreated(TableToken token, long timestamp) {
                    observed.set(true);
                    Assert.assertThrows(AssertionError.class, () -> engine.getTableSequencerAPI().fdatasyncTxnLog(token));
                    // The table token is not registered until the constructor returns.
                    Assert.assertThrows(AssertionError.class, () -> engine.getWriterUnsafe(token, "constructor callback"));
                }
            });
            try {
                execute("CREATE TABLE ownership (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                Assert.assertTrue(observed.get());
                Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
            } finally {
                engine.setWalListener(listener);
            }
        });
    }

    @Test
    public void testCopyMetadataRace() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 100;
        int initialColumnCount = 2;

        runAddColumnRace(
                barrier, tableName, iterations, 1, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);

                        TableToken tableToken = engine.verifyTableName(tableName);
                        int metadataColumnCount;
                        do {
                            try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
                                Assert.assertEquals(metadata.getColumnCount() - initialColumnCount, metadata.getMetadataVersion());
                                metadataColumnCount = metadata.getColumnCount();
                            }
                        } while (metadataColumnCount < initialColumnCount + iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testGetCurrentWalId() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("int", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            TableToken tableToken = engine.verifyTableName(tableName);

            // Get initial current WAL ID (should be 0 - no WALs allocated yet)
            int currentWalId = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("initial WAL ID should be 0", 0, currentWalId);

            // Calling getCurrentWalId() multiple times should not increment
            int currentWalId2 = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should not increment", currentWalId, currentWalId2);

            // Now allocate a new WAL ID
            int nextWalId1 = engine.getTableSequencerAPI().getNextWalId(tableToken);
            Assert.assertEquals("first getNextWalId should return 1", 1, nextWalId1);

            // getCurrentWalId should now return the allocated ID
            currentWalId = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should return last allocated ID", nextWalId1, currentWalId);

            // Allocate another WAL ID
            int nextWalId2 = engine.getTableSequencerAPI().getNextWalId(tableToken);
            Assert.assertEquals("second getNextWalId should return 2", 2, nextWalId2);

            // getCurrentWalId should now return the new allocated ID
            currentWalId = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should return last allocated ID", nextWalId2, currentWalId);

            // Verify getCurrentWalId doesn't increment on multiple calls
            int currentWalId3 = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            int currentWalId4 = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should be stable", currentWalId3, currentWalId4);
            Assert.assertEquals("getCurrentWalId should still be 2", 2, currentWalId4);
        });
    }

    @Test
    public void testGetCursorDistressedSequencerRace() throws Exception {
        int readerCount = 2;
        CyclicBarrier barrier = new CyclicBarrier(readerCount + 1);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 50;

        AtomicInteger threadId = new AtomicInteger();

        runAddColumnRace(
                barrier, tableName, iterations, readerCount, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);
                        int threadIdValue = threadId.getAndIncrement();
                        long sv = 0;
                        TableToken tableToken = engine.verifyTableName(tableName);
                        do {
                            long sv2 = engine.getTableSequencerAPI().lastTxn(tableToken);
                            if (threadIdValue != 0) {
                                engine.getTableSequencerAPI().setDistressed(tableToken);
                                if (sv != sv2) {
                                    sv = sv2;
                                    LOG.info().$("destroyed sv ").$(sv).$();
                                }
                            } else {
                                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, 0)) {
                                    long transactions = 0;
                                    while (cursor.hasNext()) {
                                        transactions++;
                                    }
                                    Assert.assertTrue(transactions >= sv2);
                                }
                            }
                        } while (engine.getTableSequencerAPI().lastTxn(tableToken) < iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testGetTxnRace() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 100;

        runAddColumnRace(
                barrier, tableName, iterations, 1, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);
                        TableToken tableToken = engine.verifyTableName(tableName);
                        do {
                            engine.getTableSequencerAPI().lastTxn(tableToken);
                        } while (engine.getTableSequencerAPI().lastTxn(tableToken) < iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testOpenClosesTxnLogWhenItsSizeCannotBeReadV1() throws Exception {
        // V2 maps the log's header at a fixed size, so only V1 reads the size of the log it maps
        final AtomicBoolean isSizeCheckFailing = new AtomicBoolean();
        final AtomicLong txnLogFd = new AtomicLong(-1);
        final AtomicBoolean isTxnLogClosed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd > -1 && fd == txnLogFd.get()) {
                    isTxnLogClosed.set(true);
                }
                return super.close(fd);
            }

            @Override
            public long length(long fd) {
                if (fd > -1 && fd == txnLogFd.get()) {
                    throw CairoException.critical(5).put("Checking file size failed");
                }
                return super.length(fd);
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd > -1 && isSizeCheckFailing.get() && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME)) {
                    txnLogFd.set(fd);
                    isTxnLogClosed.set(false);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createWalTable(testName.getMethodName());
            engine.clear();

            isSizeCheckFailing.set(true);
            final CairoException ex = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getTableSequencerAPI().openSequencer(tableToken)
            );
            isSizeCheckFailing.set(false);
            TestUtils.assertContains(ex.getFlyweightMessage(), "Checking file size failed");
            Assert.assertTrue("the failed open must close the log it opened", isTxnLogClosed.get());
            txnLogFd.set(-1);

            addIntColumn(tableToken, "c1");
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[0]);
            assertMaxStructureVersion(tableToken, 1);
        });
    }

    @Test
    public void testOpenFailsClosedWhenSequencerMetaVersionIsUnsupportedV1() throws Exception {
        testOpenFailsClosedWhenSequencerMetaVersionIsUnsupported();
    }

    @Test
    public void testOpenFailsClosedWhenSequencerMetaVersionIsUnsupportedV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenFailsClosedWhenSequencerMetaVersionIsUnsupported();
    }

    @Test
    public void testOpenIgnoresUncommittedMetadataSidecarTailV1() throws Exception {
        testOpenIgnoresUncommittedMetadataSidecarTail();
    }

    @Test
    public void testOpenIgnoresUncommittedMetadataSidecarTailV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenIgnoresUncommittedMetadataSidecarTail();
    }

    @Test
    public void testOpenNeverRecreatesTxnLogPurgedMidOpenV1() throws Exception {
        testOpenNeverRecreatesTxnLogPurgedMidOpen();
    }

    @Test
    public void testOpenNeverRecreatesTxnLogPurgedMidOpenV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenNeverRecreatesTxnLogPurgedMidOpen();
    }

    @Test
    public void testOpenRebuildsCreateTimeCoveringIndexV1() throws Exception {
        testOpenRebuildsCreateTimeCoveringIndex();
    }

    @Test
    public void testOpenRebuildsCreateTimeCoveringIndexV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRebuildsCreateTimeCoveringIndex();
    }

    @Test
    public void testOpenRebuildsSequencerMetaAheadOfTxnLogV1() throws Exception {
        testOpenRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testOpenRebuildsSequencerMetaAheadOfTxnLogV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testOpenRebuildsUnreadableSequencerMetaV1() throws Exception {
        testOpenRebuildsUnreadableSequencerMeta();
    }

    @Test
    public void testOpenRebuildsUnreadableSequencerMetaV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRebuildsUnreadableSequencerMeta();
    }

    @Test
    public void testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamedV1() throws Exception {
        testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamed();
    }

    @Test
    public void testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamedV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamed();
    }

    @Test
    public void testOpenRepairsSequencerMetaBehindTxnLogV1() throws Exception {
        testOpenRepairsSequencerMetaBehindTxnLog();
    }

    @Test
    public void testOpenRepairsSequencerMetaBehindTxnLogV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRepairsSequencerMetaBehindTxnLog();
    }

    @Test
    public void testOpenSequencerAfterDropWithBrokenMetaTranslatesToTableDropped() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (i int, ts timestamp) timestamp(ts) partition by day WAL");
            TableToken staleToken = engine.verifyTableName(tableName);

            execute("drop table " + tableName);
            drainWalQueue();

            Assert.assertNull(
                    "test setup: dropped table reverse-map entry is still present",
                    engine.getTableTokenByDirName(staleToken.getDirName())
            );

            rewriteSequencerMetaSize(staleToken, 0);
            engine.clear();

            try {
                engine.getTableSequencerAPI().getNextWalId(staleToken);
                Assert.fail("Expected CairoException with isTableDropped()");
            } catch (CairoException ex) {
                Assert.assertTrue(
                        "Expected isTableDropped() but got errno=" + ex.getErrno()
                                + ", msg=" + ex.getFlyweightMessage(),
                        ex.isTableDropped()
                );
            }
        });
    }

    @Test
    public void testOpenSequencerAfterFullDropTranslatesEnoentToTableDropped() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (i int, ts timestamp) timestamp(ts) partition by day WAL");
            TableToken staleToken = engine.verifyTableName(tableName);

            execute("drop table " + tableName);
            drainWalQueue();

            try (WalPurgeJob job = new WalPurgeJob(
                    engine,
                    engine.getConfiguration().getFilesFacade(),
                    engine.getConfiguration().getMicrosecondClock())
            ) {
                //noinspection StatementWithEmptyBody
                while (job.run()) {
                }
            }

            Assert.assertNull(
                    "test setup: WalPurgeJob did not sweep the reverse-map entry",
                    engine.getTableTokenByDirName(staleToken.getDirName())
            );

            try {
                engine.getTableSequencerAPI().getNextWalId(staleToken);
                Assert.fail("Expected CairoException with isTableDropped()");
            } catch (CairoException ex) {
                Assert.assertTrue(
                        "Expected isTableDropped() but got errno=" + ex.getErrno()
                                + ", msg=" + ex.getFlyweightMessage(),
                        ex.isTableDropped()
                );
            }
        });
    }

    @Test
    public void testOpenSkipsCommittedRenameWhenRegistryStillHasOldNameV1() throws Exception {
        testOpenSkipsCommittedRenameWhenRegistryStillHasOldName();
    }

    @Test
    public void testOpenSkipsCommittedRenameWhenRegistryStillHasOldNameV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenSkipsCommittedRenameWhenRegistryStillHasOldName();
    }

    @Test
    public void testOpenSkipsRenameChainWhenRegistryHasFinalNameV1() throws Exception {
        testOpenSkipsRenameChainWhenRegistryHasFinalName();
    }

    @Test
    public void testOpenSkipsRenameChainWhenRegistryHasFinalNameV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenSkipsRenameChainWhenRegistryHasFinalName();
    }

    @Test
    public void testOpenSkipsStaleRenameBeforeLaterDurableRenameV1() throws Exception {
        testOpenSkipsStaleRenameBeforeLaterDurableRename();
    }

    @Test
    public void testOpenSkipsStaleRenameBeforeLaterDurableRenameV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenSkipsStaleRenameBeforeLaterDurableRename();
    }

    @Test
    public void testOpenTableSequencerMetadataWrapsBrokenMeta() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);
            addIntColumn(tableToken, "c1");
            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            try (Path path = new Path(); SequencerMetadata metadata = new SequencerMetadata(configuration, true)) {
                pathToSequencerPath(path, tableToken);
                CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> metadata.openTableSequencerMetadata(path, path.size(), tableToken)
                );
                Assert.assertTrue(ex.isSequencerMetadataOpenFailed());
                TestUtils.assertContains(ex.getFlyweightMessage(), "File is too small");
            }
        });
    }

    /**
     * A sequencer whose transaction log is gone cannot open, and neither the open nor the structure version read
     * brings the log back as an empty file: a read never changes which files exist.
     */
    @Test
    public void testOpenWithoutTxnLogNeverCreatesIt() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken tableToken = createWalTable(testName.getMethodName());
            engine.clear();
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
                Assert.assertTrue(ff.removeQuiet(path.$()));

                CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getTableSequencerAPI().getNextWalId(tableToken)
                );
                TestUtils.assertContains(ex.getFlyweightMessage(), "does not exist");
                Assert.assertFalse("the sequencer open must not create the log", ff.exists(path.$()));

                ex = Assert.assertThrows(
                        CairoException.class,
                        () -> TableTransactionLog.readMaxStructureVersion(ff, pathToSequencerPath(path, tableToken))
                );
                TestUtils.assertContains(ex.getFlyweightMessage(), "does not exist");
                pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
                Assert.assertFalse("the structure version read must not create the log", ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testReleaseAllContinuesPastSequencerCloseFailureAndRemovesClosedEntry() throws Exception {
        final AtomicBoolean isFirstTxnLogCloseFailing = new AtomicBoolean();
        final AtomicBoolean isSecondTxnLogCloseErrorFailing = new AtomicBoolean();
        final AtomicBoolean isV1FlushErrorFailing = new AtomicBoolean();
        final AtomicBoolean isCtorMetaOpenFailing = new AtomicBoolean();
        final AtomicBoolean isCtorCloseTxnLogFailing = new AtomicBoolean();
        final AtomicBoolean isCtorCloseTxnLogErrorFailing = new AtomicBoolean();
        final AtomicBoolean isDistressedAddEntryFailing = new AtomicBoolean();
        final AtomicBoolean isDistressedCloseFailing = new AtomicBoolean();
        final AtomicBoolean isMetaCloseFailing = new AtomicBoolean();
        final AtomicBoolean isConvertCloseFailing = new AtomicBoolean();
        final AtomicInteger invalidFdCloses = new AtomicInteger();
        final AtomicInteger metaTruncates = new AtomicInteger();
        final java.util.concurrent.ConcurrentHashMap<Long, String> openFds = new java.util.concurrent.ConcurrentHashMap<>();
        final AtomicReference<String> firstFailedDir = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd == -1 && isCalledFrom("SequencerMetadata.close")) {
                    invalidFdCloses.incrementAndGet();
                }
                final String path = openFds.remove(fd);
                final boolean isClosed = super.close(fd);
                if (path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isMetaCloseFailing.get() && isCalledFrom("SequencerMetadata.close")
                        && isMetaCloseFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected sequencer meta close failure");
                }
                if (path != null && path.endsWith(WalUtils.TXNLOG_FILE_NAME)) {
                    if (isFirstTxnLogCloseFailing.get() && isCalledFrom("TableSequencerImpl.closeLocked")
                            && isFirstTxnLogCloseFailing.compareAndSet(true, false)) {
                        firstFailedDir.set(path);
                        throw CairoException.critical(0).put("injected first sequencer txnlog close failure");
                    }
                    if (!isFirstTxnLogCloseFailing.get() && isSecondTxnLogCloseErrorFailing.get()
                            && isCalledFrom("TableSequencerImpl.closeLocked")
                            && !path.equals(firstFailedDir.get())
                            && isSecondTxnLogCloseErrorFailing.compareAndSet(true, false)) {
                        throw new CairoError("injected second sequencer txnlog close Error");
                    }
                    if (isCtorCloseTxnLogFailing.get() && isCalledFrom("TableSequencerImpl.closeLocked")
                            && isCtorCloseTxnLogFailing.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected ctor closeLocked txnlog failure");
                    }
                    if (isCtorCloseTxnLogErrorFailing.get() && isCalledFrom("TableSequencerImpl.closeLocked")
                            && isCtorCloseTxnLogErrorFailing.compareAndSet(true, false)) {
                        throw new CairoError("injected ctor closeLocked txnlog Error");
                    }
                    if (isDistressedCloseFailing.get() && isCalledFrom("TableSequencerImpl.close")
                            && isDistressedCloseFailing.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected distressed sequencer close failure");
                    }
                    if (isConvertCloseFailing.get() && isCalledFrom("TableSequencerAPI.prepareToConvertToNonWal")
                            && isConvertCloseFailing.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected prepareToConvertToNonWal close failure");
                    }
                }
                return isClosed;
            }

            @Override
            public boolean closeRemove(long fd, LPSZ path) {
                openFds.remove(fd);
                return super.closeRemove(fd, path);
            }

            @Override
            public void fdatasync(long fd) {
                if (isV1FlushErrorFailing.get() && isCalledFrom("TableTransactionLogV1.flushOnCleanClose")
                        && isV1FlushErrorFailing.compareAndSet(true, false)) {
                    throw new CairoError(CairoException.dataSyncFailureOfFd(this, fd, 5, "fdatasync", "injected V1 flushOnCleanClose Error"));
                }
                super.fdatasync(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (isCtorMetaOpenFailing.get() && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)
                        && isCalledFrom("TableSequencerImpl.<init>")
                        && isCtorMetaOpenFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(5).put("injected sequencer ctor meta open failure");
                }
                if (isDistressedAddEntryFailing.get() && isCalledFrom("TableSequencerImpl.nextTxn")
                        && isDistressedAddEntryFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(5).put("injected sequencer nextTxn failure");
                }
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                final String path = openFds.get(fd);
                if (path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("SequencerMetadata.close")) {
                    metaTruncates.incrementAndGet();
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            // Case 1: TableSequencerAPI.releaseAll() with two open V2 sequencers. First sequencer throws non-Error
            // CairoException closing _txnlog inside TableTransactionLogV2.close(), second throws CairoError.
            // releaseEntries() must finish closing both sequencers, remove both closed entries from seqRegistry,
            // promote CairoError with first exception suppressed, and leak zero fds or native memory.
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
            execute("CREATE TABLE seq_rel_a (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq_rel_b (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO seq_rel_a VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("ALTER TABLE seq_rel_a ADD COLUMN c INT");
            execute("INSERT INTO seq_rel_b VALUES (2, '2024-01-01T00:00:00.000000Z')");
            execute("ALTER TABLE seq_rel_b ADD COLUMN c INT");
            final TableToken tokenA = engine.verifyTableName("seq_rel_a");
            final TableToken tokenB = engine.verifyTableName("seq_rel_b");
            engine.releaseAllWalWriters();

            firstFailedDir.set(null);
            isFirstTxnLogCloseFailing.set(true);
            isSecondTxnLogCloseErrorFailing.set(true);
            try {
                engine.getTableSequencerAPI().releaseAll();
                Assert.fail("expected CairoError from TableSequencerAPI.releaseAll()");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected second sequencer txnlog close Error");
                Assert.assertEquals("first sequencer close failure must be suppressed under Error", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected first sequencer txnlog close failure");
                Assert.assertFalse("first sequencer close fault must have fired", isFirstTxnLogCloseFailing.get());
                Assert.assertFalse("second sequencer close fault must have fired", isSecondTxnLogCloseErrorFailing.get());
            } finally {
                isFirstTxnLogCloseFailing.set(false);
                isSecondTxnLogCloseErrorFailing.set(false);
            }
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked sequencer fd for seq_rel_a: " + openPath, openPath.contains(tokenA.getDirName()) && openPath.contains(WalUtils.SEQ_DIR));
                Assert.assertFalse("leaked sequencer fd for seq_rel_b: " + openPath, openPath.contains(tokenB.getDirName()) && openPath.contains(WalUtils.SEQ_DIR));
            }
            // Both closed entries must have been removed from seqRegistry (otherwise openSequencer spins forever).
            engine.getTableSequencerAPI().openSequencer(tokenA);
            engine.getTableSequencerAPI().openSequencer(tokenB);
            engine.getTableSequencerAPI().releaseAll();

            // Case 2: TableSequencerImpl.closeLocked() when V1 flushOnCleanClose() throws CairoError wrapping a
            // data-sync failure must fence SeqTxnTracker, close all sequencer resources, remove entry, and rethrow Error.
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 0);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            try {
                execute("CREATE TABLE seq_v1_flush (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO seq_v1_flush VALUES (1, '2024-01-01T00:00:00.000000Z')");
                final TableToken v1Token = engine.verifyTableName("seq_v1_flush");
                final SeqTxnTracker v1Tracker = engine.getTableSequencerAPI().getTxnTracker(v1Token);
                engine.releaseAllWalWriters();
                isV1FlushErrorFailing.set(true);
                try {
                    engine.getTableSequencerAPI().releaseAll();
                    Assert.fail("expected CairoError from V1 flushOnCleanClose()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected V1 flushOnCleanClose Error");
                    Assert.assertFalse("V1 flushOnCleanClose fault must have fired", isV1FlushErrorFailing.get());
                } finally {
                    isV1FlushErrorFailing.set(false);
                }
                Assert.assertTrue(
                        "V1 flushOnCleanClose Error must fence durable frontier",
                        v1Tracker.isDurableFrontierFenced()
                );
                for (String openPath : openFds.values()) {
                    Assert.assertFalse("leaked V1 sequencer fd: " + openPath, openPath.contains(v1Token.getDirName()) && openPath.contains(WalUtils.SEQ_DIR));
                }
                engine.getTableSequencerAPI().openSequencer(v1Token);
                engine.getTableSequencerAPI().releaseAll();
            } finally {
                node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            }

            // Case 3: TableSequencerImpl.<init> failing on _meta open when closeLocked() also throws:
            // (a) non-Error closeLocked failure must be suppressed under constructor exception;
            // (b) Error closeLocked failure must be promoted over non-Error constructor exception.
            isCtorMetaOpenFailing.set(true);
            isCtorCloseTxnLogFailing.set(true);
            try {
                engine.getTableSequencerAPI().openSequencer(tokenA);
                Assert.fail("expected CairoException from TableSequencerImpl.<init>");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected sequencer ctor meta open failure");
                Assert.assertEquals("closeLocked failure must be suppressed under ctor exception", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected ctor closeLocked txnlog failure");
            } finally {
                isCtorMetaOpenFailing.set(false);
                isCtorCloseTxnLogFailing.set(false);
            }
            isCtorMetaOpenFailing.set(true);
            isCtorCloseTxnLogErrorFailing.set(true);
            try {
                engine.getTableSequencerAPI().openSequencer(tokenA);
                Assert.fail("expected CairoError promoted from TableSequencerImpl.<init> closeLocked()");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected ctor closeLocked txnlog Error");
                Assert.assertEquals("non-Error ctor failure must be suppressed under closeLocked Error", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected sequencer ctor meta open failure");
            } finally {
                isCtorMetaOpenFailing.set(false);
                isCtorCloseTxnLogErrorFailing.set(false);
            }

            // Case 4: Distressed TableSequencerImpl.close() when checkClose() throws must still remove the closed
            // sequencer from seqRegistry so the next openSequencer succeeds without spinning.
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 1);
            execute("CREATE TABLE seq_distressed_close (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken distressedToken = engine.verifyTableName("seq_distressed_close");
            execute("INSERT INTO seq_distressed_close VALUES (1, '2024-01-01T00:00:00.000000Z')");
            isDistressedAddEntryFailing.set(true);
            isDistressedCloseFailing.set(true);
            try {
                execute("INSERT INTO seq_distressed_close VALUES (2, '2024-01-01T00:00:01.000000Z')");
                Assert.fail("expected CairoException from distressed sequencer close");
            } catch (CairoException expected) {
                Assert.assertFalse("distressed sequencer close fault must have fired", isDistressedCloseFailing.get());
            } finally {
                isDistressedAddEntryFailing.set(false);
                isDistressedCloseFailing.set(false);
                node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 0);
            }
            engine.getTableSequencerAPI().openSequencer(distressedToken);
            engine.getTableSequencerAPI().releaseAll();

            // Case 5: SequencerMetadata.close() on writable metadata where metaMem.close(false) throws must NOT
            // re-close the aliased roMetaMem (no second ff.close(-1) and no truncating close(true)).
            engine.getTableSequencerAPI().openSequencer(tokenA);
            invalidFdCloses.set(0);
            metaTruncates.set(0);
            isMetaCloseFailing.set(true);
            try {
                engine.getTableSequencerAPI().releaseAll();
                Assert.fail("expected CairoException from SequencerMetadata.close()");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected sequencer meta close failure");
                Assert.assertFalse("SequencerMetadata close fault must have fired", isMetaCloseFailing.get());
            } finally {
                isMetaCloseFailing.set(false);
            }
            Assert.assertEquals("aliased roMetaMem must not be re-closed with fd=-1", 0, invalidFdCloses.get());
            Assert.assertEquals("aliased roMetaMem must not invoke truncating close on _meta", 0, metaTruncates.get());

            // Case 6: TableSequencerAPI.prepareToConvertToNonWal() when checkClose() throws must still remove the
            // closed sequencer from seqRegistry so subsequent openSequencer succeeds without spinning.
            engine.getTableSequencerAPI().openSequencer(tokenB);
            isConvertCloseFailing.set(true);
            try {
                engine.getTableSequencerAPI().prepareToConvertToNonWal(tokenB);
                Assert.fail("expected CairoException from prepareToConvertToNonWal()");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected prepareToConvertToNonWal close failure");
                Assert.assertFalse("prepareToConvertToNonWal close fault must have fired", isConvertCloseFailing.get());
            } finally {
                isConvertCloseFailing.set(false);
            }
            engine.getTableSequencerAPI().openSequencer(tokenB);
            engine.getTableSequencerAPI().releaseAll();
        });
    }

    @Test
    public void testReloadFailureDoesNotOutlastItsCause() throws Exception {
        final AtomicBoolean isLogOpenFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRWExisting(LPSZ name) {
                return isLogOpenFailing.get() && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME) ? -1 : super.openRWExisting(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES (1, 1)");
            final TableToken tableToken = engine.verifyTableName("t");

            isLogOpenFailing.set(true);
            Assert.assertThrows(CairoException.class, () -> engine.getTableSequencerAPI().reload(tableToken));
            isLogOpenFailing.set(false);

            // The closed log is not used again.
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(tableToken));
            execute("INSERT INTO t VALUES (2, 2)");
            drainWalQueue();
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n1\n2\n");
        });
    }

    @Test
    public void testReloadRebuildsSequencerMetaAheadOfTxnLogV1() throws Exception {
        testReloadRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testReloadRebuildsSequencerMetaAheadOfTxnLogV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testReloadRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testTxnDistressedCursorRace() throws Exception {
        int readers = 3;
        CyclicBarrier barrier = new CyclicBarrier(readers + 1);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 100;

        runAddColumnRace(
                barrier, tableName, iterations, readers, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);
                        TableToken tableToken = engine.verifyTableName(tableName);
                        long lastTxn = 0;
                        do {
                            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, lastTxn)) {
                                while (cursor.hasNext()) {
                                    lastTxn = cursor.getTxn();
                                }
                            }
                        } while (engine.getTableSequencerAPI().lastTxn(tableToken) < iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testWalTableScanDoesNotWaitForCloseFlush() throws Exception {
        // NOSYNC commits leave the V1 log's hint behind its tail, so the clean close of the idle sequencer flushes
        // the log. The facade holds that flush, as a slow device would, inside the engine maintenance job's close.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        final Set<Long> txnLogFds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final AtomicBoolean isFlushHoldArmed = new AtomicBoolean();
        final CountDownLatch flushHeld = new CountDownLatch(1);
        final CountDownLatch releaseFlush = new CountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                txnLogFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public void fdatasync(long fd) {
                if (txnLogFds.contains(fd) && isFlushHoldArmed.compareAndSet(true, false)) {
                    flushHeld.countDown();
                    TestUtils.await(releaseFlush);
                }
                super.fdatasync(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME)) {
                    txnLogFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE idle_close (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO idle_close VALUES (1, '2024-01-01'), (2, '2024-01-02')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("idle_close");
            final long lastTxn = engine.getTableSequencerAPI().lastTxn(token);
            final AtomicLong scannedTxn = new AtomicLong(-1);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final CountDownLatch scanned = new CountDownLatch(1);
            // The engine maintenance job releases the idle sequencer.
            final Thread closer = new Thread(() -> {
                try {
                    engine.getTableSequencerAPI().releaseInactive();
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    flushHeld.countDown();
                    Path.clearThreadLocals();
                }
            });
            // CheckWalTransactionsJob and WalPurgeJob scan every WAL table this way.
            final Thread scanner = new Thread(() -> {
                try {
                    engine.getTableSequencerAPI().forAllWalTables(
                            new ObjHashSet<>(),
                            false,
                            (tableId, tableToken, txn) -> {
                                if (tableToken.equals(token)) {
                                    scannedTxn.set(txn);
                                }
                            }
                    );
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    scanned.countDown();
                    Path.clearThreadLocals();
                }
            });
            isFlushHoldArmed.set(true);
            closer.start();
            try {
                TestUtils.await(flushHeld);
                Assert.assertNull(failure.get());
                Assert.assertFalse("precondition: the close flushes the log", isFlushHoldArmed.get());
                scanner.start();
                final boolean isScanDone = scanned.await(10, TimeUnit.SECONDS);
                // A scanner still RUNNABLE here spins on the closed entry; WAITING or BLOCKED would mean it parks.
                Assert.assertTrue(
                        "the WAL table scan waits for a sequencer's close-time log flush [scanner="
                                + scanner.getState() + ']',
                        isScanDone
                );
            } finally {
                releaseFlush.countDown();
                closer.join();
                scanner.join();
            }
            Assert.assertNull(failure.get());
            Assert.assertEquals(lastTxn, scannedTxn.get());
        });
    }

    @Test
    public void testWriteLockOwnershipIsThreadLocal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE contested (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("contested");
            final CountDownLatch locked = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            final CountDownLatch flushing = new CountDownLatch(1);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final var listener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void dataTxnCommitted(TableToken table, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
                    locked.countDown();
                    TestUtils.await(release);
                }
            });
            final Thread commit = new Thread(() -> {
                try {
                    engine.execute("INSERT INTO contested VALUES (1, '2024-01-01')");
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    locked.countDown();
                    Path.clearThreadLocals();
                }
            });
            final Thread flush = new Thread(() -> {
                try {
                    Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
                    flushing.countDown();
                    engine.getTableSequencerAPI().fdatasyncTxnLog(token);
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    flushing.countDown();
                    Path.clearThreadLocals();
                }
            });
            try {
                commit.start();
                TestUtils.await(locked);
                Assert.assertNull(failure.get());
                flush.start();
                TestUtils.await(flushing);
                Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
            } finally {
                release.countDown();
                commit.join();
                flush.join();
                engine.setWalListener(listener);
            }
            Assert.assertNull(failure.get());
        });
    }

    private static boolean isCalledFrom(String classAndMethod) {
        final int dotIdx = classAndMethod.indexOf('.');
        final String classSuffix = dotIdx > 0 ? "." + classAndMethod.substring(0, dotIdx) : null;
        final String methodName = dotIdx > 0 ? classAndMethod.substring(dotIdx + 1) : classAndMethod;
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (methodName.equals(frame.getMethodName())
                    && (classSuffix == null || frame.getClassName().endsWith(classSuffix))) {
                return true;
            }
        }
        return false;
    }

    private void addIntColumn(TableToken tableToken, String columnName) {
        try (WalWriter ww = engine.getWalWriter(tableToken)) {
            addColumn(ww, columnName, ColumnType.INT);
        }
    }

    private void assertColumn(TableRecordMetadata metadata, String columnName, boolean exists) {
        int columnIndex = metadata.getColumnIndexQuiet(columnName);
        if (exists) {
            Assert.assertTrue("expected column to exist: " + columnName, columnIndex > -1);
        } else {
            Assert.assertEquals("expected column to be absent: " + columnName, -1, columnIndex);
        }
    }

    private void assertInitialSequencerMetadataCoveringIndexIncludes(TableToken tableToken, String indexedColumn, String coveringColumn) {
        try (Path path = new Path(); TableReaderMetadata metadata = new TableReaderMetadata(engine.getConfiguration())) {
            pathToSequencerFile(path, tableToken, WalUtils.INITIAL_META_FILE_NAME);
            metadata.loadMetadata(path.$());
            int indexedColumnIndex = metadata.getColumnIndexQuiet(indexedColumn);
            int coveringColumnIndex = metadata.getColumnIndexQuiet(coveringColumn);
            Assert.assertTrue("expected initial indexed column to exist: " + indexedColumn, indexedColumnIndex > -1);
            Assert.assertTrue("expected initial covering column to exist: " + coveringColumn, coveringColumnIndex > -1);

            IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
            Assert.assertNotNull("expected initial INCLUDE list to exist for column: " + indexedColumn, coveringIndices);
            Assert.assertTrue(
                    "expected initial INCLUDE list for " + indexedColumn + " to contain " + coveringColumn,
                    coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
            );
        }
    }

    private void assertMaxStructureVersion(TableToken tableToken, long expectedStructureVersion) {
        try (Path path = new Path()) {
            pathToSequencerPath(path, tableToken);
            Assert.assertEquals(
                    expectedStructureVersion,
                    TableTransactionLog.readMaxStructureVersion(engine.getConfiguration().getFilesFacade(), path)
            );
        }
    }

    private void assertSequencerCoveringIndexIncludes(TableToken tableToken, String indexedColumn, String coveringColumn) {
        try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
            int indexedColumnIndex = metadata.getColumnIndexQuiet(indexedColumn);
            int coveringColumnIndex = metadata.getColumnIndexQuiet(coveringColumn);
            Assert.assertTrue("expected indexed column to exist: " + indexedColumn, indexedColumnIndex > -1);
            Assert.assertTrue("expected covering column to exist: " + coveringColumn, coveringColumnIndex > -1);

            IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
            Assert.assertNotNull("expected INCLUDE list to exist for column: " + indexedColumn, coveringIndices);
            Assert.assertTrue(
                    "expected INCLUDE list for " + indexedColumn + " to contain " + coveringColumn,
                    coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
            );
        }
    }

    private void assertSequencerMetadata(TableToken tableToken, long expectedVersion, String[] presentColumns, String[] absentColumns) {
        try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
            Assert.assertEquals(expectedVersion, metadata.getMetadataVersion());
            for (int i = 0, n = presentColumns.length; i < n; i++) {
                assertColumn(metadata, presentColumns[i], true);
            }
            for (int i = 0, n = absentColumns.length; i < n; i++) {
                assertColumn(metadata, absentColumns[i], false);
            }
        }
    }

    private void assertSequencerTableName(TableToken tableToken, String expectedTableName) {
        try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
            Assert.assertEquals(expectedTableName, metadata.getTableToken().getTableName());
        }
    }

    private void assertTableCoveringIndexIncludes(String tableName, String indexedColumn, String coveringColumn) {
        try (TableReader reader = engine.getReader(tableName)) {
            TableRecordMetadata metadata = reader.getMetadata();
            int indexedColumnIndex = metadata.getColumnIndexQuiet(indexedColumn);
            int coveringColumnIndex = metadata.getColumnIndexQuiet(coveringColumn);
            Assert.assertTrue("expected indexed column to exist: " + indexedColumn, indexedColumnIndex > -1);
            Assert.assertTrue("expected covering column to exist: " + coveringColumn, coveringColumnIndex > -1);

            IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
            Assert.assertNotNull("expected table INCLUDE list to exist for column: " + indexedColumn, coveringIndices);
            Assert.assertTrue(
                    "expected table INCLUDE list for " + indexedColumn + " to contain " + coveringColumn,
                    coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
            );
        }
    }

    private void copySequencerFile(TableToken tableToken, CharSequence fromFileName, CharSequence toFileName) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path fromPath = new Path(); Path toPath = new Path()) {
            pathToSequencerFile(fromPath, tableToken, fromFileName);
            pathToSequencerFile(toPath, tableToken, toFileName);
            ff.removeQuiet(toPath.$());
            int result = ff.copy(fromPath.$(), toPath.$());
            Assert.assertTrue(
                    "could not copy sequencer file [from=" + fromPath + ", to=" + toPath + ", errno=" + Os.errno() + "]",
                    result >= 0
            );
        }
    }

    private TableToken createWalTable(String tableName) {
        TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                .col("int", ColumnType.INT)
                .timestamp("ts")
                .wal();
        return createTable(model);
    }

    private TableToken createWalTableWithCoveringIndex(String tableName) throws Exception {
        execute("create table " + tableName + " (" +
                "sym symbol index type posting include (price), " +
                "price double, " +
                "ts timestamp" +
                ") timestamp(ts) partition by hour WAL");
        return engine.verifyTableName(tableName);
    }

    private void pathToSequencerFile(Path path, TableToken tableToken, CharSequence fileName) {
        pathToSequencerPath(path, tableToken).concat(fileName);
    }

    private Path pathToSequencerPath(Path path, TableToken tableToken) {
        return path.of(configuration.getDbRoot()).concat(tableToken.getDirName()).concat(WalUtils.SEQ_DIR);
    }

    private TableToken renameTable(String fromTableName, String toTableName) {
        try (MemoryCMARW mem = Vm.getCMARWInstance()) {
            return engine.rename(
                    AllowAllSecurityContext.INSTANCE,
                    Path.getThreadLocal(""),
                    mem,
                    fromTableName,
                    Path.getThreadLocal2(""),
                    toTableName
            );
        }
    }

    private void rewriteSequencerMaxTxn(TableToken tableToken, long maxTxn) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW txnLogMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
            txnLogMem.smallFile(ff, path.$(), MemoryTag.MMAP_TX_LOG);
            txnLogMem.putLong(TableTransactionLogFile.MAX_TXN_OFFSET_64, maxTxn);
            txnLogMem.sync(false);
        }
    }

    private void rewriteSequencerMetaSize(TableToken tableToken, int size) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW metaMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, TableUtils.META_FILE_NAME);
            metaMem.smallFile(ff, path.$(), MemoryTag.MMAP_SEQUENCER_METADATA);
            metaMem.putInt(0, size);
            metaMem.sync(false);
        }
    }

    private void rewriteSequencerMetaWalVersion(TableToken tableToken, int walVersion) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW metaMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, TableUtils.META_FILE_NAME);
            metaMem.smallFile(ff, path.$(), MemoryTag.MMAP_SEQUENCER_METADATA);
            metaMem.putInt(WalUtils.SEQ_META_OFFSET_WAL_VERSION, walVersion);
            metaMem.sync(false);
        }
    }

    private void rewriteSequencerMetadataIndexOffset(TableToken tableToken, long structureVersion, long offset) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW metaIndexMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME_META_INX);
            metaIndexMem.smallFile(ff, path.$(), MemoryTag.MMAP_TX_LOG);
            metaIndexMem.putLong(structureVersion * Long.BYTES, offset);
            metaIndexMem.sync(false);
        }
    }

    private void runAddColumnRace(CyclicBarrier barrier, String tableName, int iterations, int readerThreads, AtomicReference<Throwable> exception, Runnable runnable) throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("int", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);
            ObjList<Thread> readerThreadList = new ObjList<>();
            for (int i = 0; i < readerThreads; i++) {
                Thread t = new Thread(runnable);
                readerThreadList.add(t);
                t.start();
            }

            runColumnAdd(barrier, tableName, exception, iterations);

            for (int i = 0; i < readerThreads; i++) {
                readerThreadList.get(i).join();
            }

            if (exception.get() != null) {
                throw new AssertionError(exception.get());
            }
        });
    }

    private void runColumnAdd(CyclicBarrier barrier, String tableName, AtomicReference<Throwable> exception, int iterations) {
        try (WalWriter ww = engine.getWalWriter(engine.verifyTableName(tableName))) {
            TestUtils.await(barrier);

            for (int i = 0; i < iterations; i++) {
                addColumn(ww, "newCol" + i, ColumnType.INT);
                if (exception.get() != null) {
                    break;
                }
            }
        } catch (Throwable e) {
            exception.set(e);
        }
    }

    private void testOpenFailsClosedWhenSequencerMetaVersionIsUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            engine.clear();
            rewriteSequencerMetaWalVersion(tableToken, WalUtils.WAL_FORMAT_VERSION + 1);

            try {
                engine.getTableSequencerAPI().openSequencer(tableToken);
                Assert.fail("Expected sequencer open to fail");
            } catch (CairoException ex) {
                Assert.assertTrue(ex.isMetadataVersionMismatch());
                TestUtils.assertContains(
                        ex.getFlyweightMessage(),
                        "metadata version does not match runtime version"
                );
            }
        });
    }

    private void testOpenIgnoresUncommittedMetadataSidecarTail() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);
            String snapshotFileName = TableUtils.META_FILE_NAME + ".v1";

            addIntColumn(tableToken, "c1");
            engine.clear();
            copySequencerFile(tableToken, TableUtils.META_FILE_NAME, snapshotFileName);

            addIntColumn(tableToken, "c2");
            engine.clear();
            copySequencerFile(tableToken, snapshotFileName, TableUtils.META_FILE_NAME);
            rewriteSequencerMaxTxn(tableToken, 1);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[]{"c2"});

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c3"}, new String[]{"c2"});
            assertMaxStructureVersion(tableToken, 2);
        });
    }

    /**
     * A purge that removes the transaction log while a sequencer opens it, after the open has read the log's
     * version and before it maps the log, leaves the log missing. An open that brought it back would leave a
     * zero-filled log that reads as a valid, empty one.
     */
    private void testOpenNeverRecreatesTxnLogPurgedMidOpen() throws Exception {
        final AtomicReference<String> txnLogPath = new AtomicReference<>();
        final AtomicBoolean isPurgeArmed = new AtomicBoolean();
        final AtomicBoolean isPurged = new AtomicBoolean();
        final AtomicLong versionReadFd = new AtomicLong(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean isClosed = super.close(fd);
                if (fd > -1 && versionReadFd.compareAndSet(fd, -1)) {
                    try (Path path = new Path()) {
                        isPurged.set(super.removeQuiet(path.of(txnLogPath.get()).$()));
                    }
                }
                return isClosed;
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME) && isPurgeArmed.compareAndSet(true, false)) {
                    versionReadFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createWalTable(testName.getMethodName());
            engine.clear();
            try (Path path = new Path()) {
                pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
                txnLogPath.set(path.toString());
                isPurgeArmed.set(true);

                final CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getTableSequencerAPI().openSequencer(tableToken)
                );
                Assert.assertTrue("precondition: the log was removed inside the open", isPurged.get());
                TestUtils.assertContains(ex.getFlyweightMessage(), "does not exist");
                Assert.assertFalse("the sequencer open must not recreate the purged log", ff.exists(path.$()));
            }
        });
    }

    private void testOpenRebuildsCreateTimeCoveringIndex() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTableWithCoveringIndex(tableName);
            assertTableCoveringIndexIncludes(tableName, "sym", "price");
            assertInitialSequencerMetadataCoveringIndexIncludes(tableToken, "sym", "price");

            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 0, new String[]{"sym", "price"}, new String[0]);
            assertSequencerCoveringIndexIncludes(tableToken, "sym", "price");

            addIntColumn(tableToken, "c1");
            assertSequencerMetadata(tableToken, 1, new String[]{"sym", "price", "c1"}, new String[0]);
            assertSequencerCoveringIndexIncludes(tableToken, "sym", "price");
            assertMaxStructureVersion(tableToken, 1);
        });
    }

    private void testOpenRebuildsSequencerMetaAheadOfTxnLog() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            addIntColumn(tableToken, "c2");
            engine.clear();
            rewriteSequencerMaxTxn(tableToken, 1);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[]{"c2"});

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c3"}, new String[]{"c2"});
            assertMaxStructureVersion(tableToken, 2);
        });
    }

    private void testOpenRebuildsUnreadableSequencerMeta() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            addIntColumn(tableToken, "c2");
            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c2"}, new String[0]);

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 3, new String[]{"c1", "c2", "c3"}, new String[0]);
            assertMaxStructureVersion(tableToken, 3);
        });
    }

    private void testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamed() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = tableName + "_new";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            TableToken renamedTableToken = renameTable(tableName, newTableName);
            engine.clear();
            rewriteSequencerMetaSize(renamedTableToken, 0);

            engine.getTableSequencerAPI().openSequencer(renamedTableToken);
            engine.clear();
            Assert.assertNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNotNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(renamedTableToken, newTableName);
            assertSequencerMetadata(renamedTableToken, 2, new String[]{"c1"}, new String[0]);

            addIntColumn(renamedTableToken, "c2");
            assertSequencerMetadata(renamedTableToken, 3, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(renamedTableToken, 3);
        });
    }

    private void testOpenRepairsSequencerMetaBehindTxnLog() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);
            String snapshotFileName = TableUtils.META_FILE_NAME + ".v1";

            addIntColumn(tableToken, "c1");
            engine.clear();
            copySequencerFile(tableToken, TableUtils.META_FILE_NAME, snapshotFileName);

            addIntColumn(tableToken, "c2");
            engine.clear();
            copySequencerFile(tableToken, snapshotFileName, TableUtils.META_FILE_NAME);
            // If recovery rebuilt from version 0, this missing historical sidecar would fail the open.
            rewriteSequencerMetadataIndexOffset(tableToken, 0, -1);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c2"}, new String[0]);

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 3, new String[]{"c1", "c2", "c3"}, new String[0]);
            assertMaxStructureVersion(tableToken, 3);
        });
    }

    private void testOpenSkipsCommittedRenameWhenRegistryStillHasOldName() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = tableName + "_new";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            try (WalWriter ww = engine.getWalWriter(tableToken)) {
                ww.renameTable(tableName, newTableName, AllowAllSecurityContext.INSTANCE);
            }
            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            Assert.assertNotNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(tableToken, tableName);
            assertSequencerMetadata(tableToken, 2, new String[]{"c1"}, new String[0]);

            addIntColumn(tableToken, "c2");
            assertSequencerMetadata(tableToken, 3, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(tableToken, 3);
        });
    }

    private void testOpenSkipsRenameChainWhenRegistryHasFinalName() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String intermediateTableName = tableName + "_b";
            String newTableName = tableName + "_c";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            renameTable(tableName, intermediateTableName);
            TableToken renamedTableToken = renameTable(intermediateTableName, newTableName);
            engine.clear();
            rewriteSequencerMetaSize(renamedTableToken, 0);

            engine.getTableSequencerAPI().openSequencer(renamedTableToken);
            engine.clear();
            Assert.assertNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNull(engine.getTableTokenIfExists(intermediateTableName));
            Assert.assertNotNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(renamedTableToken, newTableName);
            assertSequencerMetadata(renamedTableToken, 3, new String[]{"c1"}, new String[0]);

            addIntColumn(renamedTableToken, "c2");
            assertSequencerMetadata(renamedTableToken, 4, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(renamedTableToken, 4);
        });
    }

    private void testOpenSkipsStaleRenameBeforeLaterDurableRename() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String abandonedTableName = tableName + "_b";
            String newTableName = tableName + "_c";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            try (WalWriter ww = engine.getWalWriter(tableToken)) {
                ww.renameTable(tableName, abandonedTableName, AllowAllSecurityContext.INSTANCE);
            }
            engine.clear();
            TableToken renamedTableToken = renameTable(tableName, newTableName);
            engine.clear();
            rewriteSequencerMetaSize(renamedTableToken, 0);

            engine.getTableSequencerAPI().openSequencer(renamedTableToken);
            engine.clear();
            Assert.assertNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNull(engine.getTableTokenIfExists(abandonedTableName));
            Assert.assertNotNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(renamedTableToken, newTableName);
            assertSequencerMetadata(renamedTableToken, 3, new String[]{"c1"}, new String[0]);

            addIntColumn(renamedTableToken, "c2");
            assertSequencerMetadata(renamedTableToken, 4, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(renamedTableToken, 4);
        });
    }

    private void testReloadRebuildsSequencerMetaAheadOfTxnLog() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            addIntColumn(tableToken, "c2");
            rewriteSequencerMaxTxn(tableToken, 1);

            engine.getTableSequencerAPI().reload(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[]{"c2"});

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c3"}, new String[]{"c2"});
            assertMaxStructureVersion(tableToken, 2);
        });
    }

    private void testTableTransactionLogCanReadStructureVersion() {
        final String tableName = testName.getMethodName();
        int iterations = 100;

        TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                .col("int", ColumnType.INT)
                .timestamp("ts")
                .wal();
        createTable(model);

        TableToken tableToken = engine.verifyTableName(tableName);
        try (
                Path path = new Path();
                WalWriter ww = engine.getWalWriter(tableToken)
        ) {

            path.concat(engine.getConfiguration().getDbRoot()).concat(ww.getTableToken()).concat(WalUtils.SEQ_DIR);
            for (int i = 0; i < iterations; i++) {
                addColumn(ww, "newCol" + i, ColumnType.INT);
                try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
                    Assert.assertEquals(i + 1, metadata.getMetadataVersion());
                    long seqMeta = TableTransactionLog.readMaxStructureVersion(engine.getConfiguration().getFilesFacade(), path);
                    Assert.assertEquals(metadata.getMetadataVersion(), seqMeta);
                }
            }
        }
    }
}
