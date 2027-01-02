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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.ServerMain;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.DefaultLifecycleManager;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PostingSealPurgeJob;
import io.questdb.cairo.TableFlagResolver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.frm.file.ContiguousFileIndexedFrameColumn;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.pool.WalWriterPool;
import io.questdb.cairo.pool.WriterPool;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.mp.Job;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.Sequence;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.ColumnPurgeTask;
import io.questdb.tasks.PostingSealPurgeTask;
import io.questdb.tasks.TelemetryTask;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.wal.ReplicaSkipAnchorTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.nio.file.Paths;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

import static io.questdb.cairo.TableUtils.TABLE_EXISTS;
import static io.questdb.cairo.TableUtils.TABLE_RESERVED;
import static io.questdb.test.tools.TestUtils.assertDurabilityPoisoned;
import static org.junit.Assert.*;

public class CairoEngineTest extends AbstractCairoTest {

    private static Path otherPath;
    private static Path path;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.setUpStatic();
        otherPath = new Path();
        path = new Path();
    }

    @AfterClass
    public static void tearDownStatic() {
        otherPath = Misc.free(otherPath);
        path = Misc.free(path);
        AbstractCairoTest.tearDownStatic();
    }

    @Test
    public void testDataSyncFailurePoisonsEngineAndFirstFailureWins() throws Exception {
        // The engine stops on a failed flush only in a mode that promises durability.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            final AtomicReference<CairoEngine.DurabilityFailure> observed = new AtomicReference<>();
            try (CairoEngine testEngine = new CairoEngine(configuration)) {
                testEngine.setDurabilityFailureHandler(observed::set);

                CairoException first = CairoException.dataSyncFailureCarry(5, "fdatasync").put("injected data sync failure");
                try {
                    testEngine.handleDataSyncFailure(first);
                    Assert.fail();
                } catch (CairoError expected) {
                    Assert.assertSame(first, expected.getCause());
                }

                Assert.assertTrue(testEngine.isDurabilityFailed());
                Assert.assertEquals("fdatasync", observed.get().getOperation());
                Assert.assertEquals(5, observed.get().getErrno());
                Assert.assertFalse(testEngine.getDurableAckRegistry().isEnabled());

                try {
                    testEngine.handleDataSyncFailure(CairoException.dataSyncFailureCarry(28, "fsync"));
                    Assert.fail();
                } catch (CairoError expected) {
                    // first failure remains authoritative and callback is not invoked again
                }
                Assert.assertEquals(5, testEngine.getDurabilityFailure().getErrno());
                Assert.assertEquals("fdatasync", observed.get().getOperation());

                try {
                    testEngine.getWriterUnsafe(null, "poisoned-test");
                    Assert.fail();
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getMessage(), "engine is poisoned");
                }
            }
        });
    }

    @Test
    public void testDataSyncFailureStopsOnlyTheEngineWhoseRootHoldsTheFile() throws Exception {
        // Two engines on one facade object: the path the OS gives for the failed file picks the engine whose root
        // holds it. A failure of no file stops every engine on the facade, so that no stop is lost.
        Assume.assumeTrue(Files.isPathLookupSupported());
        assertMemoryLeak(() -> {
            final FilesFacade ff = new FilesFacadeImpl();
            final File rootA = new File(temp.newFolder(), "db");
            final File rootB = new File(temp.newFolder(), "db");
            Assert.assertTrue(rootA.mkdir());
            Assert.assertTrue(rootB.mkdir());
            try (
                    CairoEngine engineA = new CairoEngine(syncConfiguration(rootA, ff));
                    CairoEngine engineB = new CairoEngine(syncConfiguration(rootB, ff))
            ) {
                assertFailedFlushOfFileStopsOnly(ff, rootA, engineA, engineB);
                assertFailedFlushOfFileStopsOnly(ff, rootB, engineB, engineA);

                CairoException.dataSyncFailureOfFd(ff, -1, 5, "fdatasync", "injected");
                Assert.assertTrue(engineA.isDurabilityFailed());
                Assert.assertTrue(engineB.isDurabilityFailed());
            }
        });
    }

    @Test
    public void testDurabilityPoisoningRefusesDirectWriterAndPoolAcquires() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_wal_fresh (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE t_cached (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE t_held (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE t_crashed (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("INSERT INTO t_crashed VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            final TableToken walToken = engine.verifyTableName("t_wal");
            final TableToken walFreshToken = engine.verifyTableName("t_wal_fresh");
            final TableToken nonWalToken = engine.verifyTableName("t_nonwal");
            final TableToken cachedToken = engine.verifyTableName("t_cached");
            final TableToken heldToken = engine.verifyTableName("t_held");
            final TableToken crashedToken = engine.verifyTableName("t_crashed");
            RecoveryCoordinatorTest.crashMetaSwap(crashedToken, false);
            Assert.assertFalse(isPresentInTableDir(crashedToken, TableUtils.META_FILE_NAME));
            Assert.assertTrue(isPresentInTableDir(crashedToken, TableUtils.META_PREV_FILE_NAME));

            final AlterOperation heldCmd = new AlterOperationBuilder()
                    .ofDropColumn(0, heldToken, heldToken.getTableId())
                    .build();
            final AtomicInteger sinkCalls = new AtomicInteger();

            try (
                    WriterPool directWriterPool = new WriterPool(configuration, engine, engine.getRecentWriteTracker());
                    WalWriterPool directWalPool = new WalWriterPool(configuration, engine)
            ) {
                // Warm cached entries in both pools before poisoning to cover the cached-entry path as well.
                try (TableWriter cached = directWriterPool.get(cachedToken, "warm")) {
                    Assert.assertNotNull(cached);
                }
                try (WalWriter cachedWal = directWalPool.get(walToken)) {
                    Assert.assertNotNull(cachedWal);
                }
                Assert.assertEquals(1, directWalPool.entries().size());

                final int walDirsBefore = ReplicaSkipAnchorTest.countWalDirs(walToken);
                try (TableWriter held = directWriterPool.get(heldToken, "pre-poison-hold")) {
                    Assert.assertNotNull(held);
                    final CairoError poisoned = engine.poisonOnDataSyncFailure(
                            CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                    );
                    Assert.assertNotNull(poisoned);
                    try {
                        // Direct WriterPool: uncached get, cached get, and both publish overloads on a held writer.
                        TestUtils.assertDurabilityPoisoned(() -> directWriterPool.get(nonWalToken, "test"));
                        TestUtils.assertDurabilityPoisoned(() -> directWriterPool.get(cachedToken, "test"));
                        TestUtils.assertDurabilityPoisoned(() -> directWriterPool.getWriterOrPublishCommand(heldToken, "test", heldCmd));
                        TestUtils.assertDurabilityPoisoned(() -> directWriterPool.getWriterOrPublishCommand(
                                heldToken,
                                "test",
                                heldCmd,
                                id -> sinkCalls.incrementAndGet()
                        ));
                        Assert.assertEquals(0, sinkCalls.get());

                        // Direct WalWriterPool: cached and uncached acquires must refuse without allocating entries.
                        TestUtils.assertDurabilityPoisoned(() -> directWalPool.get(walToken));
                        TestUtils.assertDurabilityPoisoned(() -> directWalPool.get(walFreshToken));
                        Assert.assertEquals(1, directWalPool.entries().size());

                        // Direct TableWriter construction must fail before repairing _meta on disk and must
                        // never pass a negative lockFd (such as the uninitialized -2 sentinel) to ff.close().
                        final AtomicInteger negativeFdCloses = new AtomicInteger();
                        final FilesFacade prevFf = AbstractCairoTest.ff;
                        AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                            @Override
                            public boolean close(long fd) {
                                if (fd < 0) {
                                    negativeFdCloses.incrementAndGet();
                                }
                                return super.close(fd);
                            }
                        };
                        try {
                            TestUtils.assertDurabilityPoisoned(() -> new TableWriter(
                                    configuration,
                                    crashedToken,
                                    engine.getMessageBus(),
                                    null,
                                    true,
                                    DefaultLifecycleManager.INSTANCE,
                                    configuration.getDbRoot(),
                                    engine.getDdlListener(crashedToken),
                                    engine
                            ));
                        } finally {
                            AbstractCairoTest.ff = prevFf;
                        }
                        Assert.assertEquals(0, negativeFdCloses.get());
                        Assert.assertFalse(isPresentInTableDir(crashedToken, TableUtils.META_FILE_NAME));
                        Assert.assertTrue(isPresentInTableDir(crashedToken, TableUtils.META_PREV_FILE_NAME));

                        // Direct WalWriter construction must fail before allocating a WAL directory.
                        TestUtils.assertDurabilityPoisoned(() -> new WalWriter(
                                configuration,
                                walToken,
                                engine.getTableSequencerAPI(),
                                engine.getDdlListener(walToken),
                                DefaultWalDirectoryPolicy.INSTANCE,
                                engine.getWalLocker(),
                                engine.getRecentWriteTracker(),
                                engine.getTelemetryWal()
                        ));
                        Assert.assertEquals(walDirsBefore, ReplicaSkipAnchorTest.countWalDirs(walToken));
                    } finally {
                        engine.resetDurabilityFailure();
                    }
                }
            }
        });
    }

    @Test
    public void testDurabilityPoisoningRefusesTableRepairOnMetaSwapCrash() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_repair (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_repair VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE t_intact (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_intact VALUES (10, '2024-01-01T00:00:00.000000Z')");

            final TableToken repairToken = engine.verifyTableName("t_repair");
            final TableToken intactToken = engine.verifyTableName("t_intact");
            RecoveryCoordinatorTest.crashMetaSwap(repairToken, false);
            Assert.assertFalse(isPresentInTableDir(repairToken, TableUtils.META_FILE_NAME));
            Assert.assertTrue(isPresentInTableDir(repairToken, TableUtils.META_PREV_FILE_NAME));

            spinLockTimeout = 1;
            final CairoError poisoned = engine.poisonOnDataSyncFailure(
                    CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
            );
            Assert.assertNotNull(poisoned);
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                TestUtils.assertDurabilityPoisoned(() -> engine.getReaderWithRepair(repairToken));
                TestUtils.assertDurabilityPoisoned(() -> engine.getTableMetadata(repairToken));
                TestUtils.assertDurabilityPoisoned(() -> engine.getTableMetadata(repairToken, TableUtils.ANY_TABLE_VERSION));
                capture.drain();
                capture.assertNotLogged("starting table repair");
                Assert.assertFalse(isPresentInTableDir(repairToken, TableUtils.META_FILE_NAME));
                Assert.assertTrue(isPresentInTableDir(repairToken, TableUtils.META_PREV_FILE_NAME));
                Assert.assertEquals(0, engine.getBusyWriterCount());

                // Intact tables that need no repair remain readable while poisoned.
                Assert.assertEquals("a:INT, ts:TIMESTAMP", TableOpen.GET_READER_WITH_REPAIR.readColumns(engine, intactToken));
                Assert.assertEquals("a:INT, ts:TIMESTAMP", TableOpen.GET_TABLE_METADATA.readColumns(engine, intactToken));
            } finally {
                capture.stop();
                engine.resetDurabilityFailure();
            }

            // Positive control after reset: repair restores _meta and serves the committed rows.
            Assert.assertEquals("a:INT, ts:TIMESTAMP", TableOpen.GET_READER_WITH_REPAIR.readColumns(engine, repairToken));
            Assert.assertTrue(isPresentInTableDir(repairToken, TableUtils.META_FILE_NAME));
            Assert.assertFalse(isPresentInTableDir(repairToken, TableUtils.META_PREV_FILE_NAME));
            assertQuery("t_repair")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-02T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDurabilityPoisoningRefusesTornTxnAndCvRepairOnGetReader() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            // 1. Non-WAL table with torn _txn live area
            execute("CREATE TABLE t_txn (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_txn VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO t_txn VALUES (2, '2024-01-02T00:00:00.000000Z')");
            final TableToken txnToken = engine.verifyTableName("t_txn");

            // 2. Non-WAL table with _cv behind _txn (torn _cv path)
            execute("CREATE TABLE t_cv_nonwal (a INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_cv_nonwal VALUES (1, 10, '2024-01-01T00:00:00.000000Z')");
            final TableToken cvNonWalToken = engine.verifyTableName("t_cv_nonwal");
            engine.clear();
            final java.nio.file.Path cvNonWalPath = Paths.get(
                    configuration.getDbRoot().toString(),
                    cvNonWalToken.getDirName(),
                    TableUtils.COLUMN_VERSION_FILE_NAME
            );
            final byte[] cvNonWalBefore = java.nio.file.Files.readAllBytes(cvNonWalPath);
            try (TableReader ignored = engine.getReader(cvNonWalToken)) {
                execute("UPDATE t_cv_nonwal SET c = 20");
            }

            // 3. WAL table with _cv behind _txn (torn _cv + notifyWalTxnCommitted path)
            execute("CREATE TABLE t_cv_wal (a INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_cv_wal VALUES (1, 10, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            final TableToken cvWalToken = engine.verifyTableName("t_cv_wal");
            engine.clear();
            final java.nio.file.Path cvWalPath = Paths.get(
                    configuration.getDbRoot().toString(),
                    cvWalToken.getDirName(),
                    TableUtils.COLUMN_VERSION_FILE_NAME
            );
            final byte[] cvWalBefore = java.nio.file.Files.readAllBytes(cvWalPath);
            try (TableReader ignored = engine.getReader(cvWalToken)) {
                execute("UPDATE t_cv_wal SET c = 20");
                drainWalQueue();
            }

            // Release all pooled readers/writers, then install torn _txn and stale _cv files on disk.
            engine.clear();
            TableReadFailTest.tearLiveTxnArea(txnToken);
            java.nio.file.Files.write(cvNonWalPath, cvNonWalBefore);
            java.nio.file.Files.write(cvWalPath, cvWalBefore);

            final java.nio.file.Path txnFilePath = Paths.get(
                    configuration.getDbRoot().toString(),
                    txnToken.getDirName(),
                    TableUtils.TXN_FILE_NAME
            );
            final byte[] tornTxnSnapshot = java.nio.file.Files.readAllBytes(txnFilePath);
            final long walNotifyCursorBefore = engine.getMessageBus().getWalTxnNotificationPubSequence().current();

            final CairoError poisoned = engine.poisonOnDataSyncFailure(
                    CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
            );
            Assert.assertNotNull(poisoned);
            try {
                TestUtils.assertDurabilityPoisoned(() -> engine.getReader(txnToken));
                TestUtils.assertDurabilityPoisoned(() -> engine.getReader("t_txn"));
                TestUtils.assertDurabilityPoisoned(() -> engine.getReader(txnToken, null));
                TestUtils.assertDurabilityPoisoned(() -> engine.getReader(txnToken, TableUtils.ANY_TABLE_VERSION, null));
                TestUtils.assertDurabilityPoisoned(() -> engine.getReader(cvNonWalToken));
                TestUtils.assertDurabilityPoisoned(() -> engine.getReader(cvWalToken));

                // Torn files stay unmodified and poisoned WAL torn-_cv read does not notify WAL apply.
                Assert.assertArrayEquals(tornTxnSnapshot, java.nio.file.Files.readAllBytes(txnFilePath));
                Assert.assertArrayEquals(cvNonWalBefore, java.nio.file.Files.readAllBytes(cvNonWalPath));
                Assert.assertArrayEquals(cvWalBefore, java.nio.file.Files.readAllBytes(cvWalPath));
                Assert.assertEquals(
                        walNotifyCursorBefore,
                        engine.getMessageBus().getWalTxnNotificationPubSequence().current()
                );
                Assert.assertEquals(0, engine.getBusyWriterCount());
            } finally {
                engine.resetDurabilityFailure();
            }

            // Positive control after reset: each table repairs on read and WAL torn-_cv notifies WAL apply.
            try (TableReader r = engine.getReader(txnToken)) {
                Assert.assertEquals(1L, r.size());
            }
            try (TableReader r = engine.getReader(cvNonWalToken)) {
                Assert.assertEquals(1L, r.size());
            }
            try (TableReader r = engine.getReader(cvWalToken)) {
                Assert.assertEquals(1L, r.size());
            }
            Assert.assertTrue(
                    engine.getMessageBus().getWalTxnNotificationPubSequence().current() > walNotifyCursorBefore
            );
        });
    }

    @Test
    public void testColumnAndPostingSealPurgeJobCloseFreesResourcesWhenWriterCloseThrows() throws Exception {
        // When ColumnPurgeJob.close() or PostingSealPurgeJob.close() hits fatal msync EIO closing
        // its TableWriter under SYNC, it must still free its operator, sqlExecutionContext, and
        // taskPool without leaking native memory.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failPurgeCloseMsync = new AtomicBoolean();
        final AtomicBoolean msyncFired = new AtomicBoolean();
        final FilesFacade customFf = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async
                        && StackWalker.getInstance().walk(s -> s.anyMatch(f -> "freeColumns".equals(f.getMethodName())))
                        && failPurgeCloseMsync.compareAndSet(true, false)) {
                    msyncFired.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected purge job close msync EIO");
                }
                super.msync(addr, len, async);
            }
        };
        try {
            assertMemoryLeak(customFf, () -> {
                execute("CREATE TABLE t_purge_target (c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                final TableToken targetToken = engine.verifyTableName("t_purge_target");

                // Case 1: ColumnPurgeJob.close() throws CairoError on writer close, still frees operator/context/pool.
                final ColumnPurgeJob colJob = new ColumnPurgeJob(engine);
                final Sequence colPubSeq = engine.getMessageBus().getColumnPurgePubSeq();
                final long colCursor = colPubSeq.next();
                Assert.assertTrue(colCursor > -1);
                final ColumnPurgeTask colTask = engine.getMessageBus().getColumnPurgeQueue().get(colCursor);
                colTask.of(targetToken, "c", targetToken.getTableId(), 0L, ColumnType.INT, (byte) 0, ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, 1L);
                colTask.appendColumnInfo(0L, 1_000_000L, -1L);
                colPubSeq.done(colCursor);
                Assert.assertTrue(colJob.run(Job.RUNNING_STATUS));
                Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before ColumnPurgeJob.close")
                ));
                failPurgeCloseMsync.set(true);
                try {
                    colJob.close();
                    Assert.fail("expected CairoError from ColumnPurgeJob.close()");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                } finally {
                    failPurgeCloseMsync.set(false);
                    engine.resetDurabilityFailure();
                }
                Assert.assertTrue("ColumnPurgeJob close msync EIO must have fired", msyncFired.get());
                Assert.assertEquals(0, engine.getBusyWriterCount());

                // Case 2: PostingSealPurgeJob.close() throws CairoError on writer close, still frees operator/context/pool.
                msyncFired.set(false);
                final PostingSealPurgeJob sealJob = new PostingSealPurgeJob(engine);
                final Sequence sealPubSeq = engine.getMessageBus().getPostingSealPurgePubSeq();
                final long sealCursor = sealPubSeq.next();
                Assert.assertTrue(sealCursor > -1);
                final PostingSealPurgeTask sealTask = engine.getMessageBus().getPostingSealPurgeQueue().get(sealCursor);
                sealTask.of(targetToken, "c", 0L, 1L, 1_000_000L, -1L, PartitionBy.DAY, ColumnType.TIMESTAMP_MICRO, 0L, 1L);
                sealPubSeq.done(sealCursor);
                Assert.assertTrue(sealJob.run(Job.RUNNING_STATUS));
                Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before PostingSealPurgeJob.close")
                ));
                failPurgeCloseMsync.set(true);
                try {
                    sealJob.close();
                    Assert.fail("expected CairoError from PostingSealPurgeJob.close()");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                } finally {
                    failPurgeCloseMsync.set(false);
                    engine.resetDurabilityFailure();
                }
                Assert.assertTrue("PostingSealPurgeJob close msync EIO must have fired", msyncFired.get());
                Assert.assertEquals(0, engine.getBusyWriterCount());
            });
        } finally {
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        }
    }

    @Test
    public void testDurabilityPoisoningRejectsGetTableWriterApiAndPublishCommand() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE t_held (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE t_dropped (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_stale (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE VIEW v_dur AS (SELECT a, ts FROM t_wal)");
            drainViewQueue();
            execute("""
                    CREATE LIVE VIEW lv_dur FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, a, row_number() OVER w AS rn FROM t_wal
                    WINDOW w AS (PARTITION BY a ORDER BY ts ANCHOR DAILY '00:00')
                    """);

            final TableToken walToken = engine.verifyTableName("t_wal");
            final TableToken nonWalToken = engine.verifyTableName("t_nonwal");
            final TableToken heldToken = engine.verifyTableName("t_held");
            final TableToken droppedToken = engine.verifyTableName("t_dropped");
            final TableToken staleToken = engine.verifyTableName("t_stale");
            final TableToken viewToken = engine.verifyTableName("v_dur");
            final TableToken lvToken = engine.verifyTableName("lv_dur");
            execute("DROP TABLE t_dropped");
            execute("DROP TABLE t_stale");
            execute("CREATE TABLE t_stale (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");

            final AlterOperation heldCmd = new AlterOperationBuilder()
                    .ofDropColumn(0, heldToken, heldToken.getTableId())
                    .build();
            final AlterOperation droppedCmd = new AlterOperationBuilder()
                    .ofDropColumn(0, droppedToken, droppedToken.getTableId())
                    .build();
            final AlterOperation staleCmd = new AlterOperationBuilder()
                    .ofDropColumn(0, staleToken, staleToken.getTableId())
                    .build();
            final AlterOperation viewCmd = new AlterOperationBuilder()
                    .ofDropColumn(0, viewToken, viewToken.getTableId())
                    .build();
            final AtomicInteger sinkCalls = new AtomicInteger();

            // Positive control before poisoning: 3-arg getWriterOrPublishCommand returns a live writer
            // without invoking the publish sink.
            try (TableWriter writer = engine.getWriterOrPublishCommand(heldToken, heldCmd, id -> sinkCalls.incrementAndGet())) {
                Assert.assertNotNull(writer);
            }
            Assert.assertEquals(0, sinkCalls.get());

            // Hold t_held's writer before poisoning so getWriterOrPublishCommand exercises the
            // publish-to-held-writer path, while t_nonwal stays uncontended for getTableWriterAPI.
            try (TableWriter heldBeforePoison = engine.getWriter(heldToken, "pre-poison-hold")) {
                Assert.assertNotNull(heldBeforePoison);
                final CairoError poisoned = engine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                );
                Assert.assertNotNull(poisoned);
                Assert.assertTrue(engine.isDurabilityFailed());
                try {
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI(walToken, "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI("t_wal", "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI(nonWalToken, "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI("t_nonwal", "test"));
                    // Precedence: durability poisoning beats view, live-view, dropped, stale, and missing-table checks.
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI(viewToken, "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI("v_dur", "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI(lvToken, "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI("lv_dur", "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI(droppedToken, "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI(staleToken, "test"));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getTableWriterAPI("does_not_exist", "test"));

                    // Both getWriterOrPublishCommand overloads refuse even when a writer is held,
                    // and 3-arg precedence beats verifyTableToken (dropped/stale) and rejectViewWrite.
                    TestUtils.assertDurabilityPoisoned(() -> engine.getWriterOrPublishCommand(heldToken, heldCmd));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getWriterOrPublishCommand(
                            heldToken,
                            heldCmd,
                            id -> sinkCalls.incrementAndGet()
                    ));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getWriterOrPublishCommand(
                            droppedToken,
                            droppedCmd,
                            id -> sinkCalls.incrementAndGet()
                    ));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getWriterOrPublishCommand(
                            staleToken,
                            staleCmd,
                            id -> sinkCalls.incrementAndGet()
                    ));
                    TestUtils.assertDurabilityPoisoned(() -> engine.getWriterOrPublishCommand(
                            viewToken,
                            viewCmd,
                            id -> sinkCalls.incrementAndGet()
                    ));
                    Assert.assertEquals(0, sinkCalls.get());
                    Assert.assertEquals(0, engine.getBusyWalWriterCount());
                    Assert.assertEquals(1, engine.getBusyWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
            }
            Assert.assertEquals(0, engine.getBusyWriterCount());
            Assert.assertEquals(0, engine.getBusyWalWriterCount());
        });
    }

    @Test
    public void testCtasRollbackPreservesTableAndPropagatesCairoErrorWhenPoisoned() throws Exception {
        for (boolean legacyPlanner : new boolean[]{false, true}) {
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            node1.setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacyPlanner);
            // Case 0: normal non-poisoned CTAS failure rolls back and drops the newly created table.
            // Case 1: copyTableData -> TableWriter.commit() hits fatal msync EIO (distressed writer must NOT park in WriterPool).
            // Case 2: sibling poisons engine and copyTableData fails with non-CairoError CairoException after writer opens.
            // Case 3: sibling poisons engine mid-copy after a row is appended and copyTableData fails with CairoError
            //         (non-distressed uncommitted writer must be marked distressed, closed without truncation, and NOT parked).
            for (int scenario = 0; scenario < 4; scenario++) {
                final int mode = scenario;
                final AtomicBoolean armed = new AtomicBoolean();
                final AtomicBoolean faultFired = new AtomicBoolean();
                final AtomicBoolean targetDeleted = new AtomicBoolean();
                final AtomicInteger postPoisonTruncates = new AtomicInteger();
                final AtomicReference<String> targetDirRef = new AtomicReference<>();
                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public void msync(long addr, long len, boolean async) {
                        if (mode == 1 && !async && armed.get() && isCalledFrom("commit") && isCalledFrom("copyTableData")
                                && armed.compareAndSet(true, false)) {
                            faultFired.set(true);
                            throw CairoException.dataSyncFailure(this, 5, "msync", "injected CTAS commit msync EIO");
                        }
                        super.msync(addr, len, async);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        if ((mode == 0 || mode == 2 || mode == 3) && armed.get()
                                && name.asAsciiCharSequence().toString().contains("2024-01-02")
                                && isCalledFrom("copyTableData") && armed.compareAndSet(true, false)) {
                            faultFired.set(true);
                            if (mode == 2 || mode == 3) {
                                final CairoError poisoned = engine.poisonOnDataSyncFailure(
                                        CairoException.dataSyncFailureCarry(5, "msync").put("sibling EIO during CTAS")
                                );
                                Assert.assertNotNull(poisoned);
                            }
                            if (mode == 3) {
                                throw new CairoError("injected non-distressed cursor CairoError after poison");
                            }
                            throw CairoException.nonCritical().put("injected CTAS non-sync failure");
                        }
                        return super.openRO(name);
                    }

                    @Override
                    public boolean truncate(long fd, long size) {
                        if (faultFired.get() && mode != 0 && engine.isDurabilityFailed() && isCalledFrom("freeColumns")) {
                            postPoisonTruncates.incrementAndGet();
                        }
                        return super.truncate(fd, size);
                    }

                    @Override
                    public boolean unlinkOrRemove(Path path, io.questdb.log.Log log) {
                        final String dir = targetDirRef.get();
                        if (dir != null && path.toString().contains(dir)) {
                            targetDeleted.set(true);
                        }
                        return super.unlinkOrRemove(path, log);
                    }
                };

                assertMemoryLeak(ff, () -> {
                    execute("CREATE TABLE IF NOT EXISTS src (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("TRUNCATE TABLE src");
                    execute("INSERT INTO src VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
                    final String dstName = "ctas_dst_" + (legacyPlanner ? "legacy_" : "new_") + mode;
                    targetDirRef.set(dstName);

                    // Release src writer so any writer remaining in WriterPool after CTAS belongs to dstName.
                    engine.releaseAllWriters();
                    armed.set(true);
                    try {
                        execute("CREATE TABLE " + dstName + " AS (SELECT a, ts FROM src) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                        Assert.fail("expected CTAS failure for scenario=" + mode);
                    } catch (CairoError expected) {
                        Assert.assertTrue("unexpected CairoError in non-poisoned scenario=0", mode != 0);
                        Assert.assertTrue(faultFired.get());
                        Assert.assertTrue(engine.isDurabilityFailed());
                        if (mode == 1) {
                            Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                        } else if (mode == 2) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "engine is poisoned by a failed durability barrier");
                        } else {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "injected non-distressed cursor CairoError after poison");
                        }
                    } catch (CairoException expected) {
                        Assert.assertEquals("only non-poisoned scenario=0 may throw CairoException", 0, mode);
                        Assert.assertTrue(faultFired.get());
                        Assert.assertFalse(engine.isDurabilityFailed());
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected CTAS non-sync failure");
                    } finally {
                        armed.set(false);
                    }

                    try {
                        // Before any releaseAllWriters(), verify NO distressed or uncommitted TableWriter was parked in WriterPool
                        // and NO post-poison column file truncation occurred.
                        Assert.assertEquals("failed CTAS must not leave any busy writer", 0, engine.getBusyWriterCount());
                        Assert.assertTrue("failed CTAS must not park a TableWriter in WriterPool", engine.getWriterPoolEntries().isEmpty());
                        Assert.assertEquals("poisoned CTAS close must not truncate column files", 0, postPoisonTruncates.get());
                    } finally {
                        engine.resetDurabilityFailure();
                    }

                    if (mode == 0) {
                        Assert.assertTrue("non-poisoned CTAS rollback must drop target directory", targetDeleted.get());
                        Assert.assertNull(engine.getTableTokenIfExists(dstName));
                    } else {
                        Assert.assertFalse("poisoned CTAS rollback must not delete target directory", targetDeleted.get());
                        final TableToken tok = engine.getTableTokenIfExists(dstName);
                        Assert.assertNotNull("CTAS target must remain registered after poisoned rollback", tok);
                        try (Path p = new Path()) {
                            p.of(configuration.getDbRoot()).concat(tok).$();
                            Assert.assertTrue("CTAS target dir must remain on disk", ff.exists(p.$()));
                        }
                    }
                });
            }
        }
    }

    @Test
    public void testWalCtasRollbackPreservesTableEvictsWalWriterAndSkipsTruncateWhenPoisoned() throws Exception {
        // Exercises WAL CTAS rollback across both current and legacy planners:
        // scenario 0: non-poisoned copy failure -> rolls back by dropping target table and evicting WalWriter
        // scenario 1: sibling poisons engine mid-copy + cursor CairoException -> preserves target, evicts WalWriter,
        //             skips post-poison WAL truncations, unlocks table name, throws CairoError
        // scenario 2: sibling poisons engine mid-copy + CairoError -> same guarantees
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        for (boolean legacyPlanner : new boolean[]{false, true}) {
            node1.setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacyPlanner);
            for (int scenario = 0; scenario < 3; scenario++) {
                final int mode = scenario;
                final AtomicBoolean armed = new AtomicBoolean();
                final AtomicBoolean faultFired = new AtomicBoolean();
                final AtomicInteger postPoisonTruncates = new AtomicInteger();
                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public long openRO(LPSZ name) {
                        if (armed.get() && name.asAsciiCharSequence().toString().contains("2024-01-02")
                                && isCalledFrom("copyTableData") && armed.compareAndSet(true, false)) {
                            faultFired.set(true);
                            if (mode != 0) {
                                final CairoError poisoned = engine.poisonOnDataSyncFailure(
                                        CairoException.dataSyncFailureCarry(5, "msync").put("sibling EIO during WAL CTAS")
                                );
                                Assert.assertNotNull(poisoned);
                            }
                            if (mode == 2) {
                                throw new CairoError("injected non-distressed cursor CairoError in WAL CTAS");
                            }
                            throw CairoException.nonCritical().put("injected WAL CTAS non-sync failure");
                        }
                        return super.openRO(name);
                    }

                    @Override
                    public boolean truncate(long fd, long size) {
                        if (faultFired.get() && mode != 0 && engine.isDurabilityFailed()) {
                            postPoisonTruncates.incrementAndGet();
                        }
                        return super.truncate(fd, size);
                    }
                };

                assertMemoryLeak(ff, () -> {
                    execute("CREATE TABLE IF NOT EXISTS src_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("TRUNCATE TABLE src_wal");
                    execute("INSERT INTO src_wal VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
                    final String dstName = "ctas_wal_dst_" + (legacyPlanner ? "legacy_" : "new_") + mode;

                    armed.set(true);
                    try {
                        execute("CREATE TABLE " + dstName + " AS (SELECT a, ts FROM src_wal) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        Assert.fail("expected WAL CTAS failure for scenario=" + mode);
                    } catch (CairoError expected) {
                        Assert.assertTrue("unexpected CairoError in non-poisoned scenario=0", mode != 0);
                        Assert.assertTrue(faultFired.get());
                        Assert.assertTrue(engine.isDurabilityFailed());
                        if (mode == 1) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "engine is poisoned by a failed durability barrier");
                        } else {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "injected non-distressed cursor CairoError in WAL CTAS");
                        }
                    } catch (CairoException expected) {
                        Assert.assertEquals("only non-poisoned scenario=0 may throw CairoException", 0, mode);
                        Assert.assertTrue(faultFired.get());
                        Assert.assertFalse(engine.isDurabilityFailed());
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected WAL CTAS non-sync failure");
                    } finally {
                        armed.set(false);
                    }

                    try {
                        Assert.assertEquals("failed WAL CTAS must not leave any busy WalWriter", 0, engine.getBusyWalWriterCount());
                        if (mode == 0) {
                            Assert.assertNull("non-poisoned WAL CTAS rollback must drop target table", engine.getTableTokenIfExists(dstName));
                        } else {
                            final TableToken tok = engine.getTableTokenIfExists(dstName);
                            Assert.assertNotNull("poisoned WAL CTAS target must remain registered", tok);
                            Assert.assertFalse("poisoned WAL CTAS target must not be marked dropped", engine.isTableDropped(tok));
                            Assert.assertFalse("poisoned WAL CTAS must evict WalWriterTenant instead of parking it in WalWriterPool",
                                    engine.getWalLocker().isWalLocked(tok, 1));
                            engine.releaseAllWalWriters();
                            Assert.assertEquals("poisoned WAL CTAS close must not truncate WAL files", 0, postPoisonTruncates.get());
                        }
                    } finally {
                        engine.resetDurabilityFailure();
                    }
                });
            }
        }
    }

    @Test
    public void testWalCtasCloseFailurePromotionAndSuppression() throws Exception {
        // Exercises copyTableDataAndUnlock's writer close catch across both current and legacy planners under
        // ADAPTIVE (groupWindowUs > 0) + BATCH 1, where row 1 commits with a pending durable txn so Misc.free(writerAPI)
        // flushes the sequencer txn log via fdatasync when row 2 fails:
        // scenario 0: non-Error cursor CairoException + fatal close fdatasync CairoError -> promotes CairoError,
        //             attaches cursor exception as suppressed, preserves target table, evicts WalWriter.
        // scenario 1: non-durability cursor CairoError + fatal close fdatasync CairoError -> promotes fatal CairoError,
        //             attaches non-durability CairoError as suppressed, preserves target table, evicts WalWriter.
        // scenario 2: non-Error cursor CairoException + non-Error close CairoException -> preserves cursor CairoException,
        //             attaches close exception as suppressed, drops target table without poisoning engine.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        for (boolean legacyPlanner : new boolean[]{false, true}) {
            node1.setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacyPlanner);
            for (int scenario = 0; scenario < 3; scenario++) {
                final int mode = scenario;
                final AtomicBoolean armedOpen = new AtomicBoolean();
                final AtomicBoolean armedFdatasync = new AtomicBoolean();
                final AtomicBoolean closeFaultFired = new AtomicBoolean();
                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public void fdatasync(long fd) {
                        if (armedFdatasync.get() && isCalledFrom("fdatasyncTxnLog")
                                && armedFdatasync.compareAndSet(true, false)) {
                            closeFaultFired.set(true);
                            if (mode == 2) {
                                throw CairoException.critical(5).put("injected non-sync close fdatasync failure");
                            }
                            throw CairoException.dataSyncFailure(this, 5, "fdatasync", "injected close fdatasyncTxnLog EIO");
                        }
                        super.fdatasync(fd);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        if (armedOpen.get() && name.asAsciiCharSequence().toString().contains("2024-01-02")
                                && isCalledFrom("copyTableData") && armedOpen.compareAndSet(true, false)) {
                            armedFdatasync.set(true);
                            if (mode == 1) {
                                throw new CairoError("injected non-durability cursor CairoError");
                            }
                            throw CairoException.nonCritical().put("injected row-2 cursor failure");
                        }
                        return super.openRO(name);
                    }
                };

                assertMemoryLeak(ff, () -> {
                    execute("CREATE TABLE IF NOT EXISTS src_close (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("TRUNCATE TABLE src_close");
                    execute("INSERT INTO src_close VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
                    final String dstName = "ctas_close_dst_" + (legacyPlanner ? "legacy_" : "new_") + mode;

                    armedOpen.set(true);
                    try {
                        execute("CREATE BATCH 1 TABLE " + dstName + " AS (SELECT a, ts FROM src_close) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        Assert.fail("expected WAL CTAS failure for scenario=" + mode);
                    } catch (CairoError expected) {
                        Assert.assertTrue("unexpected CairoError in non-fatal scenario=2", mode != 2);
                        Assert.assertTrue("close fdatasync fault must have fired", closeFaultFired.get());
                        Assert.assertTrue("fatal close fdatasync must preserve dataSyncFailure flag",
                                CairoException.isDataSyncFailure(expected));
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected close fdatasyncTxnLog EIO");
                        Assert.assertEquals(1, expected.getSuppressed().length);
                        TestUtils.assertContains(
                                expected.getSuppressed()[0].getMessage(),
                                mode == 1 ? "injected non-durability cursor CairoError" : "injected row-2 cursor failure"
                        );
                        Assert.assertTrue(engine.isDurabilityFailed());
                    } catch (CairoException expected) {
                        Assert.assertEquals("only scenario=2 may throw CairoException", 2, mode);
                        Assert.assertTrue("close fdatasync fault must have fired", closeFaultFired.get());
                        Assert.assertFalse(engine.isDurabilityFailed());
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected row-2 cursor failure");
                        Assert.assertEquals(1, expected.getSuppressed().length);
                        TestUtils.assertContains(expected.getSuppressed()[0].getMessage(), "injected non-sync close fdatasync failure");
                    } finally {
                        armedOpen.set(false);
                        armedFdatasync.set(false);
                    }

                    try {
                        Assert.assertEquals("failed WAL CTAS must not leave any busy WalWriter", 0, engine.getBusyWalWriterCount());
                        if (mode == 2) {
                            Assert.assertNull("non-poisoned WAL CTAS rollback must drop target table", engine.getTableTokenIfExists(dstName));
                        } else {
                            final TableToken tok = engine.getTableTokenIfExists(dstName);
                            Assert.assertNotNull("poisoned WAL CTAS target must remain registered", tok);
                            Assert.assertFalse("poisoned WAL CTAS target must not be marked dropped", engine.isTableDropped(tok));
                            Assert.assertFalse("poisoned WAL CTAS must evict WalWriterTenant instead of parking it",
                                    engine.getWalLocker().isWalLocked(tok, 1));
                        }
                    } finally {
                        engine.resetDurabilityFailure();
                    }

                    if (mode != 2) {
                        // Table name must be unlocked so a clean drop succeeds after reset.
                        execute("DROP TABLE " + dstName);
                        Assert.assertNull(engine.getTableTokenIfExists(dstName));
                    }
                });
            }
        }
    }

    @Test
    public void testNonWalCtasCloseMsyncCairoExceptionPromotesToCairoError() throws Exception {
        // Under SYNC, non-WAL CTAS appends row 1 (mapping columns[] in MemoryPMARImpl) and fails on row 2
        // with a non-fatal cursor CairoException. Misc.free(writerAPI) -> TableWriter.doClose() -> freeColumns()
        // -> msync hits EIO: TableWriter.doClose() must release all remaining columns/fds/native memory and
        // convert to CairoError, copyTableDataAndUnlock must promote it (attaching the cursor exception as
        // suppressed), preserve the target table, and unlock the table name across both planners.
        // Under ASYNC, the same close msync failure is non-fatal: TableWriter.doClose() releases all resources
        // cleanly without poisoning, attaches the close exception as suppressed on the cursor CairoException,
        // and CTAS rolls back by dropping the target table.
        for (String commitMode : new String[]{"sync", "async"}) {
            final boolean expectFatal = "sync".equals(commitMode);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
            for (boolean legacyPlanner : new boolean[]{false, true}) {
                node1.setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacyPlanner);
                final AtomicBoolean armedOpen = new AtomicBoolean();
                final AtomicBoolean armedMsync = new AtomicBoolean();
                final AtomicBoolean closeMsyncFired = new AtomicBoolean();
                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public void msync(long addr, long len, boolean async) {
                        if (armedMsync.get() && isCalledFrom("freeColumns")
                                && armedMsync.compareAndSet(true, false)) {
                            closeMsyncFired.set(true);
                            throw CairoException.dataSyncFailure(this, 5, "msync", "injected close freeColumns msync EIO");
                        }
                        super.msync(addr, len, async);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        if (armedOpen.get() && name.asAsciiCharSequence().toString().contains("2024-01-02")
                                && isCalledFrom("copyTableData") && armedOpen.compareAndSet(true, false)) {
                            armedMsync.set(true);
                            throw CairoException.nonCritical().put("injected non-wal row-2 cursor failure");
                        }
                        return super.openRO(name);
                    }
                };

                assertMemoryLeak(ff, () -> {
                    execute("CREATE TABLE IF NOT EXISTS src_nonwal_close (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("TRUNCATE TABLE src_nonwal_close");
                    execute("INSERT INTO src_nonwal_close VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
                    final String dstName = "ctas_nonwal_close_" + commitMode + "_" + (legacyPlanner ? "legacy" : "new");

                    engine.releaseAllWriters();
                    armedOpen.set(true);
                    try {
                        execute("CREATE TABLE " + dstName + " AS (SELECT a, ts FROM src_nonwal_close) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                        Assert.fail("expected CTAS failure for mode=" + commitMode);
                    } catch (CairoError expected) {
                        Assert.assertTrue("unexpected CairoError in non-fatal mode=" + commitMode, expectFatal);
                        Assert.assertTrue("close freeColumns msync fault must have fired", closeMsyncFired.get());
                        Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected close freeColumns msync EIO");
                        Assert.assertEquals(1, expected.getSuppressed().length);
                        TestUtils.assertContains(expected.getSuppressed()[0].getMessage(), "injected non-wal row-2 cursor failure");
                        Assert.assertTrue(engine.isDurabilityFailed());
                    } catch (CairoException expected) {
                        Assert.assertFalse("expected CairoError in fatal mode=" + commitMode, expectFatal);
                        Assert.assertTrue("close freeColumns msync fault must have fired", closeMsyncFired.get());
                        Assert.assertFalse(engine.isDurabilityFailed());
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected non-wal row-2 cursor failure");
                        Assert.assertEquals(1, expected.getSuppressed().length);
                        TestUtils.assertContains(expected.getSuppressed()[0].getMessage(), "injected close freeColumns msync EIO");
                    } finally {
                        armedOpen.set(false);
                        armedMsync.set(false);
                    }

                    try {
                        Assert.assertEquals(0, engine.getBusyWriterCount());
                        Assert.assertTrue(engine.getWriterPoolEntries().isEmpty());
                        if (expectFatal) {
                            Assert.assertNotNull("poisoned CTAS target must remain registered", engine.getTableTokenIfExists(dstName));
                        } else {
                            Assert.assertNull("non-fatal CTAS rollback must drop target table", engine.getTableTokenIfExists(dstName));
                        }
                    } finally {
                        engine.resetDurabilityFailure();
                    }

                    if (expectFatal) {
                        execute("DROP TABLE " + dstName);
                        Assert.assertNull(engine.getTableTokenIfExists(dstName));
                    }
                });
            }
        }
    }

    @Test
    public void testTableWriterDoCloseAndWriterPoolIsolateNonColumnCloseFailuresAndPromoteError() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failSymbolMapClose = new AtomicBoolean();
        final AtomicBoolean failSymbolMapNoTruncIndex = new AtomicBoolean();
        final AtomicBoolean failSymbolMapNoTruncCharError = new AtomicBoolean();
        final AtomicBoolean failSymbolMapCtorOpenV = new AtomicBoolean();
        final AtomicBoolean failSymbolMapCtorCloseC = new AtomicBoolean();
        final AtomicBoolean failIndexWriterClose = new AtomicBoolean();
        final AtomicBoolean failIndexValueClose = new AtomicBoolean();
        final AtomicBoolean failSecondWriterMsync = new AtomicBoolean();
        final AtomicBoolean failCol0NonDataSyncClose = new AtomicBoolean();
        final AtomicBoolean failActivePartitionPrimaryMsync = new AtomicBoolean();
        final AtomicBoolean failPostingSidecarClose = new AtomicBoolean();
        final AtomicBoolean failPostingClosePc0 = new AtomicBoolean();
        final AtomicBoolean failPostingClosePc1Error = new AtomicBoolean();
        final AtomicBoolean failCtorOpenFsync = new AtomicBoolean();
        final AtomicBoolean failCtorCloseTxn = new AtomicBoolean();
        final AtomicBoolean failCompositeCacheSourceClose = new AtomicBoolean();
        final AtomicBoolean failCompositeCacheTargetError = new AtomicBoolean();
        final AtomicBoolean failCompositeCacheDestroyDataSync = new AtomicBoolean();
        final AtomicBoolean failCompositeCacheEvictSlot0DataSync = new AtomicBoolean();
        final AtomicBoolean failCompositeIndexedColIndex = new AtomicBoolean();
        final AtomicBoolean failResetReservationAbandonError = new AtomicBoolean();
        final AtomicBoolean failResetReservationCol1Trim = new AtomicBoolean();
        final AtomicBoolean failReleaseKeptColumnsColV = new AtomicBoolean();
        final AtomicBoolean failAdvanceEpochError = new AtomicBoolean();
        final AtomicBoolean trackPostPoisonTruncate = new AtomicBoolean();
        final AtomicReference<String> firstClosedTableDir = new AtomicReference<>();
        final AtomicReference<String> currentClosingTableDir = new AtomicReference<>();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final ConcurrentHashMap<Long, String> openRoFds = new ConcurrentHashMap<>();
        final CopyOnWriteArrayList<String> postPoisonTruncatedPaths = new CopyOnWriteArrayList<>();
        final CopyOnWriteArrayList<String> postPoisonSetAppendPosPaths = new CopyOnWriteArrayList<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (trackPostPoisonTruncate.get() && isCalledFrom("setColumnAppendPosition")) {
                    final String path = openFds.get(fd);
                    postPoisonSetAppendPosPaths.add(path != null ? path : "fd=" + fd);
                }
                return super.allocate(fd, size);
            }

            @Override
            public boolean close(long fd) {
                final String path = openFds.remove(fd);
                final String roPath = openRoFds.remove(fd);
                final boolean isClosed = super.close(fd);
                if (roPath != null && failCompositeCacheSourceClose.get()
                        && isCalledFrom("closeDetachedFrames")
                        && failCompositeCacheSourceClose.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected composite cache source close failure");
                }
                if (path != null) {
                    if (failSymbolMapClose.get() && path.endsWith(".c")
                            && isCalledFrom("freeSymbolMapWritersBestEffort")
                            && failSymbolMapClose.compareAndSet(true, false)) {
                        final String dir = tableDirOf(path);
                        firstClosedTableDir.compareAndSet(null, dir);
                        trackPostPoisonTruncate.set(true);
                        throw CairoException.critical(0).put("injected symbol map close failure");
                    }
                    if (failSymbolMapNoTruncIndex.get() && path.endsWith(".k")
                            && isCalledFrom("closeNoTruncate")
                            && isCalledFrom("freeSymbolMapWritersBestEffort")
                            && failSymbolMapNoTruncIndex.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected symbol map closeNoTruncate index failure");
                    }
                    if (failSymbolMapNoTruncCharError.get() && path.endsWith(".c")
                            && isCalledFrom("closeNoTruncate")
                            && isCalledFrom("freeSymbolMapWritersBestEffort")
                            && failSymbolMapNoTruncCharError.compareAndSet(true, false)) {
                        throw new CairoError("injected symbol map closeNoTruncate char Error");
                    }
                    if (failIndexWriterClose.get() && path.endsWith(".k")
                            && (isCalledFrom("freeIndexersOnClose") || isCalledFrom("freeIndexers"))
                            && failIndexWriterClose.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw CairoException.critical(0).put("injected bitmap index close failure");
                    }
                    if (failIndexValueClose.get() && path.endsWith(".v")
                            && (isCalledFrom("freeIndexersOnClose") || isCalledFrom("freeIndexers"))
                            && failIndexValueClose.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected bitmap index value close failure");
                    }
                    if (failPostingSidecarClose.get()
                            && ((path.endsWith(".pk") && isCalledFrom("releaseIndexerWriters"))
                            || (path.contains(".pc0") && isCalledFrom("freeIndexers")))
                            && failPostingSidecarClose.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected posting sidecar close failure");
                    }
                    if (failCol0NonDataSyncClose.get() && path.endsWith("a.d")
                            && isCalledFrom("closeAppendMemoryTruncate")
                            && failCol0NonDataSyncClose.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected col-0 non-data-sync close failure");
                    }
                    if (failCtorCloseTxn.get() && path.endsWith("_txn")
                            && isCalledFrom("doClose")
                            && failCtorCloseTxn.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected ctor doClose non-error failure");
                    }
                    if (failSymbolMapCtorCloseC.get() && path.endsWith(".o")
                            && isCalledFrom("closeNoTruncateAndFold")
                            && failSymbolMapCtorCloseC.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected symbol map ctor closeNoTruncate failure");
                    }
                    if (failPostingClosePc0.get() && path.contains(".pc0")
                            && isCalledFrom("closeSidecarMemsBestEffort")
                            && failPostingClosePc0.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw CairoException.critical(0).put("injected posting close pc0 failure");
                    }
                    if (failPostingClosePc1Error.get() && path.contains(".pc1")
                            && isCalledFrom("closeSidecarMemsBestEffort")
                            && failPostingClosePc1Error.compareAndSet(true, false)) {
                        throw new CairoError("injected posting close pc1 Error");
                    }
                    if (failResetReservationAbandonError.get() && path.endsWith(".pk")
                            && isCalledFrom("resetReservation")
                            && failResetReservationAbandonError.compareAndSet(true, false)) {
                        throw new CairoError("injected resetReservation abandon Error");
                    }
                    if (failCompositeIndexedColIndex.get() && path.contains("cfc_indexed_close_guard")
                            && path.endsWith(".k")
                            && isCalledFrom("close")
                            && failCompositeIndexedColIndex.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw CairoException.critical(0).put("injected indexed frame column indexWriter failure");
                    }
                    if (failReleaseKeptColumnsColV.get() && path.endsWith("v.d")
                            && isCalledFrom("releaseKeptColumns")
                            && failReleaseKeptColumnsColV.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw new CairoError("injected releaseKeptColumns v.d close Error");
                    }
                }
                if (isCalledFrom("closeDetachedFrames")) {
                    if (failCompositeCacheEvictSlot0DataSync.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw CairoException.dataSyncFailure(this, 5, "msync", "injected composite cache slot-0 data-sync EIO");
                    }
                    if (path != null && !failCompositeCacheSourceClose.get()
                            && failCompositeCacheTargetError.compareAndSet(true, false)) {
                        throw new CairoError("injected composite cache target error");
                    }
                    if (failCompositeCacheDestroyDataSync.compareAndSet(true, false)) {
                        throw CairoException.dataSyncFailure(this, 5, "msync", "injected composite cache destroy data-sync EIO");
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
            public void fsync(long fd) {
                if (failCtorOpenFsync.get() && isCalledFrom("<init>")
                        && failCtorOpenFsync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailureOfFd(this, fd, 5, "fsync", "injected ctor open fsync EIO");
                }
                super.fsync(fd);
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && failCtorOpenFsync.get() && isCalledFrom("<init>")
                        && failCtorOpenFsync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected ctor open fsync EIO");
                }
                if (!async && failSecondWriterMsync.get() && !failCol0NonDataSyncClose.get()
                        && isCalledFrom("closeAppendMemoryTruncate")) {
                    final String firstDir = firstClosedTableDir.get();
                    final String curDir = currentClosingTableDir.get();
                    if (firstDir == null || (curDir != null && !firstDir.equals(curDir))) {
                        if (failSecondWriterMsync.compareAndSet(true, false)) {
                            trackPostPoisonTruncate.set(true);
                            throw CairoException.dataSyncFailure(this, 5, "msync", "injected second writer msync EIO");
                        }
                    }
                }
                if (!async && failActivePartitionPrimaryMsync.get()
                        && isCalledFrom("closeActivePartition")
                        && !isCalledFrom("closeAppendMemoryTruncate")
                        && failActivePartitionPrimaryMsync.compareAndSet(true, false)) {
                    trackPostPoisonTruncate.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected active partition primary msync EIO");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd > -1) {
                    openRoFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (failAdvanceEpochError.get() && isCalledFrom("advanceDurableEpoch")
                        && failAdvanceEpochError.compareAndSet(true, false)) {
                    throw new CairoError("injected non-sync advanceDurableEpoch Error");
                }
                if (failSymbolMapCtorOpenV.get() && Utf8s.endsWithAscii(name, ".v")
                        && isCalledFrom("<init>")
                        && failSymbolMapCtorOpenV.compareAndSet(true, false)) {
                    throw CairoException.critical(5).put("injected symbol map ctor open .v failure");
                }
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                final String path = openFds.get(fd);
                if (path != null) {
                    currentClosingTableDir.set(tableDirOf(path));
                    if (failResetReservationCol1Trim.get() && path.endsWith("v.d")
                            && isCalledFrom("resetReservation")
                            && failResetReservationCol1Trim.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw new CairoError("injected resetReservation col-1 v.d trim Error");
                    }
                    if (trackPostPoisonTruncate.get()) {
                        postPoisonTruncatedPaths.add(path);
                    }
                }
                return super.truncate(fd, size);
            }

            private String tableDirOf(String path) {
                final int rootIdx = path.indexOf("dbRoot");
                if (rootIdx < 0) {
                    return path;
                }
                final int start = rootIdx + "dbRoot".length() + 1;
                final int end = path.indexOf(Files.SEPARATOR, start);
                return end > start ? path.substring(start, end) : path.substring(start);
            }
        };

        assertMemoryLeak(ff, () -> {
            // Case 1: SymbolMapWriter.close() throwing during TableWriter.doClose() must still close indexers,
            // txWriter, columns[], releaseLock, and all native buffers (including 4 MiB NATIVE_INDEX_READER).
            execute("CREATE TABLE tw_sym_close (s SYMBOL INDEX, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tw_sym_close VALUES ('alpha', 1, '2024-01-01T00:00:00.000000Z')");
            final TableToken symToken = engine.verifyTableName("tw_sym_close");
            postPoisonTruncatedPaths.clear();
            trackPostPoisonTruncate.set(false);
            failSymbolMapClose.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected symbol map close CairoException");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected symbol map close failure");
            } finally {
                failSymbolMapClose.set(false);
                trackPostPoisonTruncate.set(false);
            }
            for (String truncated : postPoisonTruncatedPaths) {
                Assert.assertFalse("offsetMem (.o) must not be truncated after charMem (.c) failed: " + truncated, truncated.endsWith(".o"));
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after symbol close failure: " + openPath, openPath.contains(symToken.getDirName()));
            }

            // Case 1b: SymbolMapWriter.closeNoTruncate() (reached via writer.destroy() -> doClose(false)) isolating
            // indexWriter failure (.k) + charMem Error (.c) must still close offsetMem (.o) and promote Error.
            try (TableWriter writer = engine.getWriter(symToken, "sym-close-no-truncate-test")) {
                TableWriter.Row r = writer.newRow(Micros.DAY_MICROS * 20_000L);
                r.putSym(0, "alpha2");
                r.putInt(1, 10);
                r.append();
                writer.commit();
                failSymbolMapNoTruncIndex.set(true);
                failSymbolMapNoTruncCharError.set(true);
                try {
                    writer.destroy();
                    Assert.fail("expected CairoError from SymbolMapWriter.closeNoTruncate()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected symbol map closeNoTruncate char Error");
                    Assert.assertEquals("indexWriter closeNoTruncate failure must be suppressed under charMem Error", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected symbol map closeNoTruncate index failure");
                } finally {
                    failSymbolMapNoTruncIndex.set(false);
                    failSymbolMapNoTruncCharError.set(false);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after symbol closeNoTruncate failure: " + openPath, openPath.contains(symToken.getDirName()));
            }

            // Case 1c: SymbolMapWriter.<init> failing while closeNoTruncate() also throws must preserve the
            // constructor's original exception with closeNoTruncate()'s failure attached as suppressed.
            failSymbolMapCtorOpenV.set(true);
            failSymbolMapCtorCloseC.set(true);
            try {
                try (TableWriter ignored = engine.getWriter(symToken, "sym-ctor-fail-plus-close-fail")) {
                    Assert.fail("expected CairoException from SymbolMapWriter.<init>");
                }
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected symbol map ctor open .v failure");
                Assert.assertEquals("closeNoTruncate failure must be suppressed under ctor exception", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected symbol map ctor closeNoTruncate failure");
            } finally {
                failSymbolMapCtorOpenV.set(false);
                failSymbolMapCtorCloseC.set(false);
            }
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after SymbolMapWriter.<init> failure: " + openPath, openPath.contains(symToken.getDirName()));
            }

            // Case 2: BitmapIndexWriter.close() throwing inside SymbolColumnIndexer.close() must still free
            // SymbolColumnIndexer's 4 MiB native buffer and complete TableWriter.doClose() teardown.
            execute("INSERT INTO tw_sym_close VALUES ('beta', 2, '2024-01-01T00:00:01.000000Z')");
            postPoisonTruncatedPaths.clear();
            trackPostPoisonTruncate.set(false);
            failIndexWriterClose.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected bitmap index close CairoException");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected bitmap index close failure");
            } finally {
                failIndexWriterClose.set(false);
                trackPostPoisonTruncate.set(false);
            }
            for (String truncated : postPoisonTruncatedPaths) {
                Assert.assertFalse("valueMem (.v) must not be truncated after keyMem (.k) failed: " + truncated, truncated.endsWith(".v"));
            }
            Assert.assertEquals("SymbolColumnIndexer 4 MiB buffer must be freed in finally", 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after index close failure: " + openPath, openPath.contains(symToken.getDirName()));
            }

            // Case 3: WriterPool.releaseAll() with TWO symbol-indexed pooled tables: whichever table closes FIRST
            // throws non-Error CairoException in freeSymbolMapWritersBestEffort, and the SECOND table throws fatal
            // msync CairoError in closeAppendMemoryTruncate. Order-independent: WriterPool.closeWriterBestEffort
            // must promote the second writer's CairoError over the first writer's non-Error CairoException.
            execute("CREATE TABLE tw_pool_err_b (s SYMBOL INDEX, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tw_sym_close VALUES ('gamma', 3, '2024-01-01T00:00:02.000000Z')");
            execute("INSERT INTO tw_pool_err_b VALUES ('delta', 1, '2024-01-01T00:00:00.000000Z')");
            firstClosedTableDir.set(null);
            currentClosingTableDir.set(null);
            failSymbolMapClose.set(true);
            failSecondWriterMsync.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected CairoError promoted over non-Error CairoException");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected second writer msync EIO");
                Assert.assertEquals("non-Error close failure from first writer must be suppressed", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected symbol map close failure");
                Assert.assertNotNull("first closed table dir must have been recorded", firstClosedTableDir.get());
                Assert.assertNotEquals("second writer msync EIO must fire on the other table", firstClosedTableDir.get(), currentClosingTableDir.get());
            } finally {
                failSymbolMapClose.set(false);
                failSecondWriterMsync.set(false);
                firstClosedTableDir.set(null);
                currentClosingTableDir.set(null);
                engine.resetDurabilityFailure();
            }
            Assert.assertEquals(0, engine.getWriterPoolEntries().size());

            // Case 4: TableWriter.closeActivePartition(boolean) hitting msync EIO on column 0 AND throwing on
            // BitmapIndexWriter.closeNoTruncate() (.k and .v) must promote CairoError, close BOTH .k and .v
            // (preserving .v's failure as suppressed on .k's failure), and leak nothing.
            final TableToken activeToken = engine.verifyTableName("tw_sym_close");
            try (TableWriter writer = engine.getWriter(activeToken, "active-partition-close-test")) {
                TableWriter.Row r = writer.newRow(Micros.DAY_MICROS * 20_000L);
                r.putSym(0, "delta");
                r.putInt(1, 4);
                r.append();
                writer.commit();
                failSecondWriterMsync.set(true);
                failIndexWriterClose.set(true);
                failIndexValueClose.set(true);
                try {
                    writer.closeActivePartition(true);
                    Assert.fail("expected CairoError from closeActivePartition");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    Assert.assertTrue(engine.isDurabilityFailed());
                    Assert.assertEquals(1, expected.getSuppressed().length);
                    final Throwable indexKeyEx = expected.getSuppressed()[0];
                    TestUtils.assertContains(((CairoException) indexKeyEx).getFlyweightMessage(), "injected bitmap index close failure");
                    Assert.assertEquals("valueMem (.v) failure must be suppressed under keyMem (.k)", 1, indexKeyEx.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) indexKeyEx.getSuppressed()[0]).getFlyweightMessage(), "injected bitmap index value close failure");
                    Assert.assertFalse("BitmapIndexWriter.closeNoTruncate must still close .v after .k throws", failIndexValueClose.get());
                } finally {
                    failSecondWriterMsync.set(false);
                    failIndexWriterClose.set(false);
                    failIndexValueClose.set(false);
                    engine.resetDurabilityFailure();
                }
            }

            // Case 5: Committed TableWriter.doClose(true) where column 0 throws a non-data-sync CairoException and
            // column 1 throws fatal msync EIO must promote CairoError (not keep column 0's non-data-sync
            // CairoException), attach column 0's exception as suppressed, and retain .lock on disk.
            execute("CREATE TABLE tw_col0_then_eio (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tw_col0_then_eio VALUES (1, '2024-01-01T00:00:00.000000Z')");
            final TableToken col0EioToken = engine.verifyTableName("tw_col0_then_eio");
            failCol0NonDataSyncClose.set(true);
            failSecondWriterMsync.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected CairoError promoted over col-0 non-data-sync CairoException");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                Assert.assertEquals(1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected col-0 non-data-sync close failure");
            } finally {
                failCol0NonDataSyncClose.set(false);
                failSecondWriterMsync.set(false);
                trackPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            try (Path lockPath = new Path()) {
                lockPath.of(configuration.getDbRoot()).concat(col0EioToken.getDirName()).put(".lock").$();
                Assert.assertTrue("fatal col-1 msync after col-0 non-data-sync close must retain .lock on disk", ff.exists(lockPath.$()));
            }

            // Case 6: TableWriter.closeActivePartition(long, false) on a table with VARCHAR + covering POSTING
            // index + STRING during an O3 commit that appends in-order to day 1 and adds day 2:
            // - msync EIO on primary v.d must NOT truncate paired secondary v.i or posting index files inside
            //   PostingIndexWriter.abandon() via releaseIndexerWriters(false);
            // - subsequent columns (including a page-crossing STRING append) must NOT run
            //   setColumnAppendPosition() (no post-poison allocate/write);
            // - a secondary non-Error failure closing .pk inside releaseIndexerWriters() must be suppressed
            //   under the primary CairoError with zero leaked native memory or fds.
            execute("CREATE TABLE tw_o3_varchar (v VARCHAR, s SYMBOL INDEX TYPE POSTING INCLUDE (a), a INT, str STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken o3VarToken = engine.verifyTableName("tw_o3_varchar");
            final String pageCrossingStr = "x".repeat((int) configuration.getDataAppendPageSize() + 1024);
            try (TableWriter writer = engine.getWriter(o3VarToken, "o3-varchar-close-active-test")) {
                TableWriter.Row r0 = writer.newRow(Micros.DAY_MICROS * 20_000L);
                r0.putVarchar(0, new Utf8String("seed-day-0"));
                r0.putSym(1, "k0");
                r0.putInt(2, 10);
                r0.putStr(3, "s0");
                r0.append();
                TableWriter.Row r1 = writer.newRow(Micros.DAY_MICROS * 20_001L + 1_000_000L);
                r1.putVarchar(0, new Utf8String("first-row-in-day-1"));
                r1.putSym(1, "k1");
                r1.putInt(2, 20);
                r1.putStr(3, "s1");
                r1.append();
                writer.commit();

                // Enter O3 mode without switching active partition (day 1) via a row in day 0, then append
                // in-order into day 1 (partitionMutates=false, with a page-crossing STRING so
                // setColumnAppendPosition() would allocate if not guarded by !distressed && !isDurabilityFailed())
                // and add day 2 (!isLastWrittenPartition), entering closeActivePartition(size, false).
                TableWriter.Row rO3 = writer.newRow(Micros.DAY_MICROS * 20_000L + 1_000_000L);
                rO3.putVarchar(0, new Utf8String("o3-row-in-day-0"));
                rO3.putSym(1, "k0b");
                rO3.putInt(2, 11);
                rO3.putStr(3, "s0b");
                rO3.append();
                TableWriter.Row rDay1 = writer.newRow(Micros.DAY_MICROS * 20_001L + 2_000_000L);
                rDay1.putVarchar(0, new Utf8String("in-order-o3-row-in-day-1"));
                rDay1.putSym(1, "k1b");
                rDay1.putInt(2, 21);
                rDay1.putStr(3, pageCrossingStr);
                rDay1.append();
                TableWriter.Row rDay2 = writer.newRow(Micros.DAY_MICROS * 20_002L);
                rDay2.putVarchar(0, new Utf8String("row-in-day-2"));
                rDay2.putSym(1, "k2");
                rDay2.putInt(2, 30);
                rDay2.putStr(3, "s2");
                rDay2.append();

                postPoisonTruncatedPaths.clear();
                postPoisonSetAppendPosPaths.clear();
                trackPostPoisonTruncate.set(false);
                failActivePartitionPrimaryMsync.set(true);
                failPostingSidecarClose.set(true);
                try {
                    writer.commit();
                    Assert.fail("expected CairoError from closeActivePartition(long, false) primary msync EIO");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    Assert.assertTrue(engine.isDurabilityFailed());
                    Assert.assertEquals("posting sidecar close failure must be suppressed under CairoError", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected posting sidecar close failure");
                    Assert.assertFalse("posting sidecar close fault must have fired inside releaseIndexerWriters", failPostingSidecarClose.get());
                } finally {
                    failActivePartitionPrimaryMsync.set(false);
                    failPostingSidecarClose.set(false);
                    trackPostPoisonTruncate.set(false);
                    engine.resetDurabilityFailure();
                }
            }
            Assert.assertTrue(
                    "secondary .i and covering posting sidecars (.pc/.pci) must not be truncated after poison: " + postPoisonTruncatedPaths,
                    postPoisonTruncatedPaths.isEmpty()
            );
            Assert.assertTrue(
                    "setColumnAppendPosition must not allocate/reposition trailing columns after poison: " + postPoisonSetAppendPosPaths,
                    postPoisonSetAppendPosPaths.isEmpty()
            );
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after O3 closeActivePartition failure: " + openPath, openPath.contains(o3VarToken.getDirName()));
            }

            // Case 6b: Covering POSTING index with open .pc0/.pci sidecar files during closeActivePartition(true):
            // msync EIO on column 0 must NOT truncate .pc0/.pci inside PostingIndexWriter.abandon(), and a
            // throwing .pc0 close must still close .pci and free native buffers with .pc0 suppressed under CairoError.
            execute("CREATE TABLE tw_posting_cover (a INT, s SYMBOL INDEX TYPE POSTING INCLUDE (a), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken postingCoverToken = engine.verifyTableName("tw_posting_cover");
            try (TableWriter writer = engine.getWriter(postingCoverToken, "posting-cover-close-active-test")) {
                TableWriter.Row r = writer.newRow(Micros.DAY_MICROS * 20_000L);
                r.putInt(0, 42);
                r.putSym(1, "cov0");
                r.append();
                writer.commit();

                postPoisonTruncatedPaths.clear();
                failSecondWriterMsync.set(true);
                failPostingSidecarClose.set(true);
                trackPostPoisonTruncate.set(false);
                try {
                    writer.closeActivePartition(true);
                    Assert.fail("expected CairoError from covering posting closeActivePartition(true)");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    Assert.assertTrue(engine.isDurabilityFailed());
                    Assert.assertEquals("covering .pc0 close failure must be suppressed under CairoError", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected posting sidecar close failure");
                    Assert.assertFalse("covering .pc0 close fault must have fired inside PostingIndexWriter.abandon()", failPostingSidecarClose.get());
                } finally {
                    failSecondWriterMsync.set(false);
                    failPostingSidecarClose.set(false);
                    trackPostPoisonTruncate.set(false);
                    engine.resetDurabilityFailure();
                }
            }
            Assert.assertTrue(
                    "covering .pc0/.pci sidecars must not be truncated after poison: " + postPoisonTruncatedPaths,
                    postPoisonTruncatedPaths.isEmpty()
            );
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after covering posting closeActivePartition failure: " + openPath, openPath.contains(postingCoverToken.getDirName()));
            }

            // Case 6c: Normal truncating PostingIndexWriter.close() with two covering sidecars (.pc0, .pc1) + .pci:
            // non-Error on .pc0 + Error on .pc1 must promote Error, suppress .pc0, skip truncating .pc1/.pci, close
            // .pci, and free all native buffers.
            execute("CREATE TABLE tw_posting_close_iso (a INT, b INT, s SYMBOL INDEX TYPE POSTING INCLUDE (a, b), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken postingCloseIsoToken = engine.verifyTableName("tw_posting_close_iso");
            execute("INSERT INTO tw_posting_close_iso VALUES (1, 2, 'iso0', '2024-01-01T00:00:00.000000Z')");
            postPoisonTruncatedPaths.clear();
            trackPostPoisonTruncate.set(false);
            failPostingClosePc0.set(true);
            failPostingClosePc1Error.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected CairoError from PostingIndexWriter.close() covering sidecars");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected posting close pc1 Error");
                Assert.assertEquals(".pc0 non-Error must be suppressed under .pc1 Error", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected posting close pc0 failure");
            } finally {
                failPostingClosePc0.set(false);
                failPostingClosePc1Error.set(false);
                trackPostPoisonTruncate.set(false);
            }
            for (String truncated : postPoisonTruncatedPaths) {
                Assert.assertFalse("sidecars must not be truncated after .pc0 threw: " + truncated, truncated.contains(".pc1") || truncated.endsWith(".pci"));
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse("leaked fd after PostingIndexWriter.close() sidecar failure: " + openPath, openPath.contains(postingCloseIsoToken.getDirName()));
            }

            // Case 7: TableWriter constructor hitting a fatal data-sync failure when doClose(false) also throws
            // a non-Error CairoException must preserve the constructor's CairoError and attach doClose()'s
            // CairoException as suppressed (never overwrite CairoError with CairoException).
            execute("CREATE TABLE tw_ctor_fail (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tw_ctor_fail VALUES (1, '2024-01-01T00:00:00.000000Z')");
            engine.releaseAllWriters();
            final TableToken ctorToken = engine.verifyTableName("tw_ctor_fail");
            // Leave a stale .lock file so TableWriter.<init> runs performRecovery() -> txWriter.commit() -> fsync().
            try (Path lockPath = new Path()) {
                lockPath.of(configuration.getDbRoot()).concat(ctorToken.getDirName()).put(".lock").$();
                final long lockFd = ff.openRW(lockPath.$(), configuration.getWriterFileOpenOpts());
                Assert.assertTrue(lockFd != -1);
                ff.close(lockFd);
            }
            failCtorOpenFsync.set(true);
            failCtorCloseTxn.set(true);
            try {
                try (TableWriter ignored = engine.getWriter(ctorToken, "ctor-fatal-plus-close-fail")) {
                    Assert.fail("expected CairoError from TableWriter constructor");
                }
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected ctor open fsync EIO");
                Assert.assertEquals("doClose(false) CairoException must be suppressed under ctor CairoError", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected ctor doClose non-error failure");
            } finally {
                failCtorOpenFsync.set(false);
                failCtorCloseTxn.set(false);
                engine.resetDurabilityFailure();
            }

            // Case 8: CompositeFrameCache.closeDetachedFrames(), ContiguousFileIndexedFrameColumn.close(), and
            // TableWriter.doClose() must promote Errors and fatal data-sync failures (never swallow them into
            // log-only compositeFrameCache cleanup), skip trimUnused() after indexWriter close fails, and release
            // all fds and NATIVE_O3 buffers across both evictAll(true) and destroy()'s Misc.free().
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            engine.resetFrameFactory();
            try {
                execute("CREATE TABLE tw_cfc_err (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken cfcToken = engine.verifyTableName("tw_cfc_err");
                // Use O3 merge batches so the cached read-only `source` FrameImpl opens RO columns alongside `target`.
                execute("INSERT INTO tw_cfc_err VALUES ('sym0', 0, '2024-01-01T00:00:00.000000Z'), ('sym1', 1, '2024-01-01T00:00:10.000000Z')");
                drainWalQueue();
                execute("INSERT INTO tw_cfc_err VALUES ('sym2', 2, '2024-01-01T00:00:05.000000Z')");
                drainWalQueue();
                execute("INSERT INTO tw_cfc_err VALUES ('sym3', 3, '2024-01-01T00:00:08.000000Z')");
                drainWalQueue();
                engine.releaseAllWalWriters();
                try (TableWriter checkWriter = engine.getWriter(cfcToken, "verify-cfc-populated")) {
                    Assert.assertNotNull(checkWriter.getCompositeFrameCache());
                    Assert.assertEquals(1, checkWriter.getCompositeFrameCache().getReusableCount(checkWriter.getTxn()));
                }
                failCompositeCacheSourceClose.set(true);
                failCompositeCacheTargetError.set(true);
                try {
                    engine.releaseAllWriters();
                    Assert.fail("expected CairoError from compositeFrameCache.evictAll(true)");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected composite cache target error");
                    Assert.assertEquals("source RO close failure must be suppressed under target RW Error", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected composite cache source close failure");
                    Assert.assertFalse("source RO close fault must have fired", failCompositeCacheSourceClose.get());
                    Assert.assertFalse("target RW close fault must have fired", failCompositeCacheTargetError.get());
                } finally {
                    failCompositeCacheSourceClose.set(false);
                    failCompositeCacheTargetError.set(false);
                    engine.resetDurabilityFailure();
                }

                // Directly exercise ContiguousFileIndexedFrameColumn.close() with isTrimOnClose == true and preallocated
                // tail slack (no prior resetReservation()): indexWriter close failure on s.k must clear isTrimOnClose
                // so super.close() skips trimUnused() on s.d.
                try (Path colDir = new Path()) {
                    colDir.of(configuration.getDbRoot()).concat("cfc_indexed_close_guard");
                    Assert.assertEquals(0, ff.mkdirs(colDir.slash(), configuration.getMkDirMode()));
                    final ContiguousFileIndexedFrameColumn indexedCol = new ContiguousFileIndexedFrameColumn(configuration);
                    indexedCol.ofRW(colDir, "s", -1L, ColumnType.SYMBOL, 16, IndexType.BITMAP, 0, 0, true, -1L, null, Long.MIN_VALUE, -1L);
                    indexedCol.setMaxPreallocSize(Files.PAGE_SIZE * 4);
                    indexedCol.setTrimOnClose(true);
                    indexedCol.reserve(0, Files.PAGE_SIZE, 0, false);
                    postPoisonTruncatedPaths.clear();
                    trackPostPoisonTruncate.set(false);
                    failCompositeIndexedColIndex.set(true);
                    try {
                        indexedCol.close();
                        Assert.fail("expected CairoException from ContiguousFileIndexedFrameColumn.close()");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected indexed frame column indexWriter failure");
                        Assert.assertFalse("indexed frame column indexWriter failure must have fired", failCompositeIndexedColIndex.get());
                    } finally {
                        failCompositeIndexedColIndex.set(false);
                        trackPostPoisonTruncate.set(false);
                    }
                    for (String truncated : postPoisonTruncatedPaths) {
                        Assert.assertFalse("s.d must not be trimmed after indexWriter close threw: " + truncated, truncated.endsWith("s.d"));
                    }
                }

                // Re-populate cache and trigger fatal data-sync failure in destroy() -> Misc.free(compositeFrameCache).
                for (int batch = 3; batch < 6; batch++) {
                    execute("INSERT INTO tw_cfc_err VALUES ('sym" + batch + "', " + batch + ", '2024-01-01T00:00:0" + batch + ".000000Z')");
                    drainWalQueue();
                }
                engine.releaseAllWalWriters();
                try (TableWriter writer = engine.getWriter(cfcToken, "destroy-cfc-fatal")) {
                    Assert.assertEquals(1, writer.getCompositeFrameCache().getReusableCount(writer.getTxn()));
                    failCompositeCacheDestroyDataSync.set(true);
                    try {
                        writer.destroy();
                        Assert.fail("expected CairoError from Misc.free(compositeFrameCache)");
                    } catch (CairoError expected) {
                        Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                        Assert.assertTrue(engine.isDurabilityFailed());
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected composite cache destroy data-sync EIO");
                    } finally {
                        failCompositeCacheDestroyDataSync.set(false);
                        engine.resetDurabilityFailure();
                    }
                }
                // Case 8b: FrameImpl.resetReservation(false) must propagate Errors from keptCoveringIndexWriters.abandon()
                // rather than logging and swallowing them.
                execute("CREATE TABLE tw_cfc_cover (s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken cfcCoverToken = engine.verifyTableName("tw_cfc_cover");
                for (int batch = 0; batch < 3; batch++) {
                    execute("INSERT INTO tw_cfc_cover VALUES ('cov" + batch + "', " + batch + ", '2024-01-01T00:00:0" + batch + ".000000Z')");
                    drainWalQueue();
                }
                engine.releaseAllWalWriters();
                try (TableWriter writer = engine.getWriter(cfcCoverToken, "reset-reservation-abandon-err")) {
                    Assert.assertEquals(1, writer.getCompositeFrameCache().getReusableCount(writer.getTxn()));
                    failResetReservationAbandonError.set(true);
                    try {
                        writer.destroy();
                        Assert.fail("expected CairoError from FrameImpl.resetReservation() covering writer abandon()");
                    } catch (CairoError expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected resetReservation abandon Error");
                    } finally {
                        failResetReservationAbandonError.set(false);
                    }
                }

                // Case 8c: FrameImpl.releaseKeptColumns() when a kept column throws after resetReservation(true)
                // succeeded must switch remaining keptCoveringIndexWriters to abandon() (no .pk/.pc0/.pci truncate).
                for (int batch = 3; batch < 6; batch++) {
                    execute("INSERT INTO tw_cfc_cover VALUES ('cov" + batch + "', " + batch + ", '2024-01-01T00:00:0" + batch + ".000000Z')");
                    drainWalQueue();
                }
                engine.releaseAllWalWriters();
                try (TableWriter checkWriter = engine.getWriter(cfcCoverToken, "verify-cfc-cover-release-kept")) {
                    Assert.assertEquals(1, checkWriter.getCompositeFrameCache().getReusableCount(checkWriter.getTxn()));
                }
                postPoisonTruncatedPaths.clear();
                trackPostPoisonTruncate.set(false);
                failReleaseKeptColumnsColV.set(true);
                try {
                    engine.releaseAllWriters();
                    Assert.fail("expected CairoError from FrameImpl.releaseKeptColumns() v.d close");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected releaseKeptColumns v.d close Error");
                    Assert.assertFalse("releaseKeptColumns v.d close fault must have fired", failReleaseKeptColumnsColV.get());
                } finally {
                    failReleaseKeptColumnsColV.set(false);
                    trackPostPoisonTruncate.set(false);
                }
                for (String truncated : postPoisonTruncatedPaths) {
                    Assert.assertFalse(
                            "keptCoveringIndexWriters must abandon without truncating after column close failed: " + truncated,
                            truncated.endsWith(".pk") || truncated.contains(".pc") || truncated.endsWith(".pci")
                    );
                }

                // Case 8d: FrameImpl.resetReservation(true) when column 1 (v.d) fails after column 0 (SYMBOL INDEX s)
                // succeeded must run the backward pass on column 0 so column 0's indexWriter abandons without
                // truncating s.k / s.v when releaseKeptColumns() closes column 0 first.
                execute("CREATE TABLE tw_cfc_backpass (s SYMBOL INDEX, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken cfcBackpassToken = engine.verifyTableName("tw_cfc_backpass");
                final String largeVarchar = "v".repeat((int) Files.PAGE_SIZE / 2);
                for (int batch = 0; batch < 3; batch++) {
                    execute("INSERT INTO tw_cfc_backpass VALUES "
                            + "('bp" + batch + "a', '" + largeVarchar + "', '2024-01-01T00:00:0" + (batch * 2) + ".000000Z'), "
                            + "('bp" + batch + "b', '" + largeVarchar + "', '2024-01-01T00:00:0" + (batch * 2 + 1) + ".000000Z')");
                    drainWalQueue();
                }
                engine.releaseAllWalWriters();
                try (TableWriter checkWriter = engine.getWriter(cfcBackpassToken, "verify-cfc-backpass")) {
                    Assert.assertEquals(1, checkWriter.getCompositeFrameCache().getReusableCount(checkWriter.getTxn()));
                }
                postPoisonTruncatedPaths.clear();
                trackPostPoisonTruncate.set(false);
                failResetReservationCol1Trim.set(true);
                try {
                    engine.releaseAllWriters();
                    Assert.fail("expected CairoError from FrameImpl.resetReservation(true) col-1 trim");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected resetReservation col-1 v.d trim Error");
                    Assert.assertFalse("resetReservation col-1 trim fault must have fired", failResetReservationCol1Trim.get());
                } finally {
                    failResetReservationCol1Trim.set(false);
                    trackPostPoisonTruncate.set(false);
                }
                for (String truncated : postPoisonTruncatedPaths) {
                    Assert.assertFalse(
                            "earlier indexed column 0 must not truncate .k/.v after later column failed in resetReservation: " + truncated,
                            truncated.endsWith(".k") || truncated.endsWith(".v")
                    );
                }

                // Case 8e: CompositeFrameCache.evictAll(true) with 2 cached partitions: a fatal data-sync failure on
                // slot 0 must immediately poison engine so slot 1 skips trimUnused() during the same evictAll() pass.
                execute("CREATE TABLE tw_cfc_two_slots (v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken cfcTwoSlotsToken = engine.verifyTableName("tw_cfc_two_slots");
                for (int batch = 0; batch < 3; batch++) {
                    execute("INSERT INTO tw_cfc_two_slots VALUES "
                            + "('" + largeVarchar + "', '2024-01-01T00:00:0" + (batch * 2) + ".000000Z'), "
                            + "('" + largeVarchar + "', '2024-01-01T00:00:0" + (batch * 2 + 1) + ".000000Z'), "
                            + "('" + largeVarchar + "', '2024-01-02T00:00:0" + (batch * 2) + ".000000Z'), "
                            + "('" + largeVarchar + "', '2024-01-02T00:00:0" + (batch * 2 + 1) + ".000000Z')");
                    drainWalQueue();
                }
                engine.releaseAllWalWriters();
                try (TableWriter checkWriter = engine.getWriter(cfcTwoSlotsToken, "verify-cfc-two-slots")) {
                    Assert.assertEquals(2, checkWriter.getCompositeFrameCache().getReusableCount(checkWriter.getTxn()));
                }
                postPoisonTruncatedPaths.clear();
                trackPostPoisonTruncate.set(false);
                failCompositeCacheEvictSlot0DataSync.set(true);
                try {
                    engine.releaseAllWriters();
                    Assert.fail("expected CairoError from two-slot CompositeFrameCache.evictAll(true)");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    Assert.assertTrue(engine.isDurabilityFailed());
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected composite cache slot-0 data-sync EIO");
                } finally {
                    failCompositeCacheEvictSlot0DataSync.set(false);
                    trackPostPoisonTruncate.set(false);
                    engine.resetDurabilityFailure();
                }
                Assert.assertTrue(
                        "slot 1 must skip trimUnused() after slot 0 poisoned engine in evictAll(true): " + postPoisonTruncatedPaths,
                        postPoisonTruncatedPaths.isEmpty()
                );
            } finally {
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "0");
                engine.resetFrameFactory();
            }

            // Case 9: TableWriter.doClose() when advanceDurableEpoch() throws a non-data-sync Error must promote
            // that Error (never swallow it), retain .lock on disk, and release all fds and native memory.
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");
            try {
                execute("CREATE TABLE tw_epoch_err (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken epochToken = engine.verifyTableName("tw_epoch_err");
                execute("INSERT INTO tw_epoch_err VALUES (1, '2024-01-01T00:00:00.000000Z')");
                drainWalQueue();
                execute("INSERT INTO tw_epoch_err VALUES (2, '2024-01-01T00:00:01.000000Z')");
                drainWalQueue();
                engine.releaseAllWalWriters();
                engine.getTableSequencerAPI().getTxnTracker(epochToken).setDurableEpochOwed(true);
                failAdvanceEpochError.set(true);
                try {
                    engine.releaseAllWriters();
                    Assert.fail("expected CairoError from advanceDurableEpoch()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected non-sync advanceDurableEpoch Error");
                } finally {
                    failAdvanceEpochError.set(false);
                }
                try (Path lockPath = new Path()) {
                    lockPath.of(configuration.getDbRoot()).concat(epochToken.getDirName()).put(".lock").$();
                    Assert.assertTrue("non-sync Error in advanceDurableEpoch must retain .lock on disk", ff.exists(lockPath.$()));
                }
                for (String openPath : openFds.values()) {
                    Assert.assertFalse(
                            "leaked fd after advanceDurableEpoch Error: " + openPath,
                            openPath.contains(epochToken.getDirName()) && !openPath.contains("txn_seq")
                    );
                }
            } finally {
                node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            }
        });
    }

    @Test
    public void testTableWriterDoCloseMergeAppendPreCloseMsyncReleasesAllResources() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failFirstPreCloseMsync = new AtomicBoolean();
        final AtomicBoolean trackPostPoisonTruncate = new AtomicBoolean();
        final AtomicInteger preCloseMsyncHits = new AtomicInteger();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final CopyOnWriteArrayList<String> postPoisonTruncatedPaths = new CopyOnWriteArrayList<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public boolean closeRemove(long fd, LPSZ path) {
                openFds.remove(fd);
                return super.closeRemove(fd, path);
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && isCalledFrom("closeColumnsNoTruncate")) {
                    preCloseMsyncHits.incrementAndGet();
                    if (failFirstPreCloseMsync.compareAndSet(true, false)) {
                        trackPostPoisonTruncate.set(true);
                        throw CairoException.dataSyncFailure(this, 5, "msync", "injected pre-close merge-append msync EIO");
                    }
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (trackPostPoisonTruncate.get()) {
                    final String path = openFds.get(fd);
                    if (path != null) {
                        postPoisonTruncatedPaths.add(path);
                    }
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            // Case 1: WAL TableWriter with open columns[] (including SYMBOL INDEX + VARCHAR secondary aux)
            // when merge-append is enabled dynamically before doClose(true). Hitting fatal msync EIO on the
            // first column in closeColumnsNoTruncate() must poison durability, skip post-poison truncation of
            // all symbol maps (.c/.o/.k/.v), indexers (.k/.v), and columns (.d/.i), release the .lock fd
            // (retaining .lock on disk), evict the writer from WriterPool, and leak zero fds or native memory.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            execute("CREATE TABLE tw_ma_preclose (s SYMBOL INDEX, v VARCHAR, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken maToken = engine.verifyTableName("tw_ma_preclose");
            execute("INSERT INTO tw_ma_preclose VALUES ('sym1', 'hello-world-varchar-payload', 10, '2024-01-01T00:00:02.000000Z')");
            drainWalQueue();
            execute("INSERT INTO tw_ma_preclose VALUES ('sym2', 'o3-varchar-payload', 20, '2024-01-01T00:00:01.000000Z')");
            drainWalQueue();

            // Release the idle WAL writer first so openFds only reflects TableWriter fds for maToken.
            engine.releaseAllWalWriters();

            // Enable merge-append so doClose(true) enters the merge-append column pre-close branch.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            postPoisonTruncatedPaths.clear();
            failFirstPreCloseMsync.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected CairoError from TableWriter.doClose merge-append pre-close msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected pre-close merge-append msync EIO");
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failFirstPreCloseMsync.set(false);
                trackPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertTrue("pre-close msync must have been reached for multiple columns", preCloseMsyncHits.get() >= 2);
            Assert.assertTrue(
                    "no column, symbol map, or index file may be truncated after poison: " + postPoisonTruncatedPaths,
                    postPoisonTruncatedPaths.isEmpty()
            );
            Assert.assertEquals(0, engine.getWriterPoolEntries().size());
            Assert.assertEquals("all NATIVE_O3 buffers must be freed", 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_O3));
            Assert.assertEquals("all NATIVE_INDEX_READER buffers must be freed", 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            for (String openPath : openFds.values()) {
                Assert.assertFalse(
                        "leaked TableWriter fd for merge-append table: " + openPath,
                        openPath.contains(maToken.getDirName()) && !openPath.contains("txn_seq")
                );
            }
            try (Path lockPath = new Path()) {
                lockPath.of(configuration.getDbRoot()).concat(maToken.getDirName()).put(".lock").$();
                Assert.assertTrue("fatal pre-close failure must retain .lock on disk", ff.exists(lockPath.$()));
            }
            // Re-acquiring a writer proves the OS .lock fd was released (no stranded lock fd).
            try (TableWriter reopened = engine.getWriter(maToken, "verify-lock-fd-released")) {
                Assert.assertTrue(reopened.isOpen());
            }

            // Case 2: pooled merge-append TableWriter alongside a sibling pooled writer during
            // WriterPool.releaseAll(): EIO in pre-close on the merge-append writer must evict and fully
            // close both writers with zero fd or native memory leaks.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            execute("CREATE TABLE tw_ma_pooled (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tw_ma_sibling (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken pooledToken = engine.verifyTableName("tw_ma_pooled");
            final TableToken siblingToken = engine.verifyTableName("tw_ma_sibling");
            execute("INSERT INTO tw_ma_pooled VALUES (7, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            engine.releaseAllWalWriters();
            execute("INSERT INTO tw_ma_sibling VALUES (1, '2024-01-01T00:00:00.000000Z')");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            preCloseMsyncHits.set(0);
            failFirstPreCloseMsync.set(true);
            try {
                engine.releaseAllWriters();
                Assert.fail("expected CairoError from pooled merge-append pre-close msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failFirstPreCloseMsync.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertTrue("pooled merge-append pre-close msync must have fired", preCloseMsyncHits.get() >= 1);
            Assert.assertEquals(0, engine.getWriterPoolEntries().size());
            for (String openPath : openFds.values()) {
                Assert.assertFalse(
                        "leaked TableWriter fd for pooled merge-append table: " + openPath,
                        openPath.contains(pooledToken.getDirName()) && !openPath.contains("txn_seq")
                );
                Assert.assertFalse("leaked fd for sibling pooled table: " + openPath, openPath.contains(siblingToken.getDirName()));
            }
        });
    }

    @Test
    public void testTableWriterDoCloseMsyncFreesO3MemoryKeepsLockAndSkipsPostPoisonTruncate() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failFirstCloseMsync = new AtomicBoolean();
        final AtomicBoolean failAllCloseMsync = new AtomicBoolean();
        final AtomicBoolean trackPostPoisonTruncate = new AtomicBoolean();
        final AtomicInteger postPoisonTruncates = new AtomicInteger();
        final ConcurrentHashMap<Long, String> fdToPath = new ConcurrentHashMap<>();
        final CopyOnWriteArrayList<String> postPoisonTruncatedPaths = new CopyOnWriteArrayList<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                fdToPath.remove(fd);
                return super.close(fd);
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && (isCalledFrom("closeAppendMemoryTruncate") || isCalledFrom("freeColumns"))
                        && (failAllCloseMsync.get() || failFirstCloseMsync.compareAndSet(true, false))) {
                    trackPostPoisonTruncate.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected writer doClose col-0 msync EIO");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    fdToPath.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (trackPostPoisonTruncate.get() && isCalledFrom("freeColumns")) {
                    postPoisonTruncates.incrementAndGet();
                    final String p = fdToPath.get(fd);
                    if (p != null) {
                        postPoisonTruncatedPaths.add(p);
                    }
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            // Case 1: unpooled committed non-WAL TableWriter with 2 mapped columns (a.d, ts.d) and live non-timestamp
            // o3MemColumns1/2 buffers (no WriterPool.goPassive() before close) hits fatal msync EIO on column 0 during
            // doClose(true). Must: (a) convert to CairoError, (b) release column 1 and live o3MemColumns1/2 (zero
            // fd/NATIVE_O3 leak), (c) skip truncating column 1 (ts.d) after column 0 poisons the engine, and (d) keep .lock.
            execute("CREATE TABLE tw_close_o3 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken o3Token = engine.verifyTableName("tw_close_o3");
            final TableWriter o3Writer = new TableWriter(
                    configuration,
                    o3Token,
                    engine.getMessageBus(),
                    null,
                    true,
                    DefaultLifecycleManager.INSTANCE,
                    configuration.getDbRoot(),
                    engine.getDdlListener(o3Token),
                    engine
            );
            try {
                TableWriter.Row r1 = o3Writer.newRow(Micros.DAY_MICROS * 20_000L + 2_000_000L);
                r1.putInt(0, 2);
                r1.append();
                o3Writer.commit();
                // Out-of-order commit allocates live MemoryCARWImpl buffers in o3MemColumns1/2 for column `a`.
                TableWriter.Row r2 = o3Writer.newRow(Micros.DAY_MICROS * 20_000L + 1_000_000L);
                r2.putInt(0, 1);
                r2.append();
                o3Writer.commit();
                Assert.assertTrue(
                        "live O3 column buffers must be allocated before close",
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_O3) > 0
                );
                failFirstCloseMsync.set(true);
                o3Writer.close();
                Assert.fail("expected CairoError from TableWriter.doClose freeColumns msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected writer doClose col-0 msync EIO");
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failFirstCloseMsync.set(false);
                trackPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
                Misc.free(o3Writer);
            }
            Assert.assertEquals("all NATIVE_O3 buffers must be freed on close", 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_O3));
            // Neither column 0 (whose msync failed) nor column 1 (ts.d) may be truncated after poison.
            for (String truncatedPath : postPoisonTruncatedPaths) {
                Assert.assertFalse("column 0 must not be truncated after its own msync failed: " + truncatedPath, truncatedPath.endsWith("a.d"));
                Assert.assertFalse("column 1 must not be truncated after poison: " + truncatedPath, truncatedPath.endsWith("ts.d"));
            }
            // Committed writer hitting fatal doClose freeColumns failure must retain .lock on disk for recovery.
            try (Path lockPath = new Path()) {
                lockPath.of(configuration.getDbRoot()).concat(o3Token.getDirName()).put(".lock").$();
                Assert.assertTrue("fatal doClose failure must keep .lock file on disk", ff.exists(lockPath.$()));
            }

            // Case 2: non-distressed TableWriter closed after a sibling poisons durability must skip column truncation.
            execute("CREATE TABLE tw_close_poisoned (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tw_close_poisoned VALUES (1, '2024-01-01T00:00:00.000000Z')");
            postPoisonTruncates.set(0);
            postPoisonTruncatedPaths.clear();
            Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                    CairoException.dataSyncFailureCarry(5, "fsync").put("sibling EIO before non-distressed TableWriter close")
            ));
            trackPostPoisonTruncate.set(true);
            try {
                engine.releaseAllWriters();
                Assert.assertEquals("non-distressed TableWriter close on poisoned engine must not truncate", 0, postPoisonTruncates.get());
            } finally {
                trackPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }

            // Case 3: WalWriter.freeColumns skips truncating remaining columns (ts.d) after column 0's msync poisons engine.
            execute("CREATE TABLE tw_wal_close_msync (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tw_wal_close_msync VALUES (1, '2024-01-01T00:00:00.000000Z')");
            postPoisonTruncates.set(0);
            postPoisonTruncatedPaths.clear();
            failFirstCloseMsync.set(true);
            try {
                engine.releaseAllWalWriters();
                Assert.fail("expected CairoError from WalWriter.doClose freeColumns msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected writer doClose col-0 msync EIO");
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failFirstCloseMsync.set(false);
                trackPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            for (String truncatedPath : postPoisonTruncatedPaths) {
                Assert.assertFalse("WAL column 1 must not be truncated after poison: " + truncatedPath, truncatedPath.endsWith("ts.d"));
            }

            // Case 4: pooled TableWriter with uncommitted rows hitting fatal msync EIO across all columns during
            // close() -> WriterPool.returnToPool() -> rollback() -> freeColumns(false) must still propagate
            // CairoError out of writer.close() (not return silently), evict the writer, keep .lock, and leak nothing.
            execute("CREATE TABLE tw_pooled_rollback_msync (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken pooledToken = engine.verifyTableName("tw_pooled_rollback_msync");
            final TableWriter pooledWriter = engine.getWriter(pooledToken, "pooled-rollback-msync-test");
            try {
                TableWriter.Row row = pooledWriter.newRow(Micros.DAY_MICROS * 20_000L);
                row.putInt(0, 42);
                row.append();
                failAllCloseMsync.set(true);
                pooledWriter.close();
                Assert.fail("expected CairoError from pooled TableWriter.close() rollback msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected writer doClose col-0 msync EIO");
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failAllCloseMsync.set(false);
                trackPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertEquals(0, engine.getBusyWriterCount());
            Assert.assertNull("distressed pooled writer must be evicted", engine.getWriterPoolEntries().get(pooledToken.getDirName()));
            try (Path lockPath = new Path()) {
                lockPath.of(configuration.getDbRoot()).concat(pooledToken.getDirName()).put(".lock").$();
                Assert.assertTrue("fatal rollback close must keep .lock file on disk", ff.exists(lockPath.$()));
            }
        });
    }

    @Test
    public void testFailedWalCtasRollbackDoesNotStealConcurrentTableNameLock() throws Exception {
        // Session A starts WAL CTAS for `dst`; mid-copy Session B drops `dst` and Session C acquires
        // TableNameRegistry.LOCKED_TOKEN for `dst` (as concurrent CREATE TABLE / RENAME TABLE / COPY does).
        // When Session A's copy fails -- both unpoisoned (drop throws tableDoesNotExist) and poisoned (drop
        // skipped by !engine.isDurabilityFailed()) -- CTAS rollback must NOT strip Session C's LOCKED_TOKEN.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        for (boolean legacyPlanner : new boolean[]{false, true}) {
            node1.setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacyPlanner);
            for (boolean poisoned : new boolean[]{false, true}) {
                final String dstName = "ctas_lock_race_" + (legacyPlanner ? "legacy_" : "new_") + (poisoned ? "poisoned" : "normal");
                final AtomicBoolean armed = new AtomicBoolean();
                final AtomicReference<TableToken> lockedBySessionC = new AtomicReference<>();
                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public long openRO(LPSZ name) {
                        if (armed.get() && name.asAsciiCharSequence().toString().contains("2024-01-02")
                                && isCalledFrom("copyTableData") && armed.compareAndSet(true, false)) {
                            // Session B drops the newly registered WAL CTAS target.
                            final TableToken sessionAToken = engine.verifyTableName(dstName);
                            try (Path dropPath = new Path()) {
                                engine.dropTableOrViewOrMatView(dropPath, sessionAToken);
                            }
                            // Session C locks `dstName` in TableNameRegistry for a concurrent CREATE/RENAME/COPY.
                            final TableToken sessionCLock = engine.lockTableName(dstName, 9999, false, false, false, true);
                            Assert.assertNotNull("Session C must acquire table name lock after drop", sessionCLock);
                            lockedBySessionC.set(sessionCLock);
                            if (poisoned) {
                                Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                                        CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison during CTAS lock race")
                                ));
                            }
                            throw CairoException.nonCritical().put("injected copy failure after concurrent drop+lock");
                        }
                        return super.openRO(name);
                    }
                };

                assertMemoryLeak(ff, () -> {
                    execute("CREATE TABLE IF NOT EXISTS src_lock_race (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("TRUNCATE TABLE src_lock_race");
                    execute("INSERT INTO src_lock_race VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");

                    armed.set(true);
                    try {
                        execute("CREATE TABLE " + dstName + " AS (SELECT a, ts FROM src_lock_race) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        Assert.fail("expected CTAS failure");
                    } catch (CairoError expected) {
                        Assert.assertTrue("unexpected CairoError when poisoned=false", poisoned);
                        TestUtils.assertContains(expected.getFlyweightMessage(), "engine is poisoned by a failed durability barrier");
                    } catch (CairoException expected) {
                        Assert.assertFalse("expected CairoError when poisoned=true", poisoned);
                        // Rollback dropTableOrViewOrMatView throws tableDoesNotExist because Session B dropped
                        // dstName and Session C now holds LOCKED_TOKEN.
                        Assert.assertTrue(expected.isTableDoesNotExist());
                    } finally {
                        armed.set(false);
                        engine.resetDurabilityFailure();
                    }

                    final TableToken sessionCToken = lockedBySessionC.get();
                    Assert.assertNotNull(sessionCToken);
                    try {
                        // If Session A's rollback stripped Session C's LOCKED_TOKEN, lockTableName would succeed again!
                        Assert.assertNull(
                                "CTAS rollback must not steal Session C's LOCKED_TOKEN",
                                engine.lockTableName(dstName, 10_000, false, false, false, true)
                        );
                    } finally {
                        engine.unlockTableName(sessionCToken);
                    }
                });
            }
        }
    }

    @Test
    public void testDropOperationsFailClosedWhenDurabilityPoisoned() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE VIEW v_drop AS (SELECT a, ts FROM t_wal)");
            execute("CREATE MATERIALIZED VIEW mv_drop AS (SELECT ts, count() cnt FROM t_wal SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    CREATE LIVE VIEW lv_drop FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, a, row_number() OVER w AS rn FROM t_wal
                    WINDOW w AS (PARTITION BY a ORDER BY ts ANCHOR DAILY '00:00')
                    """);
            execute("CREATE TABLE t_dropped (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken droppedToken = engine.verifyTableName("t_dropped");
            execute("DROP TABLE t_dropped");
            drainViewQueue();

            final TableToken walToken = engine.verifyTableName("t_wal");
            final TableToken nonWalToken = engine.verifyTableName("t_nonwal");
            final TableToken viewToken = engine.verifyTableName("v_drop");
            final TableToken matViewToken = engine.verifyTableName("mv_drop");
            final TableToken liveViewToken = engine.verifyTableName("lv_drop");

            final CairoError poisoned = engine.poisonOnDataSyncFailure(
                    CairoException.dataSyncFailureCarry(5, "fsync").put("injected drop EIO")
            );
            Assert.assertNotNull(poisoned);
            try (Path path = new Path()) {
                // Direct engine dropTableOrViewOrMatView refuses every kind + beats verifyTableToken on dropped token.
                for (TableToken tok : new TableToken[]{walToken, nonWalToken, viewToken, matViewToken, liveViewToken, droppedToken}) {
                    assertDurabilityPoisonedAction(() -> engine.dropTableOrViewOrMatView(path, tok));
                }
                // Direct engine dropLiveView refuses before writing _lv.drop sentinel, mutating registry, or validating kind.
                assertDurabilityPoisonedAction(() -> engine.dropLiveView("lv_drop", AllowAllSecurityContext.INSTANCE));
                assertDurabilityPoisonedAction(() -> engine.dropLiveView("t_wal", AllowAllSecurityContext.INSTANCE));
                assertDurabilityPoisonedAction(() -> engine.dropLiveView("does_not_exist", AllowAllSecurityContext.INSTANCE));

                // SQL DROP statements all fail closed with CairoError.
                assertDurabilityPoisonedAction(() -> execute("DROP TABLE t_wal"));
                assertDurabilityPoisonedAction(() -> execute("DROP TABLE t_nonwal"));
                assertDurabilityPoisonedAction(() -> execute("DROP VIEW v_drop"));
                assertDurabilityPoisonedAction(() -> execute("DROP MATERIALIZED VIEW mv_drop"));
                assertDurabilityPoisonedAction(() -> execute("DROP LIVE VIEW lv_drop"));
                assertDurabilityPoisonedAction(() -> execute("DROP ALL TABLES"));

                // Nothing was dropped, marked dropped, unregistered, or stamped with _lv.drop on disk.
                for (TableToken tok : new TableToken[]{walToken, nonWalToken, viewToken, matViewToken, liveViewToken}) {
                    Assert.assertFalse("must not be marked dropped: " + tok, engine.isTableDropped(tok));
                    Assert.assertEquals(tok, engine.getTableTokenIfExists(tok.getTableName()));
                    path.of(configuration.getDbRoot()).concat(tok).$();
                    Assert.assertTrue("directory must still exist: " + tok, configuration.getFilesFacade().exists(path.$()));
                }
                Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv_drop"));
                Assert.assertFalse(
                        "_lv.drop sentinel must not be written when poisoned",
                        TableUtils.isLiveViewDropSentinelFileExists(configuration, path, liveViewToken.getDirName())
                );
            } finally {
                engine.resetDurabilityFailure();
            }

            // Positive control after reset: drops succeed normally.
            execute("DROP LIVE VIEW lv_drop");
            execute("DROP MATERIALIZED VIEW mv_drop");
            execute("DROP VIEW v_drop");
            execute("DROP TABLE t_nonwal");
            execute("DROP TABLE t_wal");
            Assert.assertNull(engine.getTableTokenIfExists("t_wal"));
            Assert.assertNull(engine.getTableTokenIfExists("t_nonwal"));
            Assert.assertNull(engine.getTableTokenIfExists("v_drop"));
            Assert.assertNull(engine.getTableTokenIfExists("mv_drop"));
            Assert.assertNull(engine.getTableTokenIfExists("lv_drop"));
        });
    }

    @Test
    public void testAncillaries() throws Exception {
        assertMemoryLeak(() -> {

            class MyListener implements PoolListener {
                int count = 0;

                @Override
                public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
                    count++;
                }
            }

            MyListener listener = new MyListener();

            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);

                engine.setPoolListener(listener);
                Assert.assertEquals(listener, engine.getPoolListener());

                TableReader reader = engine.getReader(x, -1, null);
                TableWriter writer = engine.getWriter(x, "test");
                Assert.assertEquals(1, engine.getBusyReaderCount());
                Assert.assertEquals(1, engine.getBusyWriterCount());

                reader.close();
                writer.close();

                Assert.assertEquals(4, listener.count);
                Assert.assertEquals(configuration, engine.getConfiguration());
            }
        });
    }

    @Test
    public void testCannotMapTableId() throws Exception {
        TestUtils.assertMemoryLeak(new TestUtils.LeakProneCode() {
            @Override
            public void run() {
                ff = new TestFilesFacadeImpl() {
                    private boolean failNextAlloc = false;

                    @Override
                    public boolean allocate(long fd, long size) {
                        if (failNextAlloc) {
                            failNextAlloc = false;
                            return false;
                        }
                        return super.allocate(fd, size);
                    }

                    @Override
                    public long length(long fd) {
                        if (this.fd == fd) {
                            failNextAlloc = true;
                            this.fd = -1;
                            return 0;
                        }
                        return super.length(fd);
                    }

                    @Override
                    public long openRW(LPSZ name, int opts) {
                        long fd = super.openRW(name, opts);
                        if (Utf8s.endsWithAscii(name, TableUtils.TAB_INDEX_FILE_NAME)) {
                            this.fd = fd;
                        }
                        return fd;
                    }
                };

                try {
                    //noinspection resource
                    new CairoEngine(configuration);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "No space left");
                } finally {
                    ff = null;
                }
                Path.clearThreadLocals();
            }
        });
    }

    @Test
    public void testDroppedTablePurgeWaitsForBackgroundWork() throws Exception {
        assertMemoryLeak(() -> {
            AtomicBoolean isReady = new AtomicBoolean();
            AtomicBoolean isNotified = new AtomicBoolean();
            try (CairoEngine engine = new CairoEngine(new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath())) {
                @Override
                public boolean notifyDroppedTablePurge(TableToken tableToken) {
                    isNotified.set(true);
                    return isReady.get();
                }
            }; Path path = new Path()) {
                engine.execute("CREATE TABLE x(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                TableToken token = engine.verifyTableName("x");
                engine.execute("DROP TABLE x");

                TestUtils.drainWalQueue(engine);
                Assert.assertTrue(isNotified.get());
                path.of(engine.getConfiguration().getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME);
                Assert.assertTrue(Files.exists(path.$()));

                isReady.set(true);
                TestUtils.drainWalQueue(engine);
                Assert.assertFalse(Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testDuplicateTableCreation() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("a", ColumnType.INT);
            AbstractCairoTest.create(model);
            try (
                    Path path = new Path()
            ) {
                try (MemoryMARW mem = Vm.getCMARWInstance()) {
                    engine.createTable(securityContext, mem, path, false, model, false);
                    fail("duplicated tables should not be permitted!");
                }
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table exists");
            }
        });
    }

    @Test
    public void testExecuteAndUpdateFreeRejectedStatements() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (l LONG)");
            execute("INSERT INTO k VALUES (1), (2), (3)");
            assertRejected(() -> engine.execute("SELECT * FROM k WHERE l > 100", sqlExecutionContext), "use select()");
            assertRejected(() -> engine.execute("EXPLAIN SELECT * FROM k WHERE l > 100", sqlExecutionContext), "use select()");
            assertRejected(() -> engine.update("SELECT * FROM k WHERE l > 100", sqlExecutionContext), "use select()");
            assertRejected(() -> engine.update("INSERT INTO k VALUES (4)", sqlExecutionContext), "use insert()");
            assertRejected(() -> engine.update("ALTER TABLE k ADD COLUMN c INT", sqlExecutionContext), "use execute()");
            assertRejected(() -> engine.update("DROP TABLE k", sqlExecutionContext), "use drop()");
            assertQuery("SELECT * FROM k").noLeakCheck().expectSize().returns("l\n1\n2\n3\n");
        });
    }

    @Test
    public void testExecuteRunsPseudoSelectStatements() throws Exception {
        assertMemoryLeak(() -> engine.execute("COPY '0000000000000001' CANCEL", sqlExecutionContext));
    }

    @Test
    public void testExpiry() throws Exception {
        assertMemoryLeak(() -> {
            class MyListener implements PoolListener {
                int count = 0;

                @Override
                public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
                    if (event == PoolListener.EV_EXPIRE) {
                        count++;
                    }
                }
            }

            MyListener listener = new MyListener();

            try (CairoEngine engine = new CairoEngine(
                    new DefaultCairoConfiguration(configuration.getDbRoot()) {
                        @Override
                        public boolean getAllowTableRegistrySharedWrite() {
                            return true;
                        }

                        @Override
                        public long getIdleCheckInterval() {
                            // Make it big to prevent second run even on slow machines
                            return Micros.DAY_MICROS;
                        }
                    })
            ) {
                TableToken x = createX(engine);

                engine.setPoolListener(listener);

                assertWriter(engine, x);
                assertReader(engine, x);

                Job job = new ServerMain.EngineMaintenanceJob(engine);
                Assert.assertNotNull(job);

                Assert.assertTrue(job.run());
                Assert.assertFalse(job.run());

                Assert.assertEquals(2, listener.count);
            }
        });
    }

    @Test
    public void testGetReaderWithRepairDoesNotRepairOnTransientlyMissingDirectory() throws Exception {
        assertMemoryLeak(() -> assertOpenDoesNotRepairOnTransientlyMissingDirectory(TableOpen.GET_READER_WITH_REPAIR));
    }

    @Test
    public void testGetReaderWithRepairDoesNotRepairTableRenamedAway() throws Exception {
        assertMemoryLeak(() -> assertOpenDoesNotRepairTableRenamedAway(TableOpen.GET_READER_WITH_REPAIR));
    }

    @Test
    public void testGetReaderWithRepairOfLockedTableFailsWithoutTakingWriter() throws Exception {
        assertMemoryLeak(() -> assertOpenOfLockedTableFails(TableOpen.GET_READER_WITH_REPAIR));
    }

    @Test
    public void testGetReaderWithRepairRepairsNonWalTableAfterMetaSwapCrash() throws Exception {
        assertMemoryLeak(() -> assertOpenRepairsNonWalTableAfterMetaSwapCrash(TableOpen.GET_READER_WITH_REPAIR));
    }

    @Test
    public void testGetTableFlagResolver() throws Exception {
        assertMemoryLeak(() -> {
            final TableFlagResolver tableFlagResolver = engine.getTableFlagResolver();
            assertTrue(tableFlagResolver.isSystem(engine.getConfiguration().getSystemTableNamePrefix() + ".tableName"));
            assertTrue(tableFlagResolver.isPublic(TelemetryTask.TABLE_NAME));
        });
    }

    @Test
    public void testGetTableTokenIfExists() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "x";
            final SOCountDownLatch latch = new SOCountDownLatch(1);
            final AtomicReference<Throwable> ref = new AtomicReference<>();
            TableModel model = new TableModel(configuration, tableName, PartitionBy.NONE) {
                @Override
                public int getColumnCount() {
                    latch.await();
                    return super.getColumnCount();
                }
            };
            final Thread createTableThread = new Thread(() -> {
                model.col("a", ColumnType.INT);
                try {
                    createTable(model);
                } catch (Throwable th) {
                    LOG.error().$("Error in thread").$(th).$();
                    ref.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            createTableThread.start();

            waitForTableStatus(TABLE_RESERVED);
            final TableToken token1 = engine.getTableTokenIfExists(tableName);
            assertNull(token1);

            latch.countDown();

            waitForTableStatus(TABLE_EXISTS);
            final TableToken token2 = engine.getTableTokenIfExists(tableName);
            assertEquals(tableName, token2.getTableName());

            createTableThread.join();
            if (ref.get() != null) {
                fail("Error " + ref.get().getMessage());
            }
        });
    }

    @Test
    public void testLockBusyReader() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);
                try (TableReader reader = engine.getReader(x)) {
                    Assert.assertNotNull(reader);
                    Assert.assertEquals(CairoEngine.REASON_BUSY_READER, engine.lockAll(x, "testing", true));
                    assertReader(engine, x);
                    assertWriter(engine, x);
                }
            }
        });
    }

    @Test
    public void testNewTableRename() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                createX(engine);
                try (MemoryMARW mem = Vm.getCMARWInstance()) {
                    TableToken y = engine.rename(securityContext, path, mem, "x", otherPath, "y");
                    assertWriter(engine, y);
                    assertReader(engine, y);
                }
            }
        });
    }

    @Test
    public void testRemoveExisting() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SPIN_LOCK_TIMEOUT, 1);
            spinLockTimeout = 1;
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);
                assertReader(engine, x);
                assertWriter(engine, x);
                engine.dropTableOrViewOrMatView(path, x);
                Assert.assertEquals(TableUtils.TABLE_DOES_NOT_EXIST, engine.getTableStatus(path, x));

                try {
                    engine.getReader(x);
                    Assert.fail();
                } catch (CairoException ignored) {
                }

                try {
                    getWriter(x);
                    Assert.fail();
                } catch (CairoException ignored) {
                }
            }
        });
    }

    @Test
    public void testRemoveNewTable() {
        try (CairoEngine engine = new CairoEngine(configuration)) {
            TableToken x = createX(engine);
            engine.dropTableOrViewOrMatView(path, x);
            Assert.assertEquals(TableUtils.TABLE_DOES_NOT_EXIST, engine.getTableStatus(path, x));
        }
    }

    @Test
    public void testRemoveNonExisting() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                createY(engine);
                try {
                    engine.dropTableOrViewOrMatView(path, engine.verifyTableName("x"));
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
                }
            }
        });
    }

    @Test
    public void testRemoveWhenReaderBusy() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);
                try (TableReader reader = engine.getReader(x)) {
                    Assert.assertNotNull(reader);
                    try {
                        engine.dropTableOrViewOrMatView(path, x);
                        Assert.fail();
                    } catch (CairoException ignored) {
                    }
                }
            }
        });
    }

    @Test
    public void testRemoveWhenWriterBusy() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);
                try (TableWriter writer = getWriter(engine, x.getTableName())) {
                    Assert.assertNotNull(writer);
                    try {
                        engine.dropTableOrViewOrMatView(path, x);
                        Assert.fail();
                    } catch (CairoException ignored) {
                    }
                }
            }
        });
    }

    @Test
    public void testRenameExisting() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);
                assertWriter(engine, x);
                assertReader(engine, x);


                try (MemoryMARW mem = Vm.getCMARWInstance()) {
                    TableToken y = engine.rename(securityContext, path, mem, "x", otherPath, "y");

                    assertWriter(engine, y);
                    assertReader(engine, y);

                    Assert.assertTrue(engine.clear());
                }
            }
        });
    }

    @Test
    public void testRenameExternallyLockedTable() throws Exception {
        assertMemoryLeak(() -> {
            TableToken x = createX(engine);
            try (TableWriter ignored1 = newOffPoolWriter(configuration, "x")) {

                try (CairoEngine engine = new CairoEngine(configuration)) {
                    try {
                        getWriter(x);
                        Assert.fail();
                    } catch (CairoException ignored) {
                    }

                    try (MemoryMARW mem = Vm.getCMARWInstance()) {
                        engine.rename(securityContext, path, mem, "x", otherPath, "y");
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "table busy [reason=missing or owned by other process]");
                    }
                }
            }
        });
    }

    @Test
    public void testRenameFail() throws Exception {
        assertMemoryLeak(() -> {

            TestFilesFacade ff = new TestFilesFacade() {
                int counter = 1;

                @Override
                public int rename(LPSZ from, LPSZ to) {
                    return counter-- <= 0 && super.rename(from, to) == Files.FILES_RENAME_OK ? Files.FILES_RENAME_OK : Files.FILES_RENAME_ERR_OTHER;
                }

                @Override
                public boolean wasCalled() {
                    return counter < 1;
                }
            };
            AbstractCairoTest.ff = ff;

            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    MemoryMARW mem = Vm.getCMARWInstance()
            ) {
                TableToken x = createX(engine);

                assertReader(engine, x);
                assertWriter(engine, x);

                try {
                    engine.rename(securityContext, path, mem, "x", otherPath, "y");
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not rename");
                }

                assertReader(engine, x);
                assertWriter(engine, x);
                TableToken y = engine.rename(securityContext, path, mem, "x", otherPath, "y");
                assertReader(engine, y);
                assertWriter(engine, y);
            }

            Assert.assertTrue(ff.wasCalled());
        });
    }

    @Test
    public void testRenameNonExisting() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "z", PartitionBy.NONE).col("a", ColumnType.INT);
            AbstractCairoTest.create(model);

            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    MemoryMARW mem = Vm.getCMARWInstance()
            ) {
                engine.rename(securityContext, path, mem, "x", otherPath, "y");
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "does not exist");
            }
        });
    }

    @Test
    public void testRenameToExistingTarget() throws Exception {
        assertMemoryLeak(() -> {

            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);
                TableToken y = createY(engine);

                assertWriter(engine, x);
                assertReader(engine, x);
                try (MemoryMARW mem = Vm.getCMARWInstance()) {
                    engine.rename(securityContext, path, mem, "x", otherPath, "y");
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "exists");
                }
                assertWriter(engine, x);
                assertReader(engine, x);

                assertReader(engine, y);
                assertWriter(engine, y);
            }
        });
    }

    @Test
    public void testRoleSwitchWaitingForCurrentReadHold() throws Exception {
        // Only an execution that holds the role-switch read lock while another thread waits for the write lock learns
        // that the role switch waits for it: not without a waiting writer, not without a read hold of its own, and not
        // on the writer's own thread, whose read acquire under the write lock is a downgrade.
        final long hangBoundSeconds = 60;
        final Lock readLock = engine.getRoleSwitchReadLock();
        final Lock writeLock = engine.getRoleSwitchWriteLock();
        Assert.assertFalse(engine.isRoleSwitchWaitingForCurrentReadHold());

        // the writer's own thread
        writeLock.lock();
        try {
            Assert.assertFalse(engine.isRoleSwitchWaitingForCurrentReadHold());
            readLock.lock();
            try {
                Assert.assertFalse(engine.isRoleSwitchWaitingForCurrentReadHold());
            } finally {
                readLock.unlock();
            }
        } finally {
            writeLock.unlock();
        }

        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicBoolean isWriterLocked = new AtomicBoolean();
        final Thread writer = new Thread(() -> {
            try {
                if (writeLock.tryLock(hangBoundSeconds, TimeUnit.SECONDS)) {
                    isWriterLocked.set(true);
                    writeLock.unlock();
                }
            } catch (Throwable th) {
                error.compareAndSet(null, th);
            }
        }, "role-switch-writer");

        // this thread holds the read lock
        readLock.lock();
        try {
            Assert.assertFalse(engine.isRoleSwitchWaitingForCurrentReadHold());
            writer.start();
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(hangBoundSeconds);
            while (!engine.isRoleSwitchWaitingForCurrentReadHold()) {
                Assert.assertTrue("the writer did not wait for the read hold", System.nanoTime() < deadline);
                Os.pause();
            }
        } finally {
            readLock.unlock();
        }
        writer.join();
        Assert.assertNull(error.get());
        Assert.assertTrue(isWriterLocked.get());
        Assert.assertFalse(engine.isRoleSwitchWaitingForCurrentReadHold());

        // another thread holds the read lock, this one none
        final CountDownLatch isReadHeld = new CountDownLatch(1);
        final CountDownLatch isReadReleaseRequested = new CountDownLatch(1);
        final Thread reader = new Thread(() -> {
            try {
                readLock.lock();
                try {
                    isReadHeld.countDown();
                    if (!isReadReleaseRequested.await(hangBoundSeconds, TimeUnit.SECONDS)) {
                        throw new AssertionError("the read hold was not released in time");
                    }
                } finally {
                    readLock.unlock();
                }
            } catch (Throwable th) {
                error.compareAndSet(null, th);
            }
        }, "role-switch-reader");
        isWriterLocked.set(false);
        final Thread secondWriter = new Thread(() -> {
            try {
                if (writeLock.tryLock(hangBoundSeconds, TimeUnit.SECONDS)) {
                    isWriterLocked.set(true);
                    writeLock.unlock();
                }
            } catch (Throwable th) {
                error.compareAndSet(null, th);
            }
        }, "role-switch-writer");
        reader.start();
        try {
            Assert.assertTrue(isReadHeld.await(hangBoundSeconds, TimeUnit.SECONDS));
            secondWriter.start();
            // a new reader is refused once the writer waits
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(hangBoundSeconds);
            while (readLock.tryLock()) {
                readLock.unlock();
                Assert.assertTrue("the writer did not wait for the read hold", System.nanoTime() < deadline);
                Os.pause();
            }
            Assert.assertFalse(engine.isRoleSwitchWaitingForCurrentReadHold());
        } finally {
            isReadReleaseRequested.countDown();
            reader.join();
            secondWriter.join();
        }
        Assert.assertNull(error.get());
        Assert.assertTrue(isWriterLocked.get());
        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
    }

    @Test
    public void testTableMetadataDoesNotRepairOnTransientlyMissingDirectory() throws Exception {
        assertMemoryLeak(() -> assertOpenDoesNotRepairOnTransientlyMissingDirectory(TableOpen.GET_TABLE_METADATA));
    }

    @Test
    public void testTableMetadataDoesNotRepairTableRenamedAway() throws Exception {
        assertMemoryLeak(() -> assertOpenDoesNotRepairTableRenamedAway(TableOpen.GET_TABLE_METADATA));
    }

    @Test
    public void testTableMetadataOfLockedTableFailsWithoutTakingWriter() throws Exception {
        assertMemoryLeak(() -> assertOpenOfLockedTableFails(TableOpen.GET_TABLE_METADATA));
    }

    @Test
    public void testTableMetadataRepairsNonWalTableAfterMetaSwapCrash() throws Exception {
        assertMemoryLeak(() -> assertOpenRepairsNonWalTableAfterMetaSwapCrash(TableOpen.GET_TABLE_METADATA));
    }

    @Test
    public void testTheMaintenanceJobDoesNotObstructTableLocking() throws Exception {
        final String tableName = testName.getMethodName();
        assertMemoryLeak(() -> {
            // the test relies on negative inactive writer TTL - we want the maintenance job to always close idle writers
            assert engine.getConfiguration().getInactiveWriterTTL() < 0;

            try (WorkerPool workerPool = new TestWorkerPool(1, configuration.getMetrics())) {
                TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                        .col("a", ColumnType.BYTE)
                        .col("b", ColumnType.STRING)
                        .timestamp("ts");
                Job job = new ServerMain.EngineMaintenanceJob(engine);
                workerPool.assign(job);
                workerPool.start();

                Rnd rnd = new Rnd();
                for (int i = 0; i < 50; i++) {
                    createTable(model);// create a table eligible for maintenance
                    Os.sleep(rnd.nextInt(10)); // give the maintenance job a chance to run
                    execute("drop table " + tableName); // drop the table. this should always pass. regardless of the maintenance job.
                }
            }
        });
    }

    @Test
    public void testTryRepairTablePropagatesCairoErrorOnSyncFailureDuringRepair() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            // Case 1: clearTodoLog() sync failure during meta-swap repair (getReaderWithRepair).
            execute("CREATE TABLE t_sync_fail (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_sync_fail VALUES (1, '2024-01-01T00:00:00.000000Z')");
            final TableToken tt = engine.verifyTableName("t_sync_fail");
            RecoveryCoordinatorTest.crashMetaSwap(tt, false);

            spinLockTimeout = 1;
            final AtomicBoolean isTodoSyncFailArmed = new AtomicBoolean(true);
            final FilesFacade prevFf = AbstractCairoTest.ff;
            final AtomicReference<Long> todoFd = new AtomicReference<>(-1L);
            AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                @Override
                public void fsync(long fd) {
                    if (fd == todoFd.get() && isTodoSyncFailArmed.compareAndSet(true, false)) {
                        throw CairoException.dataSyncFailureOfFd(this, fd, 5, "fsync", "injected EIO");
                    }
                    super.fsync(fd);
                }

                @Override
                public void msync(long addr, long len, boolean async) {
                    if (!async && isTodoSyncFailArmed.compareAndSet(true, false)) {
                        throw CairoException.dataSyncFailureOfMapping(this, addr, 5, "msync", "injected EIO");
                    }
                    super.msync(addr, len, async);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    final long fd = super.openRW(name, opts);
                    if (Utf8s.endsWithAscii(name, TableUtils.TODO_FILE_NAME)) {
                        todoFd.set(fd);
                    }
                    return fd;
                }
            };
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                // Engine starts healthy; msync/fsync fails during clearTodoLog() and poisons the engine.
                // tryRepairTable must propagate CairoError instead of swallowing it into rethrow.
                Assert.assertFalse(engine.isDurabilityFailed());
                try (TableReader ignored = engine.getReaderWithRepair(tt)) {
                    Assert.fail("expected CairoError when repair triggers a data sync failure");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getMessage(), "injected EIO");
                }
                capture.drain();
                capture.assertLogged("table repair failed [table=");
                Assert.assertTrue(engine.isDurabilityFailed());
                Assert.assertEquals(0, engine.getBusyWriterCount());
            } finally {
                capture.stop();
                AbstractCairoTest.ff = prevFf;
                engine.resetDurabilityFailure();
            }

            // Case 2: TxWriter.rollbackTornLiveArea() fsync and msync EIO on both direct getWriter()
            // and getReader() torn-_txn repair. TableWriter.<init> must convert fatal data-sync
            // CairoException directly to CairoError, and tryRepairTable must propagate it instead of rethrow.
            for (boolean isFailFsync : new boolean[]{true, false}) {
                for (boolean isDirectWriter : new boolean[]{true, false}) {
                    final String tableName = (isDirectWriter ? "t_torn_writer_" : "t_torn_reader_")
                            + (isFailFsync ? "fsync" : "msync");
                    execute("CREATE TABLE " + tableName + " (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("INSERT INTO " + tableName + " VALUES (1, '2024-01-01T00:00:00.000000Z')");
                    execute("INSERT INTO " + tableName + " VALUES (2, '2024-01-02T00:00:00.000000Z')");
                    final TableToken tornToken = engine.verifyTableName(tableName);
                    engine.clear();
                    TableReadFailTest.tearLiveTxnArea(tornToken);

                    final AtomicBoolean isRollbackSyncFailArmed = new AtomicBoolean(true);
                    final AtomicReference<Long> txnFd = new AtomicReference<>(-1L);
                    AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                        @Override
                        public void fsync(long fd) {
                            if (isFailFsync && fd == txnFd.get() && isRollbackSyncFailArmed.compareAndSet(true, false)) {
                                throw CairoException.dataSyncFailureOfFd(this, fd, 5, "fsync", "injected rollback EIO");
                            }
                            super.fsync(fd);
                        }

                        @Override
                        public void msync(long addr, long len, boolean async) {
                            if (!isFailFsync && !async && txnFd.get() != -1L && isRollbackSyncFailArmed.compareAndSet(true, false)) {
                                throw CairoException.dataSyncFailureOfMapping(this, addr, 5, "msync", "injected rollback EIO");
                            }
                            super.msync(addr, len, async);
                        }

                        @Override
                        public long openRW(LPSZ name, int opts) {
                            final long fd = super.openRW(name, opts);
                            if (Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME)) {
                                txnFd.set(fd);
                            }
                            return fd;
                        }
                    };
                    try {
                        Assert.assertFalse(engine.isDurabilityFailed());
                        try (AutoCloseable ignored = isDirectWriter
                                ? engine.getWriter(tornToken, "test")
                                : engine.getReader(tornToken)) {
                            Assert.fail("expected CairoError when torn-_txn rollback hits data sync failure");
                        } catch (CairoError expected) {
                            TestUtils.assertContains(expected.getMessage(), "injected rollback EIO");
                        }
                        Assert.assertFalse(isRollbackSyncFailArmed.get());
                        Assert.assertTrue(engine.isDurabilityFailed());
                        Assert.assertEquals(0, engine.getBusyWriterCount());
                    } finally {
                        AbstractCairoTest.ff = prevFf;
                        engine.resetDurabilityFailure();
                    }
                }
            }

            // Case 3: Non-fatal failure during repair (non-data-sync exception) must still rethrow the
            // original read CairoException without poisoning the engine.
            execute("CREATE TABLE t_nonfatal_repair (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_nonfatal_repair VALUES (1, '2024-01-01T00:00:00.000000Z')");
            final TableToken nonFatalToken = engine.verifyTableName("t_nonfatal_repair");
            RecoveryCoordinatorTest.crashMetaSwap(nonFatalToken, false);

            final AtomicBoolean isRenameFailArmed = new AtomicBoolean(true);
            AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                @Override
                public int rename(LPSZ from, LPSZ to) {
                    if (Utf8s.endsWithAscii(to, TableUtils.META_FILE_NAME) && isRenameFailArmed.compareAndSet(true, false)) {
                        return Files.FILES_RENAME_ERR_OTHER;
                    }
                    return super.rename(from, to);
                }
            };
            final LogCapture nonFatalCapture = new LogCapture();
            nonFatalCapture.start();
            try {
                try (TableReader ignored = engine.getReaderWithRepair(nonFatalToken)) {
                    Assert.fail("expected original CairoException when repair fails with non-fatal error");
                } catch (CairoException expected) {
                    Assert.assertFalse(engine.isDurabilityFailed());
                    TestUtils.assertContains(expected.getFlyweightMessage(), "could not open, file does not exist");
                }
                nonFatalCapture.drain();
                nonFatalCapture.assertLogged("table repair failed [table=");
                Assert.assertFalse(isRenameFailArmed.get());
                Assert.assertEquals(0, engine.getBusyWriterCount());
            } finally {
                nonFatalCapture.stop();
                AbstractCairoTest.ff = prevFf;
            }
        });
    }

    @Test
    public void testWrongReaderVersion() throws Exception {

        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration)) {
                TableToken x = createX(engine);

                assertWriter(engine, x);
                try {
                    engine.getReader(x, 2, null);
                    Assert.fail();
                } catch (TableReferenceOutOfDateException ignored) {
                }
                Assert.assertTrue(engine.clear());
            }
        });
    }

    // A failed flush of a file under root, by its descriptor and by its mapping, stops owner and not bystander
    private static void assertFailedFlushOfFileStopsOnly(FilesFacade ff, File root, CairoEngine owner, CairoEngine bystander) {
        final long size = Files.PAGE_SIZE;
        try (Path path = new Path().of(root.getAbsolutePath()).concat("a.d")) {
            final long fd = Files.openRW(path.$());
            Assert.assertTrue(fd > -1);
            try {
                Assert.assertTrue(Files.allocate(fd, size));
                final long address = Files.mmap(fd, size, 0, Files.MAP_RW, MemoryTag.MMAP_DEFAULT);
                try {
                    CairoException.dataSyncFailureOfMapping(ff, address, 5, "msync", "injected");
                    Assert.assertTrue(owner.isDurabilityFailed());
                    Assert.assertFalse("[failure=" + bystander.getDurabilityFailure() + ']', bystander.isDurabilityFailed());
                    owner.resetDurabilityFailure();

                    CairoException.dataSyncFailureOfFd(ff, fd, 5, "fdatasync", "injected");
                    Assert.assertTrue(owner.isDurabilityFailed());
                    Assert.assertFalse("[failure=" + bystander.getDurabilityFailure() + ']', bystander.isDurabilityFailed());
                    owner.resetDurabilityFailure();
                } finally {
                    Files.munmap(address, size, MemoryTag.MMAP_DEFAULT);
                }
            } finally {
                Files.close(fd);
            }
        }
    }

    private static void assertDurabilityPoisonedAction(TestUtils.LeakProneCode action) throws Exception {
        try {
            action.run();
            Assert.fail("expected CairoError on durability-poisoned engine");
        } catch (CairoError expected) {
            TestUtils.assertContains(expected.getMessage(), "engine is poisoned by a failed durability barrier");
        }
    }

    // Runs the code and asserts that the thread requests no writer of the named table and that
    // nothing starts a table repair
    private static void assertNoRepair(
            CairoEngine engine,
            long threadId,
            String tableName,
            TestUtils.LeakProneCode code
    ) throws Exception {
        final AtomicBoolean hasRequestedWriter = new AtomicBoolean();
        engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
            if (thread == threadId
                    && factoryType == PoolListener.SRC_WRITER
                    && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE || event == PoolListener.EV_CREATE_EX)
                    && tableToken != null
                    && tableToken.getTableName().equals(tableName)) {
                hasRequestedWriter.set(true);
            }
        });
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            code.run();
            Assert.assertFalse("the thread requested the writer of " + tableName, hasRequestedWriter.get());
            // the pool reports a busy writer with no event, so only the log shows a repair that
            // found the writer busy
            capture.drain();
            capture.assertNotLogged("starting table repair [table=");
            capture.assertNotLogged("table repair failed [table=");
        } finally {
            capture.stop();
            engine.setPoolListener(null);
        }
    }

    // A thread opens the non-WAL table and pauses after its last verifyTableToken(), while the test
    // thread renames the table away and unlocks its pools. The resumed open finds no table
    // directory: it fails as a missing table, requests no writer and starts no repair.
    private static void assertOpenDoesNotRepairTableRenamedAway(TableOpen open) throws Exception {
        final File dbRoot = temp.newFolder("renamed_away_" + open.name().toLowerCase());
        final DefaultTestCairoConfiguration testConfig = new DefaultTestCairoConfiguration(dbRoot.getAbsolutePath());
        final CountDownLatch verified = new CountDownLatch(1);
        final CountDownLatch renamed = new CountDownLatch(1);
        final AtomicReference<Thread> armedThread = new AtomicReference<>();
        final AtomicInteger verifyCalls = new AtomicInteger();
        final AtomicReference<Throwable> openError = new AtomicReference<>();

        try (CairoEngine testEngine = new CairoEngine(testConfig) {
            @Override
            public void verifyTableToken(TableToken tableToken) {
                // counts the calls that throw too: a call after the pause throws once the table is
                // renamed, and must still fail the count check below
                final boolean isPauseCall = Thread.currentThread() == armedThread.get()
                        && tableToken.getTableName().equals("t")
                        && verifyCalls.incrementAndGet() == open.verifyCallsBeforeFileOpen;
                super.verifyTableToken(tableToken);
                if (isPauseCall) {
                    verified.countDown();
                    try {
                        Assert.assertTrue("timed out waiting for rename", renamed.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                }
            }
        }) {
            testEngine.execute("CREATE TABLE t (a INT)");
            testEngine.execute("INSERT INTO t VALUES (1)");
            final TableToken tt = testEngine.verifyTableName("t");
            Assert.assertFalse(tt.isWal());
            testEngine.releaseInactive();

            final Thread openThread = new Thread(() -> {
                try {
                    final String columns = open.readColumns(testEngine, tt);
                    Assert.fail(open + " read the columns of the table renamed away: " + columns);
                } catch (Throwable th) {
                    openError.set(th);
                } finally {
                    // an open that never pauses must not leave the test thread waiting
                    verified.countDown();
                    Path.clearThreadLocals();
                }
            }, "renamed-away-open");
            armedThread.set(openThread);

            assertNoRepair(testEngine, openThread.threadId(), "t", () -> {
                try {
                    openThread.start();
                    Assert.assertTrue("timed out waiting for verifyTableToken", verified.await(30, TimeUnit.SECONDS));
                    testEngine.execute("RENAME TABLE t TO t_tmp");
                } finally {
                    renamed.countDown();
                    // join on the failure paths too, so the engine does not close while the open runs
                    openThread.join(30_000);
                }
                Assert.assertFalse("the open thread did not finish", openThread.isAlive());
            });
            Assert.assertEquals("verifyTableToken() calls of " + open, open.verifyCallsBeforeFileOpen, verifyCalls.get());
            if (!(openError.get() instanceof CairoException e)) {
                throw new AssertionError("expected a missing table, got: " + openError.get(), openError.get());
            }
            TestUtils.assertEquals("table does not exist [table=t]", e.getFlyweightMessage());
            Assert.assertTrue(e.isTableDoesNotExist());

            testEngine.execute("RENAME TABLE t_tmp TO t");
            testEngine.execute("INSERT INTO t VALUES (2)");
            try (TableReader reader = testEngine.getReader("t")) {
                TestUtils.assertReader("""
                        a
                        1
                        2
                        """, reader, new StringSink());
            }
        }
    }

    // The test thread locks the readers and the metadata of a table, as the purge of a dropped
    // table does before it takes the writer. DROP and RENAME, too, lock the metadata before the
    // writer. The lock says nothing about the table's files, so the open fails as busy without
    // opening the writer to repair the table, which would make the lock holder fail to take it.
    private static void assertOpenOfLockedTableFails(TableOpen open) throws Exception {
        execute("CREATE TABLE plain (a INT)");
        execute("CREATE TABLE partitioned (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("CREATE TABLE wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalQueue();
        assertOpenOfLockedTableFails(open, "plain", false, "a:INT");
        assertOpenOfLockedTableFails(open, "partitioned", false, "a:INT, ts:TIMESTAMP");
        assertOpenOfLockedTableFails(open, "wal", true, "a:INT, ts:TIMESTAMP");
    }

    // once unlocked, the table opens with the expected columns
    private static void assertOpenOfLockedTableFails(
            TableOpen open,
            String tableName,
            boolean isWal,
            String expectedColumns
    ) throws Exception {
        final TableToken tt = engine.verifyTableName(tableName);
        Assert.assertEquals(isWal, tt.isWal());
        assertNoRepair(engine, Thread.currentThread().threadId(), tableName, () -> {
            Assert.assertTrue(engine.lockReadersAndMetadata(tt));
            try {
                final String columns = open.readColumns(engine, tt);
                Assert.fail(open + " read the columns of the locked table " + tableName + ": " + columns);
            } catch (EntryLockedException e) {
                TestUtils.assertEquals("table busy [reason=unknown]", e.getFlyweightMessage());
            } finally {
                engine.unlockReadersAndMetadata(tt);
            }
        });
        Assert.assertEquals(expectedColumns, open.readColumns(engine, tt));
    }

    private static void assertRejected(TestUtils.LeakProneCode code, String message) throws Exception {
        try {
            code.run();
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(0, e.getPosition());
            TestUtils.assertEquals(message, e.getFlyweightMessage());
        }
    }

    // the columns of the metadata as name:TYPE, separated by commas
    private static String columnsOf(TableMetadata metadata) {
        final StringSink sink = new StringSink();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(metadata.getColumnName(i)).put(':').put(ColumnType.nameOf(metadata.getColumnType(i)));
        }
        return sink.toString();
    }

    private static boolean isCalledFrom(String methodName) {
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (methodName.equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isPresentInTableDir(TableToken tableToken, String fileName) {
        return configuration.getFilesFacade().exists(path.of(configuration.getDbRoot()).concat(tableToken).concat(fileName).$());
    }

    private static CairoConfiguration syncConfiguration(File root, FilesFacade ff) {
        return new DefaultTestCairoConfiguration(root.getAbsolutePath()) {
            @Override
            public int getCommitMode() {
                return CommitMode.SYNC;
            }

            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };
    }

    private static void waitForTableStatus(int status) {
        while (engine.getTableStatus("x") != status) {
            Os.sleep(50);
        }
    }

    // The open finds no directory of the non-WAL table, which is back by the time the open handles
    // the failure, as when RENAME moves the table away and back. The open fails as a missing table,
    // requests no writer and starts no repair, and the table stays writable.
    private void assertOpenDoesNotRepairOnTransientlyMissingDirectory(TableOpen open) throws Exception {
        execute("CREATE TABLE t (a INT)");
        execute("INSERT INTO t VALUES (1)");
        final TableToken tt = engine.verifyTableName("t");
        Assert.assertFalse(tt.isWal());
        engine.releaseInactive();

        final long testThread = Thread.currentThread().threadId();
        final AtomicBoolean isMissingDirectoryPending = new AtomicBoolean(true);
        final FilesFacade prevFf = AbstractCairoTest.ff;
        AbstractCairoTest.ff = new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                if (Thread.currentThread().threadId() == testThread
                        && Utf8s.containsAscii(path, tt.getDirName())
                        && isMissingDirectoryPending.compareAndSet(true, false)) {
                    return false;
                }
                return super.exists(path);
            }

            @Override
            public long openRO(LPSZ name) {
                if (Thread.currentThread().threadId() == testThread
                        && isMissingDirectoryPending.get()
                        && Utf8s.containsAscii(name, tt.getDirName())
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        try {
            assertNoRepair(engine, testThread, "t", () -> {
                try {
                    final String columns = open.readColumns(engine, tt);
                    Assert.fail(open + " read the columns of the table with no directory: " + columns);
                } catch (CairoException e) {
                    TestUtils.assertEquals("table does not exist [table=t]", e.getFlyweightMessage());
                    Assert.assertTrue(e.isTableDoesNotExist());
                }
            });
        } finally {
            AbstractCairoTest.ff = prevFf;
        }
        execute("INSERT INTO t VALUES (2)");
        assertQuery("t")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        a
                        1
                        2
                        """);
    }

    // A crash between the two renames of the writer's metadata swap leaves a non-WAL table with no
    // _meta, only _meta.prev and a _todo_ armed to restore it. The open cannot load the table, so it
    // opens the writer, which restores _meta, and loads the table again.
    private void assertOpenRepairsNonWalTableAfterMetaSwapCrash(TableOpen open) throws Exception {
        execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
        final TableToken tt = engine.verifyTableName("t");
        Assert.assertFalse(tt.isWal());
        RecoveryCoordinatorTest.crashMetaSwap(tt, false);
        Assert.assertFalse(isPresentInTableDir(tt, TableUtils.META_FILE_NAME));
        Assert.assertTrue(isPresentInTableDir(tt, TableUtils.META_PREV_FILE_NAME));

        // the load of the missing _meta gives up after the spin lock timeout, and not after the
        // default 5 seconds
        spinLockTimeout = 1;
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            Assert.assertEquals("a:INT, ts:TIMESTAMP", open.readColumns(engine, tt));
            capture.drain();
            capture.assertLogged("starting table repair [table=t~, cause=");
        } finally {
            capture.stop();
        }
        Assert.assertTrue(isPresentInTableDir(tt, TableUtils.META_FILE_NAME));
        Assert.assertFalse(isPresentInTableDir(tt, TableUtils.META_PREV_FILE_NAME));
        assertQuery("t")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns("""
                        a\tts
                        1\t2024-01-01T00:00:00.000000Z
                        2\t2024-01-02T00:00:00.000000Z
                        """);
    }

    private void assertReader(CairoEngine engine, TableToken name) {
        try (TableReader reader = engine.getReader(name)) {
            Assert.assertNotNull(reader);
        }
    }

    private void assertWriter(CairoEngine engine, TableToken name) {
        try (TableWriter w = engine.getWriter(name, "testing")) {
            Assert.assertNotNull(w);
        }
    }

    private TableToken createX(CairoEngine engine) {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("a", ColumnType.INT);
        return TestUtils.createTable(engine, model);
    }

    private TableToken createY(CairoEngine engine) {
        TableModel model = new TableModel(configuration, "y", PartitionBy.NONE).col("b", ColumnType.INT);
        return TestUtils.createTable(engine, model);
    }

    // The engine's calls that open a table and repair a non-WAL table they cannot load
    private enum TableOpen {
        GET_READER_WITH_REPAIR(2) {
            @Override
            String readColumns(CairoEngine engine, TableToken tableToken) {
                try (TableReader reader = engine.getReaderWithRepair(tableToken)) {
                    return columnsOf(reader.getMetadata());
                }
            }
        },
        GET_TABLE_METADATA(1) {
            @Override
            String readColumns(CairoEngine engine, TableToken tableToken) {
                try (TableMetadata metadata = engine.getTableMetadata(tableToken)) {
                    return columnsOf(metadata);
                }
            }
        };

        // the verifyTableToken() calls the open makes before it reads the table's files:
        // getReaderWithRepair() verifies the token, and so does the getReader() it calls
        final int verifyCallsBeforeFileOpen;

        TableOpen(int verifyCallsBeforeFileOpen) {
            this.verifyCallsBeforeFileOpen = verifyCallsBeforeFileOpen;
        }

        // opens the table, closes it, and returns columnsOf() of its metadata
        abstract String readColumns(CairoEngine engine, TableToken tableToken);
    }
}
