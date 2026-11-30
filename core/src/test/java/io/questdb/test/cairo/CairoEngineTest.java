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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableFlagResolver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.mp.Job;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.TelemetryTask;
import io.questdb.test.AbstractCairoTest;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.TABLE_EXISTS;
import static io.questdb.cairo.TableUtils.TABLE_RESERVED;
import static org.junit.Assert.*;

public class CairoEngineTest extends AbstractCairoTest {

    private static Path otherPath = new Path();
    private static Path path = new Path();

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
    public void testGetReaderWithRepairDoesNotRepairOnLockedOrMissingTable() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Locked table: getReaderWithRepair() must propagate EntryLockedException without
            //    starting a repair or touching the writer pool.
            execute("CREATE TABLE t_locked (a INT)");
            final TableToken lockedToken = engine.verifyTableName("t_locked");
            Assert.assertFalse(lockedToken.isWal());
            final long testThread = Thread.currentThread().threadId();
            final AtomicBoolean hasTakenWriter = new AtomicBoolean();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (thread == testThread
                        && factoryType == PoolListener.SRC_WRITER
                        && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                        && tableToken != null
                        && tableToken.getTableName().equals("t_locked")) {
                    hasTakenWriter.set(true);
                }
            });
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                Assert.assertTrue(engine.lockReadersAndMetadata(lockedToken));
                try (TableReader ignore = engine.getReaderWithRepair(lockedToken)) {
                    Assert.fail("expected getReaderWithRepair on locked table to fail");
                } catch (EntryLockedException e) {
                    TestUtils.assertEquals("table busy [reason=unknown]", e.getFlyweightMessage());
                } finally {
                    engine.unlockReadersAndMetadata(lockedToken);
                }
                capture.drain();
                capture.assertNotLogged("starting table repair [table=");
                capture.assertNotLogged("table repair failed [table=");
            } finally {
                capture.stop();
                engine.setPoolListener(null);
            }
            Assert.assertFalse("getReaderWithRepair took the writer of locked table", hasTakenWriter.get());

            // 2. Missing directory race (verifyTableToken passes, then concurrent RENAME removes
            //    the directory before readerPool.get opens _meta): must throw tableDoesNotExist
            //    without starting a repair or taking a writer.
            assertMissingDirectoryAfterVerifyDoesNotRepair(true);
        });
    }

    @Test
    public void testGetReaderWithRepairRepairsNonWalTableAfterMetaSwapCrash() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_swap (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_swap VALUES (1, '2024-01-01T00:00:00.000000Z')");
            final TableToken swapToken = engine.verifyTableName("t_swap");
            Assert.assertFalse(swapToken.isWal());
            RecoveryCoordinatorTest.crashMetaSwap(swapToken, false);
            Assert.assertFalse(isPresentInTableDir(swapToken, TableUtils.META_FILE_NAME));
            spinLockTimeout = 1;
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                try (TableReader reader = engine.getReaderWithRepair(swapToken)) {
                    Assert.assertEquals(1, reader.size());
                }
                capture.drain();
                capture.assertLogged("starting table repair [table=t_swap~, cause=");
            } finally {
                capture.stop();
            }
            Assert.assertTrue(isPresentInTableDir(swapToken, TableUtils.META_FILE_NAME));
            assertQuery("t_swap")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNonWalRenameDropsOldNameBeforeUnlockingPools() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT)");
            execute("INSERT INTO t VALUES (1)");
            final AtomicBoolean tableMetadataUnlocked = new AtomicBoolean();
            final AtomicBoolean readerUnlocked = new AtomicBoolean();
            final AtomicBoolean oldTokenStillRegisteredOnUnlock = new AtomicBoolean();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (event == PoolListener.EV_UNLOCKED
                        && tableToken != null
                        && tableToken.getTableName().equals("t")) {
                    if (factoryType == PoolListener.SRC_TABLE_METADATA) {
                        tableMetadataUnlocked.set(true);
                    } else if (factoryType == PoolListener.SRC_READER) {
                        readerUnlocked.set(true);
                    }
                    if (engine.getTableTokenIfExists("t") != null) {
                        oldTokenStillRegisteredOnUnlock.set(true);
                    }
                }
            });
            try {
                execute("RENAME TABLE t TO t_tmp");
            } finally {
                engine.setPoolListener(null);
            }
            Assert.assertTrue("expected table metadata pool to unlock", tableMetadataUnlocked.get());
            Assert.assertTrue("expected reader pool to unlock", readerUnlocked.get());
            Assert.assertFalse(
                    "old table name was still registered when renameTable unlocked pools",
                    oldTokenStillRegisteredOnUnlock.get()
            );
            execute("RENAME TABLE t_tmp TO t");
            execute("INSERT INTO t VALUES (2)");
            assertQuery("t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            1
                            2
                            """);
        });
    }

    @Test
    public void testTableMetadataDoesNotRepairOnMissingDirectory() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Real concurrent check-then-open race: verifyTableToken() succeeds, then RENAME
            //    moves the table away and unlocks its pools before tableMetadataPool.get() runs.
            assertMissingDirectoryAfterVerifyDoesNotRepair(false);

            // 2. Rename-back race: loadMetadata() observes a missing directory while the table is
            //    valid again by the time catch (CairoException) runs. Must not repair or steal the
            //    writer from a subsequent INSERT.
            execute("CREATE TABLE t_back (a INT)");
            execute("INSERT INTO t_back VALUES (1)");
            final TableToken tt = engine.verifyTableName("t_back");
            Assert.assertFalse(tt.isWal());
            engine.releaseInactive();

            final long testThread = Thread.currentThread().threadId();
            final AtomicBoolean injectMissingOnce = new AtomicBoolean(true);
            final AtomicBoolean hasTakenWriter = new AtomicBoolean();
            final FilesFacade prevFf = AbstractCairoTest.ff;
            AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                @Override
                public boolean exists(LPSZ path) {
                    if (Thread.currentThread().threadId() == testThread
                            && Utf8s.containsAscii(path, tt.getDirName())
                            && injectMissingOnce.compareAndSet(true, false)) {
                        return false;
                    }
                    return super.exists(path);
                }

                @Override
                public long openRO(LPSZ name) {
                    if (Thread.currentThread().threadId() == testThread
                            && injectMissingOnce.get()
                            && Utf8s.containsAscii(name, tt.getDirName())
                            && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                        return -1;
                    }
                    return super.openRO(name);
                }
            };
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (thread == testThread
                        && factoryType == PoolListener.SRC_WRITER
                        && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                        && tableToken != null
                        && tableToken.getTableName().equals("t_back")) {
                    hasTakenWriter.set(true);
                }
            });
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                try (TableMetadata ignore = engine.getTableMetadata(tt)) {
                    Assert.fail("expected getTableMetadata to fail with table does not exist");
                } catch (CairoException e) {
                    Assert.assertTrue("expected tableDoesNotExist, got: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
                }
                capture.drain();
                capture.assertNotLogged("starting table repair [table=");
                capture.assertNotLogged("table repair failed [table=");
            } finally {
                capture.stop();
                engine.setPoolListener(null);
                AbstractCairoTest.ff = prevFf;
            }
            Assert.assertFalse("getTableMetadata took the writer on missing directory", hasTakenWriter.get());
            execute("INSERT INTO t_back VALUES (2)");
            assertQuery("t_back")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            1
                            2
                            """);
        });
    }

    @Test
    public void testTableMetadataOfLockedTableFailsWithoutTakingWriter() throws Exception {
        // The test thread locks the readers and the metadata of a table, as DROP and RENAME do before
        // they lock the writer. The lock says nothing about the table's files, so a read of the
        // metadata fails as busy at once: it does not open the writer to repair the table, which
        // would make the DDL's lock of the writer fail.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE plain (a INT)");
            execute("CREATE TABLE partitioned (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            assertTableMetadataOfLockedTableFails("plain", false, "a:INT");
            assertTableMetadataOfLockedTableFails("partitioned", false, "a:INT, ts:TIMESTAMP");
            assertTableMetadataOfLockedTableFails("wal", true, "a:INT, ts:TIMESTAMP");
        });
    }

    @Test
    public void testTableMetadataRepairsNonWalTableAfterMetaSwapCrash() throws Exception {
        // A crash between the two renames of the writer's metadata swap leaves a non-WAL table with
        // no _meta, only _meta.prev and a _todo_ armed to restore it. A read of the metadata cannot
        // load the table, so it opens the writer, which restores _meta, and reads again.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
            final TableToken tt = engine.verifyTableName("t");
            Assert.assertFalse(tt.isWal());
            RecoveryCoordinatorTest.crashMetaSwap(tt, false);
            Assert.assertFalse(isPresentInTableDir(tt, TableUtils.META_FILE_NAME));
            Assert.assertTrue(isPresentInTableDir(tt, TableUtils.META_PREV_FILE_NAME));

            // the read of the missing _meta gives up after the spin lock timeout, and not after the
            // default 5 seconds
            spinLockTimeout = 1;
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                try (TableMetadata metadata = engine.getTableMetadata(tt)) {
                    Assert.assertEquals("a:INT, ts:TIMESTAMP", columnsOf(metadata));
                }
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
        });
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

    // Pauses a reader/metadata thread right after verifyTableToken() while the main thread renames
    // the non-WAL table away and unlocks its pools, then resumes the thread into the pool open so
    // TableReaderMetadata.loadMetadata() observes the missing directory. Neither getTableMetadata()
    // nor getReaderWithRepair() may attempt table repair or acquire the writer pool.
    private static void assertMissingDirectoryAfterVerifyDoesNotRepair(boolean useReaderWithRepair) throws Exception {
        final File dbRoot = temp.newFolder(useReaderWithRepair ? "reader_missing_dir" : "meta_missing_dir");
        final DefaultTestCairoConfiguration testConfig = new DefaultTestCairoConfiguration(dbRoot.getAbsolutePath());
        final CountDownLatch verified = new CountDownLatch(1);
        final CountDownLatch renamed = new CountDownLatch(1);
        final AtomicReference<Thread> armedThread = new AtomicReference<>();
        final AtomicInteger verifyCalls = new AtomicInteger();
        final int targetVerifyCall = useReaderWithRepair ? 2 : 1;
        final AtomicBoolean hasTakenWriter = new AtomicBoolean();
        final AtomicReference<Throwable> readerError = new AtomicReference<>();

        try (CairoEngine testEngine = new CairoEngine(testConfig) {
            @Override
            public void verifyTableToken(TableToken tableToken) {
                super.verifyTableToken(tableToken);
                if (Thread.currentThread() == armedThread.get()
                        && tableToken.getTableName().equals("t")
                        && verifyCalls.incrementAndGet() == targetVerifyCall) {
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

            final Thread readerThread = new Thread(() -> {
                try {
                    if (useReaderWithRepair) {
                        try (TableReader ignore = testEngine.getReaderWithRepair(tt)) {
                            Assert.fail("expected getReaderWithRepair to fail with tableDoesNotExist");
                        }
                    } else {
                        try (TableMetadata ignore = testEngine.getTableMetadata(tt)) {
                            Assert.fail("expected getTableMetadata to fail with tableDoesNotExist");
                        }
                    }
                } catch (Throwable th) {
                    readerError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "missing-dir-reader");
            armedThread.set(readerThread);

            testEngine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (thread == readerThread.threadId()
                        && factoryType == PoolListener.SRC_WRITER
                        && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                        && tableToken != null
                        && tableToken.getTableName().equals("t")) {
                    hasTakenWriter.set(true);
                }
            });

            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                readerThread.start();
                Assert.assertTrue("timed out waiting for verifyTableToken", verified.await(30, TimeUnit.SECONDS));
                testEngine.execute("RENAME TABLE t TO t_tmp");
                renamed.countDown();
                readerThread.join(30_000);
                Assert.assertFalse("reader thread did not finish", readerThread.isAlive());
                capture.drain();
                capture.assertNotLogged("starting table repair [table=");
                capture.assertNotLogged("table repair failed [table=");
            } finally {
                renamed.countDown();
                capture.stop();
                testEngine.setPoolListener(null);
            }

            final Throwable th = readerError.get();
            Assert.assertNotNull("expected tableDoesNotExist exception", th);
            Assert.assertTrue("expected CairoException, got: " + th, th instanceof CairoException);
            Assert.assertTrue(
                    "expected tableDoesNotExist, got: " + ((CairoException) th).getFlyweightMessage(),
                    ((CairoException) th).isTableDoesNotExist()
            );
            Assert.assertFalse("reader thread took the writer during missing-dir race", hasTakenWriter.get());

            testEngine.execute("RENAME TABLE t_tmp TO t");
            testEngine.execute("INSERT INTO t VALUES (2)");
            try (TableReader reader = testEngine.getReader("t")) {
                TestUtils.assertReader("a\n1\n2\n", reader, new StringSink());
            }
        }
    }

    // Locks the readers and the metadata of the table, reads the metadata, and unlocks. The read
    // fails as busy, takes no writer of the table and starts no repair. Once unlocked, the table's
    // metadata holds the expected columns.
    private static void assertTableMetadataOfLockedTableFails(String tableName, boolean isWal, String expectedColumns) {
        final TableToken tt = engine.verifyTableName(tableName);
        Assert.assertEquals(isWal, tt.isWal());
        final long testThread = Thread.currentThread().threadId();
        final AtomicBoolean hasTakenWriter = new AtomicBoolean();
        engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
            if (thread == testThread
                    && factoryType == PoolListener.SRC_WRITER
                    && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                    && tableToken != null
                    && tableToken.getTableName().equals(tableName)) {
                hasTakenWriter.set(true);
            }
        });
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            Assert.assertTrue(engine.lockReadersAndMetadata(tt));
            try (TableMetadata ignore = engine.getTableMetadata(tt)) {
                Assert.fail("expected the metadata read of the locked table " + tableName + " to fail");
            } catch (EntryLockedException e) {
                TestUtils.assertEquals("table busy [reason=unknown]", e.getFlyweightMessage());
            } finally {
                engine.unlockReadersAndMetadata(tt);
            }
            capture.drain();
            capture.assertNotLogged("starting table repair [table=");
        } finally {
            capture.stop();
            engine.setPoolListener(null);
        }
        Assert.assertFalse("the metadata read took the writer of " + tableName, hasTakenWriter.get());
        try (TableMetadata metadata = engine.getTableMetadata(tt)) {
            Assert.assertEquals(expectedColumns, columnsOf(metadata));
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
}
