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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableFlagResolverImpl;
import io.questdb.cairo.TableNameRegistry;
import io.questdb.cairo.TableNameRegistryRO;
import io.questdb.cairo.TableNameRegistryRW;
import io.questdb.cairo.TableNameRegistryStore;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.GrowOnlyTableNameRegistryStore.OPERATION_ADD;
import static io.questdb.cairo.wal.WalUtils.CONVERT_FILE_NAME;
import static io.questdb.cairo.wal.WalUtils.TABLE_REGISTRY_NAME_FILE;
import static io.questdb.std.Files.FILES_RENAME_OK;

public class TableNameRegistryTest extends AbstractCairoTest {

    private static final int FUZZ_APPLY = 3;
    private static final int FUZZ_CREATE = 0;
    private static final int FUZZ_DROP = 2;
    private static final int FUZZ_RENAME = 1;
    private static final int FUZZ_SWEEP = 4;

    @Test
    public void testConcurrentCreateDrop() throws Exception {
        assertMemoryLeak(() -> {
            int iterations = 500;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            int dropThreads = 2;
            CyclicBarrier barrier = new CyclicBarrier(1 + dropThreads);
            ObjList<Thread> threads = new ObjList<>(1 + dropThreads);
            threads.add(new Thread(() -> {
                try {
                    barrier.await();
                    try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                        for (int j = 0; j < iterations; j++) {
                            try {
                                execute(
                                        "create table tab" + " (x int, ts timestamp) timestamp(ts) Partition by DAY "
                                                + " WAL ",
                                        executionContext
                                );
                            } catch (SqlException e) {
                                if (!Chars.contains(e.getFlyweightMessage(), "table already exists")) {
                                    throw e;
                                }
                            }
                        }
                    }
                } catch (Throwable e) {
                    ref.set(e);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            threads.getLast().start();

            AtomicBoolean done = new AtomicBoolean(false);

            for (int i = 0; i < dropThreads; i++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            while (!done.get()) {
                                try {
                                    execute("drop table tab", executionContext);
                                } catch (TableReferenceOutOfDateException e) {
                                    // this is fine, query will have to recompile
                                } catch (SqlException | CairoException e) {
                                    if (!Chars.contains(e.getFlyweightMessage(), "table does not exist")
                                            && !Chars.contains(e.getFlyweightMessage(), "could not lock")
                                            && !Chars.contains(e.getFlyweightMessage(), "table name is reserved")
                                            && !Chars.contains(e.getFlyweightMessage(), "could not remove table")) {
                                        throw e;
                                    }
                                }
                                Os.pause();
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.getLast().start();
            }


            threads.getQuick(0).join();
            done.set(true);

            for (int i = 1; i < threads.size(); i++) {
                threads.getQuick(i).join();
            }
            Assert.assertTrue(engine.reloadTableNames());

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }
        });
    }

    @Test
    public void testConcurrentCreateDropRemove() throws Exception {
        assertMemoryLeak(() -> {
            int threadCount = 3;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(2 * threadCount + 2);

            Rnd rnd = TestUtils.generateRandom(LOG);
            long[][] seeds = new long[threadCount][2];
            for (int i = 0; i < threadCount; i++) {
                seeds[i][0] = rnd.nextLong();
                seeds[i][1] = rnd.nextLong();
            }

            ObjList<Thread> threads = new ObjList<>(threadCount + 2);
            for (int i = 0; i < threadCount; i++) {
                int m = i;
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                try {
                                    execute("drop table tab" + j, executionContext);
                                } catch (TableReferenceOutOfDateException e) {
                                    // this is fine, query will have to recompile
                                } catch (SqlException | CairoException e) {
                                    if (
                                            !Chars.contains(e.getFlyweightMessage(), "table does not exist")
                                                    && !Chars.contains(e.getFlyweightMessage(), "could not lock")
                                                    && !Chars.contains(e.getFlyweightMessage(), "table name is reserved")
                                                    && !Chars.contains(e.getFlyweightMessage(), "could not remove table")
                                    ) {
                                        throw e;
                                    }
                                }
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(2 * i).start();

                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        Rnd r = new Rnd(seeds[m][0], seeds[m][1]);
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                boolean isWal = r.nextBoolean();
                                try {
                                    execute(
                                            "create table tab" + j + " (x int, ts timestamp) timestamp(ts) Partition by DAY "
                                                    + (!isWal ? "BYPASS" : "")
                                                    + " WAL ",
                                            executionContext
                                    );
                                } catch (SqlException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "table already exists");
                                    continue;
                                }

                                try {
                                    execute("drop table tab" + j, executionContext);
                                } catch (TableReferenceOutOfDateException e) {
                                    // this is fine, query will have to recompile
                                } catch (SqlException | CairoException e) {
                                    // Should never fail on drop table.
                                    if (!Chars.contains(e.getFlyweightMessage(), "table does not exist")
                                            && !Chars.contains(e.getFlyweightMessage(), "could not lock")
                                            && !Chars.contains(e.getFlyweightMessage(), "table name is reserved")
                                            && !Chars.contains(e.getFlyweightMessage(), "could not remove table")) {
                                        throw e;
                                    }
                                }
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(2 * i + 1).start();
            }

            // Drain WAL jobs
            AtomicBoolean done = new AtomicBoolean(false);

            threads.add(new Thread(() -> {
                final CheckWalTransactionsJob checkWalTransactionsJob = new CheckWalTransactionsJob(engine);
                try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                    barrier.await();
                    while (!done.get()) {
                        //noinspection StatementWithEmptyBody
                        while (walApplyJob.run()) {
                            // run until empty
                        }

                        checkWalTransactionsJob.run();

                        // run once again as there might be notifications to handle now
                        //noinspection StatementWithEmptyBody
                        while (walApplyJob.run()) {
                            // run until empty
                        }
                    }
                } catch (Throwable e) {
                    ref.set(e);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            threads.getLast().start();

            threads.add(new Thread(() -> {
                try (WalPurgeJob job = new WalPurgeJob(
                        engine,
                        engine.getConfiguration().getFilesFacade(),
                        engine.getConfiguration().getMicrosecondClock())
                ) {
                    barrier.await();
                    //noinspection StatementWithEmptyBody
                    while (!done.get() && job.run()) {
                        // run until empty
                    }
                } catch (Throwable e) {
                    ref.set(e);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            threads.getLast().start();

            for (int i = 0; i < threads.size() - 2; i++) {
                threads.getQuick(i).join();
            }
            done.set(true);
            for (int i = threads.size() - 2; i < threads.size(); i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }

            engine.reloadTableNames();
            drainWalQueue();

            engine.releaseInactive();
            drainPurgeJob();

            drainWalQueue();

            final ObjHashSet<TableToken> tableTokenBucket = new ObjHashSet<>();
            engine.getTableTokens(tableTokenBucket, true);
            if (!tableTokenBucket.isEmpty()) {
                Assert.assertEquals(formatTableDirs(tableTokenBucket), 0, tableTokenBucket.size());
            }
        });
    }

    @Test
    public void testConcurrentReadWriteAndReload() throws Exception {
        assertMemoryLeak(() -> {
            int threadCount = 2;
            // smaller workload on slow CI runners (Mac, Windows)
            int tableCount = Os.isLinux() ? 200 : 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier startBarrier = new CyclicBarrier(threadCount + 1);
            ObjList<Thread> threads = new ObjList<>(threadCount);
            SOCountDownLatch halted = new SOCountDownLatch(threadCount);
            AtomicBoolean done = new AtomicBoolean(false);

            for (int i = 0; i < threadCount; i++) {
                threads.add(new Thread(() -> {
                    try {
                        try (TableNameRegistryRO ro = new TableNameRegistryRO(
                                engine,
                                new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
                        )) {
                            startBarrier.await();
                            while (!done.get()) {
                                ro.reload();
                                Os.pause();
                            }

                            ro.reload();
                            Assert.assertEquals(tableCount, getNonDroppedSize(ro));
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                        halted.countDown();
                    }
                }));
                threads.getLast().start();
            }

            try (Path rmPath = new Path().of(configuration.getDbRoot())) {
                TableModel tm = new TableModel(configuration, "abc", PartitionBy.DAY)
                        .timestamp().col("c", ColumnType.TIMESTAMP);
                // Add / remove tables
                engine.closeNameRegistry();
                Rnd rnd = TestUtils.generateRandom(LOG);
                try (TableNameRegistryRW rw = new TableNameRegistryRW(
                        engine,
                        new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
                )) {
                    rw.reload();
                    startBarrier.await();
                    int iteration = 0;
                    IntHashSet addedTables = new IntHashSet();
                    FilesFacade ff = configuration.getFilesFacade();
                    int rootLen = configuration.getDbRoot().length();
                    while (addedTables.size() < tableCount) {
                        iteration++;
                        if (rnd.nextDouble() > 0.2) {
                            // Add table
                            String tableName = "tab" + iteration;
                            String tableDir = tableName + TableUtils.SYSTEM_TABLE_NAME_SUFFIX + iteration;
                            TableToken tableToken = rw.lockTableName(tableName, tableDir, iteration, false, false, true);
                            TestUtils.createTable(tm, configuration, ColumnType.VERSION, iteration, tableToken);
                            rw.registerName(tableToken);
                            addedTables.add(iteration);
                        } else if (addedTables.size() > 0) {
                            // Remove table
                            int tableId = addedTables.getLast();
                            String tableName = "tab" + tableId;
                            TableToken tableToken = rw.getTableToken(tableName);
                            rw.dropTable(tableToken);
                            addedTables.remove(tableId);

                            // Retry remove table folder, until success, if table folder not clearly removed, reload may pick it up
                            // Remove _txn file first
                            rmPath.trimTo(rootLen).concat(tableToken.getDirName());
                            int len = rmPath.size();
                            rmPath.concat(TableUtils.TXN_FILE_NAME);
                            ff.remove(rmPath.$());

                            // Remove table directory
                            rmPath.trimTo(len).$();
                            for (int i = 0; i < 1000 && !ff.rmdir(rmPath); i++) {
                                Os.sleep(50L);
                            }
                        }

                        if (rnd.nextBoolean()) {
                            // May run compaction
                            rw.reload();
                            Assert.assertEquals(addedTables.size(), getNonDroppedSize(rw));
                        }
                    }
                    rw.reload();
                    Assert.assertEquals(addedTables.size(), getNonDroppedSize(rw));
                } finally {
                    done.set(true);
                    halted.await(TimeUnit.SECONDS.toNanos(4L));
                    Path.clearThreadLocals();
                }
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }
        });
    }

    @Test
    public void testConcurrentRenameDrop() throws Exception {
        assertMemoryLeak(() -> {
            int iterations = 500;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(2);

            ObjList<Thread> threads = new ObjList<>(2);
            threads.add(new Thread(() -> {
                try {
                    barrier.await();
                    try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                        for (int j = 0; j < iterations; j++) {
                            try {
                                execute(
                                        "create table tab" + " (x int, ts timestamp) timestamp(ts) Partition by DAY "
                                                + " WAL ",
                                        executionContext
                                );
                            } catch (SqlException e) {
                                if (!Chars.contains(e.getFlyweightMessage(), "table already exists")) {
                                    throw e;
                                }
                            }
                        }
                    }
                } catch (Throwable e) {
                    ref.set(e);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            threads.get(0).start();

            AtomicBoolean done = new AtomicBoolean(false);
            threads.add(new Thread(() -> {
                try {
                    barrier.await();
                    try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                        int counter = 0;
                        while (!done.get()) {
                            try {
                                execute("rename table tab to tab" + (++counter), executionContext);
                                execute("drop table tab" + counter, executionContext);
                            } catch (TableReferenceOutOfDateException e) {
                                // this is fine, query will have to recompile
                            } catch (SqlException | CairoException e) {
                                if (!Chars.contains(e.getFlyweightMessage(), "table does not exist")
                                        && !Chars.contains(e.getFlyweightMessage(), "could not lock")
                                        && !Chars.contains(e.getFlyweightMessage(), "table name is reserved")) {
                                    throw e;
                                }
                            }
                            Os.pause();
                        }
                    }
                } catch (Throwable e) {
                    ref.set(e);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            threads.get(1).start();

            threads.getQuick(0).join();
            done.set(true);
            threads.getQuick(1).join();

            Assert.assertTrue(engine.reloadTableNames());

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }
        });
    }

    @Test
    public void testConcurrentWALTableRename() throws Exception {
        assertMemoryLeak(() -> {
            int threadCount = 2;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(threadCount);
            ObjList<Thread> threads = new ObjList<>(threadCount);

            try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                for (int j = 0; j < tableCount; j++) {
                    String tableName = "tab" + j;
                    if (j % 2 == 0) {
                        tableName = "Tab" + j;
                    }
                    execute("create table " + tableName + " (x int, ts timestamp) timestamp(ts) Partition by DAY WAL", executionContext);
                }
            }

            for (int i = 0; i < threadCount; i++) {
                final int threadId = i;
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                try {
                                    execute("rename table tab" + j + " to renamed_" + threadId + "_" + j, executionContext);
                                } catch (SqlException | CairoException e) {
                                    if (!Chars.contains(e.getFlyweightMessage(), "table does not exist")) {
                                        throw e;
                                    }
                                }
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.getLast().start();
            }

            for (int i = 0; i < threads.size(); i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }

            final ObjHashSet<TableToken> tableTokenBucket = new ObjHashSet<>();
            engine.getTableTokens(tableTokenBucket, true);
            if (tableCount != tableTokenBucket.size()) {
                Assert.assertEquals(formatTableDirs(tableTokenBucket), 0, tableTokenBucket.size());
            }

            for (int i = 0; i < tableCount; i++) {
                ObjList<String> names = new ObjList<>();
                for (int j = 0; j < threadCount; j++) {
                    String tableName = "renamed_" + j + "_" + i;
                    TableToken tableTokenIfExists = engine.getTableTokenIfExists(tableName);
                    if (tableTokenIfExists != null) {
                        names.add(tableName + " -> " + tableTokenIfExists.getDirName());
                    }
                }
                Assert.assertEquals("table named tab" + i + " tokens: " + names, 1, names.size());
            }

            Assert.assertTrue(engine.reloadTableNames());
        });
    }

    @Test
    public void testConvertDropRecreate() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1;
            tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            execute("alter table tab1 set type bypass wal");
            execute("drop table tab1");

            // We need this API to check by dir name for WAL tables
            Assert.assertTrue(engine.isWalTableDropped(tt1.getDirName()));
            createTableWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            execute("drop table tab1");
            createTableWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testConvertDropRecreateNonWal() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1;
            tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            execute("alter table tab1 set type bypass wal");
            execute("drop table tab1");
            createTableNonWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            execute("drop table tab1");
            createTableWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testConvertDropRecreateNonWalCannotCompactRegistry() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.containsAscii(to, TABLE_REGISTRY_NAME_FILE)) {
                    return FILES_RENAME_OK - 1;
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    TableToken tt1;
                    tt1 = createTableWal("tab1");
                    Assert.assertTrue(engine.isWalTable(tt1));

                    execute("alter table tab1 set type bypass wal");
                    execute("drop table tab1");
                    createTableNonWal("tab1");

                    simulateEngineRestart();
                    engine.reconcileTableNameRegistryState();

                    execute("drop table tab1");
                    createTableWal("tab1");

                    simulateEngineRestart();
                    engine.reconcileTableNameRegistryState();
                }
        );
    }

    @Test
    public void testConvertDropRestartRecreate() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1;
            tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            execute("alter table tab1 set type bypass wal");
            execute("drop table tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            drainWalQueue();
            drainPurgeJob();

            createTableWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testConvertRestartDropRecreate() throws Exception {
        assertMemoryLeak(() -> {
            createTableNonWal("tab1");
            execute("alter table tab1 set type wal");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            execute("drop table tab1");
            createTableWal("tab1");

            execute("drop table tab1");
            createTableWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testConvertRestarted() throws Exception {
        AtomicBoolean failFinishConversion = new AtomicBoolean(true);
        AtomicBoolean failReloadNameRegistry = new AtomicBoolean(false);

        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failReloadNameRegistry.get() && Utf8s.endsWithAscii(name, "tables.d.0")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (failFinishConversion.get() && Utf8s.endsWithAscii(name, CONVERT_FILE_NAME)) {
                    failReloadNameRegistry.set(true);
                    return false;
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            TableToken tt1;
            tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            execute("alter table tab1 set type bypass wal");
            Assert.assertTrue(engine.verifyTableName("tab1").isWal());

            // Simulate engine restart in the middle of conversion
            engine.releaseInactive();
            engine.closeNameRegistry();
            engine.reloadTableNames(null);

            try {
                engine.load();
                Assert.fail("expected conversion failure");
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "could not open read-write");
            }

            // Do full restart
            failFinishConversion.set(false);
            failReloadNameRegistry.set(false);
            simulateEngineRestart();

            // Write a line into the table
            execute("insert into tab1(a, b, timestamp) values(0, 1, '2022-02-24')");

            assertQuery("tab1")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            a\tb\ttimestamp
                            0\t1\t2022-02-24T00:00:00.000000Z
                            """);

            Assert.assertFalse(engine.verifyTableName("tab1").isWal());
        });
    }

    @Test
    public void testConvertedTableListPassedToRegistryOnLoad() throws Exception {
        testConvertedTableListPassedToRegistryOnLoad0(true);
    }

    @Test
    public void testConvertedTableListPassedToRegistrySequencerExists() throws Exception {
        testConvertedTableListPassedToRegistryOnLoad0(false);
    }

    @Test
    public void testCopiedAndThenDropped() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1 = createTableWal("tab1");

            Assert.assertTrue(engine.isWalTable(tt1));

            engine.closeNameRegistry();
            Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.removeQuiet(Path.getThreadLocal(root).concat(TABLE_REGISTRY_NAME_FILE).putAscii(".0").$()));
            engine.reloadTableNames();
            engine.reconcileTableNameRegistryState();

            TableToken tt2;
            try (MemoryMARW mem = Vm.getCMARWInstance()) {
                tt2 = engine.rename(
                        securityContext,
                        Path.getThreadLocal(""),
                        mem,
                        "tab1",
                        Path.getThreadLocal2(""),
                        "tab2"
                );

            }

            TableModel model = new TableModel(configuration, "tab1", PartitionBy.DAY)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.INT)
                    .wal()
                    .timestamp();
            tt1 = createTable(model);

            Assert.assertTrue(engine.isWalTable(tt1));

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            Assert.assertEquals(tt1, engine.verifyTableName("tab1"));
            Assert.assertEquals(tt2, engine.verifyTableName("tab2"));
        });
    }

    @Test
    public void testDropNonWalTable() throws Exception {
        assertMemoryLeak(() -> {
            createTableNonWal("tab1");
            execute("drop table tab1");
            createTableNonWal("tab2");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            try {
                execute("drop table tab1");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
            }
            execute("drop table tab2");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            try {
                execute("drop table tab2");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
            }
        });
    }

    @Test
    public void testFuzz() throws Exception {
        assertMemoryLeak(() -> {
            int threadCount = 4;
            CyclicBarrier barrier = new CyclicBarrier(threadCount);
            Rnd rnd = TestUtils.generateRandom(LOG);

            AtomicInteger errorCounter = new AtomicInteger();
            ObjList<Thread> threads = new ObjList<>();

            for (int i = 0; i < threadCount; i++) {
                int k = i;
                long seed1 = rnd.nextLong();
                long seed2 = rnd.nextLong();

                Thread th = new Thread(() -> {
                    TestUtils.await(barrier);
                    try {
                        testFuzz0(k, seed1, seed2);
                    } catch (Throwable e) {
                        LOG.error().$(e).I$();
                        errorCounter.incrementAndGet();
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                th.start();
                threads.add(th);
            }

            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }

            Assert.assertEquals(0, errorCounter.get());

            engine.reconcileTableNameRegistryState();

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testMalformedTableRegistryFileIsIgnored() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1;
            tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            execute("alter table tab1 set type bypass wal");
            execute("drop table tab1");
            createTableWal("tab1");

            engine.closeNameRegistry();
            try (TableNameRegistryStore store = new TableNameRegistryStore(
                    configuration,
                    new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            )) {
                store.lock();
                store.reload(new ConcurrentHashMap<>(1), new ConcurrentHashMap<>(1), null);
                store.writeEntry(new TableToken("tab1", "tab1~1", null, 1, true, false, false), OPERATION_ADD);
            }

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            execute("drop table tab1");
            createTableWal("tab1");

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testMissingDirsRemovedFromRegistryOnLoad() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            TableToken tt2 = createTableWal("tab2");
            Assert.assertTrue(engine.isWalTable(tt2));

            engine.releaseInactive();
            FilesFacade ff = configuration.getFilesFacade();
            Assert.assertTrue(ff.rmdir(Path.getThreadLocal2(root).concat(tt1)));

            engine.reloadTableNames();

            Assert.assertNull(engine.getTableTokenIfExists("tab1"));
            Assert.assertEquals(tt2, engine.verifyTableName("tab2"));
        });
    }

    @Test
    public void testRenameTableAndCreateSameName() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            TableToken tt2;
            try (MemoryMARW mem = Vm.getCMARWInstance()) {
                tt2 = engine.rename(
                        securityContext,
                        Path.getThreadLocal(""),
                        mem,
                        "tab1",
                        Path.getThreadLocal2(""),
                        "tab2"
                );
                Assert.assertTrue(engine.isWalTable(tt2));

                drainWalQueue();

                TableModel model = new TableModel(configuration, "tab1", PartitionBy.DAY)
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .wal()
                        .timestamp();
                tt1 = createTable(model);
            }

            simulateEngineRestart();
            engine.reconcileTableNameRegistryState();

            Assert.assertEquals(tt1, engine.verifyTableName("tab1"));
            Assert.assertEquals(tt2, engine.verifyTableName("tab2"));
        });
    }

    @Test
    public void testRestoreTableNamesFile() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            TableToken tt2 = createTableWal("tab2");
            Assert.assertTrue(engine.isWalTable(tt2));

            TableToken tt3;
            TableModel model = new TableModel(configuration, "tab3", PartitionBy.NONE)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.INT)
                    .noWal()
                    .timestamp();
            tt3 = createTable(model);
            Assert.assertFalse(engine.isWalTable(tt3));

            try (MemoryMARW mem = Vm.getCMARWInstance()) {
                tt2 = engine.rename(
                        securityContext,
                        Path.getThreadLocal(""),
                        mem,
                        "tab2",
                        Path.getThreadLocal2(""),
                        "tab2_ࠄ"
                );
                Assert.assertTrue(engine.isWalTable(tt2));
                drainWalQueue();

                tt3 = engine.rename(
                        securityContext,
                        Path.getThreadLocal(""),
                        mem,
                        "tab3",
                        Path.getThreadLocal2(""),
                        "tab3_ࠄ"
                );
            }

            engine.closeNameRegistry();

            Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.removeQuiet(Path.getThreadLocal(root).concat(TABLE_REGISTRY_NAME_FILE).putAscii(".0").$()));

            engine.reloadTableNames();

            Assert.assertEquals(tt1, engine.verifyTableName("tab1"));
            Assert.assertEquals(tt2, engine.verifyTableName("tab2_ࠄ"));
            Assert.assertEquals(tt3, engine.verifyTableName("tab3_ࠄ"));
        });
    }

    private static void createTableNonWal(String tableName) throws SqlException {
        execute("create table " + tableName + " (x int, ts timestamp) timestamp(ts) Partition by DAY BYPASS WAL");
    }

    @NotNull
    private static TableToken createTableWal(String tab1) {
        TableToken tt1;
        TableModel model = new TableModel(configuration, tab1, PartitionBy.DAY)
                .col("a", ColumnType.INT)
                .col("b", ColumnType.INT)
                .wal()
                .timestamp();
        tt1 = createTable(model);
        return tt1;
    }

    private static int getNonDroppedSize(TableNameRegistry ro) {
        return ro.getTableTokenCount(false);
    }

    private static void simulateEngineRestart() {
        engine.releaseInactive();
        engine.closeNameRegistry();
        engine.reloadTableNames(null);
        engine.load();
    }

    private static void testConvertedTableListPassedToRegistryOnLoad0(boolean releaseInactiveBeforeConversion) throws Exception {
        assertMemoryLeak(() -> {
            TableToken tt1 = createTableWal("tab1");
            Assert.assertTrue(engine.isWalTable(tt1));

            TableToken tt2 = createTableWal("tab2");
            Assert.assertTrue(engine.isWalTable(tt2));

            TableToken tt3;
            TableModel model = new TableModel(configuration, "tab3", PartitionBy.DAY)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.INT)
                    .noWal()
                    .timestamp();
            tt3 = createTable(model);
            Assert.assertFalse(engine.isWalTable(tt3));

            execute("alter table " + tt2.getTableName() + " set type bypass wal");
            execute("alter table " + tt3.getTableName() + " set type wal");
            if (releaseInactiveBeforeConversion) {
                engine.releaseInactive();
            }

            engine.load();

            engine.reconcileTableNameRegistryState();
            Assert.assertEquals(tt1, engine.verifyTableName("tab1"));

            Assert.assertEquals(tt2.getTableId(), engine.verifyTableName("tab2").getTableId());
            Assert.assertEquals(tt2.getTableName(), engine.verifyTableName("tab2").getTableName());
            Assert.assertEquals(tt2.getDirName(), engine.verifyTableName("tab2").getDirName());
            Assert.assertTrue(tt2.isWal());
            Assert.assertFalse(engine.verifyTableName("tab2").isWal());

            Assert.assertEquals(tt3.getTableId(), engine.verifyTableName("tab3").getTableId());
            Assert.assertEquals(tt3.getTableName(), engine.verifyTableName("tab3").getTableName());
            Assert.assertEquals(tt3.getDirName(), engine.verifyTableName("tab3").getDirName());
            Assert.assertFalse(tt3.isWal());
            Assert.assertTrue(engine.verifyTableName("tab3").isWal());
        });
    }

    private String formatTableDirs(ObjHashSet<TableToken> tableTokenBucket) {
        StringSink ss = new StringSink();
        for (int i = 0, n = tableTokenBucket.size(); i < n; i++) {
            if (i > 0) {
                ss.put(", ");
            }
            ss.put(tableTokenBucket.get(i).getTableName());
        }
        return ss.toString();
    }

    private void testFuzz0(int thread, long seed1, long seed2) throws SqlException {
        // create sequence of metadata events for single table, it will always begin with CREATE=0
        // number of events in the sequence
        final int maxSteps = 100;
        final int loopCounter = 8;
        final Rnd rnd = new Rnd(seed1, seed2);

        try (WalPurgeJob purgeJob = new WalPurgeJob(engine, FilesFacadeImpl.INSTANCE, (MicrosecondClock) () -> 0)) {

            for (int j = 0; j < loopCounter; j++) {

                int n = rnd.nextInt(maxSteps);

                // steps
                // create = 0
                // rename = 1
                // drop = 2
                // reload = 3

                IntList steps = new IntList(n);
                // the initial step is always "create"
                for (int i = 0; i < n; i++) {
                    steps.add(rnd.nextInt(FUZZ_APPLY + 1));
                }

                final String ogTableName = Chars.toString(rnd.nextChars(10));

                ObjList<String> tableNames = new ObjList<>();
                BitSet success = new BitSet(n);

                // analyse steps and inject table names
                boolean tableExists = false;
                for (int i = 0; i < n; i++) {
                    int step = steps.getQuick(i);

                    switch (step) {
                        case FUZZ_CREATE:
                            tableNames.add(ogTableName);
                            if (!tableExists) {
                                // if table doesn't exist, "create" must succeed
                                success.set(i);
                            }
                            tableExists = true;
                            break;
                        case FUZZ_RENAME:
                            // with 1/4th probability generate the ogName
                            if (rnd.nextInt(3) == 0) {
                                tableNames.add(ogTableName);
                            } else {
                                tableNames.add(Chars.toString(rnd.nextChars(10)));
                            }

                            if (tableExists) {
                                success.set(i);
                                tableExists = Chars.equalsNc(tableNames.get(i), tableNames.get(i - 1));
                            }
                            break;
                        case FUZZ_DROP:
                            if (i > 0) {
                                tableNames.add(tableNames.get(i - 1));
                            } else {
                                tableNames.add(ogTableName);
                            }
                            if (tableExists) {
                                success.set(i);
                            }
                            tableExists = false;
                            break;
                        case FUZZ_APPLY:
                        case FUZZ_SWEEP:
                            success.set(i);
                            if (i > 0) {
                                tableNames.add(tableNames.get(i - 1));
                            } else {
                                tableNames.add(ogTableName);
                            }
                            break;
                        default:
                            assert false : step;
                    }
                }

                // verify steps
                for (int i = 0; i < n; i++) {
                    CharSequence oldTableName = null;
                    CharSequence tableName = tableNames.getQuick(i) + Thread.currentThread().threadId();
                    if (i > 0) {
                        oldTableName = tableNames.getQuick(i - 1) + Thread.currentThread().threadId();
                    }
                    if (!success.get(i)) {
                        continue;
                    }
                    final int step = steps.getQuick(i);
                    try {
                        switch (step) {
                            case FUZZ_CREATE:
                                execute("create table " + tableName + "(a int, t timestamp) timestamp(t) partition by day wal");
                                break;
                            case FUZZ_RENAME:
                                execute("rename table " + oldTableName + " to " + tableName);
                                break;
                            case FUZZ_DROP:
                                execute("drop table " + tableName);
                                break;
                            case FUZZ_APPLY:
                                drainWalQueue();
                                break;
                            case FUZZ_SWEEP:
                                purgeJob.run();
                                break;
                            default:
                                assert false;
                        }
                        Assert.assertTrue(success.get(i));
                    } catch (Throwable e) {
                        if (success.get(i)) {
                            throw e;
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testRenameEnospcRollsBackCleanlyAcrossBothPathsAndPreservesReloadConsistency() throws Exception {
        for (int commitMode : new int[]{CommitMode.NOSYNC, CommitMode.ADAPTIVE, CommitMode.SYNC}) {
            final AtomicBoolean failTablesDAlloc = new AtomicBoolean();
            final AtomicLong tablesDFd = new AtomicLong(-1);
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public boolean allocate(long fd, long fromOffset, long size) {
                    if (failTablesDAlloc.get() && fd == tablesDFd.get()) {
                        return false;
                    }
                    return super.allocate(fd, fromOffset, size);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    final long fd = super.openRW(name, opts);
                    if (fd != -1 && Utf8s.containsAscii(name, TABLE_REGISTRY_NAME_FILE + ".0")) {
                        tablesDFd.set(fd);
                    }
                    return fd;
                }
            };
            assertMemoryLeak(() -> {
                final CairoConfiguration localConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                    @Override
                    public int getCommitMode() {
                        return commitMode;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return ff;
                    }
                };
                try (CairoEngine localEngine = new CairoEngine(localConfig)) {
                    // Create and drop an unpurged WAL table to prove tables.d is never wiped/resurrected.
                    localEngine.execute("create table t_dropped (ts timestamp, x int) timestamp(ts) partition by day wal");
                    final TableToken droppedToken = localEngine.verifyTableName("t_dropped");
                    localEngine.execute("drop table t_dropped");
                    Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));

                    localEngine.execute("create table t_old (ts timestamp, x int) timestamp(ts) partition by day wal");
                    localEngine.execute("create table t_sql_old (ts timestamp, x int) timestamp(ts) partition by day wal");
                    final TableToken oldToken = localEngine.verifyTableName("t_old");
                    final TableToken sqlOldToken = localEngine.verifyTableName("t_sql_old");

                    // Pad tables.d.0 close to the next page boundary so the next rename requires an extend().
                    padTablesDNearPageBoundary(localEngine, localConfig, ff);

                    final long headerBefore = readTablesDHeader(localConfig, ff);
                    failTablesDAlloc.set(true);
                    try {
                        // Path 1: publishNewName == true (applyTableRename path).
                        try {
                            localEngine.getTableNameRegistry().rename("t_old", "t_new_long_name_to_cross_page_boundary", oldToken);
                            Assert.fail("rename must propagate ENOSPC");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "No space left");
                        }
                    } finally {
                        failTablesDAlloc.set(false);
                    }

                    // Offset 0 must not have moved; memory and MetadataCache must roll back cleanly.
                    Assert.assertEquals(headerBefore, readTablesDHeader(localConfig, ff));
                    Assert.assertEquals(oldToken, localEngine.getTableNameRegistry().getTableToken("t_old"));
                    Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_new_long_name_to_cross_page_boundary"));
                    Assert.assertFalse(localEngine.isWalTableDropped(oldToken.getDirName()));
                    try (MetadataCacheReader mdRO = localEngine.getMetadataCache().readLock()) {
                        Assert.assertNotNull(mdRO.getTable(oldToken));
                        Assert.assertNull(mdRO.getTable(oldToken.renamed("t_new_long_name_to_cross_page_boundary")));
                    }
                    localEngine.getTableNameRegistry().reconcile();

                    // Accepted writes to t_old must survive reload (tables.d never recorded REMOVE(t_old)).
                    localEngine.execute("insert into t_old values ('2025-01-01T00:00:00.000000Z', 42)");
                    Assert.assertTrue(localEngine.reloadTableNames());
                    Assert.assertEquals(oldToken, localEngine.getTableNameRegistry().getTableToken("t_old"));
                    Assert.assertFalse(localEngine.isWalTableDropped(oldToken.getDirName()));
                    Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));

                    // Path 2: publishNewName == false (SQL RENAME TABLE path).
                    failTablesDAlloc.set(true);
                    try {
                        try {
                            localEngine.execute("rename table t_sql_old to t_sql_new_long_name_to_cross_page_boundary");
                            Assert.fail("SQL RENAME TABLE must propagate ENOSPC");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "No space left");
                        }
                    } finally {
                        failTablesDAlloc.set(false);
                    }

                    // Must NOT leave both t_sql_old and t_sql_new live for the same dir.
                    Assert.assertEquals(sqlOldToken, localEngine.getTableNameRegistry().getTableToken("t_sql_old"));
                    Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_sql_new_long_name_to_cross_page_boundary"));
                    Assert.assertFalse(localEngine.isWalTableDropped(sqlOldToken.getDirName()));
                    localEngine.getTableNameRegistry().reconcile();
                    Assert.assertTrue(localEngine.reloadTableNames());
                    Assert.assertEquals(sqlOldToken, localEngine.getTableNameRegistry().getTableToken("t_sql_old"));
                    Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_sql_new_long_name_to_cross_page_boundary"));
                    Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));

                    // Once space is available, retrying Path 1 succeeds and reloads cleanly.
                    final TableToken renamed = localEngine.getTableNameRegistry().rename("t_old", "t_new_long_name_to_cross_page_boundary", oldToken);
                    Assert.assertEquals("t_new_long_name_to_cross_page_boundary", renamed.getTableName());
                    Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_old"));
                    Assert.assertEquals(renamed, localEngine.getTableNameRegistry().getTableToken("t_new_long_name_to_cross_page_boundary"));
                    localEngine.getTableNameRegistry().reconcile();
                    Assert.assertTrue(localEngine.reloadTableNames());
                    Assert.assertEquals(renamed, localEngine.getTableNameRegistry().getTableToken("t_new_long_name_to_cross_page_boundary"));
                    Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));
                }
            });
        }
    }

    @Test
    public void testRenameMsyncFailureFinishesPublishAndPreservesReloadConsistency() throws Exception {
        final AtomicBoolean failTablesDMsync = new AtomicBoolean();
        final AtomicLong tablesDFd = new AtomicLong(-1);
        final AtomicLong tablesDAddr = new AtomicLong(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                if (fd == tablesDFd.get() && addr != MAP_FAILED) {
                    tablesDAddr.set(addr);
                }
                return addr;
            }

            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                final long newAddr = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
                if (fd == tablesDFd.get() && newAddr != MAP_FAILED) {
                    tablesDAddr.set(newAddr);
                }
                return newAddr;
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && failTablesDMsync.get() && addr == tablesDAddr.get()) {
                    throw CairoException.critical(0).put("simulated msync failure");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd != -1 && Utf8s.containsAscii(name, TABLE_REGISTRY_NAME_FILE + ".0")) {
                    tablesDFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(() -> {
            final CairoConfiguration localConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return CommitMode.NOSYNC;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (CairoEngine localEngine = new CairoEngine(localConfig)) {
                localEngine.execute("create table t_dropped (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken droppedToken = localEngine.verifyTableName("t_dropped");
                localEngine.execute("drop table t_dropped");
                Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));

                localEngine.execute("create table t_old (ts timestamp, x int) timestamp(ts) partition by day wal");
                localEngine.execute("create table t_sql_old (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken oldToken = localEngine.verifyTableName("t_old");
                final TableToken expectedNewToken = oldToken.renamed("t_new");

                // Fail the single msync on tables.d.0 inside renameToNew (after tables.d offset 0 already advanced).
                failTablesDMsync.set(true);
                try {
                    localEngine.getTableNameRegistry().rename("t_old", "t_new", oldToken);
                    Assert.fail("rename must propagate msync failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "simulated msync failure");
                } finally {
                    failTablesDMsync.set(false);
                }

                // Because tables.d offset 0 already recorded REMOVE(t_old)+ADD(t_new), in-memory maps
                // must finish publishing t_new rather than rolling back to t_old.
                Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_old"));
                Assert.assertEquals(expectedNewToken, localEngine.getTableNameRegistry().getTableToken("t_new"));
                Assert.assertFalse(localEngine.isWalTableDropped(oldToken.getDirName()));
                try (MetadataCacheReader mdRO = localEngine.getMetadataCache().readLock()) {
                    Assert.assertNull(mdRO.getTable(oldToken));
                    Assert.assertNotNull(mdRO.getTable(expectedNewToken));
                }
                localEngine.getTableNameRegistry().reconcile();

                // Retrying the rename must reject "already exists" without writing a duplicate ADD.
                try {
                    localEngine.getTableNameRegistry().rename("t_old", "t_new", oldToken);
                    Assert.fail("retry must see t_new already registered");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "already exists");
                }

                // Reload must remain consistent (tables.d not wiped to 8 bytes, t_dropped still dropped).
                Assert.assertTrue(localEngine.reloadTableNames());
                Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_old"));
                Assert.assertEquals(expectedNewToken, localEngine.getTableNameRegistry().getTableToken("t_new"));
                Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));

                // SQL RENAME TABLE (publishNewName == false): msync failure on tables.d.0 also finishes
                // publishing without leaving dual live aliases.
                final TableToken sqlOldToken = localEngine.verifyTableName("t_sql_old");
                final TableToken sqlExpectedNew = sqlOldToken.renamed("t_sql_new");
                failTablesDMsync.set(true);
                try {
                    localEngine.execute("rename table t_sql_old to t_sql_new");
                    Assert.fail("SQL RENAME TABLE must propagate msync failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "simulated msync failure");
                } finally {
                    failTablesDMsync.set(false);
                }
                Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_sql_old"));
                Assert.assertEquals(sqlExpectedNew, localEngine.getTableNameRegistry().getTableToken("t_sql_new"));
                localEngine.getTableNameRegistry().reconcile();
                Assert.assertTrue(localEngine.reloadTableNames());
                Assert.assertNull(localEngine.getTableNameRegistry().getTableToken("t_sql_old"));
                Assert.assertEquals(sqlExpectedNew, localEngine.getTableNameRegistry().getTableToken("t_sql_new"));
                Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));
            }
        });
    }

    @Test
    public void testSwapTableEnospcAndMsyncFailurePreserveReloadConsistency() throws Exception {
        final AtomicBoolean failTablesDAlloc = new AtomicBoolean();
        final AtomicBoolean failTablesDMsync = new AtomicBoolean();
        final AtomicLong tablesDFd = new AtomicLong(-1);
        final AtomicLong tablesDAddr = new AtomicLong(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long fromOffset, long size) {
                if (failTablesDAlloc.get() && fd == tablesDFd.get()) {
                    return false;
                }
                return super.allocate(fd, fromOffset, size);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                if (fd == tablesDFd.get() && addr != MAP_FAILED) {
                    tablesDAddr.set(addr);
                }
                return addr;
            }

            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                final long newAddr = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
                if (fd == tablesDFd.get() && newAddr != MAP_FAILED) {
                    tablesDAddr.set(newAddr);
                }
                return newAddr;
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && failTablesDMsync.get() && addr == tablesDAddr.get()) {
                    throw CairoException.critical(0).put("simulated swap msync failure");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd != -1 && Utf8s.containsAscii(name, TABLE_REGISTRY_NAME_FILE + ".0")) {
                    tablesDFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(() -> {
            final CairoConfiguration localConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return CommitMode.NOSYNC;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (CairoEngine localEngine = new CairoEngine(localConfig)) {
                localEngine.execute("create table t_dropped (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken droppedToken = localEngine.verifyTableName("t_dropped");
                localEngine.execute("drop table t_dropped");

                localEngine.execute("create table t_swap (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken oldToken = localEngine.verifyTableName("t_swap");
                localEngine.execute("create table t_swap_target_long_dir_to_cross_page_boundary (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken targetHolder = localEngine.verifyTableName("t_swap_target_long_dir_to_cross_page_boundary");
                localEngine.execute("drop table t_swap_target_long_dir_to_cross_page_boundary");

                // Pad tables.d.0 close to the page boundary.
                padTablesDNearPageBoundary(localEngine, localConfig, ff);

                // 1. ENOSPC during swapTable must roll back cleanly without advancing tables.d offset 0.
                final long headerBefore = readTablesDHeader(localConfig, ff);
                failTablesDAlloc.set(true);
                try {
                    try {
                        localEngine.getTableNameRegistry().swapTable(
                                oldToken,
                                "t_swap",
                                targetHolder.getDirName(),
                                targetHolder.getTableId(),
                                TableToken.Type.TABLE,
                                true
                        );
                        Assert.fail("swapTable must propagate ENOSPC");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "No space left");
                    }
                } finally {
                    failTablesDAlloc.set(false);
                }
                Assert.assertEquals(headerBefore, readTablesDHeader(localConfig, ff));
                Assert.assertEquals(oldToken, localEngine.getTableNameRegistry().getTableToken("t_swap"));
                Assert.assertFalse(localEngine.isWalTableDropped(oldToken.getDirName()));
                localEngine.getTableNameRegistry().reconcile();
                Assert.assertTrue(localEngine.reloadTableNames());
                Assert.assertEquals(oldToken, localEngine.getTableNameRegistry().getTableToken("t_swap"));
                Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));

                // 2. msync failure during swapTable (after offset 0 advanced) must finish publishing
                // newToken rather than stranding LOCKED_DROP_TOKEN or contradicting reload().
                failTablesDMsync.set(true);
                try {
                    try {
                        localEngine.getTableNameRegistry().swapTable(
                                oldToken,
                                "t_swap",
                                targetHolder.getDirName(),
                                targetHolder.getTableId(),
                                TableToken.Type.TABLE,
                                true
                        );
                        Assert.fail("swapTable must propagate msync failure");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "simulated swap msync failure");
                    }
                } finally {
                    failTablesDMsync.set(false);
                }
                final TableToken swappedToken = localEngine.getTableNameRegistry().getTableToken("t_swap");
                Assert.assertNotNull(swappedToken);
                Assert.assertFalse(TableNameRegistry.isLocked(swappedToken));
                Assert.assertEquals(targetHolder.getDirName(), swappedToken.getDirName());
                Assert.assertTrue(localEngine.isWalTableDropped(oldToken.getDirName()));
                Assert.assertFalse(localEngine.isWalTableDropped(targetHolder.getDirName()));
                localEngine.getTableNameRegistry().reconcile();
                Assert.assertTrue(localEngine.reloadTableNames());
                Assert.assertEquals(swappedToken, localEngine.getTableNameRegistry().getTableToken("t_swap"));
                Assert.assertTrue(localEngine.isWalTableDropped(oldToken.getDirName()));
                Assert.assertTrue(localEngine.isWalTableDropped(droppedToken.getDirName()));
            }
        });
    }

    @Test
    public void testRenameUpdatesMetadataCacheBeforePublishingNewName() throws Exception {
        final AtomicReference<CountDownLatch> enteredMsync = new AtomicReference<>();
        final AtomicReference<CountDownLatch> releaseMsync = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                final CountDownLatch entered = enteredMsync.getAndSet(null);
                if (entered != null) {
                    entered.countDown();
                    final CountDownLatch release = releaseMsync.get();
                    if (release != null) {
                        try {
                            Assert.assertTrue(release.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
                super.msync(addr, len, async);
            }
        };
        assertMemoryLeak(() -> {
            final CairoConfiguration localConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (CairoEngine localEngine = new CairoEngine(localConfig)) {
                localEngine.execute("create table t_old (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken oldToken = localEngine.verifyTableName("t_old");
                final TableToken newToken = oldToken.renamed("t_new");

                // Part 1: Hold MetadataCache.readLock() so renameToNew blocks on metadataRW.renameTable().
                // While blocked there, t_new must still be LOCKED_TOKEN (not published yet).
                final AtomicReference<Throwable> renameErr = new AtomicReference<>();
                final Thread renameThread = new Thread(() -> {
                    try {
                        localEngine.getTableNameRegistry().rename("t_old", "t_new", oldToken);
                    } catch (Throwable th) {
                        renameErr.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                final CountDownLatch entered = new CountDownLatch(1);
                final CountDownLatch release = new CountDownLatch(1);
                enteredMsync.set(entered);
                releaseMsync.set(release);

                try (MetadataCacheReader ignored = localEngine.getMetadataCache().readLock()) {
                    renameThread.start();
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (localEngine.getTableNameRegistry().getTableToken("t_old") != TableNameRegistry.LOCKED_DROP_TOKEN) {
                        if (System.nanoTime() > deadline) {
                            Assert.fail("rename did not acquire LOCKED_DROP_TOKEN");
                        }
                        Os.sleep(1);
                    }
                    // Give renameThread a brief chance to reach metadataCache.writeLock(); if
                    // metadataRW.renameTable ran after publishing t_new, t_new would already be live here.
                    Assert.assertFalse("rename must not reach msync while MetadataCache writeLock is blocked", entered.await(50, TimeUnit.MILLISECONDS));
                    Assert.assertSame(TableNameRegistry.LOCKED_TOKEN, localEngine.getTableNameRegistry().getTableToken("t_new"));
                }

                // Part 2: MetadataCache writeLock is now released; rename updates MetadataCache and reaches msync.
                try {
                    Assert.assertTrue("rename must reach nameStore msync", entered.await(30, TimeUnit.SECONDS));
                    Assert.assertSame(TableNameRegistry.LOCKED_DROP_TOKEN, localEngine.getTableNameRegistry().getTableToken("t_old"));
                    Assert.assertSame(TableNameRegistry.LOCKED_TOKEN, localEngine.getTableNameRegistry().getTableToken("t_new"));
                    Assert.assertFalse(localEngine.getTableNameRegistry().dropTable(oldToken));
                    Assert.assertFalse(localEngine.getTableNameRegistry().dropTable(newToken));
                } finally {
                    release.countDown();
                }

                renameThread.join(TimeUnit.SECONDS.toMillis(30));
                Assert.assertFalse(renameThread.isAlive());
                if (renameErr.get() != null) {
                    throw new AssertionError(renameErr.get());
                }

                // Once published, t_new is visible and MetadataCache already holds t_new, so dropTable(newToken)
                // cleanly removes it from both TableNameRegistry and MetadataCache.
                final TableToken live = localEngine.getTableNameRegistry().getTableToken("t_new");
                Assert.assertEquals(newToken, live);
                Assert.assertTrue(localEngine.getTableNameRegistry().dropTable(live));
                Assert.assertNull(localEngine.getTableTokenIfExists("t_new"));
                Assert.assertTrue(localEngine.isWalTableDropped(oldToken.getDirName()));
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(localEngine)) {
                    sink.clear();
                    TestUtils.printSql(localEngine, ctx, "select table_name from tables() where table_name in ('t_old', 't_new')", sink);
                    TestUtils.assertEquals("table_name\n", sink);
                }
            }
        });
    }

    @Test
    public void testFindLastTablesFileVersionSkipsMalformedUtf8FileName() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] badName = "tables.d.99\u0000\u0000".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            badName[badName.length - 2] = (byte) 0xE9;
            badName[badName.length - 1] = 0;
            final byte[] goodName = "tables.d.3\u0000".getBytes(java.nio.charset.StandardCharsets.US_ASCII);

            final long badPtr = io.questdb.std.Unsafe.malloc(badName.length, MemoryTag.NATIVE_DEFAULT);
            final long goodPtr = io.questdb.std.Unsafe.malloc(goodName.length, MemoryTag.NATIVE_DEFAULT);
            try (Path p = new Path().of(root)) {
                for (int i = 0; i < badName.length; i++) {
                    io.questdb.std.Unsafe.putByte(badPtr + i, badName[i]);
                }
                for (int i = 0; i < goodName.length; i++) {
                    io.questdb.std.Unsafe.putByte(goodPtr + i, goodName[i]);
                }
                final FilesFacade ff = new io.questdb.test.std.TestFilesFacadeImpl() {
                    private int idx;

                    @Override
                    public long findClose(long findPtr) {
                        return 0;
                    }

                    @Override
                    public long findFirst(io.questdb.std.str.LPSZ path) {
                        idx = 0;
                        return 1L;
                    }

                    @Override
                    public long findName(long findPtr) {
                        return idx == 0 ? badPtr : goodPtr;
                    }

                    @Override
                    public int findNext(long findPtr) {
                        return ++idx < 2 ? 1 : 0;
                    }

                    @Override
                    public int findType(long findPtr) {
                        return io.questdb.std.Files.DT_FILE;
                    }
                };
                final int version = TableNameRegistryStore.findLastTablesFileVersion(ff, p, new io.questdb.std.str.StringSink());
                Assert.assertEquals(3, version);
            } finally {
                io.questdb.std.Unsafe.free(badPtr, badName.length, MemoryTag.NATIVE_DEFAULT);
                io.questdb.std.Unsafe.free(goodPtr, goodName.length, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void padTablesDNearPageBoundary(CairoEngine localEngine, CairoConfiguration cfg, FilesFacade ff) throws Exception {
        // Use a single table renamed back and forth so padding works quickly on any OS page size
        // (4 KiB Linux, 16 KiB Apple Silicon macOS, 64 KiB Windows dwAllocationGranularity) without
        // creating hundreds of table directories on disk.
        localEngine.execute("create table t_pad (ts timestamp, x int) timestamp(ts) partition by day wal");
        TableToken padToken = localEngine.verifyTableName("t_pad");
        final long pageSize = ff.getPageSize();
        final String longNameA = "pad_a_" + "a".repeat(94);
        final String longNameB = "pad_b_" + "b".repeat(94);
        boolean toggle = false;
        while (true) {
            final long curLen = readTablesDHeader(cfg, ff);
            final long rem = pageSize - (curLen % pageSize);
            if (rem < 218) {
                return;
            }
            String nextName;
            if (rem > 1000) {
                nextName = toggle ? longNameA : longNameB;
            } else {
                nextName = toggle ? "p0" : "p1";
            }
            toggle = !toggle;
            if (Chars.equals(padToken.getTableName(), nextName)) {
                nextName = rem > 1000 ? (toggle ? longNameA : longNameB) : (toggle ? "p0" : "p1");
                toggle = !toggle;
            }
            padToken = localEngine.getTableNameRegistry().rename(padToken.getTableName(), nextName, padToken);
        }
    }

    private static long readTablesDHeader(CairoConfiguration cfg, FilesFacade ff) {
        try (Path path = new Path(); MemoryCMR mem = Vm.getCMRInstance()) {
            path.of(cfg.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).putAscii(".0");
            mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
            return mem.getLong(0);
        }
    }
}
