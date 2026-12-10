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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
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

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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

    @Test
    public void testTableTokenByTableId() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final TableToken walToken = createTableWal("tab1");
            createTableNonWal("tab2");
            final TableToken nonWalToken = engine.verifyTableName("tab2");
            Assert.assertEquals(walToken, engine.getTableTokenByTableId(walToken.getTableId()));
            Assert.assertEquals(nonWalToken, engine.getTableTokenByTableId(nonWalToken.getTableId()));

            execute("rename table tab1 to tab3");
            final TableToken renamedToken = engine.verifyTableName("tab3");
            Assert.assertSame(renamedToken, engine.getTableTokenByTableId(walToken.getTableId()));

            simulateEngineRestart();
            Assert.assertEquals(renamedToken, engine.getTableTokenByTableId(walToken.getTableId()));
            Assert.assertEquals(nonWalToken, engine.getTableTokenByTableId(nonWalToken.getTableId()));
            try (TableNameRegistryRO ro = new TableNameRegistryRO(
                    engine,
                    new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            )) {
                ro.reload();
                Assert.assertEquals(renamedToken, ro.getTableTokenByTableId(walToken.getTableId()));
                Assert.assertEquals(nonWalToken, ro.getTableTokenByTableId(nonWalToken.getTableId()));
            }

            execute("alter table tab3 suspend wal");
            execute("alter table tab3 rebase wal");
            final TableToken rebasedToken = engine.verifyTableName("tab3");
            Assert.assertNotEquals(walToken.getTableId(), rebasedToken.getTableId());
            Assert.assertNull(engine.getTableTokenByTableId(walToken.getTableId()));
            Assert.assertSame(rebasedToken, engine.getTableTokenByTableId(rebasedToken.getTableId()));

            execute("drop table tab3");
            execute("drop table tab2");
            Assert.assertNull(engine.getTableTokenByTableId(rebasedToken.getTableId()));
            Assert.assertNull(engine.getTableTokenByTableId(nonWalToken.getTableId()));

            simulateEngineRestart();
            Assert.assertNull(engine.getTableTokenByTableId(rebasedToken.getTableId()));
        });
    }

    @Test
    public void testNonWalRenameFailurePreservesTableIdAndState() throws Exception {
        final AtomicBoolean isFailRename = new AtomicBoolean(false);
        final AtomicBoolean isFailMetaOpen = new AtomicBoolean(false);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isFailMetaOpen.get() && Utf8s.containsAscii(name, "tab_meta_fail") && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (isFailRename.get() && Utf8s.containsAscii(to, "tab2")) {
                    return FILES_RENAME_OK - 1;
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(ff, () -> {
            createTableNonWal("tab1");
            execute("INSERT INTO tab1 VALUES (42, '2024-01-01T00:00:00.000000Z')");
            createTableNonWal("tab_existing");
            final TableToken tab1Token = engine.verifyTableName("tab1");
            final int tableId = tab1Token.getTableId();
            final TableNameRegistryRW registry = (TableNameRegistryRW) engine.getTableNameRegistry();

            // Filesystem rename failure leaves the source table and tableId mapping intact.
            isFailRename.set(true);
            try {
                execute("RENAME TABLE tab1 TO tab2");
                Assert.fail("expected rename failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not rename");
            } finally {
                isFailRename.set(false);
            }
            Assert.assertSame(tab1Token, engine.getTableTokenByTableId(tableId));
            Assert.assertSame(tab1Token, engine.verifyTableName("tab1"));
            Assert.assertNull(engine.getTableTokenIfExists("tab2"));
            Assert.assertFalse(registry.hasSharedTableIds());

            // Target-already-exists failure preserves the source table and tableId mapping.
            try {
                execute("RENAME TABLE tab1 TO tab_existing");
                Assert.fail("expected target-exists failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Rename target exists");
            }
            Assert.assertSame(tab1Token, engine.getTableTokenByTableId(tableId));
            Assert.assertSame(tab1Token, engine.verifyTableName("tab1"));
            Assert.assertFalse(registry.hasSharedTableIds());

            // Subsequent rename succeeds once filesystem rename succeeds.
            execute("RENAME TABLE tab1 TO tab2");
            final TableToken tab2Token = engine.verifyTableName("tab2");
            Assert.assertEquals(tableId, tab2Token.getTableId());
            Assert.assertSame(tab2Token, engine.getTableTokenByTableId(tableId));
            Assert.assertNull(engine.getTableTokenIfExists("tab1"));
            Assert.assertFalse(registry.hasSharedTableIds());
            assertQuery("tab2")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            42\t2024-01-01T00:00:00.000000Z
                            """);

            // Metadata hydration failure restores the source name lock instead of stranding LOCKED_DROP_TOKEN.
            isFailMetaOpen.set(true);
            try {
                execute("RENAME TABLE tab2 TO tab_meta_fail");
                Assert.fail("expected metadata hydration failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not open, file does not exist");
            } finally {
                isFailMetaOpen.set(false);
            }
            Assert.assertSame(tab2Token, engine.getTableTokenIfExists("tab2"));
            Assert.assertSame(tab2Token, engine.getTableTokenByTableId(tableId));
            Assert.assertNull(engine.getTableTokenIfExists("tab_meta_fail"));
            Assert.assertFalse(registry.hasSharedTableIds());

            // Restore the moved directory on disk so cleanup and subsequent operations succeed.
            final String failedDirName = TableUtils.getTableDir(configuration.mangleTableDirNames(), "tab_meta_fail", tableId, false);
            try (Path from = new Path(); Path to = new Path()) {
                Assert.assertEquals(
                        FILES_RENAME_OK,
                        ff.rename(
                                from.of(root).concat(failedDirName).$(),
                                to.of(root).concat(tab2Token.getDirName()).$()
                        )
                );
            }
            assertQuery("tab2")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            42\t2024-01-01T00:00:00.000000Z
                            """);

            // Direct registry error paths: unlocked target and missing source.
            final TableToken unlockedTarget = new TableToken("tab_unlocked", "tab_unlocked", null, tableId, false, false, false);
            try {
                registry.rename(tab2Token, unlockedTarget);
                Assert.fail("expected unlocked target failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "cannot register table, name is not locked");
            }

            final TableToken lockedTarget = registry.lockTableName("tab_missing_src", "tab_missing_src", tableId, false, false, false);
            try {
                final TableToken missingOld = new TableToken("no_such_table", "no_such_table", null, tableId, false, false, false);
                registry.rename(missingOld, lockedTarget);
                Assert.fail("expected missing source failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
            }
            try {
                final TableToken mismatchedName = new TableToken("stale_name", tab2Token.getDirName(), null, tableId, false, false, false);
                registry.rename(mismatchedName, lockedTarget);
                Assert.fail("expected stale source failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
            } finally {
                registry.unlockTableName(lockedTarget);
            }

            Assert.assertSame(tab2Token, engine.getTableTokenByTableId(tableId));
            Assert.assertFalse(registry.hasSharedTableIds());
            engine.reconcileTableNameRegistryState();
        });
    }

    @Test
    public void testNonWalRenameTableIdLookupNeverNullAndNoSharedIdLatch() throws Exception {
        assertMemoryLeak(() -> {
            createTableNonWal("tab_a");
            execute("INSERT INTO tab_a VALUES (7, '2024-01-01T00:00:00.000000Z')");
            final TableToken initialToken = engine.verifyTableName("tab_a");
            final int tableId = initialToken.getTableId();
            final TableNameRegistryRW registry = (TableNameRegistryRW) engine.getTableNameRegistry();
            Assert.assertFalse(registry.hasSharedTableIds());

            final CyclicBarrier startBarrier = new CyclicBarrier(2);
            final AtomicBoolean isDone = new AtomicBoolean(false);
            final AtomicReference<Throwable> readerError = new AtomicReference<>();
            final AtomicInteger observedNulls = new AtomicInteger();

            final Thread reader = new Thread(() -> {
                try {
                    startBarrier.await();
                    while (!isDone.get()) {
                        final TableToken observed = engine.getTableTokenByTableId(tableId);
                        if (observed == null) {
                            observedNulls.incrementAndGet();
                            break;
                        }
                        Assert.assertEquals(tableId, observed.getTableId());
                        final String name = observed.getTableName();
                        Assert.assertTrue("unexpected name: " + name, "tab_a".equals(name) || "tab_b".equals(name));
                    }
                } catch (Throwable t) {
                    readerError.set(t);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            reader.start();

            try {
                startBarrier.await();
                for (int i = 0; i < 60; i++) {
                    execute("RENAME TABLE tab_a TO tab_b");
                    execute("RENAME TABLE tab_b TO tab_a");
                }
            } finally {
                isDone.set(true);
                reader.join();
            }

            if (readerError.get() != null) {
                throw new RuntimeException(readerError.get());
            }
            Assert.assertEquals("getTableTokenByTableId returned null during non-WAL rename", 0, observedNulls.get());
            Assert.assertFalse("non-WAL rename latched hasSharedTableIds", registry.hasSharedTableIds());

            final TableToken currentToken = engine.verifyTableName("tab_a");
            Assert.assertEquals(tableId, currentToken.getTableId());
            Assert.assertSame(currentToken, engine.getTableTokenByTableId(tableId));
            engine.reconcileTableNameRegistryState();

            assertQuery("tab_a")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            7\t2024-01-01T00:00:00.000000Z
                            """);

            execute("DROP TABLE tab_a");
            Assert.assertNull(engine.getTableTokenByTableId(tableId));
        });
    }

    @Test
    public void testSharedTableIdConcurrentRegisterAndDropDoesNotLoseSurvivingToken() throws Exception {
        assertMemoryLeak(() -> {
            final int sharedTableId = 1_000;
            final SOCountDownLatch detectedLatch = new SOCountDownLatch(1);
            final SOCountDownLatch proceedLatch = new SOCountDownLatch(1);

            engine.closeNameRegistry();
            try (TableNameRegistryRW registry = new TableNameRegistryRW(
                    engine,
                    new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            ) {
                @Override
                protected void onSharedTableIdDetected(TableToken token) {
                    if ("v2".equals(token.getTableName())) {
                        detectedLatch.countDown();
                        proceedLatch.await();
                    }
                }
            }) {
                registry.reload();
                final TableToken token1 = registry.lockTableName("v1", "v1~", sharedTableId, true, false, false);
                registry.registerName(token1);
                Assert.assertSame(token1, registry.getTableTokenByTableId(sharedTableId));

                final TableToken token2 = registry.lockTableName("v2", "v2~", sharedTableId, true, false, false);
                final AtomicReference<Throwable> registerError = new AtomicReference<>();
                final Thread registerThread = new Thread(() -> {
                    try {
                        registry.registerName(token2);
                    } catch (Throwable t) {
                        registerError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                registerThread.start();

                // Wait until registerName(token2) has observed token1 in tableIdToTableTokenMap,
                // right before setting hasSharedTableIds = true.
                detectedLatch.await();
                Assert.assertTrue(registry.dropTable(token1));
                proceedLatch.countDown();
                registerThread.join();

                if (registerError.get() != null) {
                    throw new RuntimeException(registerError.get());
                }

                // token2 is still live and must remain indexed by sharedTableId.
                Assert.assertTrue(registry.hasSharedTableIds());
                Assert.assertSame(token2, registry.getTableTokenByTableId(sharedTableId));

                Assert.assertTrue(registry.dropTable(token2));
                Assert.assertNull(registry.getTableTokenByTableId(sharedTableId));
            }
        });
    }

    @Test
    public void testSharedTableIdDropConcurrentWalRenameUpdatesIndexedToken() throws Exception {
        assertMemoryLeak(() -> {
            final int sharedId1 = 1_900;
            final int sharedId2 = 1_901;
            final AtomicReference<TableToken> pausedCandidate = new AtomicReference<>();
            final AtomicReference<SOCountDownLatch> enteredLatchRef = new AtomicReference<>();
            final AtomicReference<SOCountDownLatch> proceedLatchRef = new AtomicReference<>();

            engine.closeNameRegistry();
            try (TableNameRegistryRW registry = new TableNameRegistryRW(
                    engine,
                    new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            ) {
                @Override
                protected void onBeforeSharedTableIdReplace(TableToken candidate) {
                    final SOCountDownLatch entered = enteredLatchRef.get();
                    final SOCountDownLatch proceed = proceedLatchRef.get();
                    if (entered != null && proceed != null && pausedCandidate.compareAndSet(null, candidate)) {
                        entered.countDown();
                        proceed.await();
                    }
                }
            }) {
                registry.reload();

                // Case 1: WAL tables A and B share sharedId1. While dropTable(A) pauses before
                // installing B into tableIdToTableTokenMap, rename B -> bRenamed. dropTable(A)
                // must advance the indexed token to bRenamed in place without exposing null.
                final TableToken a1 = registry.lockTableName("wr_a1", "wr_a1~", sharedId1, true, false, true);
                registry.registerName(a1);
                final TableToken b1 = registry.lockTableName("wr_b1", "wr_b1~", sharedId1, true, false, true);
                registry.registerName(b1);
                Assert.assertSame(a1, registry.getTableTokenByTableId(sharedId1));

                final SOCountDownLatch entered1 = new SOCountDownLatch(1);
                final SOCountDownLatch proceed1 = new SOCountDownLatch(1);
                enteredLatchRef.set(entered1);
                proceedLatchRef.set(proceed1);

                final AtomicBoolean isDone = new AtomicBoolean(false);
                final AtomicInteger observedNulls = new AtomicInteger();
                final AtomicReference<Throwable> threadError = new AtomicReference<>();

                final Thread poller = new Thread(() -> {
                    try {
                        while (!isDone.get()) {
                            if (registry.getTableTokenByTableId(sharedId1) == null) {
                                observedNulls.incrementAndGet();
                                break;
                            }
                            Os.pause();
                        }
                    } catch (Throwable t) {
                        threadError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                final Thread dropA1 = new Thread(() -> {
                    try {
                        Assert.assertTrue(registry.dropTable(a1));
                    } catch (Throwable t) {
                        threadError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                poller.start();
                dropA1.start();

                entered1.await();
                Assert.assertSame(b1, pausedCandidate.get());
                final TableToken b1Renamed = registry.rename("wr_b1", "wr_b1_renamed", b1);
                Assert.assertSame(a1, registry.getTableTokenByTableId(sharedId1));
                proceed1.countDown();
                dropA1.join();
                isDone.set(true);
                poller.join();

                if (threadError.get() != null) {
                    throw new RuntimeException(threadError.get());
                }
                Assert.assertEquals("getTableTokenByTableId returned null during shared-ID drop + WAL rename", 0, observedNulls.get());
                Assert.assertSame(b1Renamed, registry.getTableTokenByTableId(sharedId1));
                Assert.assertTrue(registry.dropTable(b1Renamed));
                Assert.assertNull(registry.getTableTokenByTableId(sharedId1));
                registry.purgeToken(a1);
                registry.purgeToken(b1Renamed);

                // Case 2: WAL tables A and B share sharedId2. While dropTable(A) pauses before
                // installing B, rename B -> bRenamed and then drop bRenamed. dropTable(A) must
                // observe bRenamed dropped and leave sharedId2 unmapped.
                pausedCandidate.set(null);
                final SOCountDownLatch entered2 = new SOCountDownLatch(1);
                final SOCountDownLatch proceed2 = new SOCountDownLatch(1);
                enteredLatchRef.set(entered2);
                proceedLatchRef.set(proceed2);

                final TableToken a2 = registry.lockTableName("wr_a2", "wr_a2~", sharedId2, true, false, true);
                registry.registerName(a2);
                final TableToken b2 = registry.lockTableName("wr_b2", "wr_b2~", sharedId2, true, false, true);
                registry.registerName(b2);

                final Thread dropA2 = new Thread(() -> {
                    try {
                        Assert.assertTrue(registry.dropTable(a2));
                    } catch (Throwable t) {
                        threadError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                dropA2.start();

                entered2.await();
                Assert.assertSame(b2, pausedCandidate.get());
                final TableToken b2Renamed = registry.rename("wr_b2", "wr_b2_renamed", b2);
                Assert.assertTrue(registry.dropTable(b2Renamed));
                proceed2.countDown();
                dropA2.join();

                if (threadError.get() != null) {
                    throw new RuntimeException(threadError.get());
                }
                Assert.assertNull(registry.getTableTokenByTableId(sharedId2));
                registry.purgeToken(a2);
                registry.purgeToken(b2Renamed);
            }
        });
    }

    @Test
    public void testSharedTableIdDropRecoversWhenReplacementDroppedConcurrently() throws Exception {
        assertMemoryLeak(() -> {
            final int nonWalSharedId = 1_800;
            final int walSharedId = 1_801;
            final AtomicReference<TableToken> pausedCandidate = new AtomicReference<>();
            final AtomicReference<SOCountDownLatch> enteredLatchRef = new AtomicReference<>();
            final AtomicReference<SOCountDownLatch> proceedLatchRef = new AtomicReference<>();

            engine.closeNameRegistry();
            try (TableNameRegistryRW registry = new TableNameRegistryRW(
                    engine,
                    new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString())
            ) {
                @Override
                protected void onBeforeSharedTableIdReplace(TableToken candidate) {
                    final SOCountDownLatch entered = enteredLatchRef.get();
                    final SOCountDownLatch proceed = proceedLatchRef.get();
                    if (entered != null && proceed != null && pausedCandidate.compareAndSet(null, candidate)) {
                        entered.countDown();
                        proceed.await();
                    }
                }
            }) {
                registry.reload();

                // Case 1: Three non-WAL views share nonWalSharedId. Drop A; while A pauses before
                // installing candidate, drop candidate concurrently. A must detect current == null,
                // remove the dropped candidate, and promote the third live survivor.
                final TableToken a1 = registry.lockTableName("nw_a", "nw_a~", nonWalSharedId, true, false, false);
                registry.registerName(a1);
                final TableToken b1 = registry.lockTableName("nw_b", "nw_b~", nonWalSharedId, true, false, false);
                registry.registerName(b1);
                final TableToken c1 = registry.lockTableName("nw_c", "nw_c~", nonWalSharedId, true, false, false);
                registry.registerName(c1);

                final SOCountDownLatch entered1 = new SOCountDownLatch(1);
                final SOCountDownLatch proceed1 = new SOCountDownLatch(1);
                enteredLatchRef.set(entered1);
                proceedLatchRef.set(proceed1);

                final AtomicReference<Throwable> dropError = new AtomicReference<>();
                final Thread dropA1 = new Thread(() -> {
                    try {
                        Assert.assertTrue(registry.dropTable(a1));
                    } catch (Throwable t) {
                        dropError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                dropA1.start();

                entered1.await();
                final TableToken picked1 = pausedCandidate.get();
                Assert.assertNotNull(picked1);
                final TableToken survivor1 = picked1 == b1 ? c1 : b1;
                Assert.assertTrue(registry.dropTable(picked1));
                proceed1.countDown();
                dropA1.join();

                if (dropError.get() != null) {
                    throw new RuntimeException(dropError.get());
                }
                Assert.assertSame(survivor1, registry.getTableTokenByTableId(nonWalSharedId));
                Assert.assertTrue(registry.dropTable(survivor1));
                Assert.assertNull(registry.getTableTokenByTableId(nonWalSharedId));

                // Case 2: Two WAL views share walSharedId. Drop A; while A pauses before installing B,
                // drop B concurrently (leaving B marked isDropped() in dirNameToTableTokenMap).
                // A must detect current.isDropped() and remove B, leaving walSharedId unmapped.
                pausedCandidate.set(null);
                final SOCountDownLatch entered2 = new SOCountDownLatch(1);
                final SOCountDownLatch proceed2 = new SOCountDownLatch(1);
                enteredLatchRef.set(entered2);
                proceedLatchRef.set(proceed2);

                final TableToken a2 = registry.lockTableName("w_a", "w_a~", walSharedId, true, false, true);
                registry.registerName(a2);
                final TableToken b2 = registry.lockTableName("w_b", "w_b~", walSharedId, true, false, true);
                registry.registerName(b2);

                final Thread dropA2 = new Thread(() -> {
                    try {
                        Assert.assertTrue(registry.dropTable(a2));
                    } catch (Throwable t) {
                        dropError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                dropA2.start();

                entered2.await();
                Assert.assertSame(b2, pausedCandidate.get());
                Assert.assertTrue(registry.dropTable(b2));
                proceed2.countDown();
                dropA2.join();

                if (dropError.get() != null) {
                    throw new RuntimeException(dropError.get());
                }
                Assert.assertNull(registry.getTableTokenByTableId(walSharedId));

                // Purging already-dropped tokens exercises unindexTableId when tableId is absent.
                registry.purgeToken(a2);
                registry.purgeToken(b2);
                Assert.assertNull(registry.getTableTokenByTableId(walSharedId));
            }
        });
    }

    @Test
    public void testSharedTableIdDropReplacesWithoutNullWindowAndHandlesConcurrentDrop() throws Exception {
        assertMemoryLeak(() -> {
            final TableNameRegistryRW registry = (TableNameRegistryRW) engine.getTableNameRegistry();
            final int sharedTableId = 1_500;

            // Seed a dropped WAL table and an unrelated live table so shared-ID scans skip both.
            final TableToken droppedWal = registry.lockTableName("dropped_wal", "dropped_wal~", 1_498, true, false, true);
            registry.registerName(droppedWal);
            Assert.assertTrue(registry.dropTable(droppedWal));
            final TableToken unrelatedLive = registry.lockTableName("unrelated_live", "unrelated_live~", 1_499, true, false, false);
            registry.registerName(unrelatedLive);

            // Rolling handoff between pairs sharing sharedTableId must never expose null.
            TableToken current = registry.lockTableName("s_0", "s_0~", sharedTableId, true, false, false);
            registry.registerName(current);

            final CyclicBarrier startBarrier = new CyclicBarrier(2);
            final AtomicBoolean isDone = new AtomicBoolean(false);
            final AtomicReference<Throwable> readerError = new AtomicReference<>();
            final AtomicInteger observedNulls = new AtomicInteger();

            final Thread reader = new Thread(() -> {
                try {
                    startBarrier.await();
                    while (!isDone.get()) {
                        final TableToken observed = registry.getTableTokenByTableId(sharedTableId);
                        if (observed == null) {
                            observedNulls.incrementAndGet();
                            break;
                        }
                        Assert.assertEquals(sharedTableId, observed.getTableId());
                    }
                } catch (Throwable t) {
                    readerError.set(t);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            reader.start();

            try {
                startBarrier.await();
                for (int i = 1; i <= 200; i++) {
                    final String name = "s_" + i;
                    final TableToken next = registry.lockTableName(name, name + "~", sharedTableId, true, false, false);
                    registry.registerName(next);
                    Assert.assertTrue(registry.dropTable(current));
                    current = next;
                }
            } finally {
                isDone.set(true);
                reader.join();
            }

            if (readerError.get() != null) {
                throw new RuntimeException(readerError.get());
            }
            Assert.assertEquals("getTableTokenByTableId returned null while another table sharing the id was live", 0, observedNulls.get());
            Assert.assertSame(current, registry.getTableTokenByTableId(sharedTableId));
            Assert.assertTrue(registry.dropTable(current));
            Assert.assertNull(registry.getTableTokenByTableId(sharedTableId));

            // Concurrent drops of two tables sharing an id must never leave a dropped token indexed.
            final int concurrentDropId = 1_600;
            final AtomicReference<Throwable> dropError = new AtomicReference<>();
            for (int round = 0; round < 50; round++) {
                final String nameA = "cd_a_" + round;
                final String nameB = "cd_b_" + round;
                final TableToken tokenA = registry.lockTableName(nameA, nameA + "~", concurrentDropId, true, false, false);
                registry.registerName(tokenA);
                final TableToken tokenB = registry.lockTableName(nameB, nameB + "~", concurrentDropId, true, false, false);
                registry.registerName(tokenB);

                final CyclicBarrier dropBarrier = new CyclicBarrier(2);
                final Thread dropperB = new Thread(() -> {
                    try {
                        dropBarrier.await();
                        Assert.assertTrue(registry.dropTable(tokenB));
                    } catch (Throwable t) {
                        dropError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                dropperB.start();
                dropBarrier.await();
                Assert.assertTrue(registry.dropTable(tokenA));
                dropperB.join();

                if (dropError.get() != null) {
                    throw new RuntimeException(dropError.get());
                }
                Assert.assertNull(registry.getTableTokenByTableId(concurrentDropId));
            }

            // Renaming the non-indexed table of a genuinely shared id keeps the indexed table live,
            // and dropping the indexed table promotes the renamed survivor.
            final int renameSharedId = 1_700;
            final TableToken owner = registry.lockTableName("sh_owner", "sh_owner~", renameSharedId, true, false, false);
            registry.registerName(owner);
            final TableToken other = registry.lockTableName("sh_other", "sh_other~", renameSharedId, true, false, false);
            registry.registerName(other);
            Assert.assertSame(owner, registry.getTableTokenByTableId(renameSharedId));

            final TableToken otherRenamed = registry.lockTableName("sh_other_2", "sh_other_2~", renameSharedId, true, false, false);
            registry.rename(other, otherRenamed);
            Assert.assertSame(owner, registry.getTableTokenByTableId(renameSharedId));

            Assert.assertTrue(registry.dropTable(owner));
            Assert.assertSame(otherRenamed, registry.getTableTokenByTableId(renameSharedId));
            Assert.assertTrue(registry.dropTable(otherRenamed));
            Assert.assertNull(registry.getTableTokenByTableId(renameSharedId));

            Assert.assertTrue(registry.dropTable(unrelatedLive));
            registry.purgeToken(droppedWal);
        });
    }

    @Test
    public void testSwapTableSameTableIdNeverNullAndNoSharedIdLatch() throws Exception {
        assertMemoryLeak(() -> {
            final TableNameRegistryRW registry = (TableNameRegistryRW) engine.getTableNameRegistry();
            final int tableId = 2_000;
            TableToken current = registry.lockTableName("swap_t", "swap_t~0", tableId, true, false, true);
            registry.registerName(current);
            Assert.assertFalse(registry.hasSharedTableIds());
            Assert.assertSame(current, registry.getTableTokenByTableId(tableId));

            final CyclicBarrier startBarrier = new CyclicBarrier(2);
            final AtomicBoolean isDone = new AtomicBoolean(false);
            final AtomicReference<Throwable> readerError = new AtomicReference<>();
            final AtomicInteger observedNulls = new AtomicInteger();

            final Thread reader = new Thread(() -> {
                try {
                    startBarrier.await();
                    while (!isDone.get()) {
                        final TableToken observed = registry.getTableTokenByTableId(tableId);
                        if (observed == null) {
                            observedNulls.incrementAndGet();
                            break;
                        }
                        Assert.assertEquals(tableId, observed.getTableId());
                    }
                } catch (Throwable t) {
                    readerError.set(t);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            reader.start();

            try {
                startBarrier.await();
                for (int i = 1; i <= 200; i++) {
                    final TableToken next = registry.swapTable(
                            current,
                            "swap_t",
                            "swap_t~" + i,
                            tableId,
                            TableToken.Type.VIEW,
                            true
                    );
                    Assert.assertNotNull(next);
                    current = next;
                }
            } finally {
                isDone.set(true);
                reader.join();
            }

            if (readerError.get() != null) {
                throw new RuntimeException(readerError.get());
            }
            Assert.assertEquals("getTableTokenByTableId returned null during swapTable with same tableId", 0, observedNulls.get());
            Assert.assertFalse("swapTable with same tableId latched hasSharedTableIds", registry.hasSharedTableIds());
            Assert.assertSame(current, registry.getTableTokenByTableId(tableId));

            Assert.assertTrue(registry.dropTable(current));
            Assert.assertNull(registry.getTableTokenByTableId(tableId));
        });
    }

    @Test
    public void testTableTokenByTableIdSharedByTwoTables() throws Exception {
        assertMemoryLeak(() -> {
            final TableNameRegistry registry = engine.getTableNameRegistry();
            final TableToken token1 = registry.lockTableName("v1", "v1~", 1_000, true, false, false);
            registry.registerName(token1);
            final TableToken token2 = registry.lockTableName("v2", "v2~", 1_000, true, false, false);
            registry.registerName(token2);
            Assert.assertSame(token1, engine.getTableTokenByTableId(1_000));

            Assert.assertTrue(registry.dropTable(token1));
            Assert.assertSame(token2, engine.getTableTokenByTableId(1_000));

            Assert.assertTrue(registry.dropTable(token2));
            Assert.assertNull(engine.getTableTokenByTableId(1_000));
        });
    }

    @Test
    public void testWalRenameAndConcurrentDropNeverLeavesDroppedTokenInTableIdMap() throws Exception {
        assertMemoryLeak(() -> {
            final TableNameRegistryRW registry = (TableNameRegistryRW) engine.getTableNameRegistry();

            // Interleaving A1: DROP TABLE t2 runs during WAL rename I/O window before rename(T1, T2).
            final int id1 = 2_100;
            final TableToken t1 = registry.lockTableName("rd_t1", "rd_t1~2100", id1, true, false, true);
            registry.registerName(t1);
            final TableToken t2 = registry.addTableAlias("rd_t2", t1);
            Assert.assertNotNull(t2);
            Assert.assertTrue(registry.dropTable(t2));
            // Late rename finishes after dropTable(t2): must NOT resurrect dirName or re-insert into tableId map.
            registry.rename(t1, t2);
            Assert.assertNull(registry.getTableToken("rd_t1"));
            Assert.assertNull(registry.getTableToken("rd_t2"));
            Assert.assertTrue(registry.isTableDropped(t2));
            Assert.assertNull("dropped token must not remain in tableIdToTableTokenMap", registry.getTableTokenByTableId(id1));

            // Interleaving A2: DROP + purgeToken both complete before late rename(T1, T2).
            final int id2 = 2_101;
            final TableToken p1 = registry.lockTableName("rd_p1", "rd_p1~2101", id2, true, false, true);
            registry.registerName(p1);
            final TableToken p2 = registry.addTableAlias("rd_p2", p1);
            Assert.assertNotNull(p2);
            Assert.assertTrue(registry.dropTable(p2));
            registry.purgeToken(p2);
            registry.rename(p1, p2);
            Assert.assertNull(registry.getTableToken("rd_p1"));
            Assert.assertNull(registry.getTableToken("rd_p2"));
            Assert.assertNull("purged token must not be re-inserted into tableIdToTableTokenMap", registry.getTableTokenByTableId(id2));

            // Interleaving A3: Real on-disk WAL table where DROP(t2) precedes late rename(t1, t2);
            // reload() must not resurrect old name t1 or new name t2 while directory remains on disk.
            final TableToken real1 = createTableWal("rd_real1");
            final TableToken real2 = registry.addTableAlias("rd_real2", real1);
            Assert.assertNotNull(real2);
            Assert.assertTrue(registry.dropTable(real2));
            registry.rename(real1, real2);
            Assert.assertNull(registry.getTableToken("rd_real1"));
            Assert.assertNull(registry.getTableToken("rd_real2"));
            Assert.assertTrue(registry.isTableDropped(real2));
            Assert.assertNull("dropped real table must not remain in tableIdToTableTokenMap", registry.getTableTokenByTableId(real1.getTableId()));

            // Reload must not resurrect any of the dropped tables from tables.d.
            registry.reload();
            Assert.assertNull(registry.getTableToken("rd_t1"));
            Assert.assertNull(registry.getTableToken("rd_t2"));
            Assert.assertNull(registry.getTableToken("rd_p1"));
            Assert.assertNull(registry.getTableToken("rd_p2"));
            Assert.assertNull(registry.getTableToken("rd_real1"));
            Assert.assertNull(registry.getTableToken("rd_real2"));
            Assert.assertTrue(registry.isTableDropped(real1));
            Assert.assertNull(registry.getTableTokenByTableId(id1));
            Assert.assertNull(registry.getTableTokenByTableId(id2));
            Assert.assertNull(registry.getTableTokenByTableId(real1.getTableId()));

            // Concurrent race stress: rename(oldToken, newToken) vs dropTable(newToken) (+ optional purge).
            final AtomicReference<Throwable> workerError = new AtomicReference<>();
            for (int round = 0; round < 200; round++) {
                final int tableId = 2_200 + round;
                final String oldName = "race_old_" + round;
                final String newName = "race_new_" + round;
                final String dirName = oldName + "~" + tableId;
                final TableToken oldToken = registry.lockTableName(oldName, dirName, tableId, true, false, true);
                registry.registerName(oldToken);
                final TableToken newToken = registry.addTableAlias(newName, oldToken);
                Assert.assertNotNull(newToken);
                final boolean doPurge = (round & 1) == 0;

                final CyclicBarrier barrier = new CyclicBarrier(2);
                final Thread dropper = new Thread(() -> {
                    try {
                        barrier.await();
                        Assert.assertTrue(registry.dropTable(newToken));
                        if (doPurge) {
                            registry.purgeToken(newToken);
                        }
                    } catch (Throwable t) {
                        workerError.set(t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                dropper.start();
                barrier.await();
                registry.rename(oldToken, newToken);
                dropper.join();

                if (workerError.get() != null) {
                    throw new RuntimeException(workerError.get());
                }
                Assert.assertNull("round " + round + ": old name leaked", registry.getTableToken(oldName));
                Assert.assertNull("round " + round + ": new name leaked", registry.getTableToken(newName));
                Assert.assertNull(
                        "round " + round + ": dropped token stuck in tableIdToTableTokenMap",
                        registry.getTableTokenByTableId(tableId)
                );
            }
        });
    }

    @Test
    public void testWalRenameRacingWithDropEvictsOldNameFromMetadataCache() throws Exception {
        assertMemoryLeak(() -> {
            final TableNameRegistryRW registry = (TableNameRegistryRW) engine.getTableNameRegistry();

            // Case 1: DROP TABLE t2 races during WAL rename I/O before renameToNew(t1, t2).
            // Bump metadataVersion > 0 on t1 so a stale MetadataCache entry would block
            // hydration of a recreated t1 (which starts at metadataVersion 0).
            execute("create table t1 (a int, b int, ts timestamp) timestamp(ts) partition by day wal");
            execute("alter table t1 add column c int");
            drainWalQueue();

            final TableToken oldToken1 = engine.verifyTableName("t1");
            try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                final CairoTable cached = metadataRO.getTable(oldToken1);
                Assert.assertNotNull(cached);
                Assert.assertEquals(oldToken1, cached.getTableToken());
                Assert.assertTrue(cached.getMetadataVersion() > 0);
            }

            final TableToken alias1 = registry.addTableAlias("t2", oldToken1);
            Assert.assertNotNull(alias1);
            Assert.assertTrue(registry.dropTable(alias1));
            // Late rename hits the !isLive branch in renameToNew and must evict oldToken1 from MetadataCache.
            registry.rename(oldToken1, alias1);

            try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                Assert.assertNull("old token must be evicted from MetadataCache on !isLive rename", metadataRO.getTable(oldToken1));
                Assert.assertNull("dropped alias must not be present in MetadataCache", metadataRO.getTable(alias1));
            }

            // Recreate t1 with a different schema at metadataVersion 0; SHOW COLUMNS and SHOW CREATE TABLE
            // must reflect the recreated table rather than throwing TableReferenceOutOfDateException or
            // returning stale columns from dropped oldToken1.
            execute("create table t1 (x string, ts timestamp) timestamp(ts) partition by day wal");
            final TableToken recreated1 = engine.verifyTableName("t1");
            Assert.assertNotEquals(oldToken1.getTableId(), recreated1.getTableId());
            try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                final CairoTable cached = metadataRO.getTable(recreated1);
                Assert.assertNotNull(cached);
                Assert.assertEquals(recreated1, cached.getTableToken());
            }
            assertQuery("SHOW COLUMNS FROM t1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(
                            "column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude\n" +
                                    "x\tSTRING\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t\n" +
                                    "ts\tTIMESTAMP\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t\n"
                    );
            assertQuery("SHOW CREATE TABLE t1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(
                            "ddl\n" +
                                    "CREATE TABLE 't1' ( \n" +
                                    "\tx STRING,\n" +
                                    "\tts TIMESTAMP\n" +
                                    ") timestamp(ts) PARTITION BY DAY;\n"
                    );

            // Case 2: DROP TABLE + purgeToken both complete before late rename(p1, p2).
            execute("create table p1 (a int, ts timestamp) timestamp(ts) partition by day wal");
            execute("alter table p1 add column b long");
            drainWalQueue();

            final TableToken oldToken2 = engine.verifyTableName("p1");
            final TableToken alias2 = registry.addTableAlias("p2", oldToken2);
            Assert.assertNotNull(alias2);
            Assert.assertTrue(registry.dropTable(alias2));
            registry.purgeToken(alias2);
            registry.rename(oldToken2, alias2);

            try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                Assert.assertNull("purged old token must be evicted from MetadataCache on !isLive rename", metadataRO.getTable(oldToken2));
            }

            execute("create table p1 (y double, ts timestamp) timestamp(ts) partition by day wal");
            final TableToken recreated2 = engine.verifyTableName("p1");
            Assert.assertNotEquals(oldToken2.getTableId(), recreated2.getTableId());
            assertQuery("SHOW COLUMNS FROM p1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(
                            "column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude\n" +
                                    "y\tDOUBLE\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t\n" +
                                    "ts\tTIMESTAMP\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t\n"
                    );
            assertQuery("SHOW CREATE TABLE p1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(
                            "ddl\n" +
                                    "CREATE TABLE 'p1' ( \n" +
                                    "\ty DOUBLE,\n" +
                                    "\tts TIMESTAMP\n" +
                                    ") timestamp(ts) PARTITION BY DAY;\n"
                    );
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
}
