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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.ReverseTableMapItem;
import io.questdb.cairo.TableFlagResolverImpl;
import io.questdb.cairo.TableModeState;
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
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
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

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.GrowOnlyTableNameRegistryStore.OPERATION_ADD;
import static io.questdb.cairo.GrowOnlyTableNameRegistryStore.OPERATION_REMOVE;
import static io.questdb.cairo.TableUtils.META_FILE_NAME;
import static io.questdb.cairo.TableUtils.TABLE_TYPE_WAL;
import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;
import static io.questdb.cairo.wal.WalUtils.CONVERT_FILE_NAME;
import static io.questdb.cairo.wal.WalUtils.SEQ_DIR;
import static io.questdb.cairo.wal.WalUtils.TABLE_REGISTRY_NAME_FILE;
import static io.questdb.cairo.wal.WalUtils.TXNLOG_FILE_NAME;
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
    public void testDropCollidingWithRenameReleasesNames() throws Exception {
        final AtomicBoolean isArmed = new AtomicBoolean();
        final SOCountDownLatch renameStarted = new SOCountDownLatch(1);
        final SOCountDownLatch dropFinished = new SOCountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                // The rename has reserved the new name here and still holds the old one.
                if (Utf8s.endsWithAscii(name, TableUtils.TABLE_NAME_FILE) && isArmed.compareAndSet(true, false)) {
                    renameStarted.countDown();
                    if (!dropFinished.await(TimeUnit.SECONDS.toNanos(30))) {
                        throw new AssertionError("drop never finished");
                    }
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE a (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            isArmed.set(true);
            final Thread renamer = executeInThread("RENAME TABLE a TO b", failure);
            try {
                Assert.assertTrue("the rename never started", renameStarted.await(TimeUnit.SECONDS.toNanos(30)));
                execute("DROP TABLE a");
            } finally {
                dropFinished.countDown();
                renamer.join(TimeUnit.SECONDS.toMillis(30));
            }
            Assert.assertFalse("the rename did not finish", renamer.isAlive());

            // A name that stays locked makes CREATE TABLE IF NOT EXISTS spin until a restart.
            for (String name : new String[]{"a", "b"}) {
                Assert.assertFalse(
                        "the name is still locked [name=" + name + ']',
                        TableNameRegistry.isLocked(engine.getTableNameRegistry().getTableToken(name))
                );
                final Thread creator = executeInThread(
                        "CREATE TABLE IF NOT EXISTS " + name + " (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL",
                        failure
                );
                try {
                    creator.join(TimeUnit.SECONDS.toMillis(30));
                    Assert.assertFalse("the name is still locked [name=" + name + ']', creator.isAlive());
                } finally {
                    if (creator.isAlive()) {
                        creator.interrupt();
                        creator.join(TimeUnit.SECONDS.toMillis(5));
                    }
                }
            }
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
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
    public void testDroppedDeltaTablePreservesDeltaFlagAcrossReloadAndCompaction() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_TABLE_REGISTRY_COMPACTION_THRESHOLD, 0);
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final TableFlagResolverImpl flagResolver = new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString());
            final TableModel tm = new TableModel(configuration, "delta_t", PartitionBy.DAY)
                    .timestamp().col("c", ColumnType.LONG);

            engine.closeNameRegistry();
            // 1. Normal Delta CREATE -> DROP -> _meta/_txn deleted -> reload RW & RO -> compact -> reload again.
            //    Also verify dropping Delta and recreating a non-Delta WAL table under the SAME name keeps
            //    isDelta=true on the old dropped dir and isDelta=false on the new live dir.
            try (Path path = new Path()) {
                try (TableNameRegistryRW rw = new TableNameRegistryRW(engine, flagResolver)) {
                    rw.reload();
                    final TableToken deltaToken = rw.lockTableName("delta_t", "delta_t~1", 1, false, false, true);
                    TestUtils.createTable(tm, configuration, ColumnType.VERSION, 1, deltaToken);
                    writeTxnLogPackStart(ff, path, deltaToken.getDirName(), 1L);
                    rw.registerName(deltaToken, TableModeState.DeltaRuns.INSTANCE);
                    rw.dropTable(deltaToken);

                    // Simulate ApplyWal2TableJob.cleanDroppedTableDirectory deleting _meta and _txn while txn_seq survives.
                    Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(deltaToken.getDirName()).concat(META_FILE_NAME).$()));
                    Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(deltaToken.getDirName()).concat(TXN_FILE_NAME).$()));

                    // Recreate a non-Delta WAL table with the exact same logical name "delta_t" in a new dir "delta_t~2".
                    final TableToken liveWalToken = rw.lockTableName("delta_t", "delta_t~2", 2, false, false, true);
                    TestUtils.createTable(tm, configuration, ColumnType.VERSION, 2, liveWalToken);
                    writeTxnLogPackStart(ff, path, liveWalToken.getDirName(), 0L);
                    rw.registerName(liveWalToken);
                }

                // Reload into fresh RW (triggers compaction because threshold=0 and tableToCompact>0) and RO registries.
                try (TableNameRegistryRW rw = new TableNameRegistryRW(engine, flagResolver);
                     TableNameRegistryRO ro = new TableNameRegistryRO(engine, flagResolver)) {
                    rw.reload();
                    Assert.assertTrue("Part 1 reload must compact tables.d.0 into tables.d.1",
                            ff.exists(path.of(configuration.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).put(".1").$()));
                    ro.reload();

                    final ReverseTableMapItem rwDropped = rw.getReverseMapItemByDirName("delta_t~1");
                    Assert.assertNotNull(rwDropped);
                    Assert.assertTrue(rwDropped.isDropped());
                    Assert.assertTrue("dropped Delta token must retain isDelta across reload", rw.getTableModeState(rwDropped.getToken()).isDelta());

                    final ReverseTableMapItem roDropped = ro.getReverseMapItemByDirName("delta_t~1");
                    Assert.assertNotNull(roDropped);
                    Assert.assertTrue(roDropped.isDropped());
                    Assert.assertTrue("RO registry must retain isDelta on dropped Delta token", ro.getTableModeState(roDropped.getToken()).isDelta());

                    final TableToken live = rw.getTableToken("delta_t");
                    Assert.assertEquals("delta_t~2", live.getDirName());
                    Assert.assertFalse("recreated non-Delta table must not inherit isDelta", rw.getTableModeState(live).isDelta());
                }

                // Delete txn_seq/_txnlog on delta_t~1 and reload from compacted tables.d.1 to prove
                // compaction itself persisted TABLE_NAME_ENTRY_FLAG_DELTA on disk.
                Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat("delta_t~1").concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$()));
                try (TableNameRegistryStore store = new TableNameRegistryStore(configuration, flagResolver)) {
                    store.lock();
                    final ConcurrentHashMap<TableToken> forward = new ConcurrentHashMap<>();
                    final ConcurrentHashMap<ReverseTableMapItem> reverse = new ConcurrentHashMap<>();
                    final ConcurrentHashMap<TableModeState> modes = new ConcurrentHashMap<>();
                    store.reload(forward, reverse, modes, null);
                    final ReverseTableMapItem item = reverse.get("delta_t~1");
                    Assert.assertNotNull(item);
                    Assert.assertTrue(item.isDropped());
                    Assert.assertTrue("compacted tables.d.1 must preserve isDelta without _txnlog", modes.get("delta_t~1").isDelta());
                }

                // 2. Legacy flags==0 OPERATION_ADD -> OPERATION_REMOVE (both with _meta intact and with _meta deleted),
                //    AND missing OPERATION_ADD (only OPERATION_REMOVE) for Delta vs non-Delta WAL dirs.
                final String legacyWithMeta = "legacy_meta~10";
                final String legacyNoMeta = "legacy_nometa~11";
                final String orphanDelta = "orphan_delta~12";
                final String orphanWal = "orphan_wal~13";

                final TableToken t10 = new TableToken("legacy_meta", legacyWithMeta, null, 10, true, false, false);
                final TableToken t11 = new TableToken("legacy_nometa", legacyNoMeta, null, 11, true, false, false);
                final TableToken t12 = new TableToken("orphan_delta", orphanDelta, null, 12, true, false, false);
                final TableToken t13 = new TableToken("orphan_wal", orphanWal, null, 13, true, false, false);

                TestUtils.createTable(tm, configuration, ColumnType.VERSION, 10, t10);
                writeTxnLogPackStart(ff, path, legacyWithMeta, 1L);

                TestUtils.createTable(tm, configuration, ColumnType.VERSION, 11, t11);
                writeTxnLogPackStart(ff, path, legacyNoMeta, 1L);
                Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(legacyNoMeta).concat(META_FILE_NAME).$()));

                TestUtils.createTable(tm, configuration, ColumnType.VERSION, 12, t12);
                writeTxnLogPackStart(ff, path, orphanDelta, 1L);
                Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(orphanDelta).concat(META_FILE_NAME).$()));

                TestUtils.createTable(tm, configuration, ColumnType.VERSION, 13, t13);
                writeTxnLogPackStart(ff, path, orphanWal, 0L);
                Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(orphanWal).concat(META_FILE_NAME).$()));

                // Replace tables.d.* with a controlled file containing legacy flags==0 and remove-only entries.
                for (int v = 0; v < 10; v++) {
                    ff.removeQuiet(path.of(configuration.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).put('.').put(v).$());
                }
                try (MemoryMARW mem = Vm.getCMARWInstance()) {
                    mem.smallFile(ff, path.of(configuration.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).put(".0").$(), MemoryTag.MMAP_DEFAULT);
                    mem.putLong(Long.BYTES);
                    writeRawRegistryEntry(mem, OPERATION_ADD, "legacy_meta", legacyWithMeta, 10, TABLE_TYPE_WAL, 0L);
                    writeRawRegistryEntry(mem, OPERATION_REMOVE, "legacy_meta", legacyWithMeta, 10, TABLE_TYPE_WAL, 0L);
                    writeRawRegistryEntry(mem, OPERATION_ADD, "legacy_nometa", legacyNoMeta, 11, TABLE_TYPE_WAL, 0L);
                    writeRawRegistryEntry(mem, OPERATION_REMOVE, "legacy_nometa", legacyNoMeta, 11, TABLE_TYPE_WAL, 0L);
                    writeRawRegistryEntry(mem, OPERATION_REMOVE, "orphan_delta", orphanDelta, 12, TABLE_TYPE_WAL, 0L);
                    writeRawRegistryEntry(mem, OPERATION_REMOVE, "orphan_wal", orphanWal, 13, TABLE_TYPE_WAL, 0L);
                    mem.sync(false);
                }

                // First reload triggers compaction (forceCompact due to flags==0); verify all 4 tokens and tables.d.1.
                try (TableNameRegistryRW rw = new TableNameRegistryRW(engine, flagResolver)) {
                    rw.reload();
                    Assert.assertTrue("Part 2 reload must compact tables.d.0 into tables.d.1",
                            ff.exists(path.of(configuration.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).put(".1").$()));
                    Assert.assertTrue("legacy flags==0 drop with _meta intact must recover isDelta",
                            isDroppedDelta(rw, legacyWithMeta));
                    Assert.assertTrue("legacy flags==0 drop without _meta must recover isDelta",
                            isDroppedDelta(rw, legacyNoMeta));
                    Assert.assertTrue("remove-only Delta dir must recover isDelta from _txnlog",
                            isDroppedDelta(rw, orphanDelta));
                    Assert.assertFalse("remove-only non-Delta WAL dir must stay isDelta=false",
                            isDroppedDelta(rw, orphanWal));
                }

                // Remove _txnlog from legacyNoMeta and orphanDelta before reloading from compacted tables.d.1
                // to prove isDelta is read from persisted registry flags rather than falling back to _txnlog.
                Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(legacyNoMeta).concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$()));
                Assert.assertTrue(ff.removeQuiet(path.of(configuration.getDbRoot()).concat(orphanDelta).concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$()));
                try (TableNameRegistryRW rw = new TableNameRegistryRW(engine, flagResolver)) {
                    rw.reload();
                    Assert.assertTrue(isDroppedDelta(rw, legacyWithMeta));
                    Assert.assertTrue(isDroppedDelta(rw, legacyNoMeta));
                    Assert.assertTrue(isDroppedDelta(rw, orphanDelta));
                    Assert.assertFalse(isDroppedDelta(rw, orphanWal));
                }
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
                store.reload(new ConcurrentHashMap<>(1), new ConcurrentHashMap<>(1), null, null);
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

    private static Thread executeInThread(String sql, AtomicReference<Throwable> failure) {
        final Thread thread = new Thread(() -> {
            try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                execute(sql, executionContext);
            } catch (Throwable th) {
                failure.compareAndSet(null, th);
            } finally {
                Path.clearThreadLocals();
            }
        });
        thread.setDaemon(true);
        thread.start();
        return thread;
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

    private static boolean isDroppedDelta(TableNameRegistry registry, CharSequence dirName) {
        final ReverseTableMapItem item = registry.getReverseMapItemByDirName(dirName);
        Assert.assertTrue(item.isDropped());
        return registry.getTableModeState(item.getToken()).isDelta();
    }

    private static void writeRawRegistryEntry(
            MemoryMARW mem,
            int operation,
            String tableName,
            String dirName,
            int tableId,
            int tableType,
            long flags
    ) {
        mem.putInt(operation);
        mem.putStr(tableName);
        mem.putStr(dirName);
        mem.putInt(tableId);
        mem.putInt(tableType);
        if (operation != OPERATION_REMOVE) {
            mem.putLong(flags);
            for (int i = 1; i < 8; i++) {
                mem.putLong(0L);
            }
        }
        mem.putLong(0L, mem.getAppendOffset());
    }

    private static void writeTxnLogPackStart(FilesFacade ff, Path path, CharSequence dirName, long packStartTxn) {
        path.of(configuration.getDbRoot()).concat(dirName).concat(SEQ_DIR);
        Assert.assertEquals(0, ff.mkdirs(path.slash(), configuration.getMkDirMode()));
        try (MemoryMARW mem = Vm.getCMARWInstance()) {
            mem.smallFile(ff, path.concat(TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
            mem.putLong(TableTransactionLogFile.PACK_START_TXN_OFFSET_64, packStartTxn);
            mem.jumpTo(TableTransactionLogFile.HEADER_SIZE);
            mem.sync(false);
        }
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
