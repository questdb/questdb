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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableDiskSizeCache;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Chars;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8StringList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.ToLongFunction;

@RunWith(Parameterized.class)
public class TableDiskSizeCacheTest extends AbstractCairoTest {
    private static final String[] PARTITIONS = {"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"};
    private static final long WINDOW_MICROS = TableDiskSizeCache.RACY_WINDOW_MILLIS * 1000L;
    private final boolean isMergeAppend;

    public TableDiskSizeCacheTest(boolean isMergeAppend) {
        this.isMergeAppend = isMergeAppend;
    }

    @Parameterized.Parameters(name = "mergeAppend={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // production leaves merge-append off, the suite turns it on: the writer changes partition files differently
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
        // two row groups in a Parquet partition, so that a merge updates the file in place
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        setCurrentMicros(System.currentTimeMillis() * 1000L);
    }

    @Test
    public void testCallBlockedAtFileStepDoesNotHoldUpOtherCalls() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createThreeDayTable(true, false);
            engine.releaseAllWriters();
            final AtomicInteger concurrentCalls = new AtomicInteger();
            final TestUtils.LeakProneCode concurrentCall = () -> {
                try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                    assertDiskSize(engine, executionContext, "x");
                }
                concurrentCalls.incrementAndGet();
            };
            final String[] steps = {
                    "table listing",
                    "partition time read",
                    "walk of a directory _txn does not list",
                    "walk of a partition inside its window",
                    "walk of the last partition",
                    "walk of a partition whose size the call keeps"
            };
            final Runnable[] hooks = {
                    () -> ff.onListing(Files.SEPARATOR + token("x").getDirName(), concurrentCall),
                    () -> ff.onLastModified(Files.SEPARATOR + "2024-01-01", concurrentCall),
                    () -> ff.onDirSize(Files.SEPARATOR + WalUtils.SEQ_DIR, concurrentCall),
                    () -> ff.onDirSize(Files.SEPARATOR + "2024-01-01", concurrentCall),
                    () -> ff.onDirSize(Files.SEPARATOR + "2024-01-03", concurrentCall),
                    () -> {
                        advanceClock(WINDOW_MICROS);
                        ff.onDirSize(Files.SEPARATOR + "2024-01-01", concurrentCall);
                    }
            };
            final StringSink heldUpSteps = new StringSink();
            for (int i = 0; i < steps.length; i++) {
                hooks[i].run();
                assertDiskSize("x");
                try {
                    ff.assertFired();
                } catch (AssertionError e) {
                    heldUpSteps.put(steps[i]).put(": ").put(e.getMessage()).put('\n');
                }
            }
            TestUtils.assertEquals("", heldUpSteps);
            Assert.assertEquals(steps.length, concurrentCalls.get());
            assertWalks(ff);
        });
    }

    @Test
    public void testConcurrentMeasurementsAndDdlLeaveNoDroppedTables() throws Exception {
        assertMemoryLeak(() -> {
            createSystemTables();
            createDailyTable("stable", false);
            assertDiskSize("stable");
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            final int pollerCount = 3;
            final ReadWriteLock pollLock = new ReentrantReadWriteLock(true);
            final AtomicBoolean isStopped = new AtomicBoolean();
            final AtomicLong completedPolls = new AtomicLong();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final ObjList<Thread> pollers = new ObjList<>();
            for (int t = 0; t < pollerCount; t++) {
                final String sql = t == 0
                        ? "SELECT diskSize FROM table_storage()"
                        : "SELECT diskSize FROM table_storage() WHERE tableName = 'churn" + t + "'";
                final Thread poller = new Thread(() -> {
                    try (
                            // non-stop polls would fill the log queue, and a failed DDL waits for a slot in errorW()
                            SqlExecutionContext executionContext = new SqlExecutionContextImpl(engine, 1) {
                                @Override
                                public boolean shouldLogSql() {
                                    return false;
                                }
                            }.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null);
                            RecordCursorFactory factory = engine.select(sql, executionContext)
                    ) {
                        while (!isStopped.get()) {
                            pollLock.readLock().lock();
                            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getLong(0);
                                }
                                completedPolls.incrementAndGet();
                            } catch (CairoException e) {
                                // non-WAL DDL locks the table, which fails the poll with or without the cache
                                if (!Chars.contains(e.getFlyweightMessage(), "table busy")) {
                                    throw e;
                                }
                            } finally {
                                pollLock.readLock().unlock();
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        Path.clearThreadLocals();
                    }
                });
                pollers.add(poller);
                poller.start();
            }

            try {
                for (int i = 0; i < 60; i++) {
                    final String name = "churn" + (1 + i % (pollerCount - 1));
                    final boolean isWal = i % 2 == 0;
                    execute("CREATE TABLE " + name + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                    execute("INSERT INTO " + name + " SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x FROM long_sequence(30)");
                    if (isWal) {
                        drainWalQueue();
                    }
                    if (i % 3 == 0) {
                        executeRetryingBusy("RENAME TABLE " + name + " TO " + name + "_renamed", pollLock);
                        executeRetryingBusy("DROP TABLE " + name + "_renamed", pollLock);
                    } else {
                        executeRetryingBusy("DROP TABLE " + name, pollLock);
                    }
                }
            } finally {
                isStopped.set(true);
                for (int i = 0, n = pollers.size(); i < n; i++) {
                    pollers.getQuick(i).join();
                }
            }
            if (error.get() != null) {
                throw new AssertionError(error.get());
            }
            Assert.assertTrue(completedPolls.get() > 0);

            drainWalQueue();
            drainPurgeJob();
            Assert.assertEquals(PARTITIONS.length, cache.getPartitionCount(token("stable")));
            Assert.assertEquals(1, cache.getTableCount());
            execute("DROP TABLE stable");
            Assert.assertEquals(0, cache.getTableCount());
        });
    }

    @Test
    public void testConcurrentMeasurementsDuringWrites() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            createDailyTable("y", true);

            final int threadCount = 4;
            final int iterations = 30;
            final CyclicBarrier barrier = new CyclicBarrier(threadCount + 1);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final ObjList<Thread> threads = new ObjList<>();
            for (int t = 0; t < threadCount; t++) {
                final Thread thread = new Thread(() -> {
                    try {
                        barrier.await();
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                        return;
                    }
                    try (
                            SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine);
                            RecordCursorFactory factory = engine.select("SELECT * FROM table_storage()", executionContext)
                    ) {
                        for (int i = 0; i < iterations; i++) {
                            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                                final Record record = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    Assert.assertNotNull(record.getStrA(2));
                                    Assert.assertTrue(record.getLong(4) > 0);
                                    Assert.assertTrue(record.getLong(5) > 0);
                                }
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        Path.clearThreadLocals();
                    }
                });
                threads.add(thread);
                thread.start();
            }

            barrier.await();
            for (int i = 0; i < 20; i++) {
                execute("INSERT INTO x VALUES ('" + PARTITIONS[i % PARTITIONS.length] + "T12:00:00.000000Z', 'z', " + i + ", 'v')");
            }
            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }
            if (error.get() != null) {
                throw new AssertionError(error.get());
            }

            engine.releaseAllWriters();
            assertDiskSize("x");
            assertDiskSize("y");
        });
    }

    @Test
    public void testConcurrentResyncDuringSealedMeasurement() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();

            // 1. DROP PARTITION mid-measurement: hook fires on the 2nd sealed partition's
            // getLastModified and drops the 1st sealed partition (whose pre-drop dirMtime was
            // already read). Eviction marks the dropped PartitionEntry evicted so the outer call
            // walks it without resurrecting it or returning its stale publishedSize.
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            long settledSize = settle("x");
            final AtomicLong droppedPartitionSize = new AtomicLong();
            final AtomicReference<String> droppedPartition = new AtomicReference<>();
            try (
                    Path path = new Path();
                    TxReader laggingPreDropTx = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                TableUtils.setTxReaderPath(laggingPreDropTx, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(laggingPreDropTx, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                final long droppedOuterSize = measureWithActionAtSecondStat(ff, () -> {
                    final String firstPartition = ff.firstStattedDirName();
                    droppedPartition.set(firstPartition);
                    try (Path p = new Path()) {
                        droppedPartitionSize.set(Files.getDirSize(tableDir(p, "x").concat(firstPartition)));
                    }
                    exec("ALTER TABLE x DROP PARTITION LIST '" + firstPartition + "'");
                });
                Assert.assertEquals(settledSize - droppedPartitionSize.get(), droppedOuterSize);
                final String survivingSealed = "2024-01-01".equals(droppedPartition.get()) ? "2024-01-02" : "2024-01-01";
                Assert.assertEquals(1, ff.countWalks(droppedPartition.get()));
                Assert.assertEquals(0, ff.countWalks(survivingSealed));
                Assert.assertEquals(2, cache.getPartitionCount(token("x")));

                // A lagging snapshot captured before DROP PARTITION entering classify() afterward
                // resolves shifted partition indices via resolveTxnIndex() and still hits the cache
                // for surviving sealed partitions without mutating TableEntry.
                final long syncAfterDrop = cache.getSyncCount(token("x"));
                ff.clearWalks();
                final long laggingSize = cache.getDiskSize(
                        token("x"),
                        laggingPreDropTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(settledSize - droppedPartitionSize.get(), laggingSize);
                Assert.assertEquals(syncAfterDrop, cache.getSyncCount(token("x")));
                Assert.assertEquals(0, ff.countWalks(survivingSealed));
            }
            assertDiskSize("x");
            advanceClock(WINDOW_MICROS);
            assertDiskSize("x");
            assertWalks(ff);
            execute("DROP TABLE x");

            // 2. INSERT new partition mid-measurement.
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            settledSize = settle("x");
            Assert.assertEquals(
                    settledSize,
                    measureWithActionAtSecondStat(ff, () -> exec("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 1, 'v')"))
            );
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(0, ff.countWalks("2024-01-02"));
            final long afterInsertSize = assertDiskSize("x");
            Assert.assertTrue(afterInsertSize > settledSize);
            Assert.assertEquals(4, cache.getPartitionCount(token("x")));
            advanceClock(WINDOW_MICROS);
            assertDiskSize("x");
            assertWalks(ff);
            execute("DROP TABLE x");

            // 3. ADD COLUMN mid-measurement: metadataVersion bump invalidates sealed partitions
            // and lagging pre-DDL calls (entering Lock 2 or classify()) must not roll
            // metadataVersion backward or trigger another sync/invalidation sweep.
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            settledSize = settle("x");
            final AtomicLong syncAfterDdl = new AtomicLong();
            try (
                    Path path = new Path();
                    TxReader laggingPreDdlTx = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                TableUtils.setTxReaderPath(laggingPreDdlTx, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(laggingPreDdlTx, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                ff.clearStats();
                ff.clearWalks();
                ff.onNthLastModified(2, () -> {
                    exec("ALTER TABLE x ADD COLUMN extra DOUBLE");
                    engine.releaseAllWriters();
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine)) {
                        assertDiskSize(engine, ctx, "x");
                    }
                    syncAfterDdl.set(cache.getSyncCount(token("x")));
                    ff.clearWalks();
                });
                Assert.assertEquals(settledSize, measureDiskSize("x"));
                ff.assertFired();
                Assert.assertEquals(syncAfterDdl.get(), cache.getSyncCount(token("x")));
                Assert.assertEquals(1, ff.countWalks("2024-01-01"));
                Assert.assertEquals(1, ff.countWalks("2024-01-02"));

                // Lagging pre-DDL call entering classify() skips statting and Lock 2 cleanly.
                ff.clearStats();
                ff.clearWalks();
                cache.getDiskSize(
                        token("x"),
                        laggingPreDdlTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(0, ff.countStats("2024-01-01"));
                Assert.assertEquals(0, ff.countStats("2024-01-02"));
                Assert.assertEquals(syncAfterDdl.get(), cache.getSyncCount(token("x")));
            }
            advanceClock(WINDOW_MICROS);
            assertDiskSize("x");
            Assert.assertEquals(syncAfterDdl.get(), cache.getSyncCount(token("x")));
            assertWalks(ff);
            Assert.assertEquals(3, cache.getPartitionCount(token("x")));
            execute("DROP TABLE x");

            // 4. TRUNCATE TABLE mid-measurement: all partitions stay evicted without resurrection.
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            settledSize = settle("x");
            final long allPartitionsSize;
            try (Path path = new Path()) {
                allPartitionsSize = Files.getDirSize(tableDir(path, "x").concat("2024-01-01"))
                        + Files.getDirSize(tableDir(path, "x").concat("2024-01-02"))
                        + Files.getDirSize(tableDir(path, "x").concat("2024-01-03"));
            }
            Assert.assertEquals(
                    settledSize - allPartitionsSize,
                    measureWithActionAtSecondStat(ff, () -> exec("TRUNCATE TABLE x"))
            );
            Assert.assertEquals(0, cache.getPartitionCount(token("x")));
            assertDiskSize("x");
            execute("DROP TABLE x");

            // 5. DROP active (last) partition mid-measurement: 2024-01-02 transitions from sealed to
            // active between Lock 1 and Lock 2 and must be walked, never stamped unchangedSince or
            // cached as sealed while active.
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            settle("x");
            try (
                    Path path = new Path();
                    TxReader laggingPreDropTx = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                TableUtils.setTxReaderPath(laggingPreDropTx, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(laggingPreDropTx, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());

                // Keep the TableWriter pooled after DROP PARTITION so 2024-01-02 stays open and
                // pre-extended as the active partition.
                ff.clearStats();
                ff.clearWalks();
                ff.onNthLastModified(2, () -> {
                    exec("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine)) {
                        assertDiskSize(engine, ctx, "x");
                    }
                    ff.clearWalks();
                });
                measureDiskSize("x");
                ff.assertFired();
                Assert.assertEquals(1, ff.countWalks("2024-01-02"));
                Assert.assertEquals(0, ff.countWalks("2024-01-01"));
                Assert.assertEquals(2, cache.getPartitionCount(token("x")));

                // Advance past the racy window with zero fresh queries in between. A second
                // pre-drop caller still sees 2024-01-02 as sealed in its snapshot, yet Lock 2
                // must walk it without publishing its pre-extended active size.
                advanceClock(WINDOW_MICROS);
                ff.clearWalks();
                final long activeExpectedSize = Files.getDirSize(tableDir(path, "x"));
                final long stalledPreDropSize = cache.getDiskSize(
                        token("x"),
                        laggingPreDropTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(activeExpectedSize, stalledPreDropSize);
                Assert.assertEquals(1, ff.countWalks("2024-01-02"));
                Assert.assertEquals(0, ff.countWalks("2024-01-01"));

                // Sealing 2024-01-02 via a newer partition truncates its pre-extended files in
                // place. Two back-to-back post-sealing queries at the same clock must both walk
                // 2024-01-02 and report its exact truncated size (no stale cache hit and no
                // RACY_WINDOW_MILLIS bypass).
                execute("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 1, 'v')");
                engine.releaseAllWriters();
                assertWalks(ff, "2024-01-02");
                assertWalks(ff, "2024-01-02");
                advanceClock(WINDOW_MICROS);
                assertWalks(ff, "2024-01-02");
                assertWalks(ff);
            }
        });
    }

    @Test
    public void testDoesNotCacheFailedWalk() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            measureDiskSize("x");
            advanceClock(WINDOW_MICROS);
            // the walk that would keep the size cannot open the directory
            ff.failWalk(Files.SEPARATOR + "2024-01-02");
            final long reported = measureDiskSize("x");
            Assert.assertTrue(reported < assertDiskSize("x"));
            assertWalks(ff);
        });
    }

    @Test
    public void testDoesNotCacheTableDroppedWhileMeasured() throws Exception {
        final DropOnTxnOpenFilesFacade ff = new DropOnTxnOpenFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("unmeasured", false);
            createDailyTable("w", true);
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();

            // the drop finds no entry to evict, and the query creates the entry after the drop
            ff.arm(token("w").getDirName(), "DROP TABLE w");
            try (
                    RecordCursorFactory factory = select("SELECT diskSize FROM table_storage() WHERE tableName = 'w'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                // the files of a dropped WAL table stay until the purge
                Assert.assertTrue(cursor.getRecord().getLong(0) > 0);
            }
            Assert.assertTrue(ff.hasFired);
            if (ff.error != null) {
                throw new AssertionError(ff.error);
            }
            Assert.assertNull(engine.getTableTokenIfExists("w"));
            Assert.assertEquals(0, cache.getTableCount());
        });
    }

    @Test
    public void testDoesNotUseSizeWalkedBeforeChange() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            engine.releaseAllWriters();
            measureDiskSize("x");
            advanceClock(WINDOW_MICROS);
            // the clock stands still: after the call walks 2024-01-02 to keep its size, the partition changes and
            // another call sees the change before the first call saves the size it walked
            ff.onDirSize(Files.SEPARATOR + "2024-01-02", () -> {
                try (Path path = new Path()) {
                    growFile(tableDir(path, "x").concat("2024-01-02").concat("v.d"), 4096);
                    final File partitionDir = new File(tableDir(path, "x").concat("2024-01-02").toString());
                    Assert.assertTrue(partitionDir.setLastModified(partitionDir.lastModified() + 1_000));
                }
                measureDiskSizeOnThisThread("x");
            });
            measureDiskSize("x");
            ff.assertFired();
            assertWalks(ff, "2024-01-02");
        });
    }

    @Test
    public void testEvictsOnlyTrimmedPartitionOnPreallocationTrim() throws Exception {
        Assume.assumeTrue(isMergeAppend);
        setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, Math.max(256 * 1024L, 4L * Files.PAGE_SIZE));
        final long pageRows = Files.PAGE_SIZE / Long.BYTES;
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Create P0 (untouched sealed partition) and fill P1 to one page.
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 1_000L), x FROM long_sequence(" + pageRows + ")");
            drainWalQueue();
            // Second commit crosses a page boundary and enables geometric preallocation on P1.
            execute("INSERT INTO x VALUES ('2024-01-02T01:00:00.000000Z', 2)");
            drainWalQueue();
            // Two growths leave P1 with slack on every page size: the first preallocation step is one page on 64 KiB
            // pages (Windows), which leaves no slack above the page-rounded size, and the second step doubles it.
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T01:30:00.000000Z', 1_000L), x FROM long_sequence(" + pageRows + ")");
            drainWalQueue();
            // Straddling commit keeps P1 cached and preallocated while P2 becomes the last partition.
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T02:00:00.000000Z', 1_000L), x FROM long_sequence(" + pageRows + ") "
                    + "UNION ALL SELECT '2024-01-03T00:00:00.000000Z'::TIMESTAMP, 3L");
            drainWalQueue();
            settle("x");

            final long p1SizeBeforeRollover = partitionDirSize("2024-01-02");
            // Rollover commit to P2 only evicts and trims P1 without changing P1's _txn metadata.
            execute("INSERT INTO x VALUES ('2024-01-03T01:00:00.000000Z', 4)");
            drainWalQueue();
            Assert.assertTrue(partitionDirSize("2024-01-02") < p1SizeBeforeRollover);
            assertSettled(ff, "2024-01-02");

            // Consecutive backfill commits into sealed P1 re-preallocate it; writer close trims it without a _txn commit.
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T03:00:00.000000Z', 1_000L), x FROM long_sequence(" + pageRows + ")");
            drainWalQueue();
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T04:00:00.000000Z', 1_000L), x FROM long_sequence(" + pageRows + ")");
            drainWalQueue();
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T05:00:00.000000Z', 1_000L), x FROM long_sequence(" + pageRows + ")");
            drainWalQueue();
            settle("x");

            final long p1SizeBeforeClose = partitionDirSize("2024-01-02");
            engine.releaseAllWriters();
            Assert.assertTrue(partitionDirSize("2024-01-02") < p1SizeBeforeClose);
            assertSettled(ff, "2024-01-02");
        });
    }

    @Test
    public void testEvictsRetiredTables() throws Exception {
        configOverrideMangleTableDirNames(false);
        assertMemoryLeak(() -> {
            createSystemTables();
            createDailyTable("unmeasured", false);
            createDailyTable("x", false);
            createDailyTable("w", true);
            engine.releaseAllWriters();
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            measureDiskSize("x");
            measureDiskSize("w");
            Assert.assertEquals(2, cache.getTableCount());

            // a WAL table keeps its directory across a rename
            final TableToken walToken = token("w");
            execute("RENAME TABLE w TO w2");
            Assert.assertEquals(walToken.getDirName(), token("w2").getDirName());
            Assert.assertEquals(PARTITIONS.length, cache.getPartitionCount(token("w2")));

            // a non-WAL table moves to a new directory
            final TableToken oldToken = token("x");
            execute("RENAME TABLE x TO x2");
            Assert.assertNotEquals(oldToken.getDirName(), token("x2").getDirName());
            Assert.assertEquals(1, cache.getTableCount());
            assertDiskSize("x2");
            Assert.assertEquals(2, cache.getTableCount());

            execute("DROP TABLE x2");
            Assert.assertEquals(1, cache.getTableCount());
            execute("DROP TABLE w2");
            Assert.assertEquals(0, cache.getTableCount());

            // a table created again under a directory name the cache measured before
            createDailyTable("x", false);
            engine.releaseAllWriters();
            settle("x");
            execute("DROP TABLE x");
            execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v LONG, s VARCHAR, extra DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00.000000Z', 'a', 1, 'b', 1.5), ('2024-01-03T00:00:00.000000Z', 'a', 1, 'b', 2.5)");
            engine.releaseAllWriters();
            assertDiskSize("x");
            Assert.assertEquals(2, cache.getPartitionCount(token("x")));

            drainWalQueue();
            drainPurgeJob();
            assertQuery("SELECT count() FROM table_storage() WHERE diskSize > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            Assert.assertEquals(2, cache.getTableCount());
        });
    }

    @Test
    public void testFiltersDirRevisionsByPartition() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createPlainDailyTable();
            // Pre-create nested files under 2024-01-02 and 2024-01-04 so growing them later
            // leaves each partition directory's own mtime unchanged and tests dirRevision alone.
            try (Path path = new Path()) {
                growFile(tableDir(path, "x").concat("2024-01-02").concat("sub").concat("0"), 4096);
                growFile(tableDir(path, "x").concat("2024-01-04").concat("sub").concat("0"), 4096);
            }

            // 1. When hasDirRevisions is true but hasPartitionDirRevision rejects every sealed partition,
            // sealedDirNames stays closed and observeDirRevisions is never called.
            final TableToken tableToken = token("x");
            try (
                    Path path = new Path();
                    TxReader txReader = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                final long expected = Files.getDirSize(tableDir(path, "x"));
                TableUtils.setTxReaderPath(txReader, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                final AtomicInteger observeCalls = new AtomicInteger();
                final TableDiskSizeCache noneMatching = newDirRevisionsCache(
                        engine,
                        partitionIndex -> false,
                        (dirNames, dirRevisions) -> {
                            observeCalls.incrementAndGet();
                            return true;
                        }
                );
                final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                Assert.assertEquals(
                        expected,
                        noneMatching.getDiskSize(
                                tableToken,
                                txReader,
                                ColumnType.TIMESTAMP,
                                PartitionBy.DAY,
                                path,
                                scratch,
                                SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                        )
                );
                Assert.assertEquals(0, observeCalls.get());
                Assert.assertEquals(memBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));
            }

            // 2. Filter to two non-adjacent sealed partitions (indices 1 and 3: 2024-01-02 and 2024-01-04).
            final ObjList<String> observedDirs = new ObjList<>();
            final AtomicBoolean isReportingRevisions = new AtomicBoolean(false);
            final AtomicLong rev2 = new AtomicLong();
            final AtomicLong rev4 = new AtomicLong();
            try (
                    CairoEngine customEngine = newDirRevisionsEngine(
                            ff,
                            partitionIndex -> partitionIndex == 1 || partitionIndex == 3,
                            (dirNames, dirRevisions) -> {
                                observedDirs.clear();
                                for (int i = 0, n = dirNames.size(); i < n; i++) {
                                    observedDirs.add(dirNames.getQuick(i).toString());
                                }
                                if (!isReportingRevisions.get()) {
                                    return false;
                                }
                                dirRevisions.clear();
                                dirRevisions.ensureCapacity(dirNames.size());
                                for (int i = 0, n = dirNames.size(); i < n; i++) {
                                    final long rev = Utf8s.equalsAscii("2024-01-02", dirNames.getQuick(i))
                                            ? rev2.get()
                                            : rev4.get();
                                    dirRevisions.add(rev);
                                }
                                return true;
                            }
                    );
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(customEngine)
            ) {
                // First settle with observeDirRevisions returning false.
                assertDiskSize(customEngine, ctx, "x");
                Assert.assertEquals(2, observedDirs.size());
                Assert.assertTrue(observedDirs.contains("2024-01-02"));
                Assert.assertTrue(observedDirs.contains("2024-01-04"));
                advanceClock(WINDOW_MICROS);
                assertDiskSize(customEngine, ctx, "x");
                ff.clearWalks();
                final long settledSize = assertDiskSize(customEngine, ctx, "x");
                assertSealedWalks(ff);

                // Enable revisions (still 0): stays cached with zero walks.
                isReportingRevisions.set(true);
                ff.clearWalks();
                Assert.assertEquals(settledSize, assertDiskSize(customEngine, ctx, "x"));
                assertSealedWalks(ff);

                // Grow nested file under 2024-01-02 without changing its dirMtime: before bumping
                // rev2 the cached size stays valid; after bumping rev2 only 2024-01-02 is walked.
                final long mtimeBefore;
                final long mtimeAfter;
                try (Path path = new Path()) {
                    mtimeBefore = Files.getLastModified(tableDir(path, "x").concat("2024-01-02").$());
                    awaitFileTimeTick();
                    growFile(tableDir(path, "x").concat("2024-01-02").concat("sub").concat("0"), 4096);
                    mtimeAfter = Files.getLastModified(tableDir(path, "x").concat("2024-01-02").$());
                }
                Assert.assertEquals(mtimeBefore, mtimeAfter);
                ff.clearWalks();
                Assert.assertEquals(settledSize, measureDiskSize(customEngine, ctx, "x"));
                assertSealedWalks(ff);

                rev2.incrementAndGet();
                ff.clearWalks();
                final long afterRev2Size = assertDiskSize(customEngine, ctx, "x");
                Assert.assertEquals(settledSize + 4096, afterRev2Size);
                assertSealedWalks(ff, "2024-01-02");
                advanceClock(WINDOW_MICROS);
                assertDiskSize(customEngine, ctx, "x");
                ff.clearWalks();
                Assert.assertEquals(afterRev2Size, assertDiskSize(customEngine, ctx, "x"));
                assertSealedWalks(ff);

                // Grow nested file under 2024-01-04 and bump only rev4 -> only 2024-01-04 is walked.
                try (Path path = new Path()) {
                    awaitFileTimeTick();
                    growFile(tableDir(path, "x").concat("2024-01-04").concat("sub").concat("0"), 4096);
                }
                rev4.incrementAndGet();
                ff.clearWalks();
                final long afterRev4Size = assertDiskSize(customEngine, ctx, "x");
                Assert.assertEquals(afterRev2Size + 4096, afterRev4Size);
                assertSealedWalks(ff, "2024-01-04");
            }

            // 3. Uncacheable sealed partition (isPartitionCacheable == false) routes directly to
            // a fresh walk without statting or invoking observeDirRevisions, while siblings stay cached.
            observedDirs.clear();
            final CairoConfiguration uncacheableConfig = new DefaultTestCairoConfiguration(root) {
                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }

                @Override
                public MillisecondClock getMillisecondClock() {
                    return () -> defaultMicrosecondClock.getTicks() / 1000L;
                }
            };
            try (
                    CairoEngine uncacheableEngine = new CairoEngine(uncacheableConfig) {
                        @Override
                        protected @NotNull TableDiskSizeCache createTableDiskSizeCache() {
                            return new TableDiskSizeCache(this) {
                                @Override
                                protected boolean hasDirRevisions(@NotNull TableToken token, @NotNull TxReader txReader) {
                                    return true;
                                }

                                @Override
                                protected boolean isPartitionCacheable(@NotNull TxReader txReader, int partitionIndex) {
                                    return partitionIndex != 1;
                                }

                                @Override
                                protected boolean observeDirRevisions(
                                        @NotNull TableToken token,
                                        @NotNull TxReader txReader,
                                        @NotNull DirectUtf8StringList dirNames,
                                        @NotNull DirectLongList dirRevisions
                                ) {
                                    observedDirs.clear();
                                    for (int i = 0, n = dirNames.size(); i < n; i++) {
                                        observedDirs.add(dirNames.getQuick(i).toString());
                                    }
                                    return false;
                                }
                            };
                        }
                    };
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(uncacheableEngine)
            ) {
                assertDiskSize(uncacheableEngine, ctx, "x");
                advanceClock(WINDOW_MICROS);
                assertDiskSize(uncacheableEngine, ctx, "x");
                ff.clearStats();
                ff.clearWalks();
                assertDiskSize(uncacheableEngine, ctx, "x");
                Assert.assertEquals(0, ff.countStats("2024-01-02"));
                Assert.assertEquals(3, ff.statCount());
                Assert.assertEquals(3, observedDirs.size());
                Assert.assertFalse(observedDirs.contains("2024-01-02"));
                assertSealedWalks(ff, "2024-01-02");
            }
        });
    }

    @Test
    public void testKeepsSizeOncePartitionLooksUnchangedForWindow() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            engine.releaseAllWriters();
            assertWalks(ff, PARTITIONS);
            assertWalks(ff, PARTITIONS);
            advanceClock(WINDOW_MICROS - 1000);
            assertWalks(ff, PARTITIONS);
            advanceClock(1000);
            assertWalks(ff, PARTITIONS);
            assertWalks(ff);

            // rows appended in place to a sealed partition
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T22:00:00.000000Z', 1_000_000L), 'z', x, 'abc' FROM long_sequence(100)");
            engine.releaseAllWriters();
            Assert.assertEquals(-1, (long) readTxn("x", txReader -> txReader.getPartitionNameTxn(1)));
            assertWalks(ff, "2024-01-02");
            advanceClock(WINDOW_MICROS - 1000);
            assertWalks(ff, "2024-01-02");
            advanceClock(1000);
            assertWalks(ff, "2024-01-02");
            assertWalks(ff);

            execute("CREATE TABLE np (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("INSERT INTO np SELECT timestamp_sequence('2024-01-01', 1_000_000L), x FROM long_sequence(1_000)");
            engine.releaseAllWriters();
            settle("np");
            ff.clearWalks();
            assertDiskSize("np");
            // the only partition is the last one
            Assert.assertEquals(1, ff.countWalks("default"));
        });
    }

    @Test
    public void testLaggingSnapshotDoesNotResetSettledPartition() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();

            // 1. In-place append on a non-WAL table advances txn and rowCount while keeping
            // partitionNameTxn unchanged: a lagging snapshot must walk the mutated partition
            // without overwriting or forgetting the newer settled cache state.
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            settle("x");
            try (
                    Path path = new Path();
                    TxReader laggingTx = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                TableUtils.setTxReaderPath(laggingTx, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(laggingTx, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                final long oldTxn = laggingTx.getTxn();
                final long oldRowCount = laggingTx.getPartitionSize(1);
                Assert.assertEquals(-1L, laggingTx.getPartitionNameTxn(1));

                execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T22:00:00.000000Z', 1_000_000L), x, 'abc' FROM long_sequence(50)");
                engine.releaseAllWriters();
                Assert.assertEquals(-1L, (long) readTxn("x", txReader -> txReader.getPartitionNameTxn(1)));
                Assert.assertTrue(readTxn("x", TxReader::getTxn) > oldTxn);
                Assert.assertTrue(readTxn("x", txReader -> txReader.getPartitionSize(1)) > oldRowCount);

                final long settledSize = settle("x");
                ff.clearWalks();
                final long laggingSize = cache.getDiskSize(
                        token("x"),
                        laggingTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(settledSize, laggingSize);
                Assert.assertEquals(1, ff.countWalks("2024-01-02"));
                Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            }
            assertWalks(ff);
            execute("DROP TABLE x");

            // 2. WAL UPDATE advances txn and partition versionWord while keeping partitionNameTxn
            // unchanged: a lagging snapshot must walk the updated partition without resetting it.
            createThreeDayTable(true, false);
            engine.releaseAllWriters();
            settle("x");
            try (
                    Path path = new Path();
                    TxReader laggingTx = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                TableUtils.setTxReaderPath(laggingTx, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(laggingTx, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                final long oldTxn = laggingTx.getTxn();
                final long oldNameTxn = laggingTx.getPartitionNameTxn(1);
                final long oldVersionWord = laggingTx.getPartitionVersionWord(1);

                execute("UPDATE x SET v = v + 1 WHERE ts IN '2024-01-02'");
                drainWalQueue();
                engine.releaseAllWriters();
                Assert.assertEquals(oldNameTxn, (long) readTxn("x", txReader -> txReader.getPartitionNameTxn(1)));
                Assert.assertTrue(readTxn("x", TxReader::getTxn) > oldTxn);
                Assert.assertNotEquals(oldVersionWord, (long) readTxn("x", txReader -> txReader.getPartitionVersionWord(1)));

                final long settledSize = settle("x");
                ff.clearWalks();
                final long laggingSize = cache.getDiskSize(
                        token("x"),
                        laggingTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(settledSize, laggingSize);
                Assert.assertEquals(1, ff.countWalks("2024-01-02"));
                Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            }
            assertWalks(ff);
        });
    }

    @Test
    public void testLaggingSnapshotIgnoresRewrittenPartitionNameTxn() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            settle("x");

            try (
                    Path path = new Path();
                    TxReader laggingTx = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                TableUtils.setTxReaderPath(laggingTx, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(laggingTx, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                Assert.assertEquals(-1L, laggingTx.getPartitionNameTxn(1));
                Assert.assertEquals(-1L, laggingTx.getPartitionNameTxn(2));

                // 1. Same-index rewrite (O(1) hint path in resolveTxnIndex): CONVERT PARTITION
                // keeps 2024-01-02 at index 1 with a new partitionNameTxn. The lagging snapshot
                // must reject the hint mismatch and walk the rewritten dir without statting it.
                execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
                engine.releaseAllWriters();
                final long day2NameTxn = readTxn("x", txReader -> {
                    Assert.assertEquals(3, txReader.getPartitionCount());
                    return txReader.getPartitionNameTxn(1);
                });
                Assert.assertNotEquals(-1L, day2NameTxn);
                final String rewrittenDay2Dir = "2024-01-02." + day2NameTxn;

                final long settledAfterConvert = settle("x");
                ff.clearStats();
                ff.clearWalks();
                final long laggingSize = cache.getDiskSize(
                        token("x"),
                        laggingTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(settledAfterConvert, laggingSize);
                Assert.assertEquals(0, ff.countStats(rewrittenDay2Dir));
                Assert.assertEquals(1, ff.countWalks(rewrittenDay2Dir));
                Assert.assertEquals(0, ff.countWalks("2024-01-01"));
                assertWalks(ff);

                // 2. Shifted-index rewrite (binary-search fallback in resolveTxnIndex): dropping
                // 2024-01-01 shifts 2024-01-02 and 2024-01-03 to indexes 0 and 1, while 2024-01-03
                // was lastTxnIndex (2) in laggingTx. The fallback must reject both nameTxn
                // mismatches, skip stats, and never forget the settled rewritten partitions.
                execute("ALTER TABLE x DROP PARTITION LIST '2024-01-01'");
                execute("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 1, 'v')");
                execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-03'");
                engine.releaseAllWriters();
                final long day3NameTxn = readTxn("x", txReader -> {
                    Assert.assertEquals(3, txReader.getPartitionCount());
                    Assert.assertEquals(day2NameTxn, txReader.getPartitionNameTxn(0));
                    return txReader.getPartitionNameTxn(1);
                });
                Assert.assertNotEquals(-1L, day3NameTxn);
                final String rewrittenDay3Dir = "2024-01-03." + day3NameTxn;

                final long settledAfterShift = settle("x");
                ff.clearStats();
                ff.clearWalks();
                final long shiftedLaggingSize = cache.getDiskSize(
                        token("x"),
                        laggingTx,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );
                Assert.assertEquals(settledAfterShift, shiftedLaggingSize);
                Assert.assertEquals(0, ff.countStats(rewrittenDay2Dir));
                Assert.assertEquals(0, ff.countStats(rewrittenDay3Dir));
                Assert.assertEquals(1, ff.countWalks(rewrittenDay2Dir));
                Assert.assertEquals(1, ff.countWalks(rewrittenDay3Dir));
                assertWalks(ff);
            }
        });
    }

    @Test
    public void testReadOnlyInstanceForgetsDroppedAndRecreatedTables() throws Exception {
        assertMemoryLeak(() -> {
            final long modifiedTime = System.currentTimeMillis() - 60_000;
            createDailyTable("x", false);
            createDailyTable("w", true);
            engine.releaseAllWriters();
            for (String partition : PARTITIONS) {
                setPartitionModifiedTime("x", partition, modifiedTime);
            }
            final CairoConfiguration roConfiguration = new DefaultTestCairoConfiguration(root) {
                @Override
                public boolean getAllowTableRegistrySharedWrite() {
                    return false;
                }

                @Override
                public MillisecondClock getMillisecondClock() {
                    return () -> defaultMicrosecondClock.getTicks() / 1000L;
                }

                @Override
                public boolean isReadOnlyInstance() {
                    return true;
                }
            };
            try (
                    CairoEngine roEngine = new CairoEngine(roConfiguration);
                    SqlExecutionContext roContext = TestUtils.createSqlExecutionCtx(roEngine)
            ) {
                roEngine.reloadTableNames();
                assertDiskSize(roEngine, roContext, "x");
                assertDiskSize(roEngine, roContext, "w");
                advanceClock(WINDOW_MICROS);
                assertDiskSize(roEngine, roContext, "x");
                assertDiskSize(roEngine, roContext, "w");
                final TableDiskSizeCache roCache = roEngine.getTableDiskSizeCache();
                Assert.assertEquals(2, roCache.getTableCount());
                // Steady-state RO queries must skip O(P) partition re-sync when _txn is unchanged.
                Assert.assertEquals(1, roCache.getSyncCount(roEngine.verifyTableName("x")));
                Assert.assertEquals(1, roCache.getSyncCount(roEngine.verifyTableName("w")));

                // a read-only instance learns about a drop when it reloads the table registry
                execute("DROP TABLE w");
                Assert.assertEquals(2, roCache.getTableCount());
                roEngine.reloadTableNames();
                Assert.assertEquals(1, roCache.getTableCount());

                // Both instances share the process-wide file descriptor cache, which a separate process would not.
                roEngine.releaseInactive();
                final String dirName = token("x").getDirName();
                execute("DROP TABLE x");
                execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), (x % 3)::SYMBOL, x, rpad(x::VARCHAR, 2_000, 'z') FROM long_sequence(50)");
                engine.releaseAllWriters();
                for (String partition : PARTITIONS) {
                    setPartitionModifiedTime("x", partition, modifiedTime);
                }
                // the new table has the directory name and the partition signs of the old one
                Assert.assertEquals(dirName, token("x").getDirName());

                roEngine.reloadTableNames();
                Assert.assertEquals(1, roCache.getTableCount());
                assertDiskSize(roEngine, roContext, "x");

                // Same-(txn, columnVersion) primary rewind (shrink 5->4 and grow 3->5) must not
                // throw ArrayIndexOutOfBoundsException or misclassify the active partition on RO.
                execute("CREATE TABLE rw (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO rw SELECT timestamp_sequence('2024-01-01', 86_400_000_000L), x FROM long_sequence(5)");
                engine.releaseAllWriters();
                final String rwDir;
                try (Path path = new Path()) {
                    rwDir = tableDir(path, "rw").toString() + Files.SEPARATOR;
                }
                final byte[] txnAt5 = java.nio.file.Files.readAllBytes(Paths.get(rwDir + TableUtils.TXN_FILE_NAME));
                execute("INSERT INTO rw VALUES ('2024-01-05T01:00:00.000000Z', 6)");
                engine.releaseAllWriters();
                final long cachedTxn = readTxn("rw", TxReader::getTxn);
                final long cachedColVer = readTxn("rw", TxReader::getColumnVersion);
                roEngine.reloadTableNames();
                assertDiskSize(roEngine, roContext, "rw");
                Assert.assertEquals(5, roCache.getPartitionCount(roEngine.verifyTableName("rw")));

                // Rewind _txn to before the last commit and drop 1 partition, landing on the exact
                // same (txn, columnVersion) with 4 partitions (attachedPartitions backing length 16;
                // stale txnIndex 4 would access index 17/19 out of bounds).
                engine.releaseAllReaders();
                writeFile(rwDir + TableUtils.TXN_FILE_NAME, txnAt5);
                execute("ALTER TABLE rw DROP PARTITION LIST '2024-01-01'");
                engine.releaseAllWriters();
                Assert.assertEquals(cachedTxn, (long) readTxn("rw", TxReader::getTxn));
                Assert.assertEquals(cachedColVer, (long) readTxn("rw", TxReader::getColumnVersion));
                Assert.assertEquals(4, (int) readTxn("rw", TxReader::getPartitionCount));
                assertDiskSize(roEngine, roContext, "rw");
                Assert.assertEquals(4, roCache.getPartitionCount(roEngine.verifyTableName("rw")));

                // Same-(txn, columnVersion) rewind that grows partition count (3->5): newest partition
                // must remain uncached (active) rather than freezing on in-place file growth.
                execute("CREATE TABLE rw_grow (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO rw_grow SELECT timestamp_sequence('2024-01-01', 86_400_000_000L), x FROM long_sequence(3)");
                engine.releaseAllWriters();
                final String growDir;
                try (Path path = new Path()) {
                    growDir = tableDir(path, "rw_grow").toString() + Files.SEPARATOR;
                }
                final byte[] txnAt3 = java.nio.file.Files.readAllBytes(Paths.get(growDir + TableUtils.TXN_FILE_NAME));
                execute("INSERT INTO rw_grow VALUES ('2024-01-03T01:00:00.000000Z', 4)");
                engine.releaseAllWriters();
                roEngine.reloadTableNames();
                assertDiskSize(roEngine, roContext, "rw_grow");
                engine.releaseAllReaders();
                writeFile(growDir + TableUtils.TXN_FILE_NAME, txnAt3);
                execute("INSERT INTO rw_grow VALUES ('2024-01-04T00:00:00.000000Z', 4), ('2024-01-05T00:00:00.000000Z', 5)");
                engine.releaseAllWriters();
                final byte[] txnAt5Grow = java.nio.file.Files.readAllBytes(Paths.get(growDir + TableUtils.TXN_FILE_NAME));
                assertDiskSize(roEngine, roContext, "rw_grow");
                advanceClock(WINDOW_MICROS);
                final long beforeGrow = assertDiskSize(roEngine, roContext, "rw_grow");
                try (Path path = new Path()) {
                    growFile(tableDir(path, "rw_grow").concat("2024-01-05").concat("v.d"), 4096);
                }
                Assert.assertEquals(beforeGrow + 4096, assertDiskSize(roEngine, roContext, "rw_grow"));

                // Rewind _txn to a lower txn with fewer partitions (5->3): resolveTxnIndex() must
                // avoid OOB, treat 2024-01-03 as active, and forget its prior sealed size so a later
                // return to the 5-partition layout does not serve stale pre-rewind bytes.
                writeFile(growDir + TableUtils.TXN_FILE_NAME, txnAt3);
                final long beforeRewindGrow = assertDiskSize(roEngine, roContext, "rw_grow");
                try (Path path = new Path()) {
                    growFile(tableDir(path, "rw_grow").concat("2024-01-03").concat("v.d"), 4096);
                }
                Assert.assertEquals(beforeRewindGrow + 4096, assertDiskSize(roEngine, roContext, "rw_grow"));
                roEngine.releaseInactive();
                writeFile(growDir + TableUtils.TXN_FILE_NAME, txnAt5Grow);
                Assert.assertEquals(beforeGrow + 8192, assertDiskSize(roEngine, roContext, "rw_grow"));
            }
        });
    }

    @Test
    public void testRemeasuresPartitionWhoseSignChanges() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createPlainDailyTable();
            settle("x");
            assertSettled(ff);

            updateTxn(writer -> Assert.assertTrue(writer.setPartitionSeqTxn(2, 13)));
            assertSettled(ff, "2024-01-03");

            try (Path path = new Path()) {
                final File partitionDir = new File(tableDir(path, "x").concat("2024-01-04").toString());
                Assert.assertTrue(partitionDir.setLastModified(partitionDir.lastModified() + 1_000));
            }
            assertSettled(ff, "2024-01-04");

            // 2024-01-04 is the newest partition between two calls, and its files change in place meanwhile
            execute("ALTER TABLE x DROP PARTITION LIST '2024-01-05'");
            execute("INSERT INTO x VALUES ('2024-01-06T01:00:00.000000Z', 1, 'v')");
            engine.releaseAllWriters();
            try (Path path = new Path()) {
                growFile(tableDir(path, "x").concat("2024-01-04").concat("v.d"), 4096);
            }
            assertSettled(ff, "2024-01-04");

            execute("ALTER TABLE x ADD COLUMN extra DOUBLE");
            engine.releaseAllWriters();
            assertSettled(ff, "2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04");


            // the same version, now as a geometry pointer
            updateTxn(writer -> {
                writer.setPartitionGeometryRef(writer.getPartitionTimestampByIndex(2), TxReader.packGeometryRef(0, 13 * Long.BYTES));
                Assert.assertEquals(13, writer.getPartitionVersion(2));
            });
            assertSettled(ff, "2024-01-03");

            ff.hasNoModificationTimes = true;
            for (int i = 0; i < 3; i++) {
                assertWalks(ff, PARTITIONS);
                advanceClock(WINDOW_MICROS);
            }
        });
    }

    @Test
    public void testReportsExactSizeAroundEveryFileStepOfEveryOperation() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            final ObjList<Scenario> scenarios = scenarios(ff);
            for (int i = 0, n = scenarios.size(); i < n; i++) {
                final Scenario scenario = scenarios.getQuick(i);
                // merge-append changes only what the writer of a WAL table does
                if (isMergeAppend && !scenario.isWal) {
                    continue;
                }
                for (CacheState cacheState : CacheState.values()) {
                    final int[] stepCounts = run(ff, scenario, cacheState, 0, 0);
                    for (int step = 1; step <= stepCounts[0]; step++) {
                        run(ff, scenario, cacheState, step, 0);
                    }
                    for (int step = 1; step <= stepCounts[1]; step++) {
                        run(ff, scenario, cacheState, 0, step);
                    }
                }
            }
        });
    }

    @Test
    public void testRepublishedLostTxnRebuildsCachedPartitionIndex() throws Exception {
        for (boolean isRelease : new boolean[]{true, false}) {
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
                setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 600_000);
                // Closing a column file truncates it to whole OS pages (64 KiB on Windows), so the triggers below
                // change the directory size only when the append page spans several OS pages.
                final long appendPageSize = 4 * Files.PAGE_SIZE;
                setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, appendPageSize);
                final long day = 86_400_000_000L;
                final long t0 = 1_704_067_200_000_000L;

                execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v LONG, c INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO x SELECT timestamp_sequence(" + t0 + ", " + day + ") ts, ('s' || (x % 3))::SYMBOL sym, x v, x::INT c FROM long_sequence(5)");
                execute("UPDATE x SET v = v + 1");
                execute("UPDATE x SET c = c + 1");

                final String dir;
                try (Path path = new Path()) {
                    dir = tableDir(path, "x").toString() + Files.SEPARATOR;
                }
                final byte[] cvBefore = java.nio.file.Files.readAllBytes(Paths.get(dir + TableUtils.COLUMN_VERSION_FILE_NAME));
                // Keep a reader open so DROP PARTITION defers removing 2024-01-01 to the async purge job,
                // matching a crash that loses the queued purge task and leaves the directory on disk.
                try (TableReader ignore = engine.getReader("x")) {
                    execute("ALTER TABLE x DROP PARTITION LIST '2024-01-01'");
                }
                engine.clear();

                final byte[] cvAfter = java.nio.file.Files.readAllBytes(Paths.get(dir + TableUtils.COLUMN_VERSION_FILE_NAME));
                Assert.assertFalse("DROP PARTITION must update _cv", Arrays.equals(cvBefore, cvAfter));
                Assert.assertTrue(new File(dir + "2024-01-01").exists());
                // Simulate a NOSYNC crash where _txn reached disk after DROP PARTITION while _cv stayed behind.
                writeFile(dir + TableUtils.COLUMN_VERSION_FILE_NAME, cvBefore);

                final CairoConfiguration roConfiguration = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public boolean getAllowTableRegistrySharedWrite() {
                        return false;
                    }

                    @Override
                    public MillisecondClock getMillisecondClock() {
                        return () -> defaultMicrosecondClock.getTicks() / 1000L;
                    }

                    @Override
                    public boolean isReadOnlyInstance() {
                        return true;
                    }
                };
                try (
                        CairoEngine restarted = new CairoEngine(configuration);
                        SqlExecutionContext restartedCtx = TestUtils.createSqlExecutionCtx(restarted);
                        CairoEngine roEngine = new CairoEngine(roConfiguration);
                        SqlExecutionContext roCtx = TestUtils.createSqlExecutionCtx(roEngine)
                ) {
                    roEngine.reloadTableNames();
                    final TableToken restartedToken = restarted.verifyTableName("x");
                    final TableToken roToken = roEngine.verifyTableName("x");
                    final TableDiskSizeCache restartedCache = restarted.getTableDiskSizeCache();
                    final TableDiskSizeCache roCache = roEngine.getTableDiskSizeCache();

                    // Prime both primary and read-only caches before writer open, while _txn holds the lost
                    // 4-partition record.
                    final long lostTxn = readTxn("x", TxReader::getTxn);
                    final long lostColVersion = readTxn("x", TxReader::getColumnVersion);
                    assertDiskSize(restarted, restartedCtx, "x");
                    assertDiskSize(roEngine, roCtx, "x");
                    Assert.assertEquals(4, restartedCache.getPartitionCount(restartedToken));
                    Assert.assertEquals(4, roCache.getPartitionCount(roToken));

                    TableWriter writer = restarted.getWriter(restartedToken, "test");
                    try {
                        // Writer open rolled back to the previous 5-partition record and republished it
                        // under the same txn number with the previous column version.
                        Assert.assertEquals(lostTxn, (long) readTxn("x", TxReader::getTxn));
                        Assert.assertNotEquals(lostColVersion, (long) readTxn("x", TxReader::getColumnVersion));
                        Assert.assertEquals(5, (int) readTxn("x", TxReader::getPartitionCount));

                        // Primary was evicted on writer open; read-only still holds the lost 4-partition entry
                        // until its next measurement detects the columnVersion change even though txn is unchanged.
                        Assert.assertEquals(0, restartedCache.getTableCount());
                        Assert.assertEquals(0, restartedCache.getSyncCount(restartedToken));
                        Assert.assertEquals(4, roCache.getPartitionCount(roToken));
                        Assert.assertEquals(1, roCache.getSyncCount(roToken));

                        assertDiskSize(restarted, restartedCtx, "x");
                        assertDiskSize(roEngine, roCtx, "x");
                        Assert.assertEquals(5, restartedCache.getPartitionCount(restartedToken));
                        Assert.assertEquals(1, restartedCache.getSyncCount(restartedToken));
                        Assert.assertEquals(5, roCache.getPartitionCount(roToken));
                        Assert.assertEquals(2, roCache.getSyncCount(roToken));

                        // Settle both caches past the racy window so a misclassified last partition would
                        // freeze its size.
                        advanceClock(WINDOW_MICROS);
                        assertDiskSize(restarted, restartedCtx, "x");
                        assertDiskSize(roEngine, roCtx, "x");
                        advanceClock(WINDOW_MICROS);
                        final long sizeBeforeTrigger = assertDiskSize(restarted, restartedCtx, "x");
                        Assert.assertEquals(sizeBeforeTrigger, assertDiskSize(roEngine, roCtx, "x"));

                        if (isRelease) {
                            // Releasing the idle writer truncates the pre-extended column files of 2024-01-05.
                            writer.close();
                            writer = null;
                            restarted.releaseAllWriters();
                        } else {
                            // Uncommitted appends grow column files of 2024-01-05 in place without bumping _txn:
                            // with the row already there, the 8-byte columns overflow their pre-extended append page.
                            for (int i = 0, n = (int) (appendPageSize / Long.BYTES); i < n; i++) {
                                final TableWriter.Row row = writer.newRow(t0 + 4 * day + 1 + i);
                                row.putSym(1, "s1");
                                row.putLong(2, i);
                                row.putInt(3, i);
                                row.append();
                            }
                        }

                        final long sizeAfterTrigger = assertDiskSize(restarted, restartedCtx, "x");
                        Assert.assertNotEquals("trigger must change table directory size", sizeBeforeTrigger, sizeAfterTrigger);
                        Assert.assertEquals(sizeAfterTrigger, assertDiskSize(roEngine, roCtx, "x"));
                    } finally {
                        if (writer != null) {
                            writer.close();
                        }
                    }
                    restarted.clear();
                }

                // Clean up before the next loop iteration.
                execute("DROP TABLE x");
            });
        }
    }

    @Test
    public void testSkipsPartitionResyncWhenTxnUnchanged() throws Exception {
        assertMemoryLeak(() -> {
            createThreeDayTable(false, false);
            engine.releaseAllWriters();
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            final TableToken tt = token("x");

            Assert.assertEquals(0, cache.getSyncCount(tt));
            assertDiskSize("x");
            Assert.assertEquals(1, cache.getSyncCount(tt));

            // Repeated measurements without a commit must skip re-indexing _txn.
            assertDiskSize("x");
            Assert.assertEquals(1, cache.getSyncCount(tt));
            advanceClock(WINDOW_MICROS);
            assertDiskSize("x");
            assertDiskSize("x");
            Assert.assertEquals(1, cache.getSyncCount(tt));

            // In-order append to the existing active partition keeps the partition layout unchanged
            // and must not re-index all partitions.
            execute("INSERT INTO x VALUES ('2024-01-03T23:00:00.000000Z', 42, 'new')");
            engine.releaseAllWriters();
            assertDiskSize("x");
            Assert.assertEquals(1, cache.getSyncCount(tt));

            // Adding a new partition changes the layout and triggers exactly one re-sync.
            execute("INSERT INTO x VALUES ('2024-01-04T12:00:00.000000Z', 43, 'next')");
            engine.releaseAllWriters();
            assertDiskSize("x");
            Assert.assertEquals(2, cache.getSyncCount(tt));
            assertDiskSize("x");
            Assert.assertEquals(2, cache.getSyncCount(tt));

            cache.evict(tt);
            Assert.assertEquals(0, cache.getSyncCount(tt));
            assertDiskSize("x");
            Assert.assertEquals(1, cache.getSyncCount(tt));
        });
    }

    @Test
    public void testSkipsSealedDirNamesAllocationWithoutDirRevisions() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            engine.releaseAllWriters();
            final TableToken tableToken = token("x");
            final long expectedSize;
            try (
                    Path path = new Path();
                    TxReader txReader = new TxReader(configuration.getFilesFacade());
                    TableDiskSizeCache.DiskSizeScratch scratch = new TableDiskSizeCache.DiskSizeScratch()
            ) {
                expectedSize = Files.getDirSize(tableDir(path, "x"));
                TableUtils.setTxReaderPath(txReader, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
                TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                final ToLongFunction<TableDiskSizeCache> measure = cache -> cache.getDiskSize(
                        tableToken,
                        txReader,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        path,
                        scratch,
                        SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                );

                final long memBeforeGetDiskSize = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                Assert.assertEquals(expectedSize, measure.applyAsLong(engine.getTableDiskSizeCache()));
                // Default TableDiskSizeCache has no dir revisions, so sealedDirNames stays closed
                // and adds zero NATIVE_DIRECT_UTF8_SINK memory beyond dirNames.
                Assert.assertEquals(memBeforeGetDiskSize, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));

                // A subclass whose hasDirRevisions returns false skips both sealedDirNames and observeDirRevisions.
                final AtomicInteger skippedObserveCalls = new AtomicInteger();
                final TableDiskSizeCache disabledCache = new TableDiskSizeCache(engine) {
                    @Override
                    protected boolean observeDirRevisions(
                            @NotNull TableToken token,
                            @NotNull TxReader reader,
                            @NotNull DirectUtf8StringList dirNames,
                            @NotNull DirectLongList dirRevisions
                    ) {
                        skippedObserveCalls.incrementAndGet();
                        return true;
                    }
                };
                Assert.assertEquals(expectedSize, measure.applyAsLong(disabledCache));
                Assert.assertEquals(0, skippedObserveCalls.get());
                Assert.assertEquals(memBeforeGetDiskSize, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));

                // A subclass returning true from hasDirRevisions allocates sealedDirNames once,
                // invokes observeDirRevisions with only sealed partitions, and reuses the buffer on later calls.
                final ObjList<String> observedDirs = new ObjList<>();
                final TableDiskSizeCache enabledCache = newDirRevisionsCache(engine, (dirNames, dirRevisions) -> {
                    observedDirs.clear();
                    for (int i = 0, n = dirNames.size(); i < n; i++) {
                        observedDirs.add(dirNames.getQuick(i).toString());
                    }
                    return false;
                });
                Assert.assertEquals(expectedSize, measure.applyAsLong(enabledCache));
                final long memAfterEnabled = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                Assert.assertTrue(memAfterEnabled > memBeforeGetDiskSize);
                Assert.assertEquals(4, observedDirs.size());
                for (int i = 0, n = observedDirs.size(); i < n; i++) {
                    Assert.assertFalse(observedDirs.getQuick(i).startsWith("2024-01-05"));
                }

                // Second call reuses the already-open sealedDirNames buffer via clear() with no extra allocation.
                Assert.assertEquals(expectedSize, measure.applyAsLong(enabledCache));
                Assert.assertEquals(memAfterEnabled, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));
                Assert.assertEquals(4, observedDirs.size());
            }
        });
    }

    @Test
    public void testSkipsStatAndRevisionsForNonSealedDirectories() throws Exception {
        final CacheFilesFacade ff = new CacheFilesFacade();
        final ObjList<String> observedRevisionDirs = new ObjList<>();
        assertMemoryLeak(ff, () -> {
            createDailyTable("w", true);
            execute("CREATE TABLE np (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("INSERT INTO np SELECT timestamp_sequence('2024-01-01', 1_000_000L), x FROM long_sequence(10)");
            engine.releaseAllWriters();

            try (
                    CairoEngine customEngine = newDirRevisionsEngine(ff, (dirNames, dirRevisions) -> {
                        for (int i = 0, n = dirNames.size(); i < n; i++) {
                            observedRevisionDirs.add(dirNames.getQuick(i).toString());
                        }
                        return false;
                    });
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(customEngine)
            ) {
                ff.clearStats();
                observedRevisionDirs.clear();
                assertDiskSize(customEngine, ctx, "w");
                Assert.assertEquals(4, ff.statCount());
                Assert.assertEquals(0, ff.countStats(WalUtils.SEQ_DIR));
                Assert.assertEquals(0, ff.countStats(WalUtils.WAL_NAME_BASE));
                Assert.assertEquals(0, ff.countStats("2024-01-05"));
                Assert.assertEquals(4, observedRevisionDirs.size());
                for (int i = 0, n = observedRevisionDirs.size(); i < n; i++) {
                    final String dir = observedRevisionDirs.getQuick(i);
                    Assert.assertFalse("newest partition must not be passed to observeDirRevisions", dir.startsWith("2024-01-05"));
                    Assert.assertFalse("seq must not be passed to observeDirRevisions", dir.equals(WalUtils.SEQ_DIR));
                    Assert.assertFalse("wal dir must not be passed to observeDirRevisions", dir.startsWith(WalUtils.WAL_NAME_BASE));
                }

                ff.clearStats();
                observedRevisionDirs.clear();
                assertDiskSize(customEngine, ctx, "np");
                Assert.assertEquals(0, ff.statCount());
                Assert.assertEquals(0, observedRevisionDirs.size());
            }
        });
    }

    @Test
    public void testTtlBoundsWhatTheCacheCannotSee() throws Exception {
        Assume.assumeFalse("NTFS may update the directory of a file that grows in place", Os.isWindows());
        setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 60_000);
        final CacheFilesFacade ff = new CacheFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            engine.releaseAllWriters();
            final long before = settle("x");
            try (Path path = new Path()) {
                growFile(tableDir(path, "x").concat("2024-01-02").concat("v.d"), 4096);
            }

            // each size expires at its own age between half the TTL and the TTL
            final ObjList<String> sealedDirNames = sealedPartitionDirNames();
            final int[] expirySeconds = new int[sealedDirNames.size()];
            final long settledAt = currentMicros;
            for (int second = 29; second <= 61; second++) {
                setCurrentMicros(settledAt + second * 1_000_000L);
                ff.clearWalks();
                final long reported = measureDiskSize("x");
                if (second < 30) {
                    Assert.assertEquals(before, reported);
                }
                for (int i = 0, n = sealedDirNames.size(); i < n; i++) {
                    if (expirySeconds[i] == 0 && ff.countWalks(sealedDirNames.getQuick(i)) > 0) {
                        expirySeconds[i] = second;
                    }
                }
            }
            int earliest = Integer.MAX_VALUE;
            int latest = 0;
            for (int expirySecond : expirySeconds) {
                Assert.assertTrue(expirySecond >= 30 && expirySecond <= 60);
                earliest = Math.min(earliest, expirySecond);
                latest = Math.max(latest, expirySecond);
            }
            Assert.assertTrue("the sizes expire together", earliest < latest);
            Assert.assertEquals(before + 4096, assertDiskSize("x"));
            assertWalks(ff);

            // a configuration reload applies to the sizes cached before it
            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 20_000);
            advanceClock(60_000_000L);
            assertWalks(ff, PARTITIONS);
            assertWalks(ff);
            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 600_000);
            advanceClock(120_000_000L);
            assertWalks(ff);

            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 0);
            for (int i = 0; i < 2; i++) {
                ff.clearWalks();
                assertDiskSize("x");
                Assert.assertEquals(1, ff.walkCount());
                Assert.assertEquals(1, ff.countWalks(token("x").getDirName()));
            }
            Assert.assertEquals(0, engine.getTableDiskSizeCache().getTableCount());

            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 60_000);
            settle("x");
            assertWalks(ff);
        });
    }

    private static void advanceClock(long micros) {
        setCurrentMicros(currentMicros + micros);
        awaitFileTimeTick();
    }

    private static long assertDiskSize(CairoEngine cairoEngine, SqlExecutionContext context, String tableName) throws SqlException {
        final long expected;
        try (Path path = new Path()) {
            expected = Files.getDirSize(tableDir(path, tableName));
        }
        Assert.assertEquals(expected, measureDiskSize(cairoEngine, context, tableName));
        return expected;
    }

    private static long assertDiskSize(String tableName) throws SqlException {
        final long expected;
        try (Path path = new Path()) {
            expected = Files.getDirSize(tableDir(path, tableName));
        }
        Assert.assertEquals(expected, measureDiskSize(tableName));
        return expected;
    }

    // Asserts that the partitions given changed and settle, and that every other sealed partition of x stays cached.
    private static void assertSettled(CacheFilesFacade ff, String... changedPartitions) throws SqlException {
        assertWalks(ff, changedPartitions);
        advanceClock(WINDOW_MICROS);
        assertWalks(ff, changedPartitions);
        assertWalks(ff);
    }

    // Asserts that the calls since the last clearWalks() walked the sealed partitions of x given and no other.
    private static void assertSealedWalks(CacheFilesFacade ff, String... walkedPartitions) {
        final ObjList<String> sealedDirNames = sealedPartitionDirNames();
        for (int i = 0, n = sealedDirNames.size(); i < n; i++) {
            final String dirName = sealedDirNames.getQuick(i);
            boolean isWalked = false;
            for (String partition : walkedPartitions) {
                isWalked |= dirName.startsWith(partition);
            }
            Assert.assertEquals(dirName, isWalked ? 1 : 0, ff.countWalks(dirName));
        }
    }

    // Asserts that a call reports the size of x and walks the sealed partitions given and no other.
    private static void assertWalks(CacheFilesFacade ff, String... walkedPartitions) throws SqlException {
        ff.clearWalks();
        assertDiskSize("x");
        assertSealedWalks(ff, walkedPartitions);
    }

    private static void attach(boolean isWal, String... partitions) throws SqlException {
        exec("ALTER TABLE x ATTACH PARTITION LIST " + partitionList(partitions));
        drainWalQueueIf(isWal);
    }

    private static void createDailyTable(String tableName, boolean isWal) throws SqlException {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, sym SYMBOL, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO " + tableName + " SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), (x % 3)::SYMBOL, x, x::VARCHAR FROM long_sequence(50)");
        drainWalQueueIf(isWal);
    }

    private static void createDedupTable() throws SqlException {
        execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, rpad('a', 4_000, 'b') FROM long_sequence(30)");
        drainWalQueue();
    }

    // x without symbol columns, so that updateTxn() can rewrite its _txn
    private static void createPlainDailyTable() throws SqlException {
        execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(50)");
        engine.releaseAllWriters();
    }

    private static void createSystemTables() throws SqlException {
        for (int i = 0; i < 2; i++) {
            final String tableName = configuration.getSystemTableNamePrefix() + "t" + i;
            execute("CREATE TABLE '" + tableName + "' (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            Assert.assertTrue(token(tableName).isSystem());
        }
    }

    // ten rows in each of 2024-01-01, 2024-01-02 and 2024-01-03
    private static void createThreeDayTable(boolean isWal, boolean hasSymbol) throws SqlException {
        execute("CREATE TABLE x (ts TIMESTAMP, " + (hasSymbol ? "sym SYMBOL, " : "") + "v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), " + (hasSymbol ? "(x % 3)::SYMBOL, " : "") + "x, x::VARCHAR FROM long_sequence(30)");
        drainWalQueueIf(isWal);
    }

    // x holds 2024-01-01 and 2024-01-02, the last one open in the writer, and the given newer partitions, detached from
    // x, wait in x as attachable directories
    private static void createTableWithAttachablePartitions(boolean isWal, String... partitions) throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(20)");
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-06', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(" + 10 * (partitions.length + 1) + ")");
        // the newest partition cannot be detached
        execute("ALTER TABLE x DETACH PARTITION LIST " + partitionList(partitions));
        execute("ALTER TABLE x DROP PARTITION WHERE ts >= '2024-01-06'");
        drainWalQueueIf(isWal);
        try (Path path = new Path(); Path attachable = new Path()) {
            for (String partition : partitions) {
                tableDir(path, "x").concat(partition).put(TableUtils.DETACHED_DIR_MARKER).$();
                tableDir(attachable, "x").concat(partition).put(configuration.getAttachPartitionSuffix()).$();
                Assert.assertEquals(0, Files.rename(path.$(), attachable.$()));
            }
        }
        execute("INSERT INTO x VALUES ('2024-01-02T23:00:00.000000Z', 100, 'b')");
        drainWalQueueIf(isWal);
    }

    private static void drainWalQueueIf(boolean isWal) {
        if (isWal) {
            drainWalQueue();
        }
    }

    // executes with a context of the calling thread
    private static void exec(String sql) throws SqlException {
        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
            engine.execute(sql, executionContext);
        }
    }

    // non-WAL DDL fails to lock a table while a concurrent query holds its metadata
    private static void executeRetryingBusy(String sql, ReadWriteLock pollLock) throws SqlException, InterruptedException {
        try {
            execute(sql);
        } catch (CairoException e) {
            if (!Chars.contains(e.getFlyweightMessage(), CairoEngine.REASON_BUSY_TABLE_READER_METADATA_POOL)) {
                throw e;
            }
            // Continuous polls can overlap indefinitely. Let active cursors close before retrying.
            Assert.assertTrue("polls did not finish before retrying " + sql, pollLock.writeLock().tryLock(1, TimeUnit.MINUTES));
            try {
                execute(sql);
            } finally {
                pollLock.writeLock().unlock();
            }
        }
    }

    // grows a file in place, creating it and its directory first when they do not exist
    private static void growFile(Path path, long bytes) {
        Assert.assertEquals(0, Files.mkdirs(path, configuration.getMkDirMode()));
        final long fd = Files.openRW(path.$());
        Assert.assertTrue(fd > -1);
        try {
            Assert.assertTrue(Files.truncate(fd, Files.length(fd) + bytes));
        } finally {
            Files.close(fd);
        }
    }

    private static long measureDiskSize(String tableName) throws SqlException {
        return measureDiskSize(tableName, sqlExecutionContext);
    }

    private static long measureDiskSize(String tableName, SqlExecutionContext executionContext) throws SqlException {
        return measureDiskSize(engine, executionContext, tableName);
    }

    private static long measureDiskSize(CairoEngine cairoEngine, SqlExecutionContext executionContext, String tableName) throws SqlException {
        try (
                RecordCursorFactory factory = cairoEngine.select("SELECT diskSize FROM table_storage() WHERE tableName = '" + tableName + "'", executionContext);
                RecordCursor cursor = factory.getCursor(executionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            final long diskSize = cursor.getRecord().getLong(0);
            Assert.assertFalse(cursor.hasNext());
            return diskSize;
        }
    }

    private static void measureDiskSizeOnThisThread(String tableName) throws SqlException {
        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
            measureDiskSize(tableName, executionContext);
        }
    }

    // Measures x while the action runs at the call's second directory time read, checks that a call after the
    // action reports the exact size of x, and returns what the interrupted outer call reported.
    private static long measureWithActionAtSecondStat(CacheFilesFacade ff, TestUtils.LeakProneCode action) throws Exception {
        ff.clearStats();
        ff.clearWalks();
        ff.onNthLastModified(2, () -> {
            action.run();
            engine.releaseAllWriters();
            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine)) {
                assertDiskSize(engine, ctx, "x");
            }
            ff.clearWalks();
        });
        final long reported = measureDiskSize("x");
        ff.assertFired();
        return reported;
    }

    private static TableDiskSizeCache newDirRevisionsCache(
            CairoEngine cairoEngine,
            BiPredicate<DirectUtf8StringList, DirectLongList> observer
    ) {
        return newDirRevisionsCache(cairoEngine, null, observer);
    }

    private static TableDiskSizeCache newDirRevisionsCache(
            CairoEngine cairoEngine,
            IntPredicate partitionFilter,
            BiPredicate<DirectUtf8StringList, DirectLongList> observer
    ) {
        return new TableDiskSizeCache(cairoEngine) {
            @Override
            protected boolean hasDirRevisions(@NotNull TableToken tableToken, @NotNull TxReader txReader) {
                return true;
            }

            @Override
            protected boolean hasPartitionDirRevision(@NotNull TxReader txReader, int partitionIndex) {
                return partitionFilter == null
                        ? super.hasPartitionDirRevision(txReader, partitionIndex)
                        : partitionFilter.test(partitionIndex);
            }

            @Override
            protected boolean observeDirRevisions(
                    @NotNull TableToken tableToken,
                    @NotNull TxReader txReader,
                    @NotNull DirectUtf8StringList dirNames,
                    @NotNull DirectLongList dirRevisions
            ) {
                return observer.test(dirNames, dirRevisions)
                        || super.observeDirRevisions(tableToken, txReader, dirNames, dirRevisions);
            }
        };
    }

    private static CairoEngine newDirRevisionsEngine(
            FilesFacade ff,
            BiPredicate<DirectUtf8StringList, DirectLongList> observer
    ) {
        return newDirRevisionsEngine(ff, null, observer);
    }

    private static CairoEngine newDirRevisionsEngine(
            FilesFacade ff,
            IntPredicate partitionFilter,
            BiPredicate<DirectUtf8StringList, DirectLongList> observer
    ) {
        final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public MillisecondClock getMillisecondClock() {
                return () -> defaultMicrosecondClock.getTicks() / 1000L;
            }
        };
        return new CairoEngine(customConfig) {
            @Override
            protected @NotNull TableDiskSizeCache createTableDiskSizeCache() {
                return newDirRevisionsCache(this, partitionFilter, observer);
            }
        };
    }

    private static String partitionList(String... partitions) {
        return "'" + String.join("', '", partitions) + "'";
    }

    private static <T> T readTxn(String tableName, java.util.function.Function<TxReader, T> getter) {
        try (
                Path path = new Path();
                TxReader txReader = new TxReader(configuration.getFilesFacade())
        ) {
            TableUtils.setTxReaderPath(txReader, tableDir(path, tableName), ColumnType.TIMESTAMP, PartitionBy.DAY);
            TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
            return getter.apply(txReader);
        }
    }

    private static long partitionDirSize(String partitionPrefix) {
        final ObjList<String> sealedDirNames = sealedPartitionDirNames();
        for (int i = 0, n = sealedDirNames.size(); i < n; i++) {
            final String dirName = sealedDirNames.getQuick(i);
            if (dirName.startsWith(partitionPrefix)) {
                try (Path path = new Path()) {
                    return Files.getDirSize(tableDir(path, "x").concat(dirName));
                }
            }
        }
        throw new AssertionError("sealed partition not found: " + partitionPrefix);
    }

    // directory names of the partitions of x other than the last one
    private static ObjList<String> sealedPartitionDirNames() {
        return readTxn("x", txReader -> {
            final ObjList<String> names = new ObjList<>();
            for (int i = 0, n = txReader.getPartitionCount() - 1; i < n; i++) {
                final StringSink name = new StringSink();
                TableUtils.setSinkForNativePartition(
                        name,
                        ColumnType.TIMESTAMP,
                        PartitionBy.DAY,
                        txReader.getPartitionTimestampByIndex(i),
                        txReader.getPartitionNameTxn(i)
                );
                names.add(name.toString());
            }
            return names;
        });
    }

    // Files.setLastModified() cannot open a directory on Windows, java.io.File can
    private static void setPartitionModifiedTime(String tableName, String partition, long millis) {
        try (Path path = new Path()) {
            Assert.assertTrue(new File(tableDir(path, tableName).concat(partition).toString()).setLastModified(millis));
        }
    }

    // measures the table until the cache keeps the size of every partition but the last one
    private static long settle(String tableName) throws SqlException {
        measureDiskSize(tableName);
        advanceClock(WINDOW_MICROS);
        return assertDiskSize(tableName);
    }

    private static Path tableDir(Path path, String tableName) {
        return path.of(configuration.getDbRoot()).concat(token(tableName).getDirName());
    }

    private static TableToken token(String tableName) {
        return engine.verifyTableName(tableName);
    }

    // commits a change to the _txn file of x, which no writer may hold open
    private static void updateTxn(Consumer<TxWriter> update) {
        try (
                Path path = new Path();
                TxWriter writer = new TxWriter(configuration.getFilesFacade(), configuration)
        ) {
            writer.ofRW(tableDir(path, "x").concat(TableUtils.TXN_FILE_NAME).$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            update.accept(writer);
            writer.finishPartitionSizeUpdate();
            writer.commit(new ObjList<>());
        }
    }

    private static void writeFile(String path, byte[] image) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(path, "rw")) {
            file.setLength(image.length);
            file.seek(0);
            file.write(image);
        }
    }

    // Runs a scenario on table x. A call measures x at the given file step of the operation, after a call cancelled
    // once it holds the cache lock; or the operation runs whole at the given file step of a call. With both 0, a call
    // before the operation counts the steps of both. Then asserts that every call reports the size of x, and that once
    // settled a call walks no partition but the last.
    private int[] run(CacheFilesFacade ff, Scenario scenario, CacheState cacheState, int operationStep, int callStep) throws Exception {
        final String run = scenario.name + ", " + cacheState + ", operation step " + operationStep + ", call step " + callStep;
        try {
            scenario.create.run();
            switch (cacheState) {
                case WAIT_PASSED -> {
                    measureDiskSize("x");
                    advanceClock(WINDOW_MICROS);
                }
                case SETTLED -> settle("x");
            }
            final String dirName = token("x").getDirName();
            ff.watch(dirName);
            int callSteps = 0;
            if (operationStep == 0) {
                ff.startCallSteps(callStep, scenario.operation);
                measureDiskSize("x");
                callSteps = ff.stopSteps();
            }
            int operationSteps = 0;
            if (callStep == 0) {
                ff.startOperationSteps(operationStep, () -> {
                    try (SqlExecutionContextImpl executionContext = TestUtils.createSqlExecutionCtx(engine, 1)) {
                        executionContext.with(ff.cancelAfterListing());
                        measureDiskSize("x", executionContext);
                        Assert.fail("the call did not stop");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    }
                    measureDiskSizeOnThisThread("x");
                });
                scenario.operation.run();
                operationSteps = ff.stopSteps();
            }
            if (operationStep > 0 || callStep > 0) {
                ff.assertFired();
            }
            ff.watch(null);
            engine.releaseAllWriters();

            assertDiskSize("x");
            advanceClock(WINDOW_MICROS);
            assertDiskSize("x");
            assertWalks(ff);
            execute("DROP TABLE x");
            if (engine.getTableTokenIfExists("y") != null) {
                execute("DROP TABLE y");
            }
            return new int[]{operationSteps, callSteps};
        } catch (Throwable th) {
            throw new AssertionError(run, th);
        }
    }

    private ObjList<Scenario> scenarios(CacheFilesFacade ff) {
        final ObjList<Scenario> scenarios = new ObjList<>();
        for (boolean isWal : new boolean[]{false, true}) {
            final String kind = isWal ? "WAL" : "non-WAL";
            final TestUtils.LeakProneCode create = () -> createThreeDayTable(isWal, false);
            for (boolean isMmapFailed : new boolean[]{false, true}) {
                // a merge-append write grows the partition's column files without mmap()
                if (isMmapFailed && isWal && isMergeAppend) {
                    continue;
                }
                // the write fails after it grew the files of earlier columns, and the writer rolls it back
                scenarios.add(new Scenario(kind + " append into a sealed partition with a failed " + (isMmapFailed ? "mmap" : "allocate"), isWal, create, () -> {
                    ff.failColumnFileWrites(Files.SEPARATOR + "2024-01-01", Files.SEPARATOR + "v.d", isMmapFailed);
                    try {
                        exec("INSERT INTO x SELECT timestamp_sequence('2024-01-01T22:00:00.000000Z', 100_000L), x, 'abc' FROM long_sequence(10_000)");
                        Assert.assertTrue("the insert did not fail", isWal);
                        drainWalQueue();
                        Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token("x")));
                    } catch (CairoException e) {
                        Assert.assertFalse(isWal);
                    } finally {
                        Assert.assertTrue("the write did not fail", ff.stopFailingColumnFileWrites());
                    }
                }));
            }
            scenarios.add(new Scenario(kind + " row into a sealed partition", isWal, create, () -> {
                exec("INSERT INTO x VALUES ('2024-01-01T12:30:00.000000Z', 1, 'v')");
                drainWalQueueIf(isWal);
            }));
            scenarios.add(new Scenario(kind + " UPDATE of a sealed partition", isWal, create, () -> {
                exec("UPDATE x SET s = rpad(s, 2_000, 'z') WHERE ts IN '2024-01-01'");
                drainWalQueueIf(isWal);
            }));
            scenarios.add(new Scenario(kind + " ATTACH of a newer partition", isWal, () -> createTableWithAttachablePartitions(isWal, "2024-01-06"), () -> attach(isWal, "2024-01-06")));
        }

        final TestUtils.LeakProneCode create = () -> createThreeDayTable(false, false);
        scenarios.add(new Scenario("rows appended in place to a sealed partition", false, create, () -> exec("INSERT INTO x SELECT timestamp_sequence('2024-01-01T22:00:00.000000Z', 1_000_000L), x, 'abc' FROM long_sequence(100)")));
        scenarios.add(new Scenario("drop of the last partition and a newer partition", false, create, () -> {
            exec("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
            exec("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 1, 'v')");
        }));
        scenarios.add(new Scenario("drop of the last partition and a partition of its day", false, create, () -> {
            exec("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
            exec("INSERT INTO x VALUES ('2024-01-03T01:00:00.000000Z', 1, 'v')");
        }));
        scenarios.add(new Scenario("drop of the last partition and a newer partition, indexed", false, () -> {
            createThreeDayTable(false, true);
            execute("ALTER TABLE x ALTER COLUMN sym ADD INDEX");
        }, () -> {
            exec("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
            exec("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 'z', 1, 'v')");
        }));
        scenarios.add(new Scenario("drop of a sealed partition", false, create, () -> exec("ALTER TABLE x DROP PARTITION LIST '2024-01-01'")));
        scenarios.add(new Scenario("DETACH of a sealed partition", false, create, () -> exec("ALTER TABLE x DETACH PARTITION LIST '2024-01-01'")));
        scenarios.add(new Scenario("TRUNCATE and a new partition", false, create, () -> {
            exec("TRUNCATE TABLE x");
            exec("INSERT INTO x VALUES ('2024-01-07T00:00:00.000000Z', 1, 'v')");
        }));
        scenarios.add(new Scenario("ADD COLUMN", false, create, () -> exec("ALTER TABLE x ADD COLUMN extra DOUBLE")));
        scenarios.add(new Scenario("conversion to Parquet", false, create, () -> exec("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-01'")));
        scenarios.add(new Scenario("TTL drop of an old partition", false, create, () -> {
            exec("ALTER TABLE x SET TTL 2 DAYS");
            exec("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 1, 'v')");
        }));
        scenarios.add(new Scenario("ADD INDEX", false, () -> createThreeDayTable(false, true), () -> exec("ALTER TABLE x ALTER COLUMN sym ADD INDEX")));
        scenarios.add(new Scenario("REINDEX", false, () -> {
            createThreeDayTable(false, true);
            exec("ALTER TABLE x ALTER COLUMN sym ADD INDEX");
            engine.releaseAllWriters();
        }, () -> exec("REINDEX TABLE x COLUMN sym LOCK EXCLUSIVE")));
        scenarios.add(new Scenario("ATTACH of a newer partition after a rewrite of the last one", false, () -> {
            createTableWithAttachablePartitions(false, "2024-01-06");
            exec("INSERT INTO x VALUES ('2024-01-02T01:00:00.000000Z', 100, 'b')");
        }, () -> attach(false, "2024-01-06")));
        scenarios.add(new Scenario("ATTACH of a newer partition after a drop of the last one", false, () -> {
            createTableWithAttachablePartitions(false, "2024-01-06");
            exec("INSERT INTO x VALUES ('2024-01-03T01:00:00.000000Z', 100, 'b')");
            exec("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
        }, () -> attach(false, "2024-01-06")));
        scenarios.add(new Scenario("ATTACH of two newer partitions", false, () -> createTableWithAttachablePartitions(false, "2024-01-06", "2024-01-07"), () -> attach(false, "2024-01-06", "2024-01-07")));

        scenarios.add(new Scenario("replace commit that removes the last partition, and a newer partition", true, () -> createThreeDayTable(true, false), () -> {
            try (WalWriter walWriter = engine.getWalWriter(token("x"))) {
                walWriter.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-03"),
                        MicrosTimestampDriver.floor("2024-01-04"),
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();
            exec("INSERT INTO x VALUES ('2024-01-04T01:00:00.000000Z', 1, 'v')");
            drainWalQueue();
        }));
        scenarios.add(new Scenario("upsert of rows of a sealed partition", true, () -> {
            createDedupTable();
            exec("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, rpad('c', 4_000, 'd') FROM long_sequence(10)");
            drainWalQueue();
        }, () -> {
            exec("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 4_320_000_000L), x, rpad('e', 4_000, 'f') FROM long_sequence(20)");
            drainWalQueue();
        }));
        scenarios.add(new Scenario("identical rows of the last partition and a row of a newer one", true, TableDiskSizeCacheTest::createDedupTable, () -> {
            exec("INSERT INTO x SELECT CASE WHEN x <= 10 THEN dateadd('s', ((x - 1) * 8_640)::INT, '2024-01-03T00:00:00.000000Z'::TIMESTAMP) ELSE '2024-01-04T01:00:00.000000Z'::TIMESTAMP END, CASE WHEN x <= 10 THEN x + 20 ELSE x END, rpad('a', 4_000, 'b') FROM long_sequence(11)");
            drainWalQueue();
        }));
        scenarios.add(new Scenario("upsert into a Parquet partition", true, () -> {
            exec("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
            exec("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 40_000_000L), 'a', x FROM long_sequence(2_000)");
            exec("INSERT INTO x VALUES ('2024-01-03T00:00:00.000000Z', 'a', 1)");
            drainWalQueue();
            exec("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
        }, () -> {
            exec("INSERT INTO x SELECT '2024-01-01T10:00:00.000000Z'::TIMESTAMP + (x - 1) * 40_000_000L, 'a', -x FROM long_sequence(20)");
            drainWalQueue();
        }));
        return scenarios;
    }

    // Runs actions on another thread and waits for them: at a file step of an operation or of a call, or at the listing,
    // the time read or the walk of a directory. A step is a change or a read of a partition of the watched table.
    // Records walks, can fail the next walk of a directory, and can cancel a call after its listing.
    private static class CacheFilesFacade extends TestFilesFacadeImpl {
        private final ConcurrentHashMap<Long, String> fdPaths = new ConcurrentHashMap<>();
        private final ObjList<String> stattedDirs = new ObjList<>();
        private final ObjList<String> walkedDirs = new ObjList<>();
        private volatile TestUtils.LeakProneCode action;
        private volatile Thread actionThread;
        private volatile Thread cancelledThread;
        private volatile boolean countsCallSteps;
        private volatile boolean countsOperationSteps;
        private volatile String dirSizeSuffix;
        private volatile Throwable error;
        private volatile String failedWalkSuffix;
        private volatile String failedWriteDirMarker;
        private volatile String failedWriteFileSuffix;
        private volatile int firedStep;
        private volatile boolean hasFailedWrite;
        private volatile boolean hasFired;
        private volatile boolean hasNoModificationTimes;
        private volatile boolean isListingClosed;
        private volatile boolean isMmapFailed;
        private volatile int lastModifiedFireAt;
        private volatile int lastModifiedHitCount;
        private volatile String lastModifiedSuffix;
        private volatile Thread lastModifiedThread;
        private volatile String listingSuffix;
        private volatile int stepCount;
        private volatile Thread steppingThread;
        private volatile String watchedDirMarker;

        @Override
        public boolean allocate(long fd, long size) {
            final String path = fdPaths.get(fd);
            operationStep(path);
            if (!isMmapFailed && isFailedWrite(path)) {
                return false;
            }
            return super.allocate(fd, size);
        }

        @Override
        public boolean close(long fd) {
            fdPaths.remove(fd);
            return super.close(fd);
        }

        @Override
        public long findClose(long findPtr) {
            if (Thread.currentThread() == cancelledThread) {
                cancelledThread = null;
                isListingClosed = true;
            }
            return super.findClose(findPtr);
        }

        @Override
        public long findFirst(LPSZ path) {
            final String suffix = listingSuffix;
            if (suffix != null && Utf8s.endsWithAscii(path, suffix)) {
                listingSuffix = null;
                fire();
            }
            return super.findFirst(path);
        }

        @Override
        public long getDirSize(Path path) {
            final String dir = path.toString();
            synchronized (walkedDirs) {
                walkedDirs.add(dir);
            }
            callStep(dir);
            final String failedSuffix = failedWalkSuffix;
            final long size;
            if (failedSuffix != null && dir.endsWith(failedSuffix)) {
                failedWalkSuffix = null;
                size = 0;
            } else {
                size = super.getDirSize(path);
            }
            final String suffix = dirSizeSuffix;
            if (suffix != null && dir.endsWith(suffix)) {
                dirSizeSuffix = null;
                fire();
            }
            return size;
        }

        @Override
        public long getLastModified(LPSZ path) {
            final String pathStr = Utf8s.stringFromUtf8Bytes(path);
            synchronized (stattedDirs) {
                stattedDirs.add(pathStr);
            }
            if (countsCallSteps) {
                callStep(pathStr);
            }
            final String suffix = lastModifiedSuffix;
            if (suffix != null && Utf8s.endsWithAscii(path, suffix)) {
                lastModifiedSuffix = null;
                fire();
            }
            if (lastModifiedFireAt > 0 && Thread.currentThread() == lastModifiedThread
                    && ++lastModifiedHitCount == lastModifiedFireAt) {
                lastModifiedFireAt = 0;
                fire();
            }
            return hasNoModificationTimes ? -1 : super.getLastModified(path);
        }

        @Override
        public int hardLink(LPSZ src, LPSZ hardLink) {
            operationStep(src, hardLink);
            return super.hardLink(src, hardLink);
        }

        @Override
        public int mkdir(LPSZ path, int mode) {
            operationStep(path, null);
            return super.mkdir(path, mode);
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            if (isMmapFailed && isFailedWrite(fdPaths.get(fd))) {
                return FilesFacade.MAP_FAILED;
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }

        @Override
        public long openAppend(LPSZ name) {
            return trackFd(name, super.openAppend(name));
        }

        @Override
        public long openCleanRW(LPSZ name, long size) {
            return trackFd(name, super.openCleanRW(name, size));
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return trackFd(name, super.openRW(name, opts));
        }

        @Override
        public long openRWNoCache(LPSZ name, int opts) {
            return trackFd(name, super.openRWNoCache(name, opts));
        }

        @Override
        public void remove(LPSZ name) {
            operationStep(name, null);
            super.remove(name);
        }

        @Override
        public boolean removeQuiet(LPSZ name) {
            operationStep(name, null);
            return super.removeQuiet(name);
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            operationStep(from, to);
            return super.rename(from, to);
        }

        @Override
        public boolean rmdir(Path name, boolean haltOnError) {
            operationStep(name, null);
            return super.rmdir(name, haltOnError);
        }

        @Override
        public boolean truncate(long fd, long size) {
            operationStep(fdPaths.get(fd));
            return super.truncate(fd, size);
        }

        // waits for the action, which a hook that timed out left running
        private void assertFired() throws InterruptedException {
            Assert.assertTrue("the action did not run", hasFired);
            hasFired = false;
            actionThread.join();
            final Throwable error = this.error;
            this.error = null;
            if (error != null) {
                throw new AssertionError(error);
            }
        }

        private void callStep(String path) {
            if (countsCallSteps && Thread.currentThread() == steppingThread && isPartitionPath(path)) {
                step();
            }
        }

        private void clearStats() {
            synchronized (stattedDirs) {
                stattedDirs.clear();
            }
        }

        private void clearWalks() {
            synchronized (walkedDirs) {
                walkedDirs.clear();
            }
        }

        private int countStats(String dirNamePrefix) {
            synchronized (stattedDirs) {
                int count = 0;
                for (int i = 0, n = stattedDirs.size(); i < n; i++) {
                    final String dir = stattedDirs.getQuick(i);
                    if (dir.substring(dir.lastIndexOf(Files.SEPARATOR) + 1).startsWith(dirNamePrefix)) {
                        count++;
                    }
                }
                return count;
            }
        }

        // counts the walks of directories whose name starts with the given prefix
        private int countWalks(String dirNamePrefix) {
            synchronized (walkedDirs) {
                int count = 0;
                for (int i = 0, n = walkedDirs.size(); i < n; i++) {
                    final String dir = walkedDirs.getQuick(i);
                    if (dir.substring(dir.lastIndexOf(Files.SEPARATOR) + 1).startsWith(dirNamePrefix)) {
                        count++;
                    }
                }
                return count;
            }
        }

        // fails each allocate, or each mmap, of a file with the given name in a directory whose name starts as given
        private void failColumnFileWrites(String dirMarker, String fileSuffix, boolean isMmapFailed) {
            this.isMmapFailed = isMmapFailed;
            failedWriteDirMarker = dirMarker;
            failedWriteFileSuffix = fileSuffix;
        }

        private void failWalk(String dirSuffix) {
            failedWalkSuffix = dirSuffix;
        }

        private String firstStattedDirName() {
            synchronized (stattedDirs) {
                Assert.assertTrue("no statted directory recorded", stattedDirs.size() > 0);
                final String dir = stattedDirs.getQuick(0);
                return dir.substring(dir.lastIndexOf(Files.SEPARATOR) + 1);
            }
        }

        private void fire() {
            final Thread thread = new Thread(() -> {
                try {
                    action.run();
                } catch (Throwable th) {
                    error = th;
                } finally {
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    Path.clearThreadLocals();
                }
            });
            actionThread = thread;
            thread.start();
            try {
                thread.join(TimeUnit.MINUTES.toMillis(1));
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            if (thread.isAlive()) {
                error = new AssertionError("the action did not complete while the hook waited for it");
            }
            hasFired = true;
        }

        private boolean isFailedWrite(String path) {
            final String fileSuffix = failedWriteFileSuffix;
            if (fileSuffix != null && path != null && path.endsWith(fileSuffix) && path.contains(failedWriteDirMarker)) {
                hasFailedWrite = true;
                return true;
            }
            return false;
        }

        // a partition directory of the watched table or a file in one: its name starts with a digit
        private boolean isPartitionPath(String path) {
            final String marker = watchedDirMarker;
            if (marker == null || path == null) {
                return false;
            }
            final int at = path.indexOf(marker);
            return at > -1 && at + marker.length() < path.length() && Character.isDigit(path.charAt(at + marker.length()));
        }

        // a call of the current thread stops at its first circuit breaker check after it closes a directory listing
        private SqlExecutionCircuitBreaker cancelAfterListing() {
            isListingClosed = false;
            cancelledThread = Thread.currentThread();
            return new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER) {
                @Override
                public void statefulThrowExceptionIfTripped() {
                    if (isListingClosed) {
                        throw CairoException.queryCancelled();
                    }
                }
            };
        }

        private void onDirSize(String dirSuffix, TestUtils.LeakProneCode action) {
            this.action = action;
            this.dirSizeSuffix = dirSuffix;
        }

        private void onLastModified(String pathSuffix, TestUtils.LeakProneCode action) {
            this.action = action;
            this.lastModifiedSuffix = pathSuffix;
        }

        private void onListing(String dirSuffix, TestUtils.LeakProneCode action) {
            this.action = action;
            this.listingSuffix = dirSuffix;
        }

        private void onNthLastModified(int nth, TestUtils.LeakProneCode action) {
            this.action = action;
            this.lastModifiedHitCount = 0;
            this.lastModifiedThread = Thread.currentThread();
            this.lastModifiedFireAt = nth;
        }

        private void operationStep(Utf8Sequence path, Utf8Sequence otherPath) {
            if (countsOperationSteps && Thread.currentThread() == steppingThread
                    && (isPartitionPath(Utf8s.stringFromUtf8Bytes(path)) || (otherPath != null && isPartitionPath(Utf8s.stringFromUtf8Bytes(otherPath))))) {
                step();
            }
        }

        private void operationStep(String path) {
            if (countsOperationSteps && Thread.currentThread() == steppingThread && isPartitionPath(path)) {
                step();
            }
        }

        private void startCallSteps(int firedStep, TestUtils.LeakProneCode action) {
            startSteps(firedStep, action);
            countsCallSteps = true;
        }

        private void startOperationSteps(int firedStep, TestUtils.LeakProneCode action) {
            startSteps(firedStep, action);
            countsOperationSteps = true;
        }

        private void startSteps(int firedStep, TestUtils.LeakProneCode action) {
            this.action = action;
            this.firedStep = firedStep;
            stepCount = 0;
            steppingThread = Thread.currentThread();
        }

        private void step() {
            if (++stepCount == firedStep) {
                fire();
            }
        }

        // returns whether a write failed
        private boolean stopFailingColumnFileWrites() {
            failedWriteFileSuffix = null;
            final boolean hasFailed = hasFailedWrite;
            hasFailedWrite = false;
            return hasFailed;
        }

        private int stopSteps() {
            countsCallSteps = false;
            countsOperationSteps = false;
            steppingThread = null;
            cancelledThread = null;
            return stepCount;
        }

        private long trackFd(LPSZ name, long fd) {
            if (fd > -1) {
                fdPaths.put(fd, Utf8s.stringFromUtf8Bytes(name));
            }
            return fd;
        }

        private int statCount() {
            synchronized (stattedDirs) {
                return stattedDirs.size();
            }
        }

        private int walkCount() {
            synchronized (walkedDirs) {
                return walkedDirs.size();
            }
        }

        private void watch(String dirName) {
            watchedDirMarker = dirName != null ? Files.SEPARATOR + dirName + Files.SEPARATOR : null;
        }
    }

    // what the cache holds of x when the operation starts
    private enum CacheState {
        // nothing
        COLD,
        // the partitions of one call, with the wait over and no size kept: the next call keeps what it measures
        WAIT_PASSED,
        // the size of every partition but the last
        SETTLED
    }

    // Drops a table from another thread the first time a query opens the table's _txn file.
    private static class DropOnTxnOpenFilesFacade extends TestFilesFacadeImpl {
        private volatile String dirName;
        private volatile String dropSql;
        private volatile Throwable error;
        private volatile boolean hasFired;

        @Override
        public long openRO(LPSZ name) {
            final String dirName = this.dirName;
            if (dirName != null && Utf8s.endsWithAscii(name, Files.SEPARATOR + TableUtils.TXN_FILE_NAME)
                    && Utf8s.containsAscii(name, Files.SEPARATOR + dirName + Files.SEPARATOR)) {
                this.dirName = null;
                final Thread dropper = new Thread(() -> {
                    try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                        engine.execute(dropSql, executionContext);
                    } catch (Throwable th) {
                        error = th;
                    } finally {
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        Path.clearThreadLocals();
                    }
                });
                dropper.start();
                try {
                    dropper.join(TimeUnit.MINUTES.toMillis(1));
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                if (dropper.isAlive()) {
                    error = new AssertionError("the drop did not complete while the query waited for it");
                }
                hasFired = true;
            }
            return super.openRO(name);
        }

        private void arm(String dirName, String dropSql) {
            this.dropSql = dropSql;
            this.dirName = dirName;
        }
    }

    private record Scenario(String name, boolean isWal, TestUtils.LeakProneCode create,
                            TestUtils.LeakProneCode operation) {
    }
}
