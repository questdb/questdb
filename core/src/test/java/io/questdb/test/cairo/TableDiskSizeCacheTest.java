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
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableDiskSizeCache;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

@RunWith(Parameterized.class)
public class TableDiskSizeCacheTest extends AbstractCairoTest {
    // partitions of the tables createDailyTable() creates
    private static final String[] PARTITIONS = {"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"};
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
        // Production leaves merge-append off and the suite turns it on. The writer grows, holds and truncates the
        // files of a WAL table's partitions differently in the two modes.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
    }

    @Test
    public void testCachesSealedPartitions() throws Exception {
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();

            assertDiskSize("x");
            for (String partition : PARTITIONS) {
                Assert.assertEquals(partition, 1, ff.countWalks(partition));
            }

            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (int i = 0; i < PARTITIONS.length - 1; i++) {
                Assert.assertEquals(PARTITIONS[i], 0, ff.countWalks(PARTITIONS[i]));
            }
            // appends land in the last partition, so it is measured on every call
            Assert.assertEquals(1, ff.countWalks("2024-01-05"));
            Assert.assertEquals(PARTITIONS.length, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
        });
    }

    @Test
    public void testConcurrentCallDoesNotWaitForUncachedWalks() throws Exception {
        // A call holds the lock of the table only while it reads and updates the sizes the cache keeps. It
        // walks the directories _txn does not list and the last partition after releasing it, so another
        // call on the table does not wait for those walks.
        final InterleavingFilesFacade ff = new InterleavingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", true);
            setClockPastRacyWindow();
            assertDiskSize("x");

            final AtomicInteger concurrentCalls = new AtomicInteger();
            for (String dir : new String[]{WalUtils.SEQ_DIR, PARTITIONS[PARTITIONS.length - 1]}) {
                // the hook waits for a call on another thread while this call walks the directory
                ff.onDirSize(Files.SEPARATOR + dir, () -> {
                    try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                        assertDiskSize(engine, executionContext);
                    }
                    concurrentCalls.incrementAndGet();
                });
                assertDiskSize("x");
                ff.assertFired();
            }
            Assert.assertEquals(2, concurrentCalls.get());
        });
    }

    @Test
    public void testConcurrentMeasurementsAndDdlLeaveNoDroppedTables() throws Exception {
        assertMemoryLeak(() -> {
            createSystemTables();
            createDailyTable("stable", false);
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            final int pollerCount = 3;
            final AtomicBoolean isStopped = new AtomicBoolean();
            final AtomicLong completedPolls = new AtomicLong();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final ObjList<Thread> pollers = new ObjList<>();
            for (int t = 0; t < pollerCount; t++) {
                // pollers measure every table, or one table by name, while tables come and go
                final String sql = t == 0
                        ? "SELECT diskSize FROM table_storage()"
                        : "SELECT diskSize FROM table_storage() WHERE tableName = 'churn" + t + "'";
                final Thread poller = new Thread(() -> {
                    try (
                            SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine);
                            RecordCursorFactory factory = engine.select(sql, executionContext)
                    ) {
                        while (!isStopped.get()) {
                            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getLong(0);
                                }
                                completedPolls.incrementAndGet();
                            } catch (CairoException e) {
                                // Non-WAL DDL locks the table, so table_storage() fails the poll while the
                                // DDL holds the lock and the table files still exist, with or without the
                                // cache. The test checks the cache state.
                                if (!Chars.contains(e.getFlyweightMessage(), "table busy")) {
                                    throw e;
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
                        executeRetryingBusy("RENAME TABLE " + name + " TO " + name + "_renamed");
                        executeRetryingBusy("DROP TABLE " + name + "_renamed");
                    } else {
                        executeRetryingBusy("DROP TABLE " + name);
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
            // no query runs anymore: stable is the only table the cache may still hold
            Assert.assertEquals(cache.getPartitionCount(token("stable")) > 0 ? 1 : 0, cache.getTableCount());
            execute("DROP TABLE stable");
            Assert.assertEquals(0, cache.getTableCount());
        });
    }

    @Test
    public void testConcurrentMeasurementsDuringWrites() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            createDailyTable("y", true);
            setClockPastRacyWindow();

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
            // appends and out-of-order inserts into sealed partitions race with the measurements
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
    public void testDetectsAddIndexMeasuredMidway() throws Exception {
        // ADD INDEX creates the index files of a partition and then fills them in place: the
        // directory keeps its name, row count and modification time. A call that measures the
        // partition in between caches a partial size.
        final InterleavingFilesFacade ff = new InterleavingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();

            // the indexer reads the symbol column of 2024-01-02 after it created its index files
            ff.onRead(Files.SEPARATOR + "2024-01-02" + Files.SEPARATOR + "sym.d", () -> measureDiskSizeOnThisThread("x"));
            execute("ALTER TABLE x ALTER COLUMN sym ADD INDEX");
            ff.assertFired();
            engine.releaseAllWriters();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsAttachAfterDropOfLastPartitionMeasuredMidway() throws Exception {
        // the partition the attach truncates was cached before the drop made it the last one again
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.MEASURED_AS_LAST_AFTER_DROP, "2024-01-06");
    }

    @Test
    public void testDetectsAttachAfterRewriteOfLastPartitionMeasuredMidway() throws Exception {
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.REWRITTEN, "2024-01-06");
    }

    @Test
    public void testDetectsAttachAfterRewriteOfLastWalPartitionMeasuredMidway() throws Exception {
        // with merge-append on, a WAL table's writer holds no partition open for appends
        Assume.assumeFalse(isMergeAppend);
        assertDetectsAttachOfNewerPartitionMeasuredMidway(true, PrevLastPartition.REWRITTEN, "2024-01-06");
    }

    @Test
    public void testDetectsAttachAfterStaleSnapshotMeasuredMidway() throws Exception {
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.STALE_AFTER_DROP, "2024-01-06");
    }

    @Test
    public void testDetectsAttachOfNewerPartitionMeasuredMidway() throws Exception {
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.MEASURED_AS_LAST, "2024-01-06");
    }

    @Test
    public void testDetectsAttachOfNewerPartitionMeasuredMidwayAfterStoppedCall() throws Exception {
        // the call that stopped recorded the attach, so the next one has nothing to compare with
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.MEASURED_AS_LAST, true, "2024-01-06");
    }

    @Test
    public void testDetectsAttachOfNewerPartitionMeasuredMidwayAfterStoppedFirstCall() throws Exception {
        // the cache held nothing of the table before the call that stopped
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.UNMEASURED, true, "2024-01-06");
    }

    @Test
    public void testDetectsAttachOfNewerPartitionMeasuredMidwayByFirstCall() throws Exception {
        // the cache holds nothing of the table, as after a server start
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.UNMEASURED, "2024-01-06");
    }

    @Test
    public void testDetectsAttachOfNewerWalPartitionMeasuredMidway() throws Exception {
        // with merge-append on, a WAL table's writer holds no partition open for appends
        Assume.assumeFalse(isMergeAppend);
        assertDetectsAttachOfNewerPartitionMeasuredMidway(true, PrevLastPartition.MEASURED_AS_LAST, "2024-01-06");
    }

    @Test
    public void testDetectsAttachOfPartitionListMeasuredMidway() throws Exception {
        // The first attach makes 2024-01-06 the last partition and the writer grows its column files; the second
        // one truncates them. No call sees 2024-01-06 as the last partition in between.
        assertDetectsAttachOfNewerPartitionMeasuredMidway(false, PrevLastPartition.MEASURED_AS_LAST, "2024-01-06", "2024-01-07");
    }

    @Test
    public void testDetectsColumnPurgeAfterWalUpdate() throws Exception {
        // A reader older than the UPDATE leaves the replaced column file to the purge job, which deletes it
        // later. Nothing in _txn changes then: only the directory modification time shows the purge.
        // Under adaptive mode the purge job keeps the file until a save point no longer names it.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                createDailyTable("x", true);
                try (TableReader ignore = engine.getReader("x")) {
                    execute("UPDATE x SET s = rpad(s, 2_000, 'z') WHERE ts IN '2024-01-02'");
                    drainWalQueue();
                }
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                Assert.assertTrue(partitionFileExists("2024-01-02", "s.d"));
                setPartitionModifiedTime("2024-01-02", System.currentTimeMillis() - 60_000);
                setClockPastRacyWindow();
                assertDiskSize("x");

                // steps of 20 seconds: past the retry delay, far below the expiry of a cached size
                for (int i = 0; i < 3; i++) {
                    setCurrentMicros(currentMicros + 20_000_000L);
                    purgeJob.run();
                }
                // the test relies on the purge deleting the replaced column file
                Assert.assertFalse(partitionFileExists("2024-01-02", "s.d"));
                assertDiskSize("x");
            }
        });
    }

    @Test
    public void testDetectsCompositeFlagOverSameVersionValue() throws Exception {
        // The fourth word of a partition's _txn entry holds a seqTxn for a plain partition and a
        // geometry pointer for a composite one: the same number, only the flag bits tell them apart.
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createPlainDailyTable("x");
            updateTxn("x", writer -> Assert.assertTrue(writer.setPartitionSeqTxn(1, 13)));
            setClockPastRacyWindow();
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-02"));

            updateTxn("x", writer -> {
                Assert.assertFalse(writer.isPartitionComposite(1));
                Assert.assertEquals(13, writer.getPartitionVersion(1));
                writer.setPartitionGeometryRef(writer.getPartitionTimestampByIndex(1), TxReader.packGeometryRef(0, 13 * Long.BYTES));
                Assert.assertTrue(writer.isPartitionComposite(1));
                Assert.assertEquals(13, writer.getPartitionVersion(1));
            });
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(1, ff.countWalks("2024-01-02"));
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(0, ff.countWalks("2024-01-03"));
        });
    }

    @Test
    public void testDetectsDeltaStoreChangeSign() throws Exception {
        // The Enterprise Delta store appends late rows to files below <partition>/_delta in place:
        // the _txn entry and the modification time of the partition directory stay the same. The
        // store then sets the modification time of _delta, the only sign of the change.
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createPlainDailyTable("x");
            // 2024-01-02 holds Delta data, 2024-01-03 has the directory without the _txn flag
            updateTxn("x", writer -> {
                writer.setPartitionDeltaActiveByTimestamp(writer.getPartitionTimestampByIndex(1));
                writer.setPartitionHasDelta(1, true);
            });
            try (Path path = new Path()) {
                growFile(deltaDir(path, "x", "2024-01-02").concat("0").concat("0"), 8192);
                growFile(deltaDir(path, "x", "2024-01-03").concat("0").concat("0"), 8192);
            }
            setClockPastRacyWindow();
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-02"));

            try (Path path = new Path()) {
                growFile(deltaDir(path, "x", "2024-01-02").concat("0").concat("0"), 4096);
                final long partitionMtime = Files.getLastModified(tableDir(path, "x").concat("2024-01-02").$());
                final long deltaMtime = Files.getLastModified(deltaDir(path, "x", "2024-01-02").$());
                Assert.assertTrue(new File(path.toString()).setLastModified(Math.max(partitionMtime, deltaMtime) + 1_000));
            }
            setClockPastRacyWindow();
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(1, ff.countWalks("2024-01-02"));
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(0, ff.countWalks("2024-01-03"));

            ff.walkedDirs.clear();
            ff.deltaStatCount = 0;
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-02"));
            // one more stat for the partition that holds Delta data, none for any other
            Assert.assertEquals(1, ff.deltaStatCount);
        });
    }

    @Test
    public void testDetectsDetachedPartition() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("ALTER TABLE x DETACH PARTITION LIST '2024-01-02'");
            // the detached directory stays in the table directory and keeps counting
            assertDiskSize("x");
            Assert.assertEquals(PARTITIONS.length - 1, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
        });
    }

    @Test
    public void testDetectsDropAndRecreateOfLastPartitionMeasuredMidway() throws Exception {
        // like testDetectsDropOfLastPartitionMeasuredMidway, but a partition with the timestamp of
        // the dropped one replaces it
        assertDetectsLastPartitionRemovalMeasuredMidway(
                false,
                () -> executeOnThisThread("ALTER TABLE x DROP PARTITION LIST '2024-01-05'"),
                "2024-01-05"
        );
    }

    @Test
    public void testDetectsDropOfLastPartitionMeasuredMidway() throws Exception {
        // The drop of the last partition reopens the partition before it for appends and grows its
        // column files to an append page, then commits. A call that read _txn before the commit
        // measures the grown partition as sealed.
        assertDetectsLastPartitionRemovalMeasuredMidway(
                false,
                () -> executeOnThisThread("ALTER TABLE x DROP PARTITION LIST '2024-01-05'"),
                "2024-01-06"
        );
    }

    @Test
    public void testDetectsDroppedPartition() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("ALTER TABLE x DROP PARTITION LIST '2024-01-02'");
            // the directory of the dropped partition counts until the purge job removes it
            assertDiskSize("x");
            Assert.assertEquals(PARTITIONS.length - 1, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
        });
    }

    @Test
    public void testDetectsInPlaceAppendToSealedPartition() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            // Rows after the last row of a sealed partition extend its files in place: the
            // directory keeps its name and modification time, only the row count changes.
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02T22:00:00.000000Z', 1_000_000L), 'z', x, 'abc' FROM long_sequence(3_000)");
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader("x")) {
                Assert.assertEquals(-1, reader.getTxFile().getPartitionNameTxn(1));
                Assert.assertEquals(3_010, reader.getTxFile().getPartitionSize(1));
            }
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsInPlaceParquetUpdate() throws Exception {
        // O3PartitionJob updates a Parquet file with more than one row group in place
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_000_000L), 'a', x FROM long_sequence(10_000)");
            // the cache measures the last partition on every call, keep 2024-01-01 sealed
            execute("INSERT INTO x VALUES ('2024-01-03T00:00:00.000000Z', 'a', 1)");
            drainWalQueue();
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            engine.releaseAllWriters();
            setClockPastRacyWindow();
            assertDiskSize("x");

            final long nameTxn;
            final long parquetFileSize;
            try (TableReader reader = engine.getReader("x")) {
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
                nameTxn = reader.getTxFile().getPartitionNameTxn(0);
                parquetFileSize = reader.getTxFile().getPartitionParquetFileSize(0);
            }

            // An upsert of existing keys merges a row group into the Parquet file in place: the
            // directory keeps its name, row count and modification time, only the Parquet file
            // size changes.
            execute("INSERT INTO x SELECT '2024-01-01T10:00:00.000000Z'::TIMESTAMP + (x - 1) * 8_000_000L, 'a', -x FROM long_sequence(20)");
            drainWalQueue();
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader("x")) {
                Assert.assertEquals(nameTxn, reader.getTxFile().getPartitionNameTxn(0));
                Assert.assertEquals(10_000, reader.getTxFile().getPartitionSize(0));
                Assert.assertTrue(reader.getTxFile().getPartitionParquetFileSize(0) > parquetFileSize);
            }
            // the native version of the partition awaits its purge under the bare partition name
            final String parquetDir = "2024-01-01." + nameTxn;
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(1, ff.countWalks(parquetDir));

            // the cache keeps the size again once the partition has settled
            setCurrentMicros(currentMicros + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS * 1000L);
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks(parquetDir));
        });
    }

    @Test
    public void testDetectsNewFilesInSealedPartition() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            // keep the directory modification time of the change apart from the cached one:
            // file systems take timestamps from a clock that ticks every few milliseconds
            Os.sleep(50);
            // the index files land next to the column files of every partition: the directories
            // keep their names and row counts, only their modification times change
            execute("ALTER TABLE x ALTER COLUMN sym ADD INDEX");
            engine.releaseAllWriters();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsOutOfOrderWriteIntoSealedPartition() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            // a row inside the time range of a sealed partition rewrites it as a new partition version
            execute("INSERT INTO x VALUES ('2024-01-02T12:30:00.000000Z', 'z', 1, 'abc')");
            engine.releaseAllWriters();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsOutOfOrderWritesIntoSealedWalPartition() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", true);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("INSERT INTO x VALUES ('2024-01-02T12:30:00.000000Z', 'z', 1, 'abc')");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-03T22:00:00.000000Z', 1_000_000L), 'z', x, 'abc' FROM long_sequence(3_000)");
            drainWalQueue();
            engine.releaseAllWriters();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsParquetConversion() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            engine.releaseAllWriters();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsReindexMeasuredMidway() throws Exception {
        // REINDEX rebuilds the index files in place and commits nothing to _txn
        final InterleavingFilesFacade ff = new InterleavingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            execute("ALTER TABLE x ALTER COLUMN sym ADD INDEX");
            engine.releaseAllWriters();
            setClockPastRacyWindow();
            assertDiskSize("x");

            ff.onRead(Files.SEPARATOR + "2024-01-02" + Files.SEPARATOR + "sym.d", () -> measureDiskSizeOnThisThread("x"));
            execute("REINDEX TABLE x COLUMN sym LOCK EXCLUSIVE");
            ff.assertFired();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsLateWritesIntoCompositePartition() throws Exception {
        // A late write into a composite partition appends to its column files in place: the directory
        // name, the row count and the directory modification time stay the same.
        Assume.assumeTrue("composite partitions need merge-append", isMergeAppend);
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(50)");
            drainWalQueue();
            setClockPastRacyWindow();
            assertDiskSize("x");

            for (int round = 1; round <= 3; round++) {
                // replaces the 10 rows of 2024-01-02 with longer values
                execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02', 8_640_000_000L), x, rpad('a', " + 2_000 * round + ", 'b') FROM long_sequence(10)");
                drainWalQueue();
                try (TableReader reader = engine.getReader("x")) {
                    Assert.assertEquals(10, reader.getTxFile().getPartitionSize(1));
                    Assert.assertEquals(-1, reader.getTxFile().getPartitionNameTxn(1));
                    Assert.assertTrue(reader.getTxFile().isPartitionComposite(1));
                }
                ff.walkedDirs.clear();
                assertDiskSize("x");
                Assert.assertEquals(1, ff.countWalks("2024-01-02"));
                Assert.assertEquals(0, ff.countWalks("2024-01-01"));
                Assert.assertEquals(0, ff.countWalks("2024-01-03"));
                Assert.assertEquals(0, ff.countWalks("2024-01-04"));
            }

            // the cache keeps the size again once the partition has settled
            setCurrentMicros(currentMicros + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS * 1000L);
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-02"));
        });
    }

    @Test
    public void testDetectsReplaceCommitRemovingLastPartitionMeasuredMidway() throws Exception {
        // a replace commit that leaves the last partition empty removes it like a drop, but
        // without bumping the truncate version
        assertDetectsLastPartitionRemovalMeasuredMidway(
                true,
                () -> {
                    try (WalWriter walWriter = engine.getWalWriter(token("x"))) {
                        walWriter.commitWithParams(
                                MicrosTimestampDriver.floor("2024-01-05"),
                                MicrosTimestampDriver.floor("2024-01-06"),
                                WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                        );
                    }
                    drainWalQueue();
                },
                "2024-01-06"
        );
    }

    @Test
    public void testDetectsUpdateOfSealedPartition() throws Exception {
        // UPDATE of a non-WAL table writes a new version of the column file and deletes the old one at once.
        // The partition's _txn entry stays the same: only the directory modification time shows the UPDATE.
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setPartitionModifiedTime("2024-01-02", System.currentTimeMillis() - 60_000);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("UPDATE x SET s = rpad(s, 2_000, 'z') WHERE ts IN '2024-01-02'");
            // the test relies on the UPDATE deleting the replaced column file
            Assert.assertFalse(partitionFileExists("2024-01-02", "s.d"));
            setClockPastRacyWindow();
            assertDiskSize("x");
        });
    }

    @Test
    public void testDetectsUpdateOfSealedWalPartitionMeasuredMidway() throws Exception {
        // UPDATE creates a new version of the column file and then fills it in place, so from then on
        // the directory keeps its name, row count and modification time. A call that measures the
        // partition in between caches a partial size.
        final InterleavingFilesFacade ff = new InterleavingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", true);
            setClockPastRacyWindow();
            assertDiskSize("x");

            // A reader older than the UPDATE keeps the column file it replaces on disk, as an adaptive WAL
            // table always does. Without one, a nosync writer deletes that file at commit, which changes the
            // directory modification time and so leaves nothing for the _txn entry to catch.
            try (TableReader ignore = engine.getReader("x")) {
                execute("UPDATE x SET v = v + 1 WHERE ts IN '2024-01-02'");
                // modification time and size of the partition directory at every truncate of the UPDATE
                final LongList partitionStates = new LongList();
                ff.onTruncate(() -> {
                    try (Path path = new Path()) {
                        tableDir(path, "x").concat("2024-01-02");
                        partitionStates.add(Files.getLastModified(path.$()), Files.getDirSize(path));
                    }
                    measureDiskSizeOnThisThread("x");
                });
                drainWalQueue();
                ff.assertFired();
                ff.onTruncate(null);
                engine.releaseAllWriters();

                boolean hasMeasuredMidway = false;
                try (Path path = new Path()) {
                    tableDir(path, "x").concat("2024-01-02");
                    final long mtime = Files.getLastModified(path.$());
                    final long size = Files.getDirSize(path);
                    for (int i = 0, n = partitionStates.size(); i < n; i += 2) {
                        hasMeasuredMidway |= partitionStates.getQuick(i) == mtime && partitionStates.getQuick(i + 1) != size;
                    }
                }
                Assert.assertTrue("no call measured the partition between the creation of the column file and the commit", hasMeasuredMidway);
                assertDiskSize("x");
            }
        });
    }

    @Test
    public void testDetectsTruncate() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("TRUNCATE TABLE x");
            assertDiskSize("x");
            Assert.assertEquals(0, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
        });
    }

    @Test
    public void testDetectsTruncateFollowedByNewPartition() throws Exception {
        // the call finds the truncate and a new last partition, as after an ATTACH, but no partition before it
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("TRUNCATE TABLE x");
            execute("INSERT INTO x VALUES ('2024-01-07T00:00:00.000000Z', 'a', 1, 'v')");
            assertDiskSize("x");
            Assert.assertEquals(1, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
        });
    }

    @Test
    public void testDoesNotCacheFailedWalk() throws Exception {
        // A walk that cannot open the partition directory, without permission or out of file descriptors,
        // measures 0 bytes. The call that fails reports too little; the next one walks the partition again.
        final AtomicBoolean failsWalk = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long getDirSize(Path path) {
                if (Utf8s.endsWithAscii(path, Files.SEPARATOR + "2024-01-02") && failsWalk.compareAndSet(true, false)) {
                    return 0;
                }
                return super.getDirSize(path);
            }
        };
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            failsWalk.set(true);
            final long sizeWithFailedWalk = measureDiskSize("x");
            // the test relies on the walk of 2024-01-02 failing
            Assert.assertFalse(failsWalk.get());
            Assert.assertTrue(sizeWithFailedWalk < assertDiskSize("x"));
            assertDiskSize("x");
        });
    }

    @Test
    public void testDoesNotCacheFirstSightingMeasuredBeforeWriterTrimsIt() throws Exception {
        // the cache holds nothing of the table, so the call finds no _txn entry to compare with
        Assume.assumeTrue("merge-append commits need merge-append", isMergeAppend);
        assertDoesNotCacheSizeMeasuredBeforeWriterTrimsIt(true);
    }

    @Test
    public void testDoesNotCachePartitionMeasuredBeforeWriterTrimsIt() throws Exception {
        // the cache holds the partition, so the call finds its _txn entry changed
        Assume.assumeTrue("merge-append commits need merge-append", isMergeAppend);
        assertDoesNotCacheSizeMeasuredBeforeWriterTrimsIt(false);
    }

    @Test
    public void testDoesNotCachePartitionsWithoutModificationTime() throws Exception {
        // a file system that reports no modification time for directories gives the cache no sign
        // of files created or deleted in a partition
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            ff.hasNoModificationTimes = true;
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (String partition : PARTITIONS) {
                Assert.assertEquals(partition, 1, ff.countWalks(partition));
            }
        });
    }

    @Test
    public void testDoesNotCacheRecentlyModifiedPartitions() throws Exception {
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            long oldestMtime = Long.MAX_VALUE;
            long youngestMtime = Long.MIN_VALUE;
            try (Path path = new Path()) {
                for (String partition : PARTITIONS) {
                    final long mtime = Files.getLastModified(tableDir(path, "x").concat(partition).$());
                    oldestMtime = Math.min(oldestMtime, mtime);
                    youngestMtime = Math.max(youngestMtime, mtime);
                }
            }

            // every partition directory changed within the racy window
            setCurrentMicros(oldestMtime * 1000L);
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (String partition : PARTITIONS) {
                Assert.assertEquals(partition, 1, ff.countWalks(partition));
            }

            // the window has passed for every partition directory
            setCurrentMicros((youngestMtime + TableDiskSizeCache.RACY_WINDOW_MILLIS) * 1000L);
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(1, ff.countWalks("2024-01-05"));
        });
    }

    @Test
    public void testDoesNotCacheTableDroppedWhileMeasured() throws Exception {
        final DropOnTxnOpenFilesFacade ff = new DropOnTxnOpenFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("unmeasured", false);
            createDailyTable("w", true);
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();

            // the query lists w, then the files facade drops w while the query opens its _txn:
            // the drop finds no entry to evict, and the query creates the entry after the drop
            ff.arm(token("w").getDirName(), "DROP TABLE w");
            try (
                    RecordCursorFactory factory = select("SELECT diskSize FROM table_storage() WHERE tableName = 'w'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                // the WAL table files stay until the purge, the query measures them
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
    public void testDropAndRecreateUnderSameDirectoryName() throws Exception {
        configOverrideMangleTableDirNames(false);
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("DROP TABLE x");
            execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v LONG, s VARCHAR, extra DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00.000000Z', 'a', 1, 'b', 1.5), ('2024-01-03T00:00:00.000000Z', 'a', 1, 'b', 2.5)");
            engine.releaseAllWriters();
            assertDiskSize("x");
            Assert.assertEquals(2, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
        });
    }

    @Test
    public void testEvictsDirectoryRetiredByRename() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            createDailyTable("w", true);
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            measureDiskSize("x");
            measureDiskSize("w");
            Assert.assertEquals(2, cache.getTableCount());

            // a WAL table keeps its directory, and so its cached partitions, across a rename
            final TableToken walToken = token("w");
            execute("RENAME TABLE w TO w2");
            Assert.assertEquals(walToken.getDirName(), token("w2").getDirName());
            Assert.assertEquals(PARTITIONS.length, cache.getPartitionCount(token("w2")));

            // a non-WAL table moves to a new directory, the old one must not stay cached
            final TableToken oldToken = token("x");
            execute("RENAME TABLE x TO x2");
            Assert.assertNotEquals(oldToken.getDirName(), token("x2").getDirName());
            Assert.assertEquals(1, cache.getTableCount());
            Assert.assertEquals(0, cache.getPartitionCount(oldToken));
            assertDiskSize("x2");
            Assert.assertEquals(2, cache.getTableCount());
        });
    }

    @Test
    public void testEvictsDroppedTables() throws Exception {
        assertMemoryLeak(() -> {
            // system tables and tables no query measures leave the cache with fewer tables than
            // the database, they must not keep dropped tables cached
            createSystemTables();
            createDailyTable("unmeasured", false);
            createDailyTable("x", false);
            createDailyTable("y", true);
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();

            measureDiskSize("x");
            measureDiskSize("y");
            Assert.assertEquals(2, cache.getTableCount());

            // the drop evicts the table, no query has to run first
            execute("DROP TABLE x");
            Assert.assertEquals(1, cache.getTableCount());
            execute("DROP TABLE y");
            Assert.assertEquals(0, cache.getTableCount());
            drainWalQueue();
            drainPurgeJob();
            // a full poll measures the one table left
            assertQuery("SELECT count() FROM table_storage() WHERE diskSize > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
            Assert.assertEquals(1, cache.getTableCount());
        });
    }

    @Test
    public void testExpiredEntriesPickUpInPlaceChanges() throws Exception {
        // The test needs a file to grow without changing the modification time of its
        // directory. POSIX file systems guarantee that; NTFS updates the copy of the file
        // size kept in the directory index on close, which may touch the directory.
        Assume.assumeFalse(Os.isWindows());
        setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 60_000);
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            final long now = System.currentTimeMillis() + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS;
            setCurrentMicros(now * 1000L);
            final long before = assertDiskSize("x");

            // Grow a column file of a sealed partition in place, like an external tool could.
            // Neither the directory modification time nor _txn changes.
            try (Path path = new Path()) {
                tableDir(path, "x").concat("2024-01-02").concat("v.d");
                Assert.assertTrue(Files.exists(path.$()));
                final long fd = Files.openRW(path.$());
                Assert.assertTrue(fd > -1);
                try {
                    Assert.assertTrue(Files.truncate(fd, Files.length(fd) + 4096));
                } finally {
                    Files.close(fd);
                }
            }
            Assert.assertEquals(before, measureDiskSize("x"));

            setCurrentMicros((now + 60_001) * 1000L);
            Assert.assertEquals(before + 4096, assertDiskSize("x"));
        });
    }

    @Test
    public void testKeepsCompositePartitionOnlyAfterFirstSightingSettles() throws Exception {
        // The first call that sees a composite partition cannot tell whether the writer still has the
        // reservation of a merge-append commit to give back, so the cache walks the partition until the
        // window passes. It keeps a plain partition from the first call on.
        Assume.assumeTrue("composite partitions need merge-append", isMergeAppend);
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(50)");
            drainWalQueue();
            // the late write makes 2024-01-02 composite
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02', 8_640_000_000L), x, rpad('a', 2_000, 'b') FROM long_sequence(10)");
            drainWalQueue();
            try (TableReader reader = engine.getReader("x")) {
                Assert.assertEquals(PARTITIONS.length, reader.getTxFile().getPartitionCount());
                for (int i = 0; i < PARTITIONS.length; i++) {
                    Assert.assertEquals(PARTITIONS[i], i == 1, reader.getTxFile().isPartitionComposite(i));
                }
            }
            setClockPastRacyWindow();
            Assert.assertEquals(0, engine.getTableDiskSizeCache().getTableCount());

            // the first call walks every partition
            assertDiskSize("x");
            for (String partition : PARTITIONS) {
                Assert.assertEquals(partition, 1, ff.countWalks(partition));
            }

            // the next call walks the composite partition again and, as always, the last one
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(1, ff.countWalks("2024-01-02"));
            Assert.assertEquals(0, ff.countWalks("2024-01-03"));
            Assert.assertEquals(0, ff.countWalks("2024-01-04"));
            Assert.assertEquals(1, ff.countWalks("2024-01-05"));

            // past the window the cache walks the composite partition once more and keeps its size
            setCurrentMicros(currentMicros + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS * 1000L);
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(1, ff.countWalks("2024-01-02"));
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-02"));
        });
    }

    @Test
    public void testKeepsSealedPartitionsAfterOutOfOrderCommits() throws Exception {
        // out-of-order commits rewrite partitions, which the cache sees through their directory
        // names, and must not make it re-walk the partitions they leave alone
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", true);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("INSERT INTO x VALUES ('2024-01-05T01:00:00.000000Z', 'z', 1, 'v')");
            drainWalQueue();
            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (int i = 0; i < PARTITIONS.length - 1; i++) {
                Assert.assertEquals(PARTITIONS[i], 0, ff.countWalks(PARTITIONS[i]));
            }

            execute("INSERT INTO x VALUES ('2024-01-02T01:00:00.000000Z', 'z', 1, 'v')");
            drainWalQueue();
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(0, ff.countWalks("2024-01-03"));
            Assert.assertEquals(0, ff.countWalks("2024-01-04"));
        });
    }

    @Test
    public void testKeepsPartitionBeforeLastAfterDropAndOutOfOrderRewrite() throws Exception {
        // A drop bumps the truncate version as an ATTACH does, and an out-of-order write moves a partition to a
        // new directory, but only an ATTACH puts the last partition in a directory no call has seen.
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("ALTER TABLE x DROP PARTITION LIST '2024-01-01'");
            execute("INSERT INTO x VALUES ('2024-01-02T12:30:00.000000Z', 'z', 1, 'abc')");
            engine.releaseAllWriters();
            // the test relies on the write moving 2024-01-02 to a new directory
            Assert.assertTrue(readTxn(txReader -> txReader.getPartitionNameTxn(0)) > -1);
            setClockPastRacyWindow();
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-03"));
            Assert.assertEquals(0, ff.countWalks("2024-01-04"));
        });
    }

    @Test
    public void testKeepsSealedPartitionsAfterRemovalOfOlderPartitions() throws Exception {
        // the drop of a partition that is not the last one, and TTL eviction, reopen nothing
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            assertDiskSize("x");

            execute("ALTER TABLE x DROP PARTITION LIST '2024-01-02'");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-01"));
            Assert.assertEquals(0, ff.countWalks("2024-01-03"));
            Assert.assertEquals(0, ff.countWalks("2024-01-04"));

            execute("ALTER TABLE x SET TTL 2 DAYS");
            // the TTL change bumps the metadata version, which re-walks every partition once
            assertDiskSize("x");
            // the new partition evicts 2024-01-01 and 2024-01-03
            execute("INSERT INTO x VALUES ('2024-01-06T01:00:00.000000Z', 'z', 1, 'v')");
            engine.releaseAllWriters();
            ff.walkedDirs.clear();
            assertDiskSize("x");
            Assert.assertEquals(0, ff.countWalks("2024-01-04"));
        });
    }

    @Test
    public void testNonPartitionedTable() throws Exception {
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 1_000_000L), x FROM long_sequence(1_000)");
            engine.releaseAllWriters();
            setClockPastRacyWindow();

            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            // the only partition is the last one
            Assert.assertEquals(1, ff.countWalks("default"));
        });
    }

    @Test
    public void testReadOnlyInstanceEvictsTablesDroppedByPrimary() throws Exception {
        assertMemoryLeak(() -> {
            createDailyTable("unmeasured", true);
            createDailyTable("x", true);
            final CairoConfiguration roConfiguration = new DefaultTestCairoConfiguration(root) {
                @Override
                public boolean getAllowTableRegistrySharedWrite() {
                    return false;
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
                try (
                        RecordCursorFactory factory = roEngine.select("SELECT diskSize FROM table_storage() WHERE tableName = 'x'", roContext);
                        RecordCursor cursor = factory.getCursor(roContext)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.getRecord().getLong(0) > 0);
                }
                final TableDiskSizeCache roCache = roEngine.getTableDiskSizeCache();
                Assert.assertEquals(1, roCache.getTableCount());

                // a read-only instance learns about the drop when it reloads the table registry
                execute("DROP TABLE x");
                Assert.assertEquals(1, roCache.getTableCount());
                roEngine.reloadTableNames();
                Assert.assertEquals(0, roCache.getTableCount());
            }
        });
    }

    @Test
    public void testReadOnlyInstanceForgetsTableRecreatedByPrimary() throws Exception {
        // A read-only instance learns about a drop only when it reloads the table registry. When the primary
        // has meanwhile created the table again, the directory name, which a non-WAL table does not tie to its
        // table id, still resolves, so the cache keeps the entry. The partitions of the new table can then match
        // the cached ones on name, _txn entry and directory modification time, while their files differ.
        assertMemoryLeak(() -> {
            final long modifiedTime = System.currentTimeMillis() - 60_000;
            createDailyTable("x", false);
            for (String partition : PARTITIONS) {
                setPartitionModifiedTime(partition, modifiedTime);
            }
            final CairoConfiguration roConfiguration = new DefaultTestCairoConfiguration(root) {
                @Override
                public boolean getAllowTableRegistrySharedWrite() {
                    return false;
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
                assertDiskSize(roEngine, roContext);
                final String dirName = token("x").getDirName();

                // Both instances share the process-wide file descriptor cache, which a separate process would not.
                // Files of the old table that the read-only instance still holds would serve the new table.
                roEngine.releaseInactive();
                execute("DROP TABLE x");
                execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), (x % 3)::SYMBOL, x, rpad(x::VARCHAR, 2_000, 'z') FROM long_sequence(50)");
                engine.releaseAllWriters();
                for (String partition : PARTITIONS) {
                    setPartitionModifiedTime(partition, modifiedTime);
                }
                // the test relies on the new table taking the directory name of the old one
                Assert.assertEquals(dirName, token("x").getDirName());

                roEngine.reloadTableNames();
                Assert.assertEquals(1, roEngine.getTableDiskSizeCache().getTableCount());
                assertDiskSize(roEngine, roContext);
            }
        });
    }

    @Test
    public void testReadOnlyInstanceStartsWindowOnTableRecreatedByPrimary() throws Exception {
        // The first call on a table that attached or dropped partitions cannot tell whether the writer has yet to
        // truncate the partition before the last one after an ATTACH, so the window starts for that partition. A
        // read-only instance that meets a table the primary created again under the same directory name holds the
        // truncate version of the old table, here the same as that of the new one.
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(() -> {
            createDailyTable("x", false);
            execute("ALTER TABLE x DROP PARTITION LIST '2024-01-01'");
            engine.releaseAllWriters();
            final long truncateVersion = readTxn(TxReader::getTruncateVersion);
            Assert.assertTrue(truncateVersion > 0);
            final CairoConfiguration roConfiguration = new DefaultTestCairoConfiguration(root) {
                @Override
                public boolean getAllowTableRegistrySharedWrite() {
                    return false;
                }

                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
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
                setClockPastRacyWindow();
                assertDiskSize(roEngine, roContext);
                final String dirName = token("x").getDirName();

                // Both instances share the process-wide file descriptor cache, which a separate process would not.
                roEngine.releaseInactive();
                execute("DROP TABLE x");
                createDailyTable("x", false);
                execute("ALTER TABLE x DROP PARTITION LIST '2024-01-01'");
                engine.releaseAllWriters();
                // the test relies on the new table taking the directory name and the truncate version of the old one
                Assert.assertEquals(dirName, token("x").getDirName());
                Assert.assertEquals(truncateVersion, (long) readTxn(TxReader::getTruncateVersion));

                roEngine.reloadTableNames();
                setClockPastRacyWindow();
                assertDiskSize(roEngine, roContext);
                ff.walkedDirs.clear();
                assertDiskSize(roEngine, roContext);
                Assert.assertEquals(1, ff.countWalks("2024-01-04"));
                Assert.assertEquals(0, ff.countWalks("2024-01-03"));
            }
        });
    }

    @Test
    public void testTtlChangeAppliesToCachedSizes() throws Exception {
        // a configuration reload changes the TTL of the sizes the cache already holds
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            final long now = System.currentTimeMillis() + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS;
            setCurrentMicros(now * 1000L);
            // the default TTL of 10 minutes keeps the sizes for at least 5 minutes
            assertDiskSize("x");

            // a shorter TTL expires the sizes measured under the longer one
            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 60_000);
            setCurrentMicros((now + 60_000) * 1000L);
            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (String partition : PARTITIONS) {
                Assert.assertEquals(partition, 1, ff.countWalks(partition));
            }

            // a longer TTL keeps the sizes measured under the shorter one
            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 600_000);
            setCurrentMicros((now + 180_000) * 1000L);
            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (int i = 0; i < PARTITIONS.length - 1; i++) {
                Assert.assertEquals(PARTITIONS[i], 0, ff.countWalks(PARTITIONS[i]));
            }
        });
    }

    @Test
    public void testZeroTtlDisablesCache() throws Exception {
        setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 0);
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            final String tableDirName = token("x").getDirName();

            for (int i = 0; i < 2; i++) {
                ff.walkedDirs.clear();
                assertDiskSize("x");
                // one walk of the whole table directory per measurement
                Assert.assertEquals(1, ff.walkedDirs.size());
                Assert.assertEquals(1, ff.countWalks(tableDirName));
            }
            Assert.assertEquals(0, engine.getTableDiskSizeCache().getTableCount());
        });
    }

    @Test
    public void testZeroTtlReleasesCachedSizes() throws Exception {
        final WalkRecordingFilesFacade ff = new WalkRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", false);
            setClockPastRacyWindow();
            final TableDiskSizeCache cache = engine.getTableDiskSizeCache();
            assertDiskSize("x");
            Assert.assertEquals(PARTITIONS.length, cache.getPartitionCount(token("x")));

            // a configuration reload disables the cache after queries filled it
            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 0);
            ff.walkedDirs.clear();
            assertDiskSize("x");
            // one walk of the whole table directory
            Assert.assertEquals(1, ff.walkedDirs.size());
            Assert.assertEquals(1, ff.countWalks(token("x").getDirName()));
            Assert.assertEquals(0, cache.getTableCount());

            // a reload that re-enables the cache lets it fill again
            setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 60_000);
            assertDiskSize("x");
            ff.walkedDirs.clear();
            assertDiskSize("x");
            for (int i = 0; i < PARTITIONS.length - 1; i++) {
                Assert.assertEquals(PARTITIONS[i], 0, ff.countWalks(PARTITIONS[i]));
            }
            Assert.assertEquals(PARTITIONS.length, cache.getPartitionCount(token("x")));
        });
    }

    private static void assertDetectsAttachOfNewerPartitionMeasuredMidway(
            boolean isWal,
            PrevLastPartition prevLastPartition,
            String... attachedPartitions
    ) throws Exception {
        assertDetectsAttachOfNewerPartitionMeasuredMidway(isWal, prevLastPartition, false, attachedPartitions);
    }

    // ATTACH of a partition newer than the last one commits _txn and only then truncates the column files of
    // the previous last partition, which the writer held open for appends, grown to an append page. A call
    // measures the table after the commit of the last attach and before that truncate, after a call that
    // read the same _txn and stopped before its walk, when isAfterStoppedCall is set.
    private static void assertDetectsAttachOfNewerPartitionMeasuredMidway(
            boolean isWal,
            PrevLastPartition prevLastPartition,
            boolean isAfterStoppedCall,
            String... attachedPartitions
    ) throws Exception {
        final AtomicReference<String> countedDir = new AtomicReference<>();
        final AtomicInteger countedWalks = new AtomicInteger();
        final InterleavingFilesFacade ff = new InterleavingFilesFacade() {
            @Override
            public long getDirSize(Path path) {
                final String dir = countedDir.get();
                if (dir != null && Utf8s.endsWithAscii(path, Files.SEPARATOR + dir)) {
                    countedWalks.incrementAndGet();
                }
                return super.getDirSize(path);
            }
        };
        assertMemoryLeak(ff, () -> {
            final String ddl = " (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL");
            execute("CREATE TABLE x" + ddl);
            execute("CREATE TABLE y" + ddl);
            // 10 rows in each of 2024-01-01 and 2024-01-02, and in each of 2024-01-06 to 2024-01-08
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(20)");
            execute("INSERT INTO y SELECT timestamp_sequence('2024-01-06', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(30)");
            final String partitionList = "'" + String.join("', '", attachedPartitions) + "'";
            execute("ALTER TABLE y DETACH PARTITION LIST " + partitionList);
            drainWalQueueIf(isWal);
            // Without the metadata copy of y, which x would refuse, the attach reads the column files.
            final java.nio.file.Path dbRoot = java.nio.file.Path.of(configuration.getDbRoot().toString());
            for (String partition : attachedPartitions) {
                final java.nio.file.Path attachable = dbRoot.resolve(token("x").getDirName())
                        .resolve(partition + configuration.getAttachPartitionSuffix());
                java.nio.file.Files.move(
                        dbRoot.resolve(token("y").getDirName()).resolve(partition + TableUtils.DETACHED_DIR_MARKER),
                        attachable
                );
                for (String file : new String[]{TableUtils.META_FILE_NAME, TableUtils.COLUMN_VERSION_FILE_NAME, TableUtils.TXN_FILE_NAME}) {
                    java.nio.file.Files.deleteIfExists(attachable.resolve(file));
                }
            }
            switch (prevLastPartition) {
                case MEASURED_AS_LAST -> {
                    // the writer keeps 2024-01-02, the last partition, open with its column files grown
                    execute("INSERT INTO x VALUES ('2024-01-02T23:00:00.000000Z', 100, 'b')");
                    drainWalQueueIf(isWal);
                    setClockPastRacyWindow();
                    assertDiskSize("x");
                }
                case MEASURED_AS_LAST_AFTER_DROP, STALE_AFTER_DROP -> {
                    // The cache keeps 2024-01-02 while 2024-01-03 is the last partition. The drop makes 2024-01-02 the
                    // last one again, with its _txn entry unchanged, and the writer reopens it, growing its column files.
                    execute("INSERT INTO x VALUES ('2024-01-03T01:00:00.000000Z', 100, 'b')");
                    drainWalQueueIf(isWal);
                    setClockPastRacyWindow();
                    assertDiskSize("x");
                    if (prevLastPartition == PrevLastPartition.MEASURED_AS_LAST_AFTER_DROP) {
                        execute("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
                        drainWalQueueIf(isWal);
                        setClockPastRacyWindow();
                        assertDiskSize("x");
                    } else {
                        try (
                                SqlExecutionContext staleContext = TestUtils.createSqlExecutionCtx(engine);
                                RecordCursorFactory factory = engine.select("SELECT rowCount, diskSize FROM table_storage() WHERE tableName = 'x'", staleContext);
                                RecordCursor cursor = factory.getCursor(staleContext)
                        ) {
                            Assert.assertTrue(cursor.hasNext());
                            // the row count loads the _txn snapshot that the disk size measures later
                            Assert.assertEquals(21, cursor.getRecord().getLong(0));
                            execute("ALTER TABLE x DROP PARTITION LIST '2024-01-03'");
                            drainWalQueueIf(isWal);
                            setClockPastRacyWindow();
                            assertDiskSize("x");
                            final long expected;
                            try (Path path = new Path()) {
                                expected = Files.getDirSize(tableDir(path, "x"));
                            }
                            // the call measures the table with the snapshot from before the drop
                            Assert.assertEquals(expected, cursor.getRecord().getLong(1));
                        }
                        // the attach comes once the window of the stale call has passed
                        setCurrentMicros(currentMicros + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS * 1000L);
                    }
                }
                case REWRITTEN -> {
                    setClockPastRacyWindow();
                    assertDiskSize("x");
                    // A row inside the last partition moves 2024-01-02 to a new directory, which the writer keeps
                    // open with its column files grown. No call measures that directory before the attach.
                    execute("INSERT INTO x VALUES ('2024-01-02T01:00:00.000000Z', 100, 'b')");
                    drainWalQueueIf(isWal);
                    setClockPastRacyWindow();
                    Assert.assertTrue(readTxn(txReader -> txReader.getPartitionNameTxn(1)) > -1);
                }
                case UNMEASURED -> {
                    execute("INSERT INTO x VALUES ('2024-01-02T23:00:00.000000Z', 100, 'b')");
                    drainWalQueueIf(isWal);
                    setClockPastRacyWindow();
                    Assert.assertEquals(0, engine.getTableDiskSizeCache().getTableCount());
                }
            }

            final int partitionCount = 2 + attachedPartitions.length;
            final AtomicLong sizeBeforeTruncate = new AtomicLong(-1);
            final AtomicBoolean hasStoppedCall = new AtomicBoolean(!isAfterStoppedCall);
            ff.onTruncate(() -> {
                if (readTxn(TxReader::getPartitionCount) < partitionCount) {
                    // the last attach has not committed _txn yet
                    return;
                }
                sizeBeforeTruncate.accumulateAndGet(partitionSize(partitionBeforeLastDirName()), Math::max);
                if (!hasStoppedCall.getAndSet(true)) {
                    // The call stops after it reads _txn, before its walk reaches any partition: here it cannot
                    // list the table directory, out of file descriptors. A cancelled query stops the same way.
                    ff.failListing(Files.SEPARATOR + token("x").getDirName());
                    try {
                        measureDiskSizeOnThisThread("x");
                        Assert.fail("the call did not stop");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "findFirst failed");
                    }
                    // the test relies on the call recording every partition of the snapshot before it stops
                    Assert.assertEquals(partitionCount, engine.getTableDiskSizeCache().getPartitionCount(token("x")));
                }
                measureDiskSizeOnThisThread("x");
            });
            execute("ALTER TABLE x ATTACH PARTITION LIST " + partitionList);
            drainWalQueueIf(isWal);
            ff.assertFired();
            ff.onTruncate(null);
            Assert.assertEquals(partitionCount, (int) readTxn(TxReader::getPartitionCount));
            final String truncatedDir = partitionBeforeLastDirName();
            // the test relies on a call measuring the partition before the attach truncated it
            Assert.assertTrue(partitionSize(truncatedDir) < sizeBeforeTruncate.get());
            assertDiskSize("x");

            // the cache keeps the size again once the window has passed
            setCurrentMicros(currentMicros + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS * 1000L);
            assertDiskSize("x");
            countedDir.set(truncatedDir);
            assertDiskSize("x");
            Assert.assertEquals(0, countedWalks.get());
        });
    }

    // Measures the table while the writer removes its last partition, with a hook between the
    // read of _txn and the walk of 2024-01-04, then adds a partition, which seals 2024-01-04 again
    // before any call sees it as the last partition.
    private static void assertDetectsLastPartitionRemovalMeasuredMidway(
            boolean isWal,
            TestUtils.LeakProneCode removeLastPartition,
            String newPartition
    ) throws Exception {
        final InterleavingFilesFacade ff = new InterleavingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createDailyTable("x", isWal);
            setClockPastRacyWindow();

            ff.onDirSize(Files.SEPARATOR + "2024-01-04", removeLastPartition);
            measureDiskSize("x");
            ff.assertFired();

            execute("INSERT INTO x VALUES ('" + newPartition + "T01:00:00.000000Z', 'z', 1, 'v')");
            if (isWal) {
                drainWalQueue();
            }
            engine.releaseAllWriters();
            assertDiskSize("x");
        });
    }

    // Asserts that table_storage() of the given instance reports the size of a fresh walk of the directory of x.
    private static void assertDiskSize(CairoEngine cairoEngine, SqlExecutionContext context) throws SqlException {
        final long expected;
        try (Path path = new Path()) {
            expected = Files.getDirSize(tableDir(path, "x"));
        }
        try (
                RecordCursorFactory factory = cairoEngine.select("SELECT diskSize FROM table_storage() WHERE tableName = 'x'", context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(expected, cursor.getRecord().getLong(0));
            Assert.assertFalse(cursor.hasNext());
        }
    }

    // Asserts that table_storage() reports the size of a fresh walk of the table directory.
    private static long assertDiskSize(String tableName) throws SqlException {
        final long expected;
        try (Path path = new Path()) {
            expected = Files.getDirSize(tableDir(path, tableName));
        }
        Assert.assertEquals(expected, measureDiskSize(tableName));
        return expected;
    }

    // A merge-append commit reserves file space for every row it may write, commits _txn and only
    // then gives back what it did not write: a call in between measures files about to shrink.
    // The call is either the first one that sees the table, or one that finds the partition's _txn
    // entry changed.
    private static void assertDoesNotCacheSizeMeasuredBeforeWriterTrimsIt(boolean isFirstSighting) throws Exception {
        final InterleavingFilesFacade ff = new InterleavingFilesFacade();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, rpad('a', 4_000, 'b') FROM long_sequence(50)");
            drainWalQueue();
            // the first late write makes 2024-01-02 composite and leaves its files open in the writer
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02', 8_640_000_000L), x, rpad('c', 4_000, 'd') FROM long_sequence(10)");
            drainWalQueue();
            setClockPastRacyWindow();
            if (!isFirstSighting) {
                assertDiskSize("x");
            }
            Assert.assertEquals(isFirstSighting ? 0 : 1, engine.getTableDiskSizeCache().getTableCount());

            // replaces the 10 rows of 2024-01-02 and adds 10: the commit reserves room for 30 rows and writes 20
            execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02', 4_320_000_000L), x, rpad('e', 4_000, 'f') FROM long_sequence(20)");
            final AtomicLong sizeBeforeTrim = new AtomicLong(-1);
            ff.onTruncate(() -> {
                try (TableReader reader = engine.getReader("x")) {
                    if (reader.getTxFile().getPartitionSize(1) != 20) {
                        // the commit has not landed in _txn yet
                        return;
                    }
                }
                try (Path path = new Path()) {
                    sizeBeforeTrim.accumulateAndGet(Files.getDirSize(tableDir(path, "x")), Math::max);
                }
                measureDiskSizeOnThisThread("x");
            });
            drainWalQueue();
            ff.assertFired();
            ff.onTruncate(null);

            final long size;
            try (Path path = new Path()) {
                size = Files.getDirSize(tableDir(path, "x"));
            }
            Assert.assertTrue(
                    "the writer trimmed nothing after the commit [before=" + sizeBeforeTrim.get() + ", after=" + size + ']',
                    sizeBeforeTrim.get() > size
            );
            assertDiskSize("x");
        });
    }

    private static void createDailyTable(String tableName, boolean isWal) throws SqlException {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, sym SYMBOL, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        // 50 rows 2.4 hours apart fill the five partitions in PARTITIONS
        execute("INSERT INTO " + tableName + " SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), (x % 3)::SYMBOL, x, x::VARCHAR FROM long_sequence(50)");
        if (isWal) {
            drainWalQueue();
        }
        engine.releaseAllWriters();
    }

    // Creates a non-WAL table without symbol columns that holds the partitions in PARTITIONS, so
    // that updateTxn() can rewrite its _txn file.
    private static void createPlainDailyTable(String tableName) throws SqlException {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, v LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO " + tableName + " SELECT timestamp_sequence('2024-01-01', 8_640_000_000L), x, x::VARCHAR FROM long_sequence(50)");
        engine.releaseAllWriters();
    }

    // Creates two system tables: the engine counts them as tables, but table_storage() never lists
    // them, so the cache never holds them.
    private static void createSystemTables() throws SqlException {
        for (int i = 0; i < 2; i++) {
            final String tableName = configuration.getSystemTableNamePrefix() + "t" + i;
            execute("CREATE TABLE '" + tableName + "' (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            Assert.assertTrue(token(tableName).isSystem());
        }
    }

    private static Path deltaDir(Path path, String tableName, String partition) {
        return tableDir(path, tableName).concat(partition).concat(TableUtils.DELTA_DIR_NAME);
    }

    private static void drainWalQueueIf(boolean isWal) {
        if (isWal) {
            drainWalQueue();
        }
    }

    // Executes a statement with an execution context of the calling thread.
    private static void executeOnThisThread(String sql) throws SqlException {
        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
            engine.execute(sql, executionContext);
        }
    }

    // Runs a statement until no concurrent query holds the metadata of the table: until then,
    // non-WAL DDL fails to lock the table.
    private static void executeRetryingBusy(String sql) throws SqlException {
        for (int attempt = 0; ; attempt++) {
            try {
                execute(sql);
                return;
            } catch (CairoException e) {
                final CharSequence message = e.getFlyweightMessage();
                if (attempt > 100_000 || !(Chars.contains(message, "could not lock") || Chars.contains(message, "busy"))) {
                    throw e;
                }
                Os.pause();
            }
        }
    }

    // Grows a file in place, creating it and its directory first when they do not exist.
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
        try (
                RecordCursorFactory factory = engine.select("SELECT diskSize FROM table_storage() WHERE tableName = '" + tableName + "'", executionContext);
                RecordCursor cursor = factory.getCursor(executionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            final long diskSize = cursor.getRecord().getLong(0);
            Assert.assertFalse(cursor.hasNext());
            return diskSize;
        }
    }

    // Measures the table with an execution context of the calling thread.
    private static void measureDiskSizeOnThisThread(String tableName) throws SqlException {
        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
            measureDiskSize(tableName, executionContext);
        }
    }

    // Returns the directory name of the partition before the last one in the committed _txn of x.
    private static String partitionBeforeLastDirName() {
        return readTxn(txReader -> {
            final int index = txReader.getPartitionCount() - 2;
            final StringSink name = new StringSink();
            TableUtils.setSinkForNativePartition(
                    name,
                    ColumnType.TIMESTAMP,
                    PartitionBy.DAY,
                    txReader.getPartitionTimestampByIndex(index),
                    txReader.getPartitionNameTxn(index)
            );
            return name.toString();
        });
    }

    private static boolean partitionFileExists(String partition, String fileName) {
        try (Path path = new Path()) {
            return Files.exists(tableDir(path, "x").concat(partition).concat(fileName).$());
        }
    }

    private static long partitionSize(String partition) {
        try (Path path = new Path()) {
            return Files.getDirSize(tableDir(path, "x").concat(partition));
        }
    }

    // Reads a value of the committed _txn of x.
    private static <T> T readTxn(Function<TxReader, T> getter) {
        try (
                Path path = new Path();
                TxReader txReader = new TxReader(configuration.getFilesFacade())
        ) {
            TableUtils.setTxReaderPath(txReader, tableDir(path, "x"), ColumnType.TIMESTAMP, PartitionBy.DAY);
            TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
            return getter.apply(txReader);
        }
    }

    // Moves the test clock far enough ahead of every directory written so far to let the cache keep them.
    private static void setClockPastRacyWindow() {
        setCurrentMicros((System.currentTimeMillis() + 2 * TableDiskSizeCache.RACY_WINDOW_MILLIS) * 1000L);
    }

    // Files.setLastModified() cannot open a directory on Windows, java.io.File can.
    private static void setPartitionModifiedTime(String partition, long millis) {
        try (Path path = new Path()) {
            Assert.assertTrue(new File(tableDir(path, "x").concat(partition).toString()).setLastModified(millis));
        }
    }

    private static Path tableDir(Path path, String tableName) {
        return path.of(configuration.getDbRoot()).concat(token(tableName).getDirName());
    }

    private static TableToken token(String tableName) {
        return engine.verifyTableName(tableName);
    }

    // Commits a change to the _txn file of a table that no writer holds open.
    private static void updateTxn(String tableName, Consumer<TxWriter> update) {
        try (
                Path path = new Path();
                TxWriter writer = new TxWriter(configuration.getFilesFacade(), configuration)
        ) {
            writer.ofRW(tableDir(path, tableName).concat(TableUtils.TXN_FILE_NAME).$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            update.accept(writer);
            writer.finishPartitionSizeUpdate();
            writer.commit(new ObjList<>());
        }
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

    // Runs an action on another thread at a chosen file operation of the measured table and waits
    // for it: on the walk of a directory, or on the first read of a file. It can also fail the next
    // listing of a directory.
    private static class InterleavingFilesFacade extends TestFilesFacadeImpl {
        private volatile TestUtils.LeakProneCode action;
        private volatile String dirSizeSuffix;
        private volatile Throwable error;
        private volatile String failedListingSuffix;
        private volatile boolean hasFired;
        private volatile long readFd = -1;
        private volatile String readSuffix;
        private volatile TestUtils.LeakProneCode truncateAction;

        @Override
        public long findFirst(LPSZ path) {
            final String suffix = failedListingSuffix;
            if (suffix != null && Utf8s.endsWithAscii(path, suffix)) {
                failedListingSuffix = null;
                // what FilesFacadeImpl throws when it cannot open the directory, here for EMFILE
                throw CairoException.critical(24).put("findFirst failed on ").put(path);
            }
            return super.findFirst(path);
        }

        @Override
        public long getDirSize(Path path) {
            final String suffix = dirSizeSuffix;
            if (suffix != null && Utf8s.endsWithAscii(path, suffix)) {
                dirSizeSuffix = null;
                fire();
            }
            return super.getDirSize(path);
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            final String suffix = readSuffix;
            if (suffix != null && fd > -1 && Utf8s.endsWithAscii(name, suffix)) {
                readSuffix = null;
                readFd = fd;
            }
            return fd;
        }

        @Override
        public long read(long fd, long buf, long len, long offset) {
            if (fd == readFd) {
                readFd = -1;
                fire();
            }
            return super.read(fd, buf, len, offset);
        }

        @Override
        public boolean truncate(long fd, long size) {
            final TestUtils.LeakProneCode truncateAction = this.truncateAction;
            if (truncateAction != null) {
                // not while the action runs: it may truncate files itself
                this.truncateAction = null;
                action = truncateAction;
                fire();
                this.truncateAction = truncateAction;
            }
            return super.truncate(fd, size);
        }

        private void assertFired() {
            Assert.assertTrue(hasFired);
            if (error != null) {
                throw new AssertionError(error);
            }
        }

        private void failListing(String dirSuffix) {
            this.failedListingSuffix = dirSuffix;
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

        private void onDirSize(String dirSuffix, TestUtils.LeakProneCode action) {
            this.action = action;
            this.dirSizeSuffix = dirSuffix;
        }

        private void onRead(String fileSuffix, TestUtils.LeakProneCode action) {
            this.action = action;
            this.readSuffix = fileSuffix;
        }

        // runs the action before every truncate, until a call with null
        private void onTruncate(TestUtils.LeakProneCode action) {
            this.truncateAction = action;
        }
    }

    // How the cache last saw the partition that an ATTACH of a newer partition truncates after its commit.
    private enum PrevLastPartition {
        // a call measured it as the last partition
        MEASURED_AS_LAST,
        // a call measured it sealed, a drop of the newer partition made it the last one again, and a call measured
        // it as the last one
        MEASURED_AS_LAST_AFTER_DROP,
        // an out-of-order write moved it to a new directory, which no call measured
        REWRITTEN,
        // as MEASURED_AS_LAST_AFTER_DROP, but a call that read _txn before the drop measured the table last
        STALE_AFTER_DROP,
        // no call measured the table
        UNMEASURED
    }

    private static class WalkRecordingFilesFacade extends TestFilesFacadeImpl {
        private final ObjList<String> walkedDirs = new ObjList<>();
        // counts the reads of the modification time of _delta directories
        private int deltaStatCount;
        private boolean hasNoModificationTimes;

        @Override
        public long getDirSize(Path path) {
            walkedDirs.add(path.toString());
            return super.getDirSize(path);
        }

        @Override
        public long getLastModified(LPSZ path) {
            if (Utf8s.endsWithAscii(path, Files.SEPARATOR + TableUtils.DELTA_DIR_NAME)) {
                deltaStatCount++;
            }
            if (hasNoModificationTimes) {
                return -1;
            }
            return super.getLastModified(path);
        }

        // counts the walks of directories whose name starts with the given prefix
        private int countWalks(String dirNamePrefix) {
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
}
