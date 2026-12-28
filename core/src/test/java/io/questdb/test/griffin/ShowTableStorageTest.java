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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableFlagResolver;
import io.questdb.cairo.TableNameRegistry;
import io.questdb.cairo.TableNameRegistryRW;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public class ShowTableStorageTest extends AbstractCairoTest {

    @Test
    public void testAllPartitionsStorageForMultipleTablesPartitionByHour() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades_1(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp) PARTITION BY HOUR;");
            execute("create table trades_2(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp) PARTITION BY HOUR;");
            execute(
                    """
                            INSERT INTO trades_1
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);"""
            );
            execute(
                    """
                            INSERT INTO trades_2
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);"""
            );
            drainWalQueue();
            engine.releaseAllWriters();
            final CharSequence size1 = Long.toString(getDirSize("trades_1"));
            final CharSequence size2 = Long.toString(getDirSize("trades_2"));
            assertQuery("select * from table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n" +
                            "trades_2\tfalse\tHOUR\t4\t4\t" + size1 + "\n" +
                            "trades_1\tfalse\tHOUR\t4\t4\t" + size2 + "\n");
        });
    }

    @Test
    public void testAllPartitionsStorageForMultipleTablesWithNoPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades_1(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp);");
            execute("create table trades_2(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp);");
            execute(
                    """
                            INSERT INTO trades_1
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);"""
            );
            execute(
                    """
                            INSERT INTO trades_2
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);"""
            );
            drainWalQueue();
            engine.releaseAllWriters();
            final CharSequence size1 = Long.toString(getDirSize("trades_1"));
            final CharSequence size2 = Long.toString(getDirSize("trades_2"));
            assertQuery("select * from table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n" +
                            "trades_2\tfalse\tNONE\t1\t4\t" + size1 + "\n" +
                            "trades_1\tfalse\tNONE\t1\t4\t" + size2 + "\n");
        });
    }

    @Test
    public void testAllPartitionsStorageForSingleTablePartitionByHour() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades_1(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp) PARTITION BY HOUR;");
            execute(
                    """
                            INSERT INTO trades_1
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);
                            """
            );
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllWriters();
            final CharSequence size = Long.toString(getDirSize("trades_1"));
            assertQuery("select * from table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n" +
                            "trades_1\tfalse\tHOUR\t4\t4\t" + size + "\n");
        });
    }

    @Test
    public void testAllPartitionsStorageForSingleTableWithNoPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades_1(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp);");
            execute(
                    """
                            INSERT INTO trades_1
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);"""
            );
            drainWalQueue();
            engine.releaseAllWriters();
            final CharSequence size = Long.toString(getDirSize("trades_1"));
            assertQuery("select * from table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n" +
                            "trades_1\tfalse\tNONE\t1\t4\t" + size + "\n");
        });
    }

    @Test
    public void testCancelledDiskSizeNotSwallowedWhenTableDropped() throws Exception {
        final FileStepHookFilesFacade ff = new FileStepHookFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", true);
            final AtomicBoolean isCancelled = new AtomicBoolean();
            ff.onFindFirst(Files.SEPARATOR + engine.verifyTableName("x").getDirName(), () -> {
                executeOnOtherThread("DROP TABLE x");
                isCancelled.set(true);
            });
            try (
                    SqlExecutionContextImpl executionContext = TestUtils.createSqlExecutionCtx(engine, 1);
                    RecordCursorFactory factory = engine.select("SELECT diskSize FROM table_storage() WHERE tableName = 'x'", executionContext)
            ) {
                executionContext.with(new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER) {
                    @Override
                    public void statefulThrowExceptionIfTripped() {
                        if (isCancelled.get()) {
                            throw CairoException.queryCancelled();
                        }
                    }
                });
                try (RecordCursor cursor = factory.getCursor(executionContext)) {
                    try {
                        // LEGACY triggers diskSize read on getLong(0); BATCH materializes it eagerly on hasNext()
                        Assert.assertTrue(cursor.hasNext());
                        cursor.getRecord().getLong(0);
                        Assert.fail("cancelled diskSize read must not be swallowed");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    }
                }
            }
            Assert.assertTrue(ff.hasFired());
            Assert.assertNull(engine.getTableTokenIfExists("x"));
        });
    }

    @Test
    public void testCountExcludesSystemTables() throws Exception {
        assertMemoryLeak(() -> {
            createTable("x", false);
            createTable(configuration.getSystemTableNamePrefix() + "x", false);
            // size() of the cursor matches the rows it returns, so count() and LIMIT -N skip system tables too
            assertQuery("SELECT count() FROM table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
            assertQuery("SELECT tableName FROM table_storage() LIMIT -1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\nx\n");
        });
    }

    @Test
    public void testCursorPausedAfterRowCountDoesNotHoldTxnOpen() throws Exception {
        final OpenHandleAssertingFilesFacade ff = new OpenHandleAssertingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            try (
                    RecordCursorFactory factory = select("SELECT rowCount FROM table_storage() WHERE tableName = 'x'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(3L, cursor.getRecord().getLong(0));
                // While the cursor is still open after reading rowCount, no handle inside x~ may remain open.
                executeOnOtherThread("RENAME TABLE x TO y");
                executeOnOtherThread("DROP TABLE y");
                Assert.assertFalse(cursor.hasNext());
            }
            Assert.assertNull(engine.getTableTokenIfExists("x"));
            Assert.assertNull(engine.getTableTokenIfExists("y"));

            createTable("x", false);
            final long expectedDiskSize = getDirSize("x");
            try (
                    RecordCursorFactory factory = select("SELECT diskSize FROM table_storage() WHERE tableName = 'x'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(expectedDiskSize, cursor.getRecord().getLong(0));
                executeOnOtherThread("RENAME TABLE x TO y");
                executeOnOtherThread("DROP TABLE y");
                Assert.assertFalse(cursor.hasNext());
            }
            Assert.assertNull(engine.getTableTokenIfExists("x"));
            Assert.assertNull(engine.getTableTokenIfExists("y"));
        });
    }

    @Test
    public void testDiskSizeOfTableWithDeltaDataOpensNoReader() throws Exception {
        // The row and partition counts of a table that holds Delta data come from a table reader,
        // which a query that reads neither must not open.
        assertMemoryLeak(() -> {
            createTable("x", false);
            markDeltaData("x");

            assertQuery("SELECT tableName, rowCount, partitionCount FROM table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\trowCount\tpartitionCount\nx\t3\t3\n");
            Assert.assertEquals(1, countPooledReaders("x"));
            engine.releaseAllReaders();
            Assert.assertEquals(0, countPooledReaders("x"));

            final long expectedDiskSize = getDirSize("x");
            assertQuery("SELECT tableName, walEnabled, partitionBy, diskSize FROM table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\twalEnabled\tpartitionBy\tdiskSize\nx\tfalse\tDAY\t" + expectedDiskSize + "\n");
            Assert.assertEquals(0, countPooledReaders("x"));

            // the counts load after the disk size within one row
            assertQuery("SELECT diskSize, rowCount, partitionCount FROM table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("diskSize\trowCount\tpartitionCount\n" + expectedDiskSize + "\t3\t3\n");
            Assert.assertEquals(1, countPooledReaders("x"));
        });
    }

    @Test
    public void testFetchNonExistingColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades_1(timestamp TIMESTAMP, " +
                    "id SYMBOL , price INT)TIMESTAMP(timestamp) PARTITION BY HOUR;");
            execute(
                    """
                            INSERT INTO trades_1
                            VALUES
                                ('2021-10-05T11:31:35.878Z', 's1', 245),
                                ('2021-10-05T12:31:35.878Z', 's2', 245),
                                ('2021-10-05T13:31:35.878Z', 's3', 250),
                                ('2021-10-05T14:31:35.878Z', 's4', 250);
                            """
            );
            drainWalQueue();
            engine.releaseAllWriters();
            assertQuery("select *, size_pretty(hello) from table_storage()")
                    .fails(22, "Invalid column: hello");
        });
    }

    @Test
    public void testFilterOnDiskSizeKeepsRowOfTableDroppedBeforeReaderOpens() throws Exception {
        // The filter reads the disk size of the WAL table x, which holds Delta data. The projection then reads the
        // counts, which open a table reader, and a DROP of x completes first: the row keeps the size the filter read.
        final ReaderFaultFilesFacade ff = new ReaderFaultFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", true);
            markDeltaData("x");
            final long diskSize = getDirSize("x");
            ff.failNextReaderOpen(
                    sqlExecutionContext.getTableToken("x").getDirName(),
                    () -> executeOnOtherThread("DROP TABLE x")
            );
            assertRowsReadTwice(
                    "SELECT * FROM table_storage() WHERE diskSize > 0",
                    "tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n"
                            + "x\ttrue\tDAY\tnull\tnull\t" + diskSize + "\n"
                            + "x\ttrue\tDAY\tnull\tnull\t" + diskSize + "\n"
            );
            Assert.assertNull(engine.getTableTokenIfExists("x"));
        });
    }

    @Test
    public void testFilterOnPartitionByKeepsRowOfTableDroppedMidRow() throws Exception {
        assertFilteredRowOfVanishingTable("DROP TABLE x");
    }

    @Test
    public void testFilterOnPartitionByKeepsRowOfTableRenamedMidRow() throws Exception {
        assertFilteredRowOfVanishingTable("RENAME TABLE x TO y");
    }

    @Test
    public void testFilterOnTableNameWalksOnlyMatchingTable() throws Exception {
        final DirListingRecordingFilesFacade ff = new DirListingRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            createTable("y", false);
            final String expected = "tableName\tdiskSize\nx\t" + getDirSize("x") + "\n";
            ff.listedDirs.clear();
            assertQuery("SELECT tableName, diskSize FROM table_storage() WHERE tableName = 'x'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
            Assert.assertTrue(ff.listedDirs.size() > 0);
            final String yDir = Files.SEPARATOR + engine.verifyTableName("y").getDirName();
            for (int i = 0, n = ff.listedDirs.size(); i < n; i++) {
                final String dir = ff.listedDirs.getQuick(i);
                Assert.assertFalse(dir, dir.endsWith(yDir) || dir.contains(yDir + Files.SEPARATOR));
            }
        });
    }

    @Test
    public void testLiveViewListed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            // CREATE LIVE VIEW registers the name in a separate step after it creates the files,
            // and the listing shows the live view once that step completes
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS
                    SELECT sym, val, ts, sum(val) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS cum
                    FROM base
                    """);
            assertQuery("SELECT tableName, walEnabled, partitionBy, partitionCount, rowCount FROM table_storage() WHERE tableName = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount
                            lv\ttrue\tHOUR\t0\t0
                            """);
        });
    }

    @Test
    public void testNonWalDdlBusyWhileReadingTxnAndDiskSize() throws Exception {
        final FileStepHookFilesFacade ff = new FileStepHookFilesFacade();
        // a stopped clock never closes the racy window, so the cache keeps no partition size and every step's
        // file op runs however long a hook stalls
        setCurrentMicros(System.currentTimeMillis() * 1000L);
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            final String dirName = engine.verifyTableName("x").getDirName();
            final long expectedDiskSize = getDirSize("x");
            // Warm tableMetadataPool so openRO on _txn hits TableStorageRecord's TxReader, not pool initialization.
            assertQuery("SELECT partitionBy FROM table_storage() WHERE tableName = 'x'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("partitionBy\nDAY\n");

            final Runnable assertDdlBusy = () -> {
                assertDdlFailsBusy("RENAME TABLE x TO y");
                Assert.assertNotNull(engine.getTableTokenIfExists("x"));
                Assert.assertNull(engine.getTableTokenIfExists("y"));
                assertDdlFailsBusy("DROP TABLE x");
                Assert.assertNotNull(engine.getTableTokenIfExists("x"));
            };

            final String[] steps = {
                    "open _txn",
                    "table listing",
                    "partition mtime read",
                    "partition dir size walk",
                    "uncached table dir size walk"
            };
            final Runnable[] armers = {
                    () -> ff.onOpenRO(Files.SEPARATOR + dirName + Files.SEPARATOR + TableUtils.TXN_FILE_NAME, assertDdlBusy),
                    () -> ff.onFindFirst(Files.SEPARATOR + dirName, assertDdlBusy),
                    () -> ff.onLastModified(Files.SEPARATOR + "2024-01-01", assertDdlBusy),
                    () -> ff.onDirSize(Files.SEPARATOR + "2024-01-01", assertDdlBusy),
                    () -> {
                        setProperty(PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL, 0);
                        ff.onDirSize(Files.SEPARATOR + dirName, assertDdlBusy);
                    }
            };

            for (int i = 0; i < steps.length; i++) {
                armers[i].run();
                assertQuery("SELECT diskSize FROM table_storage() WHERE tableName = 'x'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("diskSize\n" + expectedDiskSize + "\n");
                Assert.assertTrue("hook did not fire for step: " + steps[i], ff.hasFired());
            }
            assertQuery("SELECT count() FROM x").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
        });
    }

    @Test
    public void testProjectionWithoutDiskSizeDoesNotListDirectories() throws Exception {
        final DirListingRecordingFilesFacade ff = new DirListingRecordingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            createTable("y", true);
            ff.listedDirs.clear();
            assertQuery("SELECT tableName, walEnabled, partitionBy, partitionCount, rowCount FROM table_storage() ORDER BY tableName")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount
                            x\tfalse\tDAY\t3\t3
                            y\ttrue\tDAY\t3\t3
                            """);
            Assert.assertEquals(0, ff.listedDirs.size());
            Assert.assertEquals(0, engine.getTableDiskSizeCache().getTableCount());
        });
    }

    @Test
    public void testReaderFailureOfLiveTableWithDeltaDataFailsQuery() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        // the reader of the live table does not open: the failure says nothing about a DROP or
        // RENAME, so the query fails instead of hiding the table behind NULLs
        assertRowWhenReaderOpenFails(false);
    }

    @Test
    public void testTxnCountsConsistentWhileCommitting() throws Exception {
        // rowCount and partitionCount come from a consistent _txn snapshot. A read of _txn that a commit
        // overlaps is repeated, not reported torn.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            engine.releaseAllWriters();
            final AtomicBoolean isStopped = new AtomicBoolean();
            final AtomicLong commits = new AtomicLong();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final CountDownLatch started = new CountDownLatch(1);
            final Thread writerThread = new Thread(() -> {
                try (TableWriter writer = getWriter("x")) {
                    long timestamp = MicrosTimestampDriver.floor("2024-01-01T00:00:00.000001Z");
                    started.countDown();
                    while (!isStopped.get()) {
                        final TableWriter.Row row = writer.newRow(timestamp++);
                        row.putLong(1, timestamp);
                        row.append();
                        writer.commit();
                        commits.incrementAndGet();
                    }
                } catch (Throwable th) {
                    error.set(th);
                } finally {
                    started.countDown();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    Path.clearThreadLocals();
                }
            });
            writerThread.start();
            long badReads = 0;
            long commitsDuringReads;
            try {
                started.await();
                final long commitsBefore = commits.get();
                try (RecordCursorFactory factory = select("SELECT rowCount, partitionCount FROM table_storage() WHERE tableName = 'x'")) {
                    // every commit appends to the one partition, so rowCount never goes down
                    long previousRowCount = 1;
                    for (int i = 0; i < 5_000; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            final long rowCount = cursor.getRecord().getLong(0);
                            if (cursor.getRecord().getLong(1) != 1 || rowCount < previousRowCount) {
                                badReads++;
                            } else {
                                previousRowCount = rowCount;
                            }
                        }
                    }
                }
                commitsDuringReads = commits.get() - commitsBefore;
            } finally {
                isStopped.set(true);
                writerThread.join();
            }
            if (error.get() != null) {
                throw new AssertionError("the writer failed", error.get());
            }
            // the test relies on the writer committing while the reads run
            Assert.assertTrue(commitsDuringReads > 0);
            Assert.assertEquals(0, badReads);
        });
    }

    @Test
    public void testTableDroppedBeforeMetadataRead() throws Exception {
        assertRowOfVanishingTable("DROP TABLE x", false);
    }

    @Test
    public void testTableDroppedBeforeReaderOpens() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        assertRowWhenReaderOpenFails(true);
    }

    @Test
    public void testTableDroppedBeforeTxnRead() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord _txn loading after hasNext(); BATCH materializes function-scan batches eagerly");
        assertRowOfVanishingTable("DROP TABLE x", true);
    }

    @Test
    public void testTableDroppedDuringIteration() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord per-row loading between hasNext() calls; BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            createTable("a", false);
            createTable("b", false);
            assertRowOfVanishedTable("DROP TABLE %s");
        });
    }

    @Test
    public void testTableListedWhileItsNameResolvesToEqualToken() throws Exception {
        // the read-only registry swaps its maps on reload, so the listing and the name can hold
        // equal tokens that are distinct objects: the listing compares the tokens by value
        assertListingWhileNameResolvesTo(token -> token.renamed(token.getTableName()), true);
    }

    @Test
    public void testTableNotListedBeforeItsNameResolves() throws Exception {
        // CREATE publishes the table to the listing before its name resolves: reading the row
        // would fail on a name the engine cannot resolve yet
        assertListingWhileNameResolvesTo(token -> TableNameRegistry.LOCKED_TOKEN, false);
    }

    @Test
    public void testTableNotListedWhileItsNameIsDropped() throws Exception {
        // DROP holds the name locked while it retires it
        assertListingWhileNameResolvesTo(token -> TableNameRegistry.LOCKED_DROP_TOKEN, false);
    }

    @Test
    public void testTableNotListedWhileItsNameResolvesToAnotherTable() throws Exception {
        // the listing still holds a table that a new table with the same name replaced
        assertListingWhileNameResolvesTo(
                token -> new TableToken(token.getTableName(), token.getDirName(), null, token.getTableId() + 1, token.isWal(), false, false),
                false
        );
    }

    @Test
    public void testTableRecreatedDuringIteration() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord per-row loading between hasNext() calls; BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            createTable("a", false);
            createTable("b", false);
            // the new table takes the directory of the dropped one, and the row of the dropped
            // table must not show the files of the new one
            assertRowOfVanishedTable(
                    "DROP TABLE %s",
                    "CREATE TABLE '%s' (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
        });
    }

    @Test
    public void testTableRecreatedWhileQueryChecksIt() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        final TxnFaultFilesFacade ff = new TxnFaultFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            final TableToken token = sqlExecutionContext.getTableToken("x");
            try (
                    RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                Assert.assertTrue(cursor.hasNext());
                TestUtils.assertEquals("DAY", record.getStrA(2));
                // The query fails to open _txn of x while x is current. Before the query looks for
                // _txn, a DROP and a CREATE of x run, and the new x brings _txn back to the same
                // directory: the row of the old x still turns NULL instead of failing the query.
                ff.of(token.getDirName());
                ff.failNextTxnOpen();
                ff.runOnTxnExistsCheck(() -> executeOnOtherThread(
                        "DROP TABLE x",
                        "CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                ));
                Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
                TestUtils.assertEquals("x", record.getStrA(0));
                // the query read the partitioning before the drop, and the row keeps it
                TestUtils.assertEquals("DAY", record.getStrA(2));
                Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
                Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                Assert.assertFalse(cursor.hasNext());
            }
            final TableToken recreated = sqlExecutionContext.getTableToken("x");
            Assert.assertNotEquals(token, recreated);
            Assert.assertEquals(token.getDirName(), recreated.getDirName());
        });
    }

    @Test
    public void testTableRenamedBeforeMetadataRead() throws Exception {
        assertRowOfVanishingTable("RENAME TABLE x TO y", false);
    }

    @Test
    public void testTableRenamedBeforeTxnRead() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord _txn loading after hasNext(); BATCH materializes function-scan batches eagerly");
        assertRowOfVanishingTable("RENAME TABLE x TO y", true);
    }

    @Test
    public void testTableRenamedDuringIteration() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord per-row loading between hasNext() calls; BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            createTable("a", false);
            createTable("b", false);
            assertRowOfVanishedTable("RENAME TABLE %s TO c");
        });
    }

    @Test
    public void testTableStorageIncludesMaterializedView() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_price (sym varchar, price double, ts timestamp) " +
                    "timestamp(ts) partition by DAY WAL");
            execute("create materialized view price_1h as " +
                    "select sym, last(price) as price, ts from base_price sample by 1h");
            execute("insert into base_price values" +
                    "('gbpusd', 1.320, '2024-09-10T12:01')" +
                    ",('gbpusd', 1.323, '2024-09-10T12:02')");
            drainWalAndMatViewQueues();
            engine.releaseAllWriters();
            // a materialized view is a WAL-backed table, so it appears as a row in table_storage()
            assertQuery("select tableName, walEnabled, rowCount from table_storage() where tableName = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("tableName\twalEnabled\trowCount\n" +
                            "price_1h\ttrue\t1\n");
        });
    }

    @Test
    public void testTableVanishedBeforeDiskSizeAndTxnFirstLoad() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            for (String ddl : new String[]{"DROP TABLE x", "RENAME TABLE x TO y"}) {
                // First load is diskSize (loaded == 0)
                createTable("x", false);
                try (
                        RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    executeOnOtherThread(ddl);
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                    Assert.assertNull(record.getStrA(2));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
                    Assert.assertFalse(cursor.hasNext());
                }
                if (engine.getTableTokenIfExists("y") != null) {
                    execute("DROP TABLE y");
                }

                // First load is rowCount (loaded == 0 -> loadTxn fails before metadata)
                createTable("x", false);
                try (
                        RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    executeOnOtherThread(ddl);
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
                    Assert.assertNull(record.getStrA(2));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                    Assert.assertFalse(cursor.hasNext());
                }
                if (engine.getTableTokenIfExists("y") != null) {
                    execute("DROP TABLE y");
                }
            }
        });
    }

    @Test
    public void testTableVanishedBetweenCountsAndDiskSizeKeepsCounts() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{false, true}) {
                for (String ddl : new String[]{"DROP TABLE x", "RENAME TABLE x TO y"}) {
                    createTable("x", isWal);
                    try (
                            RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertEquals("x", record.getStrA(0));
                        TestUtils.assertEquals("DAY", record.getStrA(2));
                        Assert.assertEquals(3L, record.getLong(3));
                        Assert.assertEquals(3L, record.getLong(4));

                        executeOnOtherThread(ddl);

                        Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                        // Re-reading every column keeps the values already loaded before the DDL.
                        TestUtils.assertEquals("DAY", record.getStrA(2));
                        Assert.assertEquals(3L, record.getLong(3));
                        Assert.assertEquals(3L, record.getLong(4));
                        Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertNull(engine.getTableTokenIfExists("x"));
                    if (engine.getTableTokenIfExists("y") != null) {
                        execute("DROP TABLE y");
                    }
                    drainWalQueue();
                }
            }
        });
    }

    @Test
    public void testTableVanishedBetweenMetadataAndDiskSizeKeepsPartitionBy() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            for (String ddl : new String[]{"DROP TABLE x", "RENAME TABLE x TO y"}) {
                createTable("x", false);
                try (
                        RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertEquals("DAY", record.getStrA(2));

                    executeOnOtherThread(ddl);

                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                    TestUtils.assertEquals("DAY", record.getStrA(2));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertNull(engine.getTableTokenIfExists("x"));
                if (engine.getTableTokenIfExists("y") != null) {
                    execute("DROP TABLE y");
                }
            }
        });
    }

    @Test
    public void testTxnReadFailureOfLiveTableFailsDiskSizeQuery() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord column loading after hasNext(); BATCH materializes function-scan batches eagerly");
        final TxnFaultFilesFacade ff = new TxnFaultFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            // Warm tableMetadataPool so failNextTxnOpen() trips TableStorageRecord's TxReader.
            assertQuery("SELECT partitionBy FROM table_storage() WHERE tableName = 'x'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("partitionBy\nDAY\n");
            try (
                    RecordCursorFactory factory = select("SELECT diskSize FROM table_storage() WHERE tableName = 'x'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                ff.of(sqlExecutionContext.getTableToken("x").getDirName());
                ff.failNextTxnOpen();
                try {
                    cursor.getRecord().getLong(0);
                    Assert.fail("the query hid a live table it could not read");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }
            }
            Assert.assertNotNull(engine.getTableTokenIfExists("x"));
        });
    }

    @Test
    public void testTxnReadFailureOfLiveTableFailsQuery() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord _txn loading after hasNext(); BATCH materializes function-scan batches eagerly");
        // _txn of the live non-WAL table exists but does not open: the failure says nothing about
        // a DROP or RENAME, so the query fails instead of hiding the table behind NULLs
        assertTxnReadFailureFailsQuery(false);
    }

    @Test
    public void testTxnReadFailureOfLiveWalTableFailsQuery() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord _txn loading after hasNext(); BATCH materializes function-scan batches eagerly");
        // _txn of the live WAL table looks missing: WAL DDL retires the name before the files go,
        // so a missing _txn of a WAL table with a current name is an error, not a vanished table
        assertTxnReadFailureFailsQuery(true);
    }

    @Test
    public void testView() throws Exception {
        assertMemoryLeak(() -> {
            createTable("t", true);
            execute("CREATE VIEW v AS (SELECT ts, v FROM t WHERE v > 0)");
            drainWalQueue();
            engine.releaseAllWriters();
            // a view stores no rows, its directory holds the definition and the WAL files
            assertQuery("SELECT * FROM table_storage() WHERE tableName = 'v'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n" +
                            "v\ttrue\tN/A\t0\t0\t" + getDirSize("v") + "\n");
        });
    }

    @Test
    public void testWalDdlAllowedWhileReadingDiskSize() throws Exception {
        final FileStepHookFilesFacade ff = new FileStepHookFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("w", true);
            final TableToken token = engine.verifyTableName("w");
            final AtomicBoolean isPurgeLocked = new AtomicBoolean(true);
            ff.onFindFirst(Files.SEPARATOR + token.getDirName(), () -> {
                executeOnOtherThread("RENAME TABLE w TO w2");
                // While table_storage() holds the metadata lease, background purge cannot lock the directory.
                final boolean isLocked = engine.lockReadersAndMetadata(token);
                isPurgeLocked.set(isLocked);
                if (isLocked) {
                    engine.unlockReadersAndMetadata(token);
                }
            });
            try (
                    RecordCursorFactory factory = select("SELECT diskSize FROM table_storage() WHERE tableName = 'w'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertTrue(cursor.getRecord().getLong(0) > 0);
                Assert.assertFalse(cursor.hasNext());
            }
            Assert.assertTrue(ff.hasFired());
            Assert.assertFalse("lockReadersAndMetadata must see table_storage()'s metadata lease", isPurgeLocked.get());
            Assert.assertNull(engine.getTableTokenIfExists("w"));
            Assert.assertNotNull(engine.getTableTokenIfExists("w2"));
            // Once diskSize finishes, background purge can lock the table normally.
            Assert.assertTrue(engine.lockReadersAndMetadata(token));
            engine.unlockReadersAndMetadata(token);
        });
    }

    @Test
    public void testWalTableDroppedDuringIteration() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord per-row loading between hasNext() calls; BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            createTable("a", true);
            createTable("b", true);
            assertRowOfVanishedTable("DROP TABLE %s");
        });
    }

    @Test
    public void testWalTableRenamedDuringIteration() throws Exception {
        Overrides.assumeLegacyEngine("Tests lazy TableStorageRecord per-row loading between hasNext() calls; BATCH materializes function-scan batches eagerly");
        assertMemoryLeak(() -> {
            createTable("a", true);
            createTable("b", true);
            assertRowOfVanishedTable("RENAME TABLE %s TO c");
        });
    }

    @Test
    public void testWalTableStorage() throws Exception {
        assertMemoryLeak(() -> {
            createTable("w", true);
            // the size includes the WAL segments and the sequencer files next to the partitions
            assertQuery("SELECT * FROM table_storage()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize\n" +
                            "w\ttrue\tDAY\t3\t3\t" + getDirSize("w") + "\n");
        });
    }

    private static void assertDdlFailsBusy(String sql) {
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final Thread thread = new Thread(() -> {
            try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                engine.execute(sql, executionContext);
            } catch (Throwable th) {
                error.set(th);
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
        Assert.assertFalse("the statement did not complete", thread.isAlive());
        final Throwable th = error.get();
        Assert.assertNotNull("expected busy error for: " + sql, th);
        if (!(th instanceof CairoException e)) {
            throw new AssertionError("expected CairoException for: " + sql, th);
        }
        final CharSequence msg = e.getFlyweightMessage();
        Assert.assertTrue(
                "expected busy/lock error for '" + sql + "', got: " + msg,
                Chars.contains(msg, "busy") || Chars.contains(msg, "could not lock")
        );
    }

    private static void assertListedRows(RecordCursorFactory factory, SqlExecutionContext executionContext, String expected) throws SqlException {
        final StringSink rows = new StringSink();
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            final Record record = cursor.getRecord();
            long rowCount = 0;
            while (cursor.hasNext()) {
                rows.put(record.getStrA(0)).put('\t').put(record.getLong(1)).put('\n');
                rowCount++;
            }
            // the listing drops tables up front, so that size() matches the rows
            Assert.assertEquals(rowCount, cursor.size());
        }
        TestUtils.assertEquals(expected, rows);
    }

    // Runs table_storage() on an engine whose registry answers the next lookup of the name x with
    // the token that the function derives from the token of x, and checks whether the query lists
    // x. The query that follows looks the name up as usual and lists x with its values.
    private static void assertListingWhileNameResolvesTo(Function<TableToken, TableToken> answer, boolean isListed) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine engine = new ScriptedLookupCairoEngine(new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()));
                    SqlExecutionContext executionContext = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)
            ) {
                engine.execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", executionContext);
                engine.execute("""
                        INSERT INTO x VALUES
                            ('2024-01-01T00:00:00.000000Z', 1),
                            ('2024-01-02T00:00:00.000000Z', 2)
                        """, executionContext);
                engine.releaseAllWriters();
                final ScriptedLookupRegistry registry = (ScriptedLookupRegistry) engine.getTableNameRegistry();
                try (RecordCursorFactory factory = engine.select("SELECT tableName, rowCount FROM table_storage()", executionContext)) {
                    registry.answerNextLookup("x", answer.apply(engine.verifyTableName("x")));
                    assertListedRows(factory, executionContext, isListed ? "x\t2\n" : "");
                    Assert.assertTrue("the query did not look the name up", registry.hasAnswered());
                    assertListedRows(factory, executionContext, "x\t2\n");
                }
            }
        });
    }

    // Runs a query whose filter reads the partitioning of the non-WAL table x and whose projection then reads its
    // row count, while a DROP or RENAME of x starts between loadMetadata() and loadTxn(), after the filter passed
    // the row. The DDL deletes or moves the table directory and parks before the engine retires the name x.
    private static void assertFilteredRowOfVanishingTable(String ddl) throws Exception {
        final DdlParkingFilesFacade ff = new DdlParkingFilesFacade();
        assertMemoryLeak(ff, () -> {
            final AtomicInteger metadataCalls = new AtomicInteger();
            final DefaultTestCairoConfiguration config = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(config) {
                        @Override
                        public TableMetadata getTableMetadata(TableToken tableToken) {
                            if (Chars.equals("x", tableToken.getTableName()) && metadataCalls.incrementAndGet() == 2) {
                                ff.startDdlAndAwaitPark();
                            }
                            return super.getTableMetadata(tableToken);
                        }
                    };
                    SqlExecutionContext executionContext = new SqlExecutionContextImpl(localEngine, 1).with(AllowAllSecurityContext.INSTANCE)
            ) {
                localEngine.execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", executionContext);
                localEngine.execute("""
                        INSERT INTO x VALUES
                            ('2024-01-01T00:00:00.000000Z', 1),
                            ('2024-01-02T00:00:00.000000Z', 2),
                            ('2024-01-03T00:00:00.000000Z', 3)
                        """, executionContext);
                localEngine.releaseAllWriters();
                metadataCalls.set(0);
                ff.of(localEngine, localEngine.verifyTableName("x").getDirName(), ddl);
                try {
                    assertRowsReadTwice(
                            localEngine,
                            executionContext,
                            "SELECT rowCount, partitionBy FROM table_storage() WHERE partitionBy = 'DAY'",
                            """
                                    rowCount\tpartitionBy
                                    null\tDAY
                                    null\tDAY
                                    """
                    );
                } finally {
                    ff.releaseDdl();
                }
                ff.assertDdlCompleted();
                Assert.assertNull(localEngine.getTableTokenIfExists("x"));
            }
        });
    }

    // Lists the tables a and b, applies the DDL statements to the table listed second, then reads
    // its row.
    private static void assertRowOfVanishedTable(String... ddlTemplates) throws SqlException {
        try (
                RecordCursorFactory factory = select("SELECT * FROM table_storage()");
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final Record record = cursor.getRecord();
            Assert.assertTrue(cursor.hasNext());
            final String vanished = Chars.equals(record.getStrA(0), "a") ? "b" : "a";
            for (String ddlTemplate : ddlTemplates) {
                execute(String.format(ddlTemplate, vanished));
            }

            Assert.assertTrue(cursor.hasNext());
            TestUtils.assertEquals(vanished, record.getStrA(0));
            Assert.assertNull(record.getStrA(2));
            Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
            Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
            Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
            Assert.assertFalse(cursor.hasNext());
        }
    }

    // Reads the counts of the WAL table x, which holds Delta data, after the query read _txn and
    // while the open of the table reader fails. With isDropped, a DROP of x completes first.
    private static void assertRowWhenReaderOpenFails(boolean isDropped) throws Exception {
        final ReaderFaultFilesFacade ff = new ReaderFaultFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", true);
            markDeltaData("x");
            try (
                    RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                Assert.assertTrue(cursor.hasNext());
                final long diskSize = record.getLong(5);
                Assert.assertTrue(diskSize > 0);
                ff.failNextReaderOpen(
                        sqlExecutionContext.getTableToken("x").getDirName(),
                        isDropped ? () -> executeOnOtherThread("DROP TABLE x") : () -> {
                        }
                );
                if (isDropped) {
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
                    // the row keeps the values the query loaded before the drop
                    Assert.assertEquals(diskSize, record.getLong(5));
                    TestUtils.assertEquals("DAY", record.getStrA(2));
                } else {
                    try {
                        record.getLong(4);
                        Assert.fail("the query hid a live table it could not read");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                    }
                }
            }
            Assert.assertEquals(isDropped, engine.getTableTokenIfExists("x") == null);
        });
    }

    // Reads the row of the non-WAL table x while a DROP or RENAME of x is in flight: the DDL runs on
    // another thread, deletes or moves the table directory, and parks before the engine retires the
    // name x, so the token of x stays current while its files are gone. With isMetadataRead, the
    // query reads the metadata of x before the DDL starts, and the DDL runs before the query reads
    // _txn; otherwise the query lists and reads x while the DDL is parked.
    private static void assertRowOfVanishingTable(String ddl, boolean isMetadataRead) throws Exception {
        final DdlParkingFilesFacade ff = new DdlParkingFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", false);
            ff.of(engine, sqlExecutionContext.getTableToken("x").getDirName(), ddl);
            try {
                if (!isMetadataRead) {
                    ff.startDdlAndAwaitPark();
                }
                try (
                        RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    if (isMetadataRead) {
                        TestUtils.assertEquals("DAY", record.getStrA(2));
                        ff.startDdlAndAwaitPark();
                    }
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(4));
                    TestUtils.assertEquals("x", record.getStrA(0));
                    // a value the query read before the DDL stays, one it had not read is NULL
                    if (isMetadataRead) {
                        TestUtils.assertEquals("DAY", record.getStrA(2));
                    } else {
                        Assert.assertNull(record.getStrA(2));
                    }
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(3));
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(5));
                    Assert.assertFalse(cursor.hasNext());
                }
            } finally {
                ff.releaseDdl();
            }
            ff.assertDdlCompleted();
            Assert.assertNull(engine.getTableTokenIfExists("x"));
            Assert.assertEquals(0, engine.getTableDiskSizeCache().getTableCount());
        });
    }

    // Runs the query and prints each row twice: every read of a column within a row must return the same value.
    private static void assertRowsReadTwice(String sql, String expected) throws SqlException {
        assertRowsReadTwice(engine, sqlExecutionContext, sql, expected);
    }

    private static void assertRowsReadTwice(CairoEngine targetEngine, SqlExecutionContext context, String sql, String expected) throws SqlException {
        final StringSink rows = new StringSink();
        try (
                RecordCursorFactory factory = targetEngine.select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, rows);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.println(record, metadata, rows);
                TestUtils.println(record, metadata, rows);
            }
        }
        TestUtils.assertEquals(expected, rows);
    }

    // Reads the row of the live table x while the files facade fails the read of its _txn: the
    // query must fail, since x was neither dropped nor renamed.
    private static void assertTxnReadFailureFailsQuery(boolean isWal) throws Exception {
        final TxnFaultFilesFacade ff = new TxnFaultFilesFacade();
        assertMemoryLeak(ff, () -> {
            createTable("x", isWal);
            try (
                    RecordCursorFactory factory = select("SELECT * FROM table_storage() WHERE tableName = 'x'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                Assert.assertTrue(cursor.hasNext());
                TestUtils.assertEquals("DAY", record.getStrA(2));
                ff.of(sqlExecutionContext.getTableToken("x").getDirName());
                if (isWal) {
                    ff.hideTxn();
                } else {
                    ff.failNextTxnOpen();
                }
                try {
                    record.getLong(4);
                    Assert.fail("the query hid a live table it could not read");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }
            }
            Assert.assertNotNull(engine.getTableTokenIfExists("x"));
        });
    }

    // Counts the readers of a table that the reader pool holds, busy or idle.
    private static int countPooledReaders(String tableName) throws SqlException {
        int count = 0;
        try (
                RecordCursorFactory factory = engine.select("SELECT table_name FROM reader_pool()", sqlExecutionContext);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            while (cursor.hasNext()) {
                if (Chars.equals(tableName, cursor.getRecord().getStrA(0))) {
                    count++;
                }
            }
        }
        return count;
    }

    private static void createTable(String tableName, boolean isWal) throws SqlException {
        execute("CREATE TABLE '" + tableName + "' (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("""
                INSERT INTO '%s' VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-02T00:00:00.000000Z', 2),
                    ('2024-01-03T00:00:00.000000Z', 3)
                """.formatted(tableName));
        if (isWal) {
            drainWalQueue();
        }
        engine.releaseAllWriters();
    }

    // Flags the second partition of a table as holding Delta data, the way the Enterprise Delta store
    // does in _txn. No writer may hold the table.
    private static void markDeltaData(String tableName) {
        try (
                Path path = new Path();
                TxWriter writer = new TxWriter(configuration.getFilesFacade(), configuration)
        ) {
            path.of(configuration.getDbRoot()).concat(engine.verifyTableName(tableName)).concat(TableUtils.TXN_FILE_NAME);
            writer.ofRW(path.$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            writer.setPartitionDeltaActiveByTimestamp(writer.getPartitionTimestampByIndex(1));
            writer.setPartitionHasDelta(1, true);
            writer.finishPartitionSizeUpdate();
            writer.commit(new ObjList<>());
        }
        engine.releaseAllReaders();
    }

    // Runs the statements on another thread, as another connection would, and waits for them.
    private static void executeOnOtherThread(String... sqls) {
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final Thread thread = new Thread(() -> {
            try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                for (String sql : sqls) {
                    engine.execute(sql, executionContext);
                }
            } catch (Throwable th) {
                error.set(th);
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
        Assert.assertFalse("the statements did not complete", thread.isAlive());
        if (error.get() != null) {
            throw new AssertionError("the statements failed", error.get());
        }
    }

    private long getDirSize(@NotNull CharSequence tableName) {
        final TableToken token = sqlExecutionContext.getTableToken(tableName);
        return Files.getDirSize(
                Path.getThreadLocal(configuration.getDbRoot()).concat(token.getDirName()));
    }

    // Runs a DDL on another thread and parks it right after it deletes or moves the directory of the
    // table, before the engine retires the table name.
    private static class DdlParkingFilesFacade extends TestFilesFacadeImpl {
        private final CountDownLatch ddlParked = new CountDownLatch(1);
        private final CountDownLatch ddlReleased = new CountDownLatch(1);
        private volatile String ddlSql;
        private volatile Thread ddlThread;
        private volatile String dirName;
        private volatile Throwable error;
        private volatile boolean isParked;
        private volatile CairoEngine targetEngine;

        @Override
        public int rename(LPSZ from, LPSZ to) {
            final int result = super.rename(from, to);
            parkDdl(from);
            return result;
        }

        @Override
        public boolean unlinkOrRemove(Path path, Log log) {
            final boolean result = super.unlinkOrRemove(path, log);
            parkDdl(path.$());
            return result;
        }

        private static void await(CountDownLatch latch) {
            try {
                Assert.assertTrue(latch.await(1, TimeUnit.MINUTES));
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }

        private void assertDdlCompleted() {
            if (error != null) {
                throw new AssertionError("DDL failed", error);
            }
            Assert.assertTrue("DDL did not park", isParked);
            Assert.assertFalse("DDL did not complete", ddlThread.isAlive());
        }

        private void of(CairoEngine targetEngine, String dirName, String ddlSql) {
            this.targetEngine = targetEngine;
            this.ddlSql = ddlSql;
            this.dirName = dirName;
        }

        private void parkDdl(LPSZ path) {
            if (Thread.currentThread() == ddlThread && !isParked && Utf8s.endsWithAscii(path, Files.SEPARATOR + dirName)) {
                isParked = true;
                ddlParked.countDown();
                await(ddlReleased);
            }
        }

        private void releaseDdl() throws InterruptedException {
            ddlReleased.countDown();
            final Thread ddlThread = this.ddlThread;
            if (ddlThread != null) {
                ddlThread.join(TimeUnit.MINUTES.toMillis(1));
            }
        }

        private void startDdlAndAwaitPark() {
            final Thread ddlThread = new Thread(() -> {
                try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(targetEngine)) {
                    targetEngine.execute(ddlSql, executionContext);
                } catch (Throwable th) {
                    error = th;
                } finally {
                    // unblocks the query when the DDL fails before it parks
                    ddlParked.countDown();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    Path.clearThreadLocals();
                }
            });
            this.ddlThread = ddlThread;
            ddlThread.start();
            await(ddlParked);
            if (!isParked) {
                throw new AssertionError("DDL did not park", error);
            }
        }
    }

    private static class DirListingRecordingFilesFacade extends TestFilesFacadeImpl {
        private final ObjList<String> listedDirs = new ObjList<>();

        @Override
        public long findFirst(LPSZ path) {
            listedDirs.add(path.toString());
            return super.findFirst(path);
        }

        @Override
        public long getDirSize(Path path) {
            listedDirs.add(path.toString());
            return super.getDirSize(path);
        }
    }

    // Runs a one-shot hook when the table_storage() query reaches a specific file-system step.
    private static class FileStepHookFilesFacade extends TestFilesFacadeImpl {
        private volatile String dirSizeSuffix;
        private volatile String findFirstSuffix;
        private volatile boolean hasFired;
        private volatile Runnable hook;
        private volatile String lastModifiedSuffix;
        private volatile String openROSuffix;

        @Override
        public long findFirst(LPSZ path) {
            final long handle = super.findFirst(path);
            final String suffix = findFirstSuffix;
            if (handle > 0 && suffix != null && Utf8s.endsWithAscii(path, suffix)) {
                findFirstSuffix = null;
                fire();
            }
            return handle;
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
        public long getLastModified(LPSZ path) {
            final String suffix = lastModifiedSuffix;
            if (suffix != null && Utf8s.endsWithAscii(path, suffix)) {
                lastModifiedSuffix = null;
                fire();
            }
            return super.getLastModified(path);
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            final String suffix = openROSuffix;
            if (fd > -1 && suffix != null && Utf8s.endsWithAscii(name, suffix)) {
                openROSuffix = null;
                fire();
            }
            return fd;
        }

        private void fire() {
            hasFired = true;
            hook.run();
        }

        private boolean hasFired() {
            return hasFired;
        }

        private void onDirSize(String suffix, Runnable hook) {
            hasFired = false;
            this.hook = hook;
            this.dirSizeSuffix = suffix;
        }

        private void onFindFirst(String suffix, Runnable hook) {
            hasFired = false;
            this.hook = hook;
            this.findFirstSuffix = suffix;
        }

        private void onLastModified(String suffix, Runnable hook) {
            hasFired = false;
            this.hook = hook;
            this.lastModifiedSuffix = suffix;
        }

        private void onOpenRO(String suffix, Runnable hook) {
            hasFired = false;
            this.hook = hook;
            this.openROSuffix = suffix;
        }
    }

    // Tracks open read-only file descriptors and directory-listing handles, and fails rename() or
    // unlinkOrRemove() when any handle inside the target directory is still open (NTFS invariant).
    private static class OpenHandleAssertingFilesFacade extends TestFilesFacadeImpl {
        private final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Long, String> openFinds = new ConcurrentHashMap<>();

        @Override
        public boolean close(long fd) {
            openFds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long findClose(long findPtr) {
            openFinds.remove(findPtr);
            return super.findClose(findPtr);
        }

        @Override
        public long findFirst(LPSZ path) {
            final long handle = super.findFirst(path);
            if (handle > 0) {
                openFinds.put(handle, Utf8s.stringFromUtf8Bytes(path));
            }
            return handle;
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (fd > -1) {
                openFds.put(fd, Utf8s.stringFromUtf8Bytes(name));
            }
            return fd;
        }

        @Override
        public long openRONoCache(LPSZ path) {
            final long fd = super.openRONoCache(path);
            if (fd > -1) {
                openFds.put(fd, Utf8s.stringFromUtf8Bytes(path));
            }
            return fd;
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            assertNoOpenHandlesUnder(Utf8s.stringFromUtf8Bytes(from));
            return super.rename(from, to);
        }

        @Override
        public boolean unlinkOrRemove(Path path, Log log) {
            assertNoOpenHandlesUnder(path.toString());
            return super.unlinkOrRemove(path, log);
        }

        private void assertNoOpenHandlesUnder(String dir) {
            final String prefix = dir + Files.SEPARATOR;
            for (String p : openFds.values()) {
                if (p.equals(dir) || p.startsWith(prefix)) {
                    throw new AssertionError("open file handle under " + dir + ": " + p);
                }
            }
            for (String p : openFinds.values()) {
                if (p.equals(dir) || p.startsWith(prefix)) {
                    throw new AssertionError("open directory find handle under " + dir + ": " + p);
                }
            }
        }
    }

    // Fails the next open of the column version file of one table, which only a table reader opens,
    // after it ran a hook.
    private static class ReaderFaultFilesFacade extends TestFilesFacadeImpl {
        private volatile String cvFileSuffix;
        private volatile Runnable hook;

        @Override
        public long openRO(LPSZ name) {
            return isFaulted(name) ? -1 : super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ path) {
            return isFaulted(path) ? -1 : super.openRONoCache(path);
        }

        private void failNextReaderOpen(String dirName, Runnable hook) {
            this.hook = hook;
            this.cvFileSuffix = Files.SEPARATOR + dirName + Files.SEPARATOR + TableUtils.COLUMN_VERSION_FILE_NAME;
        }

        private boolean isFaulted(LPSZ path) {
            final String cvFileSuffix = this.cvFileSuffix;
            if (cvFileSuffix != null && Utf8s.endsWithAscii(path, cvFileSuffix)) {
                this.cvFileSuffix = null;
                hook.run();
                return true;
            }
            return false;
        }
    }

    private static class ScriptedLookupCairoEngine extends CairoEngine {

        private ScriptedLookupCairoEngine(CairoConfiguration configuration) {
            super(configuration);
        }

        @Override
        protected @NotNull TableNameRegistry createTableNameRegistry(CairoConfiguration configuration, TableFlagResolver tableFlagResolver) {
            return new ScriptedLookupRegistry(this, tableFlagResolver);
        }
    }

    // Answers the next lookup of one table name with a scripted token, then resolves the name as
    // usual. A LOCKED_TOKEN answer is what a query sees when it looks the name up between the two
    // map updates of TableNameRegistryRW.registerName(), right before CREATE completes.
    private static class ScriptedLookupRegistry extends TableNameRegistryRW {
        private volatile TableToken answer;
        private volatile boolean hasAnswered;
        private volatile String scriptedName;

        private ScriptedLookupRegistry(CairoEngine engine, TableFlagResolver tableFlagResolver) {
            super(engine, tableFlagResolver);
        }

        @Override
        public TableToken getTableToken(CharSequence tableName) {
            final String scriptedName = this.scriptedName;
            if (scriptedName != null && Chars.equals(scriptedName, tableName)) {
                this.scriptedName = null;
                hasAnswered = true;
                return answer;
            }
            return super.getTableToken(tableName);
        }

        private void answerNextLookup(String tableName, TableToken answer) {
            this.answer = answer;
            hasAnswered = false;
            scriptedName = tableName;
        }

        private boolean hasAnswered() {
            return hasAnswered;
        }
    }

    // Fails the reads of the _txn file of one table on the thread that armed the facade.
    private static class TxnFaultFilesFacade extends TestFilesFacadeImpl {
        private volatile Thread faultThread;
        private volatile boolean isTxnHidden;
        private volatile boolean isTxnOpenFailing;
        private volatile Runnable txnExistsCheckHook;
        private volatile String txnFileSuffix;

        @Override
        public boolean exists(LPSZ path) {
            if (isFaulted(path)) {
                final Runnable txnExistsCheckHook = this.txnExistsCheckHook;
                if (txnExistsCheckHook != null) {
                    this.txnExistsCheckHook = null;
                    txnExistsCheckHook.run();
                }
                if (isTxnHidden) {
                    return false;
                }
            }
            return super.exists(path);
        }

        @Override
        public long length(LPSZ name) {
            return isTxnHidden && isFaulted(name) ? -1 : super.length(name);
        }

        @Override
        public long openRO(LPSZ name) {
            return isOpenFaulted(name) ? -1 : super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ path) {
            return isOpenFaulted(path) ? -1 : super.openRONoCache(path);
        }

        private void failNextTxnOpen() {
            isTxnOpenFailing = true;
        }

        private void hideTxn() {
            isTxnHidden = true;
        }

        private boolean isFaulted(LPSZ path) {
            final String txnFileSuffix = this.txnFileSuffix;
            return txnFileSuffix != null && Thread.currentThread() == faultThread && Utf8s.endsWithAscii(path, txnFileSuffix);
        }

        private boolean isOpenFaulted(LPSZ path) {
            if (isTxnOpenFailing && isFaulted(path)) {
                isTxnOpenFailing = false;
                return true;
            }
            return false;
        }

        private void of(String dirName) {
            faultThread = Thread.currentThread();
            txnFileSuffix = Files.SEPARATOR + dirName + Files.SEPARATOR + TableUtils.TXN_FILE_NAME;
        }

        private void runOnTxnExistsCheck(Runnable hook) {
            txnExistsCheckHook = hook;
        }
    }
}
