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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ColumnVersionWriter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.CreateTableTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.test.cairo.TableReaderTest.assertOpenPartitionCount;

public class TableReaderReloadTest extends AbstractCairoTest {

    @Test
    public void testCloseParquetPartitionClearsIndexReaders() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, c INT, a SYMBOL INDEX TYPE POSTING, b SYMBOL INDEX TYPE BITMAP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 1, 'x', 'x'), ('2024-01-02T12:00:00', 2, 'x', 'x')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int a = reader.getMetadata().getColumnIndex("a");
                final int b = reader.getMetadata().getColumnIndex("b");
                reader.openPartition(0);
                final IndexReader aBwd = reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD);
                final IndexReader aFwd = reader.getIndexReader(0, a, IndexReader.DIR_FORWARD);
                final IndexReader bBwd = reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD);
                final IndexReader bFwd = reader.getIndexReader(0, b, IndexReader.DIR_FORWARD);
                reader.closePartitionByIndex(0);

                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_FORWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b, IndexReader.DIR_FORWARD));

                execute("ALTER TABLE t DROP COLUMN c");
                Assert.assertTrue(reader.reload());

                reader.openPartition(0);
                Assert.assertNull(reader.getIndexReaderIfExists(0, a - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(aBwd, reader.getIndexReader(0, a - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(aFwd, reader.getIndexReader(0, a - 1, IndexReader.DIR_FORWARD));
                Assert.assertNotSame(bBwd, reader.getIndexReader(0, b - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(bFwd, reader.getIndexReader(0, b - 1, IndexReader.DIR_FORWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, a - 1, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, a - 1, IndexReader.DIR_FORWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, b - 1, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, b - 1, IndexReader.DIR_FORWARD));
            }
        });
    }

    @Test
    public void testReloadAcrossColumnVersionRolledBackOnWriterOpen() throws Exception {
        // Commit F published _cv and stopped before its _txn commit, as a crash or a writer that failed between the
        // two leaves it. The next writer rolls _cv back to the version _txn names when it opens, and its commit G
        // publishes F's version number again, with other column versions. A reader that read F's _cv and stalls
        // until G has committed finds G's _txn naming the version number it saw: it must end with G's column
        // versions, not F's.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nt (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO nt VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-02T00:00:00.000000Z'),
                    (4, '2024-01-02T01:00:00.000000Z'),
                    (7, '2024-01-03T00:00:00.000000Z')""");
            execute("ALTER TABLE nt ADD COLUMN c INT");
            execute("INSERT INTO nt VALUES (8, '2024-01-03T01:00:00.000000Z', 80)");
            final TableToken token = engine.verifyTableName("nt");
            final long firstPartitionTimestamp;
            final int columnIndex;
            final long columnNameTxn;
            try (TableReader reader = getReader(token)) {
                firstPartitionTimestamp = reader.getPartitionTimestampByIndex(0);
                columnIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex("c"));
                columnNameTxn = reader.getColumnVersionReader().getDefaultColumnNameTxn(columnIndex);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            final long columnVersion;
            try (
                    Path path = new Path().of(configuration.getDbRoot()).concat(token).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                    ColumnVersionWriter columnVersionWriter = new ColumnVersionWriter(configuration, path.$(), true)
            ) {
                columnVersion = columnVersionWriter.getVersion();
                // F: column c of the first partition holds data from its first row
                columnVersionWriter.upsert(firstPartitionTimestamp, columnIndex, columnNameTxn, 0);
                columnVersionWriter.commit();
            }
            Assert.assertEquals(columnVersion + 1, readColumnVersionFileVersion(token));

            final CountDownLatch readerStalled = new CountDownLatch(1);
            final CountDownLatch readerRelease = new CountDownLatch(1);
            final AtomicBoolean isStallArmed = new AtomicBoolean(true);
            final AtomicReference<Throwable> readerError = new AtomicReference<>();
            final Thread readerThread = new Thread(() -> {
                try {
                    // the pool keeps the reader built across the writer's rollback
                    engine.getReader(token).close();
                } catch (Throwable th) {
                    readerError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            // Stalls the reader thread the first time it finds the _cv of F ahead of the _txn it loaded, which it
            // has read by then: a reader descheduled between two polls of its reload. The deadline of the reload lies
            // past the time G takes to commit on a slow machine.
            spinLockTimeout = TimeUnit.MINUTES.toMillis(1);
            ColumnVersionReader.setAheadOfTxnListener(() -> {
                if (Thread.currentThread() == readerThread && isStallArmed.compareAndSet(true, false)) {
                    readerStalled.countDown();
                    awaitLatch(readerRelease);
                }
            });
            try {
                readerThread.start();
                try {
                    awaitLatch(readerStalled);
                    // G: the writer opens, rolls _cv back, and merges a row into 2024-01-02, which predates column c
                    execute("INSERT INTO nt VALUES (6, '2024-01-02T00:30:00.000000Z', 60)");
                    Assert.assertEquals("G must reuse the version number of F", columnVersion + 1, readColumnVersionFileVersion(token));
                } finally {
                    readerRelease.countDown();
                    readerThread.join();
                }
            } finally {
                ColumnVersionReader.setAheadOfTxnListener(null);
            }
            if (readerError.get() != null) {
                throw new AssertionError(readerError.get());
            }

            // the pool hands out the reader built across the rollback first
            final String pooledColumnVersions;
            try (TableReader pooled = getReader(token)) {
                Assert.assertEquals(columnVersion + 1, pooled.getColumnVersionReader().getVersion());
                pooledColumnVersions = pooled.getColumnVersionReader().toString();
            }
            try (TableReader fresh = newOffPoolReader(configuration, "nt")) {
                Assert.assertEquals(fresh.getColumnVersionReader().toString(), pooledColumnVersions);
            }
            assertQuery("SELECT v, ts, c FROM nt")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            v\tts\tc
                            1\t2024-01-01T00:00:00.000000Z\tnull
                            2\t2024-01-01T01:00:00.000000Z\tnull
                            3\t2024-01-02T00:00:00.000000Z\tnull
                            6\t2024-01-02T00:30:00.000000Z\t60
                            4\t2024-01-02T01:00:00.000000Z\tnull
                            7\t2024-01-03T00:00:00.000000Z\tnull
                            8\t2024-01-03T01:00:00.000000Z\t80
                            """);
        });
    }

    @Test
    public void testReloadAfterDropBitmapIndexedColumnBeforePostingIndexedColumn() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumn("BITMAP", "POSTING");
    }

    @Test
    public void testReloadAfterDropPostingIndexedColumnBeforeBitmapIndexedColumn() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumn("POSTING", "BITMAP");
    }

    @Test
    public void testReloadClearsIndexReadersInClosedPartition() throws Exception {
        // closePartitionByIndex() frees and clears the partition's index reader slots so reload skips closed partitions
        testReloadClearsIndexReaders(false);
    }

    @Test
    public void testReloadClearsIndexReadersInRewrittenPartition() throws Exception {
        // the reload that sees the column move also finds the partition rewritten, closes it, and clears its slots
        testReloadClearsIndexReaders(true);
    }

    @Test
    public void testReloadClearsIndexReadersOfDroppedTailColumnInOpenPartition() throws Exception {
        // Dropping the last column of an open partition frees and nulls its index reader slots so a later ADD COLUMN
        // of another index type cannot inherit them.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, c INT, a SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 1, 'x'), ('2024-01-02T12:00:00', 2, 'x')");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int a = reader.getMetadata().getColumnIndex("a");
                reader.openPartition(0);
                final IndexReader aBwd = reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD);
                final IndexReader aFwd = reader.getIndexReader(0, a, IndexReader.DIR_FORWARD);

                execute("ALTER TABLE t DROP COLUMN a");
                Assert.assertTrue(reader.reload());
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_FORWARD));

                execute("ALTER TABLE t ADD COLUMN b SYMBOL INDEX TYPE BITMAP");
                execute("INSERT INTO t VALUES ('2024-01-01T06:00:00', 3, 'x')");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(a, reader.getMetadata().getColumnIndex("b"));
                reader.openPartition(0);
                Assert.assertNotSame(aBwd, reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(aFwd, reader.getIndexReader(0, a, IndexReader.DIR_FORWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, a, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, a, IndexReader.DIR_FORWARD));
            }
        });
    }

    @Test
    public void testReloadFreesIndexReadersOfReplacedColumnInClosedPartition() throws Exception {
        // Closing the partition already clears its index reader slots, so changing the index type leaves no stale readers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 'x'), ('2024-01-02T12:00:00', 'x')");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int a = reader.getMetadata().getColumnIndex("a");
                reader.openPartition(0);
                final IndexReader bwd = reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD);
                final IndexReader fwd = reader.getIndexReader(0, a, IndexReader.DIR_FORWARD);
                reader.closePartitionByIndex(0);
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_FORWARD));

                // ADD INDEX compiles against a pooled reader, which shares the scoreboard id of this off-pool
                // reader: release the txn as the pool does when a query returns its reader
                reader.goPassive();
                execute("ALTER TABLE t ALTER COLUMN a DROP INDEX");
                execute("ALTER TABLE t ALTER COLUMN a ADD INDEX TYPE BITMAP");
                reader.goActive();

                Assert.assertEquals(a, reader.getMetadata().getColumnIndex("a"));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_FORWARD));

                reader.openPartition(0);
                Assert.assertNotSame(bwd, reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(fwd, reader.getIndexReader(0, a, IndexReader.DIR_FORWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, a, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, a, IndexReader.DIR_FORWARD));
            }
        });
    }

    @Test
    public void testReloadLeavesColumnMemoryOfClosedPartitionInPlace() throws Exception {
        // Dropping c moves every column after it one slot left. Closing the partition cleared its index readers,
        // so the reload does not touch the closed partition at all; each column reopens in the memory left in its
        // new slot and creates its index readers lazily on lookup.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, c INT, a INT, v VARCHAR, s SYMBOL INDEX TYPE POSTING) " +
                    "TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 1, 2, 'abc', 'x'), ('2024-01-02T12:00:00', 3, 4, 'def', 'y')");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int c = reader.getMetadata().getColumnIndex("c");
                final int a = reader.getMetadata().getColumnIndex("a");
                final int v = reader.getMetadata().getColumnIndex("v");
                final int s = reader.getMetadata().getColumnIndex("s");
                reader.openPartition(0);
                final int base = reader.getColumnBase(0);
                final MemoryCR cData = reader.getColumn(TableReader.getPrimaryColumnIndex(base, c));
                final MemoryCR aData = reader.getColumn(TableReader.getPrimaryColumnIndex(base, a));
                final MemoryCR vData = reader.getColumn(TableReader.getPrimaryColumnIndex(base, v));
                final MemoryCR vAux = reader.getColumn(TableReader.getPrimaryColumnIndex(base, v) + 1);
                final IndexReader sBwd = reader.getIndexReader(0, s, IndexReader.DIR_BACKWARD);
                final IndexReader sFwd = reader.getIndexReader(0, s, IndexReader.DIR_FORWARD);
                reader.closePartitionByIndex(0);
                Assert.assertNull(reader.getIndexReaderIfExists(0, s, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, s, IndexReader.DIR_FORWARD));

                execute("ALTER TABLE t DROP COLUMN c");
                Assert.assertTrue(reader.reload());

                // the reload moves none of the closed partition's column memory and leaves index slots empty
                Assert.assertSame(cData, reader.getColumn(TableReader.getPrimaryColumnIndex(base, c)));
                Assert.assertSame(aData, reader.getColumn(TableReader.getPrimaryColumnIndex(base, a)));
                Assert.assertSame(vData, reader.getColumn(TableReader.getPrimaryColumnIndex(base, v)));
                Assert.assertSame(vAux, reader.getColumn(TableReader.getPrimaryColumnIndex(base, v) + 1));
                Assert.assertNull(reader.getIndexReaderIfExists(0, s - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, s - 1, IndexReader.DIR_FORWARD));

                // a maps its file into c's memory, v its data vector into a's, and s into v's data vector;
                // reopening the partition does not eagerly open index readers
                reader.openPartition(0);
                Assert.assertSame(cData, reader.getColumn(TableReader.getPrimaryColumnIndex(base, a - 1)));
                Assert.assertSame(aData, reader.getColumn(TableReader.getPrimaryColumnIndex(base, v - 1)));
                Assert.assertSame(vData, reader.getColumn(TableReader.getPrimaryColumnIndex(base, s - 1)));
                Assert.assertNull(reader.getIndexReaderIfExists(0, s - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, s - 1, IndexReader.DIR_FORWARD));
                TestUtils.assertReader(
                        """
                                ts\ta\tv\ts
                                2024-01-01T12:00:00.000000Z\t2\tabc\tx
                                2024-01-02T12:00:00.000000Z\t4\tdef\ty
                                """,
                        reader,
                        sink
                );
                Assert.assertNotSame(sBwd, reader.getIndexReader(0, s - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(sFwd, reader.getIndexReader(0, s - 1, IndexReader.DIR_FORWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, s - 1, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, s - 1, IndexReader.DIR_FORWARD));
            }
        });
    }

    @Test
    public void testReloadReplacesStandInIndexReaderOncePartitionHasColumn() throws Exception {
        // b comes after the data, so the first partition lacks it and its index lookups go through stand-in readers
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 'x'), ('2024-01-02T12:00:00', 'x')");
            execute("ALTER TABLE t ADD COLUMN b SYMBOL INDEX TYPE BITMAP");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int b = reader.getMetadata().getColumnIndex("b");
                reader.openPartition(0);
                final IndexReader standInBwd = reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD);
                final IndexReader standInFwd = reader.getIndexReader(0, b, IndexReader.DIR_FORWARD);
                // every row of the partition reads NULL in b, through the same stand-ins on each lookup
                Assert.assertEquals("0", indexRowIds(reader, 0, b, IndexReader.DIR_BACKWARD, null));
                Assert.assertEquals("0", indexRowIds(reader, 0, b, IndexReader.DIR_FORWARD, null));
                Assert.assertSame(standInBwd, reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD));
                Assert.assertSame(standInFwd, reader.getIndexReader(0, b, IndexReader.DIR_FORWARD));

                // the row before the partition's only row rewrites the partition, which has b from then on
                execute("INSERT INTO t VALUES ('2024-01-01T06:00:00', 'y', 'x')");
                Assert.assertTrue(reader.reload());
                reader.openPartition(0);

                Assert.assertNotSame(standInBwd, reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(standInFwd, reader.getIndexReader(0, b, IndexReader.DIR_FORWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, b, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0", indexRowIds(reader, 0, b, IndexReader.DIR_FORWARD));
                Assert.assertEquals("1", indexRowIds(reader, 0, b, IndexReader.DIR_BACKWARD, null));
                Assert.assertEquals("1", indexRowIds(reader, 0, b, IndexReader.DIR_FORWARD, null));
            }
        });
    }

    @Test
    public void testReloadReusesIndexReadersOfOpenPartitionOnAppend() throws Exception {
        // Growing the active open partition in-place (reloadColumnFiles) keeps and reuses its index readers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a SYMBOL INDEX TYPE POSTING, b SYMBOL INDEX TYPE BITMAP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 'x', 'x')");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int a = reader.getMetadata().getColumnIndex("a");
                final int b = reader.getMetadata().getColumnIndex("b");
                reader.openPartition(0);
                final IndexReader aBwd = reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD);
                final IndexReader aFwd = reader.getIndexReader(0, a, IndexReader.DIR_FORWARD);
                final IndexReader bBwd = reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD);
                final IndexReader bFwd = reader.getIndexReader(0, b, IndexReader.DIR_FORWARD);

                execute("INSERT INTO t VALUES ('2024-01-01T13:00:00', 'x', 'x')");
                Assert.assertTrue(reader.reload());

                Assert.assertSame(aBwd, reader.getIndexReaderIfExists(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertSame(aFwd, reader.getIndexReaderIfExists(0, a, IndexReader.DIR_FORWARD));
                Assert.assertSame(bBwd, reader.getIndexReaderIfExists(0, b, IndexReader.DIR_BACKWARD));
                Assert.assertSame(bFwd, reader.getIndexReaderIfExists(0, b, IndexReader.DIR_FORWARD));

                Assert.assertSame(aBwd, reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD));
                Assert.assertSame(aFwd, reader.getIndexReader(0, a, IndexReader.DIR_FORWARD));
                Assert.assertSame(bBwd, reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD));
                Assert.assertSame(bFwd, reader.getIndexReader(0, b, IndexReader.DIR_FORWARD));
                Assert.assertEquals("1 0", indexRowIds(reader, 0, a, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0 1", indexRowIds(reader, 0, a, IndexReader.DIR_FORWARD));
                Assert.assertEquals("1 0", indexRowIds(reader, 0, b, IndexReader.DIR_BACKWARD));
                Assert.assertEquals("0 1", indexRowIds(reader, 0, b, IndexReader.DIR_FORWARD));
            }
        });
    }

    @Test
    public void testReloadTruncateByDay() {
        testReloadAfterTruncate(PartitionBy.DAY, 3000000000L, false);
    }

    @Test
    public void testReloadTruncateByMonth() {
        testReloadAfterTruncate(PartitionBy.MONTH, 50000000000L, false);
    }

    @Test
    public void testReloadTruncateByNone() {
        testReloadAfterTruncate(PartitionBy.NONE, 1000000, false);
    }

    @Test
    public void testReloadTruncateByWeek() {
        testReloadAfterTruncate(PartitionBy.WEEK, 7 * 3000000000L, false);
    }

    @Test
    public void testReloadTruncateByYear() {
        testReloadAfterTruncate(PartitionBy.YEAR, 365 * 50000000000L, false);
    }

    @Test
    public void testReloadTruncateKeepSymbolTables() {
        testReloadAfterTruncate(PartitionBy.DAY, 3000000000L, true);
    }

    @Test
    public void testTruncateInsertReloadDay() {
        testTruncateInsertReload(PartitionBy.DAY, 3000000000L, false);
    }

    @Test
    public void testTruncateInsertReloadKeepSymbolTables() {
        testTruncateInsertReload(PartitionBy.DAY, 3000000000L, true);
    }

    @Test
    public void testTruncateInsertReloadMonth() {
        testTruncateInsertReload(PartitionBy.MONTH, 50000000000L, false);
    }

    @Test
    public void testTruncateInsertReloadNone() {
        testTruncateInsertReload(PartitionBy.NONE, 1000000L, false);
    }

    @Test
    public void testTruncateInsertReloadWeek() {
        testTruncateInsertReload(PartitionBy.WEEK, 7 * 3000000000L, false);
    }

    @Test
    public void testTruncateInsertReloadYear() {
        testTruncateInsertReload(PartitionBy.YEAR, 365 * 50000000000L, false);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(60, TimeUnit.SECONDS)) {
                throw new AssertionError("latch timeout");
            }
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static String indexRowIds(TableReader reader, int partitionIndex, int columnIndex, int direction) {
        return indexRowIds(reader, partitionIndex, columnIndex, direction, "x");
    }

    // the row ids of the partition that the column's index finds for the symbol, null for NULL
    private static String indexRowIds(TableReader reader, int partitionIndex, int columnIndex, int direction, String symbol) {
        final int key = TableUtils.toIndexKey(reader.getSymbolMapReader(columnIndex).keyOf(symbol));
        final StringSink rowIds = new StringSink();
        // bounded by the partition's last row: a stand-in reader answers NULL with every row id up to the bound
        final long maxRowId = reader.getPartitionRowCount(partitionIndex) - 1;
        final RowCursor cursor = reader.getIndexReader(partitionIndex, columnIndex, direction).getCursor(key, 0, maxRowId);
        try {
            while (cursor.hasNext()) {
                if (rowIds.length() > 0) {
                    rowIds.put(' ');
                }
                rowIds.put(cursor.next());
            }
        } finally {
            Misc.free(cursor);
        }
        return rowIds.toString();
    }

    private static long readColumnVersionFileVersion(TableToken token) {
        try (
                Path path = new Path().of(configuration.getDbRoot()).concat(token).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                ColumnVersionReader columnVersionReader = new ColumnVersionReader().ofRO(configuration.getFilesFacade(), path.$())
        ) {
            return columnVersionReader.readUnsafe();
        }
    }

    private void assertIndexScans(String column) throws Exception {
        final String expected = "ts\t" + column + "\n"
                + "2024-01-01T00:00:00.000000Z\tx\n"
                + "2024-01-02T00:00:00.000000Z\tx\n";
        assertQuery("SELECT ts, " + column + " FROM t WHERE " + column + " = 'x'")
                .noLeakCheck()
                .timestamp("ts")
                .withPlanContaining("Index forward scan on: " + column)
                .returns(expected);
        final String expectedDesc = "ts\t" + column + "\n"
                + "2024-01-02T00:00:00.000000Z\tx\n"
                + "2024-01-01T00:00:00.000000Z\tx\n";
        assertQuery("SELECT ts, " + column + " FROM t WHERE " + column + " = 'x' ORDER BY ts DESC")
                .noLeakCheck()
                .timestampDesc("ts")
                .withPlanContaining("Index backward scan on: " + column)
                .returns(expectedDesc);
    }

    private void assertTable(Rnd rnd, long buffer, RecordCursor cursor, Record record) {
        while (cursor.hasNext()) {
            Assert.assertEquals(rnd.nextInt(), record.getInt(0));
            Assert.assertEquals(rnd.nextShort(), record.getShort(1));
            Assert.assertEquals(rnd.nextByte(), record.getByte(2));
            Assert.assertEquals(rnd.nextDouble(), record.getDouble(3), 0.00001);
            Assert.assertEquals(rnd.nextFloat(), record.getFloat(4), 0.00001);
            Assert.assertEquals(rnd.nextLong(), record.getLong(5));
            TestUtils.assertEquals(rnd.nextChars(3), record.getStrA(6));
            TestUtils.assertEquals(rnd.nextChars(2), record.getSymA(7));
            Assert.assertEquals(rnd.nextBoolean(), record.getBool(8));

            rnd.nextChars(buffer, 1024 / 2);
            Assert.assertEquals(rnd.nextLong(), record.getDate(10));
        }
    }

    private void populateTable(Rnd rnd, long buffer, long timestamp, long increment, TableWriter writer) {
        for (int i = 0; i < 100; i++) {
            TableWriter.Row row = writer.newRow(timestamp);
            row.putInt(0, rnd.nextInt());
            row.putShort(1, rnd.nextShort());
            row.putByte(2, rnd.nextByte());
            row.putDouble(3, rnd.nextDouble());
            row.putFloat(4, rnd.nextFloat());
            row.putLong(5, rnd.nextLong());
            row.putStr(6, rnd.nextChars(3));
            row.putSym(7, rnd.nextChars(2));
            row.putBool(8, rnd.nextBoolean());
            rnd.nextChars(buffer, 1024 / 2);
            row.putBin(9, buffer, 1024);
            row.putDate(10, rnd.nextLong());
            row.append();
            timestamp += increment;
        }
        writer.commit();
    }

    private void testReloadAfterDropIndexedColumnBeforeIndexedColumn(String droppedIndexType, String keptIndexType) throws Exception {
        // Dropping the first column moves the second one into its slot of the pooled reader.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a SYMBOL INDEX TYPE " + droppedIndexType
                    + ", b SYMBOL INDEX TYPE " + keptIndexType + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00', 'x', 'x'), ('2024-01-02T00:00:00', 'x', 'x')");
            assertIndexScans("a");
            assertIndexScans("b");
            execute("ALTER TABLE t DROP COLUMN a");
            assertIndexScans("b");
        });
    }

    private void testReloadAfterTruncate(int partitionBy, long increment, boolean keepSymbolTables) {
        if (Os.isWindows()) {
            return;
        }
        final Rnd rnd = new Rnd();
        final int bufferSize = 1024;
        long buffer = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_DEFAULT);
        TableModel model = CreateTableTestUtils.getAllTypesModel(configuration, partitionBy);
        model.timestamp();
        AbstractCairoTest.create(model);

        long timestamp = 0;
        try (TableWriter writer = newOffPoolWriter(configuration, "all")) {
            try (TableReader reader = newOffPoolReader(configuration, "all")) {
                Assert.assertFalse(reader.reload());
            }

            populateTable(rnd, buffer, timestamp, increment, writer);
            rnd.reset();

            try (
                    TableReader reader = newOffPoolReader(configuration, "all");
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                final Record record = cursor.getRecord();
                assertTable(rnd, buffer, cursor, record);
                assertOpenPartitionCount(reader);

                if (keepSymbolTables) {
                    writer.truncateSoft();
                } else {
                    writer.truncate();
                }
                Assert.assertTrue(reader.reload());
                assertOpenPartitionCount(reader);
                cursor.toTop();
                Assert.assertFalse(cursor.hasNext());

                rnd.reset();
                populateTable(rnd, buffer, timestamp, increment, writer);
                Assert.assertTrue(reader.reload());
                assertOpenPartitionCount(reader);

                rnd.reset();
                cursor.toTop();
                assertTable(rnd, buffer, cursor, record);
                assertOpenPartitionCount(reader);
            }
        }
    }

    private void testReloadClearsIndexReaders(boolean isRewritten) throws Exception {
        // Dropping c moves a and b one slot left, b into a's slot. Closing (or rewriting) partition 0 clears its
        // index reader slots, so reload skips the closed partition and reopen creates fresh readers of each type.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, c INT, a SYMBOL INDEX TYPE POSTING, b SYMBOL INDEX TYPE BITMAP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T12:00:00', 1, 'x', 'x'), ('2024-01-02T12:00:00', 2, 'x', 'x')");
            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                final int a = reader.getMetadata().getColumnIndex("a");
                final int b = reader.getMetadata().getColumnIndex("b");
                reader.openPartition(0);
                final IndexReader aBwd = reader.getIndexReader(0, a, IndexReader.DIR_BACKWARD);
                final IndexReader aFwd = reader.getIndexReader(0, a, IndexReader.DIR_FORWARD);
                final IndexReader bBwd = reader.getIndexReader(0, b, IndexReader.DIR_BACKWARD);
                final IndexReader bFwd = reader.getIndexReader(0, b, IndexReader.DIR_FORWARD);
                final String expectedRowIds;
                if (isRewritten) {
                    // the row before 'x' merges into a new version of the partition, which shifts 'x' to row 1
                    execute("INSERT INTO t VALUES ('2024-01-01T06:00:00', 3, 'y', 'y')");
                    expectedRowIds = "1";
                } else {
                    reader.closePartitionByIndex(0);
                    Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_BACKWARD));
                    Assert.assertNull(reader.getIndexReaderIfExists(0, a, IndexReader.DIR_FORWARD));
                    Assert.assertNull(reader.getIndexReaderIfExists(0, b, IndexReader.DIR_BACKWARD));
                    Assert.assertNull(reader.getIndexReaderIfExists(0, b, IndexReader.DIR_FORWARD));
                    expectedRowIds = "0";
                }

                execute("ALTER TABLE t DROP COLUMN c");
                Assert.assertTrue(reader.reload());

                Assert.assertEquals(a - 1, reader.getMetadata().getColumnIndex("a"));
                Assert.assertEquals(b - 1, reader.getMetadata().getColumnIndex("b"));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, a - 1, IndexReader.DIR_FORWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b - 1, IndexReader.DIR_FORWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b, IndexReader.DIR_BACKWARD));
                Assert.assertNull(reader.getIndexReaderIfExists(0, b, IndexReader.DIR_FORWARD));

                reader.openPartition(0);
                Assert.assertNotSame(aBwd, reader.getIndexReader(0, a - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(aFwd, reader.getIndexReader(0, a - 1, IndexReader.DIR_FORWARD));
                Assert.assertNotSame(bBwd, reader.getIndexReader(0, b - 1, IndexReader.DIR_BACKWARD));
                Assert.assertNotSame(bFwd, reader.getIndexReader(0, b - 1, IndexReader.DIR_FORWARD));
                Assert.assertEquals(expectedRowIds, indexRowIds(reader, 0, a - 1, IndexReader.DIR_BACKWARD));
                Assert.assertEquals(expectedRowIds, indexRowIds(reader, 0, a - 1, IndexReader.DIR_FORWARD));
                Assert.assertEquals(expectedRowIds, indexRowIds(reader, 0, b - 1, IndexReader.DIR_BACKWARD));
                Assert.assertEquals(expectedRowIds, indexRowIds(reader, 0, b - 1, IndexReader.DIR_FORWARD));
            }
        });
    }

    private void testTruncateInsertReload(int partitionBy, long increment, boolean keepSymbolTables) {
        if (Os.isWindows()) {
            return;
        }

        final Rnd rnd = new Rnd();
        final int bufferSize = 1024;
        int timestampType = TestUtils.generateRandom(LOG).nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO;
        TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        increment = timestampDriver.fromMicros(increment);
        long buffer = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_DEFAULT);
        TableModel model = CreateTableTestUtils.getAllTypesModel(configuration, partitionBy);
        model.timestamp(timestampType);
        AbstractCairoTest.create(model);

        long timestamp = 0;
        try (TableWriter writer = newOffPoolWriter(configuration, "all")) {
            try (TableReader reader = newOffPoolReader(configuration, "all")) {
                Assert.assertFalse(reader.reload());
            }

            populateTable(rnd, buffer, timestamp, increment, writer);
            rnd.reset();

            try (
                    TableReader reader = newOffPoolReader(configuration, "all");
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                final Record record = cursor.getRecord();
                assertTable(rnd, buffer, cursor, record);
                assertOpenPartitionCount(reader);

                if (keepSymbolTables) {
                    writer.truncateSoft();
                } else {
                    writer.truncate();
                }

                // Write different data
                rnd.reset(123, 123);
                populateTable(rnd, buffer, timestamp, increment / 2, writer);
                Assert.assertTrue(reader.reload());
                assertOpenPartitionCount(reader);

                // Assert the data is what was written the second time
                rnd.reset(123, 123);
                cursor.toTop();
                assertTable(rnd, buffer, cursor, record);
                assertOpenPartitionCount(reader);
            }
        }
    }
}
