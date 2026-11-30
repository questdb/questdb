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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ColumnVersionWriter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.idx.BitmapIndexBwdReader;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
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
    public void testReloadAfterAddColumnOntoSlotOfColumnDroppedWhileClosed() throws Exception {
        testReloadAfterAddColumnOntoSlotOfDroppedColumn(false);
    }

    @Test
    public void testReloadAfterAddColumnOntoSlotOfColumnDroppedWhileOpen() throws Exception {
        testReloadAfterAddColumnOntoSlotOfDroppedColumn(true);
    }

    @Test
    public void testReloadAfterDropBitmapIndexedColumnBeforePostingIndexedColumn() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumn("BITMAP", "POSTING");
    }

    @Test
    public void testReloadAfterDropBitmapIndexedColumnBeforePostingIndexedColumnOfClosedPartition() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumnOfClosedPartition("BITMAP", "POSTING");
    }

    @Test
    public void testReloadAfterDropPostingIndexedColumnBeforeBitmapIndexedColumn() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumn("POSTING", "BITMAP");
    }

    @Test
    public void testReloadAfterDropPostingIndexedColumnBeforeBitmapIndexedColumnOfClosedPartition() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumnOfClosedPartition("POSTING", "BITMAP");
    }

    @Test
    public void testReloadAfterIndexTypeChangeBitmapToPostingOnClosedParquetPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition("BITMAP", "POSTING", true);
    }

    @Test
    public void testReloadAfterIndexTypeChangeBitmapToPostingOnClosedPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition("BITMAP", "POSTING", false);
    }

    @Test
    public void testReloadAfterIndexTypeChangePostingToBitmapOnClosedParquetPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition("POSTING", "BITMAP", true);
    }

    @Test
    public void testReloadAfterIndexTypeChangePostingToBitmapOnClosedPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition("POSTING", "BITMAP", false);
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

    private static void assertIndexReader(
            TableReader reader,
            int columnIndex,
            int direction,
            Class<?> expectedClass,
            int key,
            LongList expectedRows
    ) {
        final IndexReader indexReader = reader.getIndexReader(0, columnIndex, direction);
        Assert.assertSame(expectedClass, indexReader.getClass());
        final LongList rows = new LongList();
        try (RowCursor cursor = indexReader.getCursor(key, 0, reader.getPartitionRowCount(0) - 1)) {
            while (cursor.hasNext()) {
                rows.add(cursor.next());
            }
        }
        Assert.assertEquals(expectedRows, rows);
    }

    /**
     * Opens the first partition and checks both index readers of the column: their type and the partition rows they
     * list for the symbol.
     */
    private static void assertIndexReaders(TableReader reader, String column, String indexType, String symbol, long... expectedRowsAsc) {
        Assert.assertTrue(reader.openPartition(0) > 0);
        final int columnIndex = reader.getMetadata().getColumnIndex(column);
        final int key = TableUtils.toIndexKey(reader.getSymbolMapReader(columnIndex).keyOf(symbol));
        final boolean isBitmap = "BITMAP".equals(indexType);
        final LongList asc = new LongList();
        final LongList desc = new LongList();
        for (int i = 0, n = expectedRowsAsc.length; i < n; i++) {
            asc.add(expectedRowsAsc[i]);
            desc.add(expectedRowsAsc[n - 1 - i]);
        }
        assertIndexReader(reader, columnIndex, IndexReader.DIR_FORWARD,
                isBitmap ? BitmapIndexFwdReader.class : PostingIndexFwdReader.class, key, asc);
        assertIndexReader(reader, columnIndex, IndexReader.DIR_BACKWARD,
                isBitmap ? BitmapIndexBwdReader.class : PostingIndexBwdReader.class, key, desc);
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

    /**
     * Writes a row out of order into the first partition, which rewrites it under a new name txn, and runs the
     * statements: the reader sees the partition closed when it applies their metadata transition, either from an
     * earlier reload or from the same one.
     */
    private void rewritePartitionThenAlter(
            TableReader reader,
            boolean isClosedBeforeTransition,
            String o3Insert,
            String... statements
    ) throws Exception {
        execute(o3Insert);
        drainWalQueue();
        if (isClosedBeforeTransition) {
            reader.reload();
            Assert.assertEquals(-1, reader.getPartitionRowCount(0));
        } else {
            Assert.assertTrue(reader.getPartitionRowCount(0) > -1);
        }
        for (String statement : statements) {
            execute(statement);
        }
        drainWalQueue();
        reader.reload();
        Assert.assertEquals(-1, reader.getPartitionRowCount(0));
    }

    private void testReloadAfterAddColumnOntoSlotOfDroppedColumn(boolean isDroppedWhileOpen) throws Exception {
        // the added column takes the slot of the dropped last column, without a reader column list resize
        testReloadOnClosedPartition((table, isWal, isClosedBeforeTransition) -> {
            execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP, w INT, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY "
                    + (isWal ? "WAL" : "BYPASS WAL"));
            execute("INSERT INTO " + table + """
                     VALUES
                        (1, '2024-01-01T00:00:00.000000Z', 10, 'a'),
                        (2, '2024-01-01T02:00:00.000000Z', 20, 'b'),
                        (3, '2024-01-02T00:00:00.000000Z', 30, 'a')
                    """);
            drainWalQueue();
            try (TableReader reader = getReader(table)) {
                assertIndexReaders(reader, "s", "POSTING", "a", 0);
                if (isDroppedWhileOpen) {
                    execute("ALTER TABLE " + table + " DROP COLUMN s");
                    drainWalQueue();
                    reader.reload();
                    Assert.assertTrue(reader.getPartitionRowCount(0) > -1);
                    rewritePartitionThenAlter(
                            reader,
                            isClosedBeforeTransition,
                            "INSERT INTO " + table + " VALUES (4, '2024-01-01T01:00:00.000000Z', 40)",
                            "ALTER TABLE " + table + " ADD COLUMN s2 SYMBOL INDEX TYPE BITMAP"
                    );
                } else {
                    rewritePartitionThenAlter(
                            reader,
                            isClosedBeforeTransition,
                            "INSERT INTO " + table + " VALUES (4, '2024-01-01T01:00:00.000000Z', 40, NULL)",
                            "ALTER TABLE " + table + " DROP COLUMN s",
                            "ALTER TABLE " + table + " ADD COLUMN s2 SYMBOL INDEX TYPE BITMAP"
                    );
                }
                execute("INSERT INTO " + table + " VALUES (5, '2024-01-01T01:30:00.000000Z', 50, 'a')");
                drainWalQueue();
                reader.reload();
                Assert.assertEquals(-1, reader.getPartitionRowCount(0));
                assertIndexReaders(reader, "s2", "BITMAP", "a", 2);
            }
            assertQuery("SELECT * FROM " + table)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            v\tts\tw\ts2
                            1\t2024-01-01T00:00:00.000000Z\t10\t
                            4\t2024-01-01T01:00:00.000000Z\t40\t
                            5\t2024-01-01T01:30:00.000000Z\t50\ta
                            2\t2024-01-01T02:00:00.000000Z\t20\t
                            3\t2024-01-02T00:00:00.000000Z\t30\t
                            """);
            assertQuery("SELECT v, ts FROM " + table + " WHERE s2 = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            5\t2024-01-01T01:30:00.000000Z
                            """);
        });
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

    private void testReloadAfterDropIndexedColumnBeforeIndexedColumnOfClosedPartition(String droppedIndexType, String keptIndexType) throws Exception {
        testReloadOnClosedPartition((table, isWal, isClosedBeforeTransition) -> {
            execute("CREATE TABLE " + table + " (v INT, a SYMBOL INDEX TYPE " + droppedIndexType + ", b SYMBOL INDEX TYPE "
                    + keptIndexType + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
            execute("INSERT INTO " + table + """
                     VALUES
                        (1, 'a', 'b', '2024-01-01T00:00:00.000000Z'),
                        (2, 'a2', 'b2', '2024-01-01T02:00:00.000000Z'),
                        (3, 'a', 'b', '2024-01-02T00:00:00.000000Z')
                    """);
            drainWalQueue();
            try (TableReader reader = getReader(table)) {
                assertIndexReaders(reader, "a", droppedIndexType, "a", 0);
                rewritePartitionThenAlter(
                        reader,
                        isClosedBeforeTransition,
                        "INSERT INTO " + table + " VALUES (4, 'a', 'b', '2024-01-01T01:00:00.000000Z')",
                        "ALTER TABLE " + table + " DROP COLUMN a"
                );
                Assert.assertEquals(1, reader.getMetadata().getColumnIndex("b"));
                assertIndexReaders(reader, "b", keptIndexType, "b", 0, 1);
            }
            assertQuery("SELECT * FROM " + table)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            v\tb\tts
                            1\tb\t2024-01-01T00:00:00.000000Z
                            4\tb\t2024-01-01T01:00:00.000000Z
                            2\tb2\t2024-01-01T02:00:00.000000Z
                            3\tb\t2024-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT v, ts FROM " + table + " WHERE b = 'b'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            4\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-02T00:00:00.000000Z
                            """);
        });
    }

    private void testReloadAfterIndexTypeChangeOnClosedPartition(String fromIndexType, String toIndexType, boolean isParquet) throws Exception {
        testReloadOnClosedPartition((table, isWal, isClosedBeforeTransition) -> {
            execute("CREATE TABLE " + table + " (s SYMBOL INDEX TYPE " + fromIndexType + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY "
                    + (isWal ? "WAL" : "BYPASS WAL"));
            execute("INSERT INTO " + table + """
                     VALUES
                        ('a', 1, '2024-01-01T00:00:00.000000Z'),
                        ('b', 2, '2024-01-01T02:00:00.000000Z'),
                        ('a', 3, '2024-01-02T00:00:00.000000Z')
                    """);
            if (isParquet) {
                execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            }
            drainWalQueue();
            try (TableReader reader = getReader(table)) {
                assertIndexReaders(reader, "s", fromIndexType, "a", 0);
                rewritePartitionThenAlter(
                        reader,
                        isClosedBeforeTransition,
                        "INSERT INTO " + table + " VALUES ('a', 4, '2024-01-01T01:00:00.000000Z')",
                        "ALTER TABLE " + table + " ALTER COLUMN s DROP INDEX",
                        "ALTER TABLE " + table + " ALTER COLUMN s ADD INDEX TYPE " + toIndexType
                );
                assertIndexReaders(reader, "s", toIndexType, "a", 0, 1);
            }
            assertQuery("SELECT * FROM " + table)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            s\tv\tts
                            a\t1\t2024-01-01T00:00:00.000000Z
                            a\t4\t2024-01-01T01:00:00.000000Z
                            b\t2\t2024-01-01T02:00:00.000000Z
                            a\t3\t2024-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT v, ts FROM " + table + " WHERE s = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            4\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-02T00:00:00.000000Z
                            """);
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

    /**
     * Runs the scenario on WAL and non-WAL tables, with the first partition closed in the reader before the metadata
     * transition and by the reload that applies it.
     */
    private void testReloadOnClosedPartition(ClosedPartitionScenario scenario) throws Exception {
        // the production default: an O3 write rewrites the partition under a new name txn, which closes it in the
        // reader, instead of appending a piece to it
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            for (int mode = 0; mode < 4; mode++) {
                final boolean isWal = mode < 2;
                final boolean isClosedBeforeTransition = (mode & 1) == 0;
                final String table = (isWal ? "wal" : "non_wal") + (isClosedBeforeTransition ? "_closed_before_reload" : "_closed_by_reload");
                try {
                    scenario.run(table, isWal, isClosedBeforeTransition);
                } catch (Throwable th) {
                    throw new AssertionError("table " + table, th);
                }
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

    @FunctionalInterface
    private interface ClosedPartitionScenario {
        void run(String table, boolean isWal, boolean isClosedBeforeTransition) throws Exception;
    }
}
