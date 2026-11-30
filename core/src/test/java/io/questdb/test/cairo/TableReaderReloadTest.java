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
import io.questdb.cairo.IndexType;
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
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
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
    private static final boolean[] BOOLEANS = {false, true};
    // the row createIndexedTable() leaves out of the first partition, between its two rows
    private static final String O3_INSERT = "INSERT INTO %s VALUES (4, '2024-01-01T01:00:00.000000Z', 'x', 'x')";
    private static final String[] TIMESTAMPS_OF_X_AFTER_O3_INSERT = {
            "2024-01-01T00:00:00.000000Z",
            "2024-01-01T01:00:00.000000Z",
            "2024-01-02T00:00:00.000000Z"
    };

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
        testReloadAfterDropIndexedColumnBeforeIndexedColumn(IndexType.BITMAP, IndexType.POSTING);
    }

    @Test
    public void testReloadAfterDropBitmapIndexedColumnBeforePostingIndexedColumnOfClosedPartition() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumnOfClosedPartition(IndexType.BITMAP, IndexType.POSTING);
    }

    @Test
    public void testReloadAfterDropPostingIndexedColumnBeforeBitmapIndexedColumn() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumn(IndexType.POSTING, IndexType.BITMAP);
    }

    @Test
    public void testReloadAfterDropPostingIndexedColumnBeforeBitmapIndexedColumnOfClosedPartition() throws Exception {
        testReloadAfterDropIndexedColumnBeforeIndexedColumnOfClosedPartition(IndexType.POSTING, IndexType.BITMAP);
    }

    @Test
    public void testReloadAfterIndexTypeChangeBetweenPostingEncodingsOnClosedPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition(IndexType.POSTING_DELTA, IndexType.POSTING_EF);
    }

    @Test
    public void testReloadAfterIndexTypeChangeBitmapToPostingOnClosedPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition(IndexType.BITMAP, IndexType.POSTING);
    }

    @Test
    public void testReloadAfterIndexTypeChangePostingToBitmapOnClosedPartition() throws Exception {
        testReloadAfterIndexTypeChangeOnClosedPartition(IndexType.POSTING, IndexType.BITMAP);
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
            Class<? extends IndexReader> expectedClass,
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
     * Opens the first partition and checks both index readers of the column there: they are of the index type and
     * list the rows of the partition that hold 'x'.
     */
    private static void assertIndexReaders(TableReader reader, String column, byte indexType, long... rowsOfX) {
        Assert.assertTrue(reader.openPartition(0) > 0);
        final int columnIndex = reader.getMetadata().getColumnIndex(column);
        final int key = TableUtils.toIndexKey(reader.getSymbolMapReader(columnIndex).keyOf("x"));
        final LongList ascending = new LongList();
        final LongList descending = new LongList();
        for (int i = 0, n = rowsOfX.length; i < n; i++) {
            ascending.add(rowsOfX[i]);
            descending.add(rowsOfX[n - 1 - i]);
        }
        final boolean isBitmap = IndexType.isBitmap(indexType);
        Assert.assertTrue(isBitmap || IndexType.isPosting(indexType));
        assertIndexReader(
                reader,
                columnIndex,
                IndexReader.DIR_FORWARD,
                isBitmap ? BitmapIndexFwdReader.class : PostingIndexFwdReader.class,
                key,
                ascending
        );
        assertIndexReader(
                reader,
                columnIndex,
                IndexReader.DIR_BACKWARD,
                isBitmap ? BitmapIndexBwdReader.class : PostingIndexBwdReader.class,
                key,
                descending
        );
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

    /**
     * Makes the reader cache both index readers of the column in the first partition, the state a metadata
     * transition must not carry over to a column of another index type.
     */
    private static void cacheIndexReaders(TableReader reader, String column, byte indexType) {
        assertIndexReaders(reader, column, indexType, 0);
    }

    /**
     * Creates a table of the columns {@code v}, {@code ts} and the indexed symbols {@code a} and {@code b}. Its first
     * partition holds 'x' in its first row and 'y' in its second, and leaves a gap for {@link #O3_INSERT}.
     */
    private static void createIndexedTable(
            String table,
            boolean isWal,
            boolean isParquet,
            byte aIndexType,
            byte bIndexType
    ) throws SqlException {
        execute("""
                CREATE TABLE %s (v INT, ts TIMESTAMP, a SYMBOL INDEX TYPE %s, b SYMBOL INDEX TYPE %s)
                TIMESTAMP(ts) PARTITION BY DAY %s
                """.formatted(table, IndexType.nameOf(aIndexType), IndexType.nameOf(bIndexType), isWal ? "WAL" : "BYPASS WAL"));
        execute("""
                INSERT INTO %s VALUES
                    (1, '2024-01-01T00:00:00.000000Z', 'x', 'x'),
                    (2, '2024-01-01T02:00:00.000000Z', 'y', 'y'),
                    (3, '2024-01-02T00:00:00.000000Z', 'x', 'x')
                """.formatted(table));
        if (isParquet) {
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        }
        drainWalQueue();
    }

    private static long readColumnVersionFileVersion(TableToken token) {
        try (
                Path path = new Path().of(configuration.getDbRoot()).concat(token).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                ColumnVersionReader columnVersionReader = new ColumnVersionReader().ofRO(configuration.getFilesFacade(), path.$())
        ) {
            return columnVersionReader.readUnsafe();
        }
    }

    /**
     * Asserts that the forward and the backward index scan of the column find 'x' at the timestamps.
     */
    private void assertIndexScans(String table, String column, String... timestampsOfX) throws Exception {
        final StringSink ascending = new StringSink();
        final StringSink descending = new StringSink();
        ascending.put("ts\t").put(column).put('\n');
        descending.put(ascending);
        for (int i = 0, n = timestampsOfX.length; i < n; i++) {
            ascending.put(timestampsOfX[i]).put("\tx\n");
            descending.put(timestampsOfX[n - 1 - i]).put("\tx\n");
        }
        assertQuery("SELECT ts, " + column + " FROM " + table + " WHERE " + column + " = 'x'")
                .noLeakCheck()
                .timestamp("ts")
                .withPlanContaining("Index forward scan on: " + column)
                .returns(ascending);
        assertQuery("SELECT ts, " + column + " FROM " + table + " WHERE " + column + " = 'x' ORDER BY ts DESC")
                .noLeakCheck()
                .timestampDesc("ts")
                .withPlanContaining("Index backward scan on: " + column)
                .returns(descending);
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
     * statements. The reader finds the partition closed when it applies their metadata transition: closed by an
     * earlier reload, or by the one that applies the transition.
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
        // c takes the slot of b, the last column, within the reader's column list
        testReloadOnClosedPartition((table, isWal, isParquet, isClosedBeforeTransition) -> {
            createIndexedTable(table, isWal, isParquet, IndexType.BITMAP, IndexType.POSTING);
            try (TableReader reader = getReader(table)) {
                cacheIndexReaders(reader, "b", IndexType.POSTING);
                final String addColumn = "ALTER TABLE " + table + " ADD COLUMN c SYMBOL INDEX TYPE BITMAP";
                if (isDroppedWhileOpen) {
                    execute("ALTER TABLE " + table + " DROP COLUMN b");
                    drainWalQueue();
                    reader.reload();
                    Assert.assertTrue(reader.getPartitionRowCount(0) > -1);
                    rewritePartitionThenAlter(
                            reader,
                            isClosedBeforeTransition,
                            "INSERT INTO " + table + " VALUES (4, '2024-01-01T01:00:00.000000Z', 'x')",
                            addColumn
                    );
                } else {
                    rewritePartitionThenAlter(
                            reader,
                            isClosedBeforeTransition,
                            O3_INSERT.formatted(table),
                            "ALTER TABLE " + table + " DROP COLUMN b",
                            addColumn
                    );
                }
                Assert.assertEquals(3, reader.getMetadata().getColumnIndex("c"));
                // reopening a partition without the column drops its index readers, so c needs a value there
                execute("INSERT INTO " + table + " VALUES (5, '2024-01-01T01:30:00.000000Z', 'y', 'x')");
                drainWalQueue();
                reader.reload();
                Assert.assertEquals(-1, reader.getPartitionRowCount(0));
                assertIndexReaders(reader, "c", IndexType.BITMAP, 2);
            }
            assertIndexScans(table, "c", "2024-01-01T01:30:00.000000Z");
        });
    }

    private void testReloadAfterDropIndexedColumnBeforeIndexedColumn(byte droppedIndexType, byte keptIndexType) throws Exception {
        // Dropping the first column moves the second one into its slot of the pooled reader.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a SYMBOL INDEX TYPE " + IndexType.nameOf(droppedIndexType)
                    + ", b SYMBOL INDEX TYPE " + IndexType.nameOf(keptIndexType) + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00', 'x', 'x'), ('2024-01-02T00:00:00', 'x', 'x')");
            final String[] timestampsOfX = {"2024-01-01T00:00:00.000000Z", "2024-01-02T00:00:00.000000Z"};
            assertIndexScans("t", "a", timestampsOfX);
            assertIndexScans("t", "b", timestampsOfX);
            execute("ALTER TABLE t DROP COLUMN a");
            assertIndexScans("t", "b", timestampsOfX);
        });
    }

    private void testReloadAfterDropIndexedColumnBeforeIndexedColumnOfClosedPartition(
            byte droppedIndexType,
            byte keptIndexType
    ) throws Exception {
        // dropping a moves b into its slot
        testReloadOnClosedPartition((table, isWal, isParquet, isClosedBeforeTransition) -> {
            createIndexedTable(table, isWal, isParquet, droppedIndexType, keptIndexType);
            try (TableReader reader = getReader(table)) {
                cacheIndexReaders(reader, "a", droppedIndexType);
                rewritePartitionThenAlter(
                        reader,
                        isClosedBeforeTransition,
                        O3_INSERT.formatted(table),
                        "ALTER TABLE " + table + " DROP COLUMN a"
                );
                Assert.assertEquals(2, reader.getMetadata().getColumnIndex("b"));
                assertIndexReaders(reader, "b", keptIndexType, 0, 1);
            }
            assertIndexScans(table, "b", TIMESTAMPS_OF_X_AFTER_O3_INSERT);
        });
    }

    private void testReloadAfterIndexTypeChangeOnClosedPartition(byte fromIndexType, byte toIndexType) throws Exception {
        testReloadOnClosedPartition((table, isWal, isParquet, isClosedBeforeTransition) -> {
            createIndexedTable(table, isWal, isParquet, fromIndexType, fromIndexType);
            try (TableReader reader = getReader(table)) {
                cacheIndexReaders(reader, "b", fromIndexType);
                rewritePartitionThenAlter(
                        reader,
                        isClosedBeforeTransition,
                        O3_INSERT.formatted(table),
                        "ALTER TABLE " + table + " ALTER COLUMN b DROP INDEX",
                        "ALTER TABLE " + table + " ALTER COLUMN b ADD INDEX TYPE " + IndexType.nameOf(toIndexType)
                );
                assertIndexReaders(reader, "b", toIndexType, 0, 1);
            }
            assertIndexScans(table, "b", TIMESTAMPS_OF_X_AFTER_O3_INSERT);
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
     * Runs the scenario on a WAL and a non-WAL table, with a native and a Parquet first partition, which the reader
     * finds closed before the metadata transition or which the reload that applies the transition closes. Each run
     * has a table of its own, and the failure names every run that failed.
     */
    private void testReloadOnClosedPartition(ClosedPartitionScenario scenario) throws Exception {
        // the production default: an O3 write rewrites the partition under a new name txn, which closes it in the
        // reader, instead of appending a piece to it
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            AssertionError failure = null;
            for (boolean isWal : BOOLEANS) {
                for (boolean isParquet : BOOLEANS) {
                    for (boolean isClosedBeforeTransition : BOOLEANS) {
                        final String table = (isWal ? "wal" : "non_wal")
                                + (isParquet ? "_parquet" : "_native")
                                + (isClosedBeforeTransition ? "_closed_before_reload" : "_closed_by_reload");
                        try {
                            scenario.run(table, isWal, isParquet, isClosedBeforeTransition);
                        } catch (Throwable th) {
                            if (failure == null) {
                                failure = new AssertionError("scenario failed on the tables in the suppressed failures");
                            }
                            failure.addSuppressed(new AssertionError(table, th));
                        }
                    }
                }
            }
            if (failure != null) {
                throw failure;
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
        void run(String table, boolean isWal, boolean isParquet, boolean isClosedBeforeTransition) throws Exception;
    }
}
