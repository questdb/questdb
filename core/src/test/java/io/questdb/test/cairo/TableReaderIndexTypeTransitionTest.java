/*******************************************************************************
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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.BitmapIndexBwdReader;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.LongList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * A reader keeps the index readers of a closed partition for reuse when the partition reopens. A metadata
 * transition can hand their slot to a column with another index type, BITMAP or POSTING, and reopening the
 * partition must then build readers of the new type.
 */
@RunWith(Parameterized.class)
public class TableReaderIndexTypeTransitionTest extends AbstractCairoTest {
    private static final String O3_INSERT_SINGLE_SYMBOL = "INSERT INTO t VALUES ('a', 4, '2024-01-01T01:00:00.000000Z')";
    private final boolean isClosedBeforeTransition;
    private final boolean isWal;

    public TableReaderIndexTypeTransitionTest(WalMode walMode, boolean isClosedBeforeTransition) {
        this.isWal = walMode == WalMode.WITH_WAL;
        this.isClosedBeforeTransition = isClosedBeforeTransition;
    }

    @Parameterized.Parameters(name = "{0}, closedBeforeTransition={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {WalMode.WITH_WAL, true},
                {WalMode.WITH_WAL, false},
                {WalMode.NO_WAL, true},
                {WalMode.NO_WAL, false},
        });
    }

    @Override
    public void setUp() {
        super.setUp();
        // the production default: an O3 write rewrites the partition under a new name txn, which closes it in
        // the reader
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
    }

    @Test
    public void testAddColumnOntoSlotOfColumnDroppedWhileOpen() throws Exception {
        assertMemoryLeak(() -> {
            createDroppedSlotTable();
            try (TableReader reader = getReader("t")) {
                cacheIndexReaders(reader, "s", "POSTING");
                execute("ALTER TABLE t DROP COLUMN s");
                drainWalQueue();
                reader.reload();
                Assert.assertTrue(reader.getPartitionRowCount(0) > -1);
                rewritePartitionThenAlter(
                        reader,
                        "INSERT INTO t VALUES (4, '2024-01-01T01:00:00.000000Z', 40)",
                        "ALTER TABLE t ADD COLUMN s2 SYMBOL INDEX TYPE BITMAP"
                );
                insertSecondSymbolIntoClosedPartition(reader);
                assertIndexReaders(reader, "s2", "BITMAP", "a", 2);
            }
            assertSecondSymbolQueries();
        });
    }

    @Test
    public void testAddColumnOntoSlotOfColumnDroppedWhileClosed() throws Exception {
        assertMemoryLeak(() -> {
            createDroppedSlotTable();
            try (TableReader reader = getReader("t")) {
                cacheIndexReaders(reader, "s", "POSTING");
                rewritePartitionThenAlter(
                        reader,
                        "INSERT INTO t VALUES (4, '2024-01-01T01:00:00.000000Z', 40, NULL)",
                        "ALTER TABLE t DROP COLUMN s",
                        "ALTER TABLE t ADD COLUMN s2 SYMBOL INDEX TYPE BITMAP"
                );
                insertSecondSymbolIntoClosedPartition(reader);
                assertIndexReaders(reader, "s2", "BITMAP", "a", 2);
            }
            assertSecondSymbolQueries();
        });
    }

    @Test
    public void testDropColumnShiftsBitmapOntoPostingSlot() throws Exception {
        assertDropColumnShift("POSTING", "BITMAP");
    }

    @Test
    public void testDropColumnShiftsPostingOntoBitmapSlot() throws Exception {
        assertDropColumnShift("BITMAP", "POSTING");
    }

    @Test
    public void testIndexTypeChangeBitmapToPosting() throws Exception {
        assertIndexTypeChange("BITMAP", "POSTING");
    }

    @Test
    public void testIndexTypeChangePostingToBitmap() throws Exception {
        assertIndexTypeChange("POSTING", "BITMAP");
    }

    @Test
    public void testParquetPartitionIndexTypeChangeBitmapToPosting() throws Exception {
        assertParquetIndexTypeChange("BITMAP", "POSTING");
    }

    @Test
    public void testParquetPartitionIndexTypeChangePostingToBitmap() throws Exception {
        assertParquetIndexTypeChange("POSTING", "BITMAP");
    }

    private static void assertIndexReader(TableReader reader, int columnIndex, int direction, Class<?> expectedClass, int key, LongList expectedRows) {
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

    private static void cacheIndexReaders(TableReader reader, String column, String indexType) {
        assertIndexReaders(reader, column, indexType, "a", 0);
    }

    private void assertDropColumnShift(String droppedType, String shiftedType) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, a SYMBOL INDEX TYPE " + droppedType + ", b SYMBOL INDEX TYPE " + shiftedType
                    + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause());
            execute("""
                    INSERT INTO t VALUES
                        (1, 'a', 'b', '2024-01-01T00:00:00.000000Z'),
                        (2, 'a2', 'b2', '2024-01-01T02:00:00.000000Z'),
                        (3, 'a', 'b', '2024-01-02T00:00:00.000000Z')
                    """);
            drainWalQueue();
            try (TableReader reader = getReader("t")) {
                cacheIndexReaders(reader, "a", droppedType);
                rewritePartitionThenAlter(
                        reader,
                        "INSERT INTO t VALUES (4, 'a', 'b', '2024-01-01T01:00:00.000000Z')",
                        "ALTER TABLE t DROP COLUMN a"
                );
                Assert.assertEquals(1, reader.getMetadata().getColumnIndex("b"));
                assertIndexReaders(reader, "b", shiftedType, "b", 0, 1);
            }
            assertQuery("SELECT * FROM t")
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
            assertQuery("SELECT v, ts FROM t WHERE b = 'b'")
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

    private void assertIndexTypeChange(String fromType, String toType) throws Exception {
        assertMemoryLeak(() -> {
            createSingleSymbolTable(fromType);
            try (TableReader reader = getReader("t")) {
                cacheIndexReaders(reader, "s", fromType);
                rewritePartitionThenAlter(
                        reader,
                        O3_INSERT_SINGLE_SYMBOL,
                        "ALTER TABLE t ALTER COLUMN s DROP INDEX",
                        "ALTER TABLE t ALTER COLUMN s ADD INDEX TYPE " + toType
                );
                assertIndexReaders(reader, "s", toType, "a", 0, 1);
            }
            assertSingleSymbolQueries();
        });
    }

    private void assertParquetIndexTypeChange(String fromType, String toType) throws Exception {
        assertMemoryLeak(() -> {
            createSingleSymbolTable(fromType);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            try (TableReader reader = getReader("t")) {
                cacheIndexReaders(reader, "s", fromType);
                rewritePartitionThenAlter(
                        reader,
                        O3_INSERT_SINGLE_SYMBOL,
                        "ALTER TABLE t ALTER COLUMN s DROP INDEX",
                        "ALTER TABLE t ALTER COLUMN s ADD INDEX TYPE " + toType
                );
                assertIndexReaders(reader, "s", toType, "a", 0, 1);
            }
            assertSingleSymbolQueries();
        });
    }

    private void assertSecondSymbolQueries() throws Exception {
        assertQuery("SELECT * FROM t")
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
        assertQuery("SELECT v, ts FROM t WHERE s2 = 'a'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("""
                        v\tts
                        5\t2024-01-01T01:30:00.000000Z
                        """);
    }

    private void assertSingleSymbolQueries() throws Exception {
        assertQuery("SELECT * FROM t")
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
        assertQuery("SELECT v, ts FROM t WHERE s = 'a'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("""
                        v\tts
                        1\t2024-01-01T00:00:00.000000Z
                        4\t2024-01-01T01:00:00.000000Z
                        3\t2024-01-02T00:00:00.000000Z
                        """);
    }

    private void createDroppedSlotTable() throws Exception {
        execute("CREATE TABLE t (v INT, ts TIMESTAMP, w INT, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY " + walClause());
        execute("""
                INSERT INTO t VALUES
                    (1, '2024-01-01T00:00:00.000000Z', 10, 'a'),
                    (2, '2024-01-01T02:00:00.000000Z', 20, 'b'),
                    (3, '2024-01-02T00:00:00.000000Z', 30, 'a')
                """);
        drainWalQueue();
    }

    private void createSingleSymbolTable(String indexType) throws Exception {
        execute("CREATE TABLE t (s SYMBOL INDEX TYPE " + indexType + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause());
        execute("""
                INSERT INTO t VALUES
                    ('a', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2, '2024-01-01T02:00:00.000000Z'),
                    ('a', 3, '2024-01-02T00:00:00.000000Z')
                """);
        drainWalQueue();
    }

    private void insertSecondSymbolIntoClosedPartition(TableReader reader) throws Exception {
        execute("INSERT INTO t VALUES (5, '2024-01-01T01:30:00.000000Z', 50, 'a')");
        drainWalQueue();
        reader.reload();
        Assert.assertEquals(-1, reader.getPartitionRowCount(0));
    }

    private void rewritePartitionThenAlter(TableReader reader, String o3Insert, String... alters) throws Exception {
        execute(o3Insert);
        drainWalQueue();
        if (isClosedBeforeTransition) {
            reader.reload();
            Assert.assertEquals(-1, reader.getPartitionRowCount(0));
        } else {
            Assert.assertTrue(reader.getPartitionRowCount(0) > -1);
        }
        for (String alter : alters) {
            execute(alter);
        }
        drainWalQueue();
        reader.reload();
        Assert.assertEquals(-1, reader.getPartitionRowCount(0));
    }

    private String walClause() {
        return isWal ? "WAL" : "BYPASS WAL";
    }
}
