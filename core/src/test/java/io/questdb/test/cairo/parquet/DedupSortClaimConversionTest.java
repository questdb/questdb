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

package io.questdb.test.cairo.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * A conversion keeps the dedup key order of the rows it copies wherever the rows are in it, see
 * {@link ParquetMetaFileReader#getRowGroupDedupSortVersion} and {@link TxReader#isPartitionDedupSorted}:
 * <ul>
 *     <li>native to parquet: a row group claims the table's dedup version when its rows are in key order, whether
 *     the source vouches for the order with the dedup sorted bit, or the encoder checks the rows;</li>
 *     <li>parquet to native: the partition takes the bit when its rows are in key order;</li>
 *     <li>composite or split to plain: the plain partition takes the bit when its pieces and folders claim the
 *     order and no two pieces share a timestamp.</li>
 * </ul>
 * Table {@code x} holds {@code ts, k LONG, v INT}, deduplicated by {@code (ts, k)}, and converts with row groups of
 * 4 rows.
 */
public class DedupSortClaimConversionTest extends AbstractCairoTest {
    private static final String DAY = "2024-01-01";
    // 12 rows of 2024-01-01 in three row groups of 4: in key order, out of key order (k 5 before 4 at 03:00),
    // and in key order again although 05:00 continues from the row group before
    private static final String ROWS = """
            ('2024-01-01T01:00:00.000000Z', 1, 1),
            ('2024-01-01T01:00:00.000000Z', 2, 2),
            ('2024-01-01T01:00:00.000000Z', 3, 3),
            ('2024-01-01T02:00:00.000000Z', 9, 4),
            ('2024-01-01T03:00:00.000000Z', 5, 5),
            ('2024-01-01T03:00:00.000000Z', 4, 6),
            ('2024-01-01T04:00:00.000000Z', 1, 7),
            ('2024-01-01T05:00:00.000000Z', 1, 8),
            ('2024-01-01T05:00:00.000000Z', 2, 9),
            ('2024-01-01T05:00:00.000000Z', 3, 10),
            ('2024-01-01T06:00:00.000000Z', 7, 11),
            ('2024-01-01T06:00:00.000000Z', 8, 12)
            """;

    @Before
    public void setRowGroupSize() {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
    }

    @Test
    public void testCompactionJobConversionToParquetChecksRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRowsOutOfKeyOrder(true);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, -1);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token(), day()));
                Assert.assertTrue("the request must dispatch the conversion", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertRowGroupClaims("cur\n-\ncur\n");
            assertRows();
        });
    }

    @Test
    public void testCompactionJobMergeOfSplitDayKeepsTheBit() throws Exception {
        assertMemoryLeak(() -> {
            createSplitDay();
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, -1);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(token(), day()));
                Assert.assertTrue("the request must dispatch the merge", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader(token())) {
                Assert.assertEquals("the day's folders must have become one", 2, reader.getTxFile().getPartitionCount());
            }
            assertPlainDay(true);
            assertDayRows();
        });
    }

    @Test
    public void testCompactionJobParquetCopyChecksRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRowsOutOfKeyOrder(true);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, -1);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetGeneration(token(), day()));
                Assert.assertTrue("the request must dispatch the copy", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader(token())) {
                final TxReader txFile = reader.getTxFile();
                Assert.assertTrue("the copy must be installed", txFile.isPartitionParquetGenerated(0));
                Assert.assertFalse(txFile.isPartitionParquet(0));
                Assert.assertEquals("cur\n-\ncur\n", readCopyClaims(reader));
            }
        });
    }

    @Test
    public void testCompactionJobRewriteOfCompositeDayKeepsTheBit() throws Exception {
        assertMemoryLeak(() -> {
            createCompositeDay(true);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, -1);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(token(), day()));
                Assert.assertTrue("the request must dispatch the rewrite", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertPlainDay(true);
            assertDayRows();
        });
    }

    @Test
    public void testCompactionJobRewriteOfCompositeDayWithStalePiecesLeavesTheBitClear() throws Exception {
        assertMemoryLeak(() -> {
            createCompositeDay(false);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, -1);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(token(), day()));
                Assert.assertTrue("the request must dispatch the rewrite", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertPlainDay(false);
        });
    }

    @Test
    public void testConversionOfCompositeDayToParquetChecksRowGroupsAcrossPieces() throws Exception {
        assertMemoryLeak(() -> {
            createCompositeDay(false);
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '" + DAY + "'");
            drainWalQueue();
            final String claims = readRowGroupClaims();
            // The row groups of the rows from before dedup claim no order, the ones of the backfill do.
            Assert.assertTrue(claims, claims.contains("cur"));
            Assert.assertTrue(claims, claims.contains("-"));
            Assert.assertFalse(claims, claims.contains("old"));
            assertDayRows();
        });
    }

    @Test
    public void testConversionOfLastPartitionToParquetChecksRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRowsOutOfKeyOrder(false);
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '" + DAY + "'");
            drainWalQueue();
            assertRowGroupClaims("cur\n-\ncur\n");
        });
    }

    @Test
    public void testConversionOfPartitionWithTheBitClaimsEveryRowGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
            // one commit: WAL apply sorts the rows of each timestamp by k
            execute("INSERT INTO x VALUES " + ROWS + ", ('2024-01-02T00:00:00.000000Z', 0, 99)");
            drainWalQueue();
            Assert.assertTrue(isDedupSorted());
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '" + DAY + "'");
            drainWalQueue();
            assertRowGroupClaims("cur\ncur\ncur\n");
        });
    }

    @Test
    public void testConversionToNativeLeavesTheBitClearForRowsOutOfKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRowsOutOfKeyOrder(true);
            convertBothWays();
            Assert.assertFalse(isDedupSorted());
            assertRows();
        });
    }

    @Test
    public void testConversionToNativeLeavesTheBitClearWithoutDedup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES ('2024-01-01T01:00:00.000000Z', 1, 1), ('2024-01-01T01:00:00.000000Z', 2, 2), ('2024-01-02T00:00:00.000000Z', 0, 99)");
            drainWalQueue();
            convertBothWays();
            Assert.assertFalse(isDedupSorted());
        });
    }

    @Test
    public void testConversionToNativeOfAColumnTopKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES ('2024-01-01T01:00:00.000000Z', 1, 1), ('2024-01-01T01:00:00.000000Z', 1, 2)");
            drainWalQueue();
            execute("ALTER TABLE x ADD COLUMN s VARCHAR");
            drainWalQueue();
            // NULL, the column top of the first two rows, sorts below every value
            execute("INSERT INTO x VALUES ('2024-01-01T01:00:00.000000Z', 1, 3, 'a'), ('2024-01-01T01:00:00.000000Z', 1, 4, 'abcdefghijklmnop'), ('2024-01-02T00:00:00.000000Z', 0, 99, 'z')");
            drainWalQueue();
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            drainWalQueue();
            Assert.assertFalse(isDedupSorted());
            convertBothWays();
            Assert.assertTrue(isDedupSorted());
            assertQuery("SELECT * FROM x").timestamp("ts").expectSize().returns("""
                    ts\tk\tv\ts
                    2024-01-01T01:00:00.000000Z\t1\t1\t
                    2024-01-01T01:00:00.000000Z\t1\t2\t
                    2024-01-01T01:00:00.000000Z\t1\t3\ta
                    2024-01-01T01:00:00.000000Z\t1\t4\tabcdefghijklmnop
                    2024-01-02T00:00:00.000000Z\t0\t99\tz
                    """);
        });
    }

    @Test
    public void testConversionToNativeOfAKeyColumnWithoutValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES ('2024-01-01T01:00:00.000000Z', 1, 1), ('2024-01-01T01:00:00.000000Z', 2, 2)");
            drainWalQueue();
            execute("ALTER TABLE x ADD COLUMN s VARCHAR");
            execute("INSERT INTO x VALUES ('2024-01-02T00:00:00.000000Z', 0, 99, 'z')");
            drainWalQueue();
            // 2024-01-01 holds no value of s: NULL in every row
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, s, k)");
            drainWalQueue();
            convertBothWays();
            Assert.assertTrue(isDedupSorted());
        });
    }

    @Test
    public void testConversionToNativeSetsTheBitOfRowsInKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT, s VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s, sym)");
            // 01:00 spans the first two row groups: the rows of one timestamp cross a row group boundary
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T01:00:00.000000Z', 1, 1, 'f', 'a'),
                    ('2024-01-01T01:00:00.000000Z', 2, 2, 'e', 'a'),
                    ('2024-01-01T01:00:00.000000Z', 3, 3, 'd', 'a'),
                    ('2024-01-01T01:00:00.000000Z', 4, 4, 'c', 'a'),
                    ('2024-01-01T01:00:00.000000Z', 5, 5, 'b', 'a'),
                    ('2024-01-01T01:00:00.000000Z', 6, 6, 'a', 'b'),
                    ('2024-01-01T01:00:00.000000Z', 7, 7, 'a', 'a'),
                    ('2024-01-01T02:00:00.000000Z', 8, 8, NULL, 'a'),
                    ('2024-01-02T00:00:00.000000Z', 0, 99, 'z', 'z')
                    """);
            drainWalQueue();
            Assert.assertTrue(isDedupSorted());
            convertBothWays();
            Assert.assertTrue(isDedupSorted());
            assertQuery("SELECT s, sym FROM x WHERE ts IN '" + DAY + "'").returns("""
                    s\tsym
                    a\ta
                    a\tb
                    b\ta
                    c\ta
                    d\ta
                    e\ta
                    f\ta
                    \ta
                    """);
        });
    }

    @Test
    public void testConversionToParquetChecksRowGroupsOfPartitionWithoutTheBit() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRowsOutOfKeyOrder(true);
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '" + DAY + "'");
            drainWalQueue();
            assertRowGroupClaims("cur\n-\ncur\n");
            assertRows();
        });
    }

    @Test
    public void testSquashPartitionsOfCompositeDayKeepsTheBit() throws Exception {
        assertMemoryLeak(() -> {
            createCompositeDay(true);
            execute("ALTER TABLE x SQUASH PARTITIONS");
            drainWalQueue();
            assertPlainDay(true);
            assertDayRows();
        });
    }

    @Test
    public void testSquashPartitionsOfCompositeDayWithStalePiecesLeavesTheBitClear() throws Exception {
        assertMemoryLeak(() -> {
            createCompositeDay(false);
            execute("ALTER TABLE x SQUASH PARTITIONS");
            drainWalQueue();
            assertPlainDay(false);
            assertDayRows();
        });
    }

    // the claims of the row groups of the parquet partition 2024-01-01, see readRowGroupClaims()
    private static void assertRowGroupClaims(String expected) {
        TestUtils.assertEquals(expected, readRowGroupClaims());
    }

    private static void convertBothWays() throws Exception {
        execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '" + DAY + "'");
        drainWalQueue();
        try (TableReader reader = engine.getReader(token())) {
            Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
        }
        execute("ALTER TABLE x CONVERT PARTITION TO NATIVE LIST '" + DAY + "'");
        drainWalQueue();
        try (TableReader reader = engine.getReader(token())) {
            Assert.assertFalse(reader.getTxFile().isPartitionParquet(0));
        }
    }

    // 2024-01-01 made composite by a backfill into its middle, with dedup by (ts, k), and 2024-01-02 so it is never
    // the active partition. The day holds two rows a timestamp, k 2 and then k 1, and the backfill one row a
    // timestamp. With isDedup, dedup is on from the start: WAL apply sorts the rows by k, and every piece claims the
    // table's dedup version. Without it, dedup comes on before the backfill: the rows stay out of key order, and the
    // pieces cut from them claim nothing.
    private static void createCompositeDay(boolean isDedup) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        // a small piece floor, so the backfill cuts the day into pieces rather than rewriting it whole
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 16);
        execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL" + (isDedup ? " DEDUP UPSERT KEYS(ts, k)" : ""));
        execute("INSERT INTO x SELECT dateadd('s', ((x - 1) / 2 * 30)::INT, '" + DAY + "'::TIMESTAMP), 2 - (x - 1) % 2, x::INT FROM long_sequence(5760)");
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02', 60_000_000L), x, x::INT FROM long_sequence(50)");
        drainWalQueue();
        if (!isDedup) {
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k)");
            drainWalQueue();
        }
        execute("INSERT INTO x SELECT timestamp_sequence('" + DAY + "T04:00:07', 5_000_000L), x % 7, (x + 70_000)::INT FROM long_sequence(200)");
        drainWalQueue();
        try (TableReader reader = engine.getReader(token())) {
            final TxReader txFile = reader.getTxFile();
            Assert.assertTrue("the backfill must make the day composite", txFile.isPartitionComposite(0));
            final PartitionGeometry geometry = reader.getGeometry();
            final long dedupVersion = reader.getMetadata().getDedupVersion();
            int claimed = 0;
            for (int p = 0, n = geometry.getPieceCount(0); p < n; p++) {
                if (geometry.getPieceDedupSortVersion(0, p) == dedupVersion) {
                    claimed++;
                }
            }
            if (isDedup) {
                Assert.assertEquals("every piece must claim the dedup version", geometry.getPieceCount(0), claimed);
            } else {
                Assert.assertTrue("a piece from before dedup must claim nothing", claimed < geometry.getPieceCount(0));
            }
        }
    }

    // 2024-01-01 split into two plain folders, both with the dedup sorted bit, and 2024-01-02.
    private static void createSplitDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        setCurrentMicros(MicrosFormatUtils.parseTimestamp(DAY + "T00:00:00.000000Z"));
        execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
        execute("INSERT INTO x SELECT timestamp_sequence('" + DAY + "', 15_000_000L), x % 7, x::INT FROM long_sequence(5760)");
        execute("INSERT INTO x SELECT timestamp_sequence('2024-01-02', 60_000_000L), x, x::INT FROM long_sequence(50)");
        drainWalQueue();
        // near the end of the day: the O3 path splits it rather than rewriting it whole
        execute("INSERT INTO x SELECT timestamp_sequence('" + DAY + "T22:00:07', 5_000_000L), x % 7, (x + 70_000)::INT FROM long_sequence(200)");
        drainWalQueue();
        try (TableReader reader = engine.getReader(token())) {
            final TxReader txFile = reader.getTxFile();
            Assert.assertEquals("the backfill must split the day", 3, txFile.getPartitionCount());
            Assert.assertTrue(txFile.isPartitionDedupSorted(0));
            Assert.assertTrue(txFile.isPartitionDedupSorted(1));
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z"));
    }

    // 2024-01-01 holds ROWS, written without dedup, then dedup comes on: the day has no dedup sorted bit. With
    // isNextDay, 2024-01-02 holds a row, so 2024-01-01 is not the last partition.
    private static void createTableWithRowsOutOfKeyOrder(boolean isNextDay) throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, k LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO x VALUES " + ROWS + (isNextDay ? ", ('2024-01-02T00:00:00.000000Z', 0, 99)" : ""));
        drainWalQueue();
        execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k)");
        drainWalQueue();
        Assert.assertFalse(isDedupSorted());
    }

    private static long day() throws Exception {
        return MicrosFormatUtils.parseTimestamp(DAY + "T00:00:00.000000Z");
    }

    private static boolean isDedupSorted() {
        try (TableReader reader = engine.getReader(token())) {
            return reader.getTxFile().isPartitionDedupSorted(0);
        }
    }

    private static String readClaims(ParquetMetaFileReader meta, long dedupVersion) {
        final StringSink claims = new StringSink();
        for (int rowGroup = 0, n = meta.getRowGroupCount(); rowGroup < n; rowGroup++) {
            final long claim = meta.getRowGroupDedupSortVersion(rowGroup);
            claims.put(claim == dedupVersion ? "cur" : claim == ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET ? "-" : "old").put('\n');
        }
        return claims.toString();
    }

    // the claims of the row groups of the parquet copy of the native partition 2024-01-01
    private static String readCopyClaims(TableReader reader) {
        final TxReader txFile = reader.getTxFile();
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token().getDirName());
            TableUtils.setPathForNativePartition(path, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(), txFile.getPartitionTimestampByIndex(0), txFile.getPartitionNameTxn(0));
            final int partitionDirLen = path.size();
            final long parquetFileSize = ff.length(path.concat(TableUtils.PARQUET_PARTITION_NAME).$());
            path.trimTo(partitionDirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME);
            final ParquetMetaFileReader meta = new ParquetMetaFileReader();
            final long addr = ParquetMetaFileReader.openAndMapRO(ff, path.$(), meta);
            Assert.assertTrue(addr != 0);
            final long mappedSize = meta.getFileSize();
            try {
                Assert.assertTrue(meta.resolveFooter(parquetFileSize));
                return readClaims(meta, reader.getMetadata().getDedupVersion());
            } finally {
                meta.clear();
                ff.munmap(addr, mappedSize, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
        }
    }

    /**
     * The claims of the row groups of the parquet partition 2024-01-01, one line per row group: {@code cur} for the
     * table's dedup version, {@code old} for another one and {@code -} for none. Asserts that the rows of a row group
     * that claims the table's version are in (ts, k) order.
     */
    private static String readRowGroupClaims() {
        try (
                TableReader reader = engine.getReader(token());
                RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                DirectIntList columns = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)
        ) {
            Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
            reader.openPartition(0);
            final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
            final ParquetMetaFileReader meta = decoder.metadata();
            final long dedupVersion = reader.getMetadata().getDedupVersion();
            for (String name : new String[]{"ts", "k"}) {
                final int columnIndex = reader.getMetadata().getColumnIndex(name);
                columns.add(meta.getColumnIndex(name));
                columns.add(reader.getMetadata().getColumnType(columnIndex));
            }
            for (int rowGroup = 0, n = meta.getRowGroupCount(); rowGroup < n; rowGroup++) {
                if (meta.getRowGroupDedupSortVersion(rowGroup) != dedupVersion) {
                    continue;
                }
                final int rowCount = (int) meta.getRowGroupSize(rowGroup);
                Assert.assertEquals(rowCount, decoder.decodeRowGroup(buffers, columns, rowGroup, 0, rowCount));
                for (int row = 1; row < rowCount; row++) {
                    final long prevTs = Unsafe.getUnsafe().getLong(buffers.getChunkDataPtr(0) + (row - 1L) * Long.BYTES);
                    final long ts = Unsafe.getUnsafe().getLong(buffers.getChunkDataPtr(0) + (long) row * Long.BYTES);
                    Assert.assertTrue("row group " + rowGroup + ", row " + row + ": timestamp order", prevTs <= ts);
                    if (prevTs == ts) {
                        final long prevK = Unsafe.getUnsafe().getLong(buffers.getChunkDataPtr(1) + (row - 1L) * Long.BYTES);
                        final long k = Unsafe.getUnsafe().getLong(buffers.getChunkDataPtr(1) + (long) row * Long.BYTES);
                        Assert.assertTrue("row group " + rowGroup + ", row " + row + ": key order", prevK <= k);
                    }
                }
            }
            return readClaims(meta, dedupVersion);
        }
    }

    private static TableToken token() {
        return engine.verifyTableName("x");
    }

    // the rows of 2024-01-01 of createCompositeDay() and createSplitDay()

    private void assertDayRows() throws Exception {
        assertQuery("SELECT count(), sum(v) FROM x WHERE ts IN '" + DAY + "'").expectSize().noRandomAccess()
                .returns("count\tsum\n5960\t30611780\n");
    }

    // The day is plain, with or without the dedup sorted bit, and its rows are in key order when it has it.
    private void assertPlainDay(boolean isDedupSorted) throws Exception {
        try (TableReader reader = engine.getReader(token())) {
            final TxReader txFile = reader.getTxFile();
            Assert.assertEquals(day(), txFile.getPartitionTimestampByIndex(0));
            Assert.assertFalse("the day must be plain", txFile.isPartitionComposite(0));
            Assert.assertEquals(isDedupSorted, txFile.isPartitionDedupSorted(0));
        }
        if (isDedupSorted) {
            assertQuery("SELECT count() FROM (SELECT ts, k, lag(ts) OVER () pts, lag(k) OVER () pk FROM x WHERE ts IN '" + DAY + "') WHERE ts = pts AND k < pk")
                    .expectSize().noRandomAccess().returns("count\n0\n");
        }
    }

    private void assertRows() throws Exception {
        assertQuery("SELECT * FROM x").timestamp("ts").expectSize().returns("""
                ts\tk\tv
                2024-01-01T01:00:00.000000Z\t1\t1
                2024-01-01T01:00:00.000000Z\t2\t2
                2024-01-01T01:00:00.000000Z\t3\t3
                2024-01-01T02:00:00.000000Z\t9\t4
                2024-01-01T03:00:00.000000Z\t5\t5
                2024-01-01T03:00:00.000000Z\t4\t6
                2024-01-01T04:00:00.000000Z\t1\t7
                2024-01-01T05:00:00.000000Z\t1\t8
                2024-01-01T05:00:00.000000Z\t2\t9
                2024-01-01T05:00:00.000000Z\t3\t10
                2024-01-01T06:00:00.000000Z\t7\t11
                2024-01-01T06:00:00.000000Z\t8\t12
                2024-01-02T00:00:00.000000Z\t0\t99
                """);
    }
}
