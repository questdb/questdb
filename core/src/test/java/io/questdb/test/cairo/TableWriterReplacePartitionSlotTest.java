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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link TableWriter#replacePartitionSlot} points a partition at a directory staged next to the live one. Most tests
 * stage the directories of a second table that went through the same statements with other rows.
 */
public class TableWriterReplacePartitionSlotTest extends AbstractCairoTest {

    @Test
    public void testBuildsIndexesOfStagedParquetFile() throws Exception {
        assertMemoryLeak(() -> {
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING", "INDEX TYPE POSTING INCLUDE (v)"}) {
                // The staged file has other symbols per row, one row more, and not the column that "t" got later.
                execute("CREATE TABLE t (v LONG, s SYMBOL " + index + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE staged (v LONG, s SYMBOL " + index + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t VALUES (1, 'a', '2020-01-01T01'), (2, 'b', '2020-01-01T02'), (9, 'a', '2020-01-02T01')");
                execute("INSERT INTO staged VALUES (11, 'a', '2020-01-01T01'), (12, 'b', '2020-01-01T02'), (13, 'b', '2020-01-01T03'), (14, 'b', '2020-01-01T04'), (19, 'a', '2020-01-02T01')");
                execute("ALTER TABLE t ADD COLUMN added SYMBOL " + index.replace(" INCLUDE (v)", ""));
                execute("INSERT INTO t VALUES (3, 'a', '2020-01-01T03', 'x')");
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
                execute("ALTER TABLE staged CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
                drainWalQueue();

                final FilesFacade ff = configuration.getFilesFacade();
                try (
                        Path src = new Path();
                        Path dst = new Path();
                        TableReader reader = getReader("staged");
                        TableWriter writer = getWriter("t")
                ) {
                    final TxReader tx = reader.getTxFile();
                    final long partitionTimestamp = tx.getPartitionTimestampByIndex(0);
                    final long rowCount = tx.getPartitionSize(0);
                    final long parquetFileSize = tx.getPartitionParquetFileSize(0);
                    final long nameTxn = writer.getTxn();
                    for (String file : new String[]{TableUtils.PARQUET_PARTITION_NAME, TableUtils.PARQUET_METADATA_FILE_NAME}) {
                        setPartitionPath(src, reader.getTableToken(), partitionTimestamp, tx.getPartitionNameTxn(0));
                        setPartitionPath(dst, writer.getTableToken(), partitionTimestamp, nameTxn);
                        ff.mkdir(dst.$(), configuration.getMkDirMode());
                        Assert.assertEquals(0, ff.copy(src.concat(file).$(), dst.concat(file).$()));
                    }
                    writer.rebuildStagedParquetIndexes(partitionTimestamp, nameTxn, rowCount, parquetFileSize);
                    writer.replacePartitionSlot(0, partitionTimestamp, nameTxn, rowCount, true, false, false, false, false, parquetFileSize, Long.MAX_VALUE, Long.MIN_VALUE);
                }

                assertQuery("SELECT v FROM t WHERE s = 'b' ORDER BY v").noLeakCheck().sizeMayVary().withPlanContaining("Index").returns("v\n12\n13\n14\n");
                assertQuery("SELECT v FROM t WHERE s = 'a' ORDER BY v").noLeakCheck().sizeMayVary().withPlanContaining("Index").returns("v\n9\n11\n");
                assertQuery("SELECT v FROM t WHERE added = 'x'").noLeakCheck().sizeMayVary().withPlanContaining("Index").returns("v\n");

                // The first value of the added column in the partition
                execute("INSERT INTO t VALUES (15, 'a', '2020-01-01T05', 'x')");
                drainWalQueue();
                engine.releaseAllReaders();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
                assertQuery("SELECT v FROM t WHERE added = 'x'").noLeakCheck().sizeMayVary().withPlanContaining("Index").returns("v\n15\n");
                assertQuery("SELECT v FROM t WHERE s = 'a' ORDER BY v").noLeakCheck().sizeMayVary().withPlanContaining("Index").returns("v\n9\n11\n15\n");
                assertQuery("SELECT v, s, added FROM t").noLeakCheck().expectSize().returns("""
                        v\ts\tadded
                        11\ta\t
                        12\tb\t
                        13\tb\t
                        14\tb\t
                        15\ta\tx
                        9\ta\t
                        """);
                execute("DROP TABLE t");
                execute("DROP TABLE staged");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testForceReindexParquetKeepsWriterIndexKeyedAlteredColumn() throws Exception {
        assertMemoryLeak(() -> {
            // Pre-10.0.0 Parquet files recorded column_id == writerIndex for ALTER COLUMN TYPE columns rather than
            // originalWriterIndex. PartitionEncoder.populateFromTableReader writes that layout; FORCE REINDEX PARQUET
            // must recognize the column instead of setting its column top to the partition row count.
            execute("CREATE TABLE t (ts TIMESTAMP, x STRING, v LONG, k SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES"
                    + " ('2020-01-01T01', 'a', 1, 'k0'),"
                    + " ('2020-01-01T02', 'b', 2, 'k1'),"
                    + " ('2020-01-01T03', 'a', 3, 'k0'),"
                    + " ('2020-01-01T04', 'c', 4, 'k1'),"
                    + " ('2020-01-02T01', 'a', 9, 'k0')");
            execute("ALTER TABLE t ALTER COLUMN x TYPE SYMBOL");
            execute("ALTER TABLE t ALTER COLUMN x ADD INDEX");
            drainWalQueue();

            final FilesFacade ff = configuration.getFilesFacade();
            try (
                    Path dst = new Path();
                    PartitionDescriptor descriptor = new PartitionDescriptor();
                    TableReader reader = getReader("t");
                    TableWriter writer = getWriter("t")
            ) {
                final int xCol = reader.getMetadata().getColumnIndex("x");
                Assert.assertNotEquals(
                        reader.getMetadata().getColumnMetadata(xCol).getOriginalWriterIndex(),
                        reader.getMetadata().getColumnMetadata(xCol).getWriterIndex()
                );
                final TxReader tx = reader.getTxFile();
                final long partitionTimestamp = tx.getPartitionTimestampByIndex(0);
                final long rowCount = tx.getPartitionSize(0);
                final long nameTxn = writer.getTxn();
                setPartitionPath(dst, writer.getTableToken(), partitionTimestamp, nameTxn);
                final int dirLen = dst.size();
                Assert.assertEquals(0, ff.mkdir(dst.$(), configuration.getMkDirMode()));

                PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                final long pmFd = ff.openRW(dst.trimTo(dirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME).$(), configuration.getWriterFileOpenOpts());
                Assert.assertTrue(pmFd >= 0);
                try {
                    dst.trimTo(dirLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
                    PartitionEncoder.encodeWithOptions(
                            descriptor,
                            dst,
                            ParquetCompression.COMPRESSION_UNCOMPRESSED,
                            true,
                            false,
                            0,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            0,
                            0,
                            PartitionEncoder.DEFAULT_BLOOM_FILTER_FPP,
                            0.0,
                            Files.toOsFd(pmFd),
                            -1L,
                            -1L
                    );
                } finally {
                    ff.close(pmFd);
                }
                final long parquetFileSize = ff.length(dst.trimTo(dirLen).concat(TableUtils.PARQUET_PARTITION_NAME).$());
                Assert.assertTrue(parquetFileSize > 0);
                // Match pre-10.0.0 CONVERT PARTITION TO PARQUET, which kept the native partition's index files.
                try (Path src = new Path()) {
                    setPartitionPath(src, writer.getTableToken(), partitionTimestamp, tx.getPartitionNameTxn(0));
                    final int srcDirLen = src.size();
                    for (String colName : new String[]{"x", "k"}) {
                        final long colNameTxn = writer.getColumnNameTxn(partitionTimestamp, writer.getMetadata().getColumnIndex(colName));
                        Assert.assertEquals(0, ff.copy(
                                BitmapIndexUtils.keyFileName(src.trimTo(srcDirLen), colName, colNameTxn),
                                BitmapIndexUtils.keyFileName(dst.trimTo(dirLen), colName, colNameTxn)
                        ));
                        Assert.assertEquals(0, ff.copy(
                                BitmapIndexUtils.valueFileName(src.trimTo(srcDirLen), colName, colNameTxn),
                                BitmapIndexUtils.valueFileName(dst.trimTo(dirLen), colName, colNameTxn)
                        ));
                    }
                }
                writer.replacePartitionSlot(0, partitionTimestamp, nameTxn, rowCount, true, false, false, false, false, parquetFileSize, Long.MAX_VALUE, Long.MIN_VALUE);
            }

            assertQuery("SELECT v FROM t WHERE x = 'a' AND ts IN '2020-01-01' ORDER BY v")
                    .noLeakCheck().withPlanContaining("Index").returns("v\n1\n3\n");

            execute("ALTER TABLE t FORCE REINDEX PARQUET COLUMN k");
            drainWalQueue();
            assertQuery("SELECT v FROM t WHERE x = 'a' AND ts IN '2020-01-01' ORDER BY v")
                    .noLeakCheck().withPlanContaining("Index").returns("v\n1\n3\n");
            assertQuery("SELECT count() FROM t WHERE x = null AND ts IN '2020-01-01'")
                    .noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
            try (TableWriter writer = getWriter("t")) {
                final int xCol = writer.getMetadata().getColumnIndex("x");
                Assert.assertEquals(0L, writer.getColumnTop(MicrosTimestampDriver.floor("2020-01-01"), xCol, 0));
            }
        });
    }

    @Test
    public void testNormalizesColumnTopsOfDeltaBase() throws Exception {
        assertMemoryLeak(() -> {
            // The base in "_pm" has the column in every row, the one in "_pm.b" is older than the column.
            execute("CREATE TABLE t (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE older (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t ADD COLUMN added SYMBOL");
            execute("INSERT INTO t VALUES (1, '2020-01-01T01', 'x'), (2, '2020-01-01T02', null), (3, '2020-01-01T03', 'y'), (9, '2020-01-02T01', 'x')");
            execute("INSERT INTO older VALUES (1, '2020-01-01T01'), (2, '2020-01-01T02'), (9, '2020-01-02T01')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            execute("ALTER TABLE older CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();

            final FilesFacade ff = configuration.getFilesFacade();
            try (
                    Path src = new Path();
                    Path dst = new Path();
                    TableReader reader = getReader("older");
                    TableWriter writer = getWriter("t")
            ) {
                final TxReader older = reader.getTxFile();
                final long partitionTimestamp = older.getPartitionTimestampByIndex(0);
                final long olderFileSize = older.getPartitionParquetFileSize(0);
                final long fileSize = writer.getTxWriter().getPartitionParquetFileSize(0);
                setPartitionPath(src, reader.getTableToken(), partitionTimestamp, older.getPartitionNameTxn(0));
                setPartitionPath(dst, writer.getTableToken(), partitionTimestamp, writer.getPartitionNameTxn(0));
                Assert.assertEquals(0, ff.copy(src.concat(TableUtils.PARQUET_METADATA_FILE_NAME).$(), dst.concat(TableUtils.PARQUET_METADATA_B_FILE_NAME).$()));

                Assert.assertFalse(writer.normalizeDeltaBaseColumnTops(0, TableUtils.PARQUET_METADATA_FILE_NAME, 3, fileSize));
                Assert.assertEquals(0, writer.getColumnTop(partitionTimestamp, 2, -1));

                Assert.assertTrue(writer.normalizeDeltaBaseColumnTops(0, TableUtils.PARQUET_METADATA_B_FILE_NAME, 2, olderFileSize));
                Assert.assertEquals(2, writer.getColumnTop(partitionTimestamp, 2, -1));
                Assert.assertFalse(writer.normalizeDeltaBaseColumnTops(0, TableUtils.PARQUET_METADATA_B_FILE_NAME, 2, olderFileSize));

                // Values sit below the top, so it goes back.
                Assert.assertTrue(writer.normalizeDeltaBaseColumnTops(0, TableUtils.PARQUET_METADATA_FILE_NAME, 3, fileSize));
                Assert.assertEquals(0, writer.getColumnTop(partitionTimestamp, 2, -1));
            }
        });
    }

    @Test
    public void testRefusesEmptyPartitionAndInvertedBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTable("t", "old", 0);
            final long firstDay = MicrosTimestampDriver.floor("2020-01-01");
            try (TableWriter writer = getWriter("t")) {
                final long txn = writer.getTxn();
                try {
                    writer.replacePartitionSlot(0, firstDay, txn, 0, false, false, false, false, false, writer.getSeqTxn(), firstDay, firstDay + 1);
                    Assert.fail("an empty partition must be refused");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "repaired partition must be non-empty");
                }
                try {
                    writer.replacePartitionSlot(0, firstDay, txn, 3, false, false, false, false, false, writer.getSeqTxn(), firstDay + 1, firstDay);
                    Assert.fail("a minimum timestamp above the maximum must be refused");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "invalid repaired partition timestamp bounds");
                }
                Assert.assertEquals(txn, writer.getTxn());
                Assert.assertFalse(writer.isDistressed());
            }
            assertInsertIntoLastPartition("""
                    v\tts\ts
                    1\t2020-01-01T01:00:00.000000Z\t
                    2\t2020-01-01T02:00:00.000000Z\told
                    3\t2020-01-02T01:00:00.000000Z\t
                    4\t2020-01-02T02:00:00.000000Z\told
                    5\t2020-01-03T01:00:00.000000Z\t
                    6\t2020-01-03T02:00:00.000000Z\told
                    7\t2020-01-03T12:00:00.000000Z\tlast
                    """);
        });
    }

    @Test
    public void testReplacesNativePartitions() throws Exception {
        assertReplacesPartitions(false);
    }

    @Test
    public void testReplacesParquetPartitions() throws Exception {
        assertReplacesPartitions(true);
    }

    private static void setPartitionPath(Path path, TableToken token, long partitionTimestamp, long nameTxn) {
        path.of(root).concat(token);
        TableUtils.setPathForNativePartition(path, ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, partitionTimestamp, nameTxn);
    }

    /**
     * Commits into the last partition through a new writer, then checks every row, also from fresh readers.
     */
    private void assertInsertIntoLastPartition(String expected) throws Exception {
        execute("INSERT INTO t VALUES (7, '2020-01-03T12:00:00.000000Z', 'last')");
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
        assertQuery("t").noLeakCheck().expectSize().timestamp("ts").returns(expected);
        engine.releaseAllWriters();
        engine.releaseAllReaders();
        assertQuery("t").noLeakCheck().expectSize().timestamp("ts").returns(expected);
    }

    private void assertReplacesPartitions(boolean isParquet) throws Exception {
        assertMemoryLeak(() -> {
            createTable("t", "old", 0);
            createTable("staged", "new", 10);
            if (isParquet) {
                execute("ALTER TABLE staged CONVERT PARTITION TO PARQUET WHERE ts > 0");
                drainWalQueue();
            }

            // 1. The first partition starts later than the one it replaces: the table's minimum follows.
            replacePartition(0, isParquet, true, "2020-01-01T01:10:00.000000Z", "2020-01-01T02:10:00.000000Z");
            // 2. A partition in the middle, whose bounds the caller doesn't know.
            replacePartition(1, isParquet, false, null, null);
            // 3. The last partition ends later: the table's maximum follows, and the writer reopens it.
            replacePartition(2, isParquet, false, "2020-01-03T01:10:00.000000Z", "2020-01-03T02:10:00.000000Z");

            final TableToken token = engine.verifyTableName("t");
            try (TableReader reader = getReader("t")) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals(MicrosTimestampDriver.floor("2020-01-01T01:10:00.000000Z"), reader.getMinTimestamp());
                Assert.assertEquals(MicrosTimestampDriver.floor("2020-01-03T02:10:00.000000Z"), reader.getMaxTimestamp());
                for (int i = 0; i < 3; i++) {
                    Assert.assertEquals(isParquet, tx.isPartitionParquet(i));
                    Assert.assertEquals(isParquet, tx.isPartitionParquetGenerated(i));
                    Assert.assertEquals(i == 0, tx.isPartitionReadOnly(i));
                }
            }
            try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                Assert.assertEquals(isParquet, metadataRO.getTable(token).hasParquetPartitions());
            }
            assertInsertIntoLastPartition("""
                    v\tts\ts
                    11\t2020-01-01T01:10:00.000000Z\t
                    12\t2020-01-01T02:10:00.000000Z\tnew
                    13\t2020-01-02T01:10:00.000000Z\t
                    14\t2020-01-02T02:10:00.000000Z\tnew
                    15\t2020-01-03T01:10:00.000000Z\t
                    16\t2020-01-03T02:10:00.000000Z\tnew
                    7\t2020-01-03T12:00:00.000000Z\tlast
                    """);
        });
    }

    /**
     * Three days of two rows. Column s is added between them, so it has a column top in every partition.
     */
    private void createTable(String name, String s, int offset) throws Exception {
        final String minute = offset == 0 ? "00" : "10";
        execute("CREATE TABLE " + name + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO " + name + " VALUES"
                + " (" + (offset + 1) + ", '2020-01-01T01:" + minute + "'),"
                + " (" + (offset + 3) + ", '2020-01-02T01:" + minute + "'),"
                + " (" + (offset + 5) + ", '2020-01-03T01:" + minute + "')");
        execute("ALTER TABLE " + name + " ADD COLUMN s VARCHAR");
        execute("INSERT INTO " + name + " VALUES"
                + " (" + (offset + 2) + ", '2020-01-01T02:" + minute + "', '" + s + "'),"
                + " (" + (offset + 4) + ", '2020-01-02T02:" + minute + "', '" + s + "'),"
                + " (" + (offset + 6) + ", '2020-01-03T02:" + minute + "', '" + s + "')");
        drainWalQueue();
    }

    private void replacePartition(int index, boolean isParquet, boolean isReadOnly, String min, String max) throws Exception {
        final TableToken staged = engine.verifyTableName("staged");
        final FilesFacade ff = configuration.getFilesFacade();
        try (
                Path src = new Path();
                Path dst = new Path();
                TableReader reader = getReader("staged");
                TableWriter writer = getWriter("t")
        ) {
            final TxReader tx = reader.getTxFile();
            Assert.assertEquals(isParquet, tx.isPartitionParquet(index));
            final long partitionTimestamp = tx.getPartitionTimestampByIndex(index);
            final long seqTxn = writer.getSeqTxn();
            final long newNameTxn = writer.getTxn();
            setPartitionPath(src, staged, partitionTimestamp, tx.getPartitionNameTxn(index));
            setPartitionPath(dst, writer.getTableToken(), partitionTimestamp, newNameTxn);
            Assert.assertEquals(0, ff.copyRecursive(src, dst, configuration.getMkDirMode()));

            writer.replacePartitionSlot(
                    index,
                    partitionTimestamp,
                    newNameTxn,
                    tx.getPartitionSize(index),
                    isParquet,
                    false,
                    isReadOnly,
                    false,
                    false,
                    isParquet ? tx.getPartitionParquetFileSize(index) : seqTxn,
                    min == null ? Long.MAX_VALUE : MicrosTimestampDriver.floor(min),
                    max == null ? Long.MIN_VALUE : MicrosTimestampDriver.floor(max)
            );
            Assert.assertEquals(newNameTxn, writer.getPartitionNameTxn(index));
            Assert.assertEquals("the swap applies no transaction", seqTxn, writer.getSeqTxn());
            Assert.assertEquals(newNameTxn + 1, writer.getTxn());
        }
    }
}
