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
import io.questdb.std.FilesFacade;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link TableWriter#replacePartitionSlot} points a partition at a directory staged next to the live one. Each test
 * stages the directories of a second table that went through the same statements with other rows.
 */
public class TableWriterReplacePartitionSlotTest extends AbstractCairoTest {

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
