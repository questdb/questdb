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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.LongList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class TableWriterRemoveLogicalPartitionsTest extends AbstractCairoTest {

    @Test
    public void testDropAllPartitionsResetsHorizonAndAllowsEarlierParquetAndNativeAppends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES " +
                    "('2024-01-10T01:00:00.000000Z', 'sym_a', 1)," +
                    "('2024-01-11T01:00:00.000000Z', 'sym_b', 2)," +
                    "('2024-01-12T01:00:00.000000Z', 'sym_c', 3)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            try (TableWriter writer = getWriter(token)) {
                final long txnBefore = writer.getTxn();
                final LongList toDrop = new LongList();
                // Include unsorted, duplicate, non-aligned, and absent timestamps.
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-12T12:34:56.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-11T23:59:59.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-11T00:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-20T00:00:00.000000Z"));

                Assert.assertTrue(writer.removeLogicalPartitions(toDrop));
                Assert.assertEquals(txnBefore + 1, writer.getTxn());
                Assert.assertEquals(0, writer.getPartitionCount());
                Assert.assertEquals(0, writer.size());
                // Symbol maps are preserved by removeAllPartitions().
                Assert.assertEquals(3, writer.getSymbolMapWriter(1).getSymbolCount());
            }

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\ts\tv\n");

            // Insert at a timestamp strictly earlier than the dropped max (2024-01-12),
            // convert that partition to Parquet, then append another earlier-than-2024-01-12 partition.
            // A stale append horizon would break O3 / Parquet commit handling here.
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r = walWriter.newRow(MicrosFormatUtils.parseTimestamp("2024-01-05T03:00:00.000000Z"));
                r.putSym(1, "sym_a");
                r.putInt(2, 10);
                r.append();
                walWriter.commit();
            }
            drainWalQueue();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-05T00:00:00.000000Z'");
            drainWalQueue();

            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r = walWriter.newRow(MicrosFormatUtils.parseTimestamp("2024-01-06T04:00:00.000000Z"));
                r.putSym(1, "sym_d");
                r.putInt(2, 20);
                r.append();
                walWriter.commit();
            }
            drainWalQueue();

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\ts\tv\n" +
                                    "2024-01-05T03:00:00.000000Z\tsym_a\t10\n" +
                                    "2024-01-06T04:00:00.000000Z\tsym_d\t20\n"
                    );
        });
    }

    @Test
    public void testDropSubsetHeadMiddleTailAtomic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "('2024-01-01T01:00:00.000000Z', 'a', 1)," +
                    "('2024-01-02T02:00:00.000000Z', 'b', 2)," +
                    "('2024-01-03T03:00:00.000000Z', 'c', 3)," +
                    "('2024-01-04T04:00:00.000000Z', 'd', 4)," +
                    "('2024-01-05T05:00:00.000000Z', 'e', 5)");

            final TableToken token = engine.verifyTableName("t");
            try (TableWriter writer = getWriter(token)) {
                final long txnBefore = writer.getTxn();
                final LongList toDrop = new LongList();
                // Unsorted, non-floor timestamps, duplicates, and an absent day.
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-05T20:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-01T15:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-03T18:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-09T00:00:00.000000Z"));

                Assert.assertTrue(writer.removeLogicalPartitions(toDrop));
                // Must commit atomically in a single _txn version.
                Assert.assertEquals(txnBefore + 1, writer.getTxn());
                Assert.assertEquals(2, writer.getPartitionCount());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-02T02:00:00.000000Z"), writer.getMinTimestamp());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-04T04:00:00.000000Z"), writer.getMaxTimestamp());

                // Appending into the reopened new tail (day 4) and a new day 6 must work cleanly.
                TableWriter.Row r1 = writer.newRow(MicrosFormatUtils.parseTimestamp("2024-01-04T12:00:00.000000Z"));
                r1.putSym(1, "d2");
                r1.putInt(2, 42);
                r1.append();

                TableWriter.Row r2 = writer.newRow(MicrosFormatUtils.parseTimestamp("2024-01-06T06:00:00.000000Z"));
                r2.putSym(1, "f");
                r2.putInt(2, 6);
                r2.append();
                writer.commit();
            }

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\ts\tv\n" +
                                    "2024-01-02T02:00:00.000000Z\tb\t2\n" +
                                    "2024-01-04T04:00:00.000000Z\td\t4\n" +
                                    "2024-01-04T12:00:00.000000Z\td2\t42\n" +
                                    "2024-01-06T06:00:00.000000Z\tf\t6\n"
                    );
        });
    }

    @Test
    public void testDropSubsetWithParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES " +
                    "('2024-01-01T01:00:00.000000Z', 1)," +
                    "('2024-01-02T02:00:00.000000Z', 2)," +
                    "('2024-01-03T03:00:00.000000Z', 3)," +
                    "('2024-01-04T04:00:00.000000Z', 4)");
            drainWalQueue();

            // Convert days 1, 2, 3 to Parquet; leave day 4 native.
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04T00:00:00.000000Z'");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            try (TableWriter writer = getWriter(token)) {
                final long txnBefore = writer.getTxn();
                final LongList toDrop = new LongList();
                // Drop Parquet head (day 1) and native tail (day 4), leaving Parquet days 2 and 3.
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z"));

                Assert.assertTrue(writer.removeLogicalPartitions(toDrop));
                Assert.assertEquals(txnBefore + 1, writer.getTxn());
                Assert.assertEquals(2, writer.getPartitionCount());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-02T02:00:00.000000Z"), writer.getMinTimestamp());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"), writer.getMaxTimestamp());
            }

            // Append via WAL into day 3 (Parquet tail) and into day 5 (new native tail).
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r1 = walWriter.newRow(MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z"));
                r1.putInt(1, 33);
                r1.append();
                TableWriter.Row r2 = walWriter.newRow(MicrosFormatUtils.parseTimestamp("2024-01-05T05:00:00.000000Z"));
                r2.putInt(1, 5);
                r2.append();
                walWriter.commit();
            }
            drainWalQueue();

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\tv\n" +
                                    "2024-01-02T02:00:00.000000Z\t2\n" +
                                    "2024-01-03T03:00:00.000000Z\t3\n" +
                                    "2024-01-03T12:00:00.000000Z\t33\n" +
                                    "2024-01-05T05:00:00.000000Z\t5\n"
                    );
        });
    }

    @Test
    public void testDropSubsetWithSplitPartitions() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");

            // Insert initial rows across 4 days.
            execute("INSERT INTO t VALUES " +
                    "('2024-01-01T00:00:00.000000Z', 10)," +
                    "('2024-01-01T20:00:00.000000Z', 12)," +
                    "('2024-01-02T00:00:00.000000Z', 20)," +
                    "('2024-01-02T20:00:00.000000Z', 22)," +
                    "('2024-01-03T00:00:00.000000Z', 30)," +
                    "('2024-01-03T20:00:00.000000Z', 32)," +
                    "('2024-01-04T00:00:00.000000Z', 40)," +
                    "('2024-01-04T20:00:00.000000Z', 42)");

            // O3 inserts in the middle of each day to create split pieces across head, middle, and tail.
            execute("INSERT INTO t VALUES " +
                    "('2024-01-01T10:00:00.000000Z', 11)," +
                    "('2024-01-02T10:00:00.000000Z', 21)," +
                    "('2024-01-03T10:00:00.000000Z', 31)," +
                    "('2024-01-04T10:00:00.000000Z', 41)");

            final TableToken token = engine.verifyTableName("t");
            try (TableWriter writer = getWriter(token)) {
                Assert.assertTrue(
                        "expected split physical partitions, got " + writer.getPartitionCount(),
                        writer.getPartitionCount() > 4
                );
                final long txnBefore = writer.getTxn();

                final LongList toDrop = new LongList();
                // Drop split head (day 1), split middle (day 3), and split tail (day 4), keeping split day 2.
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                toDrop.add(MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z"));

                Assert.assertTrue(writer.removeLogicalPartitions(toDrop));
                Assert.assertEquals(txnBefore + 1, writer.getTxn());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"), writer.getMinTimestamp());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-02T20:00:00.000000Z"), writer.getMaxTimestamp());
            }

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\tv\n" +
                                    "2024-01-02T00:00:00.000000Z\t20\n" +
                                    "2024-01-02T10:00:00.000000Z\t21\n" +
                                    "2024-01-02T20:00:00.000000Z\t22\n"
                    );
        });
    }

    @Test
    public void testIdempotentAndEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            // Non-partitioned table returns false without bumping txn.
            execute("CREATE TABLE np (ts TIMESTAMP, v INT)");
            execute("INSERT INTO np VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            try (TableWriter writer = getWriter("np")) {
                final long txnBefore = writer.getTxn();
                final LongList list = new LongList();
                list.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                Assert.assertFalse(writer.removeLogicalPartitions(list));
                Assert.assertEquals(txnBefore, writer.getTxn());
            }

            // Empty partitioned table returns false.
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = getWriter("t")) {
                final long txnBefore = writer.getTxn();
                final LongList empty = new LongList();
                Assert.assertFalse(writer.removeLogicalPartitions(empty));

                final LongList absent = new LongList();
                absent.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                Assert.assertFalse(writer.removeLogicalPartitions(absent));
                Assert.assertEquals(txnBefore, writer.getTxn());

                // Add uncommitted rows to day 1 and day 2, then drop absent day 9 -> commits rows, returns false.
                TableWriter.Row r1 = writer.newRow(MicrosFormatUtils.parseTimestamp("2024-01-01T01:00:00.000000Z"));
                r1.putInt(1, 1);
                r1.append();
                TableWriter.Row r2 = writer.newRow(MicrosFormatUtils.parseTimestamp("2024-01-02T02:00:00.000000Z"));
                r2.putInt(1, 2);
                r2.append();

                final LongList absent2 = new LongList();
                absent2.add(MicrosFormatUtils.parseTimestamp("2024-01-09T00:00:00.000000Z"));
                Assert.assertFalse(writer.removeLogicalPartitions(absent2));
                final long txnAfterCommit = writer.getTxn();
                Assert.assertEquals(2, writer.getPartitionCount());

                // Empty list returns false and does not bump txn.
                Assert.assertFalse(writer.removeLogicalPartitions(empty));
                Assert.assertEquals(txnAfterCommit, writer.getTxn());

                // Dropping day 1 succeeds once; repeating it is idempotent (returns false, no txn bump).
                final LongList day1 = new LongList();
                day1.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                Assert.assertTrue(writer.removeLogicalPartitions(day1));
                Assert.assertEquals(txnAfterCommit + 1, writer.getTxn());
                Assert.assertFalse(writer.removeLogicalPartitions(day1));
                Assert.assertEquals(txnAfterCommit + 1, writer.getTxn());
            }

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\tv\n" +
                                    "2024-01-02T02:00:00.000000Z\t2\n"
                    );
        });
    }

    @Test
    public void testRemoveSingleLastPartitionResetsHorizon() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2024-01-10T05:00:00.000000Z', 10)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            // Drop the sole partition via removePartition (exercises dropPartitionByExactTimestamp index == 0 branch).
            try (TableWriter writer = getWriter(token)) {
                Assert.assertTrue(writer.removePartition(MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z")));
                Assert.assertEquals(0, writer.getPartitionCount());
                Assert.assertEquals(0, writer.size());
            }

            // Now insert an earlier partition, convert to Parquet, and insert another partition below the old max.
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r = walWriter.newRow(MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z"));
                r.putInt(1, 2);
                r.append();
                walWriter.commit();
            }
            drainWalQueue();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-02T00:00:00.000000Z'");
            drainWalQueue();

            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r = walWriter.newRow(MicrosFormatUtils.parseTimestamp("2024-01-03T01:00:00.000000Z"));
                r.putInt(1, 3);
                r.append();
                walWriter.commit();
            }
            drainWalQueue();

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\tv\n" +
                                    "2024-01-02T01:00:00.000000Z\t2\n" +
                                    "2024-01-03T01:00:00.000000Z\t3\n"
                    );
        });
    }
}
