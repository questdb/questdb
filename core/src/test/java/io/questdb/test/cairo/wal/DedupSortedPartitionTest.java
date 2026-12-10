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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.std.datetime.Clock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The dedup sorted bit of a native partition in {@code _txn}: set while the rows of each timestamp are stored in
 * the order of the current dedup keys, and the physical order that goes with it. A dedup commit's rows arrive in
 * key order, so a new partition and an append have it, a merge into a sorted partition keeps it, and an unmarked
 * partition stays unmarked on a partial merge (picking the bit up only when a merge spans all of its rows). Every
 * change of the dedup setting clears the bit.
 */
public class DedupSortedPartitionTest extends AbstractCairoTest {

    @Before
    public void setUp() {
        super.setUp();
        // The classic O3 merge: a partition is one run of rows. Merge-append has its own tests.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
    }

    @Test
    public void testDedupSettingChangeClearsBit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k, s)");
            final TableToken token = engine.verifyTableName("x");
            insertTwoDays();
            assertSortedBits(token, true, true);

            // The same keys again: the setting is still a new one.
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            drainWalQueue();
            assertSortedBits(token, false, false);
            // The bit comes back with the partition that is written next, not with the setting.
            execute("INSERT INTO x VALUES ('2024-01-02T00:00:03', 1, 'a', 1)");
            drainWalQueue();
            assertSortedBits(token, false, false);
            execute("INSERT INTO x VALUES ('2024-01-03', 1, 'a', 1)");
            drainWalQueue();
            assertSortedBits(token, false, false, true);

            execute("ALTER TABLE x DEDUP DISABLE");
            drainWalQueue();
            assertSortedBits(token, false, false, false);
            // Without dedup no commit sets it.
            execute("INSERT INTO x VALUES ('2024-01-04', 1, 'a', 1)");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false);

            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            execute("INSERT INTO x VALUES ('2024-01-05', 1, 'a', 1)");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false, true);

            // A key column changes its type: its values compare in a new order.
            execute("ALTER TABLE x ALTER COLUMN s TYPE VARCHAR");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false, false);
            execute("INSERT INTO x VALUES ('2024-01-06', 1, 'a', 1)");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false, false, true);

            // The converted column now follows s in the table, while it precedes it by column id: WAL apply
            // sorts the keys in table order and the bit promises column id order, so no commit sets it.
            execute("ALTER TABLE x ALTER COLUMN k TYPE INT");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false, false, false);
            execute("INSERT INTO x VALUES ('2024-01-07', 1, 'a', 1)");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false, false, false, false);

            // A key column is dropped: one key is left and the bit can be set again.
            execute("ALTER TABLE x DROP COLUMN s");
            execute("INSERT INTO x VALUES ('2024-01-08', 1, 1)");
            drainWalQueue();
            assertSortedBits(token, false, false, false, false, false, false, false, true);
        });
    }

    @Test
    public void testMergeKeepsKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k, s)");
            final TableToken token = engine.verifyTableName("x");
            insertTwoDays();
            assertSortedBits(token, true, true);
            assertKeyOrder(token);

            // Into the first day: keys that sort before, between and after the stored ones of a timestamp, two
            // replacements, a timestamp between stored ones and a timestamp past the stored ones.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:01', 100, 'b', 1000),
                    ('2024-01-01T00:00:01', -5, 'z', 1001),
                    ('2024-01-01T00:00:01', 3, 'a', 1002),
                    ('2024-01-01T00:00:01', 2, 'b', 1003),
                    ('2024-01-01T00:00:01', 2, 'a', 1004),
                    ('2024-01-01T00:00:01.5', 9, 'c', 1005),
                    ('2024-01-01T00:00:01.5', 1, 'c', 1006),
                    ('2024-01-01T12:00:00', 7, 'a', 1007),
                    ('2024-01-01T12:00:00', 4, 'a', 1008)
                    """);
            drainWalQueue();
            assertSortedBits(token, true, true);
            assertKeyOrder(token);
            assertQuery("SELECT * FROM x WHERE ts IN '2024-01-01' ORDER BY ts, k, s").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns("""
                    ts\tk\ts\tv
                    2024-01-01T00:00:01.000000Z\t-5\tz\t1001
                    2024-01-01T00:00:01.000000Z\t2\ta\t1004
                    2024-01-01T00:00:01.000000Z\t2\tb\t1003
                    2024-01-01T00:00:01.000000Z\t3\ta\t1002
                    2024-01-01T00:00:01.000000Z\t3\tb\t1
                    2024-01-01T00:00:01.000000Z\t100\tb\t1000
                    2024-01-01T00:00:01.500000Z\t1\tc\t1006
                    2024-01-01T00:00:01.500000Z\t9\tc\t1005
                    2024-01-01T00:00:02.000000Z\t1\tc\t5
                    2024-01-01T00:00:02.000000Z\t9\ta\t4
                    2024-01-01T12:00:00.000000Z\t4\ta\t1008
                    2024-01-01T12:00:00.000000Z\t7\ta\t1007
                    """);

            // A commit that starts at the partition's last timestamp with a smaller key is merged, not appended.
            execute("INSERT INTO x VALUES ('2024-01-02T00:00:02', -1, 'a', 2000), ('2024-01-02T00:00:09', 5, 'a', 2001), ('2024-01-02T00:00:09', 4, 'a', 2002)");
            drainWalQueue();
            assertSortedBits(token, true, true);
            assertKeyOrder(token);
            assertQuery("SELECT * FROM x WHERE ts IN '2024-01-02' ORDER BY ts, k, s").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns("""
                    ts\tk\ts\tv
                    2024-01-02T00:00:01.000000Z\t6\ta\t6
                    2024-01-02T00:00:02.000000Z\t-1\ta\t2000
                    2024-01-02T00:00:02.000000Z\t4\ta\t8
                    2024-01-02T00:00:02.000000Z\t5\tb\t7
                    2024-01-02T00:00:09.000000Z\t4\ta\t2002
                    2024-01-02T00:00:09.000000Z\t5\ta\t2001
                    """);

            // SKIP keeps the stored rows and adds the new keys. A partial merge into an unmarked partition leaves
            // it unmarked, while a merge into a sorted partition keeps key order and the bit.
            execute("ALTER TABLE x DEDUP ENABLE SKIP KEYS(ts, k, s)");
            drainWalQueue();
            assertSortedBits(token, false, false);
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:01', 2, 'a', 3000), ('2024-01-01T00:00:01', 0, 'a', 3001), ('2024-01-01T00:00:01', 200, 'a', 3002)");
            drainWalQueue();
            assertSortedBits(token, false, false);
            assertQuery("SELECT * FROM x WHERE ts = '2024-01-01T00:00:01' ORDER BY ts, k, s").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns("""
                    ts\tk\ts\tv
                    2024-01-01T00:00:01.000000Z\t-5\tz\t1001
                    2024-01-01T00:00:01.000000Z\t0\ta\t3001
                    2024-01-01T00:00:01.000000Z\t2\ta\t1004
                    2024-01-01T00:00:01.000000Z\t2\tb\t1003
                    2024-01-01T00:00:01.000000Z\t3\ta\t1002
                    2024-01-01T00:00:01.000000Z\t3\tb\t1
                    2024-01-01T00:00:01.000000Z\t100\tb\t1000
                    2024-01-01T00:00:01.000000Z\t200\ta\t3002
                    """);

            execute("INSERT INTO x VALUES ('2024-01-03T00:00:01', 3, 'b', 1), ('2024-01-03T00:00:01', 2, 'a', 2), ('2024-01-03T00:00:02', 5, 'a', 3)");
            drainWalQueue();
            assertSortedBits(token, false, false, true);
            execute("INSERT INTO x VALUES ('2024-01-03T00:00:01', 2, 'a', 3000), ('2024-01-03T00:00:01', 0, 'a', 3001), ('2024-01-03T00:00:01', 200, 'a', 3002)");
            drainWalQueue();
            assertSortedBits(token, false, false, true);
            assertKeyOrder(token, 2);
            assertQuery("SELECT * FROM x WHERE ts = '2024-01-03T00:00:01'").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns("""
                    ts\tk\ts\tv
                    2024-01-03T00:00:01.000000Z\t0\ta\t3001
                    2024-01-03T00:00:01.000000Z\t2\ta\t2
                    2024-01-03T00:00:01.000000Z\t3\tb\t1
                    2024-01-03T00:00:01.000000Z\t200\ta\t3002
                    """);
        });
    }

    @Test
    public void testNewPartitionAndAppendHaveKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k, s)");
            final TableToken token = engine.verifyTableName("x");
            insertTwoDays();
            assertSortedBits(token, true, true);
            assertKeyOrder(token);
            // An append to the last partition and a new partition before the first one.
            execute("INSERT INTO x VALUES ('2024-01-02T10:00', 3, 'a', 1), ('2024-01-02T10:00', 1, 'b', 2), ('2023-12-31', 5, 'a', 3), ('2023-12-31', 4, 'b', 4)");
            drainWalQueue();
            assertSortedBits(token, true, true, true);
            assertKeyOrder(token);
            // An UPDATE rewrites column files without regard to the key order.
            execute("UPDATE x SET v = 0 WHERE ts = '2023-12-31'");
            drainWalQueue();
            assertSortedBits(token, false, true, true);
        });
    }

    @Test
    public void testPartitionPicksUpKeyOrderOnRewrite() throws Exception {
        assertMemoryLeak(() -> {
            // Written without dedup: the rows of a timestamp are in insertion order.
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE oracle (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("x");
            // Day one: every timestamp holds four rows with descending keys. Day two: one row per timestamp.
            executeBoth("INSERT INTO %s SELECT dateadd('s', ((x - 1) / 4)::INT, '2024-01-01'::TIMESTAMP), 1000 - x, 's' || (x % 3), x::INT FROM long_sequence(400)");
            executeBoth("INSERT INTO %s SELECT dateadd('s', x::INT, '2024-01-02'::TIMESTAMP), 1000 - x, 's' || (x % 3), x::INT FROM long_sequence(100)");
            // The oracle stays without dedup: no row below repeats a key, so both tables hold the same rows.
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            drainWalQueue();
            assertSortedBits(token, false, false);

            // Partial merges into unmarked partitions do not scan or widen: both stay unmarked.
            executeBoth("INSERT INTO %s VALUES ('2024-01-02T00:00:50', 7, 'a', -1), ('2024-01-02T00:00:50', 3, 'a', -2)");
            executeBoth("INSERT INTO %s VALUES ('2024-01-01T00:00:50', 7, 'a', -3)");
            assertSortedBits(token, false, false);
            assertOracle();

            // A merge that already spans every row of day one (no copied data blocks) sorts the merge index and
            // sets the bit without widening.
            executeBoth("INSERT INTO %s VALUES ('2024-01-01T00:00:00', 7, 'a', -4), ('2024-01-01T00:01:39', 7, 'a', -5)");
            assertSortedBits(token, true, false);
            assertKeyOrder(token, 0);
            assertOracle();
        });
    }

    @Test
    public void testTailMergeIntoUnmarkedPartitionStaysUnmarked() throws Exception {
        assertMemoryLeak(() -> {
            // Written without dedup: early timestamp holds keys out of order, followed by a tail timestamp.
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("x");
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:01', 3, 'c', 1),
                    ('2024-01-01T00:00:01', 2, 'b', 2),
                    ('2024-01-01T00:00:01', 1, 'a', 3),
                    ('2024-01-01T00:00:10', 10, 'z', 10)
                    """);
            drainWalQueue();

            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            drainWalQueue();
            assertSortedBits(token, false);

            // Merge late rows into only the tail (prefix copied as O3_BLOCK_DATA, no copied suffix):
            // the early timestamp stays unsorted, so the partition must keep the bit clear.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:10', 10, 'z', 100),
                    ('2024-01-01T00:00:20', 20, 'z', 200)
                    """);
            drainWalQueue();
            assertSortedBits(token, false);

            // Re-sending an early key must replace the existing row instead of duplicating it.
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:01', 2, 'b', 999)");
            drainWalQueue();
            assertSortedBits(token, false);
            assertQuery("SELECT ts, k, s, v FROM x ORDER BY ts, k").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary()
                    .returns("""
                            ts\tk\ts\tv
                            2024-01-01T00:00:01.000000Z\t1\ta\t3
                            2024-01-01T00:00:01.000000Z\t2\tb\t999
                            2024-01-01T00:00:01.000000Z\t3\tc\t1
                            2024-01-01T00:00:10.000000Z\t10\tz\t100
                            2024-01-01T00:00:20.000000Z\t20\tz\t200
                            """);
        });
    }

    @Test
    public void testPicksUpKeyOrderWithVarSizeKeysAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            createVarSizeKeyTable();
            final TableToken token = engine.verifyTableName("x");
            assertSortedBits(token, false, false);
            // A merge spanning day one's first and last timestamps puts every row through the merge index and
            // writes them in key order across the column tops.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 'zz', 's1', -1, 5, 'q'),
                    ('2024-01-01T00:00:20', 'zz', 's1', -10, 5, 'q'),
                    ('2024-01-01T00:00:57', 'zz', 's1', -11, 5, 'q')
                    """);
            drainWalQueue();
            assertSortedBits(token, true, false);
            assertVarSizeKeyOrder();
            // Keys of every kind into timestamps on both sides of the column tops: the bit stays.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:20', NULL, NULL, -2, NULL, NULL),
                    ('2024-01-01T00:00:20', 'a', 's0', -3, 1, 'a-varchar-longer-than-the-inlined-size'),
                    ('2024-01-01T00:00:20', 'a', 's0', -4, 1, 'b'),
                    ('2024-01-01T00:00:52', 'w0', 'a', -5, 0, 'kk'),
                    ('2024-01-01T00:00:52', 'a-varchar-longer-than-the-inlined-size', 'bb', -6, -7, NULL),
                    ('2024-01-01T00:00:52', 'w0', 'a', -7, NULL, 'kk')
                    """);
            drainWalQueue();
            assertSortedBits(token, true, false);
            assertVarSizeKeyOrder();
            assertQuery("SELECT count() c, sum(v) v FROM x WHERE ts IN '2024-01-01'").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary()
                    .returns("c\tv\n249\t" + (200L * 201 / 2 + 40L * 1000 + 40 * 41 / 2 - 49) + "\n");
        });
    }

    @Test
    public void testPieceMergeWithVarSizeKeysAndColumnTops() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        assertMemoryLeak(() -> {
            createVarSizeKeyTable();
            final TableToken token = engine.verifyTableName("x");
            // The merge writes the piece that holds the day's rows afresh, at the tail of the column files.
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:20', 'zz', 's1', -1, 5, 'q')");
            drainWalQueue();
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(1, reader.getGeometry().getPieceCount(0));
                Assert.assertEquals(reader.getMetadata().getDedupVersion(), reader.getGeometry().getPieceDedupSortVersion(0, 0));
            }
            assertVarSizeKeyOrder();
        });
    }

    @Test
    public void testKeyOrderedMergeSkipsPostMergeSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k, s)");
            final TableToken token = engine.verifyTableName("x");
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 20, 'b', 1),
                    ('2024-01-01T00:00:00', 10, 'a', 2),
                    ('2024-01-01T00:00:10', 30, 'c', 3),
                    ('2024-01-01T00:00:10', 10, 'b', 4),
                    ('2024-01-01T00:00:20', 40, 'a', 5),
                    ('2024-01-02T00:00:00', 1, 'a', 6)
                    """);
            drainWalQueue();
            assertSortedBits(token, true, true);
            assertKeyOrder(token);
            Assert.assertEquals(0, getDedupKeyOrderSortCount());

            // O3 merge spanning the whole day into a key-sorted partition must use the two-pointer
            // merge and skip orderDedupMergeIndexKeys while preserving exact key order.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 15, 'a', 10),
                    ('2024-01-01T00:00:00', 10, 'a', 20),
                    ('2024-01-01T00:00:10', 5, 'a', 30),
                    ('2024-01-01T00:00:20', 20, 'b', 40)
                    """);
            drainWalQueue();
            assertSortedBits(token, true, true);
            assertKeyOrder(token);
            Assert.assertEquals("key-sorted O3 merge must not run post-merge key sort", 0, getDedupKeyOrderSortCount());

            // Control: clearing the sorted bit via DEDUP ENABLE forces the full-day merge to run
            // orderDedupMergeIndexKeys to reclaim the sorted bit.
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            drainWalQueue();
            assertSortedBits(token, false, false);
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 1, 'a', 50),
                    ('2024-01-01T00:00:20', 50, 'c', 60)
                    """);
            drainWalQueue();
            assertSortedBits(token, true, false);
            assertKeyOrder(token, 0);
            Assert.assertTrue("unsorted full-partition O3 merge must run post-merge key sort", getDedupKeyOrderSortCount() > 0);
        });
    }

    @Test
    public void testPieceKeyOrderedMergeSkipsPostMergeSort() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k, s)");
            final TableToken token = engine.verifyTableName("x");
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 20, 'b', 1),
                    ('2024-01-01T00:00:00', 10, 'a', 2),
                    ('2024-01-01T00:00:10', 30, 'c', 3),
                    ('2024-01-01T00:00:10', 10, 'b', 4),
                    ('2024-01-02T00:00:00', 1, 'a', 5)
                    """);
            drainWalQueue();
            Assert.assertEquals(0, getDedupKeyOrderSortCount());

            // First O3 merge into day 1 creates a key-sorted composite piece without post-merge sort.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 15, 'a', 10),
                    ('2024-01-01T00:00:10', 5, 'a', 20)
                    """);
            drainWalQueue();
            Assert.assertEquals(0, getDedupKeyOrderSortCount());
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertTrue(reader.getGeometry().getPieceCount(0) > 0);
                final long dedupVersion = reader.getMetadata().getDedupVersion();
                for (int p = 0, n = reader.getGeometry().getPieceCount(0); p < n; p++) {
                    Assert.assertEquals(dedupVersion, reader.getGeometry().getPieceDedupSortVersion(0, p));
                }
            }
            assertDayOneKeyOrder();

            // Second O3 merge into the same key-sorted piece also skips post-merge sort.
            execute("""
                    INSERT INTO x VALUES
                    ('2024-01-01T00:00:00', 12, 'b', 30),
                    ('2024-01-01T00:00:10', 10, 'b', 40)
                    """);
            drainWalQueue();
            Assert.assertEquals("key-sorted piece merge must not run post-merge key sort", 0, getDedupKeyOrderSortCount());
            assertDayOneKeyOrder();

            // Control: bumping dedupVersion invalidates piece dedupSortVersion, so merging into the
            // piece runs orderDedupMergeIndexKeys to restore key order.
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00', 1, 'a', 50)");
            drainWalQueue();
            Assert.assertTrue("unsorted piece merge must run post-merge key sort", getDedupKeyOrderSortCount() > 0);
            assertDayOneKeyOrder();
        });
    }

    @Test
    public void testSplitPartitionKeyOrder() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE oracle (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("x");
            // Four rows per timestamp with descending keys, written without dedup.
            executeBoth("INSERT INTO %s SELECT dateadd('s', ((x - 1) / 4)::INT, '2024-01-01'::TIMESTAMP), 100_000 - x, 's' || (x % 3), x::INT FROM long_sequence(4000)");
            executeBoth("INSERT INTO %s VALUES ('2024-01-02', 1, 'a', 1)");
            // The oracle stays without dedup: no row below repeats a key, so both tables hold the same rows.
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
            drainWalQueue();
            assertSortedBits(token, false, false);

            // A row near the end of day one splits it: neither part widens, so both stay unmarked.
            executeBoth("INSERT INTO %s VALUES ('2024-01-01T00:16:30', 7, 'a', -1)");
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(3, reader.getPartitionCount());
            }
            assertSortedBits(token, false, false, false);
            assertOracle();

            // The same on a partition that is in key order: both parts keep the bit.
            executeBoth("INSERT INTO %s SELECT dateadd('s', ((x - 1) / 4)::INT, '2024-01-03'::TIMESTAMP), 100_000 - x, 's' || (x % 3), x::INT FROM long_sequence(4000)");
            executeBoth("INSERT INTO %s VALUES ('2024-01-04', 1, 'a', 1)");
            assertSortedBits(token, false, false, false, true, true);
            executeBoth("INSERT INTO %s VALUES ('2024-01-03T00:16:30', 7, 'a', -1)");
            assertSortedBits(token, false, false, false, true, true, true);
            assertKeyOrder(token, 3);
            assertKeyOrder(token, 4);
            assertOracle();
        });
    }

    @Test
    public void testSquashSplitPartitionsDedupKeyOrder() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1024);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 20);
        assertMemoryLeak(() -> {
            final TableToken token = createThreeSplitDaysWithMixedKeyOrder();

            execute("ALTER TABLE x SQUASH PARTITIONS");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(4, reader.getPartitionCount());
            }
            // Day 1 ([true, false]) and Day 2 ([false, true]) must stay unmarked; Day 3 ([true, true]) keeps the bit.
            assertSortedBits(token, false, false, true, false);
            assertKeyOrder(token, 2);
            assertResendDeduplicatesAllThreeDays(token);
        });
    }

    @Test
    public void testAutoSquashSplitPartitionsDedupKeyOrder() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1024);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 20);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            final TableToken token = createThreeSplitDaysWithMixedKeyOrder();
            // Lowering the split cap triggers non-forced squashSplitPartitions on the next commit.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 1);
            execute("INSERT INTO x VALUES ('2024-01-05', 1, 'a', 1)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(5, reader.getPartitionCount());
            }
            assertSortedBits(token, false, false, true, false, true);
            assertKeyOrder(token, 2);
            assertResendDeduplicatesAllThreeDays(token);
        });
    }

    @Test
    public void testCompactionMergeSplitPartitionsDedupKeyOrder() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1024);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 20);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "1h");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0ms");
        assertMemoryLeak(() -> {
            setCurrentMicros(1);
            final TableToken token = createThreeSplitDaysWithMixedKeyOrder();

            final AtomicLong ticks = new AtomicLong(MicrosecondClockImpl.INSTANCE.getTicks() + 2 * Micros.HOUR_MICROS);
            final Clock idleClock = ticks::incrementAndGet;
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine, configuration.getFilesFacade(), idleClock)) {
                job.run();
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(4, reader.getPartitionCount());
            }
            assertSortedBits(token, false, false, true, false);
            assertKeyOrder(token, 2);
            assertResendDeduplicatesAllThreeDays(token);
        });
    }

    @Test
    public void testTouchingTimestampAppendKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k, s)");
            final TableToken token = engine.verifyTableName("x");
            // Single-timestamp partition so a non-duplicate commit at the same timestamp takes the appendOnly path.
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:01', 5, 'b', 1)");
            drainWalQueue();
            assertSortedBits(token, true);
            assertKeyOrder(token);

            // Touching timestamp with a larger key: appending preserves key order and keeps the bit.
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:01', 10, 'a', 2)");
            drainWalQueue();
            assertSortedBits(token, true);
            assertKeyOrder(token);

            // Touching timestamp with a smaller key: appending puts k=1 after k=10, so the bit must be cleared.
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:01', 1, 'a', 3)");
            drainWalQueue();
            assertSortedBits(token, false);
            assertQuery("SELECT * FROM x ORDER BY ts, k, s").noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns("""
                    ts\tk\ts\tv
                    2024-01-01T00:00:01.000000Z\t1\ta\t3
                    2024-01-01T00:00:01.000000Z\t5\tb\t1
                    2024-01-01T00:00:01.000000Z\t10\ta\t2
                    """);
        });
    }

    private static void assertDayOneKeyOrder() throws Exception {
        try (
                RecordCursorFactory factory = select("SELECT ts, k, s FROM x WHERE ts IN '2024-01-01'");
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final Record record = cursor.getRecord();
            long prevTs = Long.MIN_VALUE;
            long prevK = Long.MIN_VALUE;
            int prevSym = Integer.MIN_VALUE;
            int rows = 0;
            while (cursor.hasNext()) {
                final long ts = record.getTimestamp(0);
                final long k = record.getLong(1);
                final int sym = record.getInt(2);
                if (rows > 0) {
                    Assert.assertTrue("ts out of order", prevTs <= ts);
                    if (prevTs == ts) {
                        Assert.assertTrue("k out of order: " + prevK + " before " + k, prevK <= k);
                        if (prevK == k) {
                            Assert.assertTrue("symbol key out of order: " + prevSym + " before " + sym, prevSym <= sym);
                        }
                    }
                }
                prevTs = ts;
                prevK = k;
                prevSym = sym;
                rows++;
            }
            Assert.assertTrue(rows > 0);
        }
    }

    private static long getDedupKeyOrderSortCount() {
        try (TableWriter writer = getWriter("x")) {
            return writer.getDedupKeyOrderSortCount();
        }
    }

    private static void assertKeyOrder(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                if (reader.getTxFile().isPartitionDedupSorted(i)) {
                    assertKeyOrder(reader, i);
                }
            }
        }
    }

    private static void assertKeyOrder(TableToken token, int partitionIndex) {
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertTrue(reader.getTxFile().isPartitionDedupSorted(partitionIndex));
            assertKeyOrder(reader, partitionIndex);
        }
    }

    /**
     * Reads the partition's column files in row order: timestamps ascend, and the rows of one timestamp ascend by
     * {@code (k, s)}, a signed integer and the symbol's integer key, as WAL apply compares them.
     */
    private static void assertKeyOrder(TableReader reader, int partitionIndex) {
        final long rowCount = reader.openPartition(partitionIndex);
        Assert.assertTrue(rowCount > 0);
        final int base = reader.getColumnBase(partitionIndex);
        final int kIndex = reader.getMetadata().getColumnIndex("k");
        final boolean isLongKey = reader.getMetadata().getColumnType(kIndex) == ColumnType.LONG;
        final MemoryCR k = reader.getColumn(TableReader.getPrimaryColumnIndex(base, kIndex));
        final int sIndex = reader.getMetadata().getColumnIndexQuiet("s");
        final MemoryCR s = sIndex > -1 ? reader.getColumn(TableReader.getPrimaryColumnIndex(base, sIndex)) : null;
        final MemoryCR ts = reader.getColumn(TableReader.getPrimaryColumnIndex(base, reader.getMetadata().getTimestampIndex()));
        for (long row = 1; row < rowCount; row++) {
            final long prevTs = ts.getLong((row - 1) * Long.BYTES);
            final long thisTs = ts.getLong(row * Long.BYTES);
            Assert.assertTrue(prevTs <= thisTs);
            if (prevTs < thisTs) {
                continue;
            }
            final long prevK = isLongKey ? k.getLong((row - 1) * Long.BYTES) : k.getInt((row - 1) * Integer.BYTES);
            final long thisK = isLongKey ? k.getLong(row * Long.BYTES) : k.getInt(row * Integer.BYTES);
            Assert.assertTrue("partition " + partitionIndex + ", row " + row + ": k " + prevK + " before " + thisK, prevK <= thisK);
            if (prevK == thisK && s != null) {
                Assert.assertTrue(
                        "partition " + partitionIndex + ", row " + row + ": symbol key order",
                        s.getInt((row - 1) * Integer.BYTES) <= s.getInt(row * Integer.BYTES)
                );
            }
        }
    }

    private static void assertSortedBits(TableToken token, boolean... expected) {
        try (TableReader reader = engine.getReader(token)) {
            final StringSink actual = new StringSink();
            final StringSink wanted = new StringSink();
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                actual.put(reader.getTxFile().isPartitionDedupSorted(i) ? '1' : '0');
            }
            for (boolean bit : expected) {
                wanted.put(bit ? '1' : '0');
            }
            TestUtils.assertEquals(wanted, actual);
        }
    }

    /**
     * Reads the first day in storage order and checks that the rows of one timestamp ascend by the dedup keys
     * {@code (k VARCHAR, s STRING, b LONG, k2 VARCHAR)}, compared as WAL apply compares them: NULL first, then a
     * variable-size value by its length and then by its bytes, a number as a signed integer.
     */
    private static void assertVarSizeKeyOrder() throws Exception {
        try (
                RecordCursorFactory factory = select("SELECT ts, k, s, b, k2 FROM x WHERE ts IN '2024-01-01'");
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final Record record = cursor.getRecord();
            long prevTs = Long.MIN_VALUE;
            String prevK = null;
            String prevS = null;
            long prevB = 0;
            String prevK2 = null;
            long tieCount = 0;
            long row = 0;
            while (cursor.hasNext()) {
                final long ts = record.getTimestamp(0);
                final Utf8Sequence kValue = record.getVarcharA(1);
                final String k = kValue != null ? kValue.toString() : null;
                final CharSequence sValue = record.getStrA(2);
                final String s = sValue != null ? sValue.toString() : null;
                final long b = record.getLong(3);
                final Utf8Sequence k2Value = record.getVarcharA(4);
                final String k2 = k2Value != null ? k2Value.toString() : null;
                Assert.assertTrue(prevTs <= ts);
                if (prevTs == ts) {
                    tieCount++;
                    int diff = compareVarSize(prevK, k);
                    if (diff == 0) {
                        diff = compareVarSize(prevS, s);
                    }
                    if (diff == 0) {
                        diff = Long.compare(prevB, b);
                    }
                    if (diff == 0) {
                        diff = compareVarSize(prevK2, k2);
                    }
                    Assert.assertTrue(
                            "row " + row + ": (" + prevK + ", " + prevS + ", " + prevB + ", " + prevK2 + ") before (" + k + ", " + s + ", " + b + ", " + k2 + ')',
                            diff <= 0
                    );
                }
                prevTs = ts;
                prevK = k;
                prevS = s;
                prevB = b;
                prevK2 = k2;
                row++;
            }
            Assert.assertTrue(tieCount > 100);
        }
    }

    // NULL first, then by length, then by content. The values are ASCII, so chars and bytes compare alike.
    private static int compareVarSize(String l, String r) {
        final int lLen = l != null ? l.length() : -1;
        final int rLen = r != null ? r.length() : -1;
        if (lLen != rLen) {
            return Integer.compare(lLen, rLen);
        }
        return lLen > 0 ? Integer.signum(l.compareTo(r)) : 0;
    }

    /**
     * Day one without dedup: 40 timestamps of five rows with VARCHAR and STRING values of several lengths, NULLs
     * among them, in no key order. Then two more columns, so the rows so far sit below their column tops, and 40
     * more rows with values in them. Then dedup on all four.
     */
    private static void createVarSizeKeyTable() throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, k VARCHAR, s STRING, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO x SELECT
                    dateadd('s', ((x - 1) / 5)::INT, '2024-01-01'::TIMESTAMP),
                    CASE WHEN x % 7 = 0 THEN NULL WHEN x % 3 = 0 THEN 'a-varchar-longer-than-the-inlined-size-' || (300 - x) ELSE 'v' || (300 - x) END::VARCHAR,
                    CASE WHEN x % 4 = 0 THEN NULL ELSE rpad('s', (x % 3 + 1)::INT, 's') || (9 - x % 9) END::STRING,
                    x::INT
                FROM long_sequence(200)
                """);
        execute("INSERT INTO x VALUES ('2024-01-02', 'a', 'a', 0)");
        drainWalQueue();
        execute("ALTER TABLE x ADD COLUMN b LONG");
        execute("ALTER TABLE x ADD COLUMN k2 VARCHAR");
        execute("""
                INSERT INTO x SELECT
                    dateadd('s', (50 + (x - 1) / 5)::INT, '2024-01-01'::TIMESTAMP),
                    'w' || (x % 2),
                    CASE WHEN x % 4 = 0 THEN NULL ELSE 'a' END::STRING,
                    (x + 1000)::INT,
                    CASE WHEN x % 6 = 0 THEN NULL ELSE 50 - x END,
                    CASE WHEN x % 5 = 0 THEN NULL ELSE 'k' || (50 - x) END::VARCHAR
                FROM long_sequence(40)
                """);
        execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s, b, k2)");
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("x")));
    }

    private static void executeBoth(String sql) throws Exception {
        execute(sql.replace("%s", "x"));
        execute(sql.replace("%s", "oracle"));
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("x")));
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("oracle")));
    }

    // Two days, each with timestamps that hold several rows, inserted with descending keys.
    private static void insertTwoDays() throws Exception {
        final String sql = """
                INSERT INTO %s VALUES
                ('2024-01-01T00:00:01', 3, 'b', 1),
                ('2024-01-01T00:00:01', 2, 'b', 2),
                ('2024-01-01T00:00:01', 2, 'a', 3),
                ('2024-01-01T00:00:02', 9, 'a', 4),
                ('2024-01-01T00:00:02', 1, 'c', 5),
                ('2024-01-02T00:00:01', 6, 'a', 6),
                ('2024-01-02T00:00:02', 5, 'b', 7),
                ('2024-01-02T00:00:02', 4, 'a', 8)
                """;
        execute(sql.replace("%s", "x"));
        drainWalQueue();
    }

    /**
     * Creates a DEDUP WAL table with 3 split days plus a 4th anchor day:
     * Day 1: [sorted, unsorted] (prefix rewritten in key order, split suffix still unsorted)
     * Day 2: [unsorted, sorted] (prefix still unsorted, split suffix rewritten in key order)
     * Day 3: [sorted, sorted] (both parts written under DEDUP)
     * Day 4: [unsorted] (anchor written before DEDUP ENABLE)
     */
    private static TableToken createThreeSplitDaysWithMixedKeyOrder() throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, k LONG, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final TableToken token = engine.verifyTableName("x");
        // Days 1 and 2 written without dedup, 4 rows per timestamp in descending key order.
        execute("INSERT INTO x SELECT dateadd('s', ((x - 1) / 4)::INT, '2024-01-01'::TIMESTAMP), 100_000 - x, 's' || (x % 3), x::INT FROM long_sequence(4000)");
        execute("INSERT INTO x SELECT dateadd('s', ((x - 1) / 4)::INT, '2024-01-02'::TIMESTAMP), 100_000 - x, 's' || (x % 3), x::INT FROM long_sequence(4000)");
        execute("INSERT INTO x VALUES ('2024-01-04', 1, 'a', 1)");
        drainWalQueue();

        execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts, k, s)");
        drainWalQueue();
        assertSortedBits(token, false, false, false);

        // Day 3 written after DEDUP ENABLE so it starts in key order.
        execute("INSERT INTO x SELECT dateadd('s', ((x - 1) / 4)::INT, '2024-01-03'::TIMESTAMP), 100_000 - x, 's' || (x % 3), x::INT FROM long_sequence(4000)");
        drainWalQueue();
        assertSortedBits(token, false, false, true, false);

        // Split each of the first three days near the end (00:16:30).
        execute("INSERT INTO x VALUES ('2024-01-01T00:16:30', 7, 'a', -1)");
        execute("INSERT INTO x VALUES ('2024-01-02T00:16:30', 7, 'a', -1)");
        execute("INSERT INTO x VALUES ('2024-01-03T00:16:30', 7, 'a', -1)");
        drainWalQueue();
        assertSortedBits(token, false, false, false, false, true, true, false);

        // Rewrite ONLY Day 1's first split folder (span 00:00:00..00:16:29) so Day 1 becomes [true, false].
        execute("INSERT INTO x VALUES ('2024-01-01T00:00:00', -1, 'a', -2), ('2024-01-01T00:16:29', -1, 'a', -3)");
        // Rewrite ONLY Day 2's second split folder (span 00:16:30..00:16:39) so Day 2 becomes [false, true].
        execute("INSERT INTO x VALUES ('2024-01-02T00:16:30', -1, 'a', -2), ('2024-01-02T00:16:39', -1, 'a', -3)");
        drainWalQueue();
        assertSortedBits(token, true, false, false, true, true, true, false);
        return token;
    }

    private void assertResendDeduplicatesAllThreeDays(TableToken token) throws Exception {
        // Re-send existing keys from the unsorted regions of Day 1 (suffix at 00:16:35) and Day 2 (prefix at 00:00:05),
        // as well as Day 3 (sorted). A false dedup-sorted bit on Day 1 or Day 2 would let the two-pointer merge miss
        // the existing key and store duplicates.
        // At second S (0-based), x in [4*S+1 .. 4*S+4] has k = 100_000 - x, s = 's' || (x % 3).
        // Day 1 suffix: S = 995 (00:16:35) -> x = 3984, k = 96016, s = 's0' (smallest k at that timestamp, stored last).
        // Day 2 prefix: S = 5 (00:00:05) -> x = 24, k = 99976, s = 's0' (smallest k at that timestamp, stored last).
        // Day 3 sorted: S = 500 (00:08:20) -> x = 2004, k = 97996, s = 's0'.
        execute("INSERT INTO x VALUES " +
                "('2024-01-01T00:16:35', 96016, 's0', 777001)," +
                "('2024-01-02T00:00:05', 99976, 's0', 777002)," +
                "('2024-01-03T00:08:20', 97996, 's0', 777003)");
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

        assertQuery("SELECT count() FROM (SELECT ts, k, s, count() c FROM x GROUP BY ts, k, s) WHERE c > 1")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n0\n");
        assertQuery("SELECT ts, k, s, v FROM x WHERE v >= 777000 ORDER BY ts")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("""
                        ts\tk\ts\tv
                        2024-01-01T00:16:35.000000Z\t96016\ts0\t777001
                        2024-01-02T00:00:05.000000Z\t99976\ts0\t777002
                        2024-01-03T00:08:20.000000Z\t97996\ts0\t777003
                        """);
    }

    private void assertOracle() throws Exception {
        // The key order is physical: a query that sorts on the full key reads the same rows from both tables.
        final String query = "SELECT * FROM %s ORDER BY ts, k, s, v";
        final String expected = TestUtils.printSqlToString(engine, sqlExecutionContext, query.replace("%s", "oracle"), new StringSink());
        assertQuery(query.replace("%s", "x")).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
    }
}
