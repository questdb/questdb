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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.PartitionDeltaWriter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.CairoTestConfiguration;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * WAL apply forms blocks of transactions that write delta-active partitions as it forms native ones, and gives
 * Delta each row's transaction. Values name their transaction: value {@code k * 100 + row} is a row of the
 * test's transaction {@code k}.
 */
public class WalApplyDeltaBlockTest extends AbstractCairoTest {
    private static final long DAY_2020_01_01 = 1_577_836_800_000_000L;
    private static final long DAY_MICROS = 86_400_000_000L;
    private static final long MINUTE_MICROS = 60_000_000L;
    // The seqTxn up to which every mock catalog acknowledges a replay, -1 for none.
    private static final AtomicLong catalogAcknowledgedSeqTxn = new AtomicLong(-1);
    private static final LongList initializedPartitions = new LongList();
    private static final ObjList<Publication> publications = new ObjList<>();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionDeltaWriter newPartitionDeltaWriter() {
                return new PartitionDeltaWriter() {
                    @Override
                    public void initialize(TableWriter writer, int partitionIndex) {
                        initializedPartitions.add(writer.getPartitionTimestamp(partitionIndex));
                    }

                    @Override
                    public boolean purge(CairoEngine engine, TableToken tableToken, Path partitionDir) {
                        return true;
                    }

                    @Override
                    public void readTimestampBounds(TableWriter writer, int partitionIndex, long boundsAddr) {
                        Unsafe.getUnsafe().putLong(boundsAddr, Long.MAX_VALUE);
                        Unsafe.getUnsafe().putLong(boundsAddr + Long.BYTES, Long.MIN_VALUE);
                    }

                    @Override
                    public boolean rollback(TableWriter writer, int partitionIndex, long seqTxn) {
                        return false;
                    }

                    @Override
                    public long writeCommit(
                            TableWriter writer,
                            long partitionTimestamp,
                            long partitionNameTxn,
                            ReadOnlyObjList<? extends MemoryCR> o3Columns,
                            long sortedTimestampsAddr,
                            long srcOooLo,
                            long srcOooHi,
                            long seqTxn,
                            long firstSeqTxn,
                            long rowTxnOffsetsAddr,
                            long commitTimestamp
                    ) {
                        assertEquals(firstSeqTxn == seqTxn, rowTxnOffsetsAddr == 0);
                        final long ack = catalogAcknowledgedSeqTxn.get();
                        if (firstSeqTxn < seqTxn && ack >= firstSeqTxn && ack < seqTxn) {
                            return ack;
                        }
                        final int rows = (int) (srcOooHi - srcOooLo + 1);
                        final long valuesAddr = o3Columns.getQuick(TableWriter.getPrimaryColumnIndex(0)).addressOf(0);
                        final Publication publication = new Publication(partitionTimestamp, srcOooLo, firstSeqTxn, seqTxn, rows);
                        for (int r = 0; r < rows; r++) {
                            final long row = srcOooLo + r;
                            // The timestamp index holds (timestamp, row) pairs
                            publication.timestamps[r] = Unsafe.getUnsafe().getLong(sortedTimestampsAddr + row * 2 * Long.BYTES);
                            publication.values[r] = Unsafe.getUnsafe().getInt(valuesAddr + row * Integer.BYTES);
                            publication.seqTxns[r] = rowTxnOffsetsAddr == 0
                                    ? seqTxn
                                    : firstSeqTxn + Unsafe.getUnsafe().getInt(rowTxnOffsetsAddr + (long) r * Integer.BYTES);
                        }
                        publications.add(publication);
                        return -1;
                    }
                };
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void resetMock() {
        catalogAcknowledgedSeqTxn.set(-1);
        initializedPartitions.clear();
        publications.clear();
    }

    @Test
    public void testBlockFromTwoWalWriters() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("two_writers");
            final TableToken token = engine.verifyTableName("two_writers");
            // Each WAL writer has its own segment, and the sort enumerates segment by segment: the
            // transactions of the second writer come after all of the first's.
            try (WalWriter first = engine.getWalWriter(token); WalWriter second = engine.getWalWriter(token)) {
                for (int k = 0; k < 6; k++) {
                    final WalWriter writer = k % 2 == 0 ? first : second;
                    for (int r = 0; r < 3; r++) {
                        final TableWriter.Row row = writer.newRow(DAY_2020_01_01 + (r * 10 + 5 - k) * MINUTE_MICROS);
                        row.putInt(0, k * 100 + r);
                        row.append();
                    }
                    writer.commit();
                }
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 6, 18, applied);
        });
    }

    @Test
    public void testBlockInitializesAllDeltaPartitionsWithoutCatalog() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTableOfThreePartitions("init_two_delta", 0, 4);
            final long day5 = DAY_2020_01_01 + 4 * DAY_MICROS;
            // Txn 0 writes day 1; txn 1 writes day 5. Neither partition has a catalog yet, so
            // initDeltaPartitionsOfBlock must initialize both before the block publishes.
            insert("init_two_delta", 0, 10, 20);
            insert("init_two_delta", 1, 4 * DAY_MICROS / MINUTE_MICROS + 10, 4 * DAY_MICROS / MINUTE_MICROS + 20);
            drainWalQueue();
            assertEquals(2, initializedPartitions.size());
            initializedPartitions.sort();
            assertEquals(DAY_2020_01_01, initializedPartitions.getQuick(0));
            assertEquals(day5, initializedPartitions.getQuick(1));
            assertEquals(2, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 2, 2, applied);
            assertPublication(publications.getQuick(1), applied + 1, applied + 2, 2, applied);
        });
    }

    @Test
    public void testBlockOfInOrderTransactions() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("in_order");
            // One WAL writer's transactions in order: the block applies without the sort
            for (int k = 0; k < 5; k++) {
                insert("in_order", k, k * 3, k * 3 + 1, k * 3 + 2);
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 5, 15, applied);
        });
    }

    @Test
    public void testBlockOfOverlappingTransactions() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("overlapping");
            // Equal timestamps across transactions too: the sort keeps them in transaction order
            for (int k = 0; k < 5; k++) {
                insert("overlapping", k, 40 - k, 20, k, 20 + k * 2);
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 5, 20, applied);
        });
    }

    @Test
    public void testBlockSpanningNativeAndDeltaPartitions() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("mixed");
            // 2020-01-10 is the native last partition. The block's first transaction writes the delta-active
            // one, so the Delta gate admits the block; transaction 1 writes only the native partition.
            final long nativeDay = 9 * DAY_MICROS / MINUTE_MICROS;
            insert("mixed", 0, 30, nativeDay + 30);
            insert("mixed", 1, nativeDay + 10, nativeDay + 20);
            insert("mixed", 2, 10, 20);
            insert("mixed", 3, nativeDay + 5, 25);
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication publication = publications.getQuick(0);
            assertEquals(DAY_2020_01_01, publication.partitionTimestamp);
            // The bounds are the block's; the rows hold only the transactions that wrote the partition
            assertPublication(publication, applied + 1, applied + 4, 4, applied);
            for (int r = 0; r < publication.values.length; r++) {
                assertNotEquals(1, publication.values[r] / 100);
            }
            assertQuery("SELECT v, ts FROM mixed ORDER BY ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            -1\t2020-01-01T00:00:00.000000Z
                            -2\t2020-01-10T00:00:00.000000Z
                            300\t2020-01-10T00:05:00.000000Z
                            100\t2020-01-10T00:10:00.000000Z
                            101\t2020-01-10T00:20:00.000000Z
                            1\t2020-01-10T00:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testCutBlockReportsItsRowsToPressureControl() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("pressure");
            final TableToken token = engine.verifyTableName("pressure");
            insert("pressure", 0, 10, 20);
            insert("pressure", 1, 30, 40, 50);
            insertRows("pressure", 2, 501);
            // One apply per job run: the block of the two small transactions, cut before the large one
            setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
            try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
                engine.notifyWalTxnCommitted(token);
                job.run();
            }
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 2, 5, applied);
            // An out-of-memory failure sizes the next block by the 5 rows this apply took, not by the 506 the
            // block it cut held
            final TableWriterPressureControl control = engine.getTableSequencerAPI().getTxnTracker(token).getMemPressureControl();
            control.onOutOfMemory();
            assertTrue(control.getMaxBlockRowCount() <= 5);
            drainWalQueue();
            assertEquals(2, publications.size());
            assertPublication(publications.getQuick(1), applied + 3, applied + 3, 501, applied);
        });
    }

    @Test
    public void testDeltaActiveLastPartitionTakesNoFastAppend() throws Exception {
        // Merge-append tables take no fast append at all
        final String mergeAppend = configuration.isO3PartitionMergeAppendEnabled() ? "true" : "false";
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        try {
            assertLastPartitionTakesNoFastAppend();
        } finally {
            // Overrides outlive the test
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, mergeAppend);
        }
    }

    @Test
    public void testLargeInOrderTransactionsApplyAsOneBlock() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("large_in_order");
            // One WAL writer's transactions in timestamp order, larger than a sorted block takes: the block applies
            // them without the sort, so it takes them all, and ends before the transaction that overlaps them,
            // where the sort would start.
            insertRows("large_in_order", 0, 501, 0);
            insertRows("large_in_order", 1, 600, 501);
            insertRows("large_in_order", 2, 700, 1_101);
            insert("large_in_order", 3, 1);
            drainWalQueue();
            assertEquals(2, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 3, 1_801, applied);
            assertPublication(publications.getQuick(1), applied + 4, applied + 4, 1, applied);
        });
    }

    @Test
    public void testLargeOutOfOrderFirstTransactionAppliesAlone() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("large_ooo_first");
            final TableToken token = engine.verifyTableName("large_ooo_first");
            // 501 rows with strictly decreasing timestamps: internally out-of-order (sortFreeTxnCount == 0)
            // and > DELTA_BLOCK_MAX_TXN_ROWS as the first transaction of the block (k == 0).
            execute("INSERT INTO large_ooo_first SELECT (x % 100)::INT, (" + DAY_2020_01_01
                    + " + (600 - x) * 1_000_000)::TIMESTAMP FROM long_sequence(501)");
            insert("large_ooo_first", 1, 10, 20);
            insert("large_ooo_first", 2, 15, 25);
            drainWalQueue();
            assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertEquals(2, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 1, 501, applied);
            assertPublication(publications.getQuick(1), applied + 2, applied + 3, 4, applied);

            // Standalone >500-row internally out-of-order transaction with no trailing transactions.
            publications.clear();
            execute("INSERT INTO large_ooo_first SELECT (300 + x % 100)::INT, (" + DAY_2020_01_01
                    + " + (1_200 - x) * 1_000_000)::TIMESTAMP FROM long_sequence(501)");
            drainWalQueue();
            assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 4, applied + 4, 501, applied);
        });
    }

    @Test
    public void testLargeTransactionsApplyAlone() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("large");
            // A transaction of more rows than a Delta block takes applies alone when the block sorts, as Delta
            // publishes its sorted rows for less than a block sorts them: these transactions overlap. Blocks end
            // around it; one of exactly the limit still joins.
            insertRows("large", 0, 501);
            insert("large", 1, 1, 2);
            insertRows("large", 2, 500);
            insertRows("large", 3, 501);
            insertRows("large", 4, 600);
            insert("large", 5, 5);
            drainWalQueue();
            assertEquals(5, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 1, 501, applied);
            assertPublication(publications.getQuick(1), applied + 2, applied + 3, 502, applied);
            assertPublication(publications.getQuick(2), applied + 4, applied + 4, 501, applied);
            assertPublication(publications.getQuick(3), applied + 5, applied + 5, 600, applied);
            assertPublication(publications.getQuick(4), applied + 6, applied + 6, 1, applied);
        });
    }

    @Test
    public void testReplayFallsBackToSingleTxnOnStraddledCatalog() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("replay");
            for (int k = 0; k < 5; k++) {
                insert("replay", k, 10 - k, 20 + k);
            }
            // A catalog that cannot roll back acknowledges the first two transactions, e.g. one an earlier version
            // compacted above a save point: the straddling block falls back to 1-by-1 through applied + 2, then
            // resumes batching for the remaining transactions.
            catalogAcknowledgedSeqTxn.set(applied + 2);
            drainWalQueue();
            assertEquals(3, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 1, 2, applied);
            assertPublication(publications.getQuick(1), applied + 2, applied + 2, 2, applied);
            assertPublication(publications.getQuick(2), applied + 3, applied + 5, 6, applied);
        });
    }

    @Test
    public void testReplayRollbackUndoesEarlierNativePartitionBeforeSingleTxnFallback() throws Exception {
        assertMemoryLeak(() -> {
            // 2020-01-01 is native; 2020-01-05 is delta-active. When the block writes native 2020-01-01 first and
            // then straddles 2020-01-05's committed catalog, TableWriter must roll back the native write before
            // replaying 1-by-1 so 2020-01-01 has no duplicate rows.
            final long applied = createTableOfThreePartitions("replay_native_then_delta", 4);
            final long day5 = DAY_2020_01_01 + 4 * DAY_MICROS;
            insertOverlappingIntoDays1And5("replay_native_then_delta");
            catalogAcknowledgedSeqTxn.set(applied + 2);
            drainWalQueue();
            assertEquals(3, publications.size());
            assertEquals(day5, publications.getQuick(0).partitionTimestamp);
            assertPublication(publications.getQuick(0), applied + 1, applied + 1, 2, applied);
            assertEquals(day5, publications.getQuick(1).partitionTimestamp);
            assertPublication(publications.getQuick(1), applied + 2, applied + 2, 2, applied);
            assertEquals(day5, publications.getQuick(2).partitionTimestamp);
            assertPublication(publications.getQuick(2), applied + 3, applied + 5, 6, applied);
            // Day 1 originally had 1 seed row, plus 5 rows from the 5 replayed transactions (zero duplicates).
            assertQuery("SELECT count() FROM replay_native_then_delta WHERE ts < '2020-01-02'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n6\n");
        });
    }

    @Test
    public void testSortFreeBlockAfterNonZeroSegmentOffset() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("nonzero_offset");
            final TableToken token = engine.verifyTableName("nonzero_offset");
            final long hotDay = DAY_2020_01_01 + 9 * DAY_MICROS;
            // Advance o3Lo within a single WAL segment using hot-partition rows, then commit two small
            // in-order transactions into the delta-active partition on the same writer so o3Lo > 0.
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                for (int i = 0; i < 600; i++) {
                    final TableWriter.Row row = walWriter.newRow(hotDay + (i + 1L) * 1_000_000L);
                    row.putInt(0, -10);
                    row.append();
                }
                walWriter.commit();
                drainWalQueue();
                assertEquals(0, publications.size());

                for (int k = 0; k < 2; k++) {
                    for (int r = 0; r < 3; r++) {
                        final TableWriter.Row row = walWriter.newRow(DAY_2020_01_01 + (k * 10L + r + 1) * MINUTE_MICROS);
                        row.putInt(0, (k + 1) * 100 + r);
                        row.append();
                    }
                    walWriter.commit();
                }
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication pub = publications.getQuick(0);
            assertTrue("expected non-zero segment offset, got " + pub.srcOooLo, pub.srcOooLo >= 600);
            assertPublication(pub, applied + 2, applied + 3, 6, applied);
        });
    }

    @Test
    public void testSortedBlockOver65536RowsKeepsEachRowsTransaction() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createTable("over_64k");
            // 140 overlapping transactions of 480 rows sort as one block of 67,200 rows: past 65,535 input rows, the
            // sort's reverse index takes 4-byte entries.
            for (int k = 0; k < 140; k++) {
                insertRows("over_64k", k, 480);
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 140, 67_200, applied);
        });
    }

    @Test
    public void testSortedBlockWritingNativeThenDeltaPartition() throws Exception {
        assertMemoryLeak(() -> {
            // Only 2020-01-05 is delta-active. Its slice of the sorted block starts after the rows of the native
            // 2020-01-01, whose transactions come in another order.
            final long applied = createTableOfThreePartitions("native_then_delta", 4);
            insertOverlappingIntoDays1And5("native_then_delta");
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication publication = publications.getQuick(0);
            assertEquals(DAY_2020_01_01 + 4 * DAY_MICROS, publication.partitionTimestamp);
            assertEquals(5, publication.srcOooLo);
            assertPublication(publication, applied + 1, applied + 5, 10, applied);
        });
    }

    @Test
    public void testSortedBlockWritingTwoDeltaPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // The slice of 2020-01-05 starts after the rows of 2020-01-01, whose transactions come in another order
            final long applied = createTableOfThreePartitions("two_delta", 0, 4);
            insertOverlappingIntoDays1And5("two_delta");
            drainWalQueue();
            assertEquals(2, publications.size());
            final Publication first = publications.getQuick(0);
            assertEquals(DAY_2020_01_01, first.partitionTimestamp);
            assertEquals(0, first.srcOooLo);
            assertPublication(first, applied + 1, applied + 5, 5, applied);
            final Publication second = publications.getQuick(1);
            assertEquals(DAY_2020_01_01 + 4 * DAY_MICROS, second.partitionTimestamp);
            assertEquals(5, second.srcOooLo);
            assertPublication(second, applied + 1, applied + 5, 10, applied);
        });
    }

    @Test
    public void testDedupBlockNoDuplicates() throws Exception {
        assertMemoryLeak(() -> {
            // Dedup enabled, distinct timestamps across transactions: exercises the SHUFFLE_INDEX_FORMAT branch
            // of fillWalBlockRowTxnOffsetsFromReverseIndex.
            final long applied = createDedupTable("dedup_no_dups", "DEDUP UPSERT KEYS(ts, k)");
            for (int k = 0; k < 5; k++) {
                execute("INSERT INTO dedup_no_dups VALUES ("
                        + (k * 100) + ", 's" + k + "', " + (DAY_2020_01_01 + (40 - k) * MINUTE_MICROS) + "::TIMESTAMP), ("
                        + (k * 100 + 1) + ", 's" + k + "', " + (DAY_2020_01_01 + (10 + k) * MINUTE_MICROS) + "::TIMESTAMP)");
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            assertDedupPublication(publications.getQuick(0), applied + 1, applied + 5, 10, applied);
        });
    }

    @Test
    public void testDedupBlockOver65536RowsKeepsEachSurvivorsTransaction() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createDedupTable("dedup_over_64k", "DEDUP UPSERT KEYS(ts, k)");
            // 140 transactions of 480 rows: 67,200 input rows give the sort's reverse index 4-byte entries, which dedup
            // keeps. Rows at even seconds share key 'a' in every transaction, so the last transaction's win; rows at
            // odd seconds have a key of their own transaction.
            for (int k = 0; k < 140; k++) {
                execute("INSERT INTO dedup_over_64k SELECT (" + k * 100 + " + x % 100)::INT, "
                        + "(CASE WHEN x % 2 = 0 THEN 'a' ELSE 'u" + k + "' END)::SYMBOL, "
                        + "(" + DAY_2020_01_01 + " + x * 1_000_000)::TIMESTAMP FROM long_sequence(480)");
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication publication = publications.getQuick(0);
            assertDedupPublication(publication, applied + 1, applied + 140, 240 + 140 * 240, applied);
            for (int r = 0; r < publication.values.length; r++) {
                if ((publication.timestamps[r] - DAY_2020_01_01) / 1_000_000 % 2 == 0) {
                    assertRowSeqTxn(publication, r, applied + 140);
                }
            }
        });
    }

    @Test
    public void testDedupSkipBlockTracksEarliestWinnerTxn() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createDedupTable("dedup_skip", "DEDUP SKIP KEYS(ts, k)");
            // At minute 20: key 'a' appears in txns 0, 2, 4 -> txn 0 wins under SKIP;
            //               key 'b' appears in txns 1, 3 -> txn 1 wins under SKIP;
            //               key 'c' appears only in txn 4 -> txn 4 wins.
            // Plus unique timestamps per txn across two WAL writers and >256 rows (revBytes = 2).
            final TableToken token = engine.verifyTableName("dedup_skip");
            try (WalWriter first = engine.getWalWriter(token); WalWriter second = engine.getWalWriter(token)) {
                for (int k = 0; k < 5; k++) {
                    final WalWriter writer = k % 2 == 0 ? first : second;
                    if (k % 2 == 0) {
                        appendDedupRow(writer, DAY_2020_01_01 + 20 * MINUTE_MICROS, k * 100, "a");
                    } else {
                        appendDedupRow(writer, DAY_2020_01_01 + 20 * MINUTE_MICROS, k * 100, "b");
                    }
                    if (k == 4) {
                        appendDedupRow(writer, DAY_2020_01_01 + 20 * MINUTE_MICROS, k * 100 + 1, "c");
                    }
                    for (int r = 0; r < 60; r++) {
                        appendDedupRow(writer, DAY_2020_01_01 + (30 + r * 5 + (4 - k)) * MINUTE_MICROS, k * 100 + 10 + r, "u" + r);
                    }
                    writer.commit();
                }
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication pub = publications.getQuick(0);
            // 3 surviving keys at minute 20 + 5 * 60 unique rows = 303 surviving rows (from 306 input rows)
            assertDedupPublication(pub, applied + 1, applied + 5, 303, applied);
            // At minute 20, the 3 surviving rows must belong to txns 0 ('a'), 1 ('b'), and 4 ('c').
            long[] min20Txns = new long[3];
            for (int r = 0; r < 3; r++) {
                assertEquals(DAY_2020_01_01 + 20 * MINUTE_MICROS, pub.timestamps[r]);
                min20Txns[r] = pub.seqTxns[r] - (applied + 1);
            }
            Arrays.sort(min20Txns);
            assertEquals("[0, 1, 4]", Arrays.toString(min20Txns));
        });
    }

    @Test
    public void testDedupTimestampOnlyBlock() throws Exception {
        assertMemoryLeak(() -> {
            // Timestamp-only dedup exercises dedupKeyCount == 0 (dedup_sorted_timestamp_index).
            final long applied = createDedupTable("dedup_ts_only", "DEDUP UPSERT KEYS(ts)");
            for (int k = 0; k < 4; k++) {
                execute("INSERT INTO dedup_ts_only VALUES ("
                        + (k * 100) + ", 'x', " + (DAY_2020_01_01 + 20 * MINUTE_MICROS) + "::TIMESTAMP), ("
                        + (k * 100 + 1) + ", 'y', " + (DAY_2020_01_01 + (10 + k) * MINUTE_MICROS) + "::TIMESTAMP)");
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication pub = publications.getQuick(0);
            // 4 unique rows at minutes 10..13 + 1 winner (txn 3) at minute 20 = 5 rows
            assertDedupPublication(pub, applied + 1, applied + 4, 5, applied);
            assertEquals(applied + 4, pub.seqTxns[4]);
            assertEquals(300, pub.values[4]);
        });
    }

    @Test
    public void testDedupUpsertBlockTracksLatestWinnerTxn() throws Exception {
        assertMemoryLeak(() -> {
            final long applied = createDedupTable("dedup_upsert", "DEDUP UPSERT KEYS(ts, k)");
            // Interleaved symbol keys across 5 txns: at minute 20, 'a' appears in 0,2,4 -> txn 4 wins;
            // 'b' appears in 1,3 -> txn 3 wins; 'c' appears in 0 -> txn 0 wins.
            for (int k = 0; k < 5; k++) {
                final StringBuilder sql = new StringBuilder("INSERT INTO dedup_upsert VALUES ");
                sql.append("(").append(k * 100).append(", '").append(k % 2 == 0 ? "a" : "b").append("', ")
                        .append(DAY_2020_01_01 + 20 * MINUTE_MICROS).append("::TIMESTAMP)");
                if (k == 0) {
                    sql.append(", (").append(k * 100 + 1).append(", 'c', ")
                            .append(DAY_2020_01_01 + 20 * MINUTE_MICROS).append("::TIMESTAMP)");
                }
                sql.append(", (").append(k * 100 + 2).append(", 'u").append(k).append("', ")
                        .append(DAY_2020_01_01 + (40 - k) * MINUTE_MICROS).append("::TIMESTAMP)");
                execute(sql);
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            final Publication pub = publications.getQuick(0);
            // 3 survivors at minute 20 ('a'->4, 'b'->3, 'c'->0) + 5 unique rows at 36..40 = 8 rows
            assertDedupPublication(pub, applied + 1, applied + 5, 8, applied);
            long[] min20Txns = new long[3];
            for (int r = 0; r < 3; r++) {
                assertEquals(DAY_2020_01_01 + 20 * MINUTE_MICROS, pub.timestamps[r]);
                min20Txns[r] = pub.seqTxns[r] - (applied + 1);
            }
            Arrays.sort(min20Txns);
            assertEquals("[0, 3, 4]", Arrays.toString(min20Txns));
        });
    }

    private static void appendDedupRow(WalWriter writer, long timestamp, int value, String key) {
        final TableWriter.Row row = writer.newRow(timestamp);
        row.putInt(0, value);
        row.putSym(1, key);
        row.append();
    }

    /**
     * Same as {@link #assertPublication}, except equal timestamps are ordered by dedup key rather than
     * transaction order.
     */
    private static void assertDedupPublication(Publication publication, long firstSeqTxn, long seqTxn, int rows, long applied) {
        assertEquals(firstSeqTxn, publication.firstSeqTxn);
        assertEquals(seqTxn, publication.seqTxn);
        assertEquals(rows, publication.values.length);
        for (int r = 0; r < rows; r++) {
            final long rowSeqTxn = publication.seqTxns[r];
            assertRowSeqTxn(publication, r, applied + 1 + publication.values[r] / 100);
            assertTrue(rowSeqTxn >= firstSeqTxn && rowSeqTxn <= seqTxn);
            if (r > 0) {
                assertTrue("timestamp order at row " + r, publication.timestamps[r - 1] <= publication.timestamps[r]);
            }
        }
    }

    private static long createDedupTable(String name, String dedupClause) throws Exception {
        execute("CREATE TABLE " + name + " (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL " + dedupClause);
        execute("INSERT INTO " + name + " VALUES (-1, 'init', '2020-01-01T00:00:00'), (-2, 'init', '2020-01-10T00:00:00')");
        drainWalQueue();
        try (TableWriter writer = getWriter(name)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_2020_01_01);
            writer.bumpPartitionTableVersion();
            writer.commit();
            return writer.getSeqTxn();
        }
    }

    /**
     * Checks a publication's bounds and rows: timestamp order with equal timestamps in transaction order, each
     * row's transaction the one its value names, and every row inside the bounds.
     */
    private static void assertPublication(Publication publication, long firstSeqTxn, long seqTxn, int rows, long applied) {
        assertEquals(firstSeqTxn, publication.firstSeqTxn);
        assertEquals(seqTxn, publication.seqTxn);
        assertEquals(rows, publication.values.length);
        for (int r = 0; r < rows; r++) {
            final long rowSeqTxn = publication.seqTxns[r];
            assertRowSeqTxn(publication, r, applied + 1 + publication.values[r] / 100);
            assertTrue(rowSeqTxn >= firstSeqTxn && rowSeqTxn <= seqTxn);
            if (r > 0) {
                final long previousTimestamp = publication.timestamps[r - 1];
                assertTrue("timestamp order at row " + r, previousTimestamp <= publication.timestamps[r]);
                assertTrue(
                        "transaction order at row " + r,
                        previousTimestamp < publication.timestamps[r] || publication.seqTxns[r - 1] <= rowSeqTxn
                );
            }
        }
    }

    // The message prints the whole publication, so a large one builds it only when the row's transaction is wrong.
    private static void assertRowSeqTxn(Publication publication, int r, long expected) {
        if (publication.seqTxns[r] != expected) {
            assertEquals("row " + r + " of " + publication, expected, publication.seqTxns[r]);
        }
    }

    // A table with a delta-active partition on 2020-01-01 and a native last partition on 2020-01-10; returns the
    // applied seqTxn.
    private static long createTable(String name) throws Exception {
        execute("CREATE TABLE " + name + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO " + name + " VALUES (-1, '2020-01-01T00:00:00'), (-2, '2020-01-10T00:00:00')");
        drainWalQueue();
        try (TableWriter writer = getWriter(name)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_2020_01_01);
            writer.bumpPartitionTableVersion();
            writer.commit();
            return writer.getSeqTxn();
        }
    }

    // A table with partitions on 2020-01-01, 2020-01-05 and the native last 2020-01-10, of which those at the given
    // day offsets from 2020-01-01 are delta-active; returns the applied seqTxn.
    private static long createTableOfThreePartitions(String name, int... deltaDayOffsets) throws Exception {
        execute("CREATE TABLE " + name + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO " + name + " VALUES (-1, '2020-01-01T00:00:00'), (-2, '2020-01-05T00:00:00'), (-3, '2020-01-10T00:00:00')");
        drainWalQueue();
        try (TableWriter writer = getWriter(name)) {
            for (int dayOffset : deltaDayOffsets) {
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_2020_01_01 + dayOffset * DAY_MICROS);
            }
            writer.bumpPartitionTableVersion();
            writer.commit();
            return writer.getSeqTxn();
        }
    }

    // One WAL transaction, the test's k-th, with rows at the given minutes of 2020-01-01.
    private static void insert(String table, int k, long... minutes) throws Exception {
        final StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
        for (int r = 0; r < minutes.length; r++) {
            sql.append(r > 0 ? ", (" : "(").append(k * 100 + r).append(", ")
                    .append(DAY_2020_01_01 + minutes[r] * MINUTE_MICROS).append("::TIMESTAMP)");
        }
        execute(sql);
    }

    // Transactions 0 to 4, which overlap, so their block sorts. Each writes one row of 2020-01-01, where the sort
    // orders them 4 to 0, and two of 2020-01-05, where it orders them 0 to 4, then 4 to 0.
    private static void insertOverlappingIntoDays1And5(String table) throws Exception {
        final long day5 = 4 * DAY_MICROS / MINUTE_MICROS;
        for (int k = 0; k < 5; k++) {
            insert(table, k, 50 - k, day5 + k, day5 + 30 - 2L * k);
        }
    }

    // One WAL transaction, the test's k-th, of rows a second apart from 2020-01-01T00:00:01; values name it.
    private static void insertRows(String table, int k, int rows) throws Exception {
        insertRows(table, k, rows, 0);
    }

    // One WAL transaction, the test's k-th, of rows a second apart from the second after the given one of
    // 2020-01-01; values name it.
    private static void insertRows(String table, int k, int rows, long afterSecond) throws Exception {
        execute("INSERT INTO " + table + " SELECT (" + k * 100 + " + x % 100)::INT, (" + DAY_2020_01_01
                + " + (" + afterSecond + " + x) * 1_000_000)::TIMESTAMP FROM long_sequence(" + rows + ")");
    }

    private void assertLastPartitionTakesNoFastAppend() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE last_delta (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO last_delta VALUES (-1, '2020-01-01T00:00:00')");
            drainWalQueue();
            final long applied;
            try (TableWriter writer = getWriter("last_delta")) {
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_2020_01_01);
                writer.bumpPartitionTableVersion();
                writer.commit();
                applied = writer.getSeqTxn();
            }
            // In-order appends to the last partition: a native one would take them as a fast append
            for (int k = 0; k < 3; k++) {
                insert("last_delta", k, 60 + k * 2, 61 + k * 2);
            }
            drainWalQueue();
            assertEquals(1, publications.size());
            assertPublication(publications.getQuick(0), applied + 1, applied + 3, 6, applied);
            assertQuery("SELECT v, ts FROM last_delta")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            -1\t2020-01-01T00:00:00.000000Z
                            """);
        });
    }

    private static final class Publication {
        final long firstSeqTxn;
        final long partitionTimestamp;
        final long seqTxn;
        final long[] seqTxns;
        // The slice's first row in the block's O3 rows
        final long srcOooLo;
        final long[] timestamps;
        final int[] values;

        Publication(long partitionTimestamp, long srcOooLo, long firstSeqTxn, long seqTxn, int rows) {
            this.partitionTimestamp = partitionTimestamp;
            this.srcOooLo = srcOooLo;
            this.firstSeqTxn = firstSeqTxn;
            this.seqTxn = seqTxn;
            this.seqTxns = new long[rows];
            this.timestamps = new long[rows];
            this.values = new int[rows];
        }

        @Override
        public String toString() {
            return "publication [seqTxn=" + firstSeqTxn + ".." + seqTxn
                    + ", srcOooLo=" + srcOooLo
                    + ", values=" + Arrays.toString(values)
                    + ", seqTxns=" + Arrays.toString(seqTxns) + ']';
        }
    }
}
