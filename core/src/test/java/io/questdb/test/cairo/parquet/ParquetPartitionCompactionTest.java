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

package io.questdb.test.cairo.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableSnapshotRestore;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.engine.table.parquet.ParquetMetadataWriter;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FindVisitor;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.datetime.Clock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TxnCorruptionUtils;
import io.questdb.test.cairo.fuzz.O3ParquetPathCounts;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * End-to-end coverage for the idle-triggered Parquet partition compaction: {@link PartitionCompactionScanJob}
 * copies the live row groups off a reader snapshot into a staging directory, carries the index files over,
 * and publishes a swap that {@link TableWriter#swapCompactedParquetPartition} applies metadata-only - the
 * writer is never held for the copy.
 * <p>
 * Each test accumulates dead row-group bytes in a Parquet partition via repeated in-place O3 updates, kept
 * below the automatic rewrite threshold (ratio/max-bytes disabled, row group count kept above 1) so the
 * normal O3-commit path never rewrites it on its own. The partition's symbol column is INDEXed, so every
 * swap also has index files to carry over and an index query to answer afterwards.
 */
public class ParquetPartitionCompactionTest extends AbstractCairoTest {
    private static final String ADD_BITMAP_INDEXED_COLUMN = "ALTER TABLE %s ADD COLUMN x SYMBOL INDEX";
    private static final String ADD_COLUMN = "ALTER TABLE %s ADD COLUMN x SYMBOL";
    private static final String ADD_COVERING_POSTING_INDEX = "ALTER TABLE %s ALTER COLUMN x ADD INDEX TYPE POSTING INCLUDE (a)";
    private static final String ADD_POSTING_INDEXED_COLUMN = "ALTER TABLE %s ADD COLUMN x SYMBOL INDEX TYPE POSTING";
    private static final long DAY_2020_01_01 = 1_577_836_800_000_000L;

    /**
     * A writer held by another thread cannot apply the swap directly: the job builds the compacted
     * partition anyway - the copy needs no writer - and queues the swap onto the writer's own command
     * queue, where the next {@link TableWriter#tick()} applies it. Between the two the staged directory
     * waits beside the live one and the live partition is untouched.
     */
    @Test
    public void testBusyWriterAppliesTheSwapFromItsCommandQueue() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("y", true);
            final TableToken tableToken = engine.verifyTableName("y");
            assertUnusedBytesPositive(tableToken);
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String stagingDir = stagingDir(tableToken);

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                runSweepOnAnotherThread();

                Assert.assertTrue("the build should have staged a compacted copy beside the live partition", dirExists(stagingDir));
                Assert.assertEquals("a busy writer must not have been swapped by another thread", nameTxnBefore, parquetPartitionNameTxn(tableToken));

                // Drain and apply the queued swap on the writer's own thread, same as a real writer would
                // between WAL-apply batches.
                ownerWriter.tick();
            }

            Assert.assertFalse("the swap should have renamed the staging directory in", dirExists(stagingDir));
            Assert.assertNotEquals("the queued swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            assertUnusedBytesZero(tableToken);
            assertDataIntact("y");
        });
    }

    /**
     * {@link TableWriter#swapCompactedParquetPartition} refuses to run inside an open transaction holding a row for
     * the partition: the staged copy predates that row, so swapping it in would drop it. Declining leaves the
     * transaction for its owner to commit normally - which is asserted
     * here, row by row.
     * <p>
     * The table stays non-WAL because that is the shape the guard was written for: {@code
     * TableUpdateDetails.commitIfMaxUncommittedRowsCountReached()} ticks a non-WAL writer every {@code
     * cairo.writer.tick.rows.count} rows WITHOUT committing first, so an ILP-over-TCP table sits
     * mid-transaction for most of a tick. A swap commits around a transaction that cannot touch the partition; an
     * O3 row inside the partition is what it must refuse.
     */
    @Test
    public void testSwapInsideAnOpenTransactionIsRefused() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            // Non-WAL, the shape the ILP-over-TCP writer job holds: rows go straight through the held writer.
            createTableWithDeadRowGroupBytes("q", false);
            final TableToken tableToken = engine.verifyTableName("q");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final long parquetFileSizeBefore = parquetPartitionFileSize(tableToken);

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                // An O3 row INSIDE the parquet partition a staged copy would replace, left uncommitted:
                // exactly the non-WAL lag a swap would drop, since a build's snapshot would predate it.
                final TableWriter.Row row = ownerWriter.newRow(MicrosFormatUtils.parseTimestamp("2020-01-01T04:30:00.000000Z"));
                row.putInt(0, 104);
                row.putSym(1, "k2");
                row.append();
                Assert.assertTrue("the fixture must leave the writer in a transaction", ownerWriter.inTransaction());

                // Every argument below names the LIVE generation, so the open transaction is the only thing
                // that can make this stale. A TableReferenceOutOfDateException is what
                // processAsyncWriterCommand reports as READER_OUT_OF_DATE - "rebuild and retry" - rather
                // than as a command error.
                try {
                    ownerWriter.swapCompactedParquetPartition(
                            MicrosFormatUtils.parseTimestamp("2020-01-01T00:00:00.000000Z"),
                            nameTxnBefore,
                            parquetFileSizeBefore,
                            ownerWriter.getMetadataVersion(),
                            parquetFileSizeBefore,
                            false,
                            new IntList()
                    );
                    Assert.fail("the swap ran inside an open transaction");
                } catch (TableReferenceOutOfDateException ignore) {
                    // The decline every stale swap raises.
                }

                // Declined, not committed: the transaction is still the owner's to finish.
                Assert.assertTrue("the swap committed the writer's open transaction", ownerWriter.inTransaction());
                Assert.assertEquals("a declined swap must not replace the live partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
                assertUnusedBytesPositive(tableToken);

                // The owner finishes its transaction in its own time, exactly as it would have anyway.
                ownerWriter.commit();
            }

            // The point of the whole exercise: the lag row outlived the decline and landed where it belongs,
            // and every row the partition already held is still there.
            assertDataIntactPlusLagRow("q");
        });
    }

    /**
     * Compaction moves no row, so the rows of the column tops read as before it. Columns with a top inside the
     * partition (6 of 8 rows, row groups of 4), a top of the whole partition, and columns the file lacks; CHAR
     * is the control, its 0 is NULL. CONVERT TO PARQUET writes the rows of the first two kinds of top as NULLs,
     * which BOOLEAN, BYTE and SHORT do not have. DROP COLUMN triggers the compaction, which keeps the row
     * groups. After it, each column changes to a type with NULL; lazily from the parquet partition, after a
     * reopen and after CONVERT TO NATIVE, the rows of the tops read NULL or false/0 and every other row reads
     * as on the native twin. Without statistics CONVERT TO NATIVE runs first, see
     * assertIdleSweepKeepsColumnTops().
     */
    @Test
    public void testIdleSweepKeepsColumnTops() throws Exception {
        assertIdleSweepKeepsColumnTops(true);
    }

    @Test
    public void testIdleSweepKeepsColumnTopsStatisticsDisabled() throws Exception {
        assertIdleSweepKeepsColumnTops(false);
    }

    /**
     * After the compaction, m BYTE is added and the row at 00:30 merges into row group 0: it ends the top of bt
     * BYTE (2 rows, inside row group 0) and of m, absent from the file, all 8 rows. The rows of both tops read 0,
     * as the native twin materializes them.
     */
    @Test
    public void testIdleSweepThenO3EndsColumnTops() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        assertMemoryLeak(() -> {
            for (String t : new String[]{"pt", "tw"}) {
                execute("CREATE TABLE " + t + " (v INT, filler INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + t + " (v, ts) VALUES (1, '2020-01-01T00:00:00.000Z'), (2, '2020-01-01T01:00:00.000Z')");
                execute("ALTER TABLE " + t + " ADD COLUMN bt BYTE");
                execute("INSERT INTO " + t + " (v, ts, bt) VALUES (3, '2020-01-01T02:00:00.000Z', 3), (4, '2020-01-01T03:00:00.000Z', 4), "
                        + "(5, '2020-01-01T04:00:00.000Z', 5), (6, '2020-01-01T05:00:00.000Z', 6), "
                        + "(7, '2020-01-01T06:00:00.000Z', 7), (8, '2020-01-01T07:00:00.000Z', 8), (99, '2020-01-02T00:00:00.000Z', 99)");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            for (String t : new String[]{"pt", "tw"}) {
                execute("ALTER TABLE " + t + " DROP COLUMN filler");
            }
            drainWalQueue();
            engine.releaseInactive();
            final TableToken tableToken = engine.verifyTableName("pt");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("the sweep should have compacted the partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            for (String t : new String[]{"pt", "tw"}) {
                execute("ALTER TABLE " + t + " ADD COLUMN m BYTE");
                execute("INSERT INTO " + t + " (v, ts, bt, m) VALUES (50, '2020-01-01T00:30:00.000Z', 9, 9)");
                execute("ALTER TABLE " + t + " ALTER COLUMN bt TYPE INT");
                execute("ALTER TABLE " + t + " ALTER COLUMN m TYPE INT");
            }
            drainWalQueue();
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "tw ORDER BY ts", "pt ORDER BY ts", LOG, false);
            assertQuery("SELECT v, bt, m FROM pt WHERE ts IN '2020-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbt\tm
                            1\t0\t0
                            50\t9\t9
                            2\t0\t0
                            3\t3\t0
                            4\t4\t0
                            5\t5\t0
                            6\t6\t0
                            7\t7\t0
                            8\t8\t0
                            """);
        });
    }

    /**
     * The swap commits an in-order open transaction that opened a new partition, then lands through the ordinary
     * commit: a swap committed around it would move {@code _txn} past that directory's name txn without listing it,
     * and the O3 purge job would delete it.
     */
    @Test
    public void testSwapCommitsAnOpenTransactionThatOpenedAPartition() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "-1");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("op", false);
            final TableToken tableToken = engine.verifyTableName("op");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String stagingDir = stagingDir(tableToken);

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                appendRow(ownerWriter, "2020-01-03T00:00:00.000000Z", 202, "k1");
                Assert.assertTrue(ownerWriter.inTransaction());
                Assert.assertFalse("the fixture must hold no O3 row", ownerWriter.hasO3());
                Assert.assertEquals("the row must have opened a partition", 3, ownerWriter.getPartitionCount());

                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(tableToken, DAY_2020_01_01));
                runSweepOnAnotherThread();
                Assert.assertTrue("the busy writer must have been handed a queued swap", dirExists(stagingDir));

                ownerWriter.tick();
                Assert.assertFalse("the swap must commit the open transaction first", ownerWriter.inTransaction());
                Assert.assertFalse("the swap should have renamed the staging directory in", dirExists(stagingDir));
                Assert.assertNotEquals("the swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
                assertUnusedBytesZero(tableToken);
            }

            assertQuery("SELECT count() FROM op")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n17\n");
            assertQuery("SELECT a, s, ts FROM op WHERE ts >= '2020-01-02'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(
                            """
                                    a\ts\tts
                                    99\tk1\t2020-01-02T00:00:00.000000Z
                                    202\tk1\t2020-01-03T00:00:00.000000Z
                                    """
                    );
        });
    }

    /**
     * The last committed partition is never swapped around an open transaction, even one with no rows for it.
     */
    @Test
    public void testSwapOfTheLastPartitionAroundAnOpenTransactionIsRefused() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "-1");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("lp", false);
            execute("ALTER TABLE lp DROP PARTITION LIST '2020-01-02'");
            final TableToken tableToken = engine.verifyTableName("lp");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final long parquetFileSizeBefore = parquetPartitionFileSize(tableToken);

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                Assert.assertEquals("the parquet day must be the last partition", 1, ownerWriter.getPartitionCount());
                appendRow(ownerWriter, "2019-12-31T12:00:00.000000Z", 201, "k2");
                Assert.assertTrue(ownerWriter.inTransaction());
                Assert.assertTrue("the fixture must hold an O3 row", ownerWriter.hasO3());

                try {
                    ownerWriter.swapCompactedParquetPartition(
                            DAY_2020_01_01,
                            nameTxnBefore,
                            parquetFileSizeBefore,
                            ownerWriter.getMetadataVersion(),
                            parquetFileSizeBefore,
                            false,
                            new IntList()
                    );
                    Assert.fail("the swap of the last partition ran around an open transaction");
                } catch (TableReferenceOutOfDateException ignore) {
                }

                Assert.assertTrue("the swap committed the writer's open transaction", ownerWriter.inTransaction());
                Assert.assertEquals("a declined swap must not replace the live partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
                ownerWriter.commit();
            }

            assertQuery("SELECT count() FROM lp")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n16\n");
            assertQuery("SELECT a, s, ts FROM lp WHERE ts < '2020-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(
                            """
                                    a\ts\tts
                                    201\tk2\t2019-12-31T12:00:00.000000Z
                                    """
                    );
        });
    }

    /**
     * The sweep skips non-WAL tables, but Enterprise cold storage requests the rebuild explicitly.
     */
    @Test
    public void testRequestCompactsANonWalParquetPartition() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "-1");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("rn", false);
            final TableToken tableToken = engine.verifyTableName("rn");
            assertUnusedBytesPositive(tableToken);
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);

            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(tableToken, DAY_2020_01_01));
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue("the request must dispatch the rebuild", job.run());
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(tableToken, DAY_2020_01_01));
                Assert.assertFalse("a compact partition must not be rebuilt again", job.run());
            }
            engine.releaseInactive();

            Assert.assertNotEquals("the requested rebuild did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            assertUnusedBytesZero(tableToken);
            assertDataIntact("rn");
        });
    }

    /**
     * A swap commits around an open non-WAL transaction none of whose rows can land in the swapped partition.
     */
    @Test
    public void testSwapCommitsAroundAnOpenTransactionThatMissesThePartition() throws Exception {
        assertSwapAroundOpenTransaction(true);
    }

    /**
     * A release that predates the conversion licence keeps the licence bit when it writes a partition's rows, so the
     * load of a record it published drops every licence. The first record a writer publishes after it opens such a
     * record can be a swap around an open transaction, which copies the entries it does not swap from the committed
     * record. The copy must drop their licences too: the swap marks its record as one this release published, under
     * which a copied licence would hold again.
     */
    @Test
    public void testSwapCommittedAroundAnOpenTransactionDropsLicencesAnOlderReleaseWrote() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "-1");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("ol", false);
            final TableToken tableToken = engine.verifyTableName("ol");
            try (TableWriter writer = engine.getWriter(tableToken, "licence")) {
                // The newest partition, 2020-01-02, which the swap of 2020-01-01 below does not touch.
                writer.getTxWriter().setPartitionConversionLicensed(1, true);
                writer.bumpPartitionTableVersion();
            }
            engine.releaseAllReaders();
            try (TableReader reader = engine.getReader(tableToken)) {
                Assert.assertTrue("the fixture must license the newest partition", reader.getTxFile().isPartitionConversionLicensed(1));
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            TxnCorruptionUtils.unmarkLiveAreaActivePartitionStamp(engine, "ol");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String stagingDir = stagingDir(tableToken);

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                appendRow(ownerWriter, "2020-01-02T01:00:00.000000Z", 201, "k2");
                appendRow(ownerWriter, "2020-01-02T00:30:00.000000Z", 203, "k2");
                Assert.assertTrue(ownerWriter.inTransaction());

                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(tableToken, DAY_2020_01_01));
                runSweepOnAnotherThread();
                Assert.assertTrue("the busy writer must have been handed a queued swap", dirExists(stagingDir));
                ownerWriter.tick();
                Assert.assertTrue("the swap must leave the transaction open", ownerWriter.inTransaction());
                Assert.assertNotEquals("the swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));

                engine.releaseAllReaders();
                try (TableReader reader = engine.getReader(tableToken)) {
                    Assert.assertFalse("the swap must not bring the licence back", reader.getTxFile().isPartitionConversionLicensed(1));
                }
                ownerWriter.rollback();
            }
            engine.releaseAllReaders();
            try (TableReader reader = engine.getReader(tableToken)) {
                Assert.assertFalse(reader.getTxFile().isPartitionConversionLicensed(1));
            }
            assertDataIntact("ol");
        });
    }

    @Test
    public void testSwapCommittedAroundAnOpenTransactionSurvivesItsRollback() throws Exception {
        assertSwapAroundOpenTransaction(false);
    }

    /**
     * The gate that makes the sweep WAL-only, pinned from both sides in one run so a gate that quietly
     * disables compaction for everyone cannot pass: two tables built by the same fixture, one WAL and one
     * not, swept together past the idle timeout. The WAL one must be compacted; the non-WAL one must come
     * out byte-identical - same nameTxn, same dead bytes, no staging directory left behind.
     * <p>
     * Non-WAL tables are out of scope for the out-of-band sweep: their writer holds its transaction open
     * across ticks, so a swap built off a reader snapshot can always arrive at a writer carrying rows that
     * snapshot never saw (see {@link #testSwapInsideAnOpenTransactionIsRefused}).
     */
    @Test
    public void testIdleSweepLeavesANonWalTableAlone() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("nw", false);
            createTableWithDeadRowGroupBytes("wl", true);
            final TableToken nonWalToken = engine.verifyTableName("nw");
            final TableToken walToken = engine.verifyTableName("wl");
            Assert.assertFalse(nonWalToken.isWal());
            Assert.assertTrue(walToken.isWal());
            assertUnusedBytesPositive(nonWalToken);
            assertUnusedBytesPositive(walToken);

            final long nonWalNameTxnBefore = parquetPartitionNameTxn(nonWalToken);
            final long nonWalFileSizeBefore = parquetPartitionFileSize(nonWalToken);
            final long walNameTxnBefore = parquetPartitionNameTxn(walToken);
            final String nonWalStagingDir = stagingDir(nonWalToken);

            // More passes than the WAL table needs, so "not yet" cannot pass for "never".
            for (int i = 0; i < 3; i++) {
                runSweepPastTheIdleTimeout();
            }

            Assert.assertEquals("the sweep compacted a non-WAL table", nonWalNameTxnBefore, parquetPartitionNameTxn(nonWalToken));
            Assert.assertEquals("the sweep rewrote a non-WAL table's parquet file", nonWalFileSizeBefore, parquetPartitionFileSize(nonWalToken));
            Assert.assertFalse("the sweep staged a copy of a non-WAL partition", dirExists(nonWalStagingDir));
            assertUnusedBytesPositive(nonWalToken);
            assertDataIntact("nw");

            Assert.assertNotEquals("the gate disabled compaction for WAL tables too", walNameTxnBefore, parquetPartitionNameTxn(walToken));
            assertUnusedBytesZero(walToken);
            assertDataIntact("wl");
        });
    }

    /**
     * The schema check compares the file's stored column type against the table's EXACTLY, so a type whose
     * {@code _pm} descriptor did not round-trip byte for byte would read as a permanent schema change and
     * the sweep would rewrite the partition once per interval for the rest of the table's life. This walks
     * every column kind a partition can hold - fixed, var-size, symbol, geohash of each width, decimal,
     * array, uuid, long256, ipv4, binary, both timestamp units - through a conversion nothing has altered
     * since, and asserts the sweep finds nothing to do.
     */
    @Test
    public void testIdleSweepLeavesAFreshlyConvertedPartitionOfEveryColumnTypeAlone() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createAllColumnTypesParquetPartition();

            final TableToken tableToken = engine.verifyTableName("t");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();

            Assert.assertEquals(
                    "the sweep rewrote a parquet partition nothing has changed since it was converted;" +
                            " some column type does not round-trip through the _pm descriptor",
                    nameTxnBefore,
                    parquetPartitionNameTxn(tableToken)
            );
        });
    }

    /**
     * The clearing half of {@link #testIdleSweepLeavesAFreshlyConvertedPartitionOfEveryColumnTypeAlone}:
     * the re-encode has to reproduce every column kind under exactly the type the table names, or the
     * schema check it just satisfied would report the partition stale again on the very next pass. One
     * DROP over the all-types fixture, then two sweeps: the first rewrites, the second must find nothing,
     * and the rows must survive the round trip.
     */
    @Test
    public void testIdleSweepRewriteOfEveryColumnTypeSettlesAfterOnePass() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createAllColumnTypesParquetPartition();
            execute("ALTER TABLE t DROP COLUMN c_long");
            drainWalQueue();
            // Read off the parquet partition as it stands, to compare the re-encoded rows against.
            execute("CREATE TABLE t_expected AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY DAY");
            engine.releaseInactive();

            final TableToken tableToken = engine.verifyTableName("t");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            final long nameTxnAfter = parquetPartitionNameTxn(tableToken);
            Assert.assertNotEquals("the sweep left a partition still carrying a dropped column alone", nameTxnBefore, nameTxnAfter);

            runSweepPastTheIdleTimeout();
            Assert.assertEquals(
                    "the re-encode did not reproduce some column's type exactly, so the sweep rewrites the" +
                            " partition on every pass",
                    nameTxnAfter,
                    parquetPartitionNameTxn(tableToken)
            );
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM t_expected", "SELECT * FROM t", LOG);
        });
    }

    /**
     * The ALTER COLUMN TYPE twin of {@link #testIdleSweepRewritesAParquetPartitionAfterDropColumn}: the file
     * keeps the old physical type and every read pays a lazy per-row cast for it. One sweep re-encodes the
     * column to the table's current type, and the pass after that finds nothing to do.
     */
    @Test
    public void testIdleSweepRewritesAParquetPartitionAfterAlterColumnType() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createCleanParquetPartition("ac");
            final TableToken tableToken = engine.verifyTableName("ac");
            Assert.assertEquals(ColumnType.INT, ColumnType.tagOf(parquetColumnType(tableToken, "a")));

            execute("ALTER TABLE ac ALTER COLUMN a TYPE LONG");
            drainWalQueue();
            engine.releaseInactive();

            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();

            Assert.assertNotEquals("the sweep left a parquet partition holding the pre-ALTER type alone", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            Assert.assertEquals("the column was not re-encoded to the table's current type", ColumnType.LONG, ColumnType.tagOf(parquetColumnType(tableToken, "a")));

            final long nameTxnAfter = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertEquals("the schema trigger did not clear, so the sweep rewrites the partition every interval", nameTxnAfter, parquetPartitionNameTxn(tableToken));
            assertCleanParquetDataIntact("ac");
        });
    }

    /**
     * A DROP COLUMN leaves the dropped column's pages in every row group of an already-converted parquet
     * partition, and changes neither the partition's {@code nameTxn} nor its file size, so the dead-bytes
     * trigger alone never notices. The schema check picks it up, and the compaction re-encodes the
     * partition under the current schema instead of copying its row groups verbatim.
     * <p>
     * The second sweep is the important half: the rewrite must CLEAR what triggered it, or the job would
     * rewrite the whole partition once per interval for the rest of the table's life.
     */
    @Test
    public void testIdleSweepRewritesAParquetPartitionAfterDropColumn() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createCleanParquetPartition("dc");
            final TableToken tableToken = engine.verifyTableName("dc");
            Assert.assertTrue("the fixture should have converted with the column in place", parquetColumnType(tableToken, "b") >= 0);

            execute("ALTER TABLE dc DROP COLUMN b");
            drainWalQueue();
            engine.releaseInactive();

            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();

            Assert.assertNotEquals("the sweep left a parquet partition still carrying a dropped column alone", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            Assert.assertEquals("the dropped column is still in the rewritten file", -1, parquetColumnType(tableToken, "b"));

            // Nothing left to react to: a second pass must leave the partition where it is.
            final long nameTxnAfter = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertEquals("the schema trigger did not clear, so the sweep rewrites the partition every interval", nameTxnAfter, parquetPartitionNameTxn(tableToken));
            assertCleanParquetDataIntact("dc");
        });
    }

    @Test
    public void testRestoredPostingIndexSurvivesParquetCompaction() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        assertMemoryLeak(() -> {
            createCleanParquetPartition("t");
            execute("ALTER TABLE t ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (a)");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final File valueFile;
            try (TableReader reader = engine.getReader(token); Path partitionPath = new Path().of(configuration.getDbRoot()).concat(token)) {
                final int partitionIndex = findParquetPartitionIndex(reader);
                TableUtils.setPathForNativePartition(partitionPath, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(),
                        reader.getTxFile().getPartitionTimestampByIndex(partitionIndex), reader.getTxFile().getPartitionNameTxn(partitionIndex));
                final int plen = partitionPath.size();
                final long sealTxn = PostingIndexUtils.readSealTxnFromKeyFile(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.keyFileName(partitionPath, "s", TableUtils.COLUMN_NAME_TXN_NONE)
                );
                valueFile = new File(partitionPath.trimTo(plen).toString(), "s.pv." + sealTxn);
            }
            engine.clear();
            Assert.assertTrue(valueFile.delete());
            try (
                    Path tablePath = new Path().of(configuration.getDbRoot()).concat(token).slash();
                    TableSnapshotRestore restore = new TableSnapshotRestore(configuration)
            ) {
                restore.rebuildTableFiles(tablePath, new AtomicInteger(), false);
            }
            assertQuery("SELECT count(), sum(a) FROM t WHERE s = 'k1'")
                    .noRandomAccess().expectSize().withPlanContaining("CoveringIndex on: s")
                    .returns("count\tsum\n3\t103\n");
            execute("ALTER TABLE t DROP COLUMN b");
            drainWalQueue();
            engine.releaseInactive();
            final long nameTxnBefore = parquetPartitionNameTxn(token);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("compaction must rebuild the restored index", nameTxnBefore, parquetPartitionNameTxn(token));
            assertQuery("SELECT count(), sum(a) FROM t WHERE s = 'k1'")
                    .noRandomAccess().expectSize().withPlanContaining("CoveringIndex on: s")
                    .returns("count\tsum\n3\t103\n");
        });
    }

    /**
     * An INDEXed column added after the partition went parquet is absent from the file, so the compaction
     * re-encodes the partition fully materialized and the swap zeroes every column top - including the
     * added column's. The staged directory must then carry that column's index built from row 0, or a
     * lookup through the index opens a {@code .k} file that was never written. Trigger: DROP COLUMN.
     */
    @Test
    public void testIdleSweepAfterDropColumnIndexesAColumnAddedAfterConversionBitmap() throws Exception {
        assertIdleSweepAfterDropColumnIndexesAddedColumn(ADD_BITMAP_INDEXED_COLUMN);
    }

    @Test
    public void testIdleSweepAfterDropColumnIndexesAColumnAddedAfterConversionPosting() throws Exception {
        assertIdleSweepAfterDropColumnIndexesAddedColumn(ADD_POSTING_INDEXED_COLUMN);
    }

    @Test
    public void testIdleSweepAfterDropColumnIndexesAColumnAddedAfterConversionPostingCovering() throws Exception {
        assertIdleSweepAfterDropColumnIndexesAddedColumn(ADD_COLUMN, ADD_COVERING_POSTING_INDEX);
    }

    /**
     * The dead-bytes twin of {@link #testIdleSweepAfterDropColumnIndexesAColumnAddedAfterConversionBitmap}:
     * in-place O3 updates leave dead row-group bytes in a multi-row-group parquet partition, then the INDEXed
     * column is added.
     */
    @Test
    public void testIdleSweepAfterO3IndexesAColumnAddedAfterConversionBitmap() throws Exception {
        assertIdleSweepAfterO3IndexesAddedColumn(ADD_BITMAP_INDEXED_COLUMN);
    }

    @Test
    public void testIdleSweepAfterO3IndexesAColumnAddedAfterConversionPosting() throws Exception {
        assertIdleSweepAfterO3IndexesAddedColumn(ADD_POSTING_INDEXED_COLUMN);
    }

    @Test
    public void testIdleSweepAfterO3IndexesAColumnAddedAfterConversionPostingCovering() throws Exception {
        assertIdleSweepAfterO3IndexesAddedColumn(ADD_COLUMN, ADD_COVERING_POSTING_INDEX);
    }

    /**
     * The covering index rebuilt for a column added after conversion stages variable-size covered values too:
     * VARCHAR and STRING, NULLs and empty values included, across several row groups of the new file.
     */
    @Test
    public void testIdleSweepIndexesAColumnAddedAfterConversionPostingCoveringVarSize() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            execute("CREATE TABLE av (a INT, b LONG, v VARCHAR, str STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO av(a, b, v, str, ts) VALUES
                    (1, 10, 'alpha', 'one', '2020-01-01T00:00:00.000Z'),
                    (2, 20, NULL, 'two', '2020-01-01T01:00:00.000Z'),
                    (3, 30, 'gamma', NULL, '2020-01-01T02:00:00.000Z'),
                    (4, 40, '', 'four', '2020-01-01T03:00:00.000Z'),
                    (5, 50, 'epsilon, long enough not to be inlined', 'five', '2020-01-01T04:00:00.000Z'),
                    (6, 60, NULL, NULL, '2020-01-01T05:00:00.000Z'),
                    (7, 70, 'eta', '', '2020-01-01T06:00:00.000Z'),
                    (8, 80, 'theta', 'eight', '2020-01-01T07:00:00.000Z'),
                    (9, 90, 'iota', 'nine', '2020-01-01T08:00:00.000Z'),
                    (99, 990, 'last', 'last', '2020-01-02T00:00:00.000Z')""");
            drainWalQueue();
            execute("ALTER TABLE av CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            execute("ALTER TABLE av ADD COLUMN x SYMBOL");
            execute("ALTER TABLE av ALTER COLUMN x ADD INDEX TYPE POSTING INCLUDE (a, v, str)");
            execute("INSERT INTO av(a, b, v, str, x, ts) VALUES (100, 1000, 'new', 'new', 'v', '2020-01-03T00:00:00.000Z')");
            // The DROP makes the file's schema stale, so the sweep re-encodes the partition fully materialized.
            execute("ALTER TABLE av DROP COLUMN b");
            drainWalQueue();
            engine.releaseInactive();
            final TableToken tableToken = engine.verifyTableName("av");

            // The lengths tell a NULL (-1) from an empty value (0).
            final String expected = """
                    a\tv\tlv\tstr\tls
                    1\talpha\t5\tone\t3
                    2\t\t-1\ttwo\t3
                    3\tgamma\t5\t\t-1
                    4\t\t0\tfour\t4
                    5\tepsilon, long enough not to be inlined\t38\tfive\t4
                    6\t\t-1\t\t-1
                    7\teta\t3\t\t0
                    8\ttheta\t5\teight\t5
                    9\tiota\t4\tnine\t4
                    99\tlast\t4\tlast\t4
                    """;
            assertCoveredVarSizeValues(expected);

            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("the sweep did not rewrite the parquet partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));

            assertCoveredVarSizeValues(expected);
            assertNoIndexBuildLeftovers(tableToken);
        });
    }

    /**
     * A pinned reader defers the purge of an index version an in-place O3 update superseded to
     * {@code ColumnPurgeJob}, which targets the old directory. A sweep that rewrites the partition
     * meanwhile must carry only the version {@code _cv} names, or the superseded copy leaks.
     */
    @Test
    public void testIdleSweepCarriesOnlyTheLiveIndexVersionBitmap() throws Exception {
        assertIdleSweepCarriesOnlyTheLiveIndexVersion("INDEX", false);
    }

    @Test
    public void testIdleSweepCarriesOnlyTheLiveIndexVersionPosting() throws Exception {
        assertIdleSweepCarriesOnlyTheLiveIndexVersion("INDEX TYPE POSTING", false);
    }

    @Test
    public void testIdleSweepCarriesOnlyTheLiveIndexVersionPostingCovering() throws Exception {
        assertIdleSweepCarriesOnlyTheLiveIndexVersion("INDEX TYPE POSTING INCLUDE (a)", true);
    }

    /**
     * DROP INDEX and ADD INDEX with a reader pinned leave the dropped version of the index waiting for its purge in the
     * parquet partition directory. A sweep that carries the source's index files into the rewritten partition must
     * leave that version out. A directory is carried whatever its name: only files are classified.
     */
    @Test
    public void testIdleSweepCarriesOnlyTheLiveVersionOfAReAddedIndex() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        assertMemoryLeak(() -> {
            // The index comes after the in-place commits that left dead bytes, so the sweep carries it
            createTableWithDeadRowGroupBytes("ra", true, "");
            execute("ALTER TABLE ra ALTER COLUMN s ADD INDEX");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("ra");
            assertUnusedBytesPositive(tableToken);
            final long live;
            try (TableReader ignore = engine.getReader(tableToken)) {
                execute("ALTER TABLE ra ALTER COLUMN s DROP INDEX");
                drainWalQueue();
                execute("ALTER TABLE ra ALTER COLUMN s ADD INDEX");
                drainWalQueue();
                live = parquetPartitionColumnNameTxn(tableToken, "s");
                Assert.assertNotEquals(TableUtils.COLUMN_NAME_TXN_NONE, live);
                Assert.assertEquals("s.k,s.k." + live + ",s.v,s.v." + live, liveIndexFileNames(tableToken, "s"));
                // named as a superseded index version would be
                Assert.assertTrue(new File(liveParquetPartitionDir(tableToken), "s.k.0").mkdir());

                final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
                runSweepPastTheIdleTimeout();
                Assert.assertNotEquals("the sweep did not rewrite the parquet partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            }
            Assert.assertEquals("s.k.0,s.k." + live + ",s.v." + live, liveIndexFileNames(tableToken, "s"));
            Assert.assertTrue(new File(liveParquetPartitionDir(tableToken), "s.k.0").isDirectory());
            assertQuery("SELECT a, s, ts FROM ra WHERE s = 'k2'")
                    .noLeakCheck()
                    .expectSize(false)
                    .inferRandomAccess()
                    .timestamp("ts")
                    .returns(
                            """
                                    a\ts\tts
                                    2\tk2\t2020-01-01T01:00:00.000000Z
                                    102\tk2\t2020-01-01T02:30:00.000000Z
                                    4\tk2\t2020-01-01T03:00:00.000000Z
                                    6\tk2\t2020-01-01T05:00:00.000000Z
                                    8\tk2\t2020-01-01T07:00:00.000000Z
                                    10\tk2\t2020-01-01T09:00:00.000000Z
                                    12\tk2\t2020-01-01T11:00:00.000000Z
                                    """
                    );
            assertSqlCursors("SELECT a, s, ts FROM ra WHERE concat(s, '') = 'k1'", "SELECT a, s, ts FROM ra WHERE s = 'k1'");
        });
    }

    /**
     * An index added to a column of an already-converted parquet partition gets no column name txn in
     * {@code _cv}, so its files carry no txn suffix. The sweep must still recognise them as the live version
     * and carry them into the rewritten partition.
     */
    @Test
    public void testIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversionBitmap() throws Exception {
        assertIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversion("ALTER TABLE ni ALTER COLUMN s ADD INDEX", "s.k", false);
    }

    @Test
    public void testIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversionPosting() throws Exception {
        assertIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversion("ALTER TABLE ni ALTER COLUMN s ADD INDEX TYPE POSTING", "s.pk", false);
    }

    @Test
    public void testIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversionPostingCovering() throws Exception {
        assertIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversion("ALTER TABLE ni ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (a)", "s.pci", true);
    }

    /**
     * The counterpart of the skip test: once the idle timeout has passed since the last write, the same
     * partition IS a candidate and one sweep reclaims its dead bytes. The job's clock is moved two hours
     * ahead of the file's modification time rather than waiting. The writer is idle, so the job applies
     * the swap itself.
     */
    @Test
    public void testIdleSweepRewritesAPartitionIdleForLongerThanTheTimeout() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("w", true);
            final TableToken tableToken = engine.verifyTableName("w");
            assertUnusedBytesPositive(tableToken);
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String stagingDir = stagingDir(tableToken);

            try (PartitionCompactionScanJob job = newSweepPastTheIdleTimeout()) {
                job.run();
            }
            engine.releaseInactive();

            Assert.assertNotEquals("the sweep left an idle parquet partition with dead bytes alone", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            Assert.assertFalse("the staging directory should have been renamed in", dirExists(stagingDir));
            assertUnusedBytesZero(tableToken);
            assertDataIntact("w");
        });
    }

    /**
     * The background sweep's parquet branch picks up IDLE partitions. Its {@code _txn}-only gate - a recency
     * check on the partition's own TIMESTAMP bound - cannot tell idle from old: yesterday's partition has
     * old timestamps no matter how recently late-arriving data landed in it. The write-recency check on the
     * {@code .parquet} file's modification time is what tells them apart, the way the composite branch
     * consults {@code PartitionGeometry.getLastWriteMicros}. Without it the rewrite is recurring rather than
     * one-off: every in-place O3 update leaves dead bytes, so the next sweep rewrites the whole partition
     * again - copying every live row group to reclaim whatever the last small update abandoned.
     */
    @Test
    public void testIdleSweepSkipsAPartitionWrittenToWithinTheIdleTimeout() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("z", true);
            final TableToken tableToken = engine.verifyTableName("z");
            assertUnusedBytesPositive(tableToken);

            // The fixture's O3 updates landed moments ago, so the partition is anything but idle.
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                job.run();
            }
            engine.releaseInactive();

            Assert.assertEquals(
                    "the sweep rewrote a parquet partition written to well inside the idle timeout;" +
                            " a partition that keeps taking late data is rewritten in full on every pass",
                    nameTxnBefore,
                    parquetPartitionNameTxn(tableToken)
            );
            assertUnusedBytesPositive(tableToken);
        });
    }

    /**
     * A write that lands between the snapshot and the swap makes the staged copy describe a partition that
     * no longer exists. The swap sees the source's parquet file size move - an in-place O3 update appends
     * to it - rejects the staged directory, deletes it and leaves the live partition, new row included,
     * alone; the next sweep starts over from a fresh snapshot.
     * <p>
     * Only a non-WAL writer can take that write in the gap. A WAL table's writer refuses direct appends
     * ({@code TableWriter.newRow}) and is held by WAL apply for the whole batch, and a queued swap drains
     * the moment the writer returns to the pool - so on WAL there is no gap to write into. The background
     * sweep no longer reaches a non-WAL table either (see {@link #testIdleSweepLeavesANonWalTableAlone}),
     * so the staged directory is created here the way the sweep would have, and the entry point is called
     * directly.
     */
    @Test
    public void testSwapDiscardsAStagedCopyOfAPartitionWrittenToSinceTheSnapshot() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("v", false);
            final TableToken tableToken = engine.verifyTableName("v");
            assertUnusedBytesPositive(tableToken);
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final long fileSizeBefore = parquetPartitionFileSize(tableToken);

            // The directory a build off the CURRENT snapshot stages into - its name carries that very
            // generation, which is what the swap below compares against.
            final String stagingDir = stagingDir(tableToken);
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                TableUtils.createDirsOrFail(ff, path.of(stagingDir).slash(), configuration.getMkDirMode());
                Assert.assertTrue(ff.touch(path.of(stagingDir).concat(TableUtils.PARQUET_PARTITION_NAME).$()));
            }

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                // The write the snapshot never saw: an in-place O3 update into the parquet partition,
                // which appends to the .parquet file the staged directory is named after.
                final TableWriter.Row row = ownerWriter.newRow(MicrosFormatUtils.parseTimestamp("2020-01-01T04:30:00.000000Z"));
                row.putInt(0, 104);
                row.putSym(1, "k2");
                row.append();
                ownerWriter.commit();
                Assert.assertNotEquals(
                        "the fixture did not move the partition the staged copy was built from",
                        fileSizeBefore,
                        parquetPartitionFileSize(tableToken)
                );

                try {
                    ownerWriter.swapCompactedParquetPartition(
                            MicrosFormatUtils.parseTimestamp("2020-01-01T00:00:00.000000Z"),
                            nameTxnBefore,
                            fileSizeBefore,
                            ownerWriter.getMetadataVersion(),
                            fileSizeBefore,
                            false,
                            new IntList()
                    );
                    Assert.fail("the swap replaced a partition written to since the snapshot");
                } catch (TableReferenceOutOfDateException ignore) {
                    // The decline every stale swap raises.
                }
            }

            Assert.assertFalse("a stale staging directory must be deleted by the swap that rejects it", dirExists(stagingDir));
            Assert.assertEquals("a stale swap must not replace the live partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            assertQuery("SELECT count() FROM v")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n17\n");
            assertQuery("SELECT a FROM v WHERE ts = '2020-01-01T04:30:00.000000Z'")
                    .noLeakCheck()
                    .returns("a\n104\n");
        });
    }

    /**
     * A commit that leaves the parquet partition as it is - here a DEDUP re-send of rows it already holds - lands
     * after the sweep has carried the partition's covering index files into staging, as hard links, and before the
     * swap. The swap's staleness check sees neither the name txn nor the parquet file size move, so it installs the
     * staged links: the commit must not have written the index files they share with the live directory, or the
     * swapped-in key file names a value file the new directory does not have.
     * <p>
     * The covering index is added after the in-place O3 updates, so the file carries no index row map and the sweep
     * links the index files instead of building them - the path a file written before index row maps existed takes
     * too.
     */
    @Test
    public void testSwapAfterDedupIdenticalCommitKeepsCoveringIndexPosting() throws Exception {
        assertSwapAfterNoopCommitKeepsCoveringIndex("POSTING", false);
    }

    @Test
    public void testSwapAfterDedupIdenticalCommitKeepsCoveringIndexPostingDelta() throws Exception {
        assertSwapAfterNoopCommitKeepsCoveringIndex("POSTING DELTA", false);
    }

    @Test
    public void testSwapAfterDedupIdenticalCommitKeepsCoveringIndexPostingEf() throws Exception {
        assertSwapAfterNoopCommitKeepsCoveringIndex("POSTING EF", false);
    }

    /**
     * The replace twin of {@link #testSwapAfterDedupIdenticalCommitKeepsCoveringIndexPosting}: a replace range that
     * holds no row and brings none.
     */
    @Test
    public void testSwapAfterReplaceNoopCommitKeepsCoveringIndex() throws Exception {
        assertSwapAfterNoopCommitKeepsCoveringIndex("POSTING", true);
    }

    /**
     * The interleaving of {@link #testSwapAfterDedupIdenticalCommitKeepsCoveringIndexPosting} with no hook in the
     * sweep: WAL apply holds the writer from before it decides the commit changes nothing, so the sweep queues the
     * swap onto the writer's command queue, and the writer applies it once the commit is done.
     */
    @Test
    public void testBusyWriterSwapQueuedAcrossDedupIdenticalCommitKeepsCoveringIndex() throws Exception {
        assertBusyWriterSwapQueuedAcrossNoopCommitKeepsCoveringIndex(false);
    }

    @Test
    public void testBusyWriterSwapQueuedAcrossReplaceNoopCommitKeepsCoveringIndex() throws Exception {
        assertBusyWriterSwapQueuedAcrossNoopCommitKeepsCoveringIndex(true);
    }

    /**
     * A seal can stamp the source between the build and the swap: it leaves the nameTxn, the parquet file
     * size and the metadata version alone, so the swap goes ahead. The copy holds the source's rows, so it
     * carries the seal's stamp and keeps the bit, rather than the stamp the build read.
     */
    @Test
    public void testSwapCarriesASealStampAppliedSinceTheBuild() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("ss", true);
            final TableToken tableToken = engine.verifyTableName("ss");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final long sealSeqTxn = 1;
            Assert.assertNotEquals("fixture: the seal must change the stamp", sealSeqTxn, parquetPartitionSeqTxn(tableToken));

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                runSweepOnAnotherThread();
                Assert.assertTrue("the build should have staged a compacted copy", dirExists(stagingDir(tableToken)));

                // What a seal applies: the source's _pm takes the seal's stamp, and the bit marks it.
                final TxWriter tx = ownerWriter.getTxWriter();
                final int partitionIndex = tx.getPartitionIndex(MicrosFormatUtils.parseTimestamp("2020-01-01T00:00:00.000000Z"));
                final FilesFacade ff = configuration.getFilesFacade();
                try (Path path = new Path()) {
                    path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
                    TableUtils.setPathForParquetPartitionMetadata(
                            path,
                            ownerWriter.getMetadata().getTimestampType(),
                            PartitionBy.DAY,
                            tx.getPartitionTimestampByIndex(partitionIndex),
                            tx.getPartitionNameTxn(partitionIndex)
                    );
                    final long fd = ff.openRW(path.$(), CairoConfiguration.O_NONE);
                    Assert.assertTrue(fd > -1);
                    try {
                        ParquetMetadataWriter.setBaseSeqTxn(Files.toOsFd(fd), tx.getPartitionParquetFileSize(partitionIndex), sealSeqTxn);
                    } finally {
                        ff.close(fd);
                    }
                }
                tx.setPartitionSealStamped(partitionIndex, true);
                ownerWriter.bumpPartitionTableVersion();
                ownerWriter.commit();

                ownerWriter.tick();
            }

            Assert.assertNotEquals("the queued swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            Assert.assertEquals("the copy must carry the seal's stamp", sealSeqTxn, parquetPartitionSeqTxn(tableToken));
            try (TableReader reader = engine.getReader(tableToken)) {
                Assert.assertTrue("the swap keeps the seal bit", reader.getTxFile().isPartitionSealStamped(findParquetPartitionIndex(reader)));
            }
            assertUnusedBytesZero(tableToken);
            assertDataIntact("ss");
        });
    }

    /**
     * The writer's stray-directory purge at open applies the swap's own staleness test to a parquet
     * staging directory: one whose source generation - {@code nameTxn} and parquet file size in its name -
     * still matches the live partition is a build in flight and stays; one whose generation the partition
     * no longer carries can never be swapped in and goes.
     */
    @Test
    public void testWriterOpenPurgesAbandonedStagingDirectoryButKeepsAnInFlightOne() throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("u", true);
            final TableToken tableToken = engine.verifyTableName("u");
            final String inFlightDir = stagingDir(tableToken);
            final String abandonedDir = stagingDir(tableToken, -1);

            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                for (String dir : new String[]{inFlightDir, abandonedDir}) {
                    TableUtils.createDirsOrFail(ff, path.of(dir).slash(), configuration.getMkDirMode());
                    Assert.assertTrue(ff.touch(path.of(dir).concat(TableUtils.PARQUET_PARTITION_NAME).$()));
                }
            }

            // The stray-partition-dir purge runs when a writer opens the table.
            engine.releaseInactive();
            try (TableWriter ignore = engine.getWriter(tableToken, "test")) {
                Assert.assertNotNull(ignore);
            }

            Assert.assertFalse("abandoned staging directory survived the purge", dirExists(abandonedDir));
            Assert.assertTrue("in-flight staging directory was purged", dirExists(inFlightDir));

            // Leave nothing behind for the suite's own checks.
            try (Path path = new Path()) {
                ff.rmdir(path.of(inFlightDir), false);
            }
        });
    }

    private static void appendRow(TableWriter writer, String timestamp, int a, String s) throws Exception {
        final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp(timestamp));
        row.putInt(0, a);
        row.putSym(1, s);
        row.append();
    }

    private static boolean dirExists(String dir) {
        try (Path path = new Path()) {
            return configuration.getFilesFacade().exists(path.of(dir).$());
        }
    }

    /**
     * The clean-parquet memo is bounded, so an instance holding more clean idle parquet partitions than the
     * bound cannot keep them all memoized. Above that scale the old wholesale {@code clear()} collapsed the
     * hit rate to zero, and since a clean partition never charges the dispatch budget, every idle parquet
     * partition of every table re-mmapped and re-parsed its {@code _pm} footer on every sweep, all in one
     * tick on this job's single thread. The per-sweep footer-probe budget bounds that: however many idle
     * parquet partitions exist, one sweep footer-probes at most its budget, memoizes those clean, and leaves
     * the rest for later sweeps - so the whole set warms up over several ticks and then costs nothing.
     * <p>
     * Deterministic operation-count proof: five clean idle parquet partitions, a footer-probe budget of
     * two. Each sweep must mmap the {@code _pm} footer of at most two partitions, the memoized ones cost
     * nothing, and the fourth sweep settles at zero probes - not the five-per-tick the unbounded probe path
     * would keep paying.
     */
    @Test
    public void testIdleParquetSweepBoundsFooterProbesPerSweep() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        final int partitionCount = 5;
        final int probeBudget = 2;
        final AtomicInteger footerMmaps = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (memoryTag == MemoryTag.MMAP_PARQUET_METADATA_READER) {
                    footerMmaps.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };

        assertMemoryLeak(ff, () -> {
            createManyCleanIdleParquetPartitions("px", partitionCount);

            // The parquet idle gate reads the .parquet file's real modification time, so the job's own
            // clock has to sit past the idle timeout; the array lets each sweep advance it, which - with a
            // zero check interval - is what lets one job instance sweep more than once.
            final long[] jobNow = {MicrosecondClockImpl.INSTANCE.getTicks() + 2 * Micros.HOUR_MICROS};
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine, ff, () -> jobNow[0])) {
                job.setMaxProbesPerSweep(probeBudget);

                // Sweep 1: at most the budget, whatever the partition count.
                footerMmaps.set(0);
                job.run();
                Assert.assertEquals("one sweep must not footer-probe past its budget", probeBudget, footerMmaps.get());

                // Sweep 2: the two already-probed partitions are memoized clean and cost nothing; the
                // budget goes to the next two.
                jobNow[0] += Micros.HOUR_MICROS;
                footerMmaps.set(0);
                job.run();
                Assert.assertEquals(probeBudget, footerMmaps.get());

                // Sweep 3: four memoized, one left.
                jobNow[0] += Micros.HOUR_MICROS;
                footerMmaps.set(0);
                job.run();
                Assert.assertEquals(1, footerMmaps.get());

                // Sweep 4: all five memoized clean - a steady state with zero probes, not the O(N) re-probe
                // per tick the unbounded path settles into above the memo bound.
                jobNow[0] += Micros.HOUR_MICROS;
                footerMmaps.set(0);
                job.run();
                Assert.assertEquals(0, footerMmaps.get());
            }

            // The sweep found every partition clean, so it rewrote nothing.
            assertQuery("SELECT count() c FROM px").noLeakCheck().expectSize().noRandomAccess().returns("c\n6\n");
        });
    }

    /**
     * A full clean-parquet memo evicts its oldest half rather than being wiped whole. With a four-slot memo
     * and five clean idle parquet partitions, generational eviction keeps at least memoCapacity/2
     * fingerprints; the wholesale {@code clear()} this replaces would have dropped everything on the fifth
     * add and kept only that one, so the next sweep re-probed the four it had just found clean.
     */
    @Test
    public void testCleanParquetMemoEvictsOldestHalfNotWholesale() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        final int partitionCount = 5;
        final int memoCapacity = 4; // rotation at 2; a wholesale clear would leave a single entry after 5 adds

        assertMemoryLeak(() -> {
            createManyCleanIdleParquetPartitions("px", partitionCount);

            final long[] jobNow = {MicrosecondClockImpl.INSTANCE.getTicks() + 2 * Micros.HOUR_MICROS};
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine, configuration.getFilesFacade(), () -> jobNow[0])) {
                job.setMemoCapacity(memoCapacity);
                job.run();

                Assert.assertTrue(
                        "memo fell below half its bound; a wholesale clear leaves near nothing and defeats the memo",
                        job.getCleanParquetPartitionMemoSize() >= memoCapacity / 2
                );
                Assert.assertEquals(
                        "generational eviction retires only the oldest half",
                        3, job.getCleanParquetPartitionMemoSize()
                );
            }
        });
    }

    private static PartitionCompactionScanJob newSweepPastTheIdleTimeout() {
        return newSweepPastTheIdleTimeout(configuration.getFilesFacade());
    }

    private static PartitionCompactionScanJob newSweepPastTheIdleTimeout(FilesFacade ff) {
        final Clock twoHoursAhead = () -> configuration.getMicrosecondClock().getTicks() + 2 * Micros.HOUR_MICROS;
        return new PartitionCompactionScanJob(engine, ff, twoHoursAhead);
    }

    /**
     * The parquet O3 paths one commit of {@link #queueNoopCommit} takes: the dedup or the replace no-op, nothing else.
     */
    private static String noopCommitPaths(boolean isReplace) {
        return "inPlace=0, rewrite=0, dropInPlace=0, dropRewrite=0, replaceNoop=" + (isReplace ? 1 : 0)
                + ", replaceRemoval=0, dedupIdentical=" + (isReplace ? 0 : 1);
    }

    /**
     * Writes, without applying it, a commit that leaves the 2020-01-01 partition of the
     * {@link #createDedupTableWithCoveringIndexAddedAfterO3} fixture unchanged: a re-send of two of its rows, or a
     * replace range holding no row that brings none.
     */
    private static void queueNoopCommit(TableToken tableToken, boolean isReplace) throws Exception {
        if (isReplace) {
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                // [05:10, 05:20) falls between the rows at 05:00 and 06:00
                walWriter.commitWithParams(
                        MicrosFormatUtils.parseTimestamp("2020-01-01T05:10:00.000000Z"),
                        MicrosFormatUtils.parseTimestamp("2020-01-01T05:20:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
        } else {
            execute("INSERT INTO " + tableToken.getTableName() + "(a, s, ts) VALUES" +
                    "(1, 'k1', '2020-01-01T00:00:00.000Z'), (2, 'k2', '2020-01-01T01:00:00.000Z')");
        }
    }

    /**
     * One sweep from a thread of its own, with the clock past the idle timeout, so a writer the test
     * thread holds is busy from the job's point of view and the swap goes to the command queue.
     */
    private static void runSweepOnAnotherThread() throws InterruptedException {
        final Throwable[] failure = new Throwable[1];
        final Thread sweeper = new Thread(() -> {
            try (PartitionCompactionScanJob job = newSweepPastTheIdleTimeout()) {
                job.run();
            } catch (Throwable e) {
                failure[0] = e;
            } finally {
                // What WorkerPool's worker-halt cleaners do for the compaction pool's own thread: the
                // parquet copy runs in a per-thread native context that would otherwise outlive this thread.
                Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                Path.clearThreadLocals();
            }
        });
        sweeper.start();
        sweeper.join();
        if (failure[0] != null) {
            throw new AssertionError("the sweep failed on its own thread", failure[0]);
        }
    }

    /**
     * One sweep with the clock past the idle timeout, applied by the job itself - no writer is held.
     */
    private static void runSweepPastTheIdleTimeout() {
        try (PartitionCompactionScanJob job = newSweepPastTheIdleTimeout()) {
            job.run();
        }
        engine.releaseInactive();
    }

    // the rows of the table, with NULL and false/0 as one value in the rows of the tops that
    // assertTwinMatches() describes
    private static String twinRows(String table, String[][] columns) throws Exception {
        sink.clear();
        printSql(table + " ORDER BY ts");
        final String[] lines = sink.toString().split("\n", -1);
        final String[] header = lines[0].split("\t", -1);
        final int[] tops = new int[header.length];
        for (String[] column : columns) {
            tops[Arrays.asList(header).indexOf(column[0])] = column[0].endsWith("6") ? 6 : 8;
        }
        final StringSink rows = new StringSink();
        rows.put(lines[0]);
        for (int i = 1; i < lines.length; i++) {
            rows.put('\n');
            final String[] cells = lines[i].split("\t", -1);
            for (int c = 0; c < cells.length; c++) {
                if (c > 0) {
                    rows.put('\t');
                }
                final boolean isNullOrZero = switch (cells[c]) {
                    case "", "0", "0.0", "false", "null" -> true;
                    default -> false;
                };
                // line i holds row i - 1, and the first 8 rows are those of 2020-01-01
                rows.put(c < tops.length && i <= tops[c] && isNullOrZero ? "NULL or 0" : cells[c]);
            }
        }
        return rows.toString();
    }

    private void assertAddedIndexedColumnQueries(
            String tableName,
            String expectedValueRows,
            long expectedNullCount,
            long expectedNullSum,
            boolean isCovering
    ) throws Exception {
        assertQuery("SELECT a, x, ts FROM " + tableName + " WHERE x = 'v'")
                .noLeakCheck()
                .expectSize(isCovering)
                .inferRandomAccess()
                .timestamp("ts")
                .returns(expectedValueRows);
        assertQuery("SELECT a, x, ts FROM " + tableName + " WHERE x IN ('v', 'w')")
                .noLeakCheck()
                .inferRandomAccess()
                .timestamp("ts")
                .returns(expectedValueRows);
        assertQuery("SELECT count() FROM " + tableName + " WHERE x IS NULL")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n" + expectedNullCount + "\n");
        // A covering index answers this off its own copy of a.
        assertQuery("SELECT sum(a) FROM " + tableName + " WHERE x IS NULL")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .withPlanContaining(isCovering ? "CoveringIndex" : "Index forward scan")
                .returns("sum\n" + expectedNullSum + "\n");
    }

    private void assertBusyWriterSwapQueuedAcrossNoopCommitKeepsCoveringIndex(boolean isReplace) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        final AtomicReference<Thread> applyThread = new AtomicReference<>();
        final AtomicReference<String> pauseAtPath = new AtomicReference<>();
        final CountDownLatch applyPaused = new CountDownLatch(1);
        final CountDownLatch sweepDone = new CountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String pausePath = pauseAtPath.get();
                if (pausePath != null
                        && Thread.currentThread() == applyThread.get()
                        && Utf8s.equalsAscii(pausePath, name)
                        && pauseAtPath.compareAndSet(pausePath, null)) {
                    applyPaused.countDown();
                    try {
                        if (!sweepDone.await(60, TimeUnit.SECONDS)) {
                            throw new AssertionError("the sweep did not finish");
                        }
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            createDedupTableWithCoveringIndexAddedAfterO3("bw", "POSTING");
            final TableToken tableToken = engine.verifyTableName("bw");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String stagingDir = stagingDir(tableToken);
            final String liveParquetMetaFile;
            try (Path path = new Path()) {
                liveParquetMetaFile = path.of(liveParquetPartitionDir(tableToken)).concat(TableUtils.PARQUET_METADATA_FILE_NAME).toString();
            }
            queueNoopCommit(tableToken, isReplace);

            final O3ParquetPathCounts paths = new O3ParquetPathCounts();
            final Throwable[] applyFailure = new Throwable[1];
            final Thread applier = new Thread(() -> {
                try {
                    drainWalQueue();
                } catch (Throwable e) {
                    applyFailure[0] = e;
                } finally {
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    Path.clearThreadLocals();
                }
            });
            applyThread.set(applier);
            // WAL apply opens the live _pm before it decides the commit changes nothing, holding the writer.
            pauseAtPath.set(liveParquetMetaFile);
            applier.start();
            try {
                Assert.assertTrue("WAL apply never reached the parquet partition", applyPaused.await(60, TimeUnit.SECONDS));
                try (PartitionCompactionScanJob job = newSweepPastTheIdleTimeout()) {
                    job.run();
                }
                Assert.assertTrue("the busy writer must have been handed a queued swap", dirExists(stagingDir));
                Assert.assertEquals("a busy writer must not have been swapped by another thread", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            } finally {
                sweepDone.countDown();
                applier.join();
            }
            if (applyFailure[0] != null) {
                throw new AssertionError("WAL apply failed", applyFailure[0]);
            }
            engine.releaseInactive();

            Assert.assertEquals(noopCommitPaths(isReplace), paths.toString());
            Assert.assertFalse("the swap should have renamed the staging directory in", dirExists(stagingDir));
            Assert.assertNotEquals("the queued swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            assertUnusedBytesZero(tableToken);
            assertCoveringIndexAnswers("bw");
        });
    }

    private void assertIdleSweepKeepsColumnTops(boolean isStatisticsEnabled) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, isStatisticsEnabled);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        // {column, type, the value of the rows after the top, the type it changes to after the compaction}
        final String[][] columns = {
                {"bt6", "BYTE", "6", "INT"}, {"sh6", "SHORT", "6", "LONG"}, {"bo6", "BOOLEAN", "true", "DOUBLE"}, {"ch6", "CHAR", "'c'", "VARCHAR"},
                {"bt8", "BYTE", "8", "LONG"}, {"sh8", "SHORT", "8", "DOUBLE"}, {"bo8", "BOOLEAN", "true", "VARCHAR"}, {"ch8", "CHAR", "'c'", "STRING"},
                {"btm", "BYTE", "9", "DOUBLE"}, {"shm", "SHORT", "9", "VARCHAR"}, {"bom", "BOOLEAN", "true", "INT"}, {"chm", "CHAR", "'c'", "VARCHAR"},
        };
        assertMemoryLeak(() -> {
            for (String t : new String[]{"pt", "tw"}) {
                execute("CREATE TABLE " + t + " (v INT, filler INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + t + " (v, ts) VALUES (1, '2020-01-01T00:00:00.000Z'), (2, '2020-01-01T01:00:00.000Z'), "
                        + "(3, '2020-01-01T02:00:00.000Z'), (4, '2020-01-01T03:00:00.000Z'), "
                        + "(5, '2020-01-01T04:00:00.000Z'), (6, '2020-01-01T05:00:00.000Z')");
                for (int i = 0; i < 4; i++) {
                    execute("ALTER TABLE " + t + " ADD COLUMN " + columns[i][0] + " " + columns[i][1]);
                }
                final String values6 = columns[0][2] + ", " + columns[1][2] + ", " + columns[2][2] + ", " + columns[3][2];
                execute("INSERT INTO " + t + " (v, ts, bt6, sh6, bo6, ch6) VALUES (7, '2020-01-01T06:00:00.000Z', " + values6
                        + "), (8, '2020-01-01T07:00:00.000Z', " + values6 + ")");
                // added after the 8 rows of 2020-01-01, while it is the last partition: a top of the whole partition
                for (int i = 4; i < 8; i++) {
                    execute("ALTER TABLE " + t + " ADD COLUMN " + columns[i][0] + " " + columns[i][1]);
                }
                execute("INSERT INTO " + t + " (v, ts, bt6, sh6, bo6, ch6, bt8, sh8, bo8, ch8) VALUES (99, '2020-01-02T00:00:00.000Z', "
                        + values6 + ", " + columns[4][2] + ", " + columns[5][2] + ", " + columns[6][2] + ", " + columns[7][2] + ")");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            // added after the conversion: the parquet file lacks them
            for (String t : new String[]{"pt", "tw"}) {
                for (int i = 8; i < 12; i++) {
                    execute("ALTER TABLE " + t + " ADD COLUMN " + columns[i][0] + " " + columns[i][1]);
                }
                execute("ALTER TABLE " + t + " DROP COLUMN filler");
            }
            drainWalQueue();
            engine.releaseInactive();

            final TableToken tableToken = engine.verifyTableName("pt");
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final long fileSizeBefore = parquetPartitionFileSize(tableToken);
            final String rowGroupsBefore = parquetRowGroupSizes(tableToken);
            Assert.assertEquals("2 row groups: 4, 4", "4,4", rowGroupsBefore);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("the sweep should have compacted the partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            Assert.assertEquals("the compaction keeps the row groups", rowGroupsBefore, parquetRowGroupSizes(tableToken));
            // the dropped INT column leaves the file, the 4 columns it lacked come in as chunks of NULL definition levels
            // of a few bytes each, 2 row groups
            Assert.assertTrue(
                    "the compacted file grew from " + fileSizeBefore + " to " + parquetPartitionFileSize(tableToken),
                    parquetPartitionFileSize(tableToken) < fileSizeBefore + 4 * 2 * 128
            );
            assertTwinMatches(columns);

            if (!isStatisticsEnabled) {
                // Without statistics the _pm decoder sees no column top in a chunk: a lazy change that decodes at
                // the width of the source type reads the NULL top rows as 0, with or without the compaction. The
                // changes then run on the native partition
                execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2020-01-01'");
                drainWalQueue();
            }
            for (String t : new String[]{"pt", "tw"}) {
                for (String[] column : columns) {
                    execute("ALTER TABLE " + t + " ALTER COLUMN " + column[0] + " TYPE " + column[3]);
                }
            }
            drainWalQueue();
            assertTwinMatches(columns);
            // the rows of the tops read NULL or false/0: 6 and 8 rows, and the 8 rows of the columns the file lacked
            assertQuery("SELECT count() FROM pt WHERE ts IN '2020-01-01' AND coalesce(bt6, 0) = 0 AND coalesce(sh6, 0) = 0 AND coalesce(bo6, 0) = 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n6\n");
            assertQuery("SELECT count() FROM pt WHERE ts IN '2020-01-01' AND coalesce(bt8, 0) = 0 AND coalesce(sh8, 0) = 0 "
                    + "AND coalesce(bo8, 'false') = 'false' AND coalesce(btm, 0) = 0 AND coalesce(shm, '0') = '0' AND coalesce(bom, 0) = 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n8\n");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertTwinMatches(columns);
            if (isStatisticsEnabled) {
                execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2020-01-01'");
                drainWalQueue();
                assertTwinMatches(columns);
            }
        });
    }

    /**
     * pt reads as tw, but a row of 2020-01-01 in the top of a column of {@code columns}, 6 rows for the columns
     * that end with 6 and 8 for the others, reads NULL or false/0 on either: CONVERT TO PARQUET writes the rows
     * of a top as NULLs, which BOOLEAN, BYTE and SHORT do not have.
     */
    private void assertTwinMatches(String[][] columns) throws Exception {
        TestUtils.assertEquals(twinRows("tw", columns), twinRows("pt", columns));
    }

    private void assertCleanParquetDataIntact(String tableName) throws Exception {
        assertQuery("SELECT count() FROM " + tableName)
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n5\n");
        assertQuery("SELECT a, s, ts FROM " + tableName + " ORDER BY ts")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(
                        """
                                a\ts\tts
                                1\tk1\t2020-01-01T00:00:00.000000Z
                                2\tk2\t2020-01-01T01:00:00.000000Z
                                3\tk1\t2020-01-01T02:00:00.000000Z
                                4\tk2\t2020-01-01T03:00:00.000000Z
                                99\tk1\t2020-01-02T00:00:00.000000Z
                                """
                );
    }

    /**
     * What the covering index of the {@link #createDedupTableWithCoveringIndexAddedAfterO3} fixture answers: the rows
     * and covered values its inserts put there, the same as a scan that reads no index, with the table not suspended.
     */
    private void assertCoveringIndexAnswers(String tableName) throws Exception {
        Assert.assertFalse("table suspended", engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tableName)));
        final String k2Lookup = "SELECT a, s, ts FROM " + tableName + " WHERE s = 'k2'";
        assertQuery(k2Lookup)
                .noLeakCheck()
                .expectSize()
                .inferRandomAccess()
                .withPlanContaining("CoveringIndex")
                .timestamp("ts")
                .returns(
                        """
                                a\ts\tts
                                2\tk2\t2020-01-01T01:00:00.000000Z
                                102\tk2\t2020-01-01T02:30:00.000000Z
                                4\tk2\t2020-01-01T03:00:00.000000Z
                                6\tk2\t2020-01-01T05:00:00.000000Z
                                8\tk2\t2020-01-01T07:00:00.000000Z
                                10\tk2\t2020-01-01T09:00:00.000000Z
                                12\tk2\t2020-01-01T11:00:00.000000Z
                                """
                );
        assertSqlCursors("SELECT a, s, ts FROM " + tableName + " WHERE s::string = 'k2'", k2Lookup);
        // 1 + 3 + 5 + 7 + 9 + 11, then 101 + 103 from the O3 updates and 99 on 2020-01-02
        assertQuery("SELECT sum(a) FROM " + tableName + " WHERE s = 'k1'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .withPlanContaining("CoveringIndex")
                .returns("sum\n339\n");
    }

    private void assertCoveredVarSizeValues(String expected) throws Exception {
        assertQuery("SELECT a, v, length(v) lv, str, length(str) ls FROM av WHERE x IS NULL")
                .noLeakCheck()
                .noRandomAccess()
                .withPlanContaining("CoveringIndex")
                .returns(expected);
    }

    private void assertDataIntact(String tableName) throws Exception {
        assertQuery("SELECT count() FROM " + tableName)
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n16\n");
        // Through the index carried over into the swapped-in directory: the odd values of a.
        assertQuery("SELECT count() FROM " + tableName + " WHERE s = 'k1'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n9\n");
        assertQuery("SELECT a, s, ts FROM " + tableName + " ORDER BY ts, a")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(
                        """
                                a\ts\tts
                                1\tk1\t2020-01-01T00:00:00.000000Z
                                2\tk2\t2020-01-01T01:00:00.000000Z
                                101\tk1\t2020-01-01T01:30:00.000000Z
                                3\tk1\t2020-01-01T02:00:00.000000Z
                                102\tk2\t2020-01-01T02:30:00.000000Z
                                4\tk2\t2020-01-01T03:00:00.000000Z
                                103\tk1\t2020-01-01T03:30:00.000000Z
                                5\tk1\t2020-01-01T04:00:00.000000Z
                                6\tk2\t2020-01-01T05:00:00.000000Z
                                7\tk1\t2020-01-01T06:00:00.000000Z
                                8\tk2\t2020-01-01T07:00:00.000000Z
                                9\tk1\t2020-01-01T08:00:00.000000Z
                                10\tk2\t2020-01-01T09:00:00.000000Z
                                11\tk1\t2020-01-01T10:00:00.000000Z
                                12\tk2\t2020-01-01T11:00:00.000000Z
                                99\tk1\t2020-01-02T00:00:00.000000Z
                                """
                );
    }

    /**
     * {@link #assertDataIntact} plus the one lag row {@link #testSwapInsideAnOpenTransactionIsRefused}
     * leaves uncommitted across the declined swap - the row a swap built off the older snapshot would have
     * dropped.
     */
    private void assertDataIntactPlusLagRow(String tableName) throws Exception {
        assertQuery("SELECT count() FROM " + tableName)
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n17\n");
        // Through the index carried over into the swapped-in directory: the odd values of a.
        assertQuery("SELECT count() FROM " + tableName + " WHERE s = 'k1'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n9\n");
        assertQuery("SELECT count() FROM " + tableName + " WHERE s = 'k2'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n8\n");
        assertQuery("SELECT a, s, ts FROM " + tableName + " ORDER BY ts, a")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(
                        """
                                a\ts\tts
                                1\tk1\t2020-01-01T00:00:00.000000Z
                                2\tk2\t2020-01-01T01:00:00.000000Z
                                101\tk1\t2020-01-01T01:30:00.000000Z
                                3\tk1\t2020-01-01T02:00:00.000000Z
                                102\tk2\t2020-01-01T02:30:00.000000Z
                                4\tk2\t2020-01-01T03:00:00.000000Z
                                103\tk1\t2020-01-01T03:30:00.000000Z
                                5\tk1\t2020-01-01T04:00:00.000000Z
                                104\tk2\t2020-01-01T04:30:00.000000Z
                                6\tk2\t2020-01-01T05:00:00.000000Z
                                7\tk1\t2020-01-01T06:00:00.000000Z
                                8\tk2\t2020-01-01T07:00:00.000000Z
                                9\tk1\t2020-01-01T08:00:00.000000Z
                                10\tk2\t2020-01-01T09:00:00.000000Z
                                11\tk1\t2020-01-01T10:00:00.000000Z
                                12\tk2\t2020-01-01T11:00:00.000000Z
                                99\tk1\t2020-01-02T00:00:00.000000Z
                                """
                );
    }

    private void assertSwapAfterNoopCommitKeepsCoveringIndex(String postingType, boolean isReplace) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createDedupTableWithCoveringIndexAddedAfterO3("nc", postingType);
            final TableToken tableToken = engine.verifyTableName("nc");
            assertUnusedBytesPositive(tableToken);
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String liveDir = liveParquetPartitionDir(tableToken);
            queueNoopCommit(tableToken, isReplace);

            final O3ParquetPathCounts paths = new O3ParquetPathCounts();
            final AtomicBoolean isHookArmed = new AtomicBoolean(true);
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public void iterateDir(LPSZ path, FindVisitor func) {
                    // Read before the visit: the sweep's visitor reuses the path's buffer for every file it carries.
                    final boolean isLiveDir = Utf8s.equalsAscii(liveDir, path);
                    super.iterateDir(path, func);
                    // The sweep has just carried the live index files into staging; the commit lands before the swap.
                    if (isLiveDir && isHookArmed.compareAndSet(true, false)) {
                        drainWalQueue();
                    }
                }
            };
            try (PartitionCompactionScanJob job = newSweepPastTheIdleTimeout(ff)) {
                job.run();
            }
            engine.releaseInactive();

            Assert.assertFalse("the sweep did not carry the index files over", isHookArmed.get());
            Assert.assertEquals(noopCommitPaths(isReplace), paths.toString());
            Assert.assertNotEquals("the swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            assertUnusedBytesZero(tableToken);
            assertCoveringIndexAnswers("nc");

            // The same commit again, now over the swapped-in directory, then a reopen.
            queueNoopCommit(tableToken, isReplace);
            drainWalQueue();
            assertCoveringIndexAnswers("nc");
            engine.releaseInactive();
            assertCoveringIndexAnswers("nc");
        });
    }

    private void assertSwapAroundOpenTransaction(boolean isCommit) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "-1");

        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("ot", false);
            final TableToken tableToken = engine.verifyTableName("ot");
            assertUnusedBytesPositive(tableToken);
            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            final String stagingDir = stagingDir(tableToken);

            try (TableWriter ownerWriter = engine.getWriter(tableToken, "owner")) {
                appendRow(ownerWriter, "2020-01-02T01:00:00.000000Z", 201, "k2");
                appendRow(ownerWriter, "2020-01-02T00:30:00.000000Z", 203, "k2");
                Assert.assertTrue(ownerWriter.inTransaction());
                Assert.assertTrue("the fixture must hold O3 rows", ownerWriter.hasO3());

                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequest(tableToken, DAY_2020_01_01));
                runSweepOnAnotherThread();
                Assert.assertTrue("the busy writer must have been handed a queued swap", dirExists(stagingDir));
                Assert.assertEquals(nameTxnBefore, parquetPartitionNameTxn(tableToken));

                ownerWriter.tick();
                Assert.assertFalse("the swap should have renamed the staging directory in", dirExists(stagingDir));
                Assert.assertTrue("the swap must leave the transaction open", ownerWriter.inTransaction());
                Assert.assertNotEquals("the swap did not land", nameTxnBefore, parquetPartitionNameTxn(tableToken));
                assertUnusedBytesZero(tableToken);
                // Readers see the swapped-in partition and none of the transaction's rows.
                assertDataIntact("ot");

                if (isCommit) {
                    ownerWriter.commit();
                } else {
                    ownerWriter.rollback();
                }
            }

            Assert.assertNotEquals("the swap must outlive the transaction", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            assertUnusedBytesZero(tableToken);
            if (!isCommit) {
                assertDataIntact("ot");
                return;
            }
            assertQuery("SELECT count() FROM ot")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n18\n");
            assertQuery("SELECT count() FROM ot WHERE s = 'k1' AND ts IN '2020-01-01'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n8\n");
            assertQuery("SELECT a, s, ts FROM ot WHERE ts >= '2020-01-02'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(
                            """
                                    a\ts\tts
                                    99\tk1\t2020-01-02T00:00:00.000000Z
                                    203\tk2\t2020-01-02T00:30:00.000000Z
                                    201\tk2\t2020-01-02T01:00:00.000000Z
                                    """
                    );
        });
    }

    private void assertIdleSweepAfterDropColumnIndexesAddedColumn(String... ddl) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            createCleanParquetPartition("ai");
            final TableToken tableToken = engine.verifyTableName("ai");

            boolean isCovering = false;
            for (String sql : ddl) {
                execute(String.format(sql, "ai"));
                isCovering |= sql.equals(ADD_COVERING_POSTING_INDEX);
            }
            execute("INSERT INTO ai(a, b, s, x, ts) VALUES (5, 50, 'k1', 'v', '2020-01-03T00:00:00.000Z')");
            execute("ALTER TABLE ai DROP COLUMN b");
            drainWalQueue();
            engine.releaseInactive();

            final String expectedValueRows = """
                    a\tx\tts
                    5\tv\t2020-01-03T00:00:00.000000Z
                    """;
            assertAddedIndexedColumnQueries("ai", expectedValueRows, 5, 109, isCovering);

            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("the sweep did not rewrite the parquet partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));

            assertAddedIndexedColumnQueries("ai", expectedValueRows, 5, 109, isCovering);
            assertNoIndexBuildLeftovers(tableToken);
        });
    }

    private void assertIdleSweepAfterO3IndexesAddedColumn(String... ddl) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");

        assertMemoryLeak(() -> {
            // Dead row-group bytes from in-place O3 updates, all landed BEFORE the column is added: an O3
            // merge after the ADD sees the column missing from the file and rewrites the partition in full,
            // leaving nothing for the sweep to reclaim.
            createTableWithDeadRowGroupBytes("ao", true);
            final TableToken tableToken = engine.verifyTableName("ao");
            assertUnusedBytesPositive(tableToken);

            boolean isCovering = false;
            for (String sql : ddl) {
                execute(String.format(sql, "ao"));
                isCovering |= sql.equals(ADD_COVERING_POSTING_INDEX);
            }
            execute("INSERT INTO ao(a, s, x, ts) VALUES (104, 'k2', 'v', '2020-01-03T00:00:00.000Z')");
            drainWalQueue();
            engine.releaseInactive();

            final String expectedValueRows = """
                    a\tx\tts
                    104\tv\t2020-01-03T00:00:00.000000Z
                    """;
            assertAddedIndexedColumnQueries("ao", expectedValueRows, 16, 483, isCovering);

            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("the sweep did not rewrite the parquet partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));

            assertAddedIndexedColumnQueries("ao", expectedValueRows, 16, 483, isCovering);
            assertNoIndexBuildLeftovers(tableToken);
            // The fixture's own index, top zero in the source, is rebuilt alongside the added column's.
            assertQuery("SELECT count() FROM ao WHERE s = 'k1'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n9\n");
        });
    }

    private void assertIdleSweepCarriesOnlyTheLiveIndexVersion(String indexClause, boolean isCovering) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        // Retry the column purge on every run; the test clock drives the retry schedule.
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        setCurrentMicros(MicrosecondClockImpl.INSTANCE.getTicks());
        try {
            assertMemoryLeak(() -> {
                createTableWithDeadRowGroupBytes("lv", true, indexClause);
                final TableToken tableToken = engine.verifyTableName("lv");
                final long sNameTxnBefore = parquetPartitionColumnNameTxn(tableToken, "s");

                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    final long nameTxnBefore;
                    try (TableReader ignore = engine.getReader(tableToken)) {
                        // The pinned reader defers the superseded version's purge past the in-place commit.
                        execute("INSERT INTO lv(a, s, ts) VALUES (104, 'k2', '2020-01-01T04:30:00.000Z')");
                        drainWalQueue();
                        Assert.assertNotEquals(
                                "the O3 update did not version the index",
                                sNameTxnBefore,
                                parquetPartitionColumnNameTxn(tableToken, "s")
                        );
                        nameTxnBefore = parquetPartitionNameTxn(tableToken);
                        runSweepPastTheIdleTimeout();
                    }
                    engine.releaseInactive();
                    setCurrentMicros(currentMicros + 10);
                    purgeJob.run();
                    setCurrentMicros(currentMicros + 10);
                    purgeJob.run();
                    Assert.assertNotEquals("the sweep did not rewrite the parquet partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
                }

                final long sNameTxn = parquetPartitionColumnNameTxn(tableToken, "s");
                final String[] files = new File(liveParquetPartitionDir(tableToken)).list();
                Assert.assertNotNull(files);
                Arrays.sort(files);
                int indexFileCount = 0;
                for (String file : files) {
                    if (!file.startsWith("s.")) {
                        continue;
                    }
                    indexFileCount++;
                    // s.k.<txn>, s.v.<txn>, s.pk.<txn>, s.pci.<txn>, s.pv.<txn>.<seal>, s.pc0.<txn>.<seal>
                    final String[] parts = file.split("\\.");
                    Assert.assertTrue("unexpected index file name " + file, parts.length >= 3);
                    Assert.assertEquals(
                            "the sweep carried a superseded index version into the new directory " + Arrays.toString(files) + ": " + file,
                            sNameTxn,
                            Long.parseLong(parts[2])
                    );
                }
                Assert.assertTrue("no index files in " + Arrays.toString(files), indexFileCount > 0);

                assertQuery("SELECT a, s, ts FROM lv WHERE s = 'k2'")
                        .noLeakCheck()
                        .expectSize(isCovering)
                        .inferRandomAccess()
                        .timestamp("ts")
                        .returns(
                                """
                                        a\ts\tts
                                        2\tk2\t2020-01-01T01:00:00.000000Z
                                        102\tk2\t2020-01-01T02:30:00.000000Z
                                        4\tk2\t2020-01-01T03:00:00.000000Z
                                        104\tk2\t2020-01-01T04:30:00.000000Z
                                        6\tk2\t2020-01-01T05:00:00.000000Z
                                        8\tk2\t2020-01-01T07:00:00.000000Z
                                        10\tk2\t2020-01-01T09:00:00.000000Z
                                        12\tk2\t2020-01-01T11:00:00.000000Z
                                        """
                        );
            });
        } finally {
            setCurrentMicros(-1);
        }
    }

    private void assertIdleSweepCarriesTheUnsuffixedIndexOfAnIndexAddedAfterConversion(
            String addIndexSql,
            String expectedKeyFile,
            boolean isCovering
    ) throws Exception {
        setUpSmallRowGroupsNoAutoRewrite();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        assertMemoryLeak(() -> {
            createTableWithDeadRowGroupBytes("ni", true, "");
            execute(addIndexSql);
            drainWalQueue();
            engine.releaseInactive();

            final TableToken tableToken = engine.verifyTableName("ni");
            Assert.assertEquals(
                    "the added index got a column name txn",
                    TableUtils.COLUMN_NAME_TXN_NONE,
                    parquetPartitionColumnNameTxn(tableToken, "s")
            );
            assertUnusedBytesPositive(tableToken);
            final String indexFilesBefore = liveIndexFileNames(tableToken, "s");
            Assert.assertTrue(
                    "no " + expectedKeyFile + " in " + indexFilesBefore,
                    Arrays.asList(indexFilesBefore.split(",")).contains(expectedKeyFile)
            );

            final long nameTxnBefore = parquetPartitionNameTxn(tableToken);
            runSweepPastTheIdleTimeout();
            Assert.assertNotEquals("the sweep did not rewrite the parquet partition", nameTxnBefore, parquetPartitionNameTxn(tableToken));
            Assert.assertEquals(
                    "the sweep did not carry the live unsuffixed index files",
                    indexFilesBefore,
                    liveIndexFileNames(tableToken, "s")
            );

            assertQuery("SELECT a, s, ts FROM ni WHERE s = 'k2'")
                    .noLeakCheck()
                    .expectSize(isCovering)
                    .inferRandomAccess()
                    .timestamp("ts")
                    .returns(
                            """
                                    a\ts\tts
                                    2\tk2\t2020-01-01T01:00:00.000000Z
                                    102\tk2\t2020-01-01T02:30:00.000000Z
                                    4\tk2\t2020-01-01T03:00:00.000000Z
                                    6\tk2\t2020-01-01T05:00:00.000000Z
                                    8\tk2\t2020-01-01T07:00:00.000000Z
                                    10\tk2\t2020-01-01T09:00:00.000000Z
                                    12\tk2\t2020-01-01T11:00:00.000000Z
                                    """
                    );
        });
    }

    /**
     * The index build stages covered values in scratch column files and seals over a pre-seal generation; neither
     * belongs in the published partition.
     */
    private void assertNoIndexBuildLeftovers(TableToken tableToken) {
        final String stagingDir = stagingDir(tableToken);
        final File partitionDir = new File(stagingDir.substring(0, stagingDir.indexOf(TableUtils.COMPACTING_DIR_MARKER)));
        final String[] files = partitionDir.list();
        Assert.assertNotNull(files);
        for (String file : files) {
            Assert.assertFalse(
                    "index build left a file behind in " + Arrays.toString(files) + ": " + file,
                    file.matches(".*\\.(d|i)(\\.\\d+)?") || file.matches(".*\\.p[vc]\\d*(\\.\\d+)*\\.0")
            );
        }
    }

    private void assertUnusedBytesPositive(TableToken tableToken) throws Exception {
        try (TableReader reader = engine.getReader(tableToken)) {
            int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            reader.openPartition(parquetIdx);
            long unusedBytes = reader.getAndInitParquetPartitionDecoder(parquetIdx).metadata().getUnusedBytes();
            Assert.assertTrue(
                    "expected dead row-group bytes to have accumulated below the auto-rewrite threshold, got " + unusedBytes,
                    unusedBytes > 0
            );
        }
    }

    private void assertUnusedBytesZero(TableToken tableToken) throws Exception {
        try (TableReader reader = engine.getReader(tableToken)) {
            int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            reader.openPartition(parquetIdx);
            long unusedBytes = reader.getAndInitParquetPartitionDecoder(parquetIdx).metadata().getUnusedBytes();
            Assert.assertEquals("compaction should have dropped every dead row group", 0, unusedBytes);
        }
    }

    /**
     * Table {@code t}: a parquet partition holding one column of every kind a partition can hold, converted
     * and untouched since. The fixture both all-types schema tests are calibrated against.
     */
    private void createAllColumnTypesParquetPartition() throws Exception {
        execute("""
                CREATE TABLE t AS (
                  SELECT
                    (x % 5 = 0) c_bool,
                    x::byte c_byte,
                    x::short c_short,
                    rnd_char() c_char,
                    x::int c_int,
                    x::long c_long,
                    x::float c_float,
                    x::double c_double,
                    cast(x as date) c_date,
                    rnd_uuid4() c_uuid,
                    rnd_long256() c_l256,
                    rnd_ipv4() c_ip,
                    rnd_bin(10, 20, 2) c_bin,
                    rnd_geohash(5) c_gh5,
                    rnd_geohash(15) c_gh15,
                    rnd_geohash(31) c_gh31,
                    rnd_geohash(60) c_gh60,
                    ('s' || (x % 3))::symbol c_sym,
                    ('str' || x)::string c_str,
                    rnd_varchar(1, 5, 1) c_vch,
                    ARRAY[[x::double, x + 0.5]] c_arr,
                    (x::double)::decimal(10, 2) c_dec64,
                    (x::double)::decimal(30, 4) c_dec128,
                    (x * 1000)::timestamp_ns c_ts_ns,
                    cast(x * 1000 as timestamp) c_ts_micro,
                    timestamp_sequence('2024-01-01', 60_000_000) ts
                  FROM long_sequence(20)
                ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
        execute("INSERT INTO t(c_int, ts) VALUES (1, '2024-01-02T00:00:00.000000Z')");
        drainWalQueue();
        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts in '2024-01-01'");
        drainWalQueue();
        engine.releaseInactive();
    }

    /**
     * A parquet partition with no dead bytes at all, so the only thing a sweep can react to is the DDL the
     * test applies afterwards.
     */
    private void createCleanParquetPartition(String tableName) throws Exception {
        execute(
                "CREATE TABLE " + tableName + " (a INT, b LONG, s SYMBOL, ts TIMESTAMP)\n" +
                        "TIMESTAMP(ts) PARTITION BY DAY WAL"
        );
        execute(
                "INSERT INTO " + tableName + "(a, b, s, ts) VALUES" +
                        "(1, 10, 'k1', '2020-01-01T00:00:00.000Z')," +
                        "(2, 20, 'k2', '2020-01-01T01:00:00.000Z')," +
                        "(3, 30, 'k1', '2020-01-01T02:00:00.000Z')," +
                        "(4, 40, 'k2', '2020-01-01T03:00:00.000Z')"
        );
        // Moves the table's max timestamp off the partition being converted: CONVERT PARTITION TO PARQUET
        // will not take the active one.
        execute("INSERT INTO " + tableName + "(a, b, s, ts) VALUES (99, 990, 'k1', '2020-01-02T00:00:00.000Z')");
        drainWalQueue();
        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
        drainWalQueue();
        engine.releaseInactive();
    }

    /**
     * {@link #createTableWithDeadRowGroupBytes} with no index on {@code s} through the in-place O3 updates, then
     * DEDUP UPSERT KEYS(ts) and a covering index on {@code s} INCLUDE (a). With no symbol indexed, the updates left
     * the file without an index row map, so the sweep carries the index files over as hard links rather than
     * building them.
     */
    private void createDedupTableWithCoveringIndexAddedAfterO3(String tableName, String postingType) throws Exception {
        createTableWithDeadRowGroupBytes(tableName, true, "");
        execute("ALTER TABLE " + tableName + " DEDUP ENABLE UPSERT KEYS(ts)");
        execute("ALTER TABLE " + tableName + " ALTER COLUMN s ADD INDEX TYPE " + postingType + " INCLUDE (a)");
        drainWalQueue();
        engine.releaseInactive();
    }

    /**
     * {@code count} clean parquet day-partitions from 2020-01-01, plus one later native day so the converted
     * ones are never the active partition. None is touched after conversion, so every one stays clean (no
     * dead row-group bytes, schema unchanged) - the shape the sweep footer-probes once and then memoizes.
     */
    private void createManyCleanIdleParquetPartitions(String tableName, int count) throws Exception {
        final long dayMicros = 24L * 60 * 60 * 1000000L;
        final long start = MicrosFormatUtils.parseTimestamp("2020-01-01T00:00:00.000000Z");
        execute("CREATE TABLE " + tableName + " (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO " + tableName + " SELECT x::int a, timestamp_sequence(" + start + ", " + dayMicros
                + ") ts FROM long_sequence(" + (count + 1) + ")");
        drainWalQueue();
        // Convert every day but the last, active one.
        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET WHERE ts < " + (start + count * dayMicros));
        drainWalQueue();
        engine.releaseInactive();
    }

    /**
     * Builds a Parquet-format partition with 3 row groups (row group size 4, 12 rows), then
     * performs 3 separate O3 (out-of-order) inserts into it, each an in-place update that appends
     * a merged row group and leaves the row group it replaced as dead bytes. With the auto-rewrite
     * ratio/max-bytes thresholds disabled and row group count staying above 1 (no schema change,
     * no dedup keys), none of these merges triggers an automatic rewrite. The symbol column is
     * INDEXed: odd values of {@code a} carry {@code k1}, even ones {@code k2}.
     */
    private void createTableWithDeadRowGroupBytes(String tableName, boolean isWal) throws Exception {
        createTableWithDeadRowGroupBytes(tableName, isWal, "INDEX");
    }

    private void createTableWithDeadRowGroupBytes(String tableName, boolean isWal, String indexClause) throws Exception {
        execute(
                "CREATE TABLE " + tableName + " (a INT, s SYMBOL " + indexClause + ", ts TIMESTAMP)\n" +
                        "TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL")
        );
        execute(
                "INSERT INTO " + tableName + "(a, s, ts) VALUES" +
                        "(1,  'k1', '2020-01-01T00:00:00.000Z')," +
                        "(2,  'k2', '2020-01-01T01:00:00.000Z')," +
                        "(3,  'k1', '2020-01-01T02:00:00.000Z')," +
                        "(4,  'k2', '2020-01-01T03:00:00.000Z')," +
                        "(5,  'k1', '2020-01-01T04:00:00.000Z')," +
                        "(6,  'k2', '2020-01-01T05:00:00.000Z')," +
                        "(7,  'k1', '2020-01-01T06:00:00.000Z')," +
                        "(8,  'k2', '2020-01-01T07:00:00.000Z')," +
                        "(9,  'k1', '2020-01-01T08:00:00.000Z')," +
                        "(10, 'k2', '2020-01-01T09:00:00.000Z')," +
                        "(11, 'k1', '2020-01-01T10:00:00.000Z')," +
                        "(12, 'k2', '2020-01-01T11:00:00.000Z')"
        );
        // Push the table's max timestamp past 2020-01-01 so it is no longer the active
        // partition -- required for CONVERT PARTITION TO PARQUET, and so the O3 inserts below
        // are genuinely out-of-order relative to the table, not plain appends.
        execute("INSERT INTO " + tableName + "(a, s, ts) VALUES (99, 'k1', '2020-01-02T00:00:00.000Z')");
        drainWalQueue();

        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
        drainWalQueue();

        execute("INSERT INTO " + tableName + "(a, s, ts) VALUES (101, 'k1', '2020-01-01T01:30:00.000Z')");
        drainWalQueue();
        execute("INSERT INTO " + tableName + "(a, s, ts) VALUES (102, 'k2', '2020-01-01T02:30:00.000Z')");
        drainWalQueue();
        execute("INSERT INTO " + tableName + "(a, s, ts) VALUES (103, 'k1', '2020-01-01T03:30:00.000Z')");
        drainWalQueue();
        engine.releaseInactive();
    }

    private int findParquetPartitionIndex(TableReader reader) {
        for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
            if (reader.getPartitionFormat(i) == PartitionFormat.PARQUET) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The sorted, comma-separated names of {@code columnName}'s index files in the live parquet partition.
     */
    private String liveIndexFileNames(TableToken tableToken, String columnName) {
        final String[] files = new File(liveParquetPartitionDir(tableToken)).list();
        Assert.assertNotNull(files);
        Arrays.sort(files);
        final StringBuilder names = new StringBuilder();
        for (String file : files) {
            if (file.startsWith(columnName + ".")) {
                if (!names.isEmpty()) {
                    names.append(',');
                }
                names.append(file);
            }
        }
        return names.toString();
    }

    private String liveParquetPartitionDir(TableToken tableToken) {
        final String stagingDir = stagingDir(tableToken);
        return stagingDir.substring(0, stagingDir.indexOf(TableUtils.COMPACTING_DIR_MARKER));
    }

    /**
     * The type the parquet FILE holds for {@code columnName}, or -1 when the file no longer carries it.
     */
    private int parquetColumnType(TableToken tableToken, String columnName) {
        try (TableReader reader = engine.getReader(tableToken)) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            reader.openPartition(parquetIdx);
            final var meta = reader.getAndInitParquetPartitionDecoder(parquetIdx).metadata();
            final int columnIndex = meta.getColumnIndex(columnName);
            return columnIndex < 0 ? -1 : meta.getColumnType(columnIndex);
        }
    }

    /**
     * The column name txn {@code _cv} records for {@code columnName} in the parquet partition.
     */
    private long parquetPartitionColumnNameTxn(TableToken tableToken, String columnName) {
        try (TableReader reader = engine.getReader(tableToken)) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            return reader.getColumnVersionReader().getColumnNameTxn(
                    reader.getTxFile().getPartitionTimestampByIndex(parquetIdx),
                    reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(columnName))
            );
        }
    }

    private long parquetPartitionFileSize(TableToken tableToken) {
        try (TableReader reader = engine.getReader(tableToken)) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            return reader.getTxFile().getPartitionParquetFileSize(parquetIdx);
        }
    }

    // the row counts of the row groups of the parquet partition, comma-separated
    private String parquetRowGroupSizes(TableToken tableToken) {
        try (TableReader reader = engine.getReader(tableToken)) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            reader.openPartition(parquetIdx);
            final var meta = reader.getAndInitParquetPartitionDecoder(parquetIdx).metadata();
            final StringBuilder sizes = new StringBuilder();
            for (int rg = 0, n = meta.getRowGroupCount(); rg < n; rg++) {
                sizes.append(rg > 0 ? "," : "").append(meta.getRowGroupSize(rg));
            }
            return sizes.toString();
        }
    }

    private long parquetPartitionNameTxn(TableToken tableToken) {
        try (TableReader reader = engine.getReader(tableToken)) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            return reader.getTxFile().getPartitionNameTxn(parquetIdx);
        }
    }

    private long parquetPartitionSeqTxn(TableToken tableToken) {
        final FilesFacade ff = configuration.getFilesFacade();
        final ParquetMetaFileReader parquetMetaReader = new ParquetMetaFileReader();
        try (TableReader reader = engine.getReader(tableToken); Path path = new Path()) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            TableUtils.setPathForParquetPartitionMetadata(
                    path,
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    reader.getTxFile().getPartitionTimestampByIndex(parquetIdx),
                    reader.getTxFile().getPartitionNameTxn(parquetIdx)
            );
            final long addr = ParquetMetaFileReader.openAndMapRO(ff, path.$(), parquetMetaReader);
            Assert.assertTrue("the _pm must open", addr != 0);
            final long size = parquetMetaReader.getFileSize();
            try {
                Assert.assertTrue(parquetMetaReader.resolveFooter(reader.getTxFile().getPartitionParquetFileSize(parquetIdx)));
                return parquetMetaReader.getResolvedSeqTxn();
            } finally {
                parquetMetaReader.clear();
                ff.munmap(addr, size, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
        }
    }

    private void setUpSmallRowGroupsNoAutoRewrite() {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
    }

    /**
     * The directory the sweep stages the parquet partition's compacted copy into, for its live generation.
     */
    private String stagingDir(TableToken tableToken) {
        return stagingDir(tableToken, 0);
    }

    /**
     * Same, with the parquet file size in the name offset by {@code fileSizeDelta} - a non-zero delta
     * names a generation the live partition does not carry.
     */
    private String stagingDir(TableToken tableToken, long fileSizeDelta) {
        try (TableReader reader = engine.getReader(tableToken); Path path = new Path()) {
            final int parquetIdx = findParquetPartitionIndex(reader);
            Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            TableUtils.setPathForNativePartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    reader.getTxFile().getPartitionTimestampByIndex(parquetIdx),
                    reader.getTxFile().getPartitionNameTxn(parquetIdx)
            );
            path.put(TableUtils.COMPACTING_DIR_MARKER).put(reader.getTxFile().getPartitionParquetFileSize(parquetIdx) + fileSizeDelta);
            return path.toString();
        }
    }
}
