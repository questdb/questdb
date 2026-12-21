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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.DirectUtf8StringZ;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TxnCorruptionUtils;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A requested parquet conversion writes a whole logical partition (plain, composite or split) into one parquet file in
 * a single pass. Tests compare against a native copy taken before the conversion.
 */
public class PartitionCompactionParquetConversionTest extends AbstractCairoTest {
    private static final long DAY = parse("2020-01-01T00:00:00.000000Z");
    private static final String[] INDEX_CLAUSES = {
            "INDEX",
            "INDEX TYPE POSTING",
            "INDEX TYPE POSTING DELTA",
            "INDEX TYPE POSTING EF",
            "INDEX TYPE POSTING INCLUDE (i, v)"
    };
    private static final int LATE_ROWS = 200;
    private static final long NEWEST_DAY = parse("2020-01-03T00:00:00.000000Z");
    // Rewrites both a plain and an indexed column of the second half of 2020-01-01.
    private static final String UPDATE_DAY_TAIL = " SET late = -late, s = 'k2' WHERE ts >= '2020-01-01T12:00:00.000000Z'";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, -1);
        // Not a divisor of any folder or piece size, so row groups and frames cut across each other.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 997);
    }

    @Test
    public void testAlterConversionThatFailsToLinkAnIndexLeavesThePlainDayNative() throws Exception {
        final AtomicBoolean isLinkFailing = new AtomicBoolean(true);
        final FilesFacade linkFailingFf = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                if (isLinkFailing.get() && isDayIndexFile(src, "s")) {
                    return -1;
                }
                return super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(linkFailingFf, () -> {
            createTable("lf", false);
            execute("CREATE TABLE lf_oracle AS (SELECT * FROM lf) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final long nameTxnBefore = dayNameTxn("lf");
            try {
                execute("ALTER TABLE lf CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
                Assert.fail("the conversion must fail when an index file does not link");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not create hard link");
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            try (TableReader reader = engine.getReader("lf")) {
                final TxReader tx = reader.getTxFile();
                Assert.assertFalse("a failed conversion must leave the day native", tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
            }
            Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn("lf"));
            Assert.assertEquals("a failed conversion must remove its directory", 1, countDayDirectories(engine.verifyTableName("lf")));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM lf_oracle", "SELECT * FROM lf", LOG);

            isLinkFailing.set(false);
            assertAlterConversionMatchesOracle("lf", false, "");
        });
    }

    @Test
    public void testAlterConvertsACompositeDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        assertMemoryLeak(() -> {
            createTable("ac", true);
            insertBackfill("ac", "2020-01-01T04:00:07");
            assertFolders("ac", 1, true);
            assertAlterConversion("ac", true);
        });
    }

    @Test
    public void testAlterConvertsAPlainDay() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ap", true);
            assertFolders("ap", 1, false);
            assertAlterConversion("ap", true);
        });
    }

    /**
     * A plain day keeps its row ids, so a no-top column's index is linked; columns with a top get theirs rebuilt.
     */
    @Test
    public void testAlterConvertsAPlainDayLinkingTheIndexesOfColumnsWithNoTop() throws Exception {
        final AtomicInteger noTopLinks = new AtomicInteger();
        final AtomicInteger topLinks = new AtomicInteger();
        final AtomicInteger absentLinks = new AtomicInteger();
        final FilesFacade linkCountingFf = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                if (isDayIndexFile(src, "s")) {
                    noTopLinks.incrementAndGet();
                } else if (isDayIndexFile(src, "top_s")) {
                    topLinks.incrementAndGet();
                } else if (isDayIndexFile(src, "absent_s")) {
                    absentLinks.incrementAndGet();
                }
                return super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(linkCountingFf, () -> {
            for (int t = 0; t < INDEX_CLAUSES.length; t++) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String tableName = "pl" + t + (isWal ? "w" : "n");
                    createTableWithIndexedColumnTops(tableName, isWal, INDEX_CLAUSES[t]);
                    execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    noTopLinks.set(0);
                    topLinks.set(0);
                    absentLinks.set(0);
                    assertAlterConversionMatchesOracle(tableName, isWal, "");
                    Assert.assertTrue("the index of a column with no top must be linked [" + INDEX_CLAUSES[t] + ']', noTopLinks.get() > 0);
                    Assert.assertEquals("the index of a column with a top must be built [" + INDEX_CLAUSES[t] + ']', 0, topLinks.get());
                    Assert.assertEquals("the index of a column the day predates must be built [" + INDEX_CLAUSES[t] + ']', 0, absentLinks.get());
                    for (String filter : new String[]{
                            "top_s = 't1'", "top_s = 't2'", "top_s IS NULL", "absent_s = 'a1'", "absent_s IS NULL"
                    }) {
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                "SELECT * FROM " + tableName + "_oracle WHERE " + filter,
                                "SELECT * FROM " + tableName + " WHERE " + filter,
                                LOG
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testAlterConvertsASplitDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            createTable("asd", true);
            insertBackfill("asd", "2020-01-01T22:00:07");
            assertFolders("asd", 2, false);
            assertAlterConversion("asd", true);
        });
    }

    /**
     * After the conversion the writer must release the native files it had open on the last partition, else a later
     * ALTER COLUMN TYPE leaves them open over the parquet partition.
     */
    @Test
    public void testAlterConvertsASplitActiveDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 50);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE aa (i INT, s SYMBOL INDEX, late LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO aa SELECT x::INT, rnd_symbol('k1', 'k2', NULL), x, timestamp_sequence('2020-01-01', 10 * 1_000_000L)" +
                    " FROM long_sequence(4000)");
            drainWalQueue();
            execute("INSERT INTO aa SELECT x::INT + 70_000, rnd_symbol('k1', 'k2', NULL), x + 1_000_000," +
                    " timestamp_sequence('2020-01-01T11:06:07', 5 * 1_000_000L) FROM long_sequence(200)");
            drainWalQueue();
            assertFolders("aa", 2, false);

            execute("ALTER TABLE aa CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            assertFolders("aa", 1, false);
            execute("ALTER TABLE aa ALTER COLUMN late TYPE DOUBLE");
            execute("INSERT INTO aa SELECT x::INT + 90_000, rnd_symbol('k1', 'k2', NULL), x + 2_000_000," +
                    " timestamp_sequence('2020-01-01T05:00:03', 7 * 1_000_000L) FROM long_sequence(300)");
            drainWalQueue();
            assertQuery("SELECT count(), sum(i), sum(late) FROM aa")
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tsum\tsum1
                            4500\t49067250\t8.0806725E8
                            """);
            try (TableReader reader = engine.getReader("aa")) {
                Assert.assertTrue("the day must be parquet", reader.getTxFile().isPartitionParquet(0));
            }
        });
    }

    @Test
    public void testAlterConvertsASplitDayOfANonWalTable() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            createTable("an", false);
            insertBackfill("an", "2020-01-01T22:00:07");
            assertFolders("an", 2, false);
            assertAlterConversion("an", false);
        });
    }

    @Test
    public void testAlterConvertsASplitDayWithBloomFilterOverride() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            createTable("ab", true);
            insertBackfill("ab", "2020-01-01T22:00:07");
            assertFolders("ab", 2, false);
            execute("CREATE TABLE ab_oracle AS (SELECT * FROM ab) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertAlterConversionMatchesOracle("ab", true, " WITH (bloom_filter_columns = 'i, late', fpp = '0.05')");
            for (String filter : new String[]{"i = 70_005", "late = 1_000_007", "i = -1"}) {
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "SELECT * FROM ab_oracle WHERE " + filter,
                        "SELECT * FROM ab WHERE " + filter,
                        LOG
                );
            }
        });
    }

    @Test
    public void testConversionThatFailsToLinkAnIndexLeavesThePlainDayNative() throws Exception {
        final AtomicBoolean isLinkFailing = new AtomicBoolean(true);
        final FilesFacade linkFailingFf = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                if (isLinkFailing.get() && isDayIndexFile(src, "s")) {
                    return -1;
                }
                return super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(linkFailingFf, () -> {
            createTable("jf", true);
            execute("CREATE TABLE jf_oracle AS (SELECT * FROM jf) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final TableToken token = engine.verifyTableName("jf");
            final long nameTxnBefore = dayNameTxn("jf");
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                job.run();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            try (TableReader reader = engine.getReader("jf")) {
                final TxReader tx = reader.getTxFile();
                Assert.assertFalse("a failed swap must leave the day native", tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
            }
            Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn("jf"));
            Assert.assertEquals("a failed swap must remove its staging directory", 1, countDayDirectories(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM jf_oracle", "SELECT * FROM jf", LOG);

            isLinkFailing.set(false);
            assertConversionMatchesOracle("jf", true);
        });
    }

    @Test
    public void testConvertsACompositeDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        assertMemoryLeak(() -> {
            createTable("cc", true);
            insertBackfill("cc", "2020-01-01T04:00:07");
            assertFolders("cc", 1, true);
            assertConversion("cc", true);
        });
    }

    @Test
    public void testConvertsAPlainDay() throws Exception {
        assertMemoryLeak(() -> {
            createTable("cp", true);
            assertFolders("cp", 1, false);
            assertConversion("cp", true);
        });
    }

    /**
     * One plain folder whose indexed columns have no top keeps its row ids, so the swap links its indexes rather
     * than the job decoding the new parquet file to rebuild them.
     */
    @Test
    public void testConvertsAPlainDayLinkingTheIndexes() throws Exception {
        final AtomicInteger links = new AtomicInteger();
        final FilesFacade linkCountingFf = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                if (isDayIndexFile(src, "s")) {
                    links.incrementAndGet();
                }
                return super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(linkCountingFf, () -> {
            for (int t = 0; t < INDEX_CLAUSES.length; t++) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String tableName = "jl" + t + (isWal ? "w" : "n");
                    createTableWithIndexedColumn(tableName, isWal, INDEX_CLAUSES[t]);
                    execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    links.set(0);
                    assertConversionMatchesOracle(tableName, isWal);
                    Assert.assertTrue("the index of a column with no top must be linked [" + INDEX_CLAUSES[t] + ']', links.get() > 0);
                }
            }
        });
    }

    /**
     * One indexed column with a top, or one the day predates, has no index the parquet file's row ids match, so the
     * job builds every index of the day from the parquet file and the swap links none.
     */
    @Test
    public void testConvertsAPlainDayRebuildingTheIndexesWhenAnIndexedColumnHasATop() throws Exception {
        final AtomicInteger links = new AtomicInteger();
        final FilesFacade linkCountingFf = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                if (isDayIndexFile(src, "s") || isDayIndexFile(src, "top_s") || isDayIndexFile(src, "absent_s")) {
                    links.incrementAndGet();
                }
                return super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(linkCountingFf, () -> {
            for (int t = 0; t < INDEX_CLAUSES.length; t++) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String tableName = "jt" + t + (isWal ? "w" : "n");
                    createTableWithIndexedColumnTops(tableName, isWal, INDEX_CLAUSES[t]);
                    execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    links.set(0);
                    assertConversionMatchesOracle(tableName, isWal);
                    Assert.assertEquals("no index may be linked [" + INDEX_CLAUSES[t] + ']', 0, links.get());
                    for (String filter : new String[]{
                            "top_s = 't1'", "top_s = 't2'", "top_s IS NULL", "absent_s = 'a1'", "absent_s IS NULL"
                    }) {
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                "SELECT * FROM " + tableName + "_oracle WHERE " + filter,
                                "SELECT * FROM " + tableName + " WHERE " + filter,
                                LOG
                        );
                    }
                }
            }
        });
    }

    /**
     * A sealed active day takes no more rows and, with no WAL LAG parked in it, holds exactly what {@code _txn} records,
     * so it converts like an older day. A storage policy seals the active day before it asks for the conversion, so that
     * every instance converts the same rows. The day keeps its seal: READ ONLY, the seal bit and the seal's seqTxn in its
     * {@code _pm}. Its native append columns close with the swap, and later rows go through O3: those aimed at the day
     * are dropped, and the next day's open a new partition.
     */
    @Test
    public void testConvertsASealedActiveDay() throws Exception {
        assertMemoryLeak(() -> {
            createTable("sa", true);
            final TableToken token = engine.verifyTableName("sa");
            final long sealSeqTxn;
            try (TableWriter writer = engine.getWriter(token, "seal")) {
                Assert.assertTrue(writer.removePartition(parse("2020-01-03T00:00:00.000000Z")));
                sealDay(writer);
                sealSeqTxn = writer.getTxWriter().getNativePartitionSeqTxn(0);
            }
            execute("CREATE TABLE sa_oracle AS (SELECT * FROM sa) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the day must be the active partition", 1, tx.getPartitionCount());
                Assert.assertTrue(tx.isLastPartitionRunFrozen(0));
            }

            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertTrue("the request must dispatch the conversion", job.run());
            }
            // The pooled writer that swapped the day in applies the next transaction too.
            engine.releaseAllReaders();
            assertSealedDayConverted(token, sealSeqTxn);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM sa_oracle", "SELECT * FROM sa", LOG);

            execute("INSERT INTO sa (i, ts) VALUES (-1, '2020-01-01T23:59:59.000000Z'), (-2, '2020-01-04T00:00:00.000000Z')");
            drainWalQueue();
            Assert.assertFalse("a row aimed at the sealed day must not suspend the table", engine.getTableSequencerAPI().isSuspended(token));
            execute("INSERT INTO sa_oracle (i, ts) VALUES (-2, '2020-01-04T00:00:00.000000Z')");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertSealedDayConverted(token, sealSeqTxn);
            assertConvertedMatchesOracle("sa");
        });
    }

    @Test
    public void testConvertsASplitDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            createTable("cs", true);
            insertBackfill("cs", "2020-01-01T22:00:07");
            assertFolders("cs", 2, false);
            assertConversion("cs", true);
        });
    }

    @Test
    public void testConvertsALaterSplitDayAroundANonWalOpenTransaction() throws Exception {
        // The swap commits the committed entries of the days before the converted one, too.
        assertConvertsASplitDayAroundANonWalOpenTransaction("cl", true, true);
    }

    @Test
    public void testConvertsALaterSplitDayAroundANonWalOpenTransactionThatRollsBack() throws Exception {
        // The rollback reloads the swap's _txn, so the conversion and every earlier day survive it.
        assertConvertsASplitDayAroundANonWalOpenTransaction("cr", true, false);
    }

    @Test
    public void testConvertsASplitDayAroundANonWalOpenTransaction() throws Exception {
        assertConvertsASplitDayAroundANonWalOpenTransaction("cn", false, true);
    }

    /**
     * A licensed active day, one a storage policy found idle, has taken no rows since its licence and parks no WAL LAG,
     * so it holds exactly what {@code _txn} records and converts like an older day. Unlike a sealed one it stays
     * writable: its native append columns close with the swap, and later rows aimed at the day merge into its parquet
     * folder through O3, at its end or inside it.
     */
    @Test
    public void testConvertsALicensedActiveDay() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createLicensedActiveDay("la", true);
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the day must be the active partition", 1, tx.getPartitionCount());
                Assert.assertFalse(tx.isLastPartitionRunFrozen(0));
                Assert.assertTrue(tx.isLastPartitionRunLicensed(0));
            }

            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertTrue("the request must dispatch the conversion", job.run());
            }
            // The pooled writer that swapped the day in applies the next transactions too.
            engine.releaseAllReaders();
            assertLicensedDayConverted(token);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM la_oracle", "SELECT * FROM la", LOG);

            final String rows = "(-1, '2020-01-01T23:59:59.000000Z'), (-2, '2020-01-01T05:00:00.500000Z')";
            execute("INSERT INTO la (i, ts) VALUES " + rows);
            drainWalQueue();
            execute("INSERT INTO la (i, ts) VALUES (-3, '2020-01-02T00:00:00.000000Z')");
            drainWalQueue();
            Assert.assertFalse("a row aimed at the day must not suspend the table", engine.getTableSequencerAPI().isSuspended(token));
            execute("INSERT INTO la_oracle (i, ts) VALUES " + rows + ", (-3, '2020-01-02T00:00:00.000000Z')");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertConvertedMatchesOracle("la");
            assertLicenceLapsed(token);
        });
    }

    /**
     * A licence covers every folder of the day: a run with an unlicensed folder is no licensed run. Once every folder is
     * licensed, the split active day converts into one parquet folder.
     */
    @Test
    public void testConvertsALicensedSplitActiveDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 50);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ls (i INT, s SYMBOL INDEX, late LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO ls SELECT x::INT, rnd_symbol('k1', 'k2', NULL), x, timestamp_sequence('2020-01-01', 10 * 1_000_000L)" +
                    " FROM long_sequence(4000)");
            drainWalQueue();
            execute("INSERT INTO ls SELECT x::INT + 70_000, rnd_symbol('k1', 'k2', NULL), x + 1_000_000," +
                    " timestamp_sequence('2020-01-01T11:06:07', 5 * 1_000_000L) FROM long_sequence(200)");
            drainWalQueue();
            assertFolders("ls", 2, false);
            execute("CREATE TABLE ls_oracle AS (SELECT * FROM ls) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken token = engine.verifyTableName("ls");
            try (TableWriter writer = engine.getWriter(token, "licence")) {
                writer.getTxWriter().setPartitionConversionLicensed(0, true);
                writer.bumpPartitionTableVersion();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertFalse("an unlicensed folder must leave the run unlicensed", reader.getTxFile().isLastPartitionRunLicensed(0));
            }
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertFalse("a partly licensed active day must not be converted", job.run());
            }

            try (TableWriter writer = engine.getWriter(token, "licence")) {
                licenseDay(writer);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertTrue("the request must dispatch the conversion", job.run());
            }
            engine.releaseAllReaders();
            assertFolders("ls", 1, false);
            assertLicensedDayConverted(token);
            // The swap counts the rows of the day's first folder as the last partition's now. No later write or
            // writer reopen recomputes the table's row count before this read, which an unfiltered count() takes.
            assertQuery("SELECT count() FROM ls")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            4200
                            """);

            // Deterministic, so the oracle takes the same rows.
            final String rows = "SELECT x::INT + 90_000, CASE WHEN x % 2 = 0 THEN 'k1' ELSE 'k2' END, x + 2_000_000," +
                    " timestamp_sequence('2020-01-01T05:00:03', 7 * 1_000_000L) FROM long_sequence(300)";
            execute("INSERT INTO ls " + rows);
            drainWalQueue();
            execute("INSERT INTO ls (i, ts) VALUES (-1, '2020-01-02T00:00:00.000000Z')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            execute("INSERT INTO ls_oracle " + rows);
            execute("INSERT INTO ls_oracle (i, ts) VALUES (-1, '2020-01-02T00:00:00.000000Z')");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertConvertedMatchesOracle("ls");
            assertLicenceLapsed(token);
        });
    }

    /**
     * A release that predates the conversion licence keeps the licence bit when it writes the day's rows, and publishes
     * its records without the marker of the active-partition stamp. A licence on such a record covers no rows: the day
     * does not convert, and the first commit of this release drops the licence for good, though it writes no row of
     * the day.
     */
    @Test
    public void testDeclinesALicensedActiveDayAnOlderReleaseWrote() throws Exception {
        assertMemoryLeak(() -> {
            createTable("lo", true);
            final TableToken token = engine.verifyTableName("lo");
            try (TableWriter writer = engine.getWriter(token, "licence")) {
                Assert.assertTrue(writer.removePartition(parse("2020-01-03T00:00:00.000000Z")));
                licenseDay(writer);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            TxnCorruptionUtils.unmarkLiveAreaActivePartitionStamp(engine, "lo");
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the day must be the active partition", 1, tx.getPartitionCount());
                Assert.assertFalse("a record an older release published carries no licence", tx.isPartitionConversionLicensed(0));
                Assert.assertFalse(tx.isLastPartitionRunLicensed(0));
            }
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertFalse("a licence an older release wrote through must not convert the day", job.run());
            }

            execute("INSERT INTO lo (i, ts) VALUES (-1, '2020-01-04T00:00:00.000000Z')");
            drainWalQueue();
            engine.releaseAllReaders();
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertNotEquals("this release must publish the record", Numbers.LONG_NULL, tx.getActivePartitionLastCommitMicros());
                Assert.assertFalse("the commit must drop the licence for good", tx.isPartitionConversionLicensed(tx.getPartitionIndex(DAY)));
            }
        });
    }

    /**
     * A licence lapses at a write of the day, but WAL LAG parks rows in its files before any write of them commits. A
     * licensed active day with LAG does not convert until the LAG is applied, which lapses the licence.
     */
    @Test
    public void testDeclinesALicensedActiveDayWithWalLag() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            final TableToken token = createTableWithDayInWalLag("ll");
            try (TableWriter writer = engine.getWriter(token, "licence")) {
                writer.getTxWriter().setPartitionConversionLicensed(0, true);
                writer.bumpPartitionTableVersion();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final long nameTxnBefore = dayNameTxn("ll");
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the day must be the active partition", 1, tx.getPartitionCount());
                Assert.assertTrue(tx.isPartitionConversionLicensed(0));
                Assert.assertEquals("the fourth transaction must be parked in LAG", 1, tx.getLagRowCount());
                Assert.assertFalse(tx.isLastPartitionRunLicensed(0));
            }

            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertFalse("a licensed active day with WAL LAG must not be converted", job.run());
            }
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertFalse("the day must stay native", reader.getTxFile().isPartitionParquet(0));
            }
            Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn("ll"));
            assertNoStagingDirectory(token);

            // The tests' default: no quota.
            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
            drainWalQueue();
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the LAG must be applied", 0, tx.getLagRowCount());
                Assert.assertFalse("applying the LAG must lapse the licence", tx.isPartitionConversionLicensed(0));
            }
            assertQuery("SELECT count() c, sum(i) s FROM ll")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            c\ts
                            5\t15
                            """);
        });
    }

    /**
     * WAL LAG parked in the active day sits in its files past the committed rows, where a copy built off a reader
     * snapshot never looks: even a sealed active day does not convert until the LAG is applied.
     */
    @Test
    public void testDeclinesASealedActiveDayWithWalLag() throws Exception {
        // A merge-append table takes no LAG at all, and the test default turns merge-append on.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            final TableToken token = createTableWithDayInWalLag("wl");
            try (TableWriter writer = engine.getWriter(token, "seal")) {
                writer.getTxWriter().setPartitionReadOnly(0, true);
                writer.bumpPartitionTableVersion();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final long nameTxnBefore = dayNameTxn("wl");
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the day must be the active partition", 1, tx.getPartitionCount());
                Assert.assertTrue(tx.isPartitionReadOnly(0));
                Assert.assertEquals("the fourth transaction must be parked in LAG", 1, tx.getLagRowCount());
                Assert.assertFalse(tx.isLastPartitionRunFrozen(0));
            }

            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertFalse("a sealed active day with WAL LAG must not be converted", job.run());
            }
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertFalse("the day must stay native", reader.getTxFile().isPartitionParquet(0));
            }
            Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn("wl"));
            assertNoStagingDirectory(token);
        });
    }

    /**
     * An in-place append keeps the name txn; only the swap's row-count check catches it.
     */
    @Test
    public void testDiscardsTheSwapWhenANonWalWriterAppendsToTheDayBetweenBuildAndSwap() throws Exception {
        assertMemoryLeak(() -> {
            createTable("na", false);
            assertFolders("na", 1, false);
            assertWriteBetweenBuildAndSwapIsKept("na", false, "2020-01-01T23:30:00.000000Z", 1, false);
        });
    }

    @Test
    public void testDiscardsTheSwapWhenAWalTransactionAppendsToTheDayBetweenBuildAndSwap() throws Exception {
        assertMemoryLeak(() -> {
            createTable("wa", true);
            assertFolders("wa", 1, false);
            assertWriteBetweenBuildAndSwapIsKept("wa", true, "2020-01-01T23:30:00.000000Z", 1, false);
        });
    }

    @Test
    public void testDiscardsTheSwapWhenAWalTransactionSplitsTheDayBetweenBuildAndSwap() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            createTable("ws", true);
            assertFolders("ws", 1, false);
            assertWriteBetweenBuildAndSwapIsKept("ws", true, "2020-01-01T22:00:07.000000Z", 2, false);
        });
    }

    @Test
    public void testDiscardsTheSwapWhenAWalTransactionTurnsTheDayCompositeBetweenBuildAndSwap() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        assertMemoryLeak(() -> {
            createTable("wc", true);
            assertFolders("wc", 1, false);
            assertWriteBetweenBuildAndSwapIsKept("wc", true, "2020-01-01T04:00:07.000000Z", 1, true);
        });
    }

    /**
     * The copy of a licensed active day misses nothing only while the licence holds. A WAL transaction that writes the
     * day between the build and the swap lapses it, and the swap declines: the day stays native, with every row, and
     * converts only once licensed again.
     */
    @Test
    public void testDiscardsTheSwapWhenAWalTransactionWritesALicensedActiveDayBetweenBuildAndSwap() throws Exception {
        assertMemoryLeak(() -> {
            createTable("lw", true);
            final TableToken token = engine.verifyTableName("lw");
            try (TableWriter writer = engine.getWriter(token, "licence")) {
                Assert.assertTrue(writer.removePartition(parse("2020-01-03T00:00:00.000000Z")));
                licenseDay(writer);
            }
            execute("CREATE TABLE lw_oracle AS (SELECT * FROM lw) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            final String from = "2020-01-01T23:30:00.000000Z";
            try (TableWriter ownerWriter = engine.getWriter(token, "owner")) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                runJobOnAnotherThread();
                commitLateRows(ownerWriter, from);
                Assert.assertFalse("the write must lapse the licence", ownerWriter.getTxWriter().isLastPartitionRunLicensed(0));
                ownerWriter.tick();
            }
            execute(lateRowsInsert("lw_oracle", from));
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertFalse("a stale swap must leave the day native", tx.isPartitionParquet(0));
                Assert.assertFalse("and without a licence", tx.isPartitionConversionLicensed(0));
            }
            assertNoStagingDirectory(token);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM lw_oracle", "SELECT * FROM lw", LOG);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertFalse("an unlicensed active day must not be converted", job.run());
            }

            try (TableWriter writer = engine.getWriter(token, "licence")) {
                licenseDay(writer);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertTrue("the request must dispatch the conversion", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertLicensedDayConverted(token);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM lw_oracle", "SELECT * FROM lw", LOG);
        });
    }

    /**
     * The copy of a sealed active day misses nothing only while the seal holds: once lifted, the day takes rows again.
     */
    @Test
    public void testDiscardsTheSwapWhenAnActiveDayIsUnsealedBetweenBuildAndSwap() throws Exception {
        assertMemoryLeak(() -> {
            createTable("su", true);
            final TableToken token = engine.verifyTableName("su");
            try (TableWriter writer = engine.getWriter(token, "seal")) {
                Assert.assertTrue(writer.removePartition(parse("2020-01-03T00:00:00.000000Z")));
                sealDay(writer);
            }
            execute("CREATE TABLE su_oracle AS (SELECT * FROM su) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final long nameTxnBefore = dayNameTxn("su");

            try (TableWriter ownerWriter = engine.getWriter(token, "owner")) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                runJobOnAnotherThread();
                ownerWriter.getTxWriter().setPartitionReadOnly(0, false);
                ownerWriter.bumpPartitionTableVersion();
                ownerWriter.tick();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            try (TableReader reader = engine.getReader(token)) {
                Assert.assertFalse("a stale swap must leave the day native", reader.getTxFile().isPartitionParquet(0));
            }
            Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn("su"));
            assertNoStagingDirectory(token);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM su_oracle", "SELECT * FROM su", LOG);
        });
    }

    /**
     * An apply run that stops on its time quota persists the WAL LAG it parked in the active day, past the committed
     * rows: the day keeps its row count, name txn and licence, and the run leaves the writer idle, so the conversion
     * swaps inline. Only the swap's licence check, which takes no LAG, keeps the copy from replacing those rows.
     */
    @Test
    public void testDiscardsTheSwapWhenAnApplyRunParksWalLagInALicensedActiveDayDuringTheBuild() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        final AtomicBoolean isApplyArmed = new AtomicBoolean(false);
        final AtomicInteger applyRunCount = new AtomicInteger();
        final FilesFacade parkingFf = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                final int result = super.mkdirs(path, mode);
                if (Utf8s.containsAscii(path, TableUtils.MERGING_DIR_MARKER) && isApplyArmed.compareAndSet(true, false)) {
                    // The conversion already holds its reader snapshot. One transaction per block: the fourth
                    // parks in LAG behind the pending fifth, and the zero quota stops the run there.
                    final TableToken token = engine.verifyTableName("lb");
                    engine.getTableSequencerAPI().getTxnTracker(token).getMemPressureControl().setMaxBlockRowCount(1);
                    try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                        walApplyJob.run();
                    }
                    applyRunCount.incrementAndGet();
                }
                return result;
            }
        };
        assertMemoryLeak(parkingFf, () -> {
            // Real clock: the apply job's time quota only trips when the clock moves between transactions.
            setCurrentMicros(-1);
            execute("CREATE TABLE lb (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO lb VALUES (1, '2020-01-01T00')");
            execute("INSERT INTO lb VALUES (2, '2020-01-01T01')");
            execute("INSERT INTO lb VALUES (3, '2020-01-01T02')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("lb");
            try (TableWriter writer = engine.getWriter(token, "licence")) {
                licenseDay(writer);
            }
            execute("INSERT INTO lb VALUES (4, '2020-01-01T03')");
            execute("INSERT INTO lb VALUES (5, '2020-01-01T02')");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final long nameTxnBefore = dayNameTxn("lb");

            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
            isApplyArmed.set(true);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                job.run();
            }
            // The tests' default: no quota.
            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
            Assert.assertEquals("the build must reach the LAG interleaving", 1, applyRunCount.get());
            engine.releaseAllReaders();
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertEquals("the fourth transaction must be parked in LAG", 1, tx.getLagRowCount());
                Assert.assertTrue("parking LAG must keep the licence", tx.isPartitionConversionLicensed(0));
                Assert.assertFalse("a stale swap must leave the day native", tx.isPartitionParquet(0));
            }
            Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn("lb"));
            assertNoStagingDirectory(token);

            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT i, ts FROM lb ORDER BY i")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            i\tts
                            1\t2020-01-01T00:00:00.000000Z
                            2\t2020-01-01T01:00:00.000000Z
                            3\t2020-01-01T02:00:00.000000Z
                            4\t2020-01-01T03:00:00.000000Z
                            5\t2020-01-01T02:00:00.000000Z
                            """);
        });
    }

    /**
     * An UPDATE of the indexed column rewrites its index under a new column name txn and keeps the day's name txn,
     * generation and row count. The swap has to decline on the column version: linking the live index next to the
     * pre-UPDATE parquet file would point its keys at the wrong rows.
     */
    @Test
    public void testDiscardsTheSwapWhenAnUpdateOfTheIndexedColumnCommitsDuringTheBuild() throws Exception {
        final AtomicBoolean isUpdateArmed = new AtomicBoolean(false);
        final AtomicInteger updateCount = new AtomicInteger();
        final FilesFacade updatingFf = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                final int result = super.mkdirs(path, mode);
                if (Utf8s.containsAscii(path, TableUtils.MERGING_DIR_MARKER) && isUpdateArmed.compareAndSet(true, false)) {
                    // The conversion already holds its reader snapshot.
                    try {
                        execute("UPDATE ju SET s = 'k3' WHERE ts IN '2020-01-01' AND s = 'k1'");
                        drainWalQueue();
                        updateCount.incrementAndGet();
                    } catch (Exception e) {
                        throw new AssertionError("UPDATE failed during the conversion build", e);
                    }
                }
                return result;
            }
        };
        assertMemoryLeak(updatingFf, () -> {
            createTable("ju", true);
            execute("CREATE TABLE ju_oracle AS (SELECT * FROM ju) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("UPDATE ju_oracle SET s = 'k3' WHERE ts IN '2020-01-01' AND s = 'k1'");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final TableToken token = engine.verifyTableName("ju");
            final long nameTxnBefore = dayNameTxn("ju");
            isUpdateArmed.set(true);
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                job.run();
            }
            Assert.assertEquals("the conversion must reach the UPDATE interleaving", 1, updateCount.get());
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            try (TableReader reader = engine.getReader("ju")) {
                final TxReader tx = reader.getTxFile();
                Assert.assertFalse("a stale swap must leave the day native", tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
            }
            Assert.assertEquals("the UPDATE must keep the day's name txn", nameTxnBefore, dayNameTxn("ju"));
            assertNoStagingDirectory(token);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ju_oracle", "SELECT * FROM ju", LOG);

            assertConversionMatchesOracle("ju", true);
            TestUtils.assertSqlCursors(
                    engine, sqlExecutionContext, "SELECT * FROM ju_oracle WHERE s = 'k3'", "SELECT * FROM ju WHERE s = 'k3'", LOG
            );
        });
    }

    /**
     * The conversion never touches the active logical partition, nor one already in parquet.
     */
    @Test
    public void testLeavesTheActiveAndAParquetDayAlone() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ca", true);
            final TableToken token = engine.verifyTableName("ca");
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, parse("2020-01-03T00:00:00.000000Z")));
                Assert.assertFalse("the active day must not be converted", job.run());
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertTrue(job.run());
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                Assert.assertFalse("a parquet day must not be converted again", job.run());
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertConverted("ca");
        });
    }

    /**
     * A swap that fails after its rename leaves the staged directory behind, holding index files hard-linked to the
     * live day's. The next O3 merge writes the day into that same directory name and must not rewrite the linked
     * files, which a reader of the live day still uses.
     */
    @Test
    public void testO3MergeAfterAFailedSwapKeepsTheLiveIndex() throws Exception {
        Assume.assumeFalse("a directory takes no fsync on Windows", Os.isWindows());
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean isDirOpenFailing = new AtomicBoolean();
        final FilesFacade dirOpenFailingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRONoCache(LPSZ name) {
                if (isDirOpenFailing.get() && isCalledFrom("fsyncConvertedPartitionDir")) {
                    isDirOpenFailing.set(false);
                    return -1;
                }
                return super.openRONoCache(name);
            }
        };
        assertMemoryLeak(dirOpenFailingFf, () -> {
            for (int t = 0; t < INDEX_CLAUSES.length; t++) {
                final String tableName = "fo" + t;
                createTableWithIndexedColumn(tableName, false, INDEX_CLAUSES[t]);
                final TableToken token = engine.verifyTableName(tableName);
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                isDirOpenFailing.set(true);
                try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                    Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                    job.run();
                }
                Assert.assertFalse("the swap's directory flush must have failed", isDirOpenFailing.get());
                // The writer stays open: a reopen would purge the left-behind directory.
                engine.releaseAllReaders();

                try (TableReader reader = engine.getReader(token)) {
                    final int partitionIndex = reader.getTxFile().getPartitionIndex(DAY);
                    Assert.assertFalse("a failed swap must leave the day native", reader.getTxFile().isPartitionParquet(partitionIndex));
                    final long rowCount = reader.openPartition(partitionIndex);
                    final int columnIndex = reader.getMetadata().getColumnIndex("s");
                    final int symbolKey = reader.getSymbolMapReader(columnIndex).keyOf("k1");
                    final MemoryCR symbolColumn = reader.getColumn(TableReader.getPrimaryColumnIndex(reader.getColumnBase(partitionIndex), columnIndex));
                    long expectedRows = 0;
                    for (long row = 0; row < rowCount; row++) {
                        if (symbolColumn.getInt(row * Integer.BYTES) == symbolKey) {
                            expectedRows++;
                        }
                    }

                    // An O3 row early in the day shifts every later row of the merged copy by one.
                    execute("INSERT INTO " + tableName + " (i, s, ts) VALUES (-1, 'k2', '2020-01-01T00:00:05.000000Z')");

                    long indexedRows = 0;
                    try (RowCursor rows = reader.getIndexReader(partitionIndex, columnIndex, IndexReader.DIR_FORWARD)
                            .getCursor(TableUtils.toIndexKey(symbolKey), 0, rowCount - 1)) {
                        while (rows.hasNext()) {
                            final long row = rows.next();
                            Assert.assertEquals("index row " + row + " of the live day [" + INDEX_CLAUSES[t] + ']', symbolKey, symbolColumn.getInt(row * Integer.BYTES));
                            indexedRows++;
                        }
                    }
                    Assert.assertEquals(INDEX_CLAUSES[t], expectedRows, indexedRows);
                }
                engine.releaseAllReaders();
                engine.releaseAllWriters();
            }
        });
    }

    @Test
    public void testRequestRebuildsAfterANonWalSwapRefusedForAnAddColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTable("rc", false);
            execute("CREATE TABLE rc_oracle AS (SELECT * FROM rc) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // ADD COLUMN moves the metadata version and leaves the day's name txn alone.
            assertNextRequestRebuildsAfterARefusedSwap("rc", writer -> writer.addColumn("extra", ColumnType.INT, AllowAllSecurityContext.INSTANCE), _ -> {
            });
            execute("ALTER TABLE rc_oracle ADD COLUMN extra INT");
            assertConvertedMatchesOracle("rc");
        });
    }

    @Test
    public void testRequestRebuildsAfterANonWalSwapRefusedForAnAppend() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ra", false);
            execute("CREATE TABLE ra_oracle AS (SELECT * FROM ra) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertNextRequestRebuildsAfterARefusedSwap("ra", writer -> commitLateRows(writer, "2020-01-01T23:30:00.000000Z"), _ -> {
            });
            execute(lateRowsInsert("ra_oracle", "2020-01-01T23:30:00.000000Z"));
            assertConvertedMatchesOracle("ra");
        });
    }

    /**
     * A new index type moves the metadata version, so the swap refuses to link the index files the build did not see.
     */
    @Test
    public void testRequestRebuildsAfterANonWalSwapRefusedForAnIndexTypeChange() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ri", false);
            execute("CREATE TABLE ri_oracle AS (SELECT * FROM ri) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertNextRequestRebuildsAfterARefusedSwap("ri", writer -> {
                writer.dropIndex("s");
                writer.addIndex("s", configuration.getIndexValueBlockSize(), IndexType.POSTING);
            }, _ -> {
            });
            assertConvertedMatchesOracle("ri");
            try (TableReader reader = engine.getReader("ri")) {
                final int columnIndex = reader.getMetadata().getColumnIndex("s");
                Assert.assertEquals("the day must carry the new index type", IndexType.POSTING, reader.getMetadata().getColumnIndexType(columnIndex));
            }
        });
    }

    /**
     * An O3 row in the day is the one open transaction the swap does not commit. The owner commits it later, with the
     * writer still held, and the next request rebuilds off a snapshot that holds it.
     */
    @Test
    public void testRequestRebuildsAfterANonWalSwapRefusedForAnO3RowInTheDay() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ro", false);
            execute("CREATE TABLE ro_oracle AS (SELECT * FROM ro) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertNextRequestRebuildsAfterARefusedSwap(
                    "ro",
                    writer -> {
                        final TableWriter.Row row = writer.newRow(parse("2020-01-01T23:59:00.000000Z"));
                        row.putInt(0, 99_999);
                        row.append();
                        Assert.assertTrue("the fixture must hold an O3 row in the day", writer.hasO3());
                    },
                    writer -> {
                        Assert.assertTrue("a refused swap must leave the transaction open", writer.inTransaction());
                        writer.commit();
                    }
            );
            execute("INSERT INTO ro_oracle (i, ts) VALUES (99_999, '2020-01-01T23:59:00.000000Z')");
            assertConvertedMatchesOracle("ro");
        });
    }

    @Test
    public void testRequestRebuildsAfterAWalSwapRefusedForAnAppend() throws Exception {
        assertMemoryLeak(() -> {
            createTable("rw", true);
            execute("CREATE TABLE rw_oracle AS (SELECT * FROM rw) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertNextRequestRebuildsAfterARefusedSwap("rw", writer -> commitLateRows(writer, "2020-01-01T23:30:00.000000Z"), _ -> {
            });
            execute(lateRowsInsert("rw_oracle", "2020-01-01T23:30:00.000000Z"));
            drainWalQueue();
            assertConvertedMatchesOracle("rw");
        });
    }

    /**
     * A seal moves nothing the swap re-checks: not the day's name txn, row count or column version. The swap reads the
     * seal bit instead, and the parquet file takes the seal's seqTxn rather than the stamp the build read.
     */
    @Test
    public void testSwapTakesTheStampOfASealAppliedBetweenBuildAndSwap() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ss", true);
            execute("CREATE TABLE ss_oracle AS (SELECT * FROM ss) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            final TableToken token = engine.verifyTableName("ss");
            final long buildSeqTxn;
            try (TableReader reader = engine.getReader(token)) {
                buildSeqTxn = reader.getTxFile().getNativePartitionSeqTxn(0);
            }

            final long sealSeqTxn;
            try (TableWriter ownerWriter = engine.getWriter(token, "owner")) {
                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                runJobOnAnotherThread();
                sealDay(ownerWriter);
                sealSeqTxn = ownerWriter.getTxWriter().getNativePartitionSeqTxn(0);
                Assert.assertNotEquals("the build must have read another stamp", buildSeqTxn, sealSeqTxn);
                ownerWriter.tick();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertSealedDayConverted(token, sealSeqTxn);
            assertConvertedMatchesOracle("ss");
        });
    }

    /**
     * An UPDATE compiled and sequenced while the licensed active day was native applies after the job converted the day.
     * This instance converted it on its own, outside the WAL order, so another instance may still hold the day native
     * and apply the UPDATE there: the UPDATE converts the day back to native and updates it, and the table does not
     * suspend.
     */
    @Test
    public void testUpdateAppliedAfterTheConversionOfALicensedActiveDayConvertsItBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createLicensedActiveDay("ua", true);
            execute("UPDATE ua" + UPDATE_DAY_TAIL);
            convertLicensedDay(token, DAY);
            drainWalQueue();
            execute("UPDATE ua_oracle" + UPDATE_DAY_TAIL);
            assertUpdatedAfterConvertingBack(token);
        });
    }

    /**
     * A compiled UPDATE, such as a prepared statement, does not check the table's partitions again when it runs. One
     * compiled while the licensed active day was native and run after the job converted the day converts it back to
     * native and updates it.
     */
    @Test
    public void testUpdateCompiledBeforeTheConversionOfALicensedActiveDayConvertsItBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createLicensedActiveDay("uc", true);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery update = compiler.compile("UPDATE uc" + UPDATE_DAY_TAIL, sqlExecutionContext);
                convertLicensedDay(token, DAY);
                try (OperationFuture future = update.execute(null)) {
                    future.await();
                }
            }
            drainWalQueue();
            execute("UPDATE uc_oracle" + UPDATE_DAY_TAIL);
            assertUpdatedAfterConvertingBack(token);
        });
    }

    /**
     * The UPDATE meets the converted licensed day after an older native day: it pre-scans read-only without rewriting
     * or rolling back the older day, converts the licensed day back to native and updates both days, from the random
     * seed it started from. Its twin, whose newest day this instance never converted, updates both days in one pass
     * from the same seed, and must reach the same values.
     */
    @Test
    public void testUpdateConvertingALicensedDayBackReplaysItsRandomSequence() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ur", true);
            execute("CREATE TABLE ur_twin AS (SELECT * FROM ur) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("ur");
            licenseNewestDay(token);
            // The seed the WAL records for each UPDATE.
            sqlExecutionContext.getRandom().reset(42, 1042);
            execute("UPDATE ur SET late = rnd_long(), d = rnd_double()");
            sqlExecutionContext.getRandom().reset(42, 1042);
            execute("UPDATE ur_twin SET late = rnd_long(), d = rnd_double()");
            convertLicensedDay(token, NEWEST_DAY);
            drainWalQueue();

            assertWalApplied(token);
            assertWalApplied(engine.verifyTableName("ur_twin"));
            assertDayNative(token, NEWEST_DAY);
            assertQuery("SELECT count() FROM ur WHERE late IS NULL")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            0
                            """);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ur_twin", "SELECT * FROM ur", LOG);
        });
    }

    /**
     * A write of the converted licensed active day lapses its licence, but this instance still converted the day on its
     * own, outside the WAL order. An UPDATE compiled before the conversion converts the day back to native when it
     * reaches it after the write, as under the licence, and the table does not suspend.
     */
    @Test
    public void testUpdateConvertsALicensedActiveDayBackAfterAWriteLapsedTheLicence() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createLicensedActiveDay("uw", true);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery update = compiler.compile("UPDATE uw" + UPDATE_DAY_TAIL, sqlExecutionContext);
                convertLicensedDay(token, DAY);
                execute(lateRowsInsert("uw", "2020-01-01T20:00:02"));
                drainWalQueue();
                try (TableReader reader = engine.getReader(token)) {
                    final TxReader tx = reader.getTxFile();
                    final int index = tx.getPartitionIndex(DAY);
                    Assert.assertTrue("the write must merge into the parquet copy", tx.isPartitionParquet(index));
                    Assert.assertFalse("the write must lapse the licence", tx.isPartitionConversionLicensed(index));
                }
                try (OperationFuture future = update.execute(null)) {
                    future.await();
                }
            }
            drainWalQueue();
            execute(lateRowsInsert("uw_oracle", "2020-01-01T20:00:02"));
            execute("UPDATE uw_oracle" + UPDATE_DAY_TAIL);
            assertUpdatedAfterConvertingBack(token);
        });
    }

    @Test
    public void testUpdateAcrossNativeAndParquetLeavesNoOrphanedFilesInNativePartition() throws Exception {
        assertMemoryLeak(() -> {
            createTable("uo_no_orphan", true);
            execute("INSERT INTO uo_no_orphan (i, s, ts) SELECT x::INT + 50_000 i, rnd_symbol('k1', 'k2', NULL) s," +
                    " timestamp_sequence('2019-12-31', 600 * 1_000_000L) ts FROM long_sequence(20)");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("uo_no_orphan");
            final long prevDay = parse("2019-12-31T00:00:00.000000Z");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery update = compiler.compile("UPDATE uo_no_orphan SET late = 999, d = 1.5", sqlExecutionContext);
                execute("ALTER TABLE uo_no_orphan CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
                drainWalQueue();
                try (OperationFuture future = update.execute(null)) {
                    future.await();
                }
            }
            drainWalQueue();
            assertWalApplied(token);
            assertDayNative(token, DAY);

            // Complete the durable epoch so save points no longer pin replaced versions, then release all
            // readers/writers and drain the column purge job; no Pass-1 version-T orphan files may remain
            // in the preceding native partition 2019-12-31.
            try (TableWriter writer = getWriter(token)) {
                writer.completeDurableEpochAfter("test column purge");
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                TestUtils.assertEventually(() -> {
                    purgeJob.run();
                    Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
                });
            }
            final long liveLateVersion;
            final long liveDVersion;
            final long nameTxn;
            try (TableReader reader = engine.getReader(token)) {
                final int prevIdx = reader.getTxFile().getPartitionIndex(prevDay);
                nameTxn = reader.getTxFile().getPartitionNameTxn(prevIdx);
                final int lateColIdx = reader.getMetadata().getColumnIndex("late");
                final int dColIdx = reader.getMetadata().getColumnIndex("d");
                liveLateVersion = reader.getColumnVersionReader().getColumnNameTxn(prevDay, lateColIdx);
                liveDVersion = reader.getColumnVersionReader().getColumnNameTxn(prevDay, dColIdx);
            }
            final String partDirName = nameTxn > -1 ? "2019-12-31." + nameTxn : "2019-12-31";
            final File partDir = new File(new File(root, token.getDirName()), partDirName);
            final String[] files = partDir.list();
            Assert.assertNotNull(files);
            final String expectedLate = liveLateVersion > -1 ? "late.d." + liveLateVersion : "late.d";
            final String expectedD = liveDVersion > -1 ? "d.d." + liveDVersion : "d.d";
            for (String f : files) {
                if (f.startsWith("late.d")) {
                    Assert.assertEquals("unexpected orphaned column file in preceding native partition", expectedLate, f);
                }
                if (f.startsWith("d.d")) {
                    Assert.assertEquals("unexpected orphaned column file in preceding native partition", expectedD, f);
                }
            }
        });
    }

    /**
     * An UPDATE compiled before two days turned parquet reaches them parquet when it applies, here after an ALTER TABLE
     * ... CONVERT PARTITION, which leaves no licence. It pre-scans read-only to collect both parquet days without
     * rewriting or rolling back the preceding native day, converts them back to native and updates every day, from the
     * random seed it started from. Its twin, whose days stayed native, updates them in one pass from the same seed,
     * and must reach the same values.
     */
    @Test
    public void testUpdateConvertsEveryParquetDayItReachesBack() throws Exception {
        assertMemoryLeak(() -> {
            createTable("ue", true);
            execute("INSERT INTO ue (i, s, ts) SELECT x::INT + 50_000 i, rnd_symbol('k1', 'k2', NULL) s," +
                    " timestamp_sequence('2019-12-31', 600 * 1_000_000L) ts FROM long_sequence(20)");
            drainWalQueue();
            execute("CREATE TABLE ue_twin AS (SELECT * FROM ue) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("ue");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery update = compiler.compile("UPDATE ue SET late = rnd_long(), d = rnd_double()", sqlExecutionContext);
                execute("ALTER TABLE ue CONVERT PARTITION TO PARQUET LIST '2020-01-01', '2020-01-03'");
                drainWalQueue();
                // The seed the WAL records for each UPDATE.
                sqlExecutionContext.getRandom().reset(42, 1042);
                try (OperationFuture future = update.execute(null)) {
                    future.await();
                }
            }
            sqlExecutionContext.getRandom().reset(42, 1042);
            execute("UPDATE ue_twin SET late = rnd_long(), d = rnd_double()");
            drainWalQueue();

            assertWalApplied(token);
            assertWalApplied(engine.verifyTableName("ue_twin"));
            assertDayNative(token, DAY);
            assertDayNative(token, NEWEST_DAY);
            assertQuery("SELECT count() FROM ue WHERE late IS NULL")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            0
                            """);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM ue_twin", "SELECT * FROM ue", LOG);
        });
    }

    /**
     * A table that left the WAL keeps the licences of its days. An UPDATE of such a table checks no partition when it
     * compiles, and converts the licensed active day back to native when it reaches it, instead of failing.
     */
    @Test
    public void testUpdateOfANonWalTableConvertsALicensedActiveDayBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createLicensedActiveDay("un", false);
            convertLicensedDay(token, DAY);
            execute("UPDATE un" + UPDATE_DAY_TAIL);
            execute("UPDATE un_oracle" + UPDATE_DAY_TAIL);
            assertDayNative(token, DAY);
            assertMatchesOracle("un");
        });
    }

    /**
     * An UPDATE that writes no row of the converted licensed day leaves the day as it is: parquet, and licensed.
     */
    @Test
    public void testUpdateOfAnOlderDayLeavesTheConvertedLicensedDayAlone() throws Exception {
        assertMemoryLeak(() -> {
            createTable("uo", true);
            execute("CREATE TABLE uo_oracle AS (SELECT * FROM uo) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken token = engine.verifyTableName("uo");
            licenseNewestDay(token);
            final String update = " SET late = -late, s = 'k2' WHERE ts < '2020-01-02'";
            execute("UPDATE uo" + update);
            convertLicensedDay(token, NEWEST_DAY);
            drainWalQueue();
            execute("UPDATE uo_oracle" + update);

            assertWalApplied(token);
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                final int index = tx.getPartitionIndex(NEWEST_DAY);
                Assert.assertTrue("the newest day must stay parquet", tx.isPartitionParquet(index));
                Assert.assertTrue("the newest day must keep its licence", tx.isPartitionConversionLicensed(index));
                Assert.assertFalse("the older day must stay native", tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
            }
            assertMatchesOracle("uo");
        });
    }

    /**
     * An instance converts the licensed active day while a write of the day and an UPDATE of it, sequenced while the day
     * was native, wait to be applied, as on a replica that applied the licence before it downloaded them. The write
     * lapses the licence of the parquet copy, and the UPDATE still converts the day back to native and updates it.
     */
    @Test
    public void testUpdateQueuedWithAWriteBehindTheConversionOfALicensedActiveDayConvertsItBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createLicensedActiveDay("uq", true);
            execute(lateRowsInsert("uq", "2020-01-01T20:00:02"));
            execute("UPDATE uq" + UPDATE_DAY_TAIL);
            convertLicensedDay(token, DAY);
            drainWalQueue();
            execute(lateRowsInsert("uq_oracle", "2020-01-01T20:00:02"));
            execute("UPDATE uq_oracle" + UPDATE_DAY_TAIL);
            assertUpdatedAfterConvertingBack(token);
        });
    }

    /**
     * The pass that reached a parquet day goes on checking the days the UPDATE reaches, so a later day that refuses the
     * UPDATE fails it before any day goes back to native: the converted day stays parquet and keeps its licence.
     */
    @Test
    public void testUpdateRefusedByALaterDayConvertsNoDayBack() throws Exception {
        assertMemoryLeak(() -> {
            createTable("uf", true);
            final TableToken token = engine.verifyTableName("uf");
            try (TableWriter writer = engine.getWriter(token, "licence")) {
                licenseDay(writer);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery update = compiler.compile("UPDATE uf SET late = 1", sqlExecutionContext);
                convertLicensedDay(token, DAY);
                try (TableWriter writer = engine.getWriter(token, "seal")) {
                    final TxWriter tx = writer.getTxWriter();
                    tx.setPartitionReadOnly(tx.getPartitionIndex(NEWEST_DAY), true);
                    writer.bumpPartitionTableVersion();
                }
                try (OperationFuture future = update.execute(null)) {
                    future.await();
                }
            }
            drainWalQueue();

            Assert.assertTrue("the refused UPDATE must suspend the table", engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertContains(engine.getTableSequencerAPI().getTxnTracker(token).getErrorMessage(), "cannot update read-only partition");
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                final int index = tx.getPartitionIndex(DAY);
                Assert.assertTrue("the day must stay parquet", tx.isPartitionParquet(index));
                Assert.assertTrue("the day must keep its licence", tx.isPartitionConversionLicensed(index));
            }
        });
    }

    /**
     * An UPDATE with a row-group-prunable non-timestamp filter that converts the table's last remaining parquet
     * partition back to native must complete its retry pass without tripping a partition-format out-of-date error,
     * keeping disk seqTxn aligned with the WAL sequencer for both WAL and non-WAL licensed tables.
     */
    @Test
    public void testUpdateWithRowGroupPrunableFilterConvertsLastParquetDayBack() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue(sqlExecutionContext.isParquetRowGroupPruningEnabled());

            // WAL table under default config: UPDATE sequenced before the licensed conversion lands,
            // then compiled and applied by WAL apply while the sole partition is parquet.
            final TableToken walToken = createLicensedActiveDay("up", true);
            execute("UPDATE up SET late = -late WHERE s = 'k1'");
            convertLicensedDay(walToken, DAY);
            drainWalQueue();
            execute("UPDATE up_oracle SET late = -late WHERE s = 'k1'");
            assertUpdatedAfterConvertingBack(walToken);
            try (TableReader reader = engine.getReader(walToken)) {
                Assert.assertEquals(
                        "on-disk seqTxn must match sequencer seqTxn",
                        engine.getTableSequencerAPI().getTxnTracker(walToken).getSeqTxn(),
                        reader.getTxFile().getSeqTxn()
                );
            }
            execute("INSERT INTO up (i, late, d, s, ts) VALUES (999, 999, 9.5, 'k1', '2020-01-01T23:59:00.000000Z')");
            drainWalQueue();
            execute("INSERT INTO up_oracle (i, late, d, s, ts) VALUES (999, 999, 9.5, 'k1', '2020-01-01T23:59:00.000000Z')");
            assertUpdatedAfterConvertingBack(walToken);

            // Non-WAL table with a licensed parquet partition.
            final TableToken nonWalToken = createLicensedActiveDay("upn", false);
            convertLicensedDay(nonWalToken, DAY);
            execute("UPDATE upn SET late = -late WHERE s = 'k1'");
            execute("UPDATE upn_oracle SET late = -late WHERE s = 'k1'");
            assertDayNative(nonWalToken, DAY);
            assertMatchesOracle("upn");
        });
    }

    private static void assertConverted(String tableName) {
        assertConverted(tableName, 0);
    }

    private static void assertConverted(String tableName, int expectedIndex) {
        try (TableReader reader = engine.getReader(tableName)) {
            final TxReader tx = reader.getTxFile();
            final int index = tx.getPartitionIndex(DAY);
            Assert.assertEquals("the day must be one folder", expectedIndex, index);
            Assert.assertTrue("the day must be parquet", tx.isPartitionParquet(index));
            Assert.assertFalse("the day must not be composite", tx.isPartitionComposite(index));
            Assert.assertNotEquals("the day must have no split left", DAY, tx.getLogicalPartitionTimestamp(tx.getPartitionTimestampByIndex(index + 1)));
            for (int c = 0, n = reader.getMetadata().getColumnCount(); c < n; c++) {
                Assert.assertEquals("every column top must be zero", 0, reader.getColumnVersionReader().getColumnTop(DAY, reader.getMetadata().getWriterIndex(c)));
            }
        }
    }

    private static void assertDayNative(TableToken token, long day) {
        try (TableReader reader = engine.getReader(token)) {
            final TxReader tx = reader.getTxFile();
            final int index = tx.getPartitionIndex(day);
            Assert.assertFalse("the update must convert the day back to native", tx.isPartitionParquet(index));
            Assert.assertFalse("the update must lapse the licence", tx.isPartitionConversionLicensed(index));
        }
    }

    private static void assertFolders(String tableName, int folderCount, boolean isComposite) {
        try (TableReader reader = engine.getReader(tableName)) {
            final TxReader tx = reader.getTxFile();
            int count = 0;
            boolean anyComposite = false;
            for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
                if (tx.getLogicalPartitionTimestamp(tx.getPartitionTimestampByIndex(i)) == DAY) {
                    count++;
                    anyComposite |= tx.isPartitionComposite(i);
                }
            }
            Assert.assertEquals("folders of 2020-01-01", folderCount, count);
            Assert.assertEquals("2020-01-01 composite", isComposite, anyComposite);
        }
    }

    private static void assertLicenceLapsed(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            final TxReader tx = reader.getTxFile();
            Assert.assertFalse("a write of the copy must lapse its licence", tx.isPartitionConversionLicensed(tx.getPartitionIndex(DAY)));
        }
    }

    private static void assertLicensedDayConverted(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            final TxReader tx = reader.getTxFile();
            final int index = tx.getPartitionIndex(DAY);
            Assert.assertTrue("the day must be parquet", tx.isPartitionParquet(index));
            Assert.assertFalse("the day must stay writable", tx.isPartitionReadOnly(index));
            Assert.assertFalse("the day must take no seal", tx.isPartitionSealStamped(index));
            Assert.assertTrue("the copy must keep the licence, as no row came since", tx.isPartitionConversionLicensed(index));
        }
    }

    private static void assertNoStagingDirectory(TableToken token) {
        try (Path path = new Path()) {
            final DirectUtf8StringZ name = new DirectUtf8StringZ();
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            ff.iterateDir(path.of(engine.getConfiguration().getDbRoot()).concat(token.getDirName()).$(), (pUtf8NameZ, _) -> {
                final String entry = name.of(pUtf8NameZ).toString();
                Assert.assertFalse("a declined swap must remove its staging directory: " + entry, entry.contains(TableUtils.MERGING_DIR_MARKER));
            });
        }
    }

    private static void assertSealedDayConverted(TableToken token, long sealSeqTxn) {
        try (TableReader reader = engine.getReader(token)) {
            final TxReader tx = reader.getTxFile();
            final int index = tx.getPartitionIndex(DAY);
            Assert.assertTrue("the day must be parquet", tx.isPartitionParquet(index));
            Assert.assertTrue("the day must stay READ ONLY", tx.isPartitionReadOnly(index));
            Assert.assertTrue("the day must keep the seal bit", tx.isPartitionSealStamped(index));
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(token);
                TableUtils.setPathForParquetPartitionMetadata(path, tx.getTimestampType(), PartitionBy.DAY, DAY, tx.getPartitionNameTxn(index));
                Assert.assertEquals(
                        "the parquet file must take the seal's seqTxn",
                        sealSeqTxn,
                        TestUtils.readSeqTxnForVersion(configuration.getFilesFacade(), path.$(), tx.getPartitionParquetFileSize(index))
                );
            }
        }
    }

    // The WAL applied every transaction of the table, without suspending it.
    private static void assertWalApplied(TableToken token) {
        Assert.assertFalse("the table must not be suspended", engine.getTableSequencerAPI().isSuspended(token));
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals("seqTxn", engine.getTableSequencerAPI().lastTxn(token), reader.getSeqTxn());
        }
    }

    // Requests a parquet conversion of the licensed day and runs the job, which converts it at once.
    private static void convertLicensedDay(TableToken token, long day) {
        engine.releaseAllReaders();
        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, day));
            Assert.assertTrue("the request must dispatch the conversion", job.run());
        }
        engine.releaseAllReaders();
        try (TableReader reader = engine.getReader(token)) {
            final TxReader tx = reader.getTxFile();
            final int index = tx.getPartitionIndex(day);
            Assert.assertTrue("the day must be parquet", tx.isPartitionParquet(index));
            Assert.assertTrue("the copy must keep the licence", tx.isPartitionConversionLicensed(index));
        }
    }

    private static int countDayDirectories(TableToken token) {
        final int[] count = new int[1];
        try (Path path = new Path()) {
            final DirectUtf8StringZ name = new DirectUtf8StringZ();
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            ff.iterateDir(path.of(engine.getConfiguration().getDbRoot()).concat(token.getDirName()).$(), (pUtf8NameZ, _) -> {
                if (name.of(pUtf8NameZ).toString().startsWith("2020-01-01")) {
                    count[0]++;
                }
            });
        }
        return count[0];
    }

    private static long dayNameTxn(String tableName) {
        try (TableReader reader = engine.getReader(tableName)) {
            final TxReader tx = reader.getTxFile();
            return tx.getPartitionNameTxn(tx.getPartitionIndex(DAY));
        }
    }

    private static boolean isCalledFrom(String methodName) {
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (methodName.equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDayIndexFile(LPSZ file, String columnName) {
        final String filePath = Utf8s.stringFromUtf8Bytes(file);
        final int nameLo = filePath.lastIndexOf(Files.SEPARATOR) + 1;
        final String fileName = filePath.substring(nameLo);
        return filePath.substring(0, nameLo).contains(Files.SEPARATOR + "2020-01-01")
                && fileName.startsWith(columnName + '.')
                && !fileName.equals(columnName + ".d");
    }

    /**
     * Deterministic, so {@link #commitLateRows} can write the same rows without SQL.
     */
    private static String lateRowsInsert(String tableName, String from) {
        return "INSERT INTO " + tableName + " (i, s, late, ts) SELECT x::INT + 80_000, CASE WHEN x % 2 = 0 THEN 'k1' ELSE 'k2' END," +
                " x + 2_000_000, timestamp_sequence('" + from + "', 5 * 1_000_000L) FROM long_sequence(" + LATE_ROWS + ")";
    }

    /**
     * Licenses every folder of 2020-01-01 for TO PARQUET in one commit, as a storage policy's licence does.
     */
    private static void licenseDay(TableWriter writer) {
        final TxWriter tx = writer.getTxWriter();
        for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
            if (tx.getLogicalPartitionTimestamp(tx.getPartitionTimestampByIndex(i)) == DAY) {
                tx.setPartitionConversionLicensed(i, true);
            }
        }
        writer.bumpPartitionTableVersion();
    }

    // What a storage policy's PARTITION_CONVERSION_LICENCE leaves on the newest day of createTable().
    private static void licenseNewestDay(TableToken token) {
        try (TableWriter writer = engine.getWriter(token, "licence")) {
            final TxWriter tx = writer.getTxWriter();
            final int index = tx.getPartitionIndex(NEWEST_DAY);
            Assert.assertEquals("fixture: 2020-01-03 must be the newest day", tx.getPartitionCount() - 1, index);
            tx.setPartitionConversionLicensed(index, true);
            writer.bumpPartitionTableVersion();
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
    }

    private static long parse(String timestamp) {
        try {
            return MicrosFormatUtils.parseTimestamp(timestamp);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void runJobOnAnotherThread() throws InterruptedException {
        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
            runJobOnAnotherThread(job);
        }
    }

    /**
     * Runs {@code job} on a thread that holds no writer, so a writer the test holds is busy to it.
     */
    private static void runJobOnAnotherThread(PartitionCompactionScanJob job) throws InterruptedException {
        final Throwable[] failure = new Throwable[1];
        final Thread thread = new Thread(() -> {
            try {
                job.run();
            } catch (Throwable e) {
                failure[0] = e;
            } finally {
                Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                Path.clearThreadLocals();
            }
        });
        thread.start();
        thread.join();
        if (failure[0] != null) {
            throw new AssertionError("the job failed on its own thread", failure[0]);
        }
    }

    /**
     * Seals 2020-01-01 as an exact storage-policy seal at the table's seqTxn does: the seal's seqTxn as the day's stamp,
     * the seal bit and READ ONLY, in one commit.
     */
    private static void sealDay(TableWriter writer) {
        final TxWriter tx = writer.getTxWriter();
        final int partitionIndex = tx.getPartitionIndex(DAY);
        final long sealSeqTxn = tx.getSeqTxn();
        Assert.assertNotEquals("the seal must move the day's stamp", sealSeqTxn, tx.getNativePartitionSeqTxn(partitionIndex));
        Assert.assertTrue(tx.setPartitionSeqTxn(partitionIndex, sealSeqTxn));
        tx.setPartitionSealStamped(partitionIndex, true);
        tx.setPartitionReadOnly(partitionIndex, true);
        writer.bumpPartitionTableVersion();
    }

    private static long tableTxn(String tableName) {
        try (TableReader reader = engine.getReader(tableName)) {
            return reader.getTxn();
        }
    }

    private void assertAlterConversion(String tableName, boolean isWal) throws Exception {
        execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        assertAlterConversionMatchesOracle(tableName, isWal, "");
    }

    private void assertAlterConversionMatchesOracle(String tableName, boolean isWal, String withClause) throws Exception {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        final TableToken token = engine.verifyTableName(tableName);
        Assert.assertEquals(isWal, token.isWal());
        final long txnBefore = tableTxn(tableName);
        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET LIST '2020-01-01'" + withClause);
        drainWalQueue();
        Assert.assertEquals("the conversion must commit once, with no fold first", txnBefore + 1, tableTxn(tableName));
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        assertConvertedMatchesOracle(tableName);
    }

    private void assertConvertsASplitDayAroundANonWalOpenTransaction(String tableName, boolean hasEarlierDay, boolean isCommit) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            createTable(tableName, true);
            insertBackfill(tableName, "2020-01-01T22:00:07");
            if (hasEarlierDay) {
                execute("INSERT INTO " + tableName + " (i, s, ts) SELECT x::INT + 50_000 i, rnd_symbol('k1', 'k2', NULL) s," +
                        " timestamp_sequence('2019-12-31', 600 * 1_000_000L) ts FROM long_sequence(20)");
                drainWalQueue();
            }
            execute("ALTER TABLE " + tableName + " SET TYPE BYPASS WAL");
            engine.releaseInactive();
            engine.load();
            final TableToken token = engine.verifyTableName(tableName);
            Assert.assertFalse(token.isWal());
            assertFolders(tableName, 2, false);
            final int dayIndex = hasEarlierDay ? 1 : 0;
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(dayIndex, reader.getTxFile().getPartitionIndex(DAY));
            }
            execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            try (TableWriter ownerWriter = engine.getWriter(token, "owner")) {
                final TableWriter.Row row = ownerWriter.newRow(parse("2020-01-03T05:00:00.000000Z"));
                row.putInt(0, 99_999);
                row.append();
                Assert.assertTrue(ownerWriter.inTransaction());

                Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                runJobOnAnotherThread();
                ownerWriter.tick();
                Assert.assertTrue("the swap must leave the transaction open", ownerWriter.inTransaction());
                assertConverted(tableName, dayIndex);
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM " + tableName + "_oracle", "SELECT * FROM " + tableName, LOG);
                if (isCommit) {
                    ownerWriter.commit();
                } else {
                    ownerWriter.rollback();
                }
            }
            if (isCommit) {
                execute("INSERT INTO " + tableName + "_oracle (i, ts) VALUES (99_999, '2020-01-03T05:00:00.000000Z')");
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertConverted(tableName, dayIndex);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "SELECT * FROM " + tableName + "_oracle", "SELECT * FROM " + tableName, LOG);
        });
    }

    private void assertConversion(String tableName, boolean isWal) throws Exception {
        execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        assertConversionMatchesOracle(tableName, isWal);
    }

    private void assertConversionMatchesOracle(String tableName, boolean isWal) throws Exception {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        final TableToken token = engine.verifyTableName(tableName);
        Assert.assertEquals(isWal, token.isWal());
        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
            Assert.assertTrue("the request must dispatch the conversion", job.run());
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        assertConvertedMatchesOracle(tableName);
    }

    private void assertConvertedMatchesOracle(String tableName) throws Exception {
        assertConverted(tableName);
        assertMatchesOracle(tableName);
    }

    private void assertMatchesOracle(String tableName) throws Exception {
        TestUtils.assertSqlCursors(
                engine, sqlExecutionContext, "SELECT * FROM " + tableName + "_oracle", "SELECT * FROM " + tableName, LOG
        );
        for (String filter : new String[]{"s = 'k1'", "s = 'k2'", "s IS NULL", "s IN ('k1', 'k2')"}) {
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "SELECT * FROM " + tableName + "_oracle WHERE " + filter,
                    "SELECT * FROM " + tableName + " WHERE " + filter,
                    LOG
            );
        }
    }

    /**
     * Queues a conversion on a held writer and lets {@code beforeSwap} make it stale; the tick refuses it, without
     * moving the day's name txn. Then {@code afterRefusal} runs and the same job takes a second request: the refused
     * command must have released its in-flight record, so the request rebuilds and its swap lands, with the writer
     * still held and no wait for the in-flight timeout.
     */
    private void assertNextRequestRebuildsAfterARefusedSwap(
            String tableName,
            WriterAction beforeSwap,
            WriterAction afterRefusal
    ) throws Exception {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        final TableToken token = engine.verifyTableName(tableName);
        final long nameTxnBefore = dayNameTxn(tableName);
        try (
                PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine);
                TableWriter ownerWriter = engine.getWriter(token, "owner")
        ) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
            runJobOnAnotherThread(job);
            Assert.assertEquals("the busy writer must have been handed a queued swap", 1, job.getPendingSwapMemoSize());
            beforeSwap.run(ownerWriter);
            ownerWriter.tick();
            try (TableReader reader = engine.getReader(token)) {
                final TxReader tx = reader.getTxFile();
                Assert.assertFalse("the stale swap must be refused", tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
            }
            Assert.assertEquals("the refusal must leave the day's name txn alone", nameTxnBefore, dayNameTxn(tableName));
            assertNoStagingDirectory(token);
            afterRefusal.run(ownerWriter);

            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
            runJobOnAnotherThread(job);
            ownerWriter.tick();
            assertConverted(tableName);
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
    }

    // The UPDATE converted the licensed active day back to native and updated it, as the oracle was updated.
    private void assertUpdatedAfterConvertingBack(TableToken token) throws Exception {
        assertWalApplied(token);
        assertDayNative(token, DAY);
        assertMatchesOracle(token.getTableName());
    }

    /**
     * Builds the conversion while holding the writer, commits late rows, then ticks the swap - the order the WAL apply
     * loop runs a swap queued mid-batch in. The swap must decline and leave the day native with every row.
     */
    private void assertWriteBetweenBuildAndSwapIsKept(
            String tableName,
            boolean isWal,
            String from,
            int folderCount,
            boolean isComposite
    ) throws Exception {
        execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        final TableToken token = engine.verifyTableName(tableName);
        Assert.assertEquals(isWal, token.isWal());
        final long nameTxnBefore = dayNameTxn(tableName);

        try (TableWriter ownerWriter = engine.getWriter(token, "owner")) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
            runJobOnAnotherThread();
            commitLateRows(ownerWriter, from);
            Assert.assertFalse(ownerWriter.inTransaction());
            ownerWriter.tick();
        }
        execute(lateRowsInsert(tableName + "_oracle", from));
        engine.releaseAllReaders();
        engine.releaseAllWriters();

        assertFolders(tableName, folderCount, isComposite);
        try (TableReader reader = engine.getReader(tableName)) {
            final TxReader tx = reader.getTxFile();
            Assert.assertFalse("a declined swap must leave the day native", tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
        }
        // Every write here leaves the folder's name txn alone, so the swap's name txn check cannot be what declined it.
        Assert.assertEquals("the day's name txn", nameTxnBefore, dayNameTxn(tableName));
        assertNoStagingDirectory(token);
        TestUtils.assertSqlCursors(
                engine, sqlExecutionContext, "SELECT * FROM " + tableName + "_oracle", "SELECT * FROM " + tableName, LOG
        );
        assertConversionMatchesOracle(tableName, isWal);
    }

    /**
     * For WAL, applies the transaction on the held writer the way {@code ApplyWal2TableJob} does.
     */
    private void commitLateRows(TableWriter ownerWriter, String from) throws Exception {
        final TableToken token = ownerWriter.getTableToken();
        if (!token.isWal()) {
            final long fromTs = parse(from);
            for (int k = 1; k <= LATE_ROWS; k++) {
                final TableWriter.Row row = ownerWriter.newRow(fromTs + (k - 1) * 5_000_000L);
                row.putInt(0, 80_000 + k);
                row.putSym(1, k % 2 == 0 ? "k1" : "k2");
                row.putLong(7, 2_000_000 + k);
                row.append();
            }
            ownerWriter.commit();
            return;
        }
        execute(lateRowsInsert(token.getTableName(), from));
        final long seqTxn = ownerWriter.getAppliedSeqTxn() + 1;
        try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, ownerWriter.getAppliedSeqTxn())) {
            ownerWriter.readWalTxnDetails(cursor);
        }
        final WalTxnDetails details = ownerWriter.getWalTnxDetails();
        try (Path walPath = new Path()) {
            walPath.of(configuration.getDbRoot()).concat(token).slash()
                    .putAscii(WalUtils.WAL_NAME_BASE).put(details.getWalId(seqTxn)).slash().put(details.getSegmentId(seqTxn));
            ownerWriter.commitWalInsertTransactions(walPath, seqTxn, TableWriterPressureControl.EMPTY, 0);
        }
        Assert.assertEquals("the late rows must be applied before the swap runs", seqTxn, ownerWriter.getAppliedSeqTxn());
    }

    /**
     * {@link #createTable} without its 2020-01-03, so that 2020-01-01 is the active day, licensed, and an oracle of it.
     */
    private TableToken createLicensedActiveDay(String tableName, boolean isWal) throws Exception {
        createTable(tableName, isWal);
        final TableToken token = engine.verifyTableName(tableName);
        try (TableWriter writer = engine.getWriter(token, "licence")) {
            Assert.assertTrue(writer.removePartition(NEWEST_DAY));
            licenseDay(writer);
        }
        execute("CREATE TABLE " + tableName + "_oracle AS (SELECT * FROM " + tableName + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        return token;
    }

    /**
     * 2020-01-01 with 5760 rows, a column top, every column kind the frames slice, and an active 2020-01-03.
     */
    private void createTable(String tableName, boolean isWal) throws Exception {
        execute("CREATE TABLE " + tableName + " (i INT, s SYMBOL INDEX, v VARCHAR, str STRING, d DOUBLE, arr DOUBLE[], ts TIMESTAMP)" +
                " TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO " + tableName + " SELECT x::INT i, rnd_symbol('k1', 'k2', NULL) s," +
                " rnd_varchar(1, 40, 1) v, rnd_str(1, 30, 1) str, rnd_double(2) d, rnd_double_array(1, 1) arr," +
                " timestamp_sequence('2020-01-01', 10 * 1_000_000L) ts FROM long_sequence(4000)");
        drainWalQueue();
        execute("ALTER TABLE " + tableName + " ADD COLUMN late LONG");
        drainWalQueue();
        execute("INSERT INTO " + tableName + " SELECT x::INT + 10_000 i, rnd_symbol('k1', 'k2', NULL) s," +
                " rnd_varchar(1, 40, 1) v, rnd_str(1, 30, 1) str, rnd_double(2) d, rnd_double_array(1, 1) arr," +
                " timestamp_sequence('2020-01-01T11:06:40', 25 * 1_000_000L) ts, x late FROM long_sequence(1760)");
        drainWalQueue();
        execute("INSERT INTO " + tableName + " (i, ts) SELECT x::INT + 90_000 i, timestamp_sequence('2020-01-03', 60 * 1_000_000L) ts" +
                " FROM long_sequence(50)");
        drainWalQueue();
    }

    /**
     * One indexed symbol, {@code s}, with no top in 2020-01-01, and an active 2020-01-03.
     */
    private void createTableWithIndexedColumn(String tableName, boolean isWal, String indexClause) throws Exception {
        execute("CREATE TABLE " + tableName + " (i INT, s SYMBOL " + indexClause + ", v VARCHAR, ts TIMESTAMP)" +
                " TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO " + tableName + " SELECT x::INT i, rnd_symbol('k1', 'k2', NULL) s, rnd_varchar(1, 40, 1) v," +
                " timestamp_sequence('2020-01-01', 10 * 1_000_000L) ts FROM long_sequence(4000)");
        execute("INSERT INTO " + tableName + " (i, ts) SELECT x::INT + 90_000 i, timestamp_sequence('2020-01-03', 60 * 1_000_000L) ts" +
                " FROM long_sequence(50)");
        drainWalQueue();
    }

    /**
     * Indexed symbols: {@code s} has no top, {@code top_s} a top in 2020-01-01, {@code absent_s} postdates 2020-01-01.
     */
    private void createTableWithIndexedColumnTops(String tableName, boolean isWal, String indexClause) throws Exception {
        execute("CREATE TABLE " + tableName + " (i INT, s SYMBOL " + indexClause + ", v VARCHAR, ts TIMESTAMP)" +
                " TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO " + tableName + " SELECT x::INT i, rnd_symbol('k1', 'k2', NULL) s, rnd_varchar(1, 40, 1) v," +
                " timestamp_sequence('2020-01-01', 10 * 1_000_000L) ts FROM long_sequence(4000)");
        drainWalQueue();
        final String addedIndexClause = indexClause.contains("INCLUDE") ? "INDEX TYPE POSTING" : indexClause;
        execute("ALTER TABLE " + tableName + " ADD COLUMN top_s SYMBOL " + addedIndexClause);
        drainWalQueue();
        execute("INSERT INTO " + tableName + " SELECT x::INT + 10_000 i, rnd_symbol('k1', 'k2', NULL) s, rnd_varchar(1, 40, 1) v," +
                " timestamp_sequence('2020-01-01T11:06:40', 25 * 1_000_000L) ts, rnd_symbol('t1', 't2', NULL) top_s" +
                " FROM long_sequence(1760)");
        drainWalQueue();
        execute("INSERT INTO " + tableName + " (i, ts) SELECT x::INT + 90_000 i, timestamp_sequence('2020-01-03', 60 * 1_000_000L) ts" +
                " FROM long_sequence(50)");
        drainWalQueue();
        execute("ALTER TABLE " + tableName + " ADD COLUMN absent_s SYMBOL " + addedIndexClause);
        drainWalQueue();
        execute("INSERT INTO " + tableName + " (i, ts, absent_s) SELECT x::INT + 95_000 i," +
                " timestamp_sequence('2020-01-03T01:00', 60 * 1_000_000L) ts, rnd_symbol('a1', 'a2', NULL) absent_s" +
                " FROM long_sequence(50)");
        drainWalQueue();
    }

    private void insertBackfill(String tableName, String from) throws Exception {
        execute("INSERT INTO " + tableName + " SELECT x::INT + 70_000 i, rnd_symbol('k1', 'k2', NULL) s," +
                " rnd_varchar(1, 40, 1) v, rnd_str(1, 30, 1) str, rnd_double(2) d, rnd_double_array(1, 1) arr," +
                " timestamp_sequence('" + from + "', 5 * 1_000_000L) ts, x + 1_000_000 late FROM long_sequence(200)");
        drainWalQueue();
    }

    @FunctionalInterface
    private interface WriterAction {
        void run(TableWriter writer) throws Exception;
    }
}
