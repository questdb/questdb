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

package io.questdb.test.cairo.covering;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A column has rows in a partition only when the partition's column version gives it a top inside the partition. A
 * column added after the partition was written has no top there (-1). A column that ATTACH PARTITION or DROP PARTITION
 * of the newest partition recorded there has a top equal to the row count. Neither needs a file in the partition, and
 * every row reads as NULL.
 */
public class ColumnWithoutRowsInPartitionTest extends AbstractCairoTest {
    private static final String OLD_DAY = "2022-02-25";

    @Test
    public void testDropIndexOfColumnBackdatedByDropPartition() throws Exception {
        testDropIndexOfColumnBackdatedByDropPartition(false);
    }

    @Test
    public void testDropIndexOfColumnBackdatedByDropPartitionMergeAppend() throws Exception {
        // with merge-append on, the partition left newest by DROP PARTITION stays closed, so nothing creates the column's file there
        testDropIndexOfColumnBackdatedByDropPartition(true);
    }

    @Test
    public void testCoveredDataFileEmptyWhenColumnsWereMappedIsRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00', 'a')");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN arr DOUBLE[]");
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (v, arr)");
            // a short VARCHAR and a NULL array write no data bytes: both data files are still empty at this commit
            execute("INSERT INTO t VALUES ('2024-01-01T01:00:00', 'a', 'short', NULL)");
            execute("INSERT INTO t VALUES ('2024-01-01T02:00:00', 'a', 'a longer value', ARRAY[1.0, 2.0])");
            assertCoveredRows("SELECT ts, v, arr FROM t WHERE sym = 'a'", """
                    ts\tv\tarr
                    2024-01-01T00:00:00.000000Z\t\tnull
                    2024-01-01T01:00:00.000000Z\tshort\tnull
                    2024-01-01T02:00:00.000000Z\ta longer value\t[1.0,2.0]
                    """);
        });
    }

    @Test
    public void testDropIndexRemovesItsLinksWhenItFailsAfterSkippingNewestPartition() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        final AtomicBoolean isLinkFailing = new AtomicBoolean();
        final String sidecarName = Files.SEPARATOR + "sym.pc";
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                // the newest partition fails after DROP INDEX skipped its .d link: the column has no file there
                return isLinkFailing.get() && Utf8s.containsAscii(src, OLD_DAY) && Utf8s.containsAscii(src, sidecarName)
                        ? -1 : super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(ff, () -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t ADD COLUMN s2 SYMBOL");
            // a partition older than the column, which gets rows of it
            execute("INSERT INTO t VALUES ('2022-02-24T01:00:00.000000Z', 'a', 0, 'x')");
            execute("ALTER TABLE t ALTER COLUMN s2 ADD INDEX");
            execute("ALTER TABLE t DROP PARTITION LIST '2022-02-26'");
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (s2)");
            drainWalQueue();
            Assert.assertEquals("precondition: DROP PARTITION must record the column at the row count", 2, columnTop(token, "s2"));
            final String files = partitionFiles(token, "20");

            isLinkFailing.set(true);
            try {
                execute("ALTER TABLE t ALTER COLUMN s2 DROP INDEX");
                drainWalQueue();
            } finally {
                isLinkFailing.set(false);
            }
            assertQuery("SELECT suspended FROM wal_tables() WHERE name = 't'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\ntrue\n");
            Assert.assertEquals(files, partitionFiles(token, "20"));
        });
    }

    @Test
    public void testDropIndexRemovesItsLinksWhenNewestPartitionFails() throws Exception {
        final AtomicBoolean isLinkFailing = new AtomicBoolean();
        final String sidecarName = Files.SEPARATOR + "s3.pc";
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                // the last link of DROP INDEX: every partition's .d and the newest partition's sym sidecar are linked
                return isLinkFailing.get() && Utf8s.containsAscii(src, "2022-02-26") && Utf8s.containsAscii(src, sidecarName)
                        ? -1 : super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, s2 SYMBOL INDEX, s3 SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                        ('2022-02-25T01:00:00.000000Z', 'a', 'x', 'k'),
                        ('2022-02-26T01:00:00.000000Z', 'a', 'y', 'k')
                    """);
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (s2)");
            execute("ALTER TABLE t ALTER COLUMN s3 ADD INDEX TYPE POSTING INCLUDE (s2)");
            final TableToken token = engine.verifyTableName("t");
            final String oldDayFiles = partitionFiles(token, OLD_DAY);
            final String newDayFiles = partitionFiles(token, "2022-02-26");

            isLinkFailing.set(true);
            try {
                execute("ALTER TABLE t ALTER COLUMN s2 DROP INDEX");
                Assert.fail("the sidecar link must fail");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not create hard link");
            } finally {
                isLinkFailing.set(false);
            }
            Assert.assertEquals(oldDayFiles, partitionFiles(token, OLD_DAY));
            // Windows cannot remove a link while the writer holds the newest partition's files open
            if (!Os.isWindows()) {
                Assert.assertEquals(newDayFiles, partitionFiles(token, "2022-02-26"));
            }
        });
    }

    @Test
    public void testDropIndexOfColumnMissingInAttachedPartition() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t DETACH PARTITION LIST '" + OLD_DAY + "'");
            execute("ALTER TABLE t ADD COLUMN s2 SYMBOL");
            execute("ALTER TABLE t ALTER COLUMN s2 ADD INDEX");
            drainWalQueue();
            attachOldDay(token);
            assertColumnHasNoFile(token, "s2", 2);

            execute("ALTER TABLE t ALTER COLUMN s2 DROP INDEX");
            drainWalQueue();

            assertNotSuspended();
            assertQuery("SELECT ts, sym, v, s2 FROM t WHERE s2 IS NULL")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tv\ts2
                            2022-02-25T01:00:00.000000Z\ta\t1\t
                            2022-02-25T10:00:00.000000Z\tb\t2\t
                            2022-02-26T01:00:00.000000Z\ta\t3\t
                            """);
        });
    }

    @Test
    public void testEmptyReplaceRangeInPartitionThatPredatesCoveredColumn() throws Exception {
        // merge-append publishes the covering index on its own path; production has it off
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t ADD COLUMN var_top VARCHAR");
            // VARCHAR returns from its aux read, so only a fixed-size column reaches the data-file read
            execute("ALTER TABLE t ADD COLUMN d DOUBLE");
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (var_top, d)");
            drainWalQueue();
            Assert.assertEquals("precondition: the older partition must not have the covered column", -1, columnTop(token, "var_top"));

            commitEmptyReplaceRange(token);

            assertNotSuspended();
            assertCoveredRows(
                    "SELECT ts, var_top, d FROM t WHERE sym = 'b'",
                    "ts\tvar_top\td\n2022-02-25T10:00:00.000000Z\t\tnull\n"
            );
        });
    }

    @Test
    public void testFastLagAppendToPartitionThatDropPartitionBackdatedCoveredColumnTo() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
        try {
            assertMemoryLeak(() -> {
                createTableWithTwoDays();
                final TableToken token = engine.verifyTableName("t");
                addCoveredColumn();
                execute("ALTER TABLE t DROP PARTITION LIST '2022-02-26'");
                drainWalQueue();
                Assert.assertEquals("precondition: DROP PARTITION must record the covered column at the row count", 2, columnTop(token, "var_top"));

                PostingIndexWriter.COVERING_FASTLAG_COMMIT_COUNT.set(0);
                execute("INSERT INTO t VALUES ('2022-02-25T12:00:00.000000Z', 'b', 4, 'x')");
                drainWalQueue();
                Assert.assertTrue("precondition: the append must publish the index on the fast-lag path", PostingIndexWriter.COVERING_FASTLAG_COMMIT_COUNT.get() > 0);

                assertNotSuspended();
                assertCoveredRows("""
                        ts\tvar_top
                        2022-02-25T10:00:00.000000Z\t
                        2022-02-25T12:00:00.000000Z\tx
                        """);
            });
        } finally {
            PostingIndexWriter.COVERING_COUNTERS_ENABLED = false;
        }
    }

    @Test
    public void testDropIndexFailsWhenLinkOfColumnWithOneRowFails() throws Exception {
        // s2 holds only the last row of the newest partition: one row is enough to need the file
        testDropIndexFailsWhenLinkFails("s2", false, true);
    }

    @Test
    public void testDropIndexFailsWhenLinkOfColumnWithRowsFails() throws Exception {
        // sym holds every row of the partition, so a link that finds no file must not pass for "nothing to link"
        testDropIndexFailsWhenLinkFails("sym", false, false);
    }

    @Test
    public void testDropIndexFailsWhenLinkOfExistingFileOfColumnWithoutRowsFails() throws Exception {
        // ADD COLUMN created the file of s2 in the newest partition, where s2 has no rows yet: it has to be linked
        testDropIndexFailsWhenLinkFails("s2", true, false);
    }

    @Test
    public void testIndexBuildFailsWhenAuxFileOfCoveredColumnWithRowsIsMissing() throws Exception {
        testIndexBuildFailsWhenFileOfCoveredColumnWithRowsIsMissing("VARCHAR", "v.i", "'p'", "'q'", "'r'", "q");
    }

    @Test
    public void testIndexBuildFailsWhenFileOfCoveredColumnWithRowsIsMissing() throws Exception {
        testIndexBuildFailsWhenFileOfCoveredColumnWithRowsIsMissing("LONG", "v.d", "1", "2", "3", "2");
    }

    @Test
    public void testMergeAppendIntoPartitionThatPredatesCoveredColumn() throws Exception {
        testAppendToPartitionThatPredatesCoveredColumn(true);
    }

    @Test
    public void testO3AppendToPartitionThatPredatesCoveredColumn() throws Exception {
        // the O3 seal must map the covered column whose only row in the partition is the last one
        testAppendToPartitionThatPredatesCoveredColumn(false);
    }

    @Test
    public void testReindexOfPartitionThatPredatesCoveredColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            insertTwoDays();
            execute("ALTER TABLE t ADD COLUMN var_top VARCHAR");
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (var_top)");
            execute("INSERT INTO t VALUES ('2022-02-26T02:00:00.000000Z', 'b', 4, 'x')");
            final TableToken token = engine.verifyTableName("t");
            Assert.assertEquals("precondition: the older partition must not have the covered column", -1, columnTop(token, "var_top"));
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            execute("REINDEX TABLE t LOCK EXCLUSIVE");
            engine.releaseAllReaders();

            assertCoveredRows("""
                    ts\tvar_top
                    2022-02-25T10:00:00.000000Z\t
                    2022-02-26T02:00:00.000000Z\tx
                    """);
        });
    }

    @Test
    public void testSealFailsWhenFileOfCoveredColumnWithRowsCannotBeOpened() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        final AtomicBoolean isOpenFailing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                return isOpenFailing.get() && isColumnFileOfOldDay(name, "v.d") ? -1 : super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (v)");
            drainWalQueue();

            isOpenFailing.set(true);
            try {
                commitEmptyReplaceRange(token);
            } finally {
                isOpenFailing.set(false);
            }
            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(token).isSuspended());
            TestUtils.assertContains(
                    engine.getTableSequencerAPI().getTxnTracker(token).getErrorMessage(),
                    "could not open covering column file"
            );

            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            assertNotSuspended();
            assertCoveredRows(
                    "SELECT ts, v FROM t WHERE sym = 'b'",
                    "ts\tv\n2022-02-25T10:00:00.000000Z\t2\n"
            );
        });
    }

    @Test
    public void testSealOfAttachedPartitionMissingCoveredColumn() throws Exception {
        // merge-append publishes the covering index on its own path; production has it off
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t DETACH PARTITION LIST '" + OLD_DAY + "'");
            execute("ALTER TABLE t ADD COLUMN var_top VARCHAR");
            drainWalQueue();
            attachOldDay(token);
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (var_top)");
            drainWalQueue();
            assertColumnHasNoFile(token, "var_top", 2);
            assertNotSuspended();
            assertCoveredRows("ts\tvar_top\n2022-02-25T10:00:00.000000Z\t\n");

            commitEmptyReplaceRange(token);

            assertNotSuspended();
            assertCoveredRows("ts\tvar_top\n2022-02-25T10:00:00.000000Z\t\n");
        });
    }

    @Test
    public void testSealOfParquetPartitionThatPredatesCoveredColumn() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '" + OLD_DAY + "'");
            addCoveredColumn();
            Assert.assertEquals("precondition: the parquet partition must not have the covered column", -1, columnTop(token, "var_top"));
            assertQuery("SELECT isParquet FROM table_partitions('t') WHERE name = '" + OLD_DAY + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("isParquet\ntrue\n");

            commitEmptyReplaceRange(token);
            assertNotSuspended();
            assertCoveredRows("ts\tvar_top\n2022-02-25T10:00:00.000000Z\t\n");

            // rewrites the parquet file, which seals the index from it
            execute("INSERT INTO t VALUES ('2022-02-25T05:00:00.000000Z', 'b', 9, 'x')");
            drainWalQueue();
            assertNotSuspended();
            assertCoveredRows("""
                    ts\tvar_top
                    2022-02-25T05:00:00.000000Z\tx
                    2022-02-25T10:00:00.000000Z\t
                    """);
        });
    }

    private static boolean isColumnFileOfOldDay(LPSZ path, String fileName) {
        return Utf8s.containsAscii(path, OLD_DAY) && Utf8s.endsWithAscii(path, Files.SEPARATOR + fileName);
    }

    private void addCoveredColumn() throws Exception {
        execute("ALTER TABLE t ADD COLUMN var_top VARCHAR");
        execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (var_top)");
        drainWalQueue();
    }

    private void assertColumnHasNoFile(TableToken token, String columnName, long rowCount) {
        final long partitionTimestamp = MicrosTimestampDriver.floor(OLD_DAY);
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(columnName));
            Assert.assertEquals(
                    "precondition: the column must be recorded at the row count",
                    rowCount,
                    reader.getColumnVersionReader().getColumnTop(partitionTimestamp, writerIndex)
            );
            path.of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(
                    path,
                    ColumnType.TIMESTAMP,
                    PartitionBy.DAY,
                    partitionTimestamp,
                    reader.getTxFile().getPartitionNameTxnByPartitionTimestamp(partitionTimestamp)
            );
            Assert.assertTrue("precondition: the partition directory must exist", Files.exists(path.$()));
            TableUtils.dFile(path, columnName, reader.getColumnVersionReader().getColumnNameTxn(partitionTimestamp, writerIndex));
            Assert.assertFalse("precondition: the partition must not have a file of the column", Files.exists(path.$()));
        }
    }

    private void assertCoveredRows(String expected) throws Exception {
        assertCoveredRows("SELECT ts, var_top FROM t WHERE sym = 'b'", expected);
    }

    // noRandomAccess() and expectSize() hold only for the covering cursor, so they also prove the index serves the query
    private void assertCoveredRows(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().expectSize().noRandomAccess().timestamp("ts").returns(expected);
        assertSqlCursors(sql.replace("SELECT ", "SELECT /*+ no_covering */ "), sql);
    }

    private void assertNotSuspended() throws Exception {
        assertQuery("SELECT suspended FROM wal_tables() WHERE name = 't'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("suspended\nfalse\n");
    }

    private void attachOldDay(TableToken token) throws Exception {
        try (Path detached = new Path(); Path attachable = new Path()) {
            detached.of(configuration.getDbRoot()).concat(token).concat(OLD_DAY).put(TableUtils.DETACHED_DIR_MARKER);
            attachable.of(configuration.getDbRoot()).concat(token).concat(OLD_DAY).put(configuration.getAttachPartitionSuffix());
            Assert.assertTrue(Files.rename(detached.$(), attachable.$()) > -1);
        }
        execute("ALTER TABLE t ATTACH PARTITION LIST '" + OLD_DAY + "'");
        drainWalQueue();
    }

    private long columnTop(TableToken token, String columnName) {
        try (TableReader reader = engine.getReader(token)) {
            final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(columnName));
            return reader.getColumnVersionReader().getColumnTop(MicrosTimestampDriver.floor(OLD_DAY), writerIndex);
        }
    }

    // Zero rows, and the range holds none of the partition's rows: nothing is written to the partition.
    private void commitEmptyReplaceRange(TableToken token) {
        try (WalWriter w = engine.getWalWriter(token)) {
            w.commitWithParams(
                    MicrosTimestampDriver.floor("2022-02-25T04:00:00.000000Z"),
                    MicrosTimestampDriver.floor("2022-02-25T05:00:00.000000Z"),
                    WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
            );
        }
        drainWalQueue();
    }

    // the files of the partition directories whose names start with the prefix, one line per partition
    private static String partitionFiles(TableToken token, String partitionPrefix) {
        final File tableDir = new File(configuration.getDbRoot(), token.getDirName());
        final String[] partitions = tableDir.list((dir, name) -> name.startsWith(partitionPrefix));
        Assert.assertNotNull(partitions);
        Arrays.sort(partitions);
        final StringBuilder files = new StringBuilder();
        for (String partition : partitions) {
            final String[] names = new File(tableDir, partition).list();
            Assert.assertNotNull(names);
            Arrays.sort(names);
            files.append(partition).append(": ").append(String.join(" ", names)).append('\n');
        }
        return files.toString();
    }

    private void createTableWithTwoDays() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        insertTwoDays();
        drainWalQueue();
    }

    private void insertTwoDays() throws Exception {
        execute("""
                INSERT INTO t VALUES
                    ('2022-02-25T01:00:00.000000Z', 'a', 1),
                    ('2022-02-25T10:00:00.000000Z', 'b', 2),
                    ('2022-02-26T01:00:00.000000Z', 'a', 3)
                """);
    }

    private void testAppendToPartitionThatPredatesCoveredColumn(boolean isMergeAppend) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
        assertMemoryLeak(() -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            addCoveredColumn();
            Assert.assertEquals("precondition: the older partition must not have the covered column", -1, columnTop(token, "var_top"));

            execute("INSERT INTO t VALUES ('2022-02-25T12:00:00.000000Z', 'b', 4, 'x')");
            drainWalQueue();

            assertNotSuspended();
            assertCoveredRows("""
                    ts\tvar_top
                    2022-02-25T10:00:00.000000Z\t
                    2022-02-25T12:00:00.000000Z\tx
                    """);
        });
    }

    private void testDropIndexFailsWhenLinkFails(String columnName, boolean isFilePresent, boolean isRowAdded) throws Exception {
        final AtomicBoolean isLinkFailing = new AtomicBoolean();
        final String dFileName = Files.SEPARATOR + columnName + ".d";
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                return !(isLinkFailing.get() && !isFilePresent && Utf8s.containsAscii(path, dFileName)) && super.exists(path);
            }

            @Override
            public int hardLink(LPSZ src, LPSZ hardLink) {
                return isLinkFailing.get() && Utf8s.containsAscii(src, dFileName) ? -1 : super.hardLink(src, hardLink);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            insertTwoDays();
            execute("ALTER TABLE t ADD COLUMN s2 SYMBOL");
            execute("ALTER TABLE t ALTER COLUMN " + columnName + " ADD INDEX");
            if (isRowAdded) {
                execute("INSERT INTO t VALUES ('2022-02-26T01:30:00.000000Z', 'b', 9, 'd')");
            }

            isLinkFailing.set(true);
            try {
                execute("ALTER TABLE t ALTER COLUMN " + columnName + " DROP INDEX");
                Assert.fail("DROP INDEX must not leave the column without its file under the new name");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "cannot hardLink");
            } finally {
                isLinkFailing.set(false);
            }

            execute("ALTER TABLE t ALTER COLUMN " + columnName + " DROP INDEX");
            execute("INSERT INTO t VALUES ('2022-02-26T02:00:00.000000Z', 'b', 4, 'c')");
            assertQuery("SELECT ts, sym, v, s2 FROM t WHERE sym = 'b'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tv\ts2
                            2022-02-25T10:00:00.000000Z\tb\t2\t
                            %s2022-02-26T02:00:00.000000Z\tb\t4\tc
                            """.formatted(isRowAdded ? "2022-02-26T01:30:00.000000Z\tb\t9\td\n" : ""));
        });
    }

    private void testDropIndexOfColumnBackdatedByDropPartition(boolean isMergeAppend) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
        assertMemoryLeak(() -> {
            createTableWithTwoDays();
            final TableToken token = engine.verifyTableName("t");
            execute("ALTER TABLE t ADD COLUMN s2 SYMBOL");
            execute("ALTER TABLE t ALTER COLUMN s2 ADD INDEX");
            execute("ALTER TABLE t DROP PARTITION LIST '2022-02-26'");
            drainWalQueue();
            Assert.assertEquals("precondition: DROP PARTITION must record the column at the row count", 2, columnTop(token, "s2"));

            execute("ALTER TABLE t ALTER COLUMN s2 DROP INDEX");
            // the first row of the column in the partition: it must land in the file readers find under the new name
            execute("INSERT INTO t VALUES ('2022-02-25T12:00:00.000000Z', 'b', 4, 'c')");
            drainWalQueue();

            assertNotSuspended();
            assertQuery("SELECT ts, sym, v, s2 FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tv\ts2
                            2022-02-25T01:00:00.000000Z\ta\t1\t
                            2022-02-25T10:00:00.000000Z\tb\t2\t
                            2022-02-25T12:00:00.000000Z\tb\t4\tc
                            """);
        });
    }

    private void testIndexBuildFailsWhenFileOfCoveredColumnWithRowsIsMissing(
            String columnType,
            String missingFile,
            String value1,
            String value2,
            String value3,
            String expectedValue
    ) throws Exception {
        final AtomicBoolean isFileMissing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                return !(isFileMissing.get() && isColumnFileOfOldDay(path, missingFile)) && super.exists(path);
            }

            @Override
            public long openRO(LPSZ name) {
                return isFileMissing.get() && isColumnFileOfOldDay(name, missingFile) ? -1 : super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v " + columnType + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                        ('2022-02-25T01:00:00.000000Z', 'a', %s),
                        ('2022-02-25T10:00:00.000000Z', 'b', %s),
                        ('2022-02-26T01:00:00.000000Z', 'a', %s)
                    """.formatted(value1, value2, value3));

            isFileMissing.set(true);
            try {
                execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (v)");
                Assert.fail("the index build must not publish NULL for values the covered column holds");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not open covered column");
            } finally {
                isFileMissing.set(false);
            }

            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (v)");
            assertCoveredRows(
                    "SELECT ts, v FROM t WHERE sym = 'b'",
                    "ts\tv\n2022-02-25T10:00:00.000000Z\t" + expectedValue + "\n"
            );
        });
    }
}
