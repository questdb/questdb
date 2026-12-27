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

package io.questdb.test.cairo.o3;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Once a parquet partition becomes the last one, the writer closes the native partition it held
 * open, so that later mid-partition O3 appends (which write through their own file descriptors)
 * cannot outgrow append offsets that a truncating close of the writer would cut the files back to.
 * The close also trims the append pages the writer pre-allocated there. The two
 * ...SurvivesWriterClose tests guard the first part and the ...Trims... tests the second.
 * <p>
 * The O3 append tests make the day-1 partition native, grow it from 500 to 8,692 rows through
 * the mid-partition O3 append while a parquet day-2 partition is the last one, close the
 * writer and check the column file length and the data. For a LONG column 500 rows fit into
 * one 4 KiB page, while 8,692 rows require more than 64 KiB. A truncating close with a stale
 * 500-row offset therefore fails the length check on hosts with 4, 16 or 64 KiB pages.
 */
public class O3ParquetLastPartitionTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // The test suite turns merge-append on, and a merge-append table never keeps the last partition open
        // and takes no WAL lag. Pin the production default: these tests cover the writer that holds the
        // native last partition open when a parquet partition becomes the last one.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
    }

    @Test
    public void testO3AppendIntoNativePartitionAfterColumnTypePrepassSurvivesWriterClose() throws Exception {
        // The sequence WalWriterFuzzTest#testCreateTableAsParquet hit in CI: the column type change
        // decodes the parquet last partition to native and the writer opens it as its active
        // partition, a later parquet partition is born, an O3 append grows the native partition
        // through the mid-partition path, the pool closes the writer and the next column type
        // change maps the committed row count over the shortened file.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T00:00:00', 1_000_000L), x, 's' || x FROM long_sequence(500)");
            drainWalQueue();

            // parquet -> native pre-pass on the last partition; the writer opens it as active
            execute("ALTER TABLE x ALTER COLUMN s TYPE SYMBOL");
            drainWalQueue();

            appendDay2ThenDay1AndCloseWriter();

            // the operation that crashed the JVM in CI
            execute("ALTER TABLE x ALTER COLUMN a TYPE INT");
            drainWalQueue();
            engine.releaseInactive();

            assertQuery("SELECT count(), min(a), max(a), sum(a) FROM x WHERE ts IN '2022-02-25'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count\tmin\tmax\tsum
                            8692\t1\t8192\t33683778
                            """);
        });
    }

    @Test
    public void testO3AppendIntoNativePartitionBehindParquetLastSurvivesWriterClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T00:00:00', 1_000_000L), x, 's' || x FROM long_sequence(500)");
            drainWalQueue();

            // every partition born after this is parquet; the writer holds native day 1 open
            execute("ALTER TABLE x SET FORMAT PARQUET");
            drainWalQueue();

            appendDay2ThenDay1AndCloseWriter();
        });
    }

    @Test
    public void testParquetLastTransitionCrashReappliesTrimmedWalLag() throws Exception {
        final CrashImageFilesFacade ff = new CrashImageFilesFacade();
        assertMemoryLeak(ff, () -> {
            // the apply job ejects after every transaction, and the ejection persists the WAL lag in _txn
            setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
            // only a one-transaction block keeps lag: the block row limit would fold both inserts into one block
            setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL WITH maxUncommittedRows=50");
            final TableToken token = engine.verifyTableName("x");
            ff.of(token);
            execute("INSERT INTO x VALUES ('2022-02-25', 1)");
            drainWalQueue();
            execute("ALTER TABLE x SET FORMAT PARQUET");
            drainWalQueue();

            // the second insert sorts before the first, so the first insert's 1,000 day 2 rows go to
            // WAL lag, which the writer stores in native day 1's files after its only row
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-26T01:00:00', 1_000_000L), x FROM long_sequence(1_000)");
            execute("INSERT INTO x VALUES ('2022-02-26', -1)");
            tickWalQueue(1);
            Assert.assertEquals("_txn does not persist the WAL lag", 1_000, persistedLagRowCount("x"));

            // The second insert merges the lag into a parquet day 2, which replaces native day 1 as the
            // last partition. The facade copies the table directory once this commit has written its
            // data, before it writes _txn.
            ff.arm("2022-02-26");
            tickWalQueue(1);
            Assert.assertTrue("crash image was not taken", ff.isImageTaken());

            // stop the process and restart it from the crash image
            releaseInactive(engine);
            // the image's _txn still lists the 1,000 lag rows, while the transition close has trimmed day 1's files
            // to its one committed row: on 4 KiB pages that cuts most of the lag rows
            ff.restoreImage();
            Assert.assertEquals("crash image must predate the _txn commit", 1_000, persistedLagRowCount("x"));
            engine.notifyWalTxnCommitted(token);
            drainWalQueue();
            Assert.assertFalse("re-apply suspended the table", engine.getTableSequencerAPI().isSuspended(token));

            // the restarted writer discards the persisted lag and applies its transaction again from the WAL, so no row may be lost or zeroed
            assertQuery("SELECT count(), sum(a), min(a), max(a) FROM x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count\tsum\tmin\tmax
                            1002\t500500\t-1\t1000
                            """);
            // the last lag rows sat beyond the first page of day 1's files
            assertQuery("SELECT ts, a FROM x WHERE ts >= '2022-02-26T01:16:38'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ta
                            2022-02-26T01:16:38.000000Z\t999
                            2022-02-26T01:16:39.000000Z\t1000
                            """);
        });
    }

    @Test
    public void testParquetLastTransitionTrimsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T00:00:00', 1_000_000L), x FROM long_sequence(10_000)");
            execute("ALTER TABLE x ADD COLUMN b LONG");
            execute("INSERT INTO x VALUES ('2022-02-25T03:00:00', 10_001, 30)");
            execute("ALTER TABLE x SET FORMAT PARQUET");
            execute("INSERT INTO x VALUES ('2022-02-26T00:00:00', 10_002, 40)");
            drainWalQueue();

            // b starts at row 10,000 of day 1 and holds one value, while a holds 10,001: a trim that ignored the
            // column top would leave b as long as a
            Assert.assertEquals(Files.ceilPageSize(10_001L * Long.BYTES), columnFileLength("x", "2022-02-25T00:00:00.000000Z", "a"));
            Assert.assertEquals(Files.ceilPageSize(Long.BYTES), columnFileLength("x", "2022-02-25T00:00:00.000000Z", "b"));
            engine.releaseInactive();
            assertQuery("SELECT ts, a, b FROM x WHERE ts >= '2022-02-25T02:46:39' AND ts IN '2022-02-25'").noLeakCheck().timestamp("ts").returns("""
                    ts\ta\tb
                    2022-02-25T02:46:39.000000Z\t10000\tnull
                    2022-02-25T03:00:00.000000Z\t10001\t30
                    """);
        });
    }

    @Test
    public void testParquetLastTransitionTrimsNativePartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES ('2022-02-25', 1)");
            execute("ALTER TABLE x SET FORMAT PARQUET");
            // parquet day 2 replaces native day 1 as the last partition
            execute("INSERT INTO x VALUES ('2022-02-26', 2)");
            drainWalQueue();

            // nothing reopens day 1 after this, so the transition has to trim its append page
            Assert.assertEquals(Files.ceilPageSize(Long.BYTES), columnFileLength("x", "2022-02-25T00:00:00.000000Z", "a"));
        });
    }

    @Test
    public void testParquetLastTransitionTrimsNativePartitionNonWal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            execute("INSERT INTO x VALUES ('2022-02-26T00:00:00', 1)");
            drainWalQueue();
            execute("ALTER TABLE x SET TYPE BYPASS WAL");
            // SET TYPE takes effect on the next engine load
            engine.releaseInactive();
            engine.load();

            // past the parquet last partition: the writer opens a native 2022-02-27
            execute("INSERT INTO x VALUES ('2022-02-27T00:00:00', 2)");
            // the O3 commit merges its first row into parquet 2022-02-26 and creates 2022-02-28, which is born
            // parquet and replaces the open native 2022-02-27 as the last partition
            execute("INSERT INTO x VALUES ('2022-02-26T05:00:00', 3), ('2022-02-28T00:00:00', 4)");

            assertQuery("SELECT name, isParquet FROM table_partitions('x')")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            name\tisParquet
                            2022-02-26\ttrue
                            2022-02-27\tfalse
                            2022-02-28\ttrue
                            """);
            // the commit did not write into 2022-02-27, so only the transition close can trim its append page
            Assert.assertEquals(Files.ceilPageSize(Long.BYTES), columnFileLength("x", "2022-02-27T00:00:00.000000Z", "a"));
            engine.releaseInactive();
            assertQuery("x")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ta
                            2022-02-26T00:00:00.000000Z\t1
                            2022-02-26T05:00:00.000000Z\t3
                            2022-02-27T00:00:00.000000Z\t2
                            2022-02-28T00:00:00.000000Z\t4
                            """);
        });
    }

    @Test
    public void testParquetLastTransitionTrimsPostingIndexedColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T00:00:00', 1_000_000L), x FROM long_sequence(10_000)");
            execute("ALTER TABLE x ADD COLUMN s SYMBOL");
            execute("ALTER TABLE x ALTER COLUMN s ADD INDEX TYPE POSTING");
            execute("INSERT INTO x VALUES ('2022-02-25T03:00:00', 10_001, 'k')");
            execute("ALTER TABLE x SET FORMAT PARQUET");
            // parquet day 2 replaces native day 1 as the last partition
            execute("INSERT INTO x VALUES ('2022-02-26T00:00:00', 10_002, 'k')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("x")));
            // nothing reopens day 1 after the transition, so only the transition close can trim a's append page
            Assert.assertEquals(Files.ceilPageSize(10_001L * Long.BYTES), columnFileLength("x", "2022-02-25T00:00:00.000000Z", "a"));

            engine.releaseInactive();
            assertQuery("SELECT ts, a, s FROM x WHERE s = 'k'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ta\ts
                            2022-02-25T03:00:00.000000Z\t10001\tk
                            2022-02-26T00:00:00.000000Z\t10002\tk
                            """);
            assertQuery("SELECT count() FROM x WHERE s IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n10000\n");
        });
    }

    @Test
    public void testParquetLastTransitionWithBitmapIndexAsyncCommit() throws Exception {
        assertParquetLastTransitionWithBitmapIndex("async");
    }

    @Test
    public void testParquetLastTransitionWithBitmapIndexSyncCommit() throws Exception {
        assertParquetLastTransitionWithBitmapIndex("sync");
    }

    @Test
    public void testParquetLastTransitionWithMergeAppendKeepsRows() throws Exception {
        // A table with merge-append on from its creation never opens columns[], so this test does not reach the
        // transition close. It guards that the transition keeps every row when merge-append is on, as it is in
        // the test suite.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T00:00:00', 1_000_000L), x, 's' || x FROM long_sequence(500)");
            drainWalQueue();
            execute("ALTER TABLE x SET FORMAT PARQUET");
            drainWalQueue();
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-26T00:00:00', 1_000_000L), x, 's' || x FROM long_sequence(10)");
            drainWalQueue();
            execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T10:00:00', 1_000_000L), x, 's' || x FROM long_sequence(8_192)");
            drainWalQueue();
            engine.releaseInactive();
            assertQuery("SELECT count(), min(a), max(a), sum(a) FROM x WHERE ts IN '2022-02-25'")
                    .noLeakCheck().noRandomAccess().expectSize().returns("""
                            count\tmin\tmax\tsum
                            8692\t1\t8192\t33683778
                            """);
        });
    }

    private void appendDay2ThenDay1AndCloseWriter() throws Exception {
        // day 2 is born parquet and becomes the last partition
        execute("INSERT INTO x SELECT timestamp_sequence('2022-02-26T00:00:00', 1_000_000L), x, 's' || x FROM long_sequence(10)");
        drainWalQueue();

        // rows after day 1's max timestamp: in-place mid-partition O3 append, 500 -> 8,692 rows
        execute("INSERT INTO x SELECT timestamp_sequence('2022-02-25T10:00:00', 1_000_000L), x, 's' || x FROM long_sequence(8_192)");
        drainWalQueue();

        // pool closes the writer: doClose -> freeColumns(true) -> the truncating close of every column memory
        engine.releaseInactive();

        long length = columnFileLength("x", "2022-02-25T00:00:00.000000Z", "a");
        Assert.assertTrue(
                "writer close truncated the appended native partition column file to " + length + " bytes",
                length >= 8_692L * Long.BYTES
        );

        // 1..500 from the first insert plus 1..8,192 from the appended rows
        assertQuery("SELECT count(), min(a), max(a), sum(a) FROM x WHERE ts IN '2022-02-25'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count\tmin\tmax\tsum
                        8692\t1\t8192\t33683778
                        """);
        // the last appended rows sit in the region a truncating close would have discarded
        assertQuery("SELECT ts, a, s FROM x WHERE ts >= '2022-02-25T12:16:30' AND ts IN '2022-02-25'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("""
                        ts\ta\ts
                        2022-02-25T12:16:30.000000Z\t8191\ts8191
                        2022-02-25T12:16:31.000000Z\t8192\ts8192
                        """);
    }

    private void assertParquetLastTransitionWithBitmapIndex(String commitMode) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
            execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL INDEX TYPE BITMAP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES ('2022-02-25T00:00:00', 'a')");
            drainWalQueue();

            execute("ALTER TABLE x SET FORMAT PARQUET");
            drainWalQueue();
            TableToken token = engine.verifyTableName("x");
            Assert.assertFalse("WAL setup suspended the table", engine.getTableSequencerAPI().isSuspended(token));

            // A parquet day 2 replaces native day 1 as the last partition and closes its bitmap writer.
            execute("INSERT INTO x VALUES ('2022-02-26T00:00:00', 'b')");
            drainWalQueue();

            Assert.assertFalse(
                    "parquet transition suspended WAL under " + commitMode,
                    engine.getTableSequencerAPI().isSuspended(token)
            );
            assertQuery("SELECT count() FROM x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            assertQuery("SELECT count() FROM x WHERE sym = 'a'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
        });
    }

    private static long columnFileLength(String tableName, String partitionTimestamp, String columnName) throws NumericException {
        final TableToken token = engine.verifyTableName(tableName);
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        final long ts = MicrosFormatUtils.parseUTCTimestamp(partitionTimestamp);
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            final TxReader tx = reader.getTxFile();
            final int partitionIndex = tx.getPartitionIndex(ts);
            Assert.assertTrue("partition not found: " + partitionTimestamp, partitionIndex > -1);
            final int columnIndex = reader.getMetadata().getColumnIndex(columnName);
            final long columnNameTxn = reader.getColumnVersionReader().getColumnNameTxn(ts, columnIndex);
            path.of(engine.getConfiguration().getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    PartitionBy.DAY,
                    ts,
                    tx.getPartitionNameTxn(partitionIndex)
            );
            final long length = ff.length(TableUtils.dFile(path, columnName, columnNameTxn));
            LOG.info().$("column file [path=").$(path).$(", length=").$(length).I$();
            return length;
        }
    }

    private static int persistedLagRowCount(String tableName) {
        final TableToken token = engine.verifyTableName(tableName);
        try (TxReader txReader = new TxReader(engine.getConfiguration().getFilesFacade()); Path path = new Path()) {
            path.of(engine.getConfiguration().getDbRoot()).concat(token).concat(TableUtils.TXN_FILE_NAME);
            txReader.ofRO(path.$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            txReader.unsafeLoadAll();
            return txReader.getLagRowCount();
        }
    }

    /**
     * Emulates a process stop between the data write of a WAL apply commit and its _txn commit.
     * processWalCommit closes the WAL segment column files in its finally block, after
     * processWalCommitFinishApply has written the data and before commit00 writes _txn. The first
     * such close after the commit has created the armed partition directory copies the table
     * directory aside, and {@link #restoreImage()} replaces the table directory with that copy.
     */
    private static class CrashImageFilesFacade extends TestFilesFacadeImpl {
        private final LongHashSet walColumnFds = new LongHashSet();
        private String imageDir;
        private volatile boolean isArmed;
        private volatile boolean isImageTaken;
        private volatile boolean isPartitionDirCreated;
        private String partitionDirMarker;
        private String tableDirName;
        private String walDirMarker;

        @Override
        public boolean close(long fd) {
            final boolean isWalColumn;
            synchronized (walColumnFds) {
                isWalColumn = walColumnFds.remove(fd) > -1;
            }
            if (isWalColumn && isArmed && isPartitionDirCreated && !isImageTaken) {
                isImageTaken = takeImage();
            }
            return super.close(fd);
        }

        @Override
        public int mkdirs(Path path, int mode) {
            if (isArmed && Utf8s.containsAscii(path, partitionDirMarker)) {
                isPartitionDirCreated = true;
            }
            return super.mkdirs(path, mode);
        }

        @Override
        public long openRO(LPSZ name) {
            return trackWalColumn(name, super.openRO(name));
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return trackWalColumn(name, super.openRONoCache(name));
        }

        void arm(String partitionDirName) {
            partitionDirMarker = tableDirName + Files.SEPARATOR + partitionDirName;
            imageDir = temp.getRoot().getAbsolutePath() + Files.SEPARATOR + "crash_image";
            try (Path image = new Path()) {
                image.of(imageDir);
                if (exists(image.$())) {
                    Assert.assertTrue(rmdir(image));
                }
            }
            isArmed = true;
        }

        boolean isImageTaken() {
            return isImageTaken;
        }

        void of(TableToken token) {
            tableDirName = token.getDirName();
            walDirMarker = tableDirName + Files.SEPARATOR + WalUtils.WAL_NAME_BASE;
        }

        void restoreImage() {
            isArmed = false;
            try (Path table = new Path(); Path image = new Path()) {
                table.of(configuration.getDbRoot()).concat(tableDirName);
                image.of(imageDir);
                Assert.assertTrue(rmdir(table));
                Assert.assertEquals(0, copyRecursive(image, table, configuration.getMkDirMode()));
                Assert.assertTrue(rmdir(image));
            }
        }

        private boolean takeImage() {
            try (Path table = new Path(); Path image = new Path()) {
                table.of(configuration.getDbRoot()).concat(tableDirName);
                image.of(imageDir);
                return copyRecursive(table, image, configuration.getMkDirMode()) == 0;
            }
        }

        private long trackWalColumn(LPSZ name, long fd) {
            if (fd > -1 && walDirMarker != null && Utf8s.containsAscii(name, walDirMarker) && Utf8s.endsWithAscii(name, ".d")) {
                synchronized (walColumnFds) {
                    walColumnFds.add(fd);
                }
            }
            return fd;
        }
    }
}
