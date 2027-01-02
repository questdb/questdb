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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FindVisitor;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

public class VacuumColumnVersionTest extends AbstractCairoTest {
    // the index clauses of s in the POSTING tests; the last one writes no .pc files
    private static final String[] POSTING_INDEX_CLAUSES = {
            "POSTING INCLUDE (d, vc)", "POSTING DELTA INCLUDE (d, vc)", "POSTING EF INCLUDE (d, vc)", "POSTING"
    };
    // the rows insertPostingRows() writes with s = 'y'
    private static final String POSTING_ROWS_OF_Y = """
            ts\ts\td\tvc
            2024-01-01T00:00:00.000000Z\ty\t1.5\ta1
            2024-01-01T01:00:00.000000Z\ty\t2.5\ta2
            2024-01-01T03:00:00.000000Z\ty\t4.5\ta4
            2024-01-02T00:00:00.000000Z\ty\t5.5\ta5
            """;
    private static final String[] ROGUE_SYMBOL_FILES = {"rog_sym.c", "rog_sym.o", "rog_sym.k", "rog_sym.v"};
    private static final String[] TABLE_ROOT = {"."};
    private static final String[] WAL_MODES = {"WAL", "BYPASS WAL"};
    private int iteration;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_QUEUE_CAPACITY, 2);
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        iteration = 1;
        setCurrentMicros(0);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_QUEUE_CAPACITY, 2);
        super.setUp();
    }

    @Test
    public void testVacuumColumnIndexDropped() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        FilesFacade ff = engine.getConfiguration().getFilesFacade();
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );

                execute("checkpoint create");
                execute("alter table testPurge alter column sym2 drop index");

                purgeJob.run();
                String[] partitions = new String[]{"1970-01-01", "1970-01-02", "1970-01-03", "1970-01-04", "1970-01-05"};
                String[] files = {"sym2.k", "sym2.v"};
                assertFilesExist(partitions, "testPurge", files, "", true);

                execute("checkpoint release");

                runPurgeJob(purgeJob);

                assertFilesExist(partitions, "testPurge", files, "", false);

                Path path = Path.getThreadLocal(configuration.getDbRoot());
                path.concat(engine.verifyTableName("testPurge"));
                int pathLen = path.size();
                for (String partition : partitions) {
                    for (String file : files) {
                        path.trimTo(pathLen).concat(partition).concat(file).$();
                        ff.touch(path.$());
                    }
                }

                assertFilesExist(partitions, "testPurge", files, "", true);

                runTableVacuum("testPurge");
                runPurgeJob(purgeJob);

                assertFilesExist(partitions, "testPurge", files, "", false);
            }
        });
    }

    @Test
    public void testVacuumErrorWhenCheckpointInProgress() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            execute(
                    "create table testPurge as" +
                            " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                            " x," +
                            " rnd_str('a', 'b', 'c', 'd') str," +
                            " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                            " rnd_symbol('1', '2', '3', '4') sym2" +
                            " from long_sequence(5)), index(sym2)" +
                            " timestamp(ts) PARTITION BY DAY"
            );

            execute("checkpoint create");
            try {
                runTableVacuum("testPurge");
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(),
                        "cannot vacuum while checkpoint is in progress");
            } finally {
                execute("checkpoint release");
            }
        });
    }

    @Test
    public void testVacuumInMiddleOfUpdate() throws Exception {
        AtomicReference<ColumnPurgeJob> purgeJobInstance = new AtomicReference<>();

        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (purgeJobInstance.get() != null && (Utf8s.endsWithAscii(name, "/1970-01-05/sym1.d.2") || Utf8s.endsWithAscii(name, "\\1970-01-05\\sym1.d.2"))) {
                    try {
                        runTableVacuum("testPurge");
                        runPurgeJob(purgeJobInstance.get());
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );
                execute("alter table testPurge drop column x");

                purgeJobInstance.set(purgeJob);
                update("UPDATE testPurge SET sym1='123'");

                assertQuery("testPurge")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tstr\tsym1\tsym2
                                1970-01-01T00:00:00.000000Z\ta\t123\t2
                                1970-01-02T00:00:00.000000Z\td\t123\t4
                                1970-01-03T00:00:00.000000Z\tc\t123\t3
                                1970-01-04T00:00:00.000000Z\ta\t123\t1
                                1970-01-05T00:00:00.000000Z\tc\t123\t2
                                """);

                String[] partitions = new String[]{"1970-01-01", "1970-01-02", "1970-01-03", "1970-01-04", "1970-01-05"};
                String[] files = {"sym1.d"};
                assertFilesExist(partitions, "testPurge", files, "", false);
            }
        });
    }

    @Test
    public void testVacuumKeepsBitmapIndexAfterPostingIndexDrop() throws Exception {
        for (int fileKind = 0; fileKind < 4; fileKind++) {
            assertVacuumPurgesOrphanedPostingFile(fileKind, "BITMAP", false, false);
        }
    }

    @Test
    public void testVacuumKeepsCoveringIndexAfterPostingIndexDrop() throws Exception {
        for (int fileKind = 0; fileKind < 4; fileKind++) {
            assertVacuumPurgesOrphanedPostingFile(fileKind, "POSTING INCLUDE (val)", false, false);
        }
    }

    @Test
    public void testVacuumKeepsCoveringIndexOfNameTxnZero() throws Exception {
        // A column added before the first commit has name txn 0, which the cover file names cannot tell apart from
        // no name txn. VACUUM must take the index's cover files for the live version's.
        assertVacuumKeepsCoveringIndex("t_vac_cov_txn0", "sym", "sym\\.pc\\d+\\.0\\.\\d+");
    }

    @Test
    public void testVacuumKeepsCoveringIndexOfRenamedIndexColumn() throws Exception {
        // RENAME moves the index column to a name txn above 0, which its posting file names carry before the seal txn.
        assertVacuumKeepsCoveringIndex("t_vac_cov_renamed", "s", "s\\.pc\\d+\\.[1-9]\\d*\\.\\d+");
    }

    @Test
    public void testVacuumKeepsPostingFilesForOldReaderAfterIndexDrop() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                createIndexWithNameTxnZeroTable("t_old_reader");
                final File partition = partitionDir("t_old_reader", "2024-01-01");
                final int postingFiles = countFiles(partition, "sym\\.(pk|pv|pci|pc[0-9]+)(\\..*)?");
                Assert.assertTrue(postingFiles > 0);
                try (RecordCursorFactory factory = select("SELECT val FROM t_old_reader WHERE sym = 'A'");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1.0, cursor.getRecord().getDouble(0), 0);
                    execute("ALTER TABLE t_old_reader ALTER COLUMN sym DROP INDEX");
                    runTableVacuum("t_old_reader");
                    runPurgeJob(purgeJob);
                    Assert.assertEquals(postingFiles, countFiles(partition, "sym\\.(pk|pv|pci|pc[0-9]+)(\\..*)?"));
                    if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                        // BATCH toTop() re-executes over a new snapshot (which rightly rejects the altered metadata);
                        // continuing to drain the open cursor verifies the pinned reader still reads its unpurged posting files.
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4.0, cursor.getRecord().getDouble(0), 0);
                        Assert.assertFalse(cursor.hasNext());
                    } else {
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1.0, cursor.getRecord().getDouble(0), 0);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4.0, cursor.getRecord().getDouble(0), 0);
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                engine.releaseAllReaders();
                releaseSavePointHolds("t_old_reader");
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, countFiles(partition, "sym\\.(pk|pv|pci|pc[0-9]+)(\\..*)?"));
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumKeepsUncommittedPostingFiles() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                createIndexWithNameTxnZeroTable("t_future_version");
                final File partition = partitionDir("t_future_version", "2024-01-01");
                for (int fileKind = 0; fileKind < 4; fileKind++) {
                    final File file = new File(partition, postingFileName(fileKind, 100));
                    Assert.assertTrue(configuration.getFilesFacade().touch(Path.getThreadLocal(file.getAbsolutePath()).$()));
                }
                runTableVacuum("t_future_version");
                runPurgeJob(purgeJob);
                for (int fileKind = 0; fileKind < 4; fileKind++) {
                    Assert.assertTrue("VACUUM must leave versions newer than its snapshot",
                            new File(partition, postingFileName(fileKind, 100)).exists());
                }
                assertCoveringQuery("t_future_version", "sym", """
                        sym\tval\tts
                        A\t1.0\t2024-01-01T00:00:00.000000Z
                        A\t4.0\t2024-01-02T00:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testVacuumPurgesColumnVersionsAfterColumnDrop() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );
                execute("alter table testPurge drop column x");

                try (TableReader rdr = getReader("testPurge")) {
                    update("UPDATE testPurge SET sym1='123', str='abcd', sym2='EE' WHERE ts >= '1970-01-02'");
                    rdr.openPartition(0);
                }

                runPurgeJob(purgeJob);

                String[] partitions = new String[]{"1970-01-02", "1970-01-03", "1970-01-04"};
                String[] files = {"sym2.d", "sym2.k", "sym2.v"};
                assertFilesExist(partitions, "testPurge", files, "", true);

                runTableVacuum("testPurge");
                assertFilesExist(partitions, "testPurge", files, "", false);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumPurgesColumnVersionsAsync() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );
                String[] partitions = new String[]{"1970-01-02", "1970-01-03", "1970-01-04"};
                String[] files = {"sym2.d", "sym2.k", "sym2.v"};

                try (TableReader rdr = getReader("testPurge")) {
                    update("UPDATE testPurge SET x = 100, sym2='EE' WHERE ts >= '1970-01-02'");
                    runPurgeJob(purgeJob);

                    // Open reader does not allow to delete the files
                    runTableVacuum("testPurge");
                    rdr.openPartition(0);
                }

                assertFilesExist(partitions, "testPurge", files, "", true);
                runPurgeJob(purgeJob);
                assertFilesExist(partitions, "testPurge", files, "", false);

                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumPurgesDroppedPostingIndexAfterForceReindex() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute("""
                        CREATE TABLE t (ts TIMESTAMP, p SYMBOL INDEX TYPE POSTING, s SYMBOL INDEX)
                        TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-01T00:00:00', 'A', 'live'),
                            ('2024-01-01T01:00:00', 'B', 'live'),
                            ('2024-01-02T00:00:00', 'A', 'live')
                        """);
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                releaseSavePointHolds("t");
                final File oldPartitionDir = partitionDir("t", "2024-01-01");
                final String postingFileRegex = "p\\.(pk|pv)(\\..*)?";
                Assert.assertEquals(1, countFiles(oldPartitionDir, "p\\.pk(\\..*)?"));
                Assert.assertTrue(countFiles(oldPartitionDir, "p\\.pv\\..*") > 0);
                final int postingFiles = countFiles(oldPartitionDir, postingFileRegex);

                // Hold the old metadata through DROP INDEX so it queues the purge instead of deleting inline.
                try (TableReader reader = getReader("t")) {
                    reader.openPartition(0);
                    execute("ALTER TABLE t ALTER COLUMN p DROP INDEX");
                    Assert.assertEquals(postingFiles, countFiles(oldPartitionDir, postingFileRegex));
                }
                engine.releaseAllReaders();

                // Reindex before the column purge runs: it copies the dropped files into a new directory version.
                execute("ALTER TABLE t FORCE REINDEX PARQUET");
                releaseSavePointHolds("t");
                Assert.assertFalse("reindex removed the original partition directory", oldPartitionDir.exists());
                final File newPartitionDir = partitionDir("t", "2024-01-01");
                Assert.assertNotEquals(oldPartitionDir, newPartitionDir);
                Assert.assertEquals(postingFiles, countFiles(newPartitionDir, postingFileRegex));
                runPurgeJob(purgeJob);
                Assert.assertEquals("the queued purge targets the old directory", postingFiles,
                        countFiles(newPartitionDir, postingFileRegex));

                runTableVacuum("t");
                runPurgeJob(purgeJob);

                assertQuery("SELECT p, s, ts FROM t WHERE s = 'live'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                p\ts\tts
                                A\tlive\t2024-01-01T00:00:00.000000Z
                                B\tlive\t2024-01-01T01:00:00.000000Z
                                A\tlive\t2024-01-02T00:00:00.000000Z
                                """);
                Assert.assertEquals("VACUUM must remove the orphaned POSTING files", 0,
                        countFiles(newPartitionDir, postingFileRegex));
            }
        });
    }

    @Test
    public void testVacuumPurgesOrphanedPostingFilesAfterColumnDrop() throws Exception {
        for (int fileKind = 0; fileKind < 4; fileKind++) {
            assertVacuumPurgesOrphanedPostingFile(fileKind, "", true, false);
        }
    }

    @Test
    public void testVacuumPurgesOrphanedPostingFilesAfterIndexDrop() throws Exception {
        for (int fileKind = 0; fileKind < 4; fileKind++) {
            assertVacuumPurgesOrphanedPostingFile(fileKind, "", false, false);
        }
    }

    @Test
    public void testVacuumPurgesStalePostingFilesOfNameTxnZero() throws Exception {
        // UPDATE of a covered column moves the index column off name txn 0. Posting files left behind under name txn
        // 0 are stale, and VACUUM must purge them, the cover files too, which name txn 0 like no name txn.
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                createIndexWithNameTxnZeroTable("t_vac_stale_txn0");
                engine.releaseAllReaders();
                execute("UPDATE t_vac_stale_txn0 SET val = val + 100 WHERE ts IN '2024-01-01'");
                final File partitionDir = partitionDir("t_vac_stale_txn0", "2024-01-01");
                final String[] stale = {"sym.d.0", "sym.pk.0", "sym.pci.0", "sym.pv.0.0", "sym.pv.0.1", "sym.pc0.0.0", "sym.pc1.0.1"};
                for (String name : stale) {
                    Assert.assertFalse("fixture: the update purged " + name, new File(partitionDir, name).exists());
                    Assert.assertTrue(TestFilesFacadeImpl.INSTANCE.touch(Path.getThreadLocal(new File(partitionDir, name).getAbsolutePath()).$()));
                }

                runTableVacuum("t_vac_stale_txn0");
                runPurgeJob(purgeJob);

                for (String name : stale) {
                    Assert.assertFalse("stale file purged: " + name, new File(partitionDir, name).exists());
                }
                assertCoveringQuery("t_vac_stale_txn0", "sym", """
                        sym\tval\tts
                        A\t101.0\t2024-01-01T00:00:00.000000Z
                        A\t4.0\t2024-01-02T00:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testVacuumRetriesOrphanedPostingFileRemoval() throws Exception {
        for (int fileKind = 0; fileKind < 4; fileKind++) {
            assertVacuumPurgesOrphanedPostingFile(fileKind, "", false, true);
        }
    }

    @Test
    public void testVacuumRogueColumnFiles() throws Exception {
        FilesFacade ff = engine.getConfiguration().getFilesFacade();
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );

                String[] partitions = new String[]{"1970-01-01", "1970-01-02", "1970-01-03", "1970-01-04", "1970-01-05"};
                String[] files = {"sym_rogue.k", "sym_rogue.v", "sym_rogue.d"};
                assertFilesExist(partitions, "testPurge", files, "", false);

                execute("checkpoint release");

                runPurgeJob(purgeJob);

                assertFilesExist(partitions, "testPurge", files, "", false);

                Path path = Path.getThreadLocal(configuration.getDbRoot());
                path.concat(engine.verifyTableName("testPurge"));
                int pathLen = path.size();
                for (String partition : partitions) {
                    for (String file : files) {
                        path.trimTo(pathLen).concat(partition).concat(file).$();
                        ff.touch(path.$());
                    }
                }

                assertFilesExist(partitions, "testPurge", files, "", true);

                runTableVacuum("testPurge");
                runPurgeJob(purgeJob);

                assertFilesExist(partitions, "testPurge", files, "", false);
            }
        });
    }

    @Test
    public void testVacuumRogueSymbolFilesInTableRoot() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );
                assertVacuumPurgesRogueSymbolFilesInTableRoot("testPurge", purgeJob);
            }
        });
    }

    @Test
    public void testVacuumRogueSymbolFilesInTableRootKeepsFilesOfOtherTable() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                // The symbol column comes last, so it is the last column VACUUM of "other" visits.
                execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO other VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A'),
                        ('2024-01-02T00:00:00.000000Z', 'B')
                        """);
                execute("CREATE TABLE testPurge (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                touchRogueSymbolFilesInTableRoot("testPurge");

                // One compiler runs both VACUUMs, as a pooled compiler does for successive VACUUM statements.
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    engine.releaseInactive();
                    execute(compiler, "VACUUM TABLE other");
                    engine.releaseInactive();
                    execute(compiler, "VACUUM TABLE testPurge");
                }
                runPurgeJob(purgeJob);

                assertFilesExist(TABLE_ROOT, "other", new String[]{"sym.c", "sym.o", "sym.k", "sym.v"}, "", true);
                assertQuery("SELECT * FROM other")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tsym
                                2024-01-01T00:00:00.000000Z\tA
                                2024-01-02T00:00:00.000000Z\tB
                                """);
                assertFilesExist(TABLE_ROOT, "testPurge", ROGUE_SYMBOL_FILES, "", false);
            }
        });
    }

    @Test
    public void testVacuumRogueSymbolFilesInTableRootOfEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                // No symbol column and no partition, so the rogue column's files are the only column files on disk.
                // No other test uses this table name, so a purge task a pooled compiler kept from an earlier test
                // cannot name this table's files.
                execute("CREATE TABLE emptyTable (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                assertVacuumPurgesRogueSymbolFilesInTableRoot("emptyTable", purgeJob);
            }
        });
    }

    @Test
    public void testVacuumRogueSymbolFilesInTableRootWithParquetPartitionsOnly() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                // No symbol column, and a WAL table converts its active partition too, so no partition keeps
                // native column files: the rogue column's files are the only column files on disk.
                execute("CREATE TABLE testPurge (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO testPurge VALUES
                        (1, '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-02T00:00:00.000000Z')
                        """);
                drainWalQueue();
                execute("ALTER TABLE testPurge CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                assertQuery("SELECT name, isParquet FROM table_partitions('testPurge')")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                name\tisParquet
                                2024-01-01\ttrue
                                2024-01-02\ttrue
                                """);

                assertVacuumPurgesRogueSymbolFilesInTableRoot("testPurge", purgeJob);

                assertQuery("SELECT * FROM testPurge")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-02T00:00:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testVacuumSupportsWithO3InsertsUpdates() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                String tableName = "testPurge1";
                String[] partitions = update3ColumnsWithOpenReader(purgeJob, tableName);

                String[] files = {"x.d"};
                assertFilesExist(partitions, tableName, files, ".2", true);

                runTableVacuum(tableName);
                assertFilesExist(partitions, tableName, files, ".2", false);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumSync() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );

                try (TableReader rdr = getReader("testPurge")) {
                    update("UPDATE testPurge SET x = 100, str='abcd', sym2='EE' WHERE ts >= '1970-01-02'");
                    rdr.openPartition(0);
                }

                runPurgeJob(purgeJob);

                String[] partitions = new String[]{"1970-01-02", "1970-01-03", "1970-01-04"};
                String[] files = {"sym2.d", "sym2.k", "sym2.v"};
                assertFilesExist(partitions, "testPurge", files, "", true);

                runTableVacuum("testPurge");
                assertFilesExist(partitions, "testPurge", files, "", false);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumSync2Tables() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge1 as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );

                execute(
                        "create table testPurge2 as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );

                try (
                        TableReader rdr1 = getReader("testPurge1");
                        TableReader rdr2 = getReader("testPurge2")
                ) {
                    update("UPDATE testPurge1 SET x = 100, str = 'abc' WHERE ts >= '1970-01-02'");
                    update("UPDATE testPurge2 SET x = 100, str = 'dcf' WHERE ts >= '1970-01-02'");
                    rdr1.openPartition(0);
                    rdr2.openPartition(0);
                }

                runPurgeJob(purgeJob);

                String[] partitions = new String[]{"1970-01-02", "1970-01-03", "1970-01-04"};
                String[] files = new String[]{"str.d", "str.i"};
                assertFilesExist(partitions, "testPurge2", files, "", true);

                runTableVacuum("testPurge1");
                runTableVacuum("testPurge2");
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumSyncFailsQueueSize() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table testPurge as" +
                            " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                            " x," +
                            " rnd_str('a', 'b', 'c', 'd') str," +
                            " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                            " rnd_symbol('1', '2', '3', '4') sym2" +
                            " from long_sequence(5)), index(sym2)" +
                            " timestamp(ts) PARTITION BY DAY"
            );

            try (TableReader rdr = getReader("testPurge")) {
                update("UPDATE testPurge SET x = 100, str='abcd', sym2='EE' WHERE ts >= '1970-01-02'");
                rdr.openPartition(0);

                String[] partitions = new String[]{"1970-01-02", "1970-01-03", "1970-01-04"};
                String[] files = {"sym2.d", "sym2.k", "sym2.v"};
                assertFilesExist(partitions, "testPurge", files, "", true);

                try {
                    runTableVacuum("testPurge");
                    Assert.fail();
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(),
                            "cairo.sql.column.purge.queue.capacity");
                    TestUtils.assertContains(ex.getFlyweightMessage(),
                            "failed to schedule column version purge, queue is full");
                }
            }
        });
    }

    @Test
    public void testVacuumWhenColumnReAdded() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                execute(
                        "create table testPurge as" +
                                " (select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                                " x," +
                                " rnd_str('a', 'b', 'c', 'd') str," +
                                " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                                " rnd_symbol('1', '2', '3', '4') sym2" +
                                " from long_sequence(5)), index(sym2)" +
                                " timestamp(ts) PARTITION BY DAY"
                );
                execute("alter table testPurge drop column x");
                execute("alter table testPurge add column x int");
                execute("insert into testPurge(str,sym1,sym2,x,ts) values('str', 'sym1', 'sym2', 123, '1970-02-01')");

                try (TableReader rdr = getReader("testPurge")) {
                    update("UPDATE testPurge SET str='abcd', sym2='EE',x=1 WHERE ts >= '1970-01-02'");
                    rdr.openPartition(0);
                }

                runPurgeJob(purgeJob);
                String[] partitions = new String[]{"1970-02-01.2"};
                String[] files = {"x.d"};
                assertFilesExist(partitions, "testPurge", files, ".2", true);

                runTableVacuum("testPurge");
                assertFilesExist(partitions, "testPurge", files, ".2", false);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
        });
    }

    @Test
    public void testVacuumWithInvalidFileNames() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                String tableName = "testPurge2";
                String[] partitions = update3ColumnsWithOpenReader(purgeJob, tableName);

                Path path = Path.getThreadLocal(configuration.getDbRoot());
                TableToken tableToken = engine.verifyTableName(tableName);
                path.concat(tableToken).concat(partitions[0]).concat("invalid_file.dk");
                FilesFacade ff = configuration.getFilesFacade();
                ff.touch(path.$());
                path.of(configuration.getDbRoot()).concat(tableToken).concat(partitions[0]).concat("x.d.abcd");
                ff.touch(path.$());

                String[] files = {"x.d"};
                assertFilesExist(partitions, tableName, files, ".2", true);

                runTableVacuum(tableName);
                assertFilesExist(partitions, tableName, files, ".2", false);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());

                path.of(configuration.getDbRoot()).concat(tableToken).concat(partitions[0]).concat("x.d.abcd");
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(tableToken).concat(partitions[0]).concat("invalid_file.dk");
                Assert.assertTrue(ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testVacuumWithInvalidPartitionDirectoryNames() throws Exception {
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                String tableName = "testPurge3";
                String[] partitions = update3ColumnsWithOpenReader(purgeJob, tableName);

                Path path = Path.getThreadLocal(configuration.getDbRoot());
                TableToken tableToken = engine.verifyTableName(tableName);
                path.concat(tableToken).concat("abcd").put(Files.SEPARATOR);
                FilesFacade ff = configuration.getFilesFacade();
                ff.mkdirs(path, configuration.getMkDirMode());

                path.of(configuration.getDbRoot()).concat(tableToken).concat("2020-01-04.abcd").put(Files.SEPARATOR);
                ff.mkdirs(path, configuration.getMkDirMode());

                String[] files = {"x.d"};
                assertFilesExist(partitions, tableName, files, ".2", true);

                runTableVacuum(tableName);
                assertFilesExist(partitions, tableName, files, ".2", false);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());

                path = Path.getThreadLocal(configuration.getDbRoot());
                path.concat(tableToken).concat("abcd").put(Files.SEPARATOR);
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(tableToken).concat("2020-01-04.abcd").put(Files.SEPARATOR);
                Assert.assertTrue(ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testVacuumInMiddleOfUpdatePostingInclude() throws Exception {
        // VACUUM runs while UPDATE writes the .pv file of the new instance U of s. The new .pv name
        // carries U, which the reader of VACUUM does not see yet, so VACUUM leaves it alone.
        final AtomicReference<String> updateValueFile = new AtomicReference<>();
        final AtomicReference<ColumnPurgeJob> purgeJobInstance = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                final String valueFile = updateValueFile.get();
                if (valueFile != null && Utf8s.containsAscii(name, valueFile)) {
                    updateValueFile.set(null);
                    try {
                        runTableVacuum("pt");
                        runPurgeJob(purgeJobInstance.get());
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                createPostingTableOfColumnNameTxnZero("BYPASS WAL", POSTING_INDEX_CLAUSES[0]);
                insertPostingRows();
                final String partitionDir = livePartitionDirs("pt")[0];
                final ArrayList<String> instanceZeroFiles = new ArrayList<>();
                for (String file : listFiles("pt", partitionDir).split(" ")) {
                    if (file.startsWith("s.")) {
                        instanceZeroFiles.add(file);
                    }
                }
                Assert.assertTrue(instanceZeroFiles.toString(), instanceZeroFiles.contains("s.pci.0"));

                final long updateTxn = getTableTxn();
                purgeJobInstance.set(purgeJob);
                updateValueFile.set(Files.SEPARATOR + "s.pv." + updateTxn + ".");
                update("UPDATE pt SET s = 'y' WHERE v = 3");
                Assert.assertNull("VACUUM ran during the UPDATE", updateValueFile.get());
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());

                Assert.assertEquals(updateTxn, getColumnNameTxn("pt", "s", 0));
                final String remaining = listFiles("pt", partitionDir);
                for (String file : instanceZeroFiles) {
                    Assert.assertFalse(file + " in " + remaining, (" " + remaining + " ").contains(" " + file + " "));
                }
                Assert.assertTrue(remaining, hasCoverDataFile(remaining));
                assertPostingRowsOfY("after UPDATE", true, """
                        ts\ts\td\tvc
                        2024-01-01T00:00:00.000000Z\ty\t1.5\ta1
                        2024-01-01T01:00:00.000000Z\ty\t2.5\ta2
                        2024-01-01T02:00:00.000000Z\ty\t3.5\ta3
                        2024-01-01T03:00:00.000000Z\ty\t4.5\ta4
                        2024-01-02T00:00:00.000000Z\ty\t5.5\ta5
                        """);
            }
        });
    }

    @Test
    public void testVacuumKeepsPostingFilesOfColumnConvertedAtTxnZeroNonPartitioned() throws Exception {
        // In the default partition of a table that is not partitioned, a column type change before the
        // first commit writes instance 0 of s next to instance NONE, whose purge a reader defers. s then
        // gets a POSTING INCLUDE index, whose .pc files carry the token 0 that NONE also writes. VACUUM
        // keeps the NONE files rather than purging them along with the .pc files of instance 0.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s VARCHAR, d DOUBLE, vc VARCHAR) TIMESTAMP(ts)");
            try (TableReader ignore = getReader("pt")) {
                execute("ALTER TABLE pt ALTER COLUMN s TYPE SYMBOL");
            }
            execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
            insertPostingRows();
            Assert.assertEquals(0, getColumnNameTxn("pt", "s", 0));
            final String before = listFiles("pt", "default");
            final ArrayList<String> unsealedFiles = new ArrayList<>();
            for (String file : filesOf(before, "s.").split(" ")) {
                if (!file.startsWith("s.pv.") && !isCoverDataFile(file)) {
                    unsealedFiles.add(file);
                }
            }
            Assert.assertEquals("s.d s.d.0 s.i s.pci.0 s.pk.0", String.join(" ", unsealedFiles));
            Assert.assertTrue(before, before.contains(" s.pc0.0."));

            engine.releaseInactive();
            execute("VACUUM TABLE pt");
            Assert.assertEquals(before, listFiles("pt", "default"));
            assertPostingRowsOfY("after VACUUM", true, POSTING_ROWS_OF_Y);

            // the purge that the type change queued removes the files of instance NONE
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
            final ArrayList<String> remaining = new ArrayList<>(Arrays.asList(before.split(" ")));
            remaining.remove("s.d");
            remaining.remove("s.i");
            Assert.assertEquals(String.join(" ", remaining), listFiles("pt", "default"));
            assertPostingRowsOfY("after the purge job", true, POSTING_ROWS_OF_Y);
        });
    }

    @Test
    public void testVacuumKeepsPostingFilesOfIndexReAddedAtTxnZeroNonPartitioned() throws Exception {
        // In the default partition of a table that is not partitioned, DROP INDEX before the first commit
        // writes instance 0 of s next to instance NONE, whose purge a reader defers. ADD INDEX then writes
        // the .pc files of instance 0, with the host token 0 that NONE also writes. VACUUM keeps every
        // file, and the purge that DROP INDEX queued removes only the files of NONE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (d, vc), d DOUBLE, vc VARCHAR) TIMESTAMP(ts)");
            try (TableReader ignore = getReader("pt")) {
                execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            }
            execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
            insertPostingRows();
            Assert.assertEquals(0, getColumnNameTxn("pt", "s", 0));
            final String before = listFiles("pt", "default");
            for (String file : new String[]{"s.d", "s.pk", "s.pv.0", "s.d.0", "s.pk.0", "s.pci.0"}) {
                Assert.assertTrue(file + " in " + before, (" " + before + " ").contains(" " + file + " "));
            }
            Assert.assertTrue(before, before.contains(" s.pc0.0."));

            engine.releaseInactive();
            execute("VACUUM TABLE pt");
            Assert.assertEquals(before, listFiles("pt", "default"));
            assertPostingRowsOfY("after VACUUM", true, POSTING_ROWS_OF_Y);

            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
            final ArrayList<String> remaining = new ArrayList<>(Arrays.asList(before.split(" ")));
            remaining.remove("s.d");
            remaining.remove("s.pk");
            remaining.remove("s.pv.0");
            Assert.assertEquals(String.join(" ", remaining), listFiles("pt", "default"));
            assertPostingRowsOfY("after the purge job", true, POSTING_ROWS_OF_Y);
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesAfterO3Insert() throws Exception {
        // An O3 row rewrites 2024-01-01 into a new directory and reseals the index of s. A merge-append
        // commit, which tests turn on, writes the row into the composite partition of a WAL table in
        // place instead, so ask for the O3 merge that production runs by default.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (boolean isTxnZero : new boolean[]{true, false}) {
                    final String context = walMode + ", txn " + (isTxnZero ? "0" : "NONE");
                    execute("DROP TABLE IF EXISTS pt");
                    if (isTxnZero) {
                        createPostingTableOfColumnNameTxnZero(walMode, POSTING_INDEX_CLAUSES[0]);
                    } else {
                        createPostingTableOfColumnNameTxnNone(walMode, POSTING_INDEX_CLAUSES[0]);
                    }
                    execute("""
                            INSERT INTO pt (v, ts, s, d, vc) VALUES
                            (1, '2024-01-01T01:00:00.000000Z', 'y', 1.5, 'a1'),
                            (3, '2024-01-01T03:00:00.000000Z', 'y', 3.5, 'a3'),
                            (4, '2024-01-02T00:00:00.000000Z', 'y', 4.5, 'a4')""");
                    drainWalQueue();
                    final String dirBeforeO3 = livePartitionDirs("pt")[0];
                    execute("INSERT INTO pt (v, ts, s, d, vc) VALUES (2, '2024-01-01T02:00:00.000000Z', 'y', 2.5, 'a2')");
                    drainWalQueue();
                    Assert.assertNotEquals(context, dirBeforeO3, livePartitionDirs("pt")[0]);
                    assertVacuumKeepsPostingFiles(context, true, """
                            ts\ts\td\tvc
                            2024-01-01T01:00:00.000000Z\ty\t1.5\ta1
                            2024-01-01T02:00:00.000000Z\ty\t2.5\ta2
                            2024-01-01T03:00:00.000000Z\ty\t3.5\ta3
                            2024-01-02T00:00:00.000000Z\ty\t4.5\ta4
                            """);
                }
            }
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesInParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (boolean isTxnZero : new boolean[]{true, false}) {
                    final String context = walMode + ", txn " + (isTxnZero ? "0" : "NONE");
                    execute("DROP TABLE IF EXISTS pt");
                    if (isTxnZero) {
                        createPostingTableOfColumnNameTxnZero(walMode, POSTING_INDEX_CLAUSES[0]);
                    } else {
                        createPostingTableOfColumnNameTxnNone(walMode, POSTING_INDEX_CLAUSES[0]);
                    }
                    insertPostingRows();
                    execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    drainWalQueue();
                    final String parquetDir = livePartitionDirs("pt")[0];
                    Assert.assertTrue(context, listFiles("pt", parquetDir).contains("data.parquet"));
                    assertVacuumKeepsPostingFiles(context + ", parquet", true, POSTING_ROWS_OF_Y);

                    execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                    drainWalQueue();
                    Assert.assertFalse(context, listFiles("pt", livePartitionDirs("pt")[0]).contains("data.parquet"));
                    assertVacuumKeepsPostingFiles(context + ", native again", true, POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesNonPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isTxnZero : new boolean[]{true, false}) {
                final String context = "txn " + (isTxnZero ? "0" : "NONE");
                execute("DROP TABLE IF EXISTS pt");
                if (isTxnZero) {
                    execute("CREATE TABLE pt (v INT, ts TIMESTAMP) TIMESTAMP(ts)");
                    execute("ALTER TABLE pt ADD COLUMN s SYMBOL");
                    execute("ALTER TABLE pt ADD COLUMN d DOUBLE");
                    execute("ALTER TABLE pt ADD COLUMN vc VARCHAR");
                    execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
                } else {
                    execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (d, vc), d DOUBLE, vc VARCHAR) TIMESTAMP(ts)");
                }
                insertPostingRows();
                Assert.assertEquals(context, isTxnZero ? 0 : TableUtils.COLUMN_NAME_TXN_NONE, getColumnNameTxn("pt", "s", 0));
                Assert.assertArrayEquals(context, new String[]{"default"}, livePartitionDirs("pt"));
                assertVacuumKeepsPostingFiles(context, true, POSTING_ROWS_OF_Y);
            }
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesOfColumnNameTxnNone() throws Exception {
        // s is declared in CREATE TABLE, so its column name txn is NONE: s.pv.<seal> carries no txn
        // segment and its .pc files carry the token 0.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (String indexClause : POSTING_INDEX_CLAUSES) {
                    final String context = walMode + ", " + indexClause;
                    execute("DROP TABLE IF EXISTS pt");
                    createPostingTableOfColumnNameTxnNone(walMode, indexClause);
                    insertPostingRows();
                    Assert.assertEquals(context, TableUtils.COLUMN_NAME_TXN_NONE, getColumnNameTxn("pt", "s", 0));
                    assertVacuumKeepsPostingFiles(context, indexClause.contains("INCLUDE"), POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesOfColumnNameTxnZero() throws Exception {
        // s is the first column added to the empty table, so its column name txn is 0 and its file
        // names have two txn segments: s.pv.0.<seal> and s.pc<i>.0.<coveredTxn>.<seal>.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (String indexClause : POSTING_INDEX_CLAUSES) {
                    final String context = walMode + ", " + indexClause;
                    execute("DROP TABLE IF EXISTS pt");
                    createPostingTableOfColumnNameTxnZero(walMode, indexClause);
                    insertPostingRows();
                    Assert.assertEquals(context, 0, getColumnNameTxn("pt", "s", 0));
                    assertVacuumKeepsPostingFiles(context, indexClause.contains("INCLUDE"), POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesOfNonAsciiColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("ALTER TABLE pt ADD COLUMN сим SYMBOL");
            execute("ALTER TABLE pt ADD COLUMN d DOUBLE");
            execute("ALTER TABLE pt ALTER COLUMN сим ADD INDEX TYPE POSTING INCLUDE (d)");
            execute("""
                    INSERT INTO pt (v, ts, сим, d) VALUES
                    (1, '2024-01-01T00:00:00.000000Z', 'y', 1.5),
                    (2, '2024-01-01T01:00:00.000000Z', 'x', 2.5),
                    (3, '2024-01-02T00:00:00.000000Z', 'y', 3.5)""");
            Assert.assertEquals(0, getColumnNameTxn("pt", "сим", 0));
            final String partitionDir = livePartitionDirs("pt")[0];
            final String before = listFiles("pt", partitionDir);
            Assert.assertTrue(before, before.contains("сим.pc0.0."));

            final int outstandingPurgeTasks = vacuumAndPurge();
            Assert.assertEquals(before, listFiles("pt", partitionDir));
            Assert.assertEquals(0, outstandingPurgeTasks);
            assertQuery("SELECT ts, сим, d FROM pt WHERE сим = 'y'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanContaining("CoveringIndex on: сим with: ts, d")
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Index Scan | pt    |       1 |
                            -------------------------------------
                            
                              0 - keys: сим = 'y'
                                  covering index: сим
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tсим\td
                            2024-01-01T00:00:00.000000Z\ty\t1.5
                            2024-01-02T00:00:00.000000Z\ty\t3.5
                            """);
        });
    }

    @Test
    public void testVacuumKeepsPostingIncludeFilesWithStrayFiles() throws Exception {
        // Names that look like files of s but parse to no txn stay on disk, as x.d.abcd does in
        // testVacuumWithInvalidFileNames, and do not make VACUUM purge the live files of s.
        assertMemoryLeak(() -> {
            for (boolean isTxnZero : new boolean[]{true, false}) {
                final String context = "txn " + (isTxnZero ? "0" : "NONE");
                execute("DROP TABLE IF EXISTS pt");
                if (isTxnZero) {
                    createPostingTableOfColumnNameTxnZero("BYPASS WAL", POSTING_INDEX_CLAUSES[0]);
                } else {
                    createPostingTableOfColumnNameTxnNone("BYPASS WAL", POSTING_INDEX_CLAUSES[0]);
                }
                insertPostingRows();
                final FilesFacade ff = configuration.getFilesFacade();
                final Path path = Path.getThreadLocal(configuration.getDbRoot());
                final TableToken tableToken = engine.verifyTableName("pt");
                for (String partitionDir : livePartitionDirs("pt")) {
                    for (String stray : new String[]{"s.d.", "s.d.junk", "s.pv.junk", "s.pc0.x", "s.pv.1.2.3"}) {
                        path.of(configuration.getDbRoot()).concat(tableToken).concat(partitionDir).concat(stray);
                        Assert.assertTrue(ff.touch(path.$()));
                    }
                }
                assertVacuumKeepsPostingFiles(context, true, POSTING_ROWS_OF_Y);
            }
        });
    }

    @Test
    public void testVacuumPostingIndexOnEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (d, vc), d DOUBLE, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String before = listFiles("pt", "");
            Assert.assertTrue(before, before.contains("s.c s.k s.o s.v"));
            Assert.assertEquals(0, vacuumAndPurge());
            Assert.assertEquals(before, listFiles("pt", ""));
            Assert.assertEquals(0, livePartitionDirs("pt").length);
            assertQuery("SELECT ts, s, d, vc FROM pt WHERE s = 'y'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("CoveringIndex on: s with: ts, d, vc")
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Index Scan | pt    |       1 |
                            -------------------------------------
                            
                              0 - keys: s = 'y'
                                  covering index: s
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("ts\ts\td\tvc\n");
        });
    }

    @Test
    public void testVacuumPostingStaleSidecarRemoveFails() throws Exception {
        // The first removal of an orphan .pc file of an old instance of s fails; the column purge job
        // removes it on retry.
        final AtomicReference<String> failingFile = new AtomicReference<>();
        final AtomicInteger failedRemoveCount = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                final String file = failingFile.get();
                if (file != null && Utf8s.endsWithAscii(name, file)) {
                    failingFile.set(null);
                    failedRemoveCount.incrementAndGet();
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            final StalePostingInstance stale = createStalePostingInstance();
            failingFile.set(Files.SEPARATOR + stale.coverDataFile);
            final int outstandingPurgeTasks = vacuumAndPurge();
            Assert.assertEquals(1, failedRemoveCount.get());
            Assert.assertEquals(stale.liveFiles, listFiles("pt", stale.partitionDir));
            Assert.assertEquals(0, outstandingPurgeTasks);
            assertPostingRowsOfY("after the retry", true, stale.rowsOfY);
        });
    }

    @Test
    public void testVacuumPostingCoverInfoRemoveFails() throws Exception {
        // VACUUM cannot remove the orphan .pci file of an old instance of s the first time, while it
        // removes the orphan .pv and .pc files of that instance; the column purge job removes the .pci
        // file on retry.
        final AtomicReference<String> failingFile = new AtomicReference<>();
        final AtomicInteger failedRemoveCount = new AtomicInteger();
        assertMemoryLeak(newOrphanPurgeFilesFacade(new ArrayList<>(), failingFile, failedRemoveCount), () -> {
            final StalePostingInstance stale = createStalePostingInstance();
            final String coverInfoFile;
            try (Path path = new Path()) {
                coverInfoFile = fileName(PostingIndexUtils.coverInfoFileName(path.of(""), "s", stale.staleTxn));
                path.of(configuration.getDbRoot()).concat(engine.verifyTableName("pt")).concat(stale.partitionDir).concat(coverInfoFile);
                Assert.assertTrue(configuration.getFilesFacade().touch(path.$()));
            }
            Assert.assertEquals("s.pci." + stale.staleTxn, coverInfoFile);
            failingFile.set(Files.SEPARATOR + coverInfoFile);

            vacuumTablePt();
            Assert.assertEquals(1, failedRemoveCount.get());
            Assert.assertEquals(sortedFiles(stale.liveFiles, coverInfoFile), listFiles("pt", stale.partitionDir));

            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
            Assert.assertEquals(1, failedRemoveCount.get());
            Assert.assertEquals(stale.liveFiles, listFiles("pt", stale.partitionDir));
            assertPostingRowsOfY("after the retry", true, stale.rowsOfY);
        });
    }

    @Test
    public void testVacuumPurgesOrphanCoverInfoFile() throws Exception {
        // An orphan .pci file, the only file left of a stale instance of s, as an earlier version could
        // leave it: s.pci.1 where s has the column name txn NONE, and s.pci where UPDATE moved s past
        // NONE. VACUUM removes it from native and parquet partitions and from the default partition of a
        // table that is not partitioned, without removing a directory, and keeps the live files.
        final ArrayList<String> directoryRemovals = new ArrayList<>();
        assertMemoryLeak(newOrphanPurgeFilesFacade(directoryRemovals, new AtomicReference<>(), new AtomicInteger()), () -> {
            for (String walMode : WAL_MODES) {
                for (String layout : new String[]{"DAY", "NONE", "PARQUET", "UPDATED"}) {
                    if (layout.equals("NONE") && walMode.equals("WAL")) {
                        // a WAL table is always partitioned
                        continue;
                    }
                    final String context = walMode + ", " + layout;
                    execute("DROP TABLE IF EXISTS pt");
                    execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE " + POSTING_INDEX_CLAUSES[0]
                            + ", d DOUBLE, vc VARCHAR) TIMESTAMP(ts) PARTITION BY " + (layout.equals("NONE") ? "NONE " : "DAY ") + walMode);
                    insertPostingRows();
                    if (layout.equals("PARQUET")) {
                        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                        drainWalQueue();
                    } else if (layout.equals("UPDATED")) {
                        // rewrites s in 2024-01-01 with the same value; no reader, so the writer
                        // removes the instance NONE there, or under ADAPTIVE, whose save points
                        // still name it, leaves it to the purge job
                        update("UPDATE pt SET s = 'x' WHERE v = 3");
                        drainWalQueue();
                        releaseSavePointHolds("pt");
                        try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                            runPurgeJob(purgeJob);
                            Assert.assertEquals(context, 0, purgeJob.getOutstandingPurgeTasks());
                        }
                    }
                    final String[] partitionDirs = livePartitionDirs("pt");
                    Assert.assertEquals(context, layout.equals("NONE") ? 1 : 2, partitionDirs.length);
                    Assert.assertEquals(context, layout.equals("PARQUET"), listFiles("pt", partitionDirs[0]).contains("data.parquet"));
                    // txn 1 is committed and is not the column name txn of s in any partition
                    final long staleTxn = 1;
                    Assert.assertTrue(context, getTableTxn() > staleTxn);
                    final String[] liveFiles = new String[partitionDirs.length];
                    final String[] orphanFiles = new String[partitionDirs.length];
                    try (Path path = new Path()) {
                        for (int i = 0; i < partitionDirs.length; i++) {
                            final long columnNameTxn = getColumnNameTxn("pt", "s", i);
                            if (layout.equals("UPDATED") && i == 0) {
                                Assert.assertTrue(context, columnNameTxn > staleTxn);
                            } else {
                                Assert.assertEquals(context, TableUtils.COLUMN_NAME_TXN_NONE, columnNameTxn);
                            }
                            orphanFiles[i] = fileName(PostingIndexUtils.coverInfoFileName(
                                    path.of(""), "s", columnNameTxn == TableUtils.COLUMN_NAME_TXN_NONE ? staleTxn : TableUtils.COLUMN_NAME_TXN_NONE
                            ));
                            liveFiles[i] = listFiles("pt", partitionDirs[i]);
                            Assert.assertFalse(context + ", " + liveFiles[i], (" " + liveFiles[i] + " ").contains(" " + orphanFiles[i] + " "));
                            path.of(configuration.getDbRoot()).concat(engine.verifyTableName("pt")).concat(partitionDirs[i]).concat(orphanFiles[i]);
                            Assert.assertTrue(context, configuration.getFilesFacade().touch(path.$()));
                            Assert.assertEquals(context, sortedFiles(liveFiles[i], orphanFiles[i]), listFiles("pt", partitionDirs[i]));
                        }
                    }
                    Assert.assertEquals(context, layout.equals("UPDATED") ? "s.pci" : "s.pci.1", orphanFiles[0]);

                    vacuumTablePt();
                    Assert.assertEquals(context, "[]", directoryRemovals.toString());
                    for (int i = 0; i < partitionDirs.length; i++) {
                        Assert.assertEquals(context + ", " + partitionDirs[i], liveFiles[i], listFiles("pt", partitionDirs[i]));
                    }
                    try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                        runPurgeJob(purgeJob);
                        Assert.assertEquals(context, 0, purgeJob.getOutstandingPurgeTasks());
                    }
                    for (int i = 0; i < partitionDirs.length; i++) {
                        Assert.assertEquals(context + ", " + partitionDirs[i], liveFiles[i], listFiles("pt", partitionDirs[i]));
                    }
                    assertPostingRowsOfY(context, true, POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumPurgesOrphanIndexFilesOfEveryPartition() throws Exception {
        // UPDATE with an open reader leaves the old instance of each updated column in every partition.
        // The test then deletes the column file of each, and the .pk of s, so that only these remain:
        // the .pci, .pv and .pc files of s, the .k and .v files of b, the .i files of w and str, and
        // the .d of x. VACUUM alone removes all of them, in every partition, without removing a directory.
        final ArrayList<String> directoryRemovals = new ArrayList<>();
        assertMemoryLeak(newOrphanPurgeFilesFacade(directoryRemovals, new AtomicReference<>(), new AtomicInteger()), () -> {
            for (String walMode : WAL_MODES) {
                for (String partitionBy : new String[]{"DAY", "NONE"}) {
                    if (partitionBy.equals("NONE") && walMode.equals("WAL")) {
                        // a WAL table is always partitioned
                        continue;
                    }
                    for (String indexClause : POSTING_INDEX_CLAUSES) {
                        final String context = walMode + ", " + partitionBy + ", " + indexClause;
                        final OrphanIndexFiles orphans = createOrphanIndexFiles(context, walMode, partitionBy, indexClause);
                        Assert.assertEquals(context, partitionBy.equals("DAY") ? 3 : 1, orphans.partitionDirs.length);

                        vacuumTablePt();
                        Assert.assertEquals(context, "[]", directoryRemovals.toString());
                        orphans.assertLiveFilesOnly(context + ", after VACUUM");

                        try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                            // replays the purge tasks of the UPDATE
                            runPurgeJob(purgeJob);
                            Assert.assertEquals(context, 0, purgeJob.getOutstandingPurgeTasks());
                        }
                        orphans.assertLiveFilesOnly(context + ", after the purge job");
                        Assert.assertEquals(context, "[]", directoryRemovals.toString());
                        assertOrphanIndexFilesTableRows(context, !indexClause.equals("POSTING"));
                    }
                }
            }
        });
    }

    @Test
    public void testVacuumPurgesOrphanPostingFilesOfParquetPartition() throws Exception {
        // Orphan .pv and .pc files of a stale instance of s in a parquet partition and in a native one.
        // VACUUM alone removes both sets, without removing a directory.
        final ArrayList<String> directoryRemovals = new ArrayList<>();
        assertMemoryLeak(newOrphanPurgeFilesFacade(directoryRemovals, new AtomicReference<>(), new AtomicInteger()), () -> {
            for (String walMode : WAL_MODES) {
                execute("DROP TABLE IF EXISTS pt");
                createPostingTableOfColumnNameTxnNone(walMode, POSTING_INDEX_CLAUSES[0]);
                insertPostingRows();
                execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                drainWalQueue();
                final String[] partitionDirs = livePartitionDirs("pt");
                Assert.assertEquals(walMode, 2, partitionDirs.length);
                Assert.assertTrue(walMode, listFiles("pt", partitionDirs[0]).contains("data.parquet"));
                Assert.assertFalse(walMode, listFiles("pt", partitionDirs[1]).contains("data.parquet"));
                // txn 1 is committed and is not the column name txn of s or d in either partition
                final long staleTxn = 1;
                Assert.assertTrue(walMode, getTableTxn() > staleTxn);
                final String[] liveFiles = new String[2];
                try (Path path = new Path()) {
                    final String valueFile = fileName(PostingIndexUtils.valueFileName(path.of(""), "s", staleTxn, 0));
                    final String coverDataFile = fileName(PostingIndexUtils.coverDataFileName(path.of(""), "s", 0, staleTxn, TableUtils.COLUMN_NAME_TXN_NONE, 0));
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(walMode, TableUtils.COLUMN_NAME_TXN_NONE, getColumnNameTxn("pt", "s", i));
                        liveFiles[i] = listFiles("pt", partitionDirs[i]);
                        Assert.assertTrue(walMode + ", " + liveFiles[i], hasCoverDataFile(liveFiles[i]));
                        path.of(configuration.getDbRoot()).concat(engine.verifyTableName("pt")).concat(partitionDirs[i]);
                        final int pathLen = path.size();
                        Assert.assertTrue(configuration.getFilesFacade().touch(path.trimTo(pathLen).concat(valueFile).$()));
                        Assert.assertTrue(configuration.getFilesFacade().touch(path.trimTo(pathLen).concat(coverDataFile).$()));
                        Assert.assertEquals(walMode, sortedFiles(liveFiles[i], valueFile, coverDataFile), listFiles("pt", partitionDirs[i]));
                    }
                }

                vacuumTablePt();
                Assert.assertEquals(walMode, "[]", directoryRemovals.toString());
                for (int i = 0; i < 2; i++) {
                    Assert.assertEquals(walMode + ", " + partitionDirs[i], liveFiles[i], listFiles("pt", partitionDirs[i]));
                }
                try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                    runPurgeJob(purgeJob);
                    Assert.assertEquals(walMode, 0, purgeJob.getOutstandingPurgeTasks());
                }
                for (int i = 0; i < 2; i++) {
                    Assert.assertEquals(walMode + ", " + partitionDirs[i], liveFiles[i], listFiles("pt", partitionDirs[i]));
                }
                assertPostingRowsOfY(walMode, true, POSTING_ROWS_OF_Y);
            }
        });
    }

    @Test
    public void testVacuumPurgesOrphanPostingFilesWhenMiddlePartitionRemoveFails() throws Exception {
        // The removal of an orphan .pv file of s in the middle one of three partitions fails once. VACUUM
        // removes the orphan files of the other two partitions and of the rest of the middle one, and the
        // column purge job removes the failed file on retry.
        final ArrayList<String> directoryRemovals = new ArrayList<>();
        final AtomicReference<String> failingFile = new AtomicReference<>();
        final AtomicInteger failedRemoveCount = new AtomicInteger();
        assertMemoryLeak(newOrphanPurgeFilesFacade(directoryRemovals, failingFile, failedRemoveCount), () -> {
            final String context = POSTING_INDEX_CLAUSES[0];
            final OrphanIndexFiles orphans = createOrphanIndexFiles(context, "BYPASS WAL", "DAY", POSTING_INDEX_CLAUSES[0]);
            Assert.assertEquals(3, orphans.partitionDirs.length);
            // VACUUM reads the token 0 in the .pc names of the old instance as txn 0 and purges that txn
            // too, which removes the same .pc files again; only the old instance owns its .pv files
            final String orphanValueFile = "s.pv.1";
            Assert.assertTrue((" " + listFiles("pt", orphans.partitionDirs[1]) + " ").contains(" " + orphanValueFile + " "));
            failingFile.set(orphans.partitionDirs[1] + Files.SEPARATOR + orphanValueFile);

            vacuumTablePt();
            Assert.assertEquals("[]", directoryRemovals.toString());
            Assert.assertEquals(1, failedRemoveCount.get());
            Assert.assertEquals(orphans.liveFiles[0], listFiles("pt", orphans.partitionDirs[0]));
            Assert.assertEquals(sortedFiles(orphans.liveFiles[1], orphanValueFile), listFiles("pt", orphans.partitionDirs[1]));
            Assert.assertEquals(orphans.liveFiles[2], listFiles("pt", orphans.partitionDirs[2]));

            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
            orphans.assertLiveFilesOnly("after the retry");
            Assert.assertEquals(1, failedRemoveCount.get());
            Assert.assertEquals("[]", directoryRemovals.toString());
            assertOrphanIndexFilesTableRows(context, true);
        });
    }

    @Test
    public void testVacuumPurgesPostingFilesOfReAddedColumn() throws Exception {
        // s is dropped while a reader holds the table, so its NONE instance stays on disk, and added back
        // as a new instance T. VACUUM removes the NONE files and keeps those of T.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                execute("DROP TABLE IF EXISTS pt");
                createPostingTableOfColumnNameTxnNone(walMode, POSTING_INDEX_CLAUSES[0]);
                insertPostingRows();
                final String[] partitionDirs = livePartitionDirs("pt");
                Assert.assertEquals(walMode, 2, partitionDirs.length);
                // the files of instance NONE
                final String[] staleFiles = new String[2];
                for (int i = 0; i < 2; i++) {
                    staleFiles[i] = filesOf(listFiles("pt", partitionDirs[i]), "s.");
                    Assert.assertTrue(walMode + ", " + staleFiles[i], hasCoverDataFile(staleFiles[i]));
                }
                Assert.assertTrue(walMode, (" " + staleFiles[0] + " ").contains(" s.d s.pc0.0."));
                Assert.assertTrue(walMode, (" " + staleFiles[0] + " ").contains(" s.pci s.pk s.pv."));
                try (TableReader ignore = getReader("pt")) {
                    execute("ALTER TABLE pt DROP COLUMN s");
                    drainWalQueue();
                }
                execute("ALTER TABLE pt ADD COLUMN s SYMBOL");
                execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
                drainWalQueue();
                execute("INSERT INTO pt (v, ts, s, d, vc) VALUES (6, '2024-01-01T05:00:00.000000Z', 'y', 6.5, 'a6')");
                drainWalQueue();
                final long columnNameTxn = getColumnNameTxn("pt", "s", 0);
                Assert.assertTrue(walMode, columnNameTxn > 0);
                Assert.assertArrayEquals(walMode, partitionDirs, livePartitionDirs("pt"));

                final String[] expected = new String[2];
                for (int i = 0; i < 2; i++) {
                    final ArrayList<String> files = new ArrayList<>(Arrays.asList(listFiles("pt", partitionDirs[i]).split(" ")));
                    files.removeAll(Arrays.asList(staleFiles[i].split(" ")));
                    expected[i] = String.join(" ", files);
                }
                // 2024-01-01 keeps the files of instance T
                Assert.assertTrue(walMode + ", " + expected[0], expected[0].contains("s.pci." + columnNameTxn));

                engine.releaseInactive();
                // under ADAPTIVE VACUUM removes no version a save point still names
                releaseSavePointHolds("pt");
                execute("VACUUM TABLE pt");
                for (int i = 0; i < 2; i++) {
                    Assert.assertEquals(walMode + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                }
                try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                    runPurgeJob(purgeJob);
                    Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
                }
                for (int i = 0; i < 2; i++) {
                    Assert.assertEquals(walMode + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                }
                assertPostingRowsOfY(walMode, true, """
                        ts\ts\td\tvc
                        2024-01-01T05:00:00.000000Z\ty\t6.5\ta6
                        """);
                assertQuery("SELECT v, s FROM pt")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\ts
                                1\t
                                2\t
                                3\t
                                4\t
                                6\ty
                                5\t
                                """);
            }
        });
    }

    @Test
    public void testVacuumPurgesStaleFilesOfColumnConvertedAtTxnZeroNonPartitioned() throws Exception {
        // Same shape as testVacuumKeepsPostingFilesOfColumnConvertedAtTxnZeroNonPartitioned with a column
        // that has no POSTING index: VACUUM purges the file of instance NONE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP, x INT) TIMESTAMP(ts)");
            try (TableReader ignore = getReader("pt")) {
                execute("ALTER TABLE pt ALTER COLUMN x TYPE LONG");
            }
            execute("INSERT INTO pt (v, ts, x) VALUES (1, '2024-01-01T00:00:00.000000Z', 10), (2, '2024-01-02T00:00:00.000000Z', 20)");
            Assert.assertEquals(0, getColumnNameTxn("pt", "x", 0));
            Assert.assertEquals("x.d x.d.0", filesOf(listFiles("pt", "default"), "x."));

            engine.releaseInactive();
            execute("VACUUM TABLE pt");
            Assert.assertEquals("x.d.0", filesOf(listFiles("pt", "default"), "x."));
            assertQuery("SELECT v, ts, x FROM pt")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            v\tts\tx
                            1\t2024-01-01T00:00:00.000000Z\t10
                            2\t2024-01-02T00:00:00.000000Z\t20
                            """);
        });
    }

    @Test
    public void testVacuumPurgesStalePostingSealedFiles() throws Exception {
        // Orphan .pv and .pc files of an old instance of s, whose .pk and .d are already gone.
        assertMemoryLeak(() -> {
            final StalePostingInstance stale = createStalePostingInstance();
            final int outstandingPurgeTasks = vacuumAndPurge();
            Assert.assertEquals(stale.liveFiles, listFiles("pt", stale.partitionDir));
            Assert.assertEquals(0, outstandingPurgeTasks);
            assertPostingRowsOfY("after VACUUM", true, stale.rowsOfY);
        });
    }

    @Test
    public void testVacuumPurgesStaleRootSymbolFilesOfTxnNone() throws Exception {
        // A symbol capacity change before the first commit writes the symbol table files of txn 0 next
        // to the CREATE TABLE ones of txn NONE. VACUUM purges the NONE files in the table root, also for
        // a POSTING column, whose root files carry no posting index.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (boolean isPosting : new boolean[]{true, false}) {
                    final String context = walMode + (isPosting ? ", POSTING" : ", no index");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL" + (isPosting ? " INDEX TYPE POSTING INCLUDE (d, vc)" : "")
                            + ", d DOUBLE, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                    try (TableReader ignore = getReader("pt")) {
                        execute("ALTER TABLE pt ALTER COLUMN s SYMBOL CAPACITY 1024");
                        drainWalQueue();
                    }
                    final String[] noneFiles;
                    final String[] zeroFiles;
                    try (Path path = new Path(); TableReader reader = getReader("pt")) {
                        final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex("s"));
                        Assert.assertEquals(context, 0, reader.getColumnVersionReader().getSymbolTableNameTxn(writerIndex));
                        noneFiles = symbolTableFiles(path, TableUtils.COLUMN_NAME_TXN_NONE);
                        zeroFiles = symbolTableFiles(path, 0);
                    }
                    Assert.assertEquals(context, sortedFiles(String.join(" ", noneFiles), String.join(" ", zeroFiles)), filesOf(listFiles("pt", ""), "s."));

                    insertPostingRows();
                    final String partitionDir = livePartitionDirs("pt")[0];
                    final String partitionFiles = listFiles("pt", partitionDir);
                    Assert.assertEquals(context, isPosting, hasCoverDataFile(partitionFiles));
                    engine.releaseInactive();
                    // under ADAPTIVE VACUUM removes no version a save point still names
                    releaseSavePointHolds("pt");
                    execute("VACUUM TABLE pt");
                    Assert.assertEquals(context, String.join(" ", zeroFiles), filesOf(listFiles("pt", ""), "s."));
                    try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                        runPurgeJob(purgeJob);
                        Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
                    }
                    Assert.assertEquals(context, String.join(" ", zeroFiles), filesOf(listFiles("pt", ""), "s."));
                    Assert.assertEquals(context, partitionFiles, listFiles("pt", partitionDir));
                    assertPostingRowsOfY(context, isPosting, POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumKeepsCoverFilesOfConcurrentPostingIndexOnInstanceZero() throws Exception {
        // In the default partition of a table that is not partitioned, DROP INDEX before the first commit
        // writes instance 0 of s next to instance NONE, whose purge the full purge queue drops. ADD INDEX
        // TYPE POSTING INCLUDE runs on instance 0 while VACUUM lists the partition, under a reader that
        // does not see the index yet. Its .pc files carry the host token 0 that NONE also writes. VACUUM
        // purges the POSTING files of NONE and keeps every file of instance 0.
        final AtomicReference<String> concurrentAlter = new AtomicReference<>();
        final ArrayList<String> listingsAfterAlter = new ArrayList<>();
        assertMemoryLeak(newConcurrentAlterFilesFacade(concurrentAlter, listingsAfterAlter), () -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (d, vc), d DOUBLE, vc VARCHAR) TIMESTAMP(ts)");
            alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            insertPostingRows();
            Assert.assertEquals(0, getColumnNameTxn("pt", "s", 0));
            final String staleFiles = filesOfInstance(listFiles("pt", "default"), "s", TableUtils.COLUMN_NAME_TXN_NONE);
            assertHasFiles("instance NONE", staleFiles, "s.d", "s.pk", "s.pv.");
            Assert.assertFalse(staleFiles, hasCoverDataFile(staleFiles));

            concurrentAlter.set("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
            vacuumTablePt();
            Assert.assertNull(concurrentAlter.get());
            Assert.assertEquals(1, listingsAfterAlter.size());
            final String listingAfterAlter = listingsAfterAlter.get(0);
            final String filesOfInstanceZero = filesOf(withoutFiles(listingAfterAlter, staleFiles), "s.");
            assertHasFiles("instance 0", filesOfInstanceZero, "s.d.0", "s.pc0.0.", "s.pci.0", "s.pk.0", "s.pv.0.");

            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
            }
            Assert.assertEquals(withoutFiles(listingAfterAlter, staleFiles), listFiles("pt", "default"));
            assertPostingRowsOfY("after VACUUM", true, POSTING_ROWS_OF_Y);
        });
    }

    @Test
    public void testVacuumKeepsCoverFilesOfConcurrentPostingIndexOnTxnNoneColumn() throws Exception {
        // s comes from CREATE TABLE (column name txn NONE) without an index. ADD INDEX TYPE POSTING
        // INCLUDE runs while VACUUM lists the first partition, under a reader that does not see the index
        // yet. The .pc files of the new index carry the host token 0, which VACUUM parses as txn 0, and
        // VACUUM keeps them as files of the live instance NONE.
        final AtomicReference<String> concurrentAlter = new AtomicReference<>();
        final ArrayList<String> listingsAfterAlter = new ArrayList<>();
        assertMemoryLeak(newConcurrentAlterFilesFacade(concurrentAlter, listingsAfterAlter), () -> {
            for (String walMode : WAL_MODES) {
                for (boolean isParquet : new boolean[]{false, true}) {
                    final String context = walMode + (isParquet ? ", parquet" : ", native");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL, d DOUBLE, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                    insertPostingRows();
                    if (isParquet) {
                        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                        drainWalQueue();
                    }
                    final String[] partitionDirs = livePartitionDirs("pt");
                    Assert.assertEquals(context, 2, partitionDirs.length);
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(context, TableUtils.COLUMN_NAME_TXN_NONE, getColumnNameTxn("pt", "s", i));
                        Assert.assertEquals(context, isParquet && i == 0 ? "" : "s.d", filesOf(listFiles("pt", partitionDirs[i]), "s."));
                    }

                    listingsAfterAlter.clear();
                    concurrentAlter.set("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
                    vacuumTablePt();
                    Assert.assertNull(context, concurrentAlter.get());
                    Assert.assertEquals(context, 2, listingsAfterAlter.size());
                    Assert.assertArrayEquals(context, partitionDirs, livePartitionDirs("pt"));
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(context, TableUtils.COLUMN_NAME_TXN_NONE, getColumnNameTxn("pt", "s", i));
                        // the files of the new index of instance NONE: .pk, .pci and .pv carry no txn, the
                        // .pc files the host token 0
                        final String filesOfS = filesOf(listingsAfterAlter.get(i), "s.");
                        assertHasFiles(context, filesOfS, "s.pc0.0.", "s.pci", "s.pk", "s.pv.");
                        Assert.assertEquals(context + ", " + filesOfS, !(isParquet && i == 0), filesOfS.startsWith("s.d "));
                    }

                    try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                        runPurgeJob(purgeJob);
                        Assert.assertEquals(context, 0, purgeJob.getOutstandingPurgeTasks());
                    }
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(context + ", " + partitionDirs[i], listingsAfterAlter.get(i), listFiles("pt", partitionDirs[i]));
                    }
                    assertPostingRowsOfY(context, true, POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumKeepsLivePostingFilesOfReIndexedColumn() throws Exception {
        // DROP INDEX moves s to a new instance L, whose purge of instance NONE the full purge queue drops,
        // and ADD INDEX TYPE POSTING INCLUDE indexes L. VACUUM removes the files of NONE and keeps L.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (boolean isParquet : new boolean[]{false, true}) {
                    final String context = walMode + (isParquet ? ", parquet" : ", native");
                    final String[] partitionDirs = createStaleInstanceNone(context, walMode, POSTING_INDEX_CLAUSES[0], isParquet);
                    final String[] staleFiles = staleFilesOfInstanceNone(context, partitionDirs);
                    alterWithFullPurgeQueue(
                            "ALTER TABLE pt ALTER COLUMN s DROP INDEX",
                            "ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)"
                    );
                    final String[] expected = new String[2];
                    for (int i = 0; i < 2; i++) {
                        final long liveTxn = getColumnNameTxn("pt", "s", i);
                        Assert.assertTrue(context, liveTxn > 0);
                        final String listing = listFiles("pt", partitionDirs[i]);
                        Assert.assertEquals(context, staleFiles[i], filesOfInstance(listing, "s", TableUtils.COLUMN_NAME_TXN_NONE));
                        expected[i] = withoutFiles(listing, staleFiles[i]);
                        final String liveFiles = filesOfInstance(listing, "s", liveTxn);
                        Assert.assertEquals(context, liveFiles, filesOf(expected[i], "s."));
                        assertHasFiles(context, liveFiles, "s.pc0." + liveTxn + ".", "s.pci." + liveTxn, "s.pk." + liveTxn, "s.pv." + liveTxn + ".");
                    }

                    Assert.assertEquals(context, 0, vacuumAndPurge());
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(context + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                    }
                    assertPostingRowsOfY(context, true, POSTING_ROWS_OF_Y);
                }
            }
        });
    }

    @Test
    public void testVacuumPurgesPostingFilesOfDroppedColumn() throws Exception {
        // DROP COLUMN s, whose purge the full purge queue drops, leaves every file of s in the partitions,
        // the POSTING files among them, and the symbol table files in the table root. VACUUM removes them.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (boolean isParquet : new boolean[]{false, true}) {
                    final String context = walMode + (isParquet ? ", parquet" : ", native");
                    final String[] partitionDirs = createStaleInstanceNone(context, walMode, POSTING_INDEX_CLAUSES[0], isParquet);
                    final String[] staleFiles = staleFilesOfInstanceNone(context, partitionDirs);
                    alterWithFullPurgeQueue("ALTER TABLE pt DROP COLUMN s");
                    final String[] expected = new String[2];
                    for (int i = 0; i < 2; i++) {
                        final String listing = listFiles("pt", partitionDirs[i]);
                        Assert.assertEquals(context, staleFiles[i], filesOf(listing, "s."));
                        expected[i] = withoutFiles(listing, staleFiles[i]);
                    }
                    Assert.assertEquals(context, "s.c s.k s.o s.v", filesOf(listFiles("pt", ""), "s."));

                    Assert.assertEquals(context, 0, vacuumAndPurge());
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(context + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                    }
                    Assert.assertEquals(context, "", filesOf(listFiles("pt", ""), "s."));
                    assertQuery("SELECT v, ts, d, vc FROM pt")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    v\tts\td\tvc
                                    1\t2024-01-01T00:00:00.000000Z\t1.5\ta1
                                    2\t2024-01-01T01:00:00.000000Z\t2.5\ta2
                                    3\t2024-01-01T02:00:00.000000Z\t3.5\ta3
                                    4\t2024-01-01T03:00:00.000000Z\t4.5\ta4
                                    5\t2024-01-02T00:00:00.000000Z\t5.5\ta5
                                    """);
                }
            }
        });
    }

    @Test
    public void testVacuumPurgesStaleInstancesNoneAndZeroInOneTask() throws Exception {
        // In the default partition of a table that is not partitioned, DROP INDEX before the first commit
        // writes instance 0 of s next to instance NONE, ADD INDEX TYPE POSTING INCLUDE indexes 0, and
        // DROP INDEX after the rows moves s to instance L. The full purge queue drops both purges. One
        // VACUUM task purges NONE, whose purge keeps the .pc files of token 0 while s.d.0 exists, and then
        // 0, whose purge removes them, and leaves only s.d.L.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (d, vc), d DOUBLE, vc VARCHAR) TIMESTAMP(ts)");
            alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
            insertPostingRows();
            Assert.assertEquals(0, getColumnNameTxn("pt", "s", 0));
            alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            final long liveTxn = getColumnNameTxn("pt", "s", 0);
            Assert.assertTrue(liveTxn > 0);

            final String listing = listFiles("pt", "default");
            final String filesOfNone = filesOfInstance(listing, "s", TableUtils.COLUMN_NAME_TXN_NONE);
            final String filesOfZero = filesOfInstance(listing, "s", 0);
            assertHasFiles("instance NONE", filesOfNone, "s.d", "s.pk", "s.pv.");
            assertHasFiles("instance 0", filesOfZero, "s.d.0", "s.pc0.0.", "s.pci.0", "s.pk.0", "s.pv.0.");
            final String staleFiles = sortedFiles(filesOfNone, filesOfZero);
            Assert.assertEquals("s.d." + liveTxn, filesOf(withoutFiles(listing, staleFiles), "s."));

            Assert.assertEquals(0, vacuumAndPurge());
            Assert.assertEquals(withoutFiles(listing, staleFiles), listFiles("pt", "default"));
            assertPostingRowsOfY("after VACUUM", false, POSTING_ROWS_OF_Y);
        });
    }

    @Test
    public void testVacuumPurgesStaleNoneUnderInstanceZeroNonPartitioned() throws Exception {
        // In the default partition of a table that is not partitioned, DROP INDEX before the first commit
        // writes instance 0 of s next to instance NONE, whose purge the full purge queue drops; s then has
        // no index, or a BITMAP one. VACUUM removes the POSTING files of NONE and keeps instance 0.
        assertMemoryLeak(() -> {
            for (boolean isLiveBitmap : new boolean[]{false, true}) {
                final String context = isLiveBitmap ? "BITMAP" : "no index";
                execute("DROP TABLE IF EXISTS pt");
                execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (d, vc), d DOUBLE, vc VARCHAR) TIMESTAMP(ts)");
                if (isLiveBitmap) {
                    alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX", "ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE BITMAP");
                } else {
                    alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                }
                insertPostingRows();
                Assert.assertEquals(context, 0, getColumnNameTxn("pt", "s", 0));
                final String listing = listFiles("pt", "default");
                final String staleFiles = filesOfInstance(listing, "s", TableUtils.COLUMN_NAME_TXN_NONE);
                assertHasFiles(context, staleFiles, "s.d", "s.pk", "s.pv.");
                Assert.assertEquals(context, isLiveBitmap ? "s.d.0 s.k.0 s.v.0" : "s.d.0", filesOf(withoutFiles(listing, staleFiles), "s."));

                Assert.assertEquals(context, 0, vacuumAndPurge());
                Assert.assertEquals(context, withoutFiles(listing, staleFiles), listFiles("pt", "default"));
                assertPostingRowsOfY(context, false, POSTING_ROWS_OF_Y);
            }
        });
    }

    @Test
    public void testVacuumPurgesStalePostingAfterRefusedPurge() throws Exception {
        // DROP INDEX with a reader open defers the purge of instance NONE of s, and DROP PARTITION of
        // another day changes the truncate version of the table, so the purge job refuses the purge.
        // VACUUM removes the files of NONE.
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                final String context = walMode;
                final String[] partitionDirs = createStaleInstanceNone(context, walMode, POSTING_INDEX_CLAUSES[0], false);
                execute("INSERT INTO pt (v, ts, s, d, vc) VALUES (6, '2024-01-03T00:00:00.000000Z', 'y', 6.5, 'a6')");
                drainWalQueue();
                final String[] staleFiles = staleFilesOfInstanceNone(context, partitionDirs);
                try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                    try (TableReader ignore = getReader("pt")) {
                        execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                        drainWalQueue();
                        runPurgeJob(purgeJob);
                    }
                    Assert.assertEquals(context, 1, purgeJob.getOutstandingPurgeTasks());
                    execute("ALTER TABLE pt DROP PARTITION LIST '2024-01-03'");
                    drainWalQueue();
                    runPurgeJob(purgeJob);
                    Assert.assertEquals(context, 0, purgeJob.getOutstandingPurgeTasks());
                }
                Assert.assertArrayEquals(context, partitionDirs, livePartitionDirs("pt"));
                final String[] expected = new String[2];
                for (int i = 0; i < 2; i++) {
                    final String listing = listFiles("pt", partitionDirs[i]);
                    Assert.assertEquals(context, staleFiles[i], filesOfInstance(listing, "s", TableUtils.COLUMN_NAME_TXN_NONE));
                    expected[i] = withoutFiles(listing, staleFiles[i]);
                    Assert.assertEquals(context, "s.d." + getColumnNameTxn("pt", "s", i), filesOf(expected[i], "s."));
                }

                Assert.assertEquals(context, 0, vacuumAndPurge());
                for (int i = 0; i < 2; i++) {
                    Assert.assertEquals(context + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                }
                assertPostingRowsOfY(context, false, POSTING_ROWS_OF_Y);
            }
        });
    }

    @Test
    public void testVacuumPurgesStalePostingFilesUnderLiveBitmapColumn() throws Exception {
        assertVacuumPurgesStalePostingFilesOfInstanceNone(true);
    }

    @Test
    public void testVacuumPurgesStalePostingFilesUnderNonIndexedColumn() throws Exception {
        assertVacuumPurgesStalePostingFilesOfInstanceNone(false);
    }

    @Test
    public void testVacuumQueuesPostingPurgeThatCannotFinish() throws Exception {
        // VACUUM cannot finish the purge of the stale instance NONE of s: a reader that predates DROP
        // INDEX holds it, or the removal of one of its .pv files fails once. VACUUM queues the purge, and
        // the purge job, or the purge job of a restart that replays its log, removes the POSTING files.
        final AtomicReference<String> failingFile = new AtomicReference<>();
        final AtomicInteger failedRemoveCount = new AtomicInteger();
        assertMemoryLeak(newOrphanPurgeFilesFacade(new ArrayList<>(), failingFile, failedRemoveCount), () -> {
            for (String blocker : new String[]{"reader", "reader, replayed", "failed remove"}) {
                final String[] partitionDirs = createStaleInstanceNone(blocker, "BYPASS WAL", POSTING_INDEX_CLAUSES[0], false);
                final String[] staleFiles = staleFilesOfInstanceNone(blocker, partitionDirs);
                final String[] listingsBefore = new String[2];
                final String[] expected = new String[2];
                TableReader staleReader = getReader("pt");
                try {
                    alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                    for (int i = 0; i < 2; i++) {
                        listingsBefore[i] = listFiles("pt", partitionDirs[i]);
                        Assert.assertEquals(blocker, staleFiles[i], filesOfInstance(listingsBefore[i], "s", TableUtils.COLUMN_NAME_TXN_NONE));
                        expected[i] = withoutFiles(listingsBefore[i], staleFiles[i]);
                    }
                    final String failedFile = staleFiles[0].substring(staleFiles[0].indexOf("s.pv.")).split(" ")[0];
                    if (blocker.equals("failed remove")) {
                        staleReader = Misc.free(staleReader);
                        failingFile.set(partitionDirs[0] + Files.SEPARATOR + failedFile);
                    }

                    vacuumTablePt();
                    if (blocker.equals("failed remove")) {
                        Assert.assertEquals(blocker, 1, failedRemoveCount.getAndSet(0));
                        Assert.assertEquals(blocker, sortedFiles(expected[0], failedFile), listFiles("pt", partitionDirs[0]));
                        Assert.assertEquals(blocker, expected[1], listFiles("pt", partitionDirs[1]));
                    } else {
                        for (int i = 0; i < 2; i++) {
                            Assert.assertEquals(blocker, listingsBefore[i], listFiles("pt", partitionDirs[i]));
                        }
                    }
                    if (blocker.equals("reader, replayed")) {
                        // the purge job saves the queued purge in its log and stops before the reader goes
                        try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                            runPurgeJob(purgeJob);
                            Assert.assertEquals(blocker, 1, purgeJob.getOutstandingPurgeTasks());
                        }
                    }
                } finally {
                    Misc.free(staleReader);
                }

                try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                    runPurgeJob(purgeJob);
                    Assert.assertEquals(blocker, 0, purgeJob.getOutstandingPurgeTasks());
                }
                for (int i = 0; i < 2; i++) {
                    Assert.assertEquals(blocker + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                }
                assertPostingRowsOfY(blocker, false, POSTING_ROWS_OF_Y);
            }
        });
    }

    // asserts that the space-separated listing holds each of the files, or a file that starts with each name ending with a dot
    private static void assertHasFiles(String context, String listing, String... files) {
        final String paddedListing = " " + listing + " ";
        for (String file : files) {
            Assert.assertTrue(context + ", " + file + " in " + listing, paddedListing.contains(" " + file + (file.endsWith(".") ? "" : " ")));
        }
    }

    private static String fileName(LPSZ name) {
        return Utf8s.stringFromUtf8Bytes(name);
    }

    /**
     * The files in the space-separated listing of the instance of {@code col} with the column name txn
     * {@code columnNameTxn}, from the file naming of TableUtils, BitmapIndexUtils and PostingIndexUtils:
     * the data and var-size index files, the BITMAP key and value files, the POSTING key and cover info
     * files, the sealed .pv files, and the .pc files of the host token of the txn, which is 0 for txn NONE.
     */
    private static String filesOfInstance(String listing, String col, long columnNameTxn) {
        final String txnSuffix = columnNameTxn > TableUtils.COLUMN_NAME_TXN_NONE ? "\\." + columnNameTxn : "";
        final Pattern names = Pattern.compile(Pattern.quote(col) + "\\.(?:(?:d|i|k|v|pk|pci)" + txnSuffix
                + "|pv" + txnSuffix + "\\.[0-9]+"
                + "|pc[0-9]+\\." + Math.max(0, columnNameTxn) + "(?:\\.[0-9]+)?\\.[0-9]+)");
        final ArrayList<String> files = new ArrayList<>();
        for (String file : listing.split(" ")) {
            if (names.matcher(file).matches()) {
                files.add(file);
            }
        }
        return String.join(" ", files);
    }

    /**
     * A files facade that runs the SQL of {@code concurrentAlter}, once, on another thread when VACUUM
     * TABLE first lists a partition of pt, waits for it, and adds the listing of every live partition of
     * pt to {@code listingsAfterAlter}. The other thread keeps the thread-local paths of VACUUM intact.
     */
    private static FilesFacade newConcurrentAlterFilesFacade(AtomicReference<String> concurrentAlter, ArrayList<String> listingsAfterAlter) {
        return new TestFilesFacadeImpl() {
            @Override
            public void iterateDir(LPSZ path, FindVisitor func) {
                final String alter = concurrentAlter.get();
                final File parent = new File(fileName(path)).getParentFile();
                if (alter != null && parent != null && parent.getName().startsWith("pt~")) {
                    concurrentAlter.set(null);
                    final AtomicReference<Throwable> alterError = new AtomicReference<>();
                    final Thread alterThread = new Thread(() -> {
                        try {
                            execute(alter);
                            drainWalQueue();
                            for (String partitionDir : livePartitionDirs("pt")) {
                                listingsAfterAlter.add(listFiles("pt", partitionDir));
                            }
                        } catch (Throwable th) {
                            alterError.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    alterThread.start();
                    try {
                        alterThread.join();
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    if (alterError.get() != null) {
                        throw new RuntimeException(alterError.get());
                    }
                }
                super.iterateDir(path, func);
            }
        };
    }

    /**
     * A files facade that records every removeQuiet() whose target is a directory, and fails the first
     * removal of the file whose path ends with the value of {@code failingFile}.
     */
    private static FilesFacade newOrphanPurgeFilesFacade(
            ArrayList<String> directoryRemovals,
            AtomicReference<String> failingFile,
            AtomicInteger failedRemoveCount
    ) {
        return new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (new File(fileName(name)).isDirectory()) {
                    directoryRemovals.add(fileName(name));
                }
                final String file = failingFile.get();
                if (file != null && Utf8s.endsWithAscii(name, file)) {
                    failingFile.set(null);
                    failedRemoveCount.incrementAndGet();
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
    }

    // the files of the space-separated listing that are not in the space-separated files
    private static String withoutFiles(String listing, String files) {
        final ArrayList<String> remaining = new ArrayList<>(Arrays.asList(listing.split(" ")));
        remaining.removeAll(Arrays.asList(files.split(" ")));
        return String.join(" ", remaining);
    }

    // the files of the listing whose names start with prefix
    private static String filesOf(String listing, String prefix) {
        final ArrayList<String> files = new ArrayList<>();
        for (String file : listing.split(" ")) {
            if (file.startsWith(prefix)) {
                files.add(file);
            }
        }
        return String.join(" ", files);
    }

    private static long getColumnNameTxn(String tableName, String columnName, int partitionIndex) {
        try (TableReader reader = getReader(tableName)) {
            final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(columnName));
            return reader.getColumnVersionReader().getColumnNameTxn(reader.getPartitionTimestampByIndex(partitionIndex), writerIndex);
        }
    }

    private static boolean hasCoverDataFile(String listing) {
        for (String file : listing.split(" ")) {
            if (isCoverDataFile(file)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCoverDataFile(String file) {
        return file.startsWith("s.pc") && !file.startsWith("s.pci");
    }

    // the files of a directory of the table, "" for the table root, in name order
    private static String listFiles(String tableName, String dir) {
        final File tableDir = new File(configuration.getDbRoot().toString(), engine.verifyTableName(tableName).getDirName());
        final File[] files = (dir.isEmpty() ? tableDir : new File(tableDir, dir)).listFiles(File::isFile);
        Assert.assertNotNull(dir, files);
        final String[] names = new String[files.length];
        for (int i = 0; i < files.length; i++) {
            names[i] = files[i].getName();
        }
        Arrays.sort(names);
        return String.join(" ", names);
    }

    // the directories of the partitions that the table reader sees
    private static String[] livePartitionDirs(String tableName) {
        try (TableReader reader = getReader(tableName)) {
            final String[] dirs = new String[reader.getTxFile().getPartitionCount()];
            final StringSink sink = new StringSink();
            for (int i = 0; i < dirs.length; i++) {
                sink.clear();
                TableUtils.setSinkForNativePartition(
                        sink,
                        reader.getMetadata().getTimestampType(),
                        reader.getPartitionedBy(),
                        reader.getTxFile().getPartitionTimestampByIndex(i),
                        reader.getTxFile().getPartitionNameTxn(i)
                );
                dirs[i] = sink.toString();
            }
            return dirs;
        }
    }

    // the space-separated file names of the listings, in name order
    private static String sortedFiles(String... listings) {
        final String[] files = String.join(" ", listings).split(" ");
        Arrays.sort(files);
        return String.join(" ", files);
    }

    private static String[] symbolTableFiles(Path path, long symbolTableNameTxn) {
        return new String[]{
                fileName(TableUtils.charFileName(path.of(""), "s", symbolTableNameTxn)),
                fileName(BitmapIndexUtils.keyFileName(path.of(""), "s", symbolTableNameTxn)),
                fileName(TableUtils.offsetFileName(path.of(""), "s", symbolTableNameTxn)),
                fileName(BitmapIndexUtils.valueFileName(path.of(""), "s", symbolTableNameTxn))
        };
    }

    private void assertPostingRowsOfY(String context, boolean isCovering, String expected) throws Exception {
        final String query = "SELECT ts, s, d, vc FROM pt WHERE s = 'y'";
        final QueryAssertion assertion = assertQuery(query)
                .noLeakCheck()
                .supportsRandomAccess(!isCovering)
                .expectSize(isCovering)
                .timestamp("ts");
        if (isCovering) {
            assertion.withPlanContaining("CoveringIndex on: s with: ts, d, vc")
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Index Scan | pt    |       1 |
                            -------------------------------------
                            
                              0 - keys: s = 'y'
                                  covering index: s
                            
                            Note
                              - output ordered by ts
                            """);
        }
        try {
            assertion.returns(expected);
        } catch (AssertionError e) {
            throw new AssertionError(context, e);
        }
        // the same rows through a filter that reads no index
        assertSqlCursors("SELECT ts, s, d, vc FROM pt WHERE s::STRING = 'y'", query);
    }

    /**
     * Lists every live partition directory of pt, runs VACUUM TABLE and the column purge job, and
     * asserts that no file changed, that the covered rows of s = 'y' read back, and again after the
     * table is reopened.
     */
    private void assertVacuumKeepsPostingFiles(String context, boolean isCovering, String expectedRowsOfY) throws Exception {
        final String[] partitionDirs = livePartitionDirs("pt");
        final String[] before = new String[partitionDirs.length];
        for (int i = 0; i < partitionDirs.length; i++) {
            before[i] = listFiles("pt", partitionDirs[i]);
        }
        Assert.assertEquals(context, isCovering, hasCoverDataFile(before[0]));
        assertPostingRowsOfY(context + ", before VACUUM", isCovering, expectedRowsOfY);

        final int outstandingPurgeTasks = vacuumAndPurge();
        for (int i = 0; i < partitionDirs.length; i++) {
            Assert.assertEquals(context + ", " + partitionDirs[i], before[i], listFiles("pt", partitionDirs[i]));
        }
        Assert.assertEquals(context, 0, outstandingPurgeTasks);
        assertPostingRowsOfY(context + ", after VACUUM", isCovering, expectedRowsOfY);

        engine.releaseAllReaders();
        engine.releaseAllWriters();
        assertPostingRowsOfY(context + ", reopened", isCovering, expectedRowsOfY);
    }

    /**
     * DROP INDEX, and with {@code isLiveBitmap} ADD INDEX TYPE BITMAP, leave instance NONE of s with its
     * POSTING files in every partition, native or parquet, and the full purge queue drops its purge.
     * VACUUM removes them and keeps the live instance L: s.d.L, with s.k.L and s.v.L for BITMAP, and
     * no s.d.L in a parquet partition.
     */
    private void assertVacuumPurgesStalePostingFilesOfInstanceNone(boolean isLiveBitmap) throws Exception {
        assertMemoryLeak(() -> {
            for (String walMode : WAL_MODES) {
                for (boolean isParquet : new boolean[]{false, true}) {
                    for (String indexClause : new String[]{POSTING_INDEX_CLAUSES[0], POSTING_INDEX_CLAUSES[3]}) {
                        final String context = walMode + (isParquet ? ", parquet, " : ", native, ") + indexClause;
                        final String[] partitionDirs = createStaleInstanceNone(context, walMode, indexClause, isParquet);
                        final String[] staleFiles = staleFilesOfInstanceNone(context, partitionDirs);
                        if (isLiveBitmap) {
                            alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX", "ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE BITMAP");
                        } else {
                            alterWithFullPurgeQueue("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                        }
                        final String[] expected = new String[2];
                        for (int i = 0; i < 2; i++) {
                            final long liveTxn = getColumnNameTxn("pt", "s", i);
                            Assert.assertTrue(context, liveTxn > 0);
                            final String listing = listFiles("pt", partitionDirs[i]);
                            Assert.assertEquals(context, staleFiles[i], filesOfInstance(listing, "s", TableUtils.COLUMN_NAME_TXN_NONE));
                            expected[i] = withoutFiles(listing, staleFiles[i]);
                            final String liveFiles = (isParquet && i == 0 ? "" : "s.d." + liveTxn)
                                    + (isLiveBitmap ? " s.k." + liveTxn + " s.v." + liveTxn : "");
                            Assert.assertEquals(context, liveFiles.trim(), filesOf(expected[i], "s."));
                        }

                        Assert.assertEquals(context, 0, vacuumAndPurge());
                        for (int i = 0; i < 2; i++) {
                            Assert.assertEquals(context + ", " + partitionDirs[i], expected[i], listFiles("pt", partitionDirs[i]));
                        }
                        assertPostingRowsOfY(context, false, POSTING_ROWS_OF_Y);
                    }
                }
            }
        });
    }

    private void assertOrphanIndexFilesTableRows(String context, boolean isCovering) throws Exception {
        assertPostingRowsOfY(context, isCovering, """
                ts\ts\td\tvc
                2024-01-01T00:00:00.000000Z\ty\t1.5\ta1
                2024-01-02T00:00:00.000000Z\ty\t2.5\ta2
                """);
        try {
            assertQuery("SELECT v, s, b, w, str, x FROM pt")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\ts\tb\tw\tstr\tx
                            1\ty\tp\tw1\ts1\t10
                            4\tz\tz\tz\tz\t41
                            2\ty\tq\tw2\ts2\t20
                            5\tz\tz\tz\tz\t51
                            3\tx\tp\tw3\ts3\t30
                            6\tz\tz\tz\tz\t61
                            """);
        } catch (AssertionError e) {
            throw new AssertionError(context, e);
        }
    }

    /**
     * Creates pt with the POSTING-indexed s, the BITMAP-indexed b, VARCHAR w, STRING str and INT x, all
     * in CREATE TABLE, writes two commits into each of three days, and updates all five columns in every
     * partition with a reader open, so the old instances stay on disk; a purge job records the purge
     * tasks of the UPDATE in its log. Then deletes s.d, s.pk, b.d, w.d and str.d of the old instances,
     * which leaves their index and .i files, and the .d of x, as orphans.
     */
    private OrphanIndexFiles createOrphanIndexFiles(String context, String walMode, String partitionBy, String indexClause) throws SqlException {
        execute("DROP TABLE IF EXISTS pt");
        execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE " + indexClause
                + ", d DOUBLE, vc VARCHAR, b SYMBOL INDEX, w VARCHAR, str STRING, x INT) TIMESTAMP(ts) PARTITION BY "
                + partitionBy + " " + walMode);
        // the six rows in timestamp order; each commit writes a row into each day, or, for a table that is
        // not partitioned and takes no out-of-order rows, the first three and the last three rows
        final String[] rows = {
                "(1, '2024-01-01T00:00:00.000000Z', 'y', 1.5, 'a1', 'p', 'w1', 's1', 10)",
                "(4, '2024-01-01T01:00:00.000000Z', 'x', 4.5, 'a4', 'q', 'w4', 's4', 40)",
                "(2, '2024-01-02T00:00:00.000000Z', 'y', 2.5, 'a2', 'q', 'w2', 's2', 20)",
                "(5, '2024-01-02T01:00:00.000000Z', 'y', 5.5, 'a5', 'p', 'w5', 's5', 50)",
                "(3, '2024-01-03T00:00:00.000000Z', 'x', 3.5, 'a3', 'p', 'w3', 's3', 30)",
                "(6, '2024-01-03T01:00:00.000000Z', 'x', 6.5, 'a6', 'q', 'w6', 's6', 60)"
        };
        final boolean isPartitioned = !partitionBy.equals("NONE");
        execute("INSERT INTO pt (v, ts, s, d, vc, b, w, str, x) VALUES "
                + (isPartitioned ? String.join(", ", rows[0], rows[2], rows[4]) : String.join(", ", rows[0], rows[1], rows[2])));
        drainWalQueue();
        execute("INSERT INTO pt (v, ts, s, d, vc, b, w, str, x) VALUES "
                + (isPartitioned ? String.join(", ", rows[1], rows[3], rows[5]) : String.join(", ", rows[3], rows[4], rows[5])));
        drainWalQueue();
        final String[] partitionDirs = livePartitionDirs("pt");
        final String[] oldInstanceFiles = new String[partitionDirs.length];
        for (int i = 0; i < partitionDirs.length; i++) {
            final String listing = listFiles("pt", partitionDirs[i]);
            oldInstanceFiles[i] = sortedFiles(
                    filesOf(listing, "s."), filesOf(listing, "b."), filesOf(listing, "w."), filesOf(listing, "str."), filesOf(listing, "x.")
            );
            Assert.assertTrue(context + ", " + oldInstanceFiles[i], (" " + oldInstanceFiles[i] + " ").contains(" s.pv."));
        }

        try (TableReader ignore = getReader("pt"); ColumnPurgeJob purgeJob = createPurgeJob()) {
            update("UPDATE pt SET s = 'z', b = 'z', w = 'z', str = 'z', x = x + 1 WHERE v > 3");
            drainWalQueue();
            // the reader holds the old instances, so the purge job only records the purge tasks in its
            // log; the purge queue holds two tasks, so the UPDATE drops the purge tasks of the others
            runPurgeJob(purgeJob);
        }
        Assert.assertArrayEquals(context, partitionDirs, livePartitionDirs("pt"));

        final String[] liveFiles = new String[partitionDirs.length];
        final File tableDir = new File(configuration.getDbRoot().toString(), engine.verifyTableName("pt").getDirName());
        for (int i = 0; i < partitionDirs.length; i++) {
            final String listing = listFiles("pt", partitionDirs[i]);
            Assert.assertEquals(context, oldInstanceFiles[i], withoutFiles(listing, withoutFiles(listing, oldInstanceFiles[i])));
            liveFiles[i] = withoutFiles(listing, oldInstanceFiles[i]);
            for (String file : new String[]{"s.d", "s.pk", "b.d", "w.d", "str.d"}) {
                Assert.assertTrue(context + ", " + file, new File(new File(tableDir, partitionDirs[i]), file).delete());
            }
        }
        return new OrphanIndexFiles(partitionDirs, liveFiles);
    }

    /**
     * Runs the changes while a reader holds pt and the purge queue, which holds two tasks, is full: an
     * UPDATE of two columns of filler, with a reader open, queues one purge task per column. The writer of
     * pt then drops the purge tasks of the changes, as it logs "purge queue is full. Please run 'VACUUM
     * TABLE'". Then the purge job takes the two tasks of filler off the queue.
     */
    private void alterWithFullPurgeQueue(String... changes) throws SqlException {
        execute("CREATE TABLE IF NOT EXISTS filler (ts TIMESTAMP, a INT, b INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO filler VALUES ('2024-01-01', 1, 1)");
        try (TableReader ignore = getReader("filler")) {
            update("UPDATE filler SET a = a + 1, b = b + 1");
        }
        try (TableReader ignore = getReader("pt")) {
            for (String change : changes) {
                execute(change);
                drainWalQueue();
            }
        }
        try (ColumnPurgeJob purgeJob = createPurgeJob()) {
            runPurgeJob(purgeJob);
            Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
        }
    }

    /**
     * Creates pt with s from CREATE TABLE (column name txn NONE) under {@code indexClause}, writes the
     * rows of {@link #insertPostingRows()}, and converts 2024-01-01 to parquet when {@code isParquet}.
     * Returns the directories of the two live partitions.
     */
    private String[] createStaleInstanceNone(String context, String walMode, String indexClause, boolean isParquet) throws SqlException {
        execute("DROP TABLE IF EXISTS pt");
        createPostingTableOfColumnNameTxnNone(walMode, indexClause);
        insertPostingRows();
        if (isParquet) {
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
        }
        final String[] partitionDirs = livePartitionDirs("pt");
        Assert.assertEquals(context, 2, partitionDirs.length);
        Assert.assertEquals(context, isParquet, listFiles("pt", partitionDirs[0]).contains("data.parquet"));
        return partitionDirs;
    }

    /**
     * The files of instance NONE of s in each of the partitions, which hold s.pk and the sealed .pv files,
     * and s.d in a native partition.
     */
    private String[] staleFilesOfInstanceNone(String context, String[] partitionDirs) {
        final String[] staleFiles = new String[partitionDirs.length];
        for (int i = 0; i < partitionDirs.length; i++) {
            Assert.assertEquals(context, TableUtils.COLUMN_NAME_TXN_NONE, getColumnNameTxn("pt", "s", i));
            final String listing = listFiles("pt", partitionDirs[i]);
            staleFiles[i] = filesOfInstance(listing, "s", TableUtils.COLUMN_NAME_TXN_NONE);
            Assert.assertEquals(context, filesOf(listing, "s."), staleFiles[i]);
            assertHasFiles(context, staleFiles[i], "s.pk", "s.pv.");
        }
        return staleFiles;
    }

    private void createPostingTableOfColumnNameTxnNone(String walMode, String indexClause) throws SqlException {
        execute("CREATE TABLE pt (v INT, ts TIMESTAMP, s SYMBOL INDEX TYPE " + indexClause
                + ", d DOUBLE, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
    }

    private void createPostingTableOfColumnNameTxnZero(String walMode, String indexClause) throws SqlException {
        execute("CREATE TABLE pt (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        execute("ALTER TABLE pt ADD COLUMN s SYMBOL");
        execute("ALTER TABLE pt ADD COLUMN d DOUBLE");
        execute("ALTER TABLE pt ADD COLUMN vc VARCHAR");
        execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE " + indexClause);
        drainWalQueue();
    }

    /**
     * Creates pt where s is added after the first commit (column name txn T), UPDATE rewrites s in
     * 2024-01-01 (instance U), and plants there the orphan .pv and .pc files of T, built by the encoders.
     */
    private StalePostingInstance createStalePostingInstance() throws SqlException {
        execute("CREATE TABLE pt (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO pt (v, ts) VALUES (0, '2024-01-03T00:00:00.000000Z')");
        execute("ALTER TABLE pt ADD COLUMN s SYMBOL");
        execute("ALTER TABLE pt ADD COLUMN d DOUBLE");
        execute("ALTER TABLE pt ADD COLUMN vc VARCHAR");
        execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (d, vc)");
        insertPostingRows();
        final long staleTxn = getColumnNameTxn("pt", "s", 0);
        Assert.assertTrue(staleTxn > 0);
        final long coveredTxn;
        try (TableReader reader = getReader("pt")) {
            final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex("d"));
            coveredTxn = reader.getColumnVersionReader().getColumnNameTxn(reader.getPartitionTimestampByIndex(0), writerIndex);
        }
        update("UPDATE pt SET s = 'y' WHERE v = 3");
        Assert.assertTrue(getColumnNameTxn("pt", "s", 0) > staleTxn);
        final String partitionDir = livePartitionDirs("pt")[0];
        final String liveFiles = listFiles("pt", partitionDir);
        Assert.assertTrue(liveFiles, hasCoverDataFile(liveFiles));

        final String valueFile;
        final String coverDataFile;
        try (Path path = new Path()) {
            valueFile = fileName(PostingIndexUtils.valueFileName(path.of(""), "s", staleTxn, 0));
            coverDataFile = fileName(PostingIndexUtils.coverDataFileName(path.of(""), "s", 0, staleTxn, coveredTxn, 0));
            path.of(configuration.getDbRoot()).concat(engine.verifyTableName("pt")).concat(partitionDir);
            final int pathLen = path.size();
            Assert.assertFalse(configuration.getFilesFacade().exists(PostingIndexUtils.keyFileName(path, "s", staleTxn)));
            Assert.assertFalse(configuration.getFilesFacade().exists(TableUtils.dFile(path.trimTo(pathLen), "s", staleTxn)));
            Assert.assertTrue(configuration.getFilesFacade().touch(path.trimTo(pathLen).concat(valueFile).$()));
            Assert.assertTrue(configuration.getFilesFacade().touch(path.trimTo(pathLen).concat(coverDataFile).$()));
        }
        Assert.assertEquals(sortedFiles(liveFiles, valueFile, coverDataFile), listFiles("pt", partitionDir));
        return new StalePostingInstance(partitionDir, staleTxn, liveFiles, coverDataFile, """
                ts\ts\td\tvc
                2024-01-01T00:00:00.000000Z\ty\t1.5\ta1
                2024-01-01T01:00:00.000000Z\ty\t2.5\ta2
                2024-01-01T02:00:00.000000Z\ty\t3.5\ta3
                2024-01-01T03:00:00.000000Z\ty\t4.5\ta4
                2024-01-02T00:00:00.000000Z\ty\t5.5\ta5
                """);
    }

    /**
     * Inserts two commits into pt: three rows into 2024-01-01, then one more row there and a single row
     * into 2024-01-02, so the index of 2024-01-01 is sealed twice.
     */
    private void insertPostingRows() throws SqlException {
        execute("""
                INSERT INTO pt (v, ts, s, d, vc) VALUES
                (1, '2024-01-01T00:00:00.000000Z', 'y', 1.5, 'a1'),
                (2, '2024-01-01T01:00:00.000000Z', 'y', 2.5, 'a2'),
                (3, '2024-01-01T02:00:00.000000Z', 'x', 3.5, 'a3')""");
        drainWalQueue();
        execute("""
                INSERT INTO pt (v, ts, s, d, vc) VALUES
                (4, '2024-01-01T03:00:00.000000Z', 'y', 4.5, 'a4'),
                (5, '2024-01-02T00:00:00.000000Z', 'y', 5.5, 'a5')""");
        drainWalQueue();
    }

    // runs VACUUM TABLE pt, then the column purge job until it has no task left or ran 10 times, and
    // returns the purge tasks left outstanding
    private int vacuumAndPurge() throws SqlException {
        vacuumTablePt();
        try (ColumnPurgeJob purgeJob = createPurgeJob()) {
            for (int i = 0; i < 10 && (i == 0 || purgeJob.getOutstandingPurgeTasks() > 0); i++) {
                runPurgeJob(purgeJob);
            }
            return purgeJob.getOutstandingPurgeTasks();
        }
    }

    /**
     * Runs VACUUM TABLE pt through a new compiler. VacuumColumnVersions takes its files facade when the
     * compiler is created, so a pooled compiler would purge with the files facade of an earlier test.
     * Under ADAPTIVE VACUUM removes no version a save point still names, so the save points move to the
     * current txn first.
     */
    private void vacuumTablePt() throws SqlException {
        engine.releaseInactive();
        releaseSavePointHolds("pt");
        try (SqlCompiler compiler = new SqlCompilerImpl(engine)) {
            execute(compiler, "VACUUM TABLE pt");
        }
    }

    private record StalePostingInstance(String partitionDir, long staleTxn, String liveFiles, String coverDataFile,
                                        String rowsOfY) {
    }

    private record OrphanIndexFiles(String[] partitionDirs, String[] liveFiles) {
        void assertLiveFilesOnly(String context) {
            for (int i = 0; i < partitionDirs.length; i++) {
                Assert.assertEquals(context + ", " + partitionDirs[i], liveFiles[i], listFiles("pt", partitionDirs[i]));
            }
        }
    }

    private static int countFiles(File dir, String regex) {
        final String[] names = dir.list();
        Assert.assertNotNull(names);
        int count = 0;
        for (String name : names) {
            if (name.matches(regex)) {
                count++;
            }
        }
        return count;
    }

    /**
     * A non-WAL table whose POSTING index on sym INCLUDEs val. sym is added before the first commit, so it has name
     * txn 0, and 'A' has a row in each of 2024-01-01 and 2024-01-02.
     */
    private static void createIndexWithNameTxnZeroTable(String tableName) throws SqlException {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("ALTER TABLE " + tableName + " ADD COLUMN sym SYMBOL");
        execute("ALTER TABLE " + tableName + " ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (val)");
        execute("INSERT INTO " + tableName + " VALUES ('2024-01-01T00:00:00', 1.0, 'A'), ('2024-01-01T01:00:00', 2.0, 'B'), ('2024-01-02T00:00:00', 4.0, 'A')");
    }

    private static File partitionDir(String tableName, String partitionName) {
        final File tableDir = new File(configuration.getDbRoot(), engine.verifyTableName(tableName).getDirName());
        final File[] dirs = tableDir.listFiles((dir, name) -> name.equals(partitionName) || name.startsWith(partitionName + "."));
        Assert.assertNotNull(dirs);
        Assert.assertEquals("one directory for partition " + partitionName + ": " + Arrays.toString(dirs), 1, dirs.length);
        return dirs[0];
    }

    private static String postingFileName(int fileKind, long columnVersion) {
        return switch (fileKind) {
            case 0 -> "sym.pk." + columnVersion;
            case 1 -> "sym.pci." + columnVersion;
            case 2 -> "sym.pv." + columnVersion + ".100";
            default -> "sym.pc0." + columnVersion + ".0.100";
        };
    }

    private void assertCoveringQuery(String tableName, String indexColumn, String expected) throws Exception {
        assertQuery("SELECT " + indexColumn + ", val, ts FROM " + tableName + " WHERE " + indexColumn + " = 'A'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .timestamp("ts")
                .withPlanContaining("CoveringIndex on: " + indexColumn + " with: val, ts")
                .withBatchPlanContaining("Index Scan", tableName, "keys: " + indexColumn + " = 'A'", "covering index: " + indexColumn)
                .returns(expected);
    }

    private void assertFilesExist(String[] partitions, String tableName, String[] files, String colSuffix, boolean exist) {
        for (int i = 0; i < partitions.length; i++) {
            String partition = partitions[i];
            assertFilesExist(tableName, partition, files, colSuffix, exist);
        }
    }

    private void assertFilesExist(String tableName, String partition, String[] files, String colSuffix, boolean exist) {
        Path path = Path.getThreadLocal(configuration.getDbRoot());
        TableToken tableToken = engine.verifyTableName(tableName);

        for (int i = files.length - 1; i > -1; i--) {
            String file = files[i];
            path.of(configuration.getDbRoot()).concat(tableToken).concat(partition).concat(file).put(colSuffix).$();
            Assert.assertEquals(Utf8s.toString(path), exist, TestFilesFacadeImpl.INSTANCE.exists(path.$()));
        }
    }

    private static long getTableTxn() {
        try (TableReader reader = getReader("pt")) {
            return reader.getTxn();
        }
    }

    /**
     * VACUUM, then the purge it schedules, must leave the cover files of the live index, the 2024-01-01 files that
     * match {@code coverFileRegex}, and the covering query must read them.
     */
    private void assertVacuumKeepsCoveringIndex(String tableName, String indexColumn, String coverFileRegex) throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                createIndexWithNameTxnZeroTable(tableName);
                if (!"sym".equals(indexColumn)) {
                    execute("ALTER TABLE " + tableName + " RENAME COLUMN sym TO " + indexColumn);
                }
                final String expected = indexColumn + """
                        \tval\tts
                        A\t1.0\t2024-01-01T00:00:00.000000Z
                        A\t4.0\t2024-01-02T00:00:00.000000Z
                        """;
                assertCoveringQuery(tableName, indexColumn, expected);
                final File partitionDir = partitionDir(tableName, "2024-01-01");
                final int coverFiles = countFiles(partitionDir, coverFileRegex);
                Assert.assertTrue("fixture: the live index has cover files", coverFiles > 0);

                runTableVacuum(tableName);
                runPurgeJob(purgeJob);

                Assert.assertEquals("live cover files kept", coverFiles, countFiles(partitionDir, coverFileRegex));
                assertCoveringQuery(tableName, indexColumn, expected);
            }
        });
    }

    private void assertVacuumPurgesOrphanedPostingFile(int fileKind, String replacementIndex, boolean isColumnDropped, boolean hasRemovalFailure) throws Exception {
        Assume.assumeFalse(Os.isWindows());
        final String fileName = postingFileName(fileKind, 0);
        final AtomicBoolean isRemovalBlocked = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (isRemovalBlocked.get() && Utf8s.endsWithAscii(name, fileName)) {
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
        // Pooled compilers capture their FilesFacade; release them before the leak-check baseline.
        engine.getSqlCompilerPool().releaseAll();
        assertMemoryLeak(ff, () -> {
            final String tableName = "t_orphan_" + fileKind + '_' + isColumnDropped + '_' + hasRemovalFailure + '_'
                    + (replacementIndex.isEmpty() ? "none" : replacementIndex.startsWith("BITMAP") ? "bitmap" : "posting");
            final File partition;
            final File orphan;
            try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                createIndexWithNameTxnZeroTable(tableName);
                execute("ALTER TABLE " + tableName + " ALTER COLUMN sym DROP INDEX");
                if (isColumnDropped) {
                    execute("ALTER TABLE " + tableName + " DROP COLUMN sym");
                } else if (!replacementIndex.isEmpty()) {
                    execute("ALTER TABLE " + tableName + " ALTER COLUMN sym ADD INDEX TYPE " + replacementIndex);
                }
                releaseSavePointHolds(tableName);
                runPurgeJob(purgeJob);
                Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
                partition = partitionDir(tableName, "2024-01-01");
                orphan = new File(partition, fileName);
                // A partial purge can leave any one file behind, without its key or data file.
                Assert.assertFalse(orphan.exists());
                Assert.assertTrue(ff.touch(Path.getThreadLocal(orphan.getAbsolutePath()).$()));
                isRemovalBlocked.set(hasRemovalFailure);

                runTableVacuum(tableName);
                if (hasRemovalFailure) {
                    Assert.assertTrue("the failed removal must leave the file for a retry", orphan.exists());
                    runPurgeJob(purgeJob);
                    Assert.assertEquals(1, purgeJob.getOutstandingPurgeTasks());
                } else {
                    Assert.assertFalse("VACUUM must remove " + fileName, orphan.exists());
                }
            }
            if (hasRemovalFailure) {
                isRemovalBlocked.set(false);
                // Reopen the purge job: it must recover the pending task without relying on current index metadata.
                try (ColumnPurgeJob purgeJob = createPurgeJob()) {
                    runPurgeJob(purgeJob);
                    Assert.assertFalse("the retried purge must remove " + fileName, orphan.exists());
                    Assert.assertEquals(0, purgeJob.getOutstandingPurgeTasks());
                }
            }
            if (replacementIndex.startsWith("POSTING")) {
                assertCoveringQuery(tableName, "sym", """
                        sym\tval\tts
                        A\t1.0\t2024-01-01T00:00:00.000000Z
                        A\t4.0\t2024-01-02T00:00:00.000000Z
                        """);
            } else if (!isColumnDropped) {
                assertQuery("SELECT val FROM " + tableName + " WHERE sym = 'A' ORDER BY val")
                        .noLeakCheck()
                        .returns("val\n1.0\n4.0\n");
            } else {
                assertQuery("SELECT val FROM " + tableName)
                        .noLeakCheck()
                        .expectSize()
                        .returns("val\n1.0\n2.0\n4.0\n");
            }
        });
    }

    /**
     * Asserts that VACUUM, followed by the purge it schedules, removes symbol files in the table root that belong to
     * no column of the table.
     */
    private void assertVacuumPurgesRogueSymbolFilesInTableRoot(String tableName, ColumnPurgeJob purgeJob) throws SqlException {
        touchRogueSymbolFilesInTableRoot(tableName);

        runTableVacuum(tableName);
        runPurgeJob(purgeJob);

        assertFilesExist(TABLE_ROOT, tableName, ROGUE_SYMBOL_FILES, "", false);
    }

    @NotNull
    private ColumnPurgeJob createPurgeJob() throws SqlException {
        return new ColumnPurgeJob(engine);
    }

    private void runPurgeJob(ColumnPurgeJob purgeJob) {
        engine.releaseInactive();
        setCurrentMicros(currentMicros + 10L * iteration++);
        purgeJob.run();
        setCurrentMicros(currentMicros + 10L * iteration++);
        purgeJob.run();
    }

    private void runTableVacuum(String tableName) throws SqlException {
        if (Os.isWindows()) {
            engine.releaseInactive();
        }
        execute("VACUUM TABLE " + tableName);
    }

    private void touchRogueSymbolFilesInTableRoot(String tableName) {
        assertFilesExist(TABLE_ROOT, tableName, ROGUE_SYMBOL_FILES, "", false);
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        final Path path = Path.getThreadLocal(configuration.getDbRoot()).concat(engine.verifyTableName(tableName));
        final int pathLen = path.size();
        for (String file : ROGUE_SYMBOL_FILES) {
            Assert.assertTrue(file, ff.touch(path.trimTo(pathLen).concat(file).$()));
        }
        assertFilesExist(TABLE_ROOT, tableName, ROGUE_SYMBOL_FILES, "", true);
    }

    private String[] update3ColumnsWithOpenReader(ColumnPurgeJob purgeJob, String tableName) throws SqlException {
        execute(
                "create table " + tableName + " as" +
                        " (select timestamp_sequence('1970-01-01T00:01', 24 * 60 * 60 * 1000000L) ts," +
                        " x," +
                        " rnd_str('a', 'b', 'c', 'd') str," +
                        " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                        " rnd_symbol('1', '2', '3', '4') sym2" +
                        " from long_sequence(5)), index(sym2)" +
                        " timestamp(ts) PARTITION BY DAY"
        );
        execute("alter table " + tableName + " drop column x");
        execute("alter table " + tableName + " add column x int");
        try (TableReader rdr = getReader(tableName)) {
            execute("insert into " + tableName + "(ts, x, str,sym1,sym2) " +
                    "select timestamp_sequence('1970-01-01', 24 * 60 * 60 * 1000000L) ts," +
                    " x," +
                    " rnd_str('a', 'b', 'c', 'd') str," +
                    " rnd_symbol('A', 'B', 'C', 'D') sym1," +
                    " rnd_symbol('1', '2', '3', '4') sym2" +
                    " from long_sequence(5)");

            update("UPDATE " + tableName + " SET str='abcd', sym2='EE',x=1 WHERE ts >= '1970-01-02'");
            rdr.openPartition(0);
        }

        runPurgeJob(purgeJob);
        return new String[]{"1970-01-02.3", "1970-01-03.3", "1970-01-04.3"};
    }
}
