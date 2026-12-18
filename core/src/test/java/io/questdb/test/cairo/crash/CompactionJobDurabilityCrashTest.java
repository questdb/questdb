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

package io.questdb.test.cairo.crash;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

/**
 * Durability of the partition rebuilds the compaction job runs off a reader and the writer swaps in: the parquet
 * conversion of a logical partition ({@code swapMergedLogicalPartition}) and the parquet copy beside a native
 * partition ({@code installGeneratedParquet}), and of the writer's own parquet rebuild
 * ({@code compactParquetPartition}). They hold the barriers {@code CONVERT PARTITION TO PARQUET} holds:
 * under SYNC each name they create is durable before the {@code _txn} that names it, and a failed flush under SYNC
 * or ADAPTIVE poisons the engine. Under ADAPTIVE a crash before the next save point rewinds to a save point that
 * still names the native partition, which must still read back.
 */
public class CompactionJobDurabilityCrashTest extends AbstractAdaptiveCrashTest {
    private static final long DAY = parse("2024-01-01T00:00:00.000000Z");
    private static final String[] INDEX_CLAUSES = {"INDEX", "INDEX TYPE POSTING", "INDEX TYPE POSTING INCLUDE (v)"};
    private static final long NEWEST_DAY = parse("2024-01-03T00:00:00.000000Z");
    private static final String ROWS = """
            ts\ts\tv
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\tb\t2.0
            2024-01-03T00:00:00.000000Z\ta\t3.0
            """;
    private static final String UPDATED_ROWS = """
            ts\ts\tv
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\tb\t2.0
            2024-01-03T00:00:00.000000Z\ta\t30.0
            """;

    @Test
    public void testAdaptiveJobConversionOfLicensedNewestDaySurvivesCrashBeforeSavePoint() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 0);
        // A writer closing gracefully takes a save point, which would cover the conversion.
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "false");
        runWithCrashFacade(() -> {
            createTable(true);
            final TableToken token = engine.verifyTableName("x");
            licenseNewestDay(token);
            markDurableBaseline();
            convertNewestDayInJob(token);
            assertNewestDayParquet(true);
            recoverAfterCrash(new TableToken[]{token});
            Assert.assertFalse("the table must not be suspended", anyTableSuspended(token));
            // Recovery rewinds to the save point taken before the conversion, which names the native newest day: its
            // files must still be there.
            assertNewestDayParquet(false);
            assertRowsAndIndex();
            assertNewestDayTakesRows(token);
            releaseEngineHandles();
        });
    }

    @Test
    public void testAdaptiveJobParquetConversionSurvivesCrashBeforeSavePoint() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 0);
        // A writer closing gracefully takes a save point, which would cover the conversion.
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "false");
        runWithCrashFacade(() -> {
            createTable(true);
            final TableToken token = engine.verifyTableName("x");
            markDurableBaseline();
            convertFirstDayInJob(token);
            assertFirstDayParquet(true);
            recoverAfterCrash(new TableToken[]{token});
            Assert.assertFalse("the table must not be suspended", anyTableSuspended(token));
            // Recovery rewinds to the save point taken before the conversion, which names the native day.
            assertFirstDayParquet(false);
            assertRowsAndIndex();
            releaseEngineHandles();
        });
    }

    @Test
    public void testSyncAlterParquetConversionRebuildingIndexesSurvivesCrash() throws Exception {
        for (String indexClause : INDEX_CLAUSES) {
            assertSyncConversionRebuildingIndexesSurvivesCrash(indexClause, false);
        }
    }

    @Test
    public void testSyncJobConversionOfLicensedNewestDaySurvivesCrash() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        runWithCrashFacade(() -> {
            createTable(true);
            final TableToken token = engine.verifyTableName("x");
            licenseNewestDay(token);
            markDurableBaseline();
            convertNewestDayInJob(token);
            assertNewestDayParquet(true);
            recoverAfterCrash(new TableToken[]{token});
            Assert.assertFalse("the table must not be suspended", anyTableSuspended(token));
            // The swap committed a durable _txn that names the parquet folder and counts the day's rows as the newest
            // partition's, so the folder, every file in it and every row must survive.
            assertNewestDayParquet(true);
            assertRowsAndIndex();
            assertNewestDayTakesRows(token);
            releaseEngineHandles();
        });
    }

    @Test
    public void testSyncJobConversionOfLicensedNewestDaySurvivesCrashAtEveryDurabilityOp() throws Exception {
        // The swap of the licensed newest day takes the last _txn entry: it moves the day's rows into the transient
        // count and closes the day's append columns. Power fails at each durability operation of the conversion in
        // turn. Recovery must find the native day or the parquet one, with every row and the index, and the day must
        // keep taking rows.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        runWithCrashFacade(() -> {
            int crashCount = 0;
            for (int op = 1; ; op++) {
                final String table = "x_" + op;
                createTable(table, true);
                final TableToken token = engine.verifyTableName(table);
                licenseNewestDay(token);
                markDurableBaseline();

                crashFf.armCrashAt(crashFf.durabilityOpCount() + op);
                try {
                    convertNewestDayInJob(token);
                } catch (Throwable th) {
                    if (crashFf.isCrashArmed()) {
                        throw th;
                    }
                }
                final boolean isCrashed = !crashFf.isCrashArmed();
                crashFf.armCrashAt(-1);
                if (isCrashed) {
                    crashCount++;
                    recoverAfterCrash(new TableToken[]{token});
                } else {
                    assertNewestDayParquet(table, true);
                }
                Assert.assertFalse("crash at durability op " + op + ": the table must not be suspended", anyTableSuspended(token));
                assertRowsAndIndex(table);
                assertNewestDayTakesRows(token);
                releaseEngineHandles();
                if (!isCrashed) {
                    break;
                }
            }
            Assert.assertTrue("the sweep must crash the conversion at least once", crashCount > 0);
        });
    }

    @Test
    public void testSyncJobParquetConversionFailedTxnMsyncIsFailStop() throws Exception {
        assertFailStop(true, false, new SyncFailureFacade("swapMergedLogicalPartition", true));
    }

    @Test
    public void testSyncJobParquetConversionNonWalFailedTxnMsyncIsFailStop() throws Exception {
        assertFailStop(false, false, new SyncFailureFacade("swapMergedLogicalPartition", true));
    }

    @Test
    public void testSyncJobParquetConversionNonWalSurvivesCrash() throws Exception {
        assertSyncJobParquetConversionSurvivesCrash(false);
    }

    @Test
    public void testSyncJobParquetConversionRebuildingIndexesSurvivesCrash() throws Exception {
        for (String indexClause : INDEX_CLAUSES) {
            assertSyncConversionRebuildingIndexesSurvivesCrash(indexClause, true);
        }
    }

    @Test
    public void testSyncJobParquetConversionWalSurvivesCrash() throws Exception {
        assertSyncJobParquetConversionSurvivesCrash(true);
    }

    @Test
    public void testSyncJobParquetGenerationFailedDirFsyncIsFailStop() throws Exception {
        Assume.assumeFalse("a directory takes no fsync on Windows", Os.isWindows());
        assertFailStop(true, true, new SyncFailureFacade("installGeneratedParquet", false));
    }

    @Test
    public void testSyncUpdateConvertingLicensedNewestDayBackSurvivesCrashAtEveryDurabilityOp() throws Exception {
        // An UPDATE sequenced while the licensed newest day was native applies after the job converted the day: it
        // converts the day back to native, in a commit of its own under the seqTxn before the UPDATE's, then updates
        // it. Power fails at each durability operation of the apply in turn. Recovery must apply the UPDATE whenever its
        // own commit did not survive, the conversion's included: the day ends native and updated, the index intact.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        runWithCrashFacade(() -> {
            int crashCount = 0;
            for (int op = 1; ; op++) {
                final String table = "u_" + op;
                createTable(table, true);
                final TableToken token = engine.verifyTableName(table);
                licenseNewestDay(token);
                execute("UPDATE " + table + " SET v = 30.0 WHERE ts >= '2024-01-03'");
                convertNewestDayInJob(token);
                assertNewestDayParquet(table, true);
                markDurableBaseline();

                crashFf.armCrashAt(crashFf.durabilityOpCount() + op);
                try {
                    drainWalQueue();
                } catch (Throwable th) {
                    if (crashFf.isCrashArmed()) {
                        throw th;
                    }
                }
                final boolean isCrashed = !crashFf.isCrashArmed();
                crashFf.armCrashAt(-1);
                if (isCrashed) {
                    crashCount++;
                    recoverAfterCrash(new TableToken[]{token});
                }
                Assert.assertFalse("crash at durability op " + op + ": the table must not be suspended", anyTableSuspended(token));
                assertNewestDayParquet(table, false);
                assertQuery("SELECT ts, s, v FROM " + table).timestamp("ts").expectSize().returns(UPDATED_ROWS);
                assertQuery("SELECT count() c FROM " + table + " WHERE s = 'a'").expectSize().noRandomAccess().returns("c\n2\n");
                releaseEngineHandles();
                if (!isCrashed) {
                    break;
                }
            }
            Assert.assertTrue("the sweep must crash the apply at least once", crashCount > 0);
        });
    }

    @Test
    public void testSyncWriterParquetRebuildFailedDataFsyncIsFailStop() throws Exception {
        assertWriterRebuildFailStop(new SyncFailureFacade("compactParquetPartition", false));
    }

    @Test
    public void testSyncWriterParquetRebuildFailedTxnMsyncIsFailStop() throws Exception {
        assertWriterRebuildFailStop(new SyncFailureFacade("publishCompactedParquetPartition", true));
    }

    @Test
    public void testSyncWriterParquetRebuildSurvivesCrash() throws Exception {
        for (String indexClause : INDEX_CLAUSES) {
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
            runWithCrashFacade(() -> {
                final TableToken token = createNotCompactParquetTable(indexClause);
                final long sourceNameTxn;
                try (TableReader reader = engine.getReader(token)) {
                    sourceNameTxn = reader.getTxFile().getPartitionNameTxn(0);
                }
                markDurableBaseline();
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                try (TableWriter writer = engine.getWriter(token, "test")) {
                    Assert.assertTrue(writer.compactParquetPartition(0));
                }
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                recoverAfterCrash(new TableToken[]{token});
                Assert.assertFalse("the table must not be suspended", anyTableSuspended(token));
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertNotEquals("the commit that named the rebuild must survive", sourceNameTxn, reader.getTxFile().getPartitionNameTxn(0));
                }
                final boolean isCovering = indexClause.contains("INCLUDE");
                assertQuery("SELECT ts, s, v FROM x WHERE ts IN '2024-01-01'").timestamp("ts").returns("""
                        ts\ts\tv
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-01T01:00:00.000000Z\tb\t4.0
                        2024-01-01T02:00:00.000000Z\ta\t5.0
                        """);
                assertQuery("SELECT ts, v FROM x WHERE ts IN '2024-01-01' AND s = 'a'")
                        .timestamp("ts")
                        .supportsRandomAccess(!isCovering)
                        .expectSize(isCovering)
                        .withPlanContaining("on: s")
                        .returns("""
                                ts\tv
                                2024-01-01T00:00:00.000000Z\t1.0
                                2024-01-01T02:00:00.000000Z\t5.0
                                """);
                execute("DROP TABLE x");
                drainWalQueue();
                releaseEngineHandles();
            });
        }
    }

    private static void assertFirstDayParquet(boolean expected) {
        try (TableReader reader = engine.getReader("x")) {
            final TxReader tx = reader.getTxFile();
            Assert.assertEquals("parquet", expected, tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
        }
    }

    private static void assertNewestDayParquet(boolean expected) {
        assertNewestDayParquet("x", expected);
    }

    private static void assertNewestDayParquet(String table, boolean expected) {
        try (TableReader reader = engine.getReader(table)) {
            final TxReader tx = reader.getTxFile();
            final int index = tx.getPartitionIndex(NEWEST_DAY);
            Assert.assertEquals("the newest day must be the last partition", tx.getPartitionCount() - 1, index);
            Assert.assertEquals("parquet", expected, tx.isPartitionParquet(index));
        }
    }

    private static void convertFirstDayInJob(TableToken token) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
            Assert.assertTrue("the request must dispatch the conversion", job.run());
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
    }

    private static void convertNewestDayInJob(TableToken token) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, NEWEST_DAY));
            Assert.assertTrue("the request must dispatch the conversion of the licensed newest day", job.run());
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
    }

    private static void generateFirstDayParquetInJob(TableToken token) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
            Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetGeneration(token, DAY));
            job.run();
        }
        engine.releaseAllReaders();
        engine.releaseAllWriters();
    }

    // What a storage policy's PARTITION_CONVERSION_LICENCE leaves: the newest day's rows licensed for conversion.
    private static void licenseNewestDay(TableToken token) {
        try (TableWriter writer = engine.getWriter(token, "licence")) {
            final TxWriter tx = writer.getTxWriter();
            tx.setPartitionConversionLicensed(tx.getPartitionCount() - 1, true);
            writer.commitSeqTxn();
        }
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertTrue("fixture: the newest day must be licensed", reader.getTxFile().isLastPartitionRunLicensed(reader.getTxFile().getPartitionCount() - 1));
        }
    }

    private static long parse(String timestamp) {
        try {
            return MicrosFormatUtils.parseTimestamp(timestamp);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Under SYNC, the job's swap or install meets a failed flush. Like every other failed data sync under SYNC, it
     * must poison the engine; the swap runs as a writer command, so nothing reaches a caller that could report it.
     */
    private void assertFailStop(boolean wal, boolean isGeneration, SyncFailureFacade ff) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(ff, () -> {
            createTable(wal);
            final TableToken token = engine.verifyTableName("x");
            ff.isArmed = true;
            try {
                if (isGeneration) {
                    generateFirstDayParquetInJob(token);
                } else {
                    convertFirstDayInJob(token);
                }
            } catch (Throwable ignore) {
                // The verdict is the engine's state, not how the job reports the failure.
            } finally {
                ff.isArmed = false;
            }
            final boolean isPoisoned = engine.isDurabilityFailed();
            engine.resetDurabilityFailure();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            Assert.assertEquals("the injected failure must have been reached", 1, ff.failureCount);
            Assert.assertTrue("a failed data sync under SYNC must poison the engine", isPoisoned);
        });
    }

    private void assertWriterRebuildFailStop(SyncFailureFacade ff) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(ff, () -> {
            final TableToken token = createNotCompactParquetTable("INDEX");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            boolean isDistressed = false;
            try (TableWriter writer = engine.getWriter(token, "test")) {
                ff.isArmed = true;
                try {
                    writer.compactParquetPartition(0);
                    Assert.fail("the injected failure must surface");
                } catch (CairoError | CairoException expected) {
                    isDistressed = writer.isDistressed();
                } finally {
                    ff.isArmed = false;
                }
            }
            final boolean isPoisoned = engine.isDurabilityFailed();
            engine.resetDurabilityFailure();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            Assert.assertEquals("the injected failure must have been reached", 1, ff.failureCount);
            Assert.assertTrue("the writer must not go on after a failed flush", isDistressed);
            Assert.assertTrue("a failed data sync under SYNC must poison the engine", isPoisoned);
        });
    }

    private TableToken createNotCompactParquetTable(String indexClause) throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, s SYMBOL " + indexClause + ", v DOUBLE, w LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO x VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 1.0, 10),
                    ('2024-01-01T01:00:00.000000Z', 'b', 4.0, 40),
                    ('2024-01-01T02:00:00.000000Z', 'a', 5.0, 50),
                    ('2024-01-02T00:00:00.000000Z', 'b', 2.0, 20),
                    ('2024-01-03T00:00:00.000000Z', 'a', 3.0, 30)
                """);
        drainWalQueue();
        execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        drainWalQueue();
        // The file keeps LONG, which makes the partition not compact.
        execute("ALTER TABLE x ALTER COLUMN w TYPE INT");
        drainWalQueue();
        return engine.verifyTableName("x");
    }

    // The recovered newest day, parquet or native, keeps taking rows.
    private void assertNewestDayTakesRows(TableToken token) throws Exception {
        final String table = token.getTableName();
        execute("INSERT INTO " + table + " VALUES ('2024-01-03T01:00:00.000000Z', 'b', 4.0)");
        drainWalQueue();
        Assert.assertFalse("a row for the newest day must not suspend the table", anyTableSuspended(token));
        assertQuery("SELECT ts, s, v FROM " + table).timestamp("ts").expectSize().returns(ROWS + "2024-01-03T01:00:00.000000Z\tb\t4.0\n");
    }

    private void assertRowsAndIndex() throws Exception {
        assertRowsAndIndex("x");
    }

    private void assertRowsAndIndex(String table) throws Exception {
        assertQuery("SELECT ts, s, v FROM " + table).timestamp("ts").expectSize().returns(ROWS);
        assertQuery("SELECT count() c FROM " + table + " WHERE s = 'a'").expectSize().noRandomAccess().returns("c\n2\n");
    }

    /**
     * Under SYNC, the first day is converted to parquet with its indexes built off the parquet file rather than
     * linked, since the indexed column has a top there, and the power fails. The conversion committed a durable
     * {@code _txn} naming the new partition directory, so the index files in it must survive along with the data.
     */
    private void assertSyncConversionRebuildingIndexesSurvivesCrash(String indexClause, boolean isJob) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        runWithCrashFacade(() -> {
            execute("CREATE TABLE y (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO y VALUES ('2024-01-01T00:00:00.000000Z', 1.0), ('2024-01-01T01:00:00.000000Z', 2.0)");
            execute("ALTER TABLE y ADD COLUMN s SYMBOL");
            execute("ALTER TABLE y ALTER COLUMN s ADD " + indexClause);
            execute("""
                    INSERT INTO y (ts, v, s) VALUES
                        ('2024-01-01T02:00:00.000000Z', 3.0, 'a'),
                        ('2024-01-01T03:00:00.000000Z', 4.0, 'b'),
                        ('2024-01-01T04:00:00.000000Z', 5.0, 'a'),
                        ('2024-01-02T00:00:00.000000Z', 6.0, 'a')
                    """);
            final TableToken token = engine.verifyTableName("y");
            markDurableBaseline();
            if (isJob) {
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine)) {
                    Assert.assertTrue(engine.getPartitionCompactionRequestQueue().tryRequestParquetConversion(token, DAY));
                    Assert.assertTrue("the request must dispatch the conversion", job.run());
                }
            } else {
                execute("ALTER TABLE y CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            crashAndReopen();
            try (TableReader reader = engine.getReader("y")) {
                final TxReader tx = reader.getTxFile();
                Assert.assertTrue("parquet [" + indexClause + ']', tx.isPartitionParquet(tx.getPartitionIndex(DAY)));
            }
            final boolean isCovering = indexClause.contains("INCLUDE");
            for (String key : new String[]{"a", "b"}) {
                printSql("SELECT ts, v FROM y WHERE s::STRING = '" + key + "'");
                assertQuery("SELECT ts, v FROM y WHERE s = '" + key + "'")
                        .timestamp("ts")
                        .supportsRandomAccess(!isCovering)
                        .expectSize(isCovering)
                        .withPlanContaining("on: s")
                        .returns(sink.toString());
            }
            execute("DROP TABLE y");
            releaseEngineHandles();
        });
    }

    /**
     * The job converts the first day to parquet under SYNC and the power fails. The conversion committed a durable
     * {@code _txn} naming the new partition directory, so the directory and every file in it must survive.
     */
    private void assertSyncJobParquetConversionSurvivesCrash(boolean wal) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        runWithCrashFacade(() -> {
            createTable(wal);
            final TableToken token = engine.verifyTableName("x");
            markDurableBaseline();
            convertFirstDayInJob(token);
            assertFirstDayParquet(true);
            if (wal) {
                recoverAfterCrash(new TableToken[]{token});
                Assert.assertFalse("the table must not be suspended", anyTableSuspended(token));
            } else {
                crashAndReopen();
            }
            // The superseded native directory may come back too, as its removal was not flushed; the purge takes it.
            assertFirstDayParquet(true);
            assertRowsAndIndex();
            releaseEngineHandles();
        });
    }

    private void createTable(boolean wal) throws Exception {
        createTable("x", wal);
    }

    private void createTable(String table, boolean wal) throws Exception {
        execute("CREATE TABLE " + table + " (ts TIMESTAMP, s SYMBOL INDEX, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY "
                + (wal ? "WAL" : "BYPASS WAL"));
        execute("""
                INSERT INTO %s VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 1.0),
                    ('2024-01-02T00:00:00.000000Z', 'b', 2.0),
                    ('2024-01-03T00:00:00.000000Z', 'a', 3.0)
                """.formatted(table));
        drainWalQueue();
    }

    /**
     * Once armed, fails the first {@code fsync}/{@code fsyncAndClose} (or synchronous {@code msync} when
     * {@code isMsync}) called from {@code caller} with a genuine data-sync failure, then behaves normally.
     */
    private static final class SyncFailureFacade extends TestFilesFacadeImpl {
        private final String caller;
        private final boolean isMsync;
        int failureCount;
        volatile boolean isArmed;

        SyncFailureFacade(String caller, boolean isMsync) {
            this.caller = caller;
            this.isMsync = isMsync;
        }

        @Override
        public void fsync(long fd) {
            if (!isMsync && isFailureDue()) {
                throw CairoException.dataSyncFailure(this, 5, "fsync", "injected fsync failure");
            }
            super.fsync(fd);
        }

        @Override
        public void fsyncAndClose(long fd) {
            if (!isMsync && isFailureDue()) {
                super.close(fd);
                throw CairoException.dataSyncFailure(this, 5, "fsyncAndClose", "injected fsync failure");
            }
            super.fsyncAndClose(fd);
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (isMsync && !async && isFailureDue()) {
                throw CairoException.dataSyncFailure(this, 5, "msync", "injected msync failure");
            }
            super.msync(addr, len, async);
        }

        private boolean isFailureDue() {
            if (!isArmed) {
                return false;
            }
            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                if (caller.equals(frame.getMethodName())) {
                    isArmed = false;
                    failureCount++;
                    return true;
                }
            }
            return false;
        }
    }
}
