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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PostingSealPurgeJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.PostingSealPurgeTask;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A query picks its index generation once and opens the covered files later. Every seal that replaces that generation
 * meanwhile must leave its files to the purge job until the query's reader lets go of its txn.
 */
public class CoveringIndexSealPurgeUnderReaderTest extends AbstractCairoTest {
    private static final long NEXT_PARTITION = 86_400_000_000L;
    // LIMIT counts first, which picks the generation without opening the covered files
    private static final String QUERY = "SELECT v FROM t WHERE s = 'k1' LIMIT 1_000_000";
    private static final int ROWS_PER_COMMIT = 10;
    private int commits;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        commits = 0;
        // A save point sets the index writers' txn tag itself, which would hide a commit that does not. The interval
        // has no effect while the clock is at 0
        setCurrentMicros(1_000_000);
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 3_600_000);
        // Classic partitions: merge-append tables take no WAL lag, and so never publish through the fast-lag path
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY_LIMIT, 10);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY_MULTIPLIER, 2);
        PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
        PostingIndexWriter.COVERING_AUTOSEAL_COUNT.set(0);
        PostingIndexWriter.COVERING_BLOCK_FASTPATH_COUNT.set(0);
        PostingIndexWriter.COVERING_MAX_GENCOUNT_OBSERVED.set(0);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        PostingIndexWriter.COVERING_COUNTERS_ENABLED = false;
        super.tearDown();
    }

    @Test
    public void testMultiKeyInKeepsItsRowsWhenCommitLandsBetweenKeys() throws Exception {
        // The server default
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, true);
        final AtomicBoolean isCommitDue = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                // The first key's cursor opens the covered file after it picked its generations
                if (Utf8s.containsAscii(name, "s.pc0") && isCommitDue.compareAndSet(true, false)) {
                    try {
                        insert(ROWS_PER_COMMIT);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            createTable(true);
            final LongList expected = new LongList();
            for (int i = 0; i < 3; i++) {
                insert(ROWS_PER_COMMIT);
                for (int x = 1; x <= ROWS_PER_COMMIT; x++) {
                    expected.add(10_000L * i + x);
                }
            }
            // Caches each key's generations in the pooled reader, for the query below to replay, and opens no covered file
            assertQuery("SELECT s, count() FROM t WHERE s IN ('k0', 'k1') ORDER BY s")
                    .noLeakCheck()
                    .withPlanContaining("CoveringIndex on: s")
                    .expectSize()
                    .returns("s\tcount\nk0\t15\nk1\t15\n");
            try (
                    RecordCursorFactory factory = select("SELECT v FROM t WHERE s IN ('k0', 'k1')");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                isCommitDue.set(true);
                final LongList actual = new LongList();
                while (cursor.hasNext()) {
                    actual.add((long) cursor.getRecord().getDouble(0));
                }
                Assert.assertFalse("the commit must land inside the query", isCommitDue.get());
                Assert.assertEquals(expected.toString(), actual.toString());
            }
            assertQuery("SELECT count() FROM t WHERE s IN ('k0', 'k1')").noLeakCheck().expectSize().noRandomAccess().returns("count\n40\n");
        });
    }

    @Test
    public void testNonWalSpillSeal() throws Exception {
        assertMemoryLeak(() -> {
            createTable(false);
            fillGenerations();
            // The commit's index update spills, so it publishes and seals before syncColumns() runs
            node1.setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256);
            engine.releaseAllWriters();
            // The query must read a later txn than the one the writer opens at: for that one, a seal keeps the
            // replaced files whatever its tag
            insert(ROWS_PER_COMMIT);
            assertSealKeepsFilesOfOpenQuery(() -> insert(5_000));
        });
    }

    @Test
    public void testOpenPartitionRollbackSeal() throws Exception {
        assertMemoryLeak(() -> {
            createTable(false);
            for (int i = 0; i < 3; i++) {
                insert(ROWS_PER_COMMIT);
            }
            engine.releaseAllWriters();
            plantUncommittedRows();
            // Opening the partition evicts the planted rows, which replaces the generation without a commit of its own.
            // The next commit hands the replaced files to the purge job.
            assertSealKeepsFilesOfOpenQuery(() -> {
                try (TableWriter writer = TestUtils.getWriter(engine, engine.verifyTableName("t"))) {
                    Assert.assertEquals(3 * ROWS_PER_COMMIT, writer.size());
                }
                insert(ROWS_PER_COMMIT);
            });
        });
    }

    /**
     * Opening the writer replaces a generation at the committed txn, then its first transaction abandons the seal it
     * put on top. The rollback must keep the purge of the first replaced generation, and drop that of the second one,
     * which is the live index again.
     */
    @Test
    public void testRollbackDropsOnlyPurgeOfAbandonedSeal() throws Exception {
        // The switch to a new partition seals from the second generation on
        node1.setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, 1);
        // A distressed writer cannot roll back: it closes, and the next one drops the abandoned seal
        for (boolean isDistressed : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                commits = 0;
                createTable(false);
                for (int i = 0; i < 3; i++) {
                    insert(ROWS_PER_COMMIT);
                }
                engine.releaseAllWriters();
                final Set<String> original = listIndexFiles();
                Assert.assertTrue(original.toString(), original.contains("s.pv.0"));
                plantUncommittedRows();
                drainPurgeQueue();
                try (TableWriter writer = TestUtils.getWriter(engine, engine.verifyTableName("t"))) {
                    Assert.assertTrue("the open must replace the generation", listIndexFiles().contains("s.pv.1"));
                    appendRow(writer, 50_000_000);
                    appendRow(writer, NEXT_PARTITION);
                    Assert.assertTrue("the switch must seal", listIndexFiles().contains("s.pv.2"));
                    if (isDistressed) {
                        writer.markDistressed();
                    } else {
                        writer.rollback();
                    }
                }
                insert(ROWS_PER_COMMIT);
                Assert.assertEquals("[0]", drainPurgeQueue().toString());
                // 5 of the 10 rows of each of the 4 commits
                Assert.assertEquals(20, readAll().length);
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                execute("DROP TABLE t");
            });
        }
    }

    @Test
    public void testRollbackKeepsPurgeOfGenerationReplacedAtOpen() throws Exception {
        for (int rollbacks : new int[]{1, 2}) {
            for (boolean isClosedBeforeCommit : new boolean[]{false, true}) {
                assertMemoryLeak(() -> {
                    commits = 0;
                    createTable(false);
                    for (int i = 0; i < 3; i++) {
                        insert(ROWS_PER_COMMIT);
                    }
                    engine.releaseAllWriters();
                    plantUncommittedRows();
                    assertSealKeepsFilesOfOpenQuery(() -> {
                        try (TableWriter writer = TestUtils.getWriter(engine, engine.verifyTableName("t"))) {
                            for (int i = 0; i < rollbacks; i++) {
                                appendRow(writer, NEXT_PARTITION);
                                writer.rollback();
                            }
                        }
                        if (isClosedBeforeCommit) {
                            engine.releaseAllWriters();
                        }
                    });
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    execute("DROP TABLE t");
                });
            }
        }
    }

    @Test
    public void testWalBlockAcrossPartitionsSeal() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            fillGenerations();
            assertSealKeepsFilesOfOpenQuery(() -> {
                // One block: its head seals the last partition, its tail then moves the indexers to a new one
                execute(insertSql(ROWS_PER_COMMIT));
                execute("INSERT INTO t SELECT (86_400_000_000 + x)::TIMESTAMP, 'k' || (x % 2), -x::DOUBLE FROM long_sequence(10)");
                drainWalQueue();
                Assert.assertEquals(1, PostingIndexWriter.COVERING_BLOCK_FASTPATH_COUNT.get());
            });
        });
    }

    /**
     * The last commit makes the head of the parked rows visible in place, then appends the rest to the same partition
     * through O3, which opens the partition's index anew before the commit lands.
     */
    @Test
    public void testWalFastLagRowsSurviveAppendInSameCommit() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        assertMemoryLeak(() -> {
            createTable(true);
            execute("INSERT INTO t VALUES (1, 'k1', 1)");
            // Parked whole: the next transaction lands between its rows
            execute("INSERT INTO t VALUES (2, 'k1', 2), (4, 'k1', 4)");
            execute("INSERT INTO t VALUES (3, 'k1', 3)");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("t")).getMemPressureControl().setMaxBlockRowCount(1);
            drainWalQueue();
            assertQuery("SELECT v FROM t").expectSize().returns("v\n1.0\n2.0\n3.0\n4.0\n");
            assertQuery("SELECT v FROM t WHERE s = 'k1'").noRandomAccess().sizeMayVary().returns("v\n1.0\n2.0\n3.0\n4.0\n");
        });
    }

    @Test
    public void testWalFastLagSeal() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            fillGenerations();
            assertSealKeepsFilesOfOpenQuery(() -> insert(ROWS_PER_COMMIT));
        });
    }

    @Test
    public void testWalFastLagSpillSeal() throws Exception {
        assertMemoryLeak(() -> {
            createTable(true);
            fillGenerations();
            // The index update itself spills, publishes and seals, ahead of the fast-lag publish
            node1.setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256);
            engine.releaseAllWriters();
            // The query must read a later txn than the one the writer opens at: for that one, a seal keeps the
            // replaced files whatever its tag
            insert(ROWS_PER_COMMIT);
            // That insert sealed too: a save point must not hold the files it replaced until the query is open
            releaseSavePointHolds("t");
            // A commit without a save point, right before the one under test
            insert(ROWS_PER_COMMIT);
            assertSealKeepsFilesOfOpenQuery(() -> insert(5_000));
        });
    }

    private static void appendRow(TableWriter writer, long timestamp) {
        final TableWriter.Row row = writer.newRow(timestamp);
        row.putSym(1, "k1");
        row.putDouble(2, 1);
        row.append();
    }

    // The generations of the index of t the writer handed over for deletion
    private static LongList drainPurgeQueue() {
        final SCSequence subSeq = engine.getMessageBus().getPostingSealPurgeSubSeq();
        final RingQueue<PostingSealPurgeTask> queue = engine.getMessageBus().getPostingSealPurgeQueue();
        final LongList sealTxns = new LongList();
        long cursor;
        while ((cursor = subSeq.next()) != -1) {
            if (cursor > -1) {
                final PostingSealPurgeTask task = queue.get(cursor);
                if (Chars.equals("s", task.getIndexColumnName())) {
                    sealTxns.add(task.getSealTxn());
                }
                task.clear();
                subSeq.done(cursor);
            } else {
                Os.pause();
            }
        }
        return sealTxns;
    }

    private static Set<String> listIndexFiles() {
        final File dir = new File(root, engine.verifyTableName("t").getDirName() + File.separator + "1970-01-01");
        final Set<String> names = new TreeSet<>();
        for (String name : dir.list()) {
            if (name.startsWith("s.pv") || name.startsWith("s.pc") && !name.startsWith("s.pci")) {
                names.add(name);
            }
        }
        return names;
    }

    private void assertSealKeepsFilesOfOpenQuery(SealAction seal) throws Exception {
        engine.releaseAllReaders();
        try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
            runPurge(job);
            final Set<String> before = listIndexFiles();
            final double[] expected = readAll();
            Assert.assertTrue(expected.length > 0);
            engine.releaseAllReaders();

            try (
                    RecordCursorFactory factory = select(QUERY);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(expected.length, cursor.size());
                seal.run();
                // Only the query may hold the replaced files
                releaseSavePointHolds("t");
                runPurge(job);
                final Set<String> replaced = new TreeSet<>(listIndexFiles());
                Assert.assertTrue("purged under an open query, before=" + before + ", after=" + replaced, replaced.containsAll(before));
                Assert.assertTrue("the write must replace the index files", replaced.size() > before.size());
                int count = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals(expected[count++], cursor.getRecord().getDouble(0), 0);
                }
                Assert.assertEquals(expected.length, count);
            }

            // Kept only as long as needed: the next commit releases what the query held
            engine.releaseAllReaders();
            insert(ROWS_PER_COMMIT);
            releaseSavePointHolds("t");
            runPurge(job);
            final Set<String> after = listIndexFiles();
            after.retainAll(before);
            Assert.assertTrue("not reclaimed after the query closed: " + after, after.isEmpty());
        }
    }

    private void createTable(boolean isWal) throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY "
                + (isWal ? "WAL" : "BYPASS WAL"));
    }

    // One generation per commit, up to one short of the count that seals
    private void fillGenerations() throws Exception {
        while (PostingIndexWriter.COVERING_MAX_GENCOUNT_OBSERVED.get() < PostingIndexUtils.MAX_GEN_COUNT - 1) {
            insert(ROWS_PER_COMMIT);
            Assert.assertTrue(commits <= PostingIndexUtils.MAX_GEN_COUNT);
        }
        Assert.assertEquals(0, PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get());
    }

    private void insert(int rows) throws Exception {
        execute(insertSql(rows));
        drainWalQueue();
    }

    private String insertSql(int rows) {
        final long base = 10_000L * commits++;
        return "INSERT INTO t SELECT (" + base + " + x)::TIMESTAMP, 'k' || (x % 2), (" + base + " + x)::DOUBLE FROM long_sequence(" + rows + ")";
    }

    // What a crash between the publish and the commit left behind when the publish carried the committed txn
    private void plantUncommittedRows() {
        final TableToken token = engine.verifyTableName("t");
        try (
                TableReader reader = engine.getReader(token);
                Path path = new Path().of(configuration.getDbRoot()).concat(token);
                PostingIndexWriter writer = new PostingIndexWriter(configuration)
        ) {
            TableUtils.setPathForNativePartition(path, ColumnType.TIMESTAMP, PartitionBy.DAY, 0, reader.getTxFile().getPartitionNameTxn(0));
            writer.of(path, "s", TableUtils.COLUMN_NAME_TXN_NONE);
            writer.setNextTxnAtSeal(reader.getTxFile().getTxn());
            final long rowCount = reader.getTxFile().getTransientRowCount();
            for (int i = 0; i < 5; i++) {
                writer.add(1, rowCount + i);
            }
            writer.setMaxValue(rowCount + 4);
            writer.commit();
        }
    }

    private double[] readAll() throws Exception {
        try (
                RecordCursorFactory factory = select(QUERY);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final double[] values = new double[(int) cursor.size()];
            for (int i = 0; i < values.length; i++) {
                Assert.assertTrue(cursor.hasNext());
                values[i] = cursor.getRecord().getDouble(0);
            }
            return values;
        }
    }

    private void runPurge(PostingSealPurgeJob job) {
        for (int i = 0; i < 6; i++) {
            setCurrentMicros(currentMicros + 1_000);
            job.run();
        }
    }

    @FunctionalInterface
    private interface SealAction {
        void run() throws Exception;
    }
}
