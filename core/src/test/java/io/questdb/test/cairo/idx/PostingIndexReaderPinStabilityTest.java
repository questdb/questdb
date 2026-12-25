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

package io.questdb.test.cairo.idx;

import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

public class PostingIndexReaderPinStabilityTest extends AbstractCairoTest {

    private static final int GENS = 6;
    private static final int ROWS_PER_GEN = 400;

    // As testPooledReaderSeesReindexedRows*, for a reader the pool hands out as a copy of another one
    @Test
    public void testCopiedReaderSeesReindexedRows() throws Exception {
        final ReindexFacade reindexFf = new ReindexFacade();
        assertMemoryLeak(reindexFf, () -> {
            createReindexTable(false);
            final AtomicReference<TableReader> second = new AtomicReference<>();
            final AtomicLong txn = new AtomicLong();
            reindexFf.arm(() -> {
                try (TableReader a = engine.getReader("t"); TableReader b = engine.getReader("t")) {
                    indexedRows(a);
                    indexedRows(b);
                    second.set(b);
                    txn.set(b.getTxn());
                }
            });
            execute("REINDEX TABLE t LOCK EXCLUSIVE");
            reindexFf.assertFired();

            try (
                    TableReader source = engine.getReader("t");
                    TableReader copy = engine.getReaderAtTxn(source, sqlExecutionContext)
            ) {
                Assert.assertSame(second.get(), copy);
                Assert.assertEquals(txn.get(), copy.getTxn());
                Assert.assertEquals("[1,3,5]", indexedRows(source).toString());
                Assert.assertEquals("[1,3,5]", indexedRows(copy).toString());
            }
        });
    }

    @Test
    public void testCoveredCursorSurvivesCommit() throws Exception {
        testCoveredCursorSurvivesCommit(false);
    }

    @Test
    public void testCoveredCursorSurvivesCommitReusedReader() throws Exception {
        testCoveredCursorSurvivesCommit(true);
    }

    @Test
    public void testCursorSurvivesCommitBwd() throws Exception {
        testCursorSurvivesPublish(false, false);
    }

    @Test
    public void testCursorSurvivesCommitFwd() throws Exception {
        testCursorSurvivesPublish(true, false);
    }

    @Test
    public void testCursorSurvivesSealAtPinBwd() throws Exception {
        testCursorSurvivesPublish(false, true);
    }

    @Test
    public void testCursorSurvivesSealAtPinFwd() throws Exception {
        testCursorSurvivesPublish(true, true);
    }

    @Test
    public void testPooledReaderSeesReindexedRowsBypassWal() throws Exception {
        testPooledReaderSeesReindexedRows(false);
    }

    @Test
    public void testPooledReaderSeesReindexedRowsWal() throws Exception {
        testPooledReaderSeesReindexedRows(true);
    }

    private static void addGen(PostingIndexWriter writer, int gen, long txn) {
        writer.setNextTxnAtSeal(txn);
        final long lo = (long) gen * ROWS_PER_GEN;
        for (int i = 0; i < ROWS_PER_GEN; i++) {
            writer.add((i * i) % 7 % 3, lo + i);
        }
        writer.setMaxValue(lo + ROWS_PER_GEN - 1);
        writer.commit();
    }

    // 'a' is in rows 1, 3 and 5 of the only partition
    private static void createReindexTable(boolean isWal) throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute("INSERT INTO t SELECT x::TIMESTAMP, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END, x FROM long_sequence(6)");
        if (isWal) {
            drainWalQueue();
        }
        // REINDEX takes the writer lock, and must meet a reader that has not opened the index yet
        engine.releaseAllWriters();
        engine.releaseAllReaders();
    }

    private static LongList drain(RowCursor cursor, LongList rows) {
        while (cursor.hasNext()) {
            rows.add(cursor.next());
        }
        return rows;
    }

    private static LongList expected(int key, boolean isForward) {
        final LongList rows = new LongList();
        for (int i = 0, n = GENS * ROWS_PER_GEN; i < n; i++) {
            final int row = isForward ? i : n - i - 1;
            final int j = row % ROWS_PER_GEN;
            if ((j * j) % 7 % 3 == key) {
                rows.add(row);
            }
        }
        return rows;
    }

    // The rows of 'a' in the table of createReindexTable()
    private static LongList indexedRows(TableReader reader) {
        final long rowCount = reader.openPartition(0);
        final int key = TableUtils.toIndexKey(reader.getSymbolMapReader(1).keyOf("a"));
        try (RowCursor cursor = reader.getIndexReader(0, 1, IndexReader.DIR_FORWARD).getCursor(key, 0, rowCount - 1)) {
            return drain(cursor, new LongList());
        }
    }

    private void testCoveredCursorSurvivesCommit(boolean isReused) throws Exception {
        final AtomicInteger remaps = new AtomicInteger();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                if (memoryTag == MemoryTag.MMAP_INDEX_READER) {
                    remaps.incrementAndGet();
                }
                return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t SELECT x::TIMESTAMP, 'k' || (x % 2), x::DOUBLE FROM long_sequence(2_000)");
            final int[] cover = {0};
            TableReader pooled = null;
            if (isReused) {
                try (TableReader reader = engine.getReader("t")) {
                    reader.openPartition(0);
                    try (RowCursor cursor = reader.getIndexReader(0, 1, IndexReader.DIR_FORWARD).getCursor(1, 0, 1_999, cover)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    pooled = reader;
                }
            }
            try (TableReader reader = engine.getReader("t")) {
                Assert.assertTrue(!isReused || pooled == reader);
                reader.openPartition(0);
                IndexReader index = reader.getIndexReader(0, 1, IndexReader.DIR_FORWARD);
                try (RowCursor a = index.getCursor(1, 0, 1_999, cover)) {
                    Assert.assertTrue(a.hasNext());
                    long row = a.next();
                    execute("INSERT INTO t SELECT (10_000 + x)::TIMESTAMP, 'k' || (x % 2), x::DOUBLE FROM long_sequence(50_000)");
                    remaps.set(0);
                    index = reader.getIndexReader(0, 1, IndexReader.DIR_FORWARD);
                    try (RowCursor b = index.getCursor(2, 0, 1_999, cover)) {
                        Assert.assertEquals("index files remapped under a live cursor", 0, remaps.get());
                        Assert.assertTrue(b.hasNext());
                        Assert.assertEquals(b.next() + 1, ((CoveringRowCursor) b).getCoveredDouble(0), 0);
                        int count = 1;
                        while (true) {
                            Assert.assertEquals(row + 1, ((CoveringRowCursor) a).getCoveredDouble(0), 0);
                            if (!a.hasNext()) {
                                break;
                            }
                            row = a.next();
                            count++;
                        }
                        Assert.assertEquals(1_000, count);
                    }
                }
            }
        });
    }

    private void testCursorSurvivesPublish(boolean isForward, boolean isSealAtPin) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    Path path = new Path().of(configuration.getDbRoot());
                    PostingIndexWriter writer = new PostingIndexWriter(configuration)
            ) {
                final int plen = path.size();
                writer.of(path.trimTo(plen), "s", COLUMN_NAME_TXN_NONE, true);
                for (int g = 0; g < GENS; g++) {
                    addGen(writer, g, 1);
                }
                try (AbstractPostingIndexReader reader = isForward
                        ? new PostingIndexFwdReader(configuration, path.trimTo(plen), "s", COLUMN_NAME_TXN_NONE, 0, 0, null, null, 0, 1)
                        : new PostingIndexBwdReader(configuration, path.trimTo(plen), "s", COLUMN_NAME_TXN_NONE, 0, 0, null, null, 0, 1)
                ) {
                    final long max = GENS * ROWS_PER_GEN - 1;
                    // A full pass caches the key's generations, which cursor a then replays
                    try (RowCursor warm = reader.getCursor(1, 0, max)) {
                        TestUtils.assertEquals(expected(1, isForward), drain(warm, new LongList()));
                    }
                    try (RowCursor a = reader.getCursor(1, 0, max)) {
                        final LongList rows = new LongList();
                        Assert.assertTrue(a.hasNext());
                        rows.add(a.next());
                        if (isSealAtPin) {
                            // The rollback at partition open seals with the committed txn, which the reader pins
                            writer.setNextTxnAtSeal(1);
                            writer.seal();
                        } else {
                            addGen(writer, GENS, 2);
                        }
                        reader.setPinnedTableTxn(1);
                        reader.reloadConditionally();
                        try (RowCursor b = reader.getCursor(2, 0, max)) {
                            TestUtils.assertEquals(expected(2, isForward), drain(b, new LongList()));
                        }
                        TestUtils.assertEquals(expected(1, isForward), drain(a, rows));
                    }
                    if (!isSealAtPin) {
                        reader.setPinnedTableTxn(2);
                        try (RowCursor c = reader.getCursor(1, max + 1, Long.MAX_VALUE)) {
                            Assert.assertTrue(c.hasNext());
                        }
                    }
                }
            }
        });
    }

    /**
     * Asserts that a pooled reader which first opened the index while REINDEX rebuilt it serves every row once REINDEX
     * is done, at the same txn: REINDEX commits none.
     */
    private void testPooledReaderSeesReindexedRows(boolean isWal) throws Exception {
        final ReindexFacade reindexFf = new ReindexFacade();
        assertMemoryLeak(reindexFf, () -> {
            createReindexTable(isWal);
            final String sql = "SELECT v FROM t WHERE s = 'a'";
            final AtomicReference<TableReader> queryReader = new AtomicReference<>();
            final AtomicLong queryTxn = new AtomicLong();
            engine.setReaderListener((reader, partitionIndex) -> {
                queryReader.set(reader);
                queryTxn.set(reader.getTxn());
            });
            try {
                reindexFf.arm(() -> {
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                    }
                });
                execute("REINDEX TABLE t LOCK EXCLUSIVE");
                reindexFf.assertFired();
                final TableReader reader = queryReader.getAndSet(null);
                final long txn = queryTxn.getAndSet(-1);
                Assert.assertNotNull(reader);

                assertQuery(sql).noLeakCheck().withPlanContaining("Index forward scan on: s").returns("""
                        v
                        2
                        4
                        6
                        """);
                Assert.assertSame(reader, queryReader.get());
                Assert.assertEquals(txn, queryTxn.get());
            } finally {
                engine.setReaderListener(null);
            }
        });
    }

    /**
     * Runs an action in the middle of REINDEX: the new key file of the partition exists, and no index entry is
     * published to it yet.
     */
    private static class ReindexFacade extends TestFilesFacadeImpl {
        private TestUtils.LeakProneCode action;
        private boolean hasFired;

        @Override
        public long openRO(LPSZ name) {
            // REINDEX opens the symbol column to read the rows it indexes
            if (action != null && Utf8s.endsWithAscii(name, Files.SEPARATOR + "s.d")) {
                final TestUtils.LeakProneCode code = action;
                action = null;
                try (Path path = new Path()) {
                    path.of(name).parent();
                    final LPSZ keyFile = PostingIndexUtils.keyFileName(path, "s", COLUMN_NAME_TXN_NONE);
                    Assert.assertTrue(exists(keyFile));
                    Assert.assertEquals("REINDEX published already", -1, PostingIndexUtils.readSealTxnFromKeyFile(this, keyFile));
                    code.run();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
                hasFired = true;
            }
            return super.openRO(name);
        }

        void arm(TestUtils.LeakProneCode action) {
            this.action = action;
        }

        void assertFired() {
            Assert.assertTrue("no query ran during REINDEX", hasFired);
        }
    }
}
