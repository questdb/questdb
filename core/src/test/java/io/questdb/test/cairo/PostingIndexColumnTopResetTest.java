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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.PostingSealPurgeJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.frm.Frame;
import io.questdb.cairo.frm.FrameColumn;
import io.questdb.cairo.frm.file.ContiguousFileIndexedFrameColumn;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.IndexWriter;
import io.questdb.cairo.idx.PostingIndexChainHeader;
import io.questdb.cairo.idx.PostingIndexKeyFileView;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.LongList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Regression tests for POSTING indexes on partitions whose row count shrank back to
 * (or stayed at) a column's columnTop while a .pk chain and pending seal purges or
 * pinned readers already exist in that partition directory.
 */
public class PostingIndexColumnTopResetTest extends AbstractCairoTest {
    private static final String DAY_DIR = "2022-02-24";
    private int purgeTick = 1;

    @Before
    public void setUpPostingColumnTop() {
        purgeTick = 1;
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY_LIMIT, 10);
        node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY_MULTIPLIER, 2);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 10);
    }

    @Test
    public void testAppendNewPartitionUnlinksHardLinkedStalePostingFiles() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym_post SYMBOL INDEX TYPE POSTING, sym_bmp SYMBOL INDEX TYPE BITMAP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1, 'A', 'BA'),
                    ('2022-02-26T00:00:00.000000Z', 3, 'C', 'BC')
                    """);
            final TableToken token = engine.verifyTableName("t");
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long day25 = MicrosFormatUtils.parseTimestamp("2022-02-25T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, day24, "sym_post");
            final long nextDirTxn;
            try (TableReader reader = engine.getReader(token)) {
                nextDirTxn = reader.getTxn();
            }
            engine.releaseAllReaders();

            final FilesFacade ff = configuration.getFilesFacade();
            final long liveSealBefore;
            final long livePkLenBefore;
            try (Path liveDir = partitionPath(token, day24, -1L);
                 Path staleNewDir = partitionPath(token, day25, nextDirTxn)) {
                final int liveLen = liveDir.size();
                final int staleLen = staleNewDir.size();
                liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(
                        ff,
                        PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn)
                );
                livePkLenBefore = ff.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn));
                TableUtils.createDirsOrFail(ff, staleNewDir.trimTo(staleLen), configuration.getMkDirMode());
                assertEquals(
                        0,
                        ff.hardLink(
                                PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn),
                                PostingIndexUtils.keyFileName(staleNewDir.trimTo(staleLen), "sym_post", colNameTxn)
                        )
                );
            }

            // O3 insert into brand-new 2022-02-25 (before maxTimestamp 2022-02-26) -> OPEN_NEW_PARTITION_FOR_APPEND.
            execute("INSERT INTO t VALUES ('2022-02-25T00:00:00.000000Z', 2, 'B', 'BB')");

            try (Path liveDir = partitionPath(token, day24, -1L)) {
                final int liveLen = liveDir.size();
                assertEquals(
                        liveSealBefore,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                ff,
                                PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn)
                        )
                );
                assertEquals(
                        livePkLenBefore,
                        ff.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn))
                );
            }

            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_post = 'B'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            2022-02-25T00:00:00.000000Z\t2\tB\tBB
                            """);
            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_post = 'A'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            2022-02-24T00:00:00.000000Z\t1\tA\tBA
                            """);
        });
    }

    @Test
    public void testCompactPartitionRewriteWithPostingAndStaleHardLinkedDir() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 8);

        final AtomicBoolean failRemovePv = new AtomicBoolean(false);
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (failRemovePv.get() && name != null && Utf8s.containsAscii(name, "sym_post.pv.")) {
                    return false;
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        v INT,
                        drop_me INT,
                        sym_bmp SYMBOL INDEX TYPE BITMAP,
                        sym_post SYMBOL INDEX TYPE POSTING
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("ALTER TABLE t DROP COLUMN drop_me");
            drainWalQueue();
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1, 'BA', 'PA'),
                    ('2022-02-24T00:00:10.000000Z', 2, 'BB', 'PB'),
                    ('2022-02-24T00:00:20.000000Z', 3, 'BC', 'PC'),
                    ('2022-02-25T00:00:00.000000Z', 4, 'BD', 'PD')
                    """);
            drainWalQueue();
            // O3 insert into 2022-02-24 makes it composite.
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 5, 'BE', 'PE')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            // Pass 1: compactPartition0 with a clean fresh directory (hasExistingTargetDir == false).
            try (TableWriter writer = engine.getWriter(token, "test")) {
                assertTrue(writer.compactPartitionNoCommit(0));
                writer.commit();
            }

            // Make 2022-02-24 composite again.
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:15.000000Z', 6, 'BF', 'PF')");
            drainWalQueue();

            final long colNameTxn = getColumnNameTxn(token, day24, "sym_post");
            final long liveNameTxn = getPartitionNameTxn(token, day24);
            // Pin a reader on liveNameTxn so writer.commit() does not synchronously purge liveDir
            // under NOSYNC before the test asserts that liveDir's .pk stays untouched.
            try (TableReader pinned = engine.getReader(token)) {
                final long nextDirTxn = pinned.getTxn();

                // Pass 2: plant a hard-linked .pk and .pv in the uncommitted nextDirTxn directory,
                // first trigger the stale-removal failure path, then allow removal to succeed.
                final long liveSealBefore;
                final long livePkLenBefore;
                try (Path liveDir = partitionPath(token, day24, liveNameTxn);
                     Path staleDir = partitionPath(token, day24, nextDirTxn)) {
                    final int liveLen = liveDir.size();
                    final int staleLen = staleDir.size();
                    liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(
                            faultFf,
                            PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn)
                    );
                    livePkLenBefore = faultFf.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn));
                    TableUtils.createDirsOrFail(faultFf, staleDir.trimTo(staleLen), configuration.getMkDirMode());
                    assertEquals(
                            0,
                            faultFf.hardLink(
                                    PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn),
                                    PostingIndexUtils.keyFileName(staleDir.trimTo(staleLen), "sym_post", colNameTxn)
                            )
                    );
                    assertEquals(
                            0,
                            faultFf.hardLink(
                                    PostingIndexUtils.valueFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn, liveSealBefore),
                                    PostingIndexUtils.valueFileName(staleDir.trimTo(staleLen), "sym_post", colNameTxn, liveSealBefore)
                            )
                    );
                }

                failRemovePv.set(true);
                try (TableWriter writer = engine.getWriter(token, "test")) {
                    writer.compactPartitionNoCommit(0);
                    fail("expected CairoException when stale posting sealed file cannot be removed");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "cannot remove stale index files");
                } finally {
                    failRemovePv.set(false);
                }

                // Retry with removal allowed: compaction removes the stale files and leaves live .pk untouched.
                try (TableWriter writer = engine.getWriter(token, "test")) {
                    assertTrue(writer.compactPartitionNoCommit(0));
                    writer.commit();
                }

                assertEquals(nextDirTxn, getPartitionNameTxn(token, day24));
                try (Path liveDir = partitionPath(token, day24, liveNameTxn)) {
                    final int liveLen = liveDir.size();
                    assertEquals(
                            liveSealBefore,
                            PostingIndexUtils.readSealTxnFromKeyFile(
                                    faultFf,
                                    PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn)
                            )
                    );
                    assertEquals(
                            livePkLenBefore,
                            faultFf.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn))
                    );
                }
            }

            assertQuery("SELECT ts, v, sym_bmp, sym_post FROM t WHERE sym_post = 'PF'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_bmp\tsym_post
                            2022-02-24T00:00:15.000000Z\t6\tBF\tPF
                            """);
            assertQuery("SELECT ts, v, sym_bmp, sym_post FROM t WHERE sym_bmp = 'PE' OR sym_post = 'PE'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_bmp\tsym_post
                            2022-02-24T00:00:05.000000Z\t5\tBE\tPE
                            """);
        });
    }

    @Test
    public void testCompositeCoveringPublishAtColumnTopWithStaleTailUsesDiscardForRebuild() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 8);

        final AtomicBoolean failDay26 = new AtomicBoolean(false);
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failDay26.get() && name != null && Utf8s.containsAscii(name, "2022-02-26")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:10.000000Z', 2),
                    ('2022-02-24T00:00:20.000000Z', 3),
                    ('2022-02-25T00:00:00.000000Z', 4)
                    """);
            drainWalQueue();
            // Make 2022-02-24 composite.
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 5)");
            drainWalQueue();

            // Add a covering POSTING column at 2022-02-24's current extent (columnTop == E).
            execute("ALTER TABLE t ADD COLUMN sym_cov SYMBOL");
            execute("ALTER TABLE t ALTER COLUMN sym_cov ADD INDEX TYPE POSTING INCLUDE (v)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, day24, "sym_cov");
            final long partNameTxn = getPartitionNameTxn(token, day24);

            // Pre-seed 2022-02-24 with an existing .pk whose head already holds an entry at rowId >= E
            // (as left behind by an earlier failed publish before txWriter.commit), then append into
            // 2022-02-24 via merge-append so publishCoveredIndexesForAppend sees !isFresh && lo == columnTop
            // && hasIndexedRowsAtOrAbove(lo) and rotates sealTxn via discardForRebuild().
            final long eBefore;
            try (TableReader reader = engine.getReader(token)) {
                eBefore = reader.getGeometry().getE(0);
            }
            try (Path dir = partitionPath(token, day24, partNameTxn);
                 PostingIndexWriter writer = new PostingIndexWriter(configuration, IndexType.POSTING)) {
                writer.of(dir, "sym_cov", colNameTxn, true);
                writer.setPartitionContext(day24, partNameTxn);
                writer.setNextTxnAtSeal(0L);
                writer.add(TableUtils.toIndexKey(0), eBefore);
                writer.setMaxValue(eBefore);
                writer.commit();
            }

            // Append 1 row into 2022-02-24 (at lo == columnTop == eBefore), triggering discardForRebuild().
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:15.000000Z', 50, 'COV1')");
            drainWalQueue();

            // Seed a stale tail above columnTop (at rowId == eMid > columnTop), then append again so
            // publishCoveredIndexesForAppend sees hasStaleIndexedTail && lo > columnTop and takes
            // rollbackConditionally(lo) instead of discardForRebuild().
            final long eMid;
            final long txnMid;
            try (TableReader reader = engine.getReader(token)) {
                eMid = reader.getGeometry().getE(0);
                txnMid = reader.getTxn();
            }
            assertTrue(eMid > eBefore);
            try (Path dir = partitionPath(token, day24, partNameTxn);
                 PostingIndexWriter writer = new PostingIndexWriter(configuration, IndexType.POSTING)) {
                writer.of(dir, "sym_cov", colNameTxn, false);
                writer.setPartitionContext(day24, partNameTxn);
                writer.setNextTxnAtSeal(txnMid);
                writer.add(TableUtils.toIndexKey(0), eMid);
                writer.setMaxValue(eMid);
                writer.commit();
            }

            execute("INSERT INTO t VALUES ('2022-02-24T00:00:25.000000Z', 60, 'COV2')");
            drainWalQueue();
            // Third normal append with no stale tail (hasStaleIndexedTail == false).
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:35.000000Z', 70, 'COV3')");
            drainWalQueue();

            assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT ts, v, sym_cov FROM t WHERE sym_cov = 'COV1'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_cov
                            2022-02-24T00:00:15.000000Z\t50\tCOV1
                            """);
            assertQuery("SELECT ts, v, sym_cov FROM t WHERE sym_cov = 'COV2'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_cov
                            2022-02-24T00:00:25.000000Z\t60\tCOV2
                            """);

            try (Path dir = partitionPath(token, day24, partNameTxn)) {
                final long sealTxn = PostingIndexUtils.readSealTxnFromKeyFile(
                        faultFf,
                        PostingIndexUtils.keyFileName(dir, "sym_cov", colNameTxn)
                );
                assertTrue("covering publish at columnTop must advance sealTxn past 0, got " + sealTxn, sealTxn >= 1);
            }
        });
    }

    @Test
    public void testCompositeLivePartitionColumnTopExistingKeyFileAndAppendNullsAndCacheModes() throws Exception {
        // Test executeCompositePlan with frame cache disabled (cacheEntry == null) and BITMAP + POSTING coexistence,
        // plus direct ContiguousFileIndexedFrameColumn paths at rowCount == columnTop with an existing .pk chain.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym_bmp SYMBOL INDEX TYPE BITMAP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1, 'B1'),
                    ('2022-02-24T00:00:10.000000Z', 2, 'B2'),
                    ('2022-02-24T00:00:20.000000Z', 3, 'B3'),
                    ('2022-02-25T00:00:00.000000Z', 4, 'B4')
                    """);
            drainWalQueue();
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 5, 'B5')");
            drainWalQueue();
            execute("ALTER TABLE t ADD COLUMN sym_post SYMBOL INDEX TYPE POSTING");
            execute("ALTER TABLE t ADD COLUMN sym_fresh SYMBOL INDEX TYPE POSTING");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, day24, "sym_post");
            final long partNameTxn = getPartitionNameTxn(token, day24);

            final long eBefore;
            final long txnBefore;
            try (TableReader reader = engine.getReader(token)) {
                eBefore = reader.getGeometry().getE(0);
                txnBefore = reader.getTxn();
            }

            // Pre-create sym_post.pk at sealTxn=1 (visible from txnBefore) with a stale entry at
            // rowId == eBefore (== columnTop), so ContiguousFileIndexedFrameColumn.ofRW probes
            // ff.exists(keyFile) == true (isInit = false) and indexWrittenRows takes the
            // pw.discardForRebuild() branch, rotating sealTxn 1 -> 2 and queueing a [txnBefore, txnBefore+1) purge.
            try (Path dir = partitionPath(token, day24, partNameTxn);
                 PostingIndexWriter writer = new PostingIndexWriter(configuration, IndexType.POSTING)) {
                writer.of(dir, "sym_post", colNameTxn, true);
                writer.setPartitionContext(day24, partNameTxn);
                writer.setNextTxnAtSeal(txnBefore);
                writer.add(TableUtils.toIndexKey(0), eBefore);
                writer.setMaxValue(eBefore);
                writer.commit();
                writer.seal();
            }

            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                execute("INSERT INTO t VALUES ('2022-02-24T00:00:15.000000Z', 6, 'B6', 'P1', 'PF1')");
                drainWalQueue();
                // Release inactive writer & readers so adaptive commit advances its durable epoch
                // and no reader pins txn < 5, unblocking PostingSealPurgeOperator.
                engine.releaseInactive();
                runPurgeJob(purgeJob, 4);
            }

            assertQuery("SELECT ts, v, sym_bmp, sym_post, sym_fresh FROM t WHERE sym_post = 'P1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_bmp\tsym_post\tsym_fresh
                            2022-02-24T00:00:15.000000Z\t6\tB6\tP1\tPF1
                            """);
            assertQuery("SELECT ts, v, sym_fresh FROM t WHERE sym_fresh = 'PF1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_fresh
                            2022-02-24T00:00:15.000000Z\t6\tPF1
                            """);

            try (Path dir = partitionPath(token, day24, partNameTxn)) {
                final int dLen = dir.size();
                final long sealTxn = PostingIndexUtils.readSealTxnFromKeyFile(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_post", colNameTxn)
                );
                assertTrue("live composite append at columnTop must advance sealTxn past 1, got " + sealTxn, sealTxn >= 2);
                assertFalse(
                        "superseded sealTxn=1 from composite frame must be drained and purged",
                        configuration.getFilesFacade().exists(
                                PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_post", colNameTxn, 1)
                        )
                );
            }

            // Exercise ContiguousFileIndexedFrameColumn.appendNulls directly at rowCount == columnTop:
            // both with stale rows >= columnTop (discardForRebuild branch) and without (rollbackConditionally branch).
            try (Path tmpDir = new Path().of(configuration.getDbRoot()).concat("append_nulls_col_top")) {
                TableUtils.createDirsOrFail(configuration.getFilesFacade(), tmpDir, configuration.getMkDirMode());
                final int dLen = tmpDir.size();
                try (PostingIndexWriter seed = new PostingIndexWriter(configuration, IndexType.POSTING)) {
                    seed.of(tmpDir.trimTo(dLen), "s", TableUtils.COLUMN_NAME_TXN_NONE, true);
                    seed.setPartitionContext(day24, -1L);
                    seed.setNextTxnAtSeal(1L);
                    seed.add(TableUtils.toIndexKey(1), 5L);
                    seed.setMaxValue(5L);
                    seed.commit();
                    seed.seal();
                }

                try (ContiguousFileIndexedFrameColumn col = new ContiguousFileIndexedFrameColumn(configuration)) {
                    col.ofRW(tmpDir.trimTo(dLen), "s", TableUtils.COLUMN_NAME_TXN_NONE, ColumnType.SYMBOL, 16, IndexType.POSTING, 5L, 0, true);
                    col.setPartitionContext(day24, -1L);
                    col.setUpcomingTableTxn(2L);
                    // Stale rowId 5 >= columnTop 5 with sourceColumnTop > 0 -> takes pw.discardForRebuild().
                    col.appendNulls(5L, 2L, CommitMode.NOSYNC);
                    // Subsequent appendNulls above columnTop -> takes rollbackConditionally().
                    col.setUpcomingTableTxn(3L);
                    col.appendNulls(7L, 1L, CommitMode.NOSYNC);
                    // Zero-length appendNulls at columnTop -> skips discardForRebuild().
                    col.appendNulls(5L, 0L, CommitMode.NOSYNC);
                    assertNotNull(col.getIndexWriter());
                }

                // Fresh POSTING column at columnTop with no stale rows -> hasIndexedRowsAtOrAbove == false.
                try (ContiguousFileIndexedFrameColumn col = new ContiguousFileIndexedFrameColumn(configuration)) {
                    col.ofRW(tmpDir.trimTo(dLen), "s_fresh", TableUtils.COLUMN_NAME_TXN_NONE, ColumnType.SYMBOL, 16, IndexType.POSTING, 5L, 0, true);
                    col.setPartitionContext(day24, -1L);
                    col.setUpcomingTableTxn(1L);
                    col.appendNulls(5L, 2L, CommitMode.NOSYNC);
                    assertNotNull(col.getIndexWriter());
                }

                // BITMAP column at columnTop -> instanceof PostingIndexWriter == false.
                try (ContiguousFileIndexedFrameColumn col = new ContiguousFileIndexedFrameColumn(configuration)) {
                    col.ofRW(tmpDir.trimTo(dLen), "s_bmp", TableUtils.COLUMN_NAME_TXN_NONE, ColumnType.SYMBOL, 16, IndexType.BITMAP, 5L, 0, true);
                    col.appendNulls(5L, 2L, CommitMode.NOSYNC);
                    assertNotNull(col.getIndexWriter());
                }

                final long sealAfter = PostingIndexUtils.readSealTxnFromKeyFile(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.keyFileName(tmpDir.trimTo(dLen), "s", TableUtils.COLUMN_NAME_TXN_NONE)
                );
                assertTrue("appendNulls at columnTop must rotate sealTxn past 1, got " + sealAfter, sealAfter >= 2);
            }

            // Exercise FrameImpl.getKeptIndexWriter when columnIndex >= keptColumns.size() or column is not indexed.
            try (TableWriter writer = engine.getWriter(token, "test");
                 Path dir = partitionPath(token, day24, partNameTxn);
                 Frame frame = engine.getFrameFactory().openRW(dir, day24, writer.getMetadata(), writer.getColumnVersionWriter(), eBefore)) {
                assertNull(frame.getKeptIndexWriter(0));
                frame.setKeepColumnsOpen(true);
                final FrameColumn vCol = frame.openColumn(1);
                frame.releaseColumn(vCol);
                assertNull(frame.getKeptIndexWriter(1));
                assertNull(frame.getKeptIndexWriter(99));
            }
        });
    }

    @Test
    public void testCompositePlanOpenFailureWithCacheUnpopulatedFreesFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, 4);
        final AtomicBoolean failNextOpen = new AtomicBoolean(false);
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failNextOpen.get() && name != null && Utf8s.containsAscii(name, "sym_post.d")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(faultFf, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym_post SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1, 'A'),
                    ('2022-02-24T00:00:10.000000Z', 2, 'B'),
                    ('2022-02-25T00:00:00.000000Z', 3, 'C')
                    """);
            drainWalQueue();

            execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 5, 'D')");
            failNextOpen.set(true);
            try {
                drainWalQueue();
            } finally {
                failNextOpen.set(false);
            }
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            assertQuery("SELECT ts, v, sym_post FROM t WHERE sym_post = 'D'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post
                            2022-02-24T00:00:05.000000Z\t5\tD
                            """);
        });
    }

    @Test
    public void testCompositeTouchingPiecesDedupWithPostingDefersStagingIndex() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 8);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (i INT, sym SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT x::INT + 90_000, ('S' || (x % 5))::SYMBOL, timestamp_sequence('2020-02-06', 60*1_000_000L) ts FROM long_sequence(1)");
            drainWalQueue();
            execute("INSERT INTO x SELECT x::INT, ('S' || (x % 5))::SYMBOL, timestamp_sequence('2020-02-03', 15*1_000_000L) ts FROM long_sequence(5_760)");
            drainWalQueue();
            execute("INSERT INTO x SELECT x::INT + 70_000, ('S' || (x % 5))::SYMBOL, timestamp_sequence('2020-02-03T04:00:07', 5*1_000_000L) ts FROM long_sequence(200)");
            drainWalQueue();

            final TableToken xt = engine.verifyTableName("x");
            final long tieTs;
            try (TableReader reader = engine.getReader(xt)) {
                final PartitionGeometry geometry = reader.getGeometry();
                assertTrue("fixture must create multiple pieces", geometry.getPieceCount(0) > 1);
                tieTs = geometry.getPieceTimestampHi(0, 0);
            }

            execute("INSERT INTO x (i, sym, ts) SELECT (-1)::INT, 'TIE1'::SYMBOL, " + tieTs + "::TIMESTAMP FROM long_sequence(1)");
            drainWalQueue();
            execute("ALTER TABLE x DEDUP ENABLE UPSERT KEYS(ts)");
            drainWalQueue();

            execute("INSERT INTO x (i, sym, ts) SELECT (-2)::INT, 'TIE2'::SYMBOL, " + tieTs + "::TIMESTAMP FROM long_sequence(1)");
            drainWalQueue();

            assertFalse("dedup commit on touching composite pieces must not suspend table", engine.getTableSequencerAPI().isSuspended(xt));
            assertQuery("SELECT i, sym FROM x WHERE sym = 'TIE2'")
                    .noLeakCheck()
                    .returns("""
                            i\tsym
                            -2\tTIE2
                            -2\tTIE2
                            """);
        });
    }

    @Test
    public void testCompositePlanRollbackReencodePostSwitchFailureDoesNotPublishOrphanPurge() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, String.valueOf(256L << 20));
        setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_KEY_APPEND_PAGE_SIZE, String.valueOf(512L * 1024));
        setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, "16");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, String.valueOf(50L << 20));
        assertRollbackPostSwitchDoesNotPublishOrphanPurge(true, false);
    }

    @Test
    public void testCopySquashWithoutPreExistingDirAndWithoutPostingIndex() throws Exception {
        assertMemoryLeak(() -> {
            // Table 1: WITH posting index, copy-squash into a clean non-existing target dir.
            execute("CREATE TABLE t1 (ts TIMESTAMP, v INT, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t1 VALUES
                    ('2022-02-24T00:00:00.000000Z', 1, 'A'),
                    ('2022-02-24T00:10:00.000000Z', 2, 'B'),
                    ('2022-02-24T00:20:00.000000Z', 3, 'C')
                    """);
            final TableToken tok1 = engine.verifyTableName("t1");
            try (TableReader pinned = engine.getReader(tok1)) {
                execute("INSERT INTO t1 VALUES ('2022-02-24T00:15:00.000000Z', 4, 'D')");
                execute("ALTER TABLE t1 SQUASH PARTITIONS");
                assertEquals(3L, pinned.openPartition(0));
            }
            assertQuery("SELECT ts, v, sym FROM t1 WHERE sym = 'D'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym
                            2022-02-24T00:15:00.000000Z\t4\tD
                            """);

            // Table 2: WITHOUT posting index, copy-squash exercises hasPostingIndex() == false.
            execute("CREATE TABLE t2 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t2 VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-24T00:20:00.000000Z', 3)
                    """);
            final TableToken tok2 = engine.verifyTableName("t2");
            try (TableReader pinned = engine.getReader(tok2)) {
                execute("INSERT INTO t2 VALUES ('2022-02-24T00:15:00.000000Z', 4)");
                execute("ALTER TABLE t2 SQUASH PARTITIONS");
                assertEquals(3L, pinned.openPartition(0));
            }
            assertQuery("SELECT count() FROM t2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);
        });
    }

    @Test
    public void testO3CopyJobInlineSealPostSwitchFailureDoesNotPublishOrphanPurge() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, "1");
        setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_KEY_APPEND_PAGE_SIZE, "4096");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, String.valueOf(50L << 20));

        final AtomicReference<PostingSealPurgeJob> purgeJobRef = new AtomicReference<>();
        final AtomicLong trackedPkFd = new AtomicLong(-1L);
        final AtomicReference<String> trackedPkPath = new AtomicReference<>("");
        final AtomicLong trackedNewPvFd = new AtomicLong(-1L);
        final AtomicBoolean isPostSwitchPkFailArmed = new AtomicBoolean(false);
        final AtomicInteger newPvMmapCount = new AtomicInteger(0);
        final AtomicBoolean isPostSwitchFaultFired = new AtomicBoolean(false);
        final AtomicBoolean isFaultInSeal = new AtomicBoolean(false);
        final AtomicBoolean isRetryPurgeArmed = new AtomicBoolean(false);
        final AtomicBoolean isInPurgeHook = new AtomicBoolean(false);
        final AtomicBoolean hasPurgeHookRun = new AtomicBoolean(false);
        final AtomicReference<String> targetPvSuffix = new AtomicReference<>("");
        final AtomicLong targetSealTxn = new AtomicLong(0L);

        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isPostSwitchPkFailArmed.get() && fd == trackedNewPvFd.get() && fd >= 0) {
                    // 1st mmap opens the staged seal value file; 2nd mmap switches it into valueMem.
                    newPvMmapCount.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                if (isPostSwitchPkFailArmed.get() && newPvMmapCount.get() >= 2 && fd == trackedPkFd.get() && fd >= 0) {
                    final long curHead;
                    try (Path tmp = new Path()) {
                        curHead = PostingIndexUtils.readSealTxnFromKeyFile(FilesFacadeImpl.INSTANCE, tmp.of(trackedPkPath.get()).$());
                    }
                    if (curHead < targetSealTxn.get()
                            && currentStackContains("O3CopyJob.updateIndex")
                            && isPostSwitchFaultFired.compareAndSet(false, true)) {
                        isFaultInSeal.set(currentStackContains("PostingIndexWriter.seal"));
                        isPostSwitchPkFailArmed.set(false);
                        return -1L;
                    }
                }
                return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd >= 0 && name != null && Utf8s.containsAscii(name, DAY_DIR)) {
                    if (Utf8s.endsWithAscii(name, "sym.pk")) {
                        trackedPkFd.set(fd);
                        trackedPkPath.set(lpszToString(name));
                    } else if (isPostSwitchPkFailArmed.get() && Utf8s.containsAscii(name, "sym.pv.")) {
                        final String pathStr = lpszToString(name);
                        final int dot = pathStr.lastIndexOf('.');
                        if (dot > 0) {
                            final long sealTxn = Long.parseLong(pathStr.substring(dot + 1));
                            if (sealTxn > targetSealTxn.get()) {
                                targetSealTxn.set(sealTxn);
                                trackedNewPvFd.set(fd);
                                newPvMmapCount.set(0);
                            }
                        }
                    } else if (isRetryPurgeArmed.get()
                            && !targetPvSuffix.get().isEmpty()
                            && Utf8s.endsWithAscii(name, targetPvSuffix.get())
                            && isInPurgeHook.compareAndSet(false, true)) {
                        try {
                            hasPurgeHookRun.set(true);
                            isRetryPurgeArmed.set(false);
                            final PostingSealPurgeJob job = purgeJobRef.get();
                            if (job != null) {
                                runPurgeJob(job, 3);
                            }
                        } finally {
                            isInPurgeHook.set(false);
                        }
                    }
                }
                return fd;
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                final String suffix = targetPvSuffix.get();
                if (name != null && !suffix.isEmpty() && Utf8s.endsWithAscii(name, suffix)) {
                    return FilesFacadeImpl.INSTANCE.removeQuiet(name);
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                purgeJobRef.set(purgeJob);
                execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                        ('2022-02-24T00:00:00.000000Z', 'A', 1),
                        ('2022-02-24T00:00:01.000000Z', 'B', 2),
                        ('2022-02-25T00:00:00.000000Z', 'Z', 100)
                        """);

                final TableToken token = engine.verifyTableName("t");
                final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long pageSize = Files.PAGE_SIZE;
                final long targetSlackLo = (127L * 48L) % pageSize;
                int expectedACount = 1;
                try (Path dir = partitionPath(token, dayTs, getPartitionNameTxn(token, dayTs))) {
                    final int dLen = dir.size();
                    for (int s = 0; s < 1_000; s++) {
                        final long[] meta = readPkMeta(dir.trimTo(dLen).concat("sym.pk"));
                        final long slack = meta[0] - meta[1];
                        if (slack >= targetSlackLo && slack <= targetSlackLo + 96) {
                            break;
                        }
                        final long sec = 2L + s;
                        final String ts = String.format("2022-02-24T%02d:%02d:%02d.000000Z", (int) (sec / 3600), (int) ((sec % 3600) / 60), (int) (sec % 60));
                        execute("INSERT INTO t VALUES ('" + ts + "', 'A', " + (10 + s) + ")");
                        expectedACount++;
                    }
                }
                runPurgeJob(purgeJob, 3);

                // Pin a reader at T-1 and advance txn to T so an orphan [0, T) purge would defer for retry.
                try (TableReader pinnedReader = engine.getReader(token)) {
                    execute("INSERT INTO t VALUES ('2022-02-25T00:00:01.000000Z', 'Z', 101)");
                    isPostSwitchPkFailArmed.set(true);
                    try {
                        execute("""
                                INSERT INTO t
                                SELECT
                                    '2022-02-24T01:00:00.000000Z'::timestamp + x * 10,
                                    ('K' || (x % 8))::symbol,
                                    x::int
                                FROM long_sequence(1_000_000)
                                """);
                        fail("expected inline seal post-switch mremap failure");
                    } catch (CairoException expected) {
                        assertTrue("post-switch mremap fault did not fire", isPostSwitchFaultFired.get());
                        assertTrue("fault did not fire inside PostingIndexWriter.seal", isFaultInSeal.get());
                    } finally {
                        isPostSwitchPkFailArmed.set(false);
                    }
                    targetPvSuffix.set("sym.pv." + targetSealTxn.get());
                    runPurgeJob(purgeJob, 2);
                    assertNotNull(pinnedReader);
                }
                engine.releaseInactive();

                final long reusedSeal = targetSealTxn.get();
                assertQuery("SELECT count() FROM \"sys.posting_seal_purge_log\" WHERE seal_txn = " + reusedSeal)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n0\n");

                isRetryPurgeArmed.set(true);
                execute("INSERT INTO t VALUES ('2022-02-24T01:00:00.000000Z', 'A', 777)");
                expectedACount++;
                assertTrue("retry did not open reused sym.pv." + reusedSeal, hasPurgeHookRun.get());

                execute("INSERT INTO t VALUES ('2022-02-24T05:00:00.000000Z', 'A', 778)");
                expectedACount++;
                execute("INSERT INTO t VALUES ('2022-02-25T01:00:00.000000Z', 'Z', 102)");

                assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + expectedACount + "\n");

                engine.releaseAllReaders();
                runPurgeJob(purgeJob, 4);
                assertQuery("SELECT count() FROM \"sys.posting_seal_purge_log\" WHERE seal_txn = " + reusedSeal)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n0\n");
                try (Path dir = partitionPath(token, dayTs, getPartitionNameTxn(token, dayTs))) {
                    final int dLen = dir.size();
                    assertTrue(
                            "reused live sym.pv." + reusedSeal + " must survive",
                            FilesFacadeImpl.INSTANCE.exists(dir.trimTo(dLen).concat("sym.pv." + reusedSeal).$())
                    );
                    assertFalse(
                            "superseded sym.pv." + (reusedSeal - 1) + " must be purged after commit",
                            FilesFacadeImpl.INSTANCE.exists(dir.trimTo(dLen).concat("sym.pv." + (reusedSeal - 1)).$())
                    );
                }
            } finally {
                purgeJobRef.set(null);
            }
        });
    }

    @Test
    public void testO3CopyJobRollbackReencodePostSwitchFailureDoesNotPublishOrphanPurge() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, String.valueOf(256L << 20));
        setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_KEY_APPEND_PAGE_SIZE, String.valueOf(512L * 1024));
        setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, "16");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, String.valueOf(50L << 20));
        assertRollbackPostSwitchDoesNotPublishOrphanPurge(false, false);
    }

    @Test
    public void testO3CopyJobRollbackReencodePostSwitchFailureWithPinnedReaderDoesNotPublishOrphanPurge() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, String.valueOf(256L << 20));
        setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_KEY_APPEND_PAGE_SIZE, String.valueOf(512L * 1024));
        setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, "16");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, String.valueOf(50L << 20));
        assertRollbackPostSwitchDoesNotPublishOrphanPurge(false, true);
    }

    @Test
    public void testMoveTailToFreshPartitionWithPostingAndStaleHardLinkedDir() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 16);
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_MIN_SIZE, "1T");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);
        setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 50);
        setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 50);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (i INT, sym SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT x::INT, ('S' || (x % 11))::SYMBOL, timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(20_000)");
            drainWalQueue();

            // Build >10% dead waste in a narrow tail near hour 5 so MOVE-TAIL leaves the large front untouched.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1T");
            for (int r = 0; r < 5; r++) {
                execute("INSERT INTO x SELECT (x + " + (100_000 + r * 1_000) + ")::INT, 'TAIL'::SYMBOL, timestamp_sequence('2024-01-01T05:00:00', 1_000_000L) ts FROM long_sequence(200)");
                drainWalQueue();
            }
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 512);

            // Force MOVE-TAIL via piece cap.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, Long.MAX_VALUE / 8);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_PIECE_THRESHOLD, 2);

            final TableToken token = engine.verifyTableName("x");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final int partsBefore;
            try (TableReader reader = engine.getReader(token)) {
                partsBefore = reader.getPartitionCount();
            }
            for (int p = 0; p < 6; p++) {
                final String passDay = "2024-01-0" + (p + 2);
                execute("INSERT INTO x SELECT x::INT, 'PASS'::SYMBOL, timestamp_sequence('" + passDay + "', 60*1_000_000L) ts FROM long_sequence(2)");
                drainWalQueue();
            }

            // Verify MOVE-TAIL split out a tail sibling partition and indexed 'TAIL' cleanly.
            try (TableReader reader = engine.getReader(token)) {
                assertTrue("MOVE-TAIL must add a sibling partition for 2024-01-01", reader.getPartitionCount() > partsBefore + 6);
                assertEquals(dayTs, reader.getTxFile().getPartitionTimestampByIndex(0));
            }
            assertQuery("SELECT count() FROM x WHERE sym = 'TAIL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1000
                            """);
        });
    }

    @Test
    public void testPostingO3PathContextOverloadsAndExistingPartitionProbe() throws Exception {
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            try (Path dir = new Path().of(configuration.getDbRoot()).concat("o3_ctx_test")) {
                TableUtils.createDirsOrFail(ff, dir, configuration.getMkDirMode());
                final int dLen = dir.size();

                // 1. 4-arg IndexWriter.setO3PathContext delegates to 7-arg with partitionTimestamp = Long.MIN_VALUE.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setO3PathContext(dir.trimTo(dLen), "sym4", TableUtils.COLUMN_NAME_TXN_NONE, 1L);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(0), 0L);
                    writer.setMaxValue(0L);
                    writer.commit();
                }

                // 2. 7-arg with isExistingPartition=true on a virgin column (no .pk yet) creates fresh .pk.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 2L, dayTs, -1L, true);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(1), 5L);
                    writer.setMaxValue(5L);
                    writer.commit();
                    writer.seal();
                }

                // 3. 7-arg with isExistingPartition=true and isInit=false reopens existing .pk directly.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 3L, dayTs, -1L, true);
                    writer.openFromO3Context(false);
                    writer.add(TableUtils.toIndexKey(1), 6L);
                    writer.setMaxValue(6L);
                    writer.commit();
                }

                assertEquals(
                        1L,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                ff,
                                PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE)
                        )
                );
            }
        });
    }

    @Test
    public void testSplitPartitionRemovalWithPostingAndStaleHardLinkedDir() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym_post SYMBOL INDEX TYPE POSTING, sym_bmp SYMBOL INDEX TYPE BITMAP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1, 'A', 'BA'),
                    ('2022-02-24T00:00:01.000000Z', 2, 'B', 'BB'),
                    ('2022-02-24T00:00:02.000000Z', 3, 'C', 'BC'),
                    ('2022-02-24T00:00:10.000000Z', 4, 'D', 'BD'),
                    ('2022-02-24T00:00:20.000000Z', 5, 'E', 'BE'),
                    ('2022-02-25T00:00:00.000000Z', 6, 'F', 'BF')
                    """);
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, day24, "sym_post");
            final long livePartTxn = getPartitionNameTxn(token, day24);

            // Create two split partitions so removing the middle one triggers processSplitPartitionRemoval twice:
            // once into a fresh dir and once into a pre-existing stale hard-linked dir.
            try (TableReader r0 = engine.getReader(token)) {
                execute("INSERT INTO t VALUES ('2022-02-24T00:00:15.000000Z', 15, 'S1', 'BS1')");
                drainWalQueue();
                execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 5, 'S2', 'BS2')");
                drainWalQueue();
                assertEquals(5L, r0.openPartition(0));
            }

            // Pass 1: empty the 00:00:02.000001 split -> processSplitPartitionRemoval creates 00:00:01.000001 cleanly.
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                walWriter.commitWithParams(
                        MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:02.000001Z"),
                        MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:10.000001Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();

            // Pass 2: plant a hard-linked .pk in the uncommitted next split dir 00:00:00.000001.{nextDirTxn},
            // then empty 00:00:01.000001 -> processSplitPartitionRemoval cleans the stale dir without mutating live .pk.
            final long nextDirTxn;
            try (TableReader reader = engine.getReader(token)) {
                nextDirTxn = reader.getTxn();
            }
            final long nextSplitTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000001Z");
            final FilesFacade ff = configuration.getFilesFacade();
            final long liveSealBefore;
            final long livePkLenBefore;
            try (Path liveDir = partitionPath(token, day24, livePartTxn);
                 Path staleDir = partitionPath(token, nextSplitTs, nextDirTxn)) {
                final int liveLen = liveDir.size();
                final int staleLen = staleDir.size();
                liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(
                        ff,
                        PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn)
                );
                livePkLenBefore = ff.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn));
                TableUtils.createDirsOrFail(ff, staleDir.trimTo(staleLen), configuration.getMkDirMode());
                assertEquals(
                        0,
                        ff.hardLink(
                                PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn),
                                PostingIndexUtils.keyFileName(staleDir.trimTo(staleLen), "sym_post", colNameTxn)
                        )
                );
            }

            try (WalWriter walWriter = engine.getWalWriter(token)) {
                walWriter.commitWithParams(
                        MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:01.000001Z"),
                        MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:02.000001Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();

            try (Path liveDir = partitionPath(token, day24, livePartTxn)) {
                final int liveLen = liveDir.size();
                assertEquals(
                        liveSealBefore,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                ff,
                                PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn)
                        )
                );
                assertEquals(
                        livePkLenBefore,
                        ff.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn))
                );
            }

            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_post = 'B'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            2022-02-24T00:00:01.000000Z\t2\tB\tBB
                            """);
            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_post = 'A'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            2022-02-24T00:00:00.000000Z\t1\tA\tBA
                            """);
        });
    }

    @Test
    public void testCompositeLivePartitionColumnTopDoesNotResetSealTxn() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:02.000000Z', 2),
                    ('2022-02-24T00:00:04.000000Z', 3),
                    ('2022-02-24T00:00:06.000000Z', 4),
                    ('2022-02-24T00:00:08.000000Z', 5)
                    """);
            drainWalQueue();

            // Force partition 2022-02-24 composite by inserting an out-of-order row into it.
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:03.000000Z', 30)");
            drainWalQueue();

            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, dayTs, "sym_top");
            final long partNameTxn = getPartitionNameTxn(token, dayTs);

            execute("INSERT INTO t VALUES ('2022-02-24T00:00:10.000000Z', 6, 'A')");
            drainWalQueue();
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 7, 'B')");
            drainWalQueue();

            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'B' ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:00:05.000000Z\t7\tB
                            """);
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'A' ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:00:10.000000Z\t6\tA
                            """);
            assertQuery("SELECT count() FROM t WHERE sym_top IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            6
                            """);

            try (Path path = partitionPath(token, dayTs, partNameTxn)) {
                final long sealTxn = PostingIndexUtils.readSealTxnFromKeyFile(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.keyFileName(path, "sym_top", colNameTxn)
                );
                assertTrue("composite partition must have a valid live sealTxn", sealTxn >= 0);
            }
        });
    }

    @Test
    public void testCopySquashAndFreshDirDoNotMutateHardLinkedLiveKeyFile() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:01.000000Z', 2),
                    ('2022-02-24T00:00:02.000000Z', 3),
                    ('2022-02-24T00:00:03.000000Z', 4),
                    ('2022-02-24T00:00:04.000000Z', 5)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:10:00.000000Z', 10, 'A'),
                    ('2022-02-24T00:20:00.000000Z', 20, 'B'),
                    ('2022-02-24T00:30:00.000000Z', 30, 'C')
                    """);
            final TableToken token = engine.verifyTableName("t");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, dayTs, "sym_top");

            // Pin a reader BEFORE split #1 so its txn falls inside [parentNameTxn+1, splitNameTxn]
            // and forces ALTER TABLE SQUASH PARTITIONS to take copyTargetFrame=true into a fresh dir.
            try (TableReader pinned = engine.getReader(token)) {
                // Create a split so copy-squash has two parts in 2022-02-24.
                execute("INSERT INTO t VALUES ('2022-02-24T00:15:00.000000Z', 15, 'D')");
                final long nextDirTxn;
                try (TableReader latest = engine.getReader(token)) {
                    nextDirTxn = latest.getTxn();
                }
                final FilesFacade ff = configuration.getFilesFacade();
                final long liveSealBefore;
                final long livePkLenBefore;
                try (Path liveDir = partitionPath(token, dayTs, -1L);
                     Path staleNewDir = partitionPath(token, dayTs, nextDirTxn)) {
                    final int liveLen = liveDir.size();
                    final int staleLen = staleNewDir.size();
                    liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(
                            ff,
                            PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_top", colNameTxn)
                    );
                    livePkLenBefore = ff.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_top", colNameTxn));
                    // Plant a hard-linked .pk inside the uncommitted nextDirTxn directory,
                    // simulating a failed compaction swap.
                    TableUtils.createDirsOrFail(ff, staleNewDir.trimTo(staleLen), configuration.getMkDirMode());
                    assertEquals(
                            0,
                            ff.hardLink(
                                    PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_top", colNameTxn),
                                    PostingIndexUtils.keyFileName(staleNewDir.trimTo(staleLen), "sym_top", colNameTxn)
                            )
                    );
                }

                // Force copy-squash into nextDirTxn while pinned holds the pre-split txn.
                execute("ALTER TABLE t SQUASH PARTITIONS");

                // Verify copy-squash actually moved 2022-02-24 to nextDirTxn.
                assertEquals(nextDirTxn, getPartitionNameTxn(token, dayTs));

                // The live partition's .pk (still referenced by pinned) must remain completely untouched.
                try (Path liveDir = partitionPath(token, dayTs, -1L)) {
                    final int liveLen = liveDir.size();
                    assertEquals(
                            liveSealBefore,
                            PostingIndexUtils.readSealTxnFromKeyFile(
                                    ff,
                                    PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_top", colNameTxn)
                            )
                    );
                    assertEquals(
                            livePkLenBefore,
                            ff.length(PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_top", colNameTxn))
                    );
                }

                // Pinned reader must still read its pre-split snapshot cleanly.
                assertPinnedReaderRows(pinned, "sym_top", "A", new long[]{5});
                assertPinnedReaderRows(pinned, "sym_top", "B", new long[]{6});
                assertPinnedReaderRows(pinned, "sym_top", "C", new long[]{7});
            }

            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top IS NOT NULL ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:10:00.000000Z\t10\tA
                            2022-02-24T00:15:00.000000Z\t15\tD
                            2022-02-24T00:20:00.000000Z\t20\tB
                            2022-02-24T00:30:00.000000Z\t30\tC
                            """);
        });
    }

    @Test
    public void testInPlaceO3AppendAtColumnTopCoveringPreservesChainForPinnedReaders() throws Exception {
        testInPlaceO3AppendAtColumnTop(true);
    }

    @Test
    public void testInPlaceO3AppendAtColumnTopPreservesChainForPinnedReadersAndPurgesOldSeal() throws Exception {
        testInPlaceO3AppendAtColumnTop(false);
    }

    @Test
    public void testInPlaceO3AppendAtColumnTopRecoveryDropsAbandonedEntryOnCommitFailure() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        final AtomicBoolean failNewDayPartition = new AtomicBoolean(false);
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failNewDayPartition.get() && name != null && Utf8s.containsAscii(name, "2022-02-26")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(faultFf, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:01.000000Z', 2),
                    ('2022-02-24T00:00:02.000000Z', 3),
                    ('2022-02-24T00:00:03.000000Z', 4),
                    ('2022-02-24T00:00:04.000000Z', 5)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:10:00.000000Z', 10, 'A'),
                    ('2022-02-24T00:20:00.000000Z', 20, 'B'),
                    ('2022-02-24T00:30:00.000000Z', 30, 'C'),
                    ('2022-02-25T00:00:00.000000Z', 40, 'NEXT')
                    """);

            final TableToken token = engine.verifyTableName("t");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, dayTs, "sym_top");

            // Pin a reader across both splits so commit-time auto-squash does not fold them back.
            try (TableReader r0 = engine.getReader(token)) {
                // Split #1 -> parent shrinks 8 -> 6 (sealTxn 0 -> 1).
                execute("INSERT INTO t VALUES ('2022-02-24T00:15:00.000000Z', 15, 'D')");
                // Split #2 -> parent shrinks 6 -> 5 (== columnTop), creating split 00:00:04.000001.
                execute("INSERT INTO t VALUES ('2022-02-24T00:05:00.000000Z', 50, 'E')");
                assertEquals(8L, r0.openPartition(0));
            }
            engine.releaseAllReaders();

            try (Path dir = partitionPath(token, dayTs, -1L)) {
                assertEquals(
                        1L,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                faultFf,
                                PostingIndexUtils.keyFileName(dir, "sym_top", colNameTxn)
                        )
                );
            }

            // Pin a reader on the shrunk 5-row partition (txn > splitNameTxn, so tail is NOT pinned).
            try (TableReader rAfterSplit = engine.getReader(token)) {
                // Multi-partition O3 commit: row 1 touches 2022-02-24's maxTs (00:00:04) ->
                // OPEN_MID_PARTITION_FOR_APPEND at row==columnTop=5, while row 2 fails opening
                // 2022-02-26 before txWriter.commit().
                failNewDayPartition.set(true);
                try {
                    execute("""
                            INSERT INTO t VALUES
                            ('2022-02-24T00:00:04.000000Z', 99, 'Z'),
                            ('2022-02-26T00:00:00.000000Z', 100, 'Y')
                            """);
                    fail("expected O3 commit to fail on 2022-02-26");
                } catch (Throwable expected) {
                    // expected fault injection failure
                } finally {
                    failNewDayPartition.set(false);
                }

                // Abandoned O3 append must never wipe .pk back to sealTxn=0.
                try (Path dir = partitionPath(token, dayTs, -1L)) {
                    assertTrue(
                            "abandoned O3 append must never wipe .pk back to sealTxn=0",
                            PostingIndexUtils.readSealTxnFromKeyFile(
                                    faultFf,
                                    PostingIndexUtils.keyFileName(dir, "sym_top", colNameTxn)
                            ) >= 1L
                    );
                }
                assertEquals(5L, rAfterSplit.openPartition(0));
            }

            // Reopen writers to run recovery walk, then verify the abandoned commit left no stale 'Z'
            // and subsequent writes succeed cleanly.
            engine.releaseInactive();
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            """);

            execute("INSERT INTO t VALUES ('2022-02-24T00:00:04.000000Z', 99, 'Z')");
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:00:04.000000Z\t99\tZ
                            """);
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'A'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:10:00.000000Z\t10\tA
                            """);
        });
    }

    @Test
    public void testInPlaceSquashAtColumnTopCoveringWithConcurrentSealPurge() throws Exception {
        testInPlaceSquashAtColumnTopWithConcurrentSealPurge(true);
    }

    @Test
    public void testInPlaceSquashAtColumnTopWithConcurrentSealPurge() throws Exception {
        testInPlaceSquashAtColumnTopWithConcurrentSealPurge(false);
    }

    @Test
    public void testSquashAtColumnTopAllNullSourceAndBitmapCoexistence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:01.000000Z', 2),
                    ('2022-02-24T00:00:02.000000Z', 3)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym_post SYMBOL INDEX TYPE POSTING");
            execute("ALTER TABLE t ADD COLUMN sym_bmp SYMBOL INDEX TYPE BITMAP");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:10:00.000000Z', 10, 'P1', 'B1'),
                    ('2022-02-24T00:20:00.000000Z', 20, 'P2', 'B2')
                    """);
            execute("INSERT INTO t VALUES ('2022-02-24T00:05:00.000000Z', 5, NULL, 'B0')");
            execute("ALTER TABLE t SQUASH PARTITIONS");

            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_post = 'P1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            2022-02-24T00:10:00.000000Z\t10\tP1\tB1
                            """);
            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_bmp = 'B0'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            2022-02-24T00:05:00.000000Z\t5\t\tB0
                            """);
            assertQuery("SELECT count() FROM t WHERE sym_post IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);
        });
    }

    @Test
    public void testSquashVirginColumnWithoutExistingKeyFile() throws Exception {
        assertMemoryLeak(() -> {
            // Partition 1 exists BEFORE ADD COLUMN -> sym_top has NO .pk in 2022-02-24.
            // Partition 2 (2022-02-25) gets ADD COLUMN's .pk.
            // Split 2022-02-24, add a sym_top row into the split, then squash back into 2022-02-24
            // where 2022-02-24 has NO pre-existing sym_top.pk at all.
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO t VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");
            execute("ALTER TABLE t SQUASH PARTITIONS");

            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'S1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:05:00.000000Z\t5\tS1
                            """);
            assertQuery("SELECT count() FROM t WHERE sym_top IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            3
                            """);
        });
    }

    private static void assertPinnedReaderRows(TableReader reader, String columnName, String symValue, long[] expectedRowIds) {
        final int colIdx = reader.getMetadata().getColumnIndex(columnName);
        final int key = reader.getSymbolMapReader(colIdx).keyOf(symValue);
        assertTrue("symbol '" + symValue + "' must exist in pinned reader", key != SymbolTable.VALUE_NOT_FOUND);
        final long partRowCount = reader.openPartition(0);
        final IndexReader indexReader = reader.getIndexReader(0, colIdx, IndexReader.DIR_FORWARD);
        final LongList actual = new LongList();
        try (RowCursor cursor = indexReader.getCursor(TableUtils.toIndexKey(key), 0, partRowCount - 1)) {
            while (cursor.hasNext()) {
                actual.add(cursor.next());
            }
        }
        assertEquals("pinned reader row count mismatch for '" + symValue + "'", expectedRowIds.length, actual.size());
        for (int i = 0; i < expectedRowIds.length; i++) {
            assertEquals("pinned reader rowId[" + i + "] mismatch", expectedRowIds[i], actual.getQuick(i));
        }
    }

    private static boolean currentStackContains(String classAndMethod) {
        for (StackTraceElement e : Thread.currentThread().getStackTrace()) {
            if ((e.getClassName() + "." + e.getMethodName()).contains(classAndMethod)) {
                return true;
            }
        }
        return false;
    }

    private static String lpszToString(LPSZ name) {
        final StringSink ss = new StringSink();
        Utf8s.utf8ToUtf16(name, ss);
        return ss.toString();
    }

    private static long[] readPkMeta(Path pkPath) {
        final FilesFacade rawFf = FilesFacadeImpl.INSTANCE;
        final long len = rawFf.length(pkPath.$());
        final long fd = rawFf.openRO(pkPath.$());
        assertTrue("openRO failed for " + pkPath, fd >= 0);
        try (PostingIndexKeyFileView view = new PostingIndexKeyFileView()) {
            final PostingIndexChainHeader.Snapshot hdr = new PostingIndexChainHeader.Snapshot();
            view.of(rawFf, fd, len);
            assertTrue("header unreadable", PostingIndexChainHeader.readUnderSeqlock(view, hdr));
            final long headSealTxn = PostingIndexUtils.readSealTxnFromKeyFile(rawFf, pkPath.$());
            return new long[]{len, hdr.regionLimit, hdr.generationCounter, headSealTxn};
        } finally {
            rawFf.close(fd);
        }
    }

    private void assertRollbackPostSwitchDoesNotPublishOrphanPurge(boolean compositeWal, boolean useReaderPin) throws Exception {
        final String expectedSite = compositeWal ? "O3PartitionJob.executeCompositePlan" : "O3CopyJob.updateIndex";
        final AtomicReference<PostingSealPurgeJob> purgeJobRef = new AtomicReference<>();
        final AtomicBoolean isFailSealPkOpen = new AtomicBoolean(false);
        final AtomicLong trackedPkFd = new AtomicLong(-1L);
        final AtomicReference<String> trackedPkPath = new AtomicReference<>("");
        final AtomicLong trackedNewPvFd = new AtomicLong(-1L);
        final AtomicBoolean isPostSwitchPkFailArmed = new AtomicBoolean(false);
        final AtomicInteger newPvMmapCount = new AtomicInteger(0);
        final AtomicBoolean isPostSwitchFaultFired = new AtomicBoolean(false);
        final AtomicBoolean isFaultInExpectedSite = new AtomicBoolean(false);
        final AtomicBoolean isRetryPurgeArmed = new AtomicBoolean(false);
        final AtomicBoolean isInPurgeHook = new AtomicBoolean(false);
        final AtomicBoolean hasPurgeHookRun = new AtomicBoolean(false);
        final AtomicReference<String> targetPvSuffix = new AtomicReference<>("");
        final AtomicLong targetSealTxn = new AtomicLong(-1L);

        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isPostSwitchPkFailArmed.get() && fd == trackedNewPvFd.get() && fd >= 0) {
                    newPvMmapCount.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                if (isPostSwitchPkFailArmed.get() && newPvMmapCount.get() >= 2 && fd == trackedPkFd.get() && fd >= 0) {
                    final long curHead;
                    try (Path tmp = new Path()) {
                        curHead = PostingIndexUtils.readSealTxnFromKeyFile(FilesFacadeImpl.INSTANCE, tmp.of(trackedPkPath.get()).$());
                    }
                    if (curHead < targetSealTxn.get() && isPostSwitchFaultFired.compareAndSet(false, true)) {
                        isFaultInExpectedSite.set(currentStackContains(expectedSite));
                        isPostSwitchPkFailArmed.set(false);
                        return -1L;
                    }
                }
                return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (name != null && Utf8s.containsAscii(name, DAY_DIR) && Utf8s.endsWithAscii(name, "sym.pk")) {
                    if (isFailSealPkOpen.get() && currentStackContains("sealPostingIndexForPartition")) {
                        isFailSealPkOpen.set(false);
                        return -1L;
                    }
                    final long fd = super.openRW(name, opts);
                    trackedPkFd.set(fd);
                    trackedPkPath.set(lpszToString(name));
                    return fd;
                }
                final long fd = super.openRW(name, opts);
                if (fd >= 0 && name != null && Utf8s.containsAscii(name, DAY_DIR)) {
                    final String suffix = targetPvSuffix.get();
                    if (isPostSwitchPkFailArmed.get() && !suffix.isEmpty() && Utf8s.endsWithAscii(name, suffix)) {
                        trackedNewPvFd.set(fd);
                        newPvMmapCount.set(0);
                    } else if (isRetryPurgeArmed.get()
                            && !suffix.isEmpty()
                            && Utf8s.endsWithAscii(name, suffix)
                            && isInPurgeHook.compareAndSet(false, true)) {
                        try {
                            hasPurgeHookRun.set(true);
                            isRetryPurgeArmed.set(false);
                            final PostingSealPurgeJob job = purgeJobRef.get();
                            if (job != null) {
                                runPurgeJob(job, 3);
                            }
                        } finally {
                            isInPurgeHook.set(false);
                        }
                    }
                }
                return fd;
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                final String suffix = targetPvSuffix.get();
                if (name != null && !suffix.isEmpty() && Utf8s.endsWithAscii(name, suffix)) {
                    return FilesFacadeImpl.INSTANCE.removeQuiet(name);
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                purgeJobRef.set(purgeJob);
                execute(compositeWal
                        ? "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL"
                        : "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                        ('2022-02-24T00:00:00.000000Z', 'A', 1),
                        ('2022-02-24T00:00:05.000000Z', 'B', 2),
                        ('2022-02-25T00:00:00.000000Z', 'Z', 100)
                        """);
                if (compositeWal) {
                    drainWalQueue();
                    execute("INSERT INTO t VALUES ('2022-02-24T00:00:02.000000Z', 'C', 3)");
                    drainWalQueue();
                }

                final TableToken token = engine.verifyTableName("t");
                final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long baseSec = 10L;
                int expectedACount = 1;
                int step = 0;
                while (true) {
                    final long nameTxn = getPartitionNameTxn(token, dayTs);
                    final long slack;
                    try (Path dir = partitionPath(token, dayTs, nameTxn)) {
                        final long[] meta = readPkMeta(dir.concat("sym.pk"));
                        slack = meta[0] - meta[1];
                    }
                    // Step A's 1-gen extend adds 48 bytes; leaving [56, 104] bytes puts Step B's
                    // appendNewEntry across the OS page boundary so mremap fires post-switch.
                    if (slack >= 56 && slack <= 104) {
                        break;
                    }
                    final String ts;
                    if (compositeWal) {
                        ts = String.format("2022-02-24T00:00:03.%06dZ", 999_000 - step);
                    } else {
                        final long s = baseSec + step;
                        ts = String.format("2022-02-24T%02d:%02d:%02d.000000Z", (int) (s / 3600), (int) ((s % 3600) / 60), (int) (s % 60));
                    }
                    execute("INSERT INTO t VALUES ('" + ts + "', 'A', " + (10 + step) + ")");
                    if (compositeWal) {
                        drainWalQueue();
                    }
                    expectedACount++;
                    step++;
                    if (step > 10_000) {
                        fail("did not reach OS page boundary; last slack=" + slack);
                    }
                }

                runPurgeJob(purgeJob, 3);
                engine.releaseInactive();

                TableReader pinnedReader = useReaderPin ? engine.getReader(token) : null;
                try {
                    if (useReaderPin) {
                        execute("INSERT INTO t VALUES ('2022-02-25T00:00:01.000000Z', 'Z', 101)");
                    }

                    // Step A: fail sealPostingIndexForPartition's reopen of sym.pk so the transient
                    // O3 writer leaves an uncommitted stale tail at or above the committed row count.
                    isFailSealPkOpen.set(true);
                    try {
                        if (compositeWal) {
                            execute("INSERT INTO t VALUES ('2022-02-24T00:00:04.000000Z', 'D', 9001)");
                            drainWalQueue();
                            assertTrue("WAL table must suspend in Step A", engine.getTableSequencerAPI().isSuspended(token));
                        } else {
                            execute("INSERT INTO t VALUES ('2022-02-24T02:00:00.000000Z', 'D', 9001)");
                            fail("expected Step A failure");
                        }
                    } catch (CairoException expected) {
                        assertFalse(compositeWal);
                    } finally {
                        isFailSealPkOpen.set(false);
                    }
                    engine.releaseInactive();

                    final long dayNameTxn = getPartitionNameTxn(token, dayTs);
                    final long oldSeal;
                    final long nextSeal;
                    try (Path dir = partitionPath(token, dayTs, dayNameTxn)) {
                        final long[] metaAfterA = readPkMeta(dir.concat("sym.pk"));
                        oldSeal = metaAfterA[3];
                        nextSeal = metaAfterA[2] + 1L;
                    }

                    // Step B: rollbackConditionally re-encodes into sym.pv.{nextSeal}, switches valueMem,
                    // then hits mremap failure in publishToChain, poisoning the writer.
                    targetSealTxn.set(nextSeal);
                    targetPvSuffix.set("sym.pv." + nextSeal);
                    isPostSwitchPkFailArmed.set(true);
                    try {
                        if (compositeWal) {
                            execute("ALTER TABLE t RESUME WAL");
                            drainWalQueue();
                            assertTrue("WAL table must suspend in Step B", engine.getTableSequencerAPI().isSuspended(token));
                        } else {
                            try {
                                execute("INSERT INTO t VALUES ('2022-02-24T02:00:01.000000Z', 'E', 9002)");
                                fail("expected Step B post-switch mremap failure");
                            } catch (CairoException ignored) {
                            }
                        }
                    } finally {
                        isPostSwitchPkFailArmed.set(false);
                    }
                    assertTrue("post-switch mremap fault did not fire", isPostSwitchFaultFired.get());
                    assertTrue("fault did not fire inside " + expectedSite, isFaultInExpectedSite.get());

                    if (useReaderPin) {
                        runPurgeJob(purgeJob, 2);
                    }
                    if (pinnedReader != null) {
                        pinnedReader.close();
                        pinnedReader = null;
                    }
                    engine.releaseInactive();

                    // deferParquetPostingSealPurges must not publish the poisoned writer's [0, MAX) orphan.
                    if (useReaderPin) {
                        assertQuery("SELECT count() FROM \"sys.posting_seal_purge_log\" WHERE seal_txn = " + nextSeal)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n0\n");
                    }

                    // Step C: retry reuses nextSeal; run PostingSealPurgeJob mid-reencode before publishToChain.
                    isRetryPurgeArmed.set(true);
                    if (compositeWal) {
                        execute("ALTER TABLE t RESUME WAL");
                        drainWalQueue();
                        assertFalse("WAL retry must succeed without suspending", engine.getTableSequencerAPI().isSuspended(token));
                    } else {
                        try (TableWriter writer = getWriter("t")) {
                            final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp("2022-02-24T02:00:02.000000Z"));
                            row.putSym(1, "F");
                            row.putInt(2, 9003);
                            row.append();
                            writer.commit();
                            assertFalse("writer must not be distressed after retry", writer.isDistressed());
                        }
                    }
                    assertTrue("retry did not open reused sym.pv." + nextSeal, hasPurgeHookRun.get());
                    assertQuery("SELECT count() FROM \"sys.posting_seal_purge_log\" WHERE seal_txn = " + nextSeal)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    // Subsequent O3 write into day 1 and index queries before and after advancing txn must succeed.
                    execute("INSERT INTO t VALUES ('2022-02-24T05:00:00.000000Z', 'A', 9004)");
                    if (compositeWal) {
                        drainWalQueue();
                    }
                    expectedACount++;
                    assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n" + expectedACount + "\n");

                    execute("INSERT INTO t VALUES ('2022-02-25T01:00:00.000000Z', 'Z', 102)");
                    if (compositeWal) {
                        drainWalQueue();
                    }
                    assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n" + expectedACount + "\n");

                    // Post-commit purge must keep live sym.pv.{nextSeal} and still reclaim superseded oldSeal.
                    engine.releaseAllReaders();
                    runPurgeJob(purgeJob, 4);
                    try (Path dir = partitionPath(token, dayTs, getPartitionNameTxn(token, dayTs))) {
                        final int dLen = dir.size();
                        assertTrue(
                                "reused live sym.pv." + nextSeal + " must survive",
                                FilesFacadeImpl.INSTANCE.exists(dir.trimTo(dLen).concat("sym.pv." + nextSeal).$())
                        );
                        assertFalse(
                                "superseded sym.pv." + oldSeal + " must be purged after commit",
                                FilesFacadeImpl.INSTANCE.exists(dir.trimTo(dLen).concat("sym.pv." + oldSeal).$())
                        );
                    }
                } finally {
                    if (pinnedReader != null) {
                        pinnedReader.close();
                    }
                }
            } finally {
                purgeJobRef.set(null);
            }
        });
    }

    private long getColumnNameTxn(TableToken token, long partitionTs, String colName) {
        try (TableReader reader = engine.getReader(token)) {
            final int writerIdx = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(colName));
            return reader.getColumnVersionReader().getColumnNameTxn(partitionTs, writerIdx);
        }
    }

    private long getPartitionNameTxn(TableToken token, long partitionTs) {
        try (TableReader reader = engine.getReader(token)) {
            final int pIdx = reader.getPartitionIndexByTimestamp(partitionTs);
            return reader.getPartitionNameTxnByIndex(pIdx);
        }
    }

    private Path partitionPath(TableToken token, long partitionTs, long partitionNameTxn) {
        final Path path = new Path();
        path.of(configuration.getDbRoot()).concat(token.getDirName());
        TableUtils.setPathForNativePartition(path, ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, partitionTs, partitionNameTxn);
        return path;
    }

    private void runPurgeJob(PostingSealPurgeJob job, int passes) {
        for (int i = 0; i < passes; i++) {
            setCurrentMicros(currentMicros + 100L * purgeTick++);
            job.run();
            setCurrentMicros(currentMicros + 100L * purgeTick++);
            job.run();
        }
    }

    private void testInPlaceO3AppendAtColumnTop(boolean covering) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        final AtomicReference<PostingSealPurgeJob> purgeJobRef = new AtomicReference<>();
        final AtomicBoolean hookArmed = new AtomicBoolean(false);
        final AtomicBoolean inHook = new AtomicBoolean(false);
        final AtomicBoolean sawReopenOfSeal0 = new AtomicBoolean(false);
        final AtomicReference<String> pv0SuffixRef = new AtomicReference<>("");

        final TestFilesFacadeImpl raceFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd >= 0 && hookArmed.get() && name != null
                        && Utf8s.containsAscii(name, DAY_DIR + Files.SEPARATOR)
                        && Utf8s.endsWithAscii(name, pv0SuffixRef.get())
                        && inHook.compareAndSet(false, true)) {
                    try {
                        sawReopenOfSeal0.set(true);
                        hookArmed.set(false);
                        final PostingSealPurgeJob job = purgeJobRef.get();
                        if (job != null) {
                            runPurgeJob(job, 2);
                        }
                    } finally {
                        inHook.set(false);
                    }
                }
                return fd;
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (name != null && Utf8s.endsWithAscii(name, pv0SuffixRef.get())) {
                    return FilesFacadeImpl.INSTANCE.removeQuiet(name);
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(raceFf, () -> {
            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                purgeJobRef.set(purgeJob);
                execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                        ('2022-02-24T00:00:00.000000Z', 1),
                        ('2022-02-24T00:00:01.000000Z', 2),
                        ('2022-02-24T00:00:02.000000Z', 3),
                        ('2022-02-24T00:00:03.000000Z', 4),
                        ('2022-02-24T00:00:04.000000Z', 5)
                        """);
                if (covering) {
                    execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL");
                    execute("ALTER TABLE t ALTER COLUMN sym_top ADD INDEX TYPE POSTING INCLUDE (v)");
                } else {
                    execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
                }
                execute("""
                        INSERT INTO t VALUES
                        ('2022-02-24T00:10:00.000000Z', 10, 'A'),
                        ('2022-02-24T00:20:00.000000Z', 20, 'B'),
                        ('2022-02-24T00:30:00.000000Z', 30, 'C'),
                        ('2022-02-25T00:00:00.000000Z', 40, 'NEXT')
                        """);

                final TableToken token = engine.verifyTableName("t");
                final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long colNameTxn = getColumnNameTxn(token, dayTs, "sym_top");
                pv0SuffixRef.set("sym_top.pv." + colNameTxn + ".0");

                // Pin r0 at sealTxn = 0 (before split #1) to hold the sealTxn=0 purge task in retryQueue.
                try (TableReader r0 = engine.getReader(token)) {
                    // Split #1: parent 2022-02-24 shrinks 8 -> 6 (> columnTop=5), reseals sym_top 0 -> 1,
                    // queueing purge for sealTxn = 0 (blocked by r0).
                    execute("INSERT INTO t VALUES ('2022-02-24T00:15:00.000000Z', 15, 'D')");
                    runPurgeJob(purgeJob, 2);

                    // Split #2: parent 2022-02-24 shrinks 6 -> 5 (== columnTop=5), creating split at 00:00:04.000001.
                    execute("INSERT INTO t VALUES ('2022-02-24T00:05:00.000000Z', 50, 'E')");
                    runPurgeJob(purgeJob, 2);
                }

                // Release all pooled readers: both OPEN_MID_PARTITION_FOR_APPEND and the queued sealTxn=0 purge are unblocked.
                engine.releaseAllReaders();
                hookArmed.set(true);
                // Touch 2022-02-24's maxTs (00:00:04) with mergeEquals=0 -> OPEN_MID_PARTITION_FOR_APPEND at
                // srcDataMax == 5 == srcDataTop -> dstIndexOffset == 0 -> row == 0.
                execute("INSERT INTO t VALUES ('2022-02-24T00:00:04.000000Z', 99, 'Z')");
                hookArmed.set(false);

                assertFalse("in-place O3 append must never reopen/reset sealTxn=0", sawReopenOfSeal0.get());

                // Fresh queries must see 'Z' at row 5 (v=99) and must NOT see stale 'A' at row 5.
                final var qZ = assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'Z' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts");
                if (covering) {
                    qZ.noRandomAccess().expectSize();
                }
                qZ.returns("""
                        ts\tv\tsym_top
                        2022-02-24T00:00:04.000000Z\t99\tZ
                        """);
                final var qA = assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'A' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts");
                if (covering) {
                    qA.noRandomAccess().expectSize();
                }
                qA.returns("""
                        ts\tv\tsym_top
                        2022-02-24T00:10:00.000000Z\t10\tA
                        """);

                // Release readers opened by assertQuery and append past 2022-02-24's maxTs (00:30:00)
                // so the follow-up O3 append stays in-place on 2022-02-24 with srcDataMax > srcDataTop
                // (row > 0 in O3CopyJob.updateIndex).
                engine.releaseAllReaders();
                execute("INSERT INTO t VALUES ('2022-02-24T00:35:00.000000Z', 100, 'Z2')");
                final var qZ2 = assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'Z2' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts");
                if (covering) {
                    qZ2.noRandomAccess().expectSize();
                }
                qZ2.returns("""
                        ts\tv\tsym_top
                        2022-02-24T00:35:00.000000Z\t100\tZ2
                        """);

                // After r0 closed, draining PostingSealPurgeJob must reclaim BOTH
                // old sealTxn=0 and superseded sealTxn=1 with zero leaked .pv files.
                runPurgeJob(purgeJob, 4);
                try (Path dir = partitionPath(token, dayTs, -1L)) {
                    final int dLen = dir.size();
                    final long liveSeal = PostingIndexUtils.readSealTxnFromKeyFile(
                            raceFf,
                            PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_top", colNameTxn)
                    );
                    assertTrue("live sealTxn must advance past 1, got " + liveSeal, liveSeal >= 2);
                    assertFalse(
                            "superseded sealTxn=0 must be purged",
                            raceFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, 0))
                    );
                    assertFalse(
                            "superseded sealTxn=1 must be purged (no leak)",
                            raceFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, 1))
                    );
                    assertTrue(
                            "live sealTxn .pv must exist",
                            raceFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, liveSeal))
                    );
                }
            } finally {
                purgeJobRef.set(null);
            }
        });
    }

    private void testInPlaceSquashAtColumnTopWithConcurrentSealPurge(boolean covering) throws Exception {
        final AtomicReference<PostingSealPurgeJob> purgeJobRef = new AtomicReference<>();
        final AtomicBoolean hookArmed = new AtomicBoolean(false);
        final AtomicBoolean inHook = new AtomicBoolean(false);
        final AtomicBoolean sawReopenOfSeal0 = new AtomicBoolean(false);
        final AtomicReference<String> pv0SuffixRef = new AtomicReference<>("");

        final TestFilesFacadeImpl raceFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd >= 0 && hookArmed.get() && name != null
                        && Utf8s.containsAscii(name, DAY_DIR + Files.SEPARATOR)
                        && Utf8s.endsWithAscii(name, pv0SuffixRef.get())
                        && inHook.compareAndSet(false, true)) {
                    try {
                        sawReopenOfSeal0.set(true);
                        hookArmed.set(false);
                        final PostingSealPurgeJob job = purgeJobRef.get();
                        if (job != null) {
                            runPurgeJob(job, 2);
                        }
                    } finally {
                        inHook.set(false);
                    }
                }
                return fd;
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                // Allow real POSIX unlink on an open .pv so the test reproduces the exact
                // unlinked-open-fd race from Linux/macOS CI (TestFilesFacadeImpl otherwise
                // simulates Windows open-file removal denial).
                if (name != null && Utf8s.endsWithAscii(name, pv0SuffixRef.get())) {
                    return FilesFacadeImpl.INSTANCE.removeQuiet(name);
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(raceFf, () -> {
            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                purgeJobRef.set(purgeJob);
                execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                        ('2022-02-24T00:00:00.000000Z', 1),
                        ('2022-02-24T00:00:01.000000Z', 2),
                        ('2022-02-24T00:00:02.000000Z', 3),
                        ('2022-02-24T00:00:03.000000Z', 4),
                        ('2022-02-24T00:00:04.000000Z', 5)
                        """);
                if (covering) {
                    execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL");
                    execute("ALTER TABLE t ALTER COLUMN sym_top ADD INDEX TYPE POSTING INCLUDE (v)");
                } else {
                    execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
                }
                execute("""
                        INSERT INTO t VALUES
                        ('2022-02-24T00:10:00.000000Z', 10, 'A'),
                        ('2022-02-24T00:20:00.000000Z', 20, 'B'),
                        ('2022-02-24T00:30:00.000000Z', 30, 'C'),
                        ('2022-02-25T00:00:00.000000Z', 40, 'NEXT')
                        """);

                final TableToken token = engine.verifyTableName("t");
                final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long colNameTxn = getColumnNameTxn(token, dayTs, "sym_top");
                pv0SuffixRef.set("sym_top.pv." + colNameTxn + ".0");

                try (TableReader r0 = engine.getReader(token)) {
                    // Split #1: 2022-02-24 shrinks 8 -> 6 (> columnTop=5), resealing sym_top 0 -> 1
                    // and queueing a PostingSealPurgeTask for sealTxn=0 (blocked by r0).
                    execute("INSERT INTO t VALUES ('2022-02-24T00:15:00.000000Z', 15, 'D')");
                    runPurgeJob(purgeJob, 2);

                    // Split #2: 2022-02-24 shrinks 6 -> 5 (== columnTop=5), leaving sym_top.pk at head=1
                    // while sealTxn=0 stays pending purge.
                    execute("INSERT INTO t VALUES ('2022-02-24T00:05:00.000000Z', 50, 'E')");
                    runPurgeJob(purgeJob, 2);

                    try (Path dir = partitionPath(token, dayTs, -1L)) {
                        assertTrue(
                                "sealTxn=0 must still exist while r0 pins its txn",
                                raceFf.exists(PostingIndexUtils.valueFileName(dir, "sym_top", colNameTxn, 0))
                        );
                    }
                }
                // r0 is now released: both in-place squash AND the queued sealTxn=0 purge are unblocked.
                hookArmed.set(true);
                execute("ALTER TABLE t SQUASH PARTITIONS");
                hookArmed.set(false);

                assertFalse("in-place squash must never wipe .pk and reopen sealTxn=0", sawReopenOfSeal0.get());

                assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top IS NOT NULL ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tv\tsym_top
                                2022-02-24T00:05:00.000000Z\t50\tE
                                2022-02-24T00:10:00.000000Z\t10\tA
                                2022-02-24T00:15:00.000000Z\t15\tD
                                2022-02-24T00:20:00.000000Z\t20\tB
                                2022-02-24T00:30:00.000000Z\t30\tC
                                2022-02-25T00:00:00.000000Z\t40\tNEXT
                                """);
                final var qD = assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'D'")
                        .noLeakCheck()
                        .timestamp("ts");
                if (covering) {
                    qD.noRandomAccess().expectSize();
                }
                qD.returns("""
                        ts\tv\tsym_top
                        2022-02-24T00:15:00.000000Z\t15\tD
                        """);

                // Drain purge job: both sealTxn=0 and sealTxn=1 must be reclaimed (zero leak).
                runPurgeJob(purgeJob, 4);
                try (Path dir = partitionPath(token, dayTs, -1L)) {
                    final int dLen = dir.size();
                    final long liveSeal = PostingIndexUtils.readSealTxnFromKeyFile(
                            raceFf,
                            PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_top", colNameTxn)
                    );
                    assertTrue("live sealTxn must advance past 1, got " + liveSeal, liveSeal >= 2);
                    assertFalse(
                            "sealTxn=0 must be purged",
                            raceFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, 0))
                    );
                    assertFalse(
                            "sealTxn=1 must be purged",
                            raceFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, 1))
                    );
                    assertTrue(
                            "live sealTxn .pv must exist",
                            raceFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, liveSeal))
                    );
                }
            } finally {
                purgeJobRef.set(null);
            }
        });
    }
}
