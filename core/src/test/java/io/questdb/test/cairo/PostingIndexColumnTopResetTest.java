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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnIndexer;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.O3ParquetCounters;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.PostingSealPurgeJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.frm.file.ContiguousFileIndexedFrameColumn;
import io.questdb.cairo.idx.BitmapIndexWriter;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.IndexWriter;
import io.questdb.cairo.idx.PostingIndexChainEntry;
import io.questdb.cairo.idx.PostingIndexChainHeader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexKeyFileView;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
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
            final FilesFacade ff = configuration.getFilesFacade();
            // Pin a reader across the O3 append so NOSYNC housekeeping keeps 2022-02-24 on disk.
            try (TableReader pinned = engine.getReader(token)) {
                // OPEN_NEW_PARTITION_FOR_APPEND names a brand-new partition with txn - 1.
                final long expectedNewDirTxn = pinned.getTxn() - 1L;
                final long liveSealBefore;
                final long livePkLenBefore;
                final long livePvLenBefore;
                final java.nio.file.Path livePkNio;
                final java.nio.file.Path stalePkNio;
                final java.nio.file.Path livePvNio;
                final java.nio.file.Path stalePv0Nio;
                final java.nio.file.Path staleHigherPvNio;
                try (Path liveDir = partitionPath(token, day24, -1L);
                     Path staleNewDir = partitionPath(token, day25, expectedNewDirTxn)) {
                    final int liveLen = liveDir.size();
                    final int staleLen = staleNewDir.size();
                    final LPSZ livePk = PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn);
                    liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(ff, livePk);
                    livePkLenBefore = ff.length(livePk);
                    livePkNio = java.nio.file.Path.of(liveDir.toString());

                    TableUtils.createDirsOrFail(ff, staleNewDir.trimTo(staleLen), configuration.getMkDirMode());
                    final LPSZ stalePk = PostingIndexUtils.keyFileName(staleNewDir.trimTo(staleLen), "sym_post", colNameTxn);
                    assertEquals(0, ff.hardLink(livePk, stalePk));
                    stalePkNio = java.nio.file.Path.of(staleNewDir.toString());
                    assertSameFile(true, livePkNio, stalePkNio);

                    // Also hard-link .pv.{liveSealBefore} and a higher-generation stale .pv.{liveSealBefore + 1}.
                    // PostingIndexWriter.of(..., isInit=true) only unlinks .pk and .pv.0; only
                    // O3OpenColumnJob.removeStalePostingIndexFiles sweeps higher-generation sealed files.
                    final LPSZ livePv = PostingIndexUtils.valueFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn, liveSealBefore);
                    livePvLenBefore = ff.length(livePv);
                    livePvNio = java.nio.file.Path.of(liveDir.toString());

                    final LPSZ stalePv0 = PostingIndexUtils.valueFileName(staleNewDir.trimTo(staleLen), "sym_post", colNameTxn, liveSealBefore);
                    assertEquals(0, ff.hardLink(livePv, stalePv0));
                    stalePv0Nio = java.nio.file.Path.of(staleNewDir.toString());
                    assertSameFile(true, livePvNio, stalePv0Nio);

                    final LPSZ staleHigherPv = PostingIndexUtils.valueFileName(staleNewDir.trimTo(staleLen), "sym_post", colNameTxn, liveSealBefore + 1L);
                    assertEquals(0, ff.hardLink(livePv, staleHigherPv));
                    staleHigherPvNio = java.nio.file.Path.of(staleNewDir.toString());
                    assertSameFile(true, livePvNio, staleHigherPvNio);
                }

                // O3 insert into brand-new 2022-02-25 (before maxTimestamp 2022-02-26) -> OPEN_NEW_PARTITION_FOR_APPEND.
                execute("INSERT INTO t VALUES ('2022-02-25T00:00:00.000000Z', 2, 'B', 'BB')");

                assertEquals(expectedNewDirTxn, getPartitionNameTxn(token, day25));
                assertSameFile(false, livePkNio, stalePkNio);
                assertSameFile(false, livePvNio, stalePv0Nio);
                assertFalse("stale higher-generation hard-linked .pv must be unlinked", java.nio.file.Files.exists(staleHigherPvNio));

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
                    assertEquals(
                            livePvLenBefore,
                            ff.length(PostingIndexUtils.valueFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn, liveSealBefore))
                    );
                }
                assertPinnedReaderRows(pinned, "sym_post", "A", new long[]{0});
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

        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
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
            engine.releaseAllWriters();
            try (Path dir = partitionPath(token, day24, partNameTxn)) {
                seedPostingChain(dir, "sym_cov", colNameTxn, day24, partNameTxn, true, 0L, 0, eBefore, false);
            }

            // Append 1 row into 2022-02-24 (at lo == columnTop == eBefore), triggering discardForRebuild().
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:15.000000Z', 50, 'COV1')");
            drainWalQueue();
            assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            final PostingIndexChainHeader.Snapshot header = new PostingIndexChainHeader.Snapshot();
            final LongList sealTxns = new LongList();
            try (Path dir = partitionPath(token, day24, partNameTxn)) {
                readChainSnapshot(ff, PostingIndexUtils.keyFileName(dir, "sym_cov", colNameTxn), header, sealTxns, null);
                // discardForRebuild() preserves the pre-existing sealTxn=0 entry ([2, 1, 0]), whereas
                // rollbackConditionally(lo) truncates .pk in place down to [2, 1].
                assertEquals("discardForRebuild must preserve prior chain entry at columnTop", 3L, header.entryCount);
                assertEquals(2L, sealTxns.getQuick(0));
                assertEquals(1L, sealTxns.getQuick(1));
                assertEquals(0L, sealTxns.getQuick(2));
            }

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
            engine.releaseAllWriters();
            try (Path dir = partitionPath(token, day24, partNameTxn)) {
                seedPostingChain(dir, "sym_cov", colNameTxn, day24, partNameTxn, false, txnMid, 0, eMid, false);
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
                readChainSnapshot(ff, PostingIndexUtils.keyFileName(dir, "sym_cov", colNameTxn), header, sealTxns, null);
                assertEquals(5L, header.entryCount);
                assertEquals(4L, sealTxns.getQuick(0));
                assertEquals(0L, sealTxns.getQuick(4));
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
                writer.setPartitionContext(day24, partNameTxn, null);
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
                    seed.setPartitionContext(day24, -1L, null);
                    seed.setNextTxnAtSeal(1L);
                    seed.add(TableUtils.toIndexKey(1), 5L);
                    seed.setMaxValue(5L);
                    seed.commit();
                    seed.seal();
                }

                try (ContiguousFileIndexedFrameColumn col = new ContiguousFileIndexedFrameColumn(configuration)) {
                    col.ofRW(tmpDir.trimTo(dLen), "s", TableUtils.COLUMN_NAME_TXN_NONE, ColumnType.SYMBOL, 16, IndexType.POSTING, 5L, 0, true);
                    col.setPostingSealPurgeSink(null, day24, -1L);
                    col.setUpcomingTableTxn(2L);
                    // Stale rowId 5 >= columnTop 5 with sourceColumnTop > 0 -> takes pw.discardForRebuild().
                    col.appendNulls(5L, 2L, CommitMode.NOSYNC);
                    // Subsequent appendNulls above columnTop -> takes rollbackConditionally().
                    col.setUpcomingTableTxn(3L);
                    col.appendNulls(7L, 1L, CommitMode.NOSYNC);
                    // Zero-length appendNulls at columnTop -> skips discardForRebuild().
                    col.appendNulls(5L, 0L, CommitMode.NOSYNC);
                }

                // Fresh POSTING column at columnTop with no stale rows -> hasIndexedRowsAtOrAbove == false.
                try (ContiguousFileIndexedFrameColumn col = new ContiguousFileIndexedFrameColumn(configuration)) {
                    col.ofRW(tmpDir.trimTo(dLen), "s_fresh", TableUtils.COLUMN_NAME_TXN_NONE, ColumnType.SYMBOL, 16, IndexType.POSTING, 5L, 0, true);
                    col.setPostingSealPurgeSink(null, day24, -1L);
                    col.setUpcomingTableTxn(1L);
                    col.appendNulls(5L, 2L, CommitMode.NOSYNC);
                }

                // BITMAP column at columnTop -> instanceof PostingIndexWriter == false.
                try (ContiguousFileIndexedFrameColumn col = new ContiguousFileIndexedFrameColumn(configuration)) {
                    col.ofRW(tmpDir.trimTo(dLen), "s_bmp", TableUtils.COLUMN_NAME_TXN_NONE, ColumnType.SYMBOL, 16, IndexType.BITMAP, 5L, 0, true);
                    col.appendNulls(5L, 2L, CommitMode.NOSYNC);
                }

                final long sealAfter = PostingIndexUtils.readSealTxnFromKeyFile(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.keyFileName(tmpDir.trimTo(dLen), "s", TableUtils.COLUMN_NAME_TXN_NONE)
                );
                assertTrue("appendNulls at columnTop must rotate sealTxn past 1, got " + sealAfter, sealAfter >= 2);
            }
        });
    }

    @Test
    public void testCompositePlanColumnOpenFailureSuspendsAndRecovers() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, 4);
        final AtomicBoolean failNextOpen = new AtomicBoolean(false);
        final AtomicInteger openFailures = new AtomicInteger();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failNextOpen.get() && name != null && Utf8s.containsAscii(name, "sym_post.d")) {
                    openFailures.incrementAndGet();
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

            final TableToken token = engine.verifyTableName("t");
            execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 5, 'D')");
            failNextOpen.set(true);
            try {
                drainWalQueue();
            } finally {
                failNextOpen.set(false);
            }
            assertTrue("expected sym_post.d openRW fault to fire", openFailures.get() > 0);
            assertTrue("table must suspend after composite column open failure", engine.getTableSequencerAPI().isSuspended(token));

            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            assertFalse("table must resume cleanly after clearing openRW fault", engine.getTableSequencerAPI().isSuspended(token));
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
            final FilesFacade ff = configuration.getFilesFacade();
            final long dayTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long tailTs = MicrosFormatUtils.parseTimestamp("2024-01-01T05:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, dayTs, "sym");
            final long liveNameTxn = getPartitionNameTxn(token, dayTs);

            // Pin a reader across MOVE-TAIL so NOSYNC housekeeping preserves the source directory.
            try (TableReader pinned = engine.getReader(token)) {
                final int partsBefore = pinned.getPartitionCount();
                // The 2024-01-02 WAL commit advances txn by 1 before post-commit MOVE-TAIL creates its sibling dir.
                final long expectedTailDirTxn = pinned.getTxn() + 1L;
                final long liveSealBefore;
                final long livePkLenBefore;
                final PostingIndexChainHeader.Snapshot liveHeaderBefore = new PostingIndexChainHeader.Snapshot();
                final LongList sealTxns = new LongList();
                final java.nio.file.Path livePkNio;
                final java.nio.file.Path stalePkNio;
                try (Path liveDir = partitionPath(token, dayTs, liveNameTxn);
                     Path staleTailDir = partitionPath(token, tailTs, expectedTailDirTxn)) {
                    final int liveLen = liveDir.size();
                    final int staleLen = staleTailDir.size();
                    final LPSZ livePk = PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym", colNameTxn);
                    liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(ff, livePk);
                    livePkLenBefore = ff.length(livePk);
                    readChainSnapshot(ff, livePk, liveHeaderBefore, sealTxns, null);
                    livePkNio = java.nio.file.Path.of(liveDir.toString());

                    TableUtils.createDirsOrFail(ff, staleTailDir.trimTo(staleLen), configuration.getMkDirMode());
                    final LPSZ stalePk = PostingIndexUtils.keyFileName(staleTailDir.trimTo(staleLen), "sym", colNameTxn);
                    assertEquals(0, ff.hardLink(livePk, stalePk));
                    stalePkNio = java.nio.file.Path.of(staleTailDir.toString());
                    assertSameFile(true, livePkNio, stalePkNio);

                    // Hard-link .pv.{liveSealBefore} alongside .pk so omitting stale-file removal opens
                    // and mutates the shared live .pk inode instead of failing on a missing value file.
                    final LPSZ livePv = PostingIndexUtils.valueFileName(liveDir.trimTo(liveLen), "sym", colNameTxn, liveSealBefore);
                    final LPSZ stalePv = PostingIndexUtils.valueFileName(staleTailDir.trimTo(staleLen), "sym", colNameTxn, liveSealBefore);
                    assertEquals(0, ff.hardLink(livePv, stalePv));
                    assertSameFile(true, java.nio.file.Path.of(liveDir.toString()), java.nio.file.Path.of(staleTailDir.toString()));
                }

                execute("INSERT INTO x SELECT x::INT, 'PASS'::SYMBOL, timestamp_sequence('2024-01-02', 60*1_000_000L) ts FROM long_sequence(2)");
                drainWalQueue();
                assertFalse("MOVE-TAIL must not suspend table", engine.getTableSequencerAPI().isSuspended(token));

                // Verify MOVE-TAIL split out the tail into the exact planted directory without mutating liveDir.
                try (TableReader reader = engine.getReader(token)) {
                    assertEquals("MOVE-TAIL must add one sibling partition for 2024-01-01", partsBefore + 2, reader.getPartitionCount());
                    assertEquals(dayTs, reader.getTxFile().getPartitionTimestampByIndex(0));
                }
                assertEquals(expectedTailDirTxn, getPartitionNameTxn(token, tailTs));
                assertSameFile(false, livePkNio, stalePkNio);

                try (Path liveDir = partitionPath(token, dayTs, liveNameTxn)) {
                    final LPSZ livePk = PostingIndexUtils.keyFileName(liveDir, "sym", colNameTxn);
                    assertEquals(liveSealBefore, PostingIndexUtils.readSealTxnFromKeyFile(ff, livePk));
                    assertEquals(livePkLenBefore, ff.length(livePk));
                    final PostingIndexChainHeader.Snapshot liveHeaderAfter = new PostingIndexChainHeader.Snapshot();
                    readChainSnapshot(ff, livePk, liveHeaderAfter, sealTxns, null);
                    assertEquals(liveHeaderBefore.entryCount, liveHeaderAfter.entryCount);
                }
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

                // 1. 5-arg IndexWriter.setO3PathContext delegates to 6-arg with isExistingPartition = false.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setO3PathContext(dir.trimTo(dLen), "sym4", TableUtils.COLUMN_NAME_TXN_NONE, 1L, false);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(0), 0L);
                    writer.setMaxValue(0L);
                    writer.commit();
                }

                // 2. 6-arg with isExistingPartition=true on a virgin column (no .pk yet) creates fresh .pk.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setPartitionContext(dayTs, -1L, null);
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 2L, false, true);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(1), 5L);
                    writer.setMaxValue(5L);
                    writer.commit();
                    writer.seal();
                }

                // 3. 6-arg with isExistingPartition=true and isInit=false reopens existing .pk directly.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setPartitionContext(dayTs, -1L, null);
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 3L, false, true);
                    writer.openFromO3Context(false);
                    writer.add(TableUtils.toIndexKey(1), 6L);
                    writer.setMaxValue(6L);
                    writer.commit();
                }

                // 4. 6-arg with isExistingPartition=true and isInit=true on an existing .pk preserves sealTxn=1.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setPartitionContext(dayTs, -1L, null);
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 4L, false, true);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(1), 7L);
                    writer.setMaxValue(7L);
                    writer.commit();
                }

                assertEquals(
                        1L,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                ff,
                                PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE)
                        )
                );
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, -1L, 0L
                )) {
                    assertCursorRows(reader, TableUtils.toIndexKey(1), 7L, 5L, 6L, 7L);
                }

                // 5. Negative control: isExistingPartition=false, hasNoFiles=false with isInit=true unlinks
                //    the chain and starts a new chain past the replaced sealTxn (sealTxn=2), dropping prior rows.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setPartitionContext(dayTs, -1L, null);
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 5L, false, false);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(1), 8L);
                    writer.setMaxValue(8L);
                    writer.commit();
                }

                assertEquals(
                        2L,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                ff,
                                PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE)
                        )
                );
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, -1L, 0L
                )) {
                    assertCursorRows(reader, TableUtils.toIndexKey(1), 8L, 8L);
                }

                // 6. Negative control: isExistingPartition=false, hasNoFiles=true with isInit=true skips the
                //    directory scan and starts the new chain at sealTxn=0.
                try (IndexWriter writer = IndexFactory.createWriter(IndexType.POSTING, configuration)) {
                    writer.setPartitionContext(dayTs, -1L, null);
                    writer.setO3PathContext(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, 6L, true, false);
                    writer.openFromO3Context(true);
                    writer.add(TableUtils.toIndexKey(1), 9L);
                    writer.setMaxValue(9L);
                    writer.commit();
                }

                assertEquals(
                        0L,
                        PostingIndexUtils.readSealTxnFromKeyFile(
                                ff,
                                PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE)
                        )
                );
                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, dir.trimTo(dLen), "sym_virgin", TableUtils.COLUMN_NAME_TXN_NONE, -1L, 0L
                )) {
                    assertCursorRows(reader, TableUtils.toIndexKey(1), 9L, 9L);
                }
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
            assertFalse("Pass 1 split removal must not suspend table", engine.getTableSequencerAPI().isSuspended(token));

            // Pass 2: plant hard-linked .pk and .pv in the uncommitted next split dir 00:00:00.000001.{nextDirTxn},
            // then empty 00:00:01.000001 -> processSplitPartitionRemoval cleans the stale dir without mutating live .pk.
            final long nextSplitTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000001Z");
            final FilesFacade ff = configuration.getFilesFacade();
            try (TableReader pinned = engine.getReader(token)) {
                final long nextDirTxn = pinned.getTxn();
                final long liveSealBefore;
                final long livePkLenBefore;
                final PostingIndexChainHeader.Snapshot liveHeaderBefore = new PostingIndexChainHeader.Snapshot();
                final LongList sealTxns = new LongList();
                final java.nio.file.Path livePkNio;
                final java.nio.file.Path stalePkNio;
                try (Path liveDir = partitionPath(token, day24, livePartTxn);
                     Path staleDir = partitionPath(token, nextSplitTs, nextDirTxn)) {
                    final int liveLen = liveDir.size();
                    final int staleLen = staleDir.size();
                    final LPSZ livePk = PostingIndexUtils.keyFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn);
                    liveSealBefore = PostingIndexUtils.readSealTxnFromKeyFile(ff, livePk);
                    livePkLenBefore = ff.length(livePk);
                    readChainSnapshot(ff, livePk, liveHeaderBefore, sealTxns, null);
                    livePkNio = java.nio.file.Path.of(liveDir.toString());

                    TableUtils.createDirsOrFail(ff, staleDir.trimTo(staleLen), configuration.getMkDirMode());
                    final LPSZ stalePk = PostingIndexUtils.keyFileName(staleDir.trimTo(staleLen), "sym_post", colNameTxn);
                    assertEquals(0, ff.hardLink(livePk, stalePk));
                    stalePkNio = java.nio.file.Path.of(staleDir.toString());
                    assertSameFile(true, livePkNio, stalePkNio);

                    // Hard-link .pv.{liveSealBefore} alongside .pk so removing stale-file cleanup mutates
                    // the shared live .pk inode instead of failing on a missing value file.
                    final LPSZ livePv = PostingIndexUtils.valueFileName(liveDir.trimTo(liveLen), "sym_post", colNameTxn, liveSealBefore);
                    final LPSZ stalePv = PostingIndexUtils.valueFileName(staleDir.trimTo(staleLen), "sym_post", colNameTxn, liveSealBefore);
                    assertEquals(0, ff.hardLink(livePv, stalePv));
                    assertSameFile(true, java.nio.file.Path.of(liveDir.toString()), java.nio.file.Path.of(staleDir.toString()));
                }

                try (WalWriter walWriter = engine.getWalWriter(token)) {
                    walWriter.commitWithParams(
                            MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:01.000001Z"),
                            MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:02.000001Z"),
                            WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
                drainWalQueue();
                assertFalse("Pass 2 split removal must not suspend table", engine.getTableSequencerAPI().isSuspended(token));

                try (TableReader latest = engine.getReader(token)) {
                    assertEquals(nextDirTxn + 1L, latest.getTxn());
                }
                assertEquals(nextDirTxn, getPartitionNameTxn(token, nextSplitTs));
                assertSameFile(false, livePkNio, stalePkNio);

                try (Path liveDir = partitionPath(token, day24, livePartTxn)) {
                    final LPSZ livePk = PostingIndexUtils.keyFileName(liveDir, "sym_post", colNameTxn);
                    assertEquals(liveSealBefore, PostingIndexUtils.readSealTxnFromKeyFile(ff, livePk));
                    assertEquals(livePkLenBefore, ff.length(livePk));
                    final PostingIndexChainHeader.Snapshot liveHeaderAfter = new PostingIndexChainHeader.Snapshot();
                    readChainSnapshot(ff, livePk, liveHeaderAfter, sealTxns, null);
                    assertEquals(liveHeaderBefore.entryCount, liveHeaderAfter.entryCount);
                }
            }

            assertQuery("SELECT ts, v, sym_post, sym_bmp FROM t WHERE sym_post = 'C'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_post\tsym_bmp
                            """);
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
            final FilesFacade ff = configuration.getFilesFacade();
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, dayTs, "sym_top");
            final long partNameTxn = getPartitionNameTxn(token, dayTs);

            final long eBefore;
            final long txnBefore;
            try (TableReader reader = engine.getReader(token)) {
                eBefore = reader.getGeometry().getE(0);
                txnBefore = reader.getTxn();
            }

            // Seed a non-empty .pk chain at sealTxn=1 with a stale entry at rowId == E (== columnTop),
            // keeping the default frame cache enabled (unlike the cache-disabled test above).
            engine.releaseAllWriters();
            final PostingIndexChainHeader.Snapshot header = new PostingIndexChainHeader.Snapshot();
            final LongList sealTxns = new LongList();
            try (Path path = partitionPath(token, dayTs, partNameTxn)) {
                final int dLen = path.size();
                seedPostingChain(path.trimTo(dLen), "sym_top", colNameTxn, dayTs, partNameTxn, true, txnBefore, 0, eBefore, true);
                readChainSnapshot(ff, PostingIndexUtils.keyFileName(path.trimTo(dLen), "sym_top", colNameTxn), header, sealTxns, null);
                assertEquals(2L, header.entryCount);
                assertEquals(1L, sealTxns.getQuick(0));
            }

            try (PostingSealPurgeJob purgeJob = new PostingSealPurgeJob(engine)) {
                execute("INSERT INTO t VALUES ('2022-02-24T00:00:10.000000Z', 6, 'A')");
                drainWalQueue();
                execute("INSERT INTO t VALUES ('2022-02-24T00:00:05.000000Z', 7, 'B')");
                drainWalQueue();
                assertFalse(engine.getTableSequencerAPI().isSuspended(token));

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

                // Advance past both adaptive save-point slots and release cached frames/readers so the
                // deferred purge from the cached composite frame can reclaim sealTxn=1.
                releaseSavePointHolds("t");
                engine.releaseInactive();
                runPurgeJob(purgeJob, 4);

                try (Path path = partitionPath(token, dayTs, partNameTxn)) {
                    final int dLen = path.size();
                    readChainSnapshot(ff, PostingIndexUtils.keyFileName(path.trimTo(dLen), "sym_top", colNameTxn), header, sealTxns, null);
                    assertTrue("composite append at columnTop must advance sealTxn past 1, got " + sealTxns.getQuick(0), sealTxns.getQuick(0) >= 2L);
                    assertTrue("discardForRebuild must preserve prior chain entries, got " + header.entryCount, header.entryCount >= 3L);
                    assertEquals(1L, sealTxns.getQuick(sealTxns.size() - 2));
                    assertEquals(0L, sealTxns.getQuick(sealTxns.size() - 1));
                    assertFalse(
                            "superseded sealTxn=1 must be purged after draining cached composite frame",
                            ff.exists(PostingIndexUtils.valueFileName(path.trimTo(dLen), "sym_top", colNameTxn, 1L))
                    );
                }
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
        final AtomicInteger day26PkOpens = new AtomicInteger(0);
        final AtomicInteger injectedFailures = new AtomicInteger(0);
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                // Fail on the 2nd open of 2022-02-26's sym_top.pk, which runs inside the single-threaded
                // sealPostingIndexesForO3Partitions sweep after O3CopyJob has already committed the
                // abandoned sealTxn=2 entry to 2022-02-24/sym_top.pk.
                if (failNewDayPartition.get() && name != null
                        && Utf8s.containsAscii(name, "2022-02-26")
                        && Utf8s.containsAscii(name, "sym_top.pk")
                        && day26PkOpens.incrementAndGet() == 2) {
                    injectedFailures.incrementAndGet();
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
            final long committedTxn;
            final PostingIndexChainHeader.Snapshot header = new PostingIndexChainHeader.Snapshot();
            final LongList sealTxns = new LongList();
            final LongList txnAtSeals = new LongList();
            try (TableReader rAfterSplit = engine.getReader(token)) {
                committedTxn = rAfterSplit.getTxn();
                // Multi-partition O3 commit: row 1 touches 2022-02-24's maxTs (00:00:04) ->
                // OPEN_MID_PARTITION_FOR_APPEND at row==columnTop=5, publishing an abandoned entry at
                // committedTxn + 1, while row 2 fails during sealPostingIndexesForO3Partitions on 2022-02-26
                // before txWriter.commit().
                failNewDayPartition.set(true);
                try {
                    execute("""
                            INSERT INTO t VALUES
                            ('2022-02-24T00:00:04.000000Z', 99, 'Z'),
                            ('2022-02-26T00:00:00.000000Z', 100, 'Y')
                            """);
                    fail("expected O3 commit to fail on 2022-02-26");
                } catch (CairoException expected) {
                    // expected fault injection failure
                } finally {
                    failNewDayPartition.set(false);
                }
                assertEquals("injected fault must fire once during seal sweep", 1, injectedFailures.get());

                // Abandoned O3 append must rotate to sealTxn=2 while preserving committed entries [1, 0].
                try (Path dir = partitionPath(token, dayTs, -1L)) {
                    final int dLen = dir.size();
                    readChainSnapshot(
                            faultFf,
                            PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_top", colNameTxn),
                            header,
                            sealTxns,
                            txnAtSeals
                    );
                    assertEquals("abandoned append must keep committed chain entries", 3L, header.entryCount);
                    assertEquals(2L, sealTxns.getQuick(0));
                    assertEquals(committedTxn + 1L, txnAtSeals.getQuick(0));
                    assertEquals(1L, sealTxns.getQuick(1));
                    assertEquals(0L, sealTxns.getQuick(2));
                    assertTrue(
                            "abandoned sealTxn=2 value file must exist before recovery",
                            faultFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, 2L))
                    );
                }
                assertEquals(5L, rAfterSplit.openPartition(0));
            }

            // Release inactive writer and verify committed readers skip the abandoned entry.
            engine.releaseInactive();
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            """);

            // Reopen 2022-02-24 with the committed table txn to run PostingIndexWriter's recovery walk,
            // verifying it drops the abandoned sealTxn=2 entry, restores head=1, and unlinks .pv.2.
            try (Path dir = partitionPath(token, dayTs, -1L)) {
                final int dLen = dir.size();
                try (PostingIndexWriter recoveryWriter = new PostingIndexWriter(configuration, IndexType.POSTING)) {
                    recoveryWriter.setCurrentTableTxn(committedTxn);
                    recoveryWriter.of(dir.trimTo(dLen), "sym_top", colNameTxn, false);
                }
                readChainSnapshot(
                        faultFf,
                        PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_top", colNameTxn),
                        header,
                        sealTxns,
                        null
                );
                assertEquals("recovery must drop only the abandoned entry", 2L, header.entryCount);
                assertEquals(1L, sealTxns.getQuick(0));
                assertEquals(0L, sealTxns.getQuick(1));
                assertEquals("generation counter must stay monotonic after recovery drop", 2L, header.generationCounter);
                assertFalse(
                        "recovery must unlink abandoned sealTxn=2 value file",
                        faultFf.exists(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_top", colNameTxn, 2L))
                );
            }

            execute("INSERT INTO t VALUES ('2022-02-24T00:00:04.000000Z', 99, 'Z')");
            try (Path dir = partitionPath(token, dayTs, -1L)) {
                final long sealAfter = PostingIndexUtils.readSealTxnFromKeyFile(
                        faultFf,
                        PostingIndexUtils.keyFileName(dir, "sym_top", colNameTxn)
                );
                assertTrue("follow-up append must advance sealTxn past dropped 2, got " + sealAfter, sealAfter >= 3L);
            }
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

    @Test
    public void testFirstPkOpenCrashLeftoverRecoversAcrossPartialInitLayouts() throws Exception {
        // Check every non-uninitialised shape directly so corrupt/published headers fail closed.
        assertMemoryLeak(() -> {
            final FilesFacade rawFf = configuration.getFilesFacade();
            try (Path dir = new Path().of(configuration.getDbRoot()).concat("pk_partial_init")) {
                TableUtils.createDirsOrFail(rawFf, dir, configuration.getMkDirMode());
                final int dLen = dir.size();

                // 0-byte leftover with an unrelated dropped-column .pv and a .pc sidecar (both ignored).
                final long colTxn = 1L;
                final LPSZ droppedPv = PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_zero", TableUtils.COLUMN_NAME_TXN_NONE, 0L);
                assertTrue(rawFf.touch(droppedPv));
                final LPSZ siblingPc = PostingIndexUtils.coverDataFileName(dir.trimTo(dLen), "sym_zero", 0, colTxn, colTxn, 0L);
                assertTrue(rawFf.touch(siblingPc));
                assertTrue(rawFf.touch(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_zero", colTxn)));
                assertOpenOrInitRecoversAndIndexes(dir, dLen, "sym_zero", colTxn);

                // Short (4096-byte) leftover (< KEY_FILE_RESERVED).
                writeRawKeyFile(rawFf, dir.trimTo(dLen), "sym_short", colTxn, 4096L, 0L, 0L, 0L, 0L);
                assertOpenOrInitRecoversAndIndexes(dir, dLen, "sym_short", colTxn);

                // Zero-filled page-sized leftover (0, 0, 0, 0), also hard-linked to a sibling path.
                final long fullSize = PostingIndexUtils.KEY_FILE_RESERVED;
                writeRawKeyFile(rawFf, dir.trimTo(dLen), "sym_allzero", colTxn, fullSize, 0L, 0L, 0L, 0L);
                try (Path hardLink = new Path().of(dir.trimTo(dLen)).concat("sym_allzero.pk.sibling")) {
                    assertEquals(0, rawFf.hardLink(
                            PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_allzero", colTxn),
                            hardLink.$()
                    ));
                    assertOpenOrInitRecoversAndIndexes(dir, dLen, "sym_allzero", colTxn);
                    // Recovery unlinks before creating a fresh .pk, leaving any hard-linked sibling untouched.
                    assertFalse(PostingIndexUtils.hasInitialisedKeyFileHeader(rawFf, hardLink.$()));
                }

                // Mid-initKeyMemory torn Page A: (seqStartA=2, seqEndA=0, seqStartB=0, seqEndB=0).
                writeRawKeyFile(rawFf, dir.trimTo(dLen), "sym_torn_start", colTxn, fullSize, 2L, 0L, 0L, 0L);
                assertOpenOrInitRecoversAndIndexes(dir, dLen, "sym_torn_start", colTxn);

                // Torn 512-byte sector reorder on Page A: (seqStartA=0, seqEndA=2, seqStartB=0, seqEndB=0).
                writeRawKeyFile(rawFf, dir.trimTo(dLen), "sym_torn_end", colTxn, fullSize, 0L, 2L, 0L, 0L);
                assertOpenOrInitRecoversAndIndexes(dir, dLen, "sym_torn_end", colTxn);

                // Direct check of PostingIndexChainHeader.isUninitialised() false combinations.
                final long[][] nonUninitialised = {
                        {2L, 2L, 0L, 0L},
                        {3L, 5L, 0L, 0L},
                        {0L, 0L, 2L, 0L},
                        {0L, 0L, 0L, 2L},
                        {0L, 4L, 0L, 0L},
                        {4L, 0L, 0L, 0L},
                        {2L, 4L, 0L, 0L},
                };
                for (int i = 0; i < nonUninitialised.length; i++) {
                    final long[] s = nonUninitialised[i];
                    final String name = "sym_not_uninit_" + i;
                    writeRawKeyFile(rawFf, dir.trimTo(dLen), name, colTxn, fullSize, s[0], s[1], s[2], s[3]);
                    final LPSZ pk = PostingIndexUtils.keyFileName(dir.trimTo(dLen), name, colTxn);
                    try (MemoryCMARW mem = Vm.getCMARWInstance(rawFf, pk, fullSize, fullSize, MemoryTag.MMAP_INDEX_WRITER, CairoConfiguration.O_NONE)) {
                        assertFalse("expected isUninitialised=false for case " + i, PostingIndexChainHeader.isUninitialised(mem));
                    }
                }
            }
        });
    }

    @Test
    public void testFirstPkOpenFaultRecoversNonWalFreshWriter() throws Exception {
        assertFirstPkOpenFaultRecoversNonWal(false);
        assertFirstPkOpenFaultRecoversNonWal(true);
    }

    @Test
    public void testFirstPkOpenFaultRecoversWalCoveringFastLag() throws Exception {
        assertFirstPkOpenFaultRecoversWal(true, false, true, "2022-02-24T01:00:00.000000Z", "O3PartitionJob.publishCoveredIndexesForAppend");
        assertFirstPkOpenFaultRecoversWal(true, true, true, "2022-02-24T01:00:00.000000Z", "O3PartitionJob.publishCoveredIndexesForAppend");
    }

    @Test
    public void testFirstPkOpenFaultRecoversWalDefaultAndMergeAppend() throws Exception {
        // Server default (merge-append off): O3CopyJob -> PostingIndexWriter.openFromO3Context.
        assertFirstPkOpenFaultRecoversWal(false, false, false, "2022-02-24T01:00:00.000000Z", "PostingIndexWriter.openFromO3Context");
        assertFirstPkOpenFaultRecoversWal(false, false, false, "2022-02-24T00:00:10.000000Z", "PostingIndexWriter.openFromO3Context");
        assertFirstPkOpenFaultRecoversWal(false, true, false, "2022-02-24T01:00:00.000000Z", "PostingIndexWriter.openFromO3Context");

        // Merge-append on: O3PartitionJob -> ContiguousFileIndexedFrameColumn.ofRW (after-max and mid-partition).
        assertFirstPkOpenFaultRecoversWal(true, false, false, "2022-02-24T01:00:00.000000Z", "ContiguousFileIndexedFrameColumn.ofRW");
        assertFirstPkOpenFaultRecoversWal(true, true, false, "2022-02-24T01:00:00.000000Z", "ContiguousFileIndexedFrameColumn.ofRW");
        assertFirstPkOpenFaultRecoversWal(true, false, false, "2022-02-24T00:00:05.000000Z", "ContiguousFileIndexedFrameColumn.ofRW");
        assertFirstPkOpenFaultRecoversWal(true, true, false, "2022-02-24T00:00:05.000000Z", "ContiguousFileIndexedFrameColumn.ofRW");
    }

    @Test
    public void testFirstPkOpenRemoveQuietFailureLogsAndLayer2Recovers() throws Exception {
        // Case 1: allocate fails AND removeQuiet returns false -> 0-byte .pk persists, Layer 2 recovers on RESUME WAL.
        assertFirstPkOpenLeftoverRecoversWhenCleanupFails(false, false, false);
        // Case 2: mmap fails AND removeQuiet throws -> zero-filled .pk persists without masking CairoException, Layer 2 recovers.
        assertFirstPkOpenLeftoverRecoversWhenCleanupFails(false, true, true);
        // Case 3: merge-append path with 0-byte and zero-filled leftovers when removeQuiet fails.
        assertFirstPkOpenLeftoverRecoversWhenCleanupFails(true, false, false);
        assertFirstPkOpenLeftoverRecoversWhenCleanupFails(true, true, true);

        // Case 4: openRW itself fails before creating .pk -> cleanup sees !removeQuiet && !exists cleanly.
        final AtomicBoolean failOpen = new AtomicBoolean(true);
        final TestFilesFacadeImpl openFailFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (name != null && Utf8s.containsAscii(name, "sym_open_fail.pk") && failOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(openFailFf, () -> {
            try (Path dir = new Path().of(configuration.getDbRoot()).concat("pk_open_fail")) {
                TableUtils.createDirsOrFail(openFailFf, dir, configuration.getMkDirMode());
                final int dLen = dir.size();
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration)) {
                    try {
                        writer.openOrInit(dir.trimTo(dLen), "sym_open_fail", 1L);
                        fail("expected openRW failure");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "could not open read-write");
                    }
                    assertFalse(openFailFf.exists(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_open_fail", 1L)));
                    writer.openOrInit(dir.trimTo(dLen), "sym_open_fail", 1L);
                    writer.add(TableUtils.toIndexKey(0), 1L);
                    writer.setMaxValue(1L);
                    writer.commit();
                }
            }
        });
    }

    @Test
    public void testOpenOrInitRefusesToWipeCorruptOrTransientlyFailingKeyFile() throws Exception {
        final AtomicBoolean failLength = new AtomicBoolean(false);
        final AtomicBoolean failOpenRw = new AtomicBoolean(false);
        final AtomicBoolean failOpenRo = new AtomicBoolean(false);
        final AtomicBoolean failMmap = new AtomicBoolean(false);
        final AtomicBoolean failFindFirst = new AtomicBoolean(false);
        final AtomicBoolean clipLengthToHeader = new AtomicBoolean(false);
        final AtomicReference<String> targetName = new AtomicReference<>("");
        final ConcurrentHashMap<Long, Boolean> trackedFds = new ConcurrentHashMap<>();

        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                trackedFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long findFirst(LPSZ path) {
                if (failFindFirst.get()) {
                    throw CairoException.critical(24).put("injected findFirst EMFILE");
                }
                return super.findFirst(path);
            }

            @Override
            public long length(LPSZ name) {
                final String t = targetName.get();
                if (!t.isEmpty() && name != null && Utf8s.containsAscii(name, t)) {
                    if (failLength.get()) {
                        return -1L;
                    }
                    if (clipLengthToHeader.get()) {
                        return PostingIndexUtils.KEY_FILE_RESERVED;
                    }
                }
                return super.length(name);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (failMmap.get() && trackedFds.containsKey(fd)) {
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                final String t = targetName.get();
                if (failOpenRo.get() && !t.isEmpty() && name != null && Utf8s.containsAscii(name, t)) {
                    return -1L;
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final String t = targetName.get();
                if (!t.isEmpty() && name != null && Utf8s.containsAscii(name, t)) {
                    if (failOpenRw.get()) {
                        return -1L;
                    }
                    long fd = super.openRW(name, opts);
                    if (fd >= 0) {
                        trackedFds.put(fd, Boolean.TRUE);
                    }
                    return fd;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            final long colTxn = 1L;
            final long fullSize = PostingIndexUtils.KEY_FILE_RESERVED;
            try (Path dir = new Path().of(configuration.getDbRoot()).concat("pk_guard_test")) {
                TableUtils.createDirsOrFail(faultFf, dir, configuration.getMkDirMode());
                final int dLen = dir.size();

                // 1. Short .pk paired with a matching .pv must NOT be wiped.
                assertTrue(faultFf.touch(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_short_pv", colTxn)));
                assertTrue(faultFf.touch(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_short_pv", colTxn, 0L)));
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_short_pv", colTxn);
                    fail("expected Index file too short");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "Index file too short");
                }
                assertEquals(0L, faultFf.length(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_short_pv", colTxn)));

                // 2. Zero-filled .pk paired with a matching .pv must NOT be wiped.
                writeRawKeyFile(faultFf, dir.trimTo(dLen), "sym_zero_pv", colTxn, fullSize, 0L, 0L, 0L, 0L);
                assertTrue(faultFf.touch(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_zero_pv", colTxn, 0L)));
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_zero_pv", colTxn);
                    fail("expected posting index header unreadable");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "posting index header unreadable");
                }
                assertFalse(PostingIndexUtils.hasInitialisedKeyFileHeader(
                        faultFf, PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_zero_pv", colTxn)));

                // 3. Non-zero odd/corrupt seqlocks without .pv must NOT be wiped.
                writeRawKeyFile(faultFf, dir.trimTo(dLen), "sym_corrupt_odd", colTxn, fullSize, 3L, 5L, 0L, 0L);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_corrupt_odd", colTxn);
                    fail("expected posting index header unreadable");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "posting index header unreadable");
                }
                assertFalse(PostingIndexUtils.hasInitialisedKeyFileHeader(
                        faultFf, PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_corrupt_odd", colTxn)));

                // 4. Plain of(..., isInit=false) rejects missing, short, and zero-filled .pk files.
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.of(dir.trimTo(dLen), "sym_missing", colTxn, false);
                    fail("expected index does not exist");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "index does not exist");
                }
                assertTrue(faultFf.touch(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_short_plain", colTxn)));
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.of(dir.trimTo(dLen), "sym_short_plain", colTxn, false);
                    fail("expected Index file too short");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "Index file too short");
                }
                writeRawKeyFile(faultFf, dir.trimTo(dLen), "sym_plain_reopen", colTxn, fullSize, 0L, 0L, 0L, 0L);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.of(dir.trimTo(dLen), "sym_plain_reopen", colTxn, false);
                    fail("expected posting index header unreadable");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "posting index header unreadable");
                }

                // 5. Unsupported format version and invalid region bounds propagate without wiping.
                writeRawKeyFile(faultFf, dir.trimTo(dLen), "sym_bad_ver", colTxn, fullSize, 2L, 2L, 0L, 0L);
                final LPSZ badVerPk = PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_bad_ver", colTxn);
                try (MemoryCMARW mem = Vm.getCMARWInstance(faultFf, badVerPk, fullSize, fullSize, MemoryTag.MMAP_INDEX_WRITER, CairoConfiguration.O_NONE)) {
                    mem.putLong(PostingIndexUtils.PAGE_A_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_FORMAT_VERSION, 99L);
                }
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_bad_ver", colTxn);
                    fail("expected Unsupported Posting index version");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "Unsupported Posting index version");
                }
                // readLiveSealTxnFromKeyFileOrThrow reuses hasSealedValueFiles: -1 without .pv, throws with .pv.
                assertEquals(-1L, PostingIndexUtils.readLiveSealTxnFromKeyFileOrThrow(
                        faultFf, dir.trimTo(dLen), dLen, "sym_bad_ver", colTxn,
                        PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_bad_ver", colTxn)));
                assertTrue(faultFf.touch(PostingIndexUtils.valueFileName(dir.trimTo(dLen), "sym_bad_ver", colTxn, 0L)));
                try {
                    PostingIndexUtils.readLiveSealTxnFromKeyFileOrThrow(
                            faultFf, dir.trimTo(dLen), dLen, "sym_bad_ver", colTxn,
                            PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_bad_ver", colTxn));
                    fail("expected readLiveSealTxnFromKeyFileOrThrow to fail when .pv exists");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "could not read live sealTxn");
                }

                writeRawKeyFile(faultFf, dir.trimTo(dLen), "sym_bad_region", colTxn, fullSize, 2L, 2L, 0L, 0L);
                final LPSZ badRegPk = PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_bad_region", colTxn);
                try (MemoryCMARW mem = Vm.getCMARWInstance(faultFf, badRegPk, fullSize, fullSize, MemoryTag.MMAP_INDEX_WRITER, CairoConfiguration.O_NONE)) {
                    mem.putLong(PostingIndexUtils.PAGE_A_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_FORMAT_VERSION, PostingIndexUtils.V2_FORMAT_VERSION);
                    mem.putLong(PostingIndexUtils.PAGE_A_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_REGION_BASE, 64L);
                }
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_bad_region", colTxn);
                    fail("expected invalid region");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "posting index header has invalid region");
                }

                // 6. Directory iteration failure during hasSealedValueFiles fails closed without deleting .pk.
                assertTrue(faultFf.touch(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_find_fail", colTxn)));
                failFindFirst.set(true);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_find_fail", colTxn);
                    fail("expected findFirst failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected findFirst EMFILE");
                } finally {
                    failFindFirst.set(false);
                }
                assertTrue(faultFf.exists(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_find_fail", colTxn)));

                // 7. Healthy live .pk (sealTxn=1): transient length=-1, openRW=-1, mmap=MAP_FAILED all
                //    preserve the chain; openRO=-1 does not even interrupt openOrInit; stale length 8192 extends.
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_live", colTxn);
                    w.setNextTxnAtSeal(1L);
                    w.add(TableUtils.toIndexKey(0), 5L);
                    w.setMaxValue(5L);
                    w.commit();
                    w.seal();
                }
                final LPSZ livePk = PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_live", colTxn);
                assertEquals(1L, PostingIndexUtils.readSealTxnFromKeyFile(faultFf, livePk));
                targetName.set("sym_live.pk.1");

                failLength.set(true);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_live", colTxn);
                    fail("expected failure when length returns -1");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "Index file too short");
                    TestUtils.assertContains(expected.getFlyweightMessage(), "actual=-1");
                } finally {
                    failLength.set(false);
                }

                failOpenRw.set(true);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_live", colTxn);
                    fail("expected openRW failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "could not open read-write");
                } finally {
                    failOpenRw.set(false);
                }

                failMmap.set(true);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_live", colTxn);
                    fail("expected mmap failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "could not mmap");
                } finally {
                    failMmap.set(false);
                }

                // openRO failure must not affect openOrInit at all (it reads the already-mapped keyMem).
                failOpenRo.set(true);
                clipLengthToHeader.set(true);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_live", colTxn);
                    assertEquals(5L, w.getMaxValue());
                } finally {
                    failOpenRo.set(false);
                    clipLengthToHeader.set(false);
                    targetName.set("");
                }
                assertEquals(1L, PostingIndexUtils.readSealTxnFromKeyFile(
                        faultFf, PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_live", colTxn)));

                // 8. Failure in valueMem.of() AFTER initKeyMemory() completed preserves the valid empty .pk,
                //    and the next openOrInit() reopens it cleanly at sealTxn=0.
                targetName.set("sym_pv_fail.pv.1.0");
                failOpenRw.set(true);
                try (PostingIndexWriter w = new PostingIndexWriter(configuration)) {
                    w.openOrInit(dir.trimTo(dLen), "sym_pv_fail", colTxn);
                    fail("expected valueMem openRW failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "could not open read-write");
                } finally {
                    failOpenRw.set(false);
                    targetName.set("");
                }
                assertTrue(PostingIndexUtils.hasInitialisedKeyFileHeader(
                        faultFf, PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_pv_fail", colTxn)));
                assertOpenOrInitRecoversAndIndexes(dir, dLen, "sym_pv_fail", colTxn);
            }
        });
    }

    @Test
    public void testAutoSquashRecoversPartialInitKeyFileNonWal() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 1);
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 1);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");

            final TableToken token = engine.verifyTableName("t");
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colNameTxn = getColumnNameTxn(token, day24, "sym_top");
            final long partNameTxn = getPartitionNameTxn(token, day24);
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path p = partitionPath(token, day24, partNameTxn)) {
                assertTrue(ff.touch(PostingIndexUtils.keyFileName(p, "sym_top", colNameTxn)));
            }

            execute("INSERT INTO t VALUES ('2022-02-24T00:05:00.000000Z', 10, 'S1')");
            assertEquals(1, countPartitionsForDay(token, day24));
            execute("INSERT INTO t VALUES ('2022-02-24T00:03:00.000000Z', 20, 'S2')");
            assertEquals(1, countPartitionsForDay(token, day24));
            execute("INSERT INTO t VALUES ('2022-02-24T00:07:00.000000Z', 30, 'S3')");
            assertEquals(1, countPartitionsForDay(token, day24));
            execute("INSERT INTO t VALUES ('2022-02-25T00:01:00.000000Z', 40, 'S4')");
            assertEquals(1, countPartitionsForDay(token, day24));

            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'S1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:05:00.000000Z\t10\tS1
                            """);
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'S2'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:03:00.000000Z\t20\tS2
                            """);
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'S3'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:07:00.000000Z\t30\tS3
                            """);
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'S4'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-25T00:01:00.000000Z\t40\tS4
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

    @Test
    public void testInPlaceSquashFailsClosedOnCorruptOrPopulatedColumnKeyFile() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 10);
        final AtomicBoolean failLength = new AtomicBoolean(false);
        final AtomicReference<String> targetPk = new AtomicReference<>("");
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public long length(LPSZ name) {
                final String target = targetPk.get();
                if (failLength.get() && !target.isEmpty() && name != null && Utf8s.containsAscii(name, target)) {
                    return -1L;
                }
                return super.length(name);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            // 1. 0-byte .pk paired with an existing .pv.<colTxn>.0 fails closed.
            execute("CREATE TABLE t_pv (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t_pv VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            execute("ALTER TABLE t_pv ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO t_pv VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");
            final TableToken pvToken = engine.verifyTableName("t_pv");
            final long pvColTxn = getColumnNameTxn(pvToken, day24, "sym_top");
            try (Path p = partitionPath(pvToken, day24, getPartitionNameTxn(pvToken, day24))) {
                final int dLen = p.size();
                assertTrue(faultFf.touch(PostingIndexUtils.keyFileName(p.trimTo(dLen), "sym_top", pvColTxn)));
                assertTrue(faultFf.touch(PostingIndexUtils.valueFileName(p.trimTo(dLen), "sym_top", pvColTxn, 0L)));
            }
            assertSquashFailsDistressed(pvToken, "Index file too short");
            assertEquals(2, countPartitionsForDay(pvToken, day24));
            try (Path p = partitionPath(pvToken, day24, getPartitionNameTxn(pvToken, day24))) {
                assertEquals(0L, faultFf.length(PostingIndexUtils.keyFileName(p, "sym_top", pvColTxn)));
            }

            // 2. Non-uninitialised corrupt seqlock (3, 5, 0, 0) with no .pv fails closed.
            execute("CREATE TABLE t_corrupt (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t_corrupt VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            execute("ALTER TABLE t_corrupt ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO t_corrupt VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");
            final TableToken corruptToken = engine.verifyTableName("t_corrupt");
            final long corruptColTxn = getColumnNameTxn(corruptToken, day24, "sym_top");
            try (Path p = partitionPath(corruptToken, day24, getPartitionNameTxn(corruptToken, day24))) {
                writeRawKeyFile(faultFf, p, "sym_top", corruptColTxn, PostingIndexUtils.KEY_FILE_RESERVED, 3L, 5L, 0L, 0L);
            }
            assertSquashFailsDistressed(corruptToken, "posting index header unreadable");
            assertEquals(2, countPartitionsForDay(corruptToken, day24));

            // 3. Transient ff.length() == -1 on .pk fails closed without deleting .pk.
            execute("CREATE TABLE t_stat (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t_stat VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            execute("ALTER TABLE t_stat ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO t_stat VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");
            final TableToken statToken = engine.verifyTableName("t_stat");
            final long statColTxn = getColumnNameTxn(statToken, day24, "sym_top");
            try (Path p = partitionPath(statToken, day24, getPartitionNameTxn(statToken, day24))) {
                assertTrue(faultFf.touch(PostingIndexUtils.keyFileName(p, "sym_top", statColTxn)));
            }
            targetPk.set("t_stat");
            failLength.set(true);
            try {
                assertSquashFailsDistressed(statToken, "Index file too short");
            } finally {
                failLength.set(false);
                targetPk.set("");
            }
            assertEquals(2, countPartitionsForDay(statToken, day24));

            // 4. Pre-existing populated column (0 <= columnTop < targetExtent) fails closed
            //    even when all .pv files are deleted and .pk is truncated to 0 bytes, on both
            //    historic-day reseal and last-partition openPartition.
            for (boolean isLastDay : new boolean[]{false, true}) {
                final String tbl = isLastDay ? "t_pop_last" : "t_pop_old";
                execute("CREATE TABLE " + tbl + " (ts TIMESTAMP, sym_old SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                if (isLastDay) {
                    execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:00:00.000000Z', 'A'), ('2022-02-24T00:10:00.000000Z', 'B')");
                } else {
                    execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:00:00.000000Z', 'A'), ('2022-02-24T00:10:00.000000Z', 'B'), ('2022-02-25T00:00:00.000000Z', 'C')");
                }
                execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:05:00.000000Z', 'M')");
                final TableToken popToken = engine.verifyTableName(tbl);
                final long oldColTxn = getColumnNameTxn(popToken, day24, "sym_old");
                try (Path p = partitionPath(popToken, day24, getPartitionNameTxn(popToken, day24))) {
                    final int dLen = p.size();
                    assertFalse(PostingIndexUtils.removeAllSealedFiles(faultFf, p, dLen, "sym_old", oldColTxn));
                    final LPSZ pk = PostingIndexUtils.keyFileName(p.trimTo(dLen), "sym_old", oldColTxn);
                    assertTrue(faultFf.removeQuiet(pk));
                    assertTrue(faultFf.touch(pk));
                }
                assertSquashFailsDistressed(popToken, "Index file too short");
                assertEquals(2, countPartitionsForDay(popToken, day24));
            }

            // 5. Default openOrInit / configureFollowerAndWriterOrInit delegations forward cleanly.
            try (Path dir = new Path().of(configuration.getDbRoot()).concat("default_open_or_init")) {
                TableUtils.createDirsOrFail(faultFf, dir, configuration.getMkDirMode());
                final int dLen = dir.size();
                try (BitmapIndexWriter bmp = new BitmapIndexWriter(configuration)) {
                    bmp.of(dir.trimTo(dLen), "b", TableUtils.COLUMN_NAME_TXN_NONE, 16);
                    bmp.add(0, 0);
                    bmp.setMaxValue(0);
                    bmp.commit();
                }
                try (BitmapIndexWriter bmp = new BitmapIndexWriter(configuration)) {
                    bmp.openOrInit(dir.trimTo(dLen), "b", TableUtils.COLUMN_NAME_TXN_NONE, day24, -1L);
                    assertEquals(0L, bmp.getMaxValue());
                }
                final AtomicBoolean isDelegated = new AtomicBoolean(false);
                final ColumnIndexer ifaceOnly = new ColumnIndexer() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public void configureFollowerAndWriter(
                            Path path,
                            CharSequence name,
                            long columnNameTxn,
                            MemoryMA columnMem,
                            long columnTop,
                            long partitionTimestamp,
                            long partitionNameTxn
                    ) {
                        isDelegated.set(true);
                    }

                    @Override
                    public void configureWriter(Path path, CharSequence name, long columnNameTxn, long columnTop, long partitionTimestamp, long partitionNameTxn) {
                    }

                    @Override
                    public void distress(Throwable cause) {
                    }

                    @Override
                    public Throwable getDistressCause() {
                        return null;
                    }

                    @Override
                    public long getFd() {
                        return -1L;
                    }

                    @Override
                    public long getSequence() {
                        return 0L;
                    }

                    @Override
                    public IndexWriter getWriter() {
                        return null;
                    }

                    @Override
                    public void index(FilesFacade ff, long fd, long loRow, long hiRow) {
                    }

                    @Override
                    public void refreshSourceAndIndex(long loRow, long hiRow) {
                    }

                    @Override
                    public void releaseIndexWriter() {
                    }

                    @Override
                    public void releaseIndexWriterNoTruncate() {
                    }

                    @Override
                    public void resetColumnTop() {
                    }

                    @Override
                    public void rollback(long maxRow) {
                    }

                    @Override
                    public void seal() {
                    }

                    @Override
                    public void sync(boolean async) {
                    }

                    @Override
                    public boolean tryLock(long expectedSequence) {
                        return false;
                    }
                };
                ifaceOnly.configureFollowerAndWriterOrInit(dir.trimTo(dLen), "b", TableUtils.COLUMN_NAME_TXN_NONE, null, 0L, day24, -1L);
                assertTrue(isDelegated.get());
            }
        });
    }

    @Test
    public void testInPlaceSquashInitFaultCleansUpAndDoubleFaultRecovers() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 10);
        final String targetPkPath = Files.SEPARATOR + DAY_DIR + Files.SEPARATOR + "sym_top.pk";
        for (boolean isDoubleFault : new boolean[]{false, true}) {
            final AtomicBoolean isArmed = new AtomicBoolean(false);
            final AtomicBoolean isFailRemoveOnce = new AtomicBoolean(false);
            final AtomicBoolean isRemoveSawOpenFd = new AtomicBoolean(false);
            final AtomicInteger allocFailCount = new AtomicInteger(0);
            final ConcurrentHashMap<Long, Boolean> openPkFds = new ConcurrentHashMap<>();

            final FilesFacade faultFf = new TestFilesFacadeImpl() {
                @Override
                public boolean allocate(long fd, long size) {
                    if (isArmed.get() && openPkFds.containsKey(fd) && allocFailCount.compareAndSet(0, 1)) {
                        return false;
                    }
                    return super.allocate(fd, size);
                }

                @Override
                public boolean close(long fd) {
                    openPkFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    long fd = super.openRW(name, opts);
                    if (isArmed.get() && fd >= 0 && Utf8s.containsAscii(name, targetPkPath)) {
                        openPkFds.put(fd, Boolean.TRUE);
                    }
                    return fd;
                }

                @Override
                public boolean removeQuiet(LPSZ name) {
                    if (Utf8s.containsAscii(name, targetPkPath) && allocFailCount.get() > 0) {
                        if (!openPkFds.isEmpty()) {
                            isRemoveSawOpenFd.set(true);
                        }
                        if (isFailRemoveOnce.compareAndSet(true, false)) {
                            return false;
                        }
                    }
                    return super.removeQuiet(name);
                }
            };

            assertMemoryLeak(faultFf, () -> {
                final String tbl = isDoubleFault ? "tf_double" : "tf_single";
                execute("CREATE TABLE " + tbl + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:00:00.000000Z', 1), ('2022-02-24T00:10:00.000000Z', 2), ('2022-02-25T00:00:00.000000Z', 3)");
                execute("ALTER TABLE " + tbl + " ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
                execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");

                final TableToken token = engine.verifyTableName(tbl);
                final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long colNameTxn = getColumnNameTxn(token, day24, "sym_top");
                final long partNameTxn = getPartitionNameTxn(token, day24);

                isArmed.set(true);
                isFailRemoveOnce.set(isDoubleFault);
                try {
                    execute("ALTER TABLE " + tbl + " SQUASH PARTITIONS");
                    fail("expected allocate failure on initial .pk creation");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "No space left");
                } finally {
                    isArmed.set(false);
                    isFailRemoveOnce.set(false);
                }

                assertEquals(1, allocFailCount.get());
                assertFalse("removeQuiet must run after closing keyMem fd", isRemoveSawOpenFd.get());
                try (Path p = partitionPath(token, day24, partNameTxn)) {
                    final LPSZ pk = PostingIndexUtils.keyFileName(p, "sym_top", colNameTxn);
                    assertEquals(isDoubleFault, faultFf.exists(pk));
                    if (isDoubleFault) {
                        assertEquals(0L, faultFf.length(pk));
                    }
                }

                // Retry recovers cleanly in both single-fault and double-fault cases.
                execute("ALTER TABLE " + tbl + " SQUASH PARTITIONS");
                assertEquals(1, countPartitionsForDay(token, day24));
                assertQuery("SELECT ts, v, sym_top FROM " + tbl + " WHERE sym_top = 'S1'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tv\tsym_top
                                2022-02-24T00:05:00.000000Z\t5\tS1
                                """);
                assertQuery("SELECT count() FROM " + tbl + " WHERE sym_top IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                3
                                """);
            });
        }
    }

    @Test
    public void testInPlaceSquashRecoversPartialInitKeyFileNonWal() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 10);
        final long fullSize = PostingIndexUtils.KEY_FILE_RESERVED;
        final long[][] layouts = {
                {0L, 0L, 0L, 0L, 0L},
                {4096L, 0L, 0L, 0L, 0L},
                {fullSize, 0L, 0L, 0L, 0L},
                {fullSize, 2L, 0L, 0L, 0L},
                {fullSize, 0L, 2L, 0L, 0L},
        };

        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            for (boolean isCovering : new boolean[]{false, true}) {
                for (int i = 0; i < layouts.length; i++) {
                    final long[] layout = layouts[i];
                    final String tbl = (isCovering ? "tcov_" : "tplain_") + i;
                    execute("CREATE TABLE " + tbl + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:00:00.000000Z', 1), ('2022-02-24T00:10:00.000000Z', 2), ('2022-02-25T00:00:00.000000Z', 3)");
                    if (isCovering) {
                        execute("ALTER TABLE " + tbl + " ADD COLUMN sym_top SYMBOL");
                        execute("ALTER TABLE " + tbl + " ALTER COLUMN sym_top ADD INDEX TYPE POSTING INCLUDE (v)");
                    } else {
                        execute("ALTER TABLE " + tbl + " ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
                    }
                    execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");

                    final TableToken token = engine.verifyTableName(tbl);
                    assertEquals(2, countPartitionsForDay(token, day24));
                    final long colNameTxn = getColumnNameTxn(token, day24, "sym_top");
                    final long partNameTxn = getPartitionNameTxn(token, day24);

                    final boolean isCheckHardLink = !isCovering && i == 2;
                    try (Path dir = partitionPath(token, day24, partNameTxn);
                         Path hardLink = new Path()) {
                        final int dLen = dir.size();
                        if (layout[0] == 0L) {
                            assertTrue(ff.touch(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_top", colNameTxn)));
                        } else {
                            writeRawKeyFile(ff, dir.trimTo(dLen), "sym_top", colNameTxn, layout[0], layout[1], layout[2], layout[3], layout[4]);
                        }
                        if (isCheckHardLink) {
                            hardLink.of(dir.trimTo(dLen)).concat("sym_top.pk.sibling");
                            assertEquals(0, ff.hardLink(PostingIndexUtils.keyFileName(dir.trimTo(dLen), "sym_top", colNameTxn), hardLink.$()));
                        }

                        try (TableWriter writer = getWriter(token)) {
                            writer.squashPartitions();
                            assertFalse(writer.isDistressed());
                        }
                        assertEquals(1, countPartitionsForDay(token, day24));
                        if (isCheckHardLink) {
                            assertFalse("hard-linked sibling must not be mutated in place",
                                    PostingIndexUtils.hasInitialisedKeyFileHeader(ff, hardLink.$()));
                        }
                    }

                    final var q = assertQuery("SELECT ts, v, sym_top FROM " + tbl + " WHERE sym_top = 'S1'")
                            .noLeakCheck()
                            .timestamp("ts");
                    if (isCovering) {
                        q.noRandomAccess().expectSize();
                    }
                    q.returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:05:00.000000Z\t5\tS1
                            """);
                    assertQuery("SELECT count() FROM " + tbl + " WHERE sym_top IS NULL")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    3
                                    """);
                }
            }
        });
    }

    @Test
    public void testInPlaceSquashRecoversPartialInitKeyFileWalServerDefaults() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 10);

        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            // 1. Explicit ALTER TABLE ... SQUASH PARTITIONS over 0-byte and zero-filled .pk.
            for (long pkSize : new long[]{0L, PostingIndexUtils.KEY_FILE_RESERVED}) {
                final String tbl = pkSize == 0L ? "tw_zero" : "tw_filled";
                execute("CREATE TABLE " + tbl + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:00:00.000000Z', 1), ('2022-02-24T00:10:00.000000Z', 2), ('2022-02-25T00:00:00.000000Z', 3)");
                drainWalQueue();
                execute("ALTER TABLE " + tbl + " ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
                drainWalQueue();
                execute("INSERT INTO " + tbl + " VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");
                drainWalQueue();

                final TableToken token = engine.verifyTableName(tbl);
                assertEquals(2, countPartitionsForDay(token, day24));
                final long colNameTxn = getColumnNameTxn(token, day24, "sym_top");
                try (Path p = partitionPath(token, day24, getPartitionNameTxn(token, day24))) {
                    if (pkSize == 0L) {
                        assertTrue(ff.touch(PostingIndexUtils.keyFileName(p, "sym_top", colNameTxn)));
                    } else {
                        writeRawKeyFile(ff, p, "sym_top", colNameTxn, pkSize, 0L, 0L, 0L, 0L);
                    }
                }

                execute("ALTER TABLE " + tbl + " SQUASH PARTITIONS");
                drainWalQueue();
                final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
                assertFalse("WAL table must not suspend: " + tracker.getErrorMessage(), tracker.isSuspended());
                assertEquals(1, countPartitionsForDay(token, day24));

                assertQuery("SELECT ts, v, sym_top FROM " + tbl + " WHERE sym_top = 'S1'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tv\tsym_top
                                2022-02-24T00:05:00.000000Z\t5\tS1
                                """);
            }
        });

        // 2. Automatic squash in housekeep() during WAL apply.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 1);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            execute("CREATE TABLE tw_auto (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO tw_auto VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            drainWalQueue();
            execute("ALTER TABLE tw_auto ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("tw_auto");
            final long colNameTxn = getColumnNameTxn(token, day24, "sym_top");
            try (Path p = partitionPath(token, day24, getPartitionNameTxn(token, day24))) {
                assertTrue(ff.touch(PostingIndexUtils.keyFileName(p, "sym_top", colNameTxn)));
            }

            execute("INSERT INTO tw_auto VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S1')");
            drainWalQueue();
            execute("INSERT INTO tw_auto VALUES ('2022-02-25T00:01:00.000000Z', 6, 'S2')");
            drainWalQueue();

            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            assertFalse("WAL table must not suspend: " + tracker.getErrorMessage(), tracker.isSuspended());
            assertEquals(1, countPartitionsForDay(token, day24));
            assertQuery("SELECT ts, v, sym_top FROM tw_auto WHERE sym_top = 'S1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:05:00.000000Z\t5\tS1
                            """);
            assertQuery("SELECT ts, v, sym_top FROM tw_auto WHERE sym_top = 'S2'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-25T00:01:00.000000Z\t6\tS2
                            """);
        });
    }

    @Test
    public void testLastPartitionAndParquetTailSquashRecoverPartialInitKeyFile() throws Exception {
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            // 1. lastPartitionSquashed with populated pre-existing POSTING + BITMAP columns and data rows in sym_top.
            execute("CREATE TABLE tl_data (ts TIMESTAMP, sym_old SYMBOL INDEX TYPE POSTING, sym_bmp SYMBOL INDEX TYPE BITMAP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO tl_data VALUES
                    ('2022-02-24T00:00:00.000000Z', 'O1', 'B1'),
                    ('2022-02-24T00:10:00.000000Z', 'O2', 'B2')
                    """);
            execute("INSERT INTO tl_data VALUES ('2022-02-24T00:05:00.000000Z', 'O3', 'B3')");
            execute("ALTER TABLE tl_data ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO tl_data VALUES ('2022-02-24T00:15:00.000000Z', 'O4', 'B4', 'S1')");

            final TableToken tlData = engine.verifyTableName("tl_data");
            assertEquals(2, countPartitionsForDay(tlData, day24));
            final long dataColTxn = getColumnNameTxn(tlData, day24, "sym_top");
            try (Path p = partitionPath(tlData, day24, getPartitionNameTxn(tlData, day24))) {
                assertTrue(ff.touch(PostingIndexUtils.keyFileName(p, "sym_top", dataColTxn)));
            }
            execute("ALTER TABLE tl_data SQUASH PARTITIONS");
            assertEquals(1, countPartitionsForDay(tlData, day24));
            assertQuery("SELECT ts, sym_old, sym_bmp, sym_top FROM tl_data WHERE sym_top = 'S1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym_old\tsym_bmp\tsym_top
                            2022-02-24T00:15:00.000000Z\tO4\tB4\tS1
                            """);
            assertQuery("SELECT ts, sym_old FROM tl_data WHERE sym_old = 'O1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym_old
                            2022-02-24T00:00:00.000000Z\tO1
                            """);

            // 2. lastPartitionSquashed with all-column-top-NULL source (columnTop == rowCount; reseal skips column).
            execute("CREATE TABLE tl_null (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO tl_null VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2)
                    """);
            execute("INSERT INTO tl_null VALUES ('2022-02-24T00:05:00.000000Z', 3)");
            execute("ALTER TABLE tl_null ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");

            final TableToken tlNull = engine.verifyTableName("tl_null");
            assertEquals(2, countPartitionsForDay(tlNull, day24));
            final long nullColTxn = getColumnNameTxn(tlNull, day24, "sym_top");
            try (Path p = partitionPath(tlNull, day24, getPartitionNameTxn(tlNull, day24))) {
                assertTrue(ff.touch(PostingIndexUtils.keyFileName(p, "sym_top", nullColTxn)));
            }
            execute("ALTER TABLE tl_null SQUASH PARTITIONS");
            assertEquals(1, countPartitionsForDay(tlNull, day24));
            execute("INSERT INTO tl_null VALUES ('2022-02-24T00:20:00.000000Z', 4, 'S2')");
            assertQuery("SELECT ts, v, sym_top FROM tl_null WHERE sym_top = 'S2'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:20:00.000000Z\t4\tS2
                            """);

            // 3. WAL table with a Parquet last partition (SET FORMAT PARQUET, nosync, merge-append off)
            //    squashing an older split native day with a 0-byte .pk.
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        });
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");

            execute("CREATE TABLE tl_open (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO tl_open VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:10:00.000000Z', 2)
                    """);
            drainWalQueue();
            execute("ALTER TABLE tl_open SET FORMAT PARQUET");
            drainWalQueue();
            execute("INSERT INTO tl_open VALUES ('2022-02-25T00:00:00.000000Z', 4)");
            drainWalQueue();
            execute("ALTER TABLE tl_open ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            drainWalQueue();
            execute("INSERT INTO tl_open VALUES ('2022-02-24T00:05:00.000000Z', 5, 'S3')");
            drainWalQueue();

            final TableToken tlOpen = engine.verifyTableName("tl_open");
            assertEquals(2, countPartitionsForDay(tlOpen, day24));
            final long openColTxn = getColumnNameTxn(tlOpen, day24, "sym_top");
            try (Path p = partitionPath(tlOpen, day24, getPartitionNameTxn(tlOpen, day24))) {
                assertTrue(ff.touch(PostingIndexUtils.keyFileName(p, "sym_top", openColTxn)));
            }
            execute("ALTER TABLE tl_open SQUASH PARTITIONS");
            drainWalQueue();
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(tlOpen);
            assertFalse("WAL table must not suspend: " + tracker.getErrorMessage(), tracker.isSuspended());
            assertEquals(1, countPartitionsForDay(tlOpen, day24));
            assertQuery("SELECT ts, v, sym_top FROM tl_open WHERE sym_top = 'S3'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T00:05:00.000000Z\t5\tS3
                            """);
        });
    }

    @Test
    public void testOpenOrInitConsumesCurrentTableTxnWithoutLeaking() throws Exception {
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long colTxn = 1L;
            final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long day25 = MicrosFormatUtils.parseTimestamp("2022-02-25T00:00:00.000000Z");

            try (Path liveDir = new Path().of(configuration.getDbRoot()).concat("txn_leak_live");
                 Path freshDir = new Path().of(configuration.getDbRoot()).concat("txn_leak_fresh");
                 Path missingDir = new Path().of(configuration.getDbRoot()).concat("txn_leak_missing")) {
                TableUtils.createDirsOrFail(ff, liveDir, configuration.getMkDirMode());
                TableUtils.createDirsOrFail(ff, freshDir, configuration.getMkDirMode());
                TableUtils.createDirsOrFail(ff, missingDir, configuration.getMkDirMode());
                final int liveLen = liveDir.size();
                final int freshLen = freshDir.size();
                final int missingLen = missingDir.size();

                try (PostingIndexWriter seed = new PostingIndexWriter(configuration)) {
                    seed.openOrInit(liveDir.trimTo(liveLen), "sym", colTxn, day24, -1L);
                    seed.setNextTxnAtSeal(10L);
                    seed.add(0, 7L);
                    seed.setMaxValue(7L);
                    seed.commitDense();
                }

                // 1. isEffectiveInit == true must consume currentTableTxn instead of leaking it to the next of().
                try (PostingIndexWriter reused = new PostingIndexWriter(configuration)) {
                    reused.setCurrentTableTxn(2L);
                    reused.openOrInit(freshDir.trimTo(freshLen), "sym", colTxn, day25, -1L);
                    assertEquals(-1L, reused.getMaxValue());

                    // Reopen liveDir without calling setCurrentTableTxn: entry at txnAtSeal=10 must survive.
                    reused.of(liveDir.trimTo(liveLen), "sym", colTxn, day24, -1L);
                    assertEquals(7L, reused.getMaxValue());

                    // 2. A failed of() before runRecoveryWalkIfRequested must also clear currentTableTxn.
                    reused.setCurrentTableTxn(2L);
                    try {
                        reused.of(missingDir.trimTo(missingLen), "sym", colTxn, day25, -1L);
                        fail("expected index does not exist");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "index does not exist");
                    }

                    reused.of(liveDir.trimTo(liveLen), "sym", colTxn, day24, -1L);
                    assertEquals(7L, reused.getMaxValue());
                }

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, liveDir.trimTo(liveLen), "sym", colTxn, -1L, 0L)) {
                    assertCursorRows(reader, 0, 7L, 7L);
                }
            }
        });
    }

    @Test
    public void testParquetO3FreshPartitionInlineSealPurgesSupersededValueFile() throws Exception {
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 1);
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");

        assertMemoryLeak(() -> {
            final boolean prevCounters = PostingIndexWriter.COVERING_COUNTERS_ENABLED;
            PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
            try (
                    PostingSealPurgeJob sealPurgeJob = new PostingSealPurgeJob(engine);
                    ColumnPurgeJob colPurgeJob = new ColumnPurgeJob(engine)
            ) {
                execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("ALTER TABLE t SET FORMAT PARQUET");
                execute("INSERT INTO t VALUES ('2022-02-25T00:00:00.000000Z', 9999, 'B')");
                drainWalQueue();

                final TableToken token = engine.verifyTableName("t");
                final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long autoSealBefore = PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get();

                // O3 insert into a brand-new historical partition hits writeFreshParquetPartition -> updateParquetIndexes.
                execute("""
                        INSERT INTO t
                        SELECT timestamp_sequence('2022-02-24T00:00:00.000000Z', 1_000_000L) AS ts,
                               x::INT AS v,
                               'A'::SYMBOL AS sym
                        FROM long_sequence(1_100)
                        """);
                drainWalQueue();

                assertEquals(1L, PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get() - autoSealBefore);

                final long partTxn = getPartitionNameTxn(token, day24);
                final long colTxn = getColumnNameTxn(token, day24, "sym");
                final long committedTxn = getTableTxn(token);
                assertAllChainEntriesAtTxn(token, day24, partTxn, "sym", colTxn, committedTxn, 3);

                advanceWalEpochForPurge("2022-02-25T00:00:01.000000Z");
                drainParquetPurges(sealPurgeJob, colPurgeJob);

                final long headSeal = readHeadSealTxn(token, day24, partTxn, "sym", colTxn);
                assertEquals(2L, headSeal);
                assertEquals(
                        List.of(expectedPostingValueFileName("sym", colTxn, headSeal)),
                        listPostingValueFiles(token, day24, partTxn, "sym")
                );
                assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1100\n");
            } finally {
                PostingIndexWriter.COVERING_COUNTERS_ENABLED = prevCounters;
            }
        });
    }

    @Test
    public void testParquetO3InPlaceInlineSealPurgesSupersededValueFile() throws Exception {
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 1);
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "0.95");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, String.valueOf(64L << 20));

        assertMemoryLeak(() -> {
            final boolean prevCounters = PostingIndexWriter.COVERING_COUNTERS_ENABLED;
            PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
            try (
                    PostingSealPurgeJob sealPurgeJob = new PostingSealPurgeJob(engine);
                    ColumnPurgeJob colPurgeJob = new ColumnPurgeJob(engine)
            ) {
                execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO t
                        SELECT timestamp_sequence('2022-02-24T00:00:00.000000Z', 1_000_000L) AS ts,
                               x::INT AS v,
                               'A'::SYMBOL AS sym
                        FROM long_sequence(1_100)
                        """);
                execute("INSERT INTO t VALUES ('2022-02-25T00:00:00.000000Z', 9999, 'B')");
                drainWalQueue();
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2022-02-24'");
                drainWalQueue();

                final TableToken token = engine.verifyTableName("t");
                final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long partTxnBefore = getPartitionNameTxn(token, day24);
                final long colTxnBefore = getColumnNameTxn(token, day24, "sym");
                final long inPlaceBefore = O3ParquetCounters.getInPlaceCount();
                final long autoSealBefore = PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get();

                execute("INSERT INTO t VALUES ('2022-02-24T00:00:00.500000Z', 10_001, 'A')");
                drainWalQueue();

                assertEquals(inPlaceBefore + 1, O3ParquetCounters.getInPlaceCount());
                assertEquals(1L, PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get() - autoSealBefore);

                final long partTxn = getPartitionNameTxn(token, day24);
                final long colTxn = getColumnNameTxn(token, day24, "sym");
                assertEquals(partTxnBefore, partTxn);
                assertNotEquals(colTxnBefore, colTxn);
                final long committedTxn = getTableTxn(token);
                assertAllChainEntriesAtTxn(token, day24, partTxn, "sym", colTxn, committedTxn, 3);

                advanceWalEpochForPurge("2022-02-25T00:00:01.000000Z");
                drainParquetPurges(sealPurgeJob, colPurgeJob);

                final long headSeal = readHeadSealTxn(token, day24, partTxn, "sym", colTxn);
                assertEquals(2L, headSeal);
                assertEquals(
                        List.of(expectedPostingValueFileName("sym", colTxn, headSeal)),
                        listPostingValueFiles(token, day24, partTxn, "sym")
                );
                assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1101\n");
            } finally {
                PostingIndexWriter.COVERING_COUNTERS_ENABLED = prevCounters;
            }
        });
    }

    @Test
    public void testParquetO3RewriteCoveringInlineSealPurgesSupersededValueFiles() throws Exception {
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 1);

        assertMemoryLeak(() -> {
            final boolean prevCounters = PostingIndexWriter.COVERING_COUNTERS_ENABLED;
            PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
            try (
                    PostingSealPurgeJob sealPurgeJob = new PostingSealPurgeJob(engine);
                    ColumnPurgeJob colPurgeJob = new ColumnPurgeJob(engine)
            ) {
                execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym SYMBOL INDEX TYPE POSTING INCLUDE (v)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t
                        SELECT timestamp_sequence('2022-02-24T00:00:00.000000Z', 1_000_000L) AS ts,
                               x::INT AS v,
                               'A'::SYMBOL AS sym
                        FROM long_sequence(1_100)
                        """);
                execute("INSERT INTO t VALUES ('2022-02-25T00:00:00.000000Z', 9999, 'B')");
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2022-02-24'");

                final TableToken token = engine.verifyTableName("t");
                final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long rewriteBefore = O3ParquetCounters.getRewriteCount();
                final long autoSealBefore = PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get();

                execute("INSERT INTO t VALUES ('2022-02-24T00:00:00.500000Z', 10_001, 'A')");

                assertEquals(rewriteBefore + 1, O3ParquetCounters.getRewriteCount());
                // Worker updateParquetIndexes and pre-commit resealParquetCoveringForPartition each cross MAX_GEN_COUNT.
                assertTrue(PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get() - autoSealBefore >= 2L);

                final long partTxn = getPartitionNameTxn(token, day24);
                final long colTxn = getColumnNameTxn(token, day24, "sym");
                final long committedTxn = getTableTxn(token);
                assertAllChainEntriesAtTxn(token, day24, partTxn, "sym", colTxn, committedTxn, 3);

                engine.releaseInactive();
                drainParquetPurges(sealPurgeJob, colPurgeJob);

                final long headSeal = readHeadSealTxn(token, day24, partTxn, "sym", colTxn);
                assertEquals(
                        List.of(expectedPostingValueFileName("sym", colTxn, headSeal)),
                        listPostingValueFiles(token, day24, partTxn, "sym")
                );
                // 1_100 * 1_101 / 2 + 10_001 = 605_550 + 10_001 = 615_551
                assertQuery("SELECT count(), sum(v) FROM t WHERE sym = 'A'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                1101\t615551
                                """);
            } finally {
                PostingIndexWriter.COVERING_COUNTERS_ENABLED = prevCounters;
            }
        });
    }

    @Test
    public void testParquetO3RewriteMultipleInlineSealsPurgeSupersededValueFiles() throws Exception {
        assertParquetO3RewriteInlineSeal(false, 2_200, 2L);
    }

    @Test
    public void testParquetO3RewriteSingleInlineSealPurgesSupersededValueFile() throws Exception {
        assertParquetO3RewriteInlineSeal(false, 1_100, 1L);
    }

    @Test
    public void testParquetO3WalRewriteSingleInlineSealPurgesSupersededValueFile() throws Exception {
        assertParquetO3RewriteInlineSeal(true, 1_100, 1L);
    }

    private static String expectedPostingValueFileName(String colName, long colNameTxn, long sealTxn) {
        return colNameTxn == TableUtils.COLUMN_NAME_TXN_NONE
                ? colName + ".pv." + sealTxn
                : colName + ".pv." + colNameTxn + "." + sealTxn;
    }

    private static void assertCursorRows(IndexReader indexReader, int indexKey, long maxRowId, long... expectedRowIds) {
        final LongList actual = new LongList();
        try (RowCursor cursor = indexReader.getCursor(indexKey, 0, maxRowId)) {
            while (cursor.hasNext()) {
                actual.add(cursor.next());
            }
        }
        assertEquals("row count mismatch for key " + indexKey, expectedRowIds.length, actual.size());
        for (int i = 0; i < expectedRowIds.length; i++) {
            assertEquals("rowId[" + i + "] mismatch", expectedRowIds[i], actual.getQuick(i));
        }
    }

    private static void assertPinnedReaderRows(TableReader reader, String columnName, String symValue, long[] expectedRowIds) {
        final int colIdx = reader.getMetadata().getColumnIndex(columnName);
        final int key = reader.getSymbolMapReader(colIdx).keyOf(symValue);
        assertTrue("symbol '" + symValue + "' must exist in pinned reader", key != SymbolTable.VALUE_NOT_FOUND);
        final long partRowCount = reader.openPartition(0);
        final IndexReader indexReader = reader.getIndexReader(0, colIdx, IndexReader.DIR_FORWARD);
        assertCursorRows(indexReader, TableUtils.toIndexKey(key), partRowCount - 1, expectedRowIds);
    }

    private static void assertSameFile(boolean expectedSame, java.nio.file.Path first, java.nio.file.Path second) throws IOException {
        assertEquals(expectedSame, java.nio.file.Files.isSameFile(first, second));
    }

    private static void readChainSnapshot(
            FilesFacade ff,
            LPSZ keyFile,
            PostingIndexChainHeader.Snapshot headerOut,
            LongList sealTxnsOut,
            LongList txnAtSealsOut
    ) {
        final long fileSize = ff.length(keyFile);
        assertTrue("key file must hold header pages, got " + fileSize, fileSize >= PostingIndexUtils.KEY_FILE_RESERVED);
        try (MemoryCMR pk = Vm.getCMRInstance(ff, keyFile, fileSize, MemoryTag.MMAP_DEFAULT)) {
            assertTrue("posting chain header must be readable", PostingIndexChainHeader.readUnderSeqlock(pk, headerOut));
            sealTxnsOut.clear();
            if (txnAtSealsOut != null) {
                txnAtSealsOut.clear();
            }
            final PostingIndexChainEntry.Snapshot entry = new PostingIndexChainEntry.Snapshot();
            long offset = headerOut.headEntryOffset;
            long visited = 0;
            while (offset != PostingIndexUtils.V2_NO_HEAD) {
                assertTrue("posting chain exceeds declared entryCount", visited++ < headerOut.entryCount);
                PostingIndexChainEntry.read(pk, offset, entry);
                sealTxnsOut.add(entry.sealTxn);
                if (txnAtSealsOut != null) {
                    txnAtSealsOut.add(entry.txnAtSeal);
                }
                offset = entry.prevEntryOffset;
            }
            assertEquals("walked chain length must match header entryCount", headerOut.entryCount, visited);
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

                    // scheduleStagedOrphanPurge skips queueing an orphan purge when mremap closes keyMem.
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

    private void assertSquashFailsDistressed(TableToken token, String expectedMessage) {
        try (TableWriter writer = getWriter(token)) {
            try {
                writer.squashPartitions();
                fail("expected squash failure containing: " + expectedMessage);
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), expectedMessage);
                assertTrue("writer must be distressed on squash failure", writer.isDistressed());
            }
        }
    }

    private int countPartitionsForDay(TableToken token, long dayTs) {
        int count = 0;
        try (TableReader reader = engine.getReader(token)) {
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                final long pts = reader.getPartitionTimestampByIndex(i);
                if (pts >= dayTs && pts < dayTs + 86_400_000_000L) {
                    count++;
                }
            }
        }
        return count;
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

    private void seedPostingChain(
            Path dir,
            String colName,
            long colNameTxn,
            long partTs,
            long partNameTxn,
            boolean isInit,
            long txnAtSeal,
            int symKey,
            long rowId,
            boolean isSealed
    ) {
        try (PostingIndexWriter writer = new PostingIndexWriter(configuration, IndexType.POSTING)) {
            writer.of(dir, colName, colNameTxn, isInit);
            writer.setPartitionContext(partTs, partNameTxn, null);
            writer.setNextTxnAtSeal(txnAtSeal);
            writer.add(TableUtils.toIndexKey(symKey), rowId);
            writer.setMaxValue(rowId);
            writer.commit();
            if (isSealed) {
                writer.seal();
            }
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

    private static void writeRawKeyFile(
            FilesFacade ff,
            Path dir,
            CharSequence name,
            long colTxn,
            long size,
            long seqStartA,
            long seqEndA,
            long seqStartB,
            long seqEndB
    ) {
        final int dLen = dir.size();
        try {
            final LPSZ pk = PostingIndexUtils.keyFileName(dir, name, colTxn);
            TableUtils.removeExistingOrFail(ff, pk);
            final long fd = TableUtils.openFileRWOrFail(ff, pk, CairoConfiguration.O_NONE);
            try {
                assertTrue(ff.allocate(fd, size));
            } finally {
                ff.close(fd);
            }
            if (size >= PostingIndexUtils.KEY_FILE_RESERVED) {
                try (MemoryCMARW mem = Vm.getCMARWInstance(ff, pk, size, size, MemoryTag.MMAP_INDEX_WRITER, CairoConfiguration.O_NONE)) {
                    mem.putLong(PostingIndexUtils.PAGE_A_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_SEQUENCE_START, seqStartA);
                    mem.putLong(PostingIndexUtils.PAGE_A_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_SEQUENCE_END, seqEndA);
                    mem.putLong(PostingIndexUtils.PAGE_B_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_SEQUENCE_START, seqStartB);
                    mem.putLong(PostingIndexUtils.PAGE_B_OFFSET + PostingIndexUtils.V2_HEADER_OFFSET_SEQUENCE_END, seqEndB);
                    mem.jumpTo(size);
                }
            }
        } finally {
            dir.trimTo(dLen);
        }
    }

    private void assertFirstPkOpenFaultRecoversNonWal(boolean isMmapFault) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        final AtomicBoolean isArmed = new AtomicBoolean(false);
        final AtomicBoolean isFaultFired = new AtomicBoolean(false);
        final AtomicBoolean isExpectedCaller = new AtomicBoolean(false);
        final ConcurrentHashMap<Long, Boolean> pkFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (!isMmapFault && pkFds.containsKey(fd) && isArmed.compareAndSet(true, false)) {
                    isFaultFired.set(true);
                    isExpectedCaller.set(currentStackContains("PostingIndexWriter.openFromO3Context"));
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public boolean close(long fd) {
                pkFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isMmapFault && pkFds.containsKey(fd) && isArmed.compareAndSet(true, false)) {
                    isFaultFired.set(true);
                    isExpectedCaller.set(currentStackContains("PostingIndexWriter.openFromO3Context"));
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (fd >= 0 && name != null
                        && Utf8s.containsAscii(name, DAY_DIR)
                        && Utf8s.containsAscii(name, "sym_top.pk")) {
                    pkFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }
        };

        assertMemoryLeak(faultFf, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:10.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");

            final TableToken token = engine.verifyTableName("t");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colTxn = getColumnNameTxn(token, dayTs, "sym_top");

            isArmed.set(true);
            try {
                execute("INSERT INTO t VALUES ('2022-02-24T01:00:00.000000Z', 42, 'X')");
                fail("expected injected fault on first .pk open");
            } catch (CairoException expected) {
                // O3 wraps the worker exception as bulk update failure.
            } finally {
                isArmed.set(false);
            }
            assertTrue("fault must fire", isFaultFired.get());
            assertTrue("fault must hit openFromO3Context", isExpectedCaller.get());

            // Layer 1 removes the uninitialised .pk immediately on failure.
            try (Path dir = partitionPath(token, dayTs, -1L)) {
                assertFalse(faultFf.exists(PostingIndexUtils.keyFileName(dir, "sym_top", colTxn)));
            }

            engine.releaseAllWriters();
            execute("INSERT INTO t VALUES ('2022-02-24T01:00:00.000000Z', 42, 'X')");
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'X'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T01:00:00.000000Z\t42\tX
                            """);
            execute("DROP TABLE t");
        });
    }

    private void assertFirstPkOpenFaultRecoversWal(
            boolean isMergeAppend,
            boolean isMmapFault,
            boolean isCovering,
            String o3Ts,
            String expectedFrame
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, isMergeAppend ? "true" : "false");
        final AtomicBoolean isArmed = new AtomicBoolean(false);
        final AtomicBoolean isFaultFired = new AtomicBoolean(false);
        final AtomicBoolean isExpectedCaller = new AtomicBoolean(false);
        final ConcurrentHashMap<Long, Boolean> pkFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (!isMmapFault && pkFds.containsKey(fd) && isArmed.compareAndSet(true, false)) {
                    isFaultFired.set(true);
                    isExpectedCaller.set(currentStackContains(expectedFrame));
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public boolean close(long fd) {
                pkFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isMmapFault && pkFds.containsKey(fd) && isArmed.compareAndSet(true, false)) {
                    isFaultFired.set(true);
                    isExpectedCaller.set(currentStackContains(expectedFrame));
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (fd >= 0 && name != null
                        && Utf8s.containsAscii(name, DAY_DIR)
                        && Utf8s.containsAscii(name, "sym_top.pk")) {
                    pkFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }
        };

        assertMemoryLeak(faultFf, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:10.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            drainWalQueue();
            if (isCovering) {
                execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL");
                execute("ALTER TABLE t ALTER COLUMN sym_top ADD INDEX TYPE POSTING INCLUDE (v)");
            } else {
                execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            }
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colTxn = getColumnNameTxn(token, dayTs, "sym_top");

            execute("INSERT INTO t VALUES ('" + o3Ts + "', 42, 'X')");
            isArmed.set(true);
            try {
                drainWalQueue();
            } finally {
                isArmed.set(false);
            }
            assertTrue("fault must fire", isFaultFired.get());
            assertTrue("fault must hit " + expectedFrame, isExpectedCaller.get());
            assertTrue("table must suspend after injected fault", engine.getTableSequencerAPI().isSuspended(token));

            // Layer 1 removes the uninitialised .pk immediately on failure.
            try (Path dir = partitionPath(token, dayTs, -1L)) {
                assertFalse(faultFf.exists(PostingIndexUtils.keyFileName(dir, "sym_top", colTxn)));
            }

            engine.releaseAllWriters();
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            assertFalse("first retry must unsuspend WAL table", engine.getTableSequencerAPI().isSuspended(token));

            final var q = assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'X'")
                    .noLeakCheck()
                    .timestamp("ts");
            if (isCovering) {
                q.noRandomAccess().expectSize();
            }
            q.returns("ts\tv\tsym_top\n" + o3Ts + "\t42\tX\n");
            execute("DROP TABLE t");
            drainWalQueue();
        });
    }

    private void assertFirstPkOpenLeftoverRecoversWhenCleanupFails(
            boolean isMergeAppend,
            boolean isMmapFault,
            boolean isThrowOnRemove
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, isMergeAppend ? "true" : "false");
        final AtomicBoolean isArmed = new AtomicBoolean(false);
        final AtomicBoolean isBlockRemove = new AtomicBoolean(false);
        final AtomicBoolean isFaultFired = new AtomicBoolean(false);
        final ConcurrentHashMap<Long, Boolean> pkFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (!isMmapFault && pkFds.containsKey(fd) && isArmed.compareAndSet(true, false)) {
                    isFaultFired.set(true);
                    isBlockRemove.set(true);
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public boolean close(long fd) {
                pkFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isMmapFault && pkFds.containsKey(fd) && isArmed.compareAndSet(true, false)) {
                    isFaultFired.set(true);
                    isBlockRemove.set(true);
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (fd >= 0 && name != null
                        && Utf8s.containsAscii(name, DAY_DIR)
                        && Utf8s.containsAscii(name, "sym_top.pk")) {
                    pkFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (isBlockRemove.get() && name != null
                        && Utf8s.containsAscii(name, DAY_DIR)
                        && Utf8s.containsAscii(name, "sym_top.pk")) {
                    if (isThrowOnRemove) {
                        throw new RuntimeException("injected removeQuiet failure");
                    }
                    return false;
                }
                return super.removeQuiet(name);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2022-02-24T00:00:00.000000Z', 1),
                    ('2022-02-24T00:00:10.000000Z', 2),
                    ('2022-02-25T00:00:00.000000Z', 3)
                    """);
            drainWalQueue();
            execute("ALTER TABLE t ADD COLUMN sym_top SYMBOL INDEX TYPE POSTING");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final long dayTs = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
            final long colTxn = getColumnNameTxn(token, dayTs, "sym_top");

            execute("INSERT INTO t VALUES ('2022-02-24T01:00:00.000000Z', 42, 'X')");
            isArmed.set(true);
            try {
                drainWalQueue();
            } finally {
                isArmed.set(false);
                isBlockRemove.set(false);
            }
            assertTrue("fault must fire", isFaultFired.get());
            assertTrue("table must suspend after fault", engine.getTableSequencerAPI().isSuspended(token));

            // Confirm the uninitialised .pk really stayed on disk so Layer 2 handles recovery.
            try (Path dir = partitionPath(token, dayTs, -1L)) {
                final LPSZ pk = PostingIndexUtils.keyFileName(dir, "sym_top", colTxn);
                assertTrue("leftover .pk must remain when removeQuiet failed", faultFf.exists(pk));
                if (isMmapFault) {
                    assertTrue(faultFf.length(pk) >= PostingIndexUtils.KEY_FILE_RESERVED);
                } else {
                    assertEquals(0L, faultFf.length(pk));
                }
                assertFalse(PostingIndexUtils.hasInitialisedKeyFileHeader(faultFf, pk));
            }

            engine.releaseAllWriters();
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            assertFalse("Layer 2 must recover leftover .pk on first RESUME WAL", engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT ts, v, sym_top FROM t WHERE sym_top = 'X'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv\tsym_top
                            2022-02-24T01:00:00.000000Z\t42\tX
                            """);
            execute("DROP TABLE t");
            drainWalQueue();
        });
    }

    private void advanceWalEpochForPurge(String ts) throws Exception {
        // Two idle writer closes advance the adaptive durable epoch past the preceding commit.
        engine.releaseInactive();
        execute("INSERT INTO t VALUES ('" + ts + "', 9998, 'B')");
        drainWalQueue();
        engine.releaseInactive();
    }

    private void assertAllChainEntriesAtTxn(
            TableToken token,
            long partitionTs,
            long partitionNameTxn,
            String colName,
            long colNameTxn,
            long expectedTxnAtSeal,
            int expectedEntryCount
    ) {
        final PostingIndexChainHeader.Snapshot header = new PostingIndexChainHeader.Snapshot();
        final LongList sealTxns = new LongList();
        final LongList txnAtSeals = new LongList();
        try (Path dir = partitionPath(token, partitionTs, partitionNameTxn)) {
            readChainSnapshot(
                    configuration.getFilesFacade(),
                    PostingIndexUtils.keyFileName(dir, colName, colNameTxn),
                    header,
                    sealTxns,
                    txnAtSeals
            );
        }
        assertEquals(expectedEntryCount, sealTxns.size());
        for (int i = 0, n = txnAtSeals.size(); i < n; i++) {
            assertEquals("chain entry sealTxn=" + sealTxns.getQuick(i), expectedTxnAtSeal, txnAtSeals.getQuick(i));
        }
    }

    private void assertParquetO3RewriteInlineSeal(boolean isWal, int baseRows, long expectedAutoSeals) throws Exception {
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 1);
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, "false");

        assertMemoryLeak(() -> {
            final boolean prevCounters = PostingIndexWriter.COVERING_COUNTERS_ENABLED;
            PostingIndexWriter.COVERING_COUNTERS_ENABLED = true;
            try (
                    PostingSealPurgeJob sealPurgeJob = new PostingSealPurgeJob(engine);
                    ColumnPurgeJob colPurgeJob = new ColumnPurgeJob(engine)
            ) {
                execute("CREATE TABLE t (ts TIMESTAMP, v INT, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY "
                        + (isWal ? "WAL" : "BYPASS WAL"));
                execute("INSERT INTO t "
                        + "SELECT timestamp_sequence('2022-02-24T00:00:00.000000Z', 1_000_000L) AS ts, "
                        + "x::INT AS v, 'A'::SYMBOL AS sym FROM long_sequence(" + baseRows + ")");
                execute("INSERT INTO t VALUES ('2022-02-25T00:00:00.000000Z', 9999, 'B')");
                if (isWal) {
                    drainWalQueue();
                }
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2022-02-24'");
                if (isWal) {
                    drainWalQueue();
                }

                final TableToken token = engine.verifyTableName("t");
                final long day24 = MicrosFormatUtils.parseTimestamp("2022-02-24T00:00:00.000000Z");
                final long rewriteBefore = O3ParquetCounters.getRewriteCount();
                final long autoSealBefore = PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get();

                execute("INSERT INTO t VALUES ('2022-02-24T00:00:00.500000Z', 10_001, 'A')");
                if (isWal) {
                    drainWalQueue();
                }

                assertEquals(rewriteBefore + 1, O3ParquetCounters.getRewriteCount());
                assertEquals(expectedAutoSeals, PostingIndexWriter.COVERING_AUTOSEAL_COUNT.get() - autoSealBefore);

                final long partTxn = getPartitionNameTxn(token, day24);
                final long colTxn = getColumnNameTxn(token, day24, "sym");
                final long committedTxn = getTableTxn(token);
                final int expectedEntries = (int) expectedAutoSeals + 2;
                assertAllChainEntriesAtTxn(token, day24, partTxn, "sym", colTxn, committedTxn, expectedEntries);

                if (isWal) {
                    advanceWalEpochForPurge("2022-02-25T00:00:01.000000Z");
                } else {
                    engine.releaseInactive();
                }
                drainParquetPurges(sealPurgeJob, colPurgeJob);

                final long headSeal = readHeadSealTxn(token, day24, partTxn, "sym", colTxn);
                assertEquals(expectedAutoSeals + 1L, headSeal);
                assertEquals(
                        List.of(expectedPostingValueFileName("sym", colTxn, headSeal)),
                        listPostingValueFiles(token, day24, partTxn, "sym")
                );
                assertQuery("SELECT count() FROM t WHERE sym = 'A'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + (baseRows + 1) + "\n");
            } finally {
                PostingIndexWriter.COVERING_COUNTERS_ENABLED = prevCounters;
            }
        });
    }

    private void drainParquetPurges(PostingSealPurgeJob sealPurgeJob, ColumnPurgeJob colPurgeJob) {
        for (int i = 0; i < 6; i++) {
            setCurrentMicros(currentMicros + 10_000_000L * purgeTick++);
            int guard = 0;
            while ((colPurgeJob.run() | sealPurgeJob.run()) && guard++ < 64) {
                // drain queued and retried purge tasks
            }
        }
    }

    private long getTableTxn(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            return reader.getTxn();
        }
    }

    private List<String> listPostingValueFiles(TableToken token, long partitionTs, long partitionNameTxn, String colName) throws IOException {
        final String prefix = colName + ".pv.";
        try (Path dir = partitionPath(token, partitionTs, partitionNameTxn)) {
            final List<String> names = new ArrayList<>();
            try (Stream<java.nio.file.Path> stream = java.nio.file.Files.list(java.nio.file.Path.of(dir.toString()))) {
                stream.forEach(entry -> {
                    final String name = entry.getFileName().toString();
                    if (name.startsWith(prefix)) {
                        names.add(name);
                    }
                });
            }
            Collections.sort(names);
            return names;
        }
    }

    private long readHeadSealTxn(TableToken token, long partitionTs, long partitionNameTxn, String colName, long colNameTxn) {
        try (Path dir = partitionPath(token, partitionTs, partitionNameTxn)) {
            return PostingIndexUtils.readSealTxnFromKeyFile(
                    configuration.getFilesFacade(),
                    PostingIndexUtils.keyFileName(dir, colName, colNameTxn)
            );
        }
    }

    private void assertOpenOrInitRecoversAndIndexes(Path dir, int dLen, CharSequence name, long colTxn) {
        try (PostingIndexWriter writer = new PostingIndexWriter(configuration)) {
            writer.openOrInit(dir.trimTo(dLen), name, colTxn);
            writer.setNextTxnAtSeal(1L);
            writer.add(TableUtils.toIndexKey(0), 2L);
            writer.setMaxValue(2L);
            writer.commit();
        }
        assertEquals(
                0L,
                PostingIndexUtils.readSealTxnFromKeyFile(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.keyFileName(dir.trimTo(dLen), name, colTxn)
                )
        );
    }
}
