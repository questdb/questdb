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

package io.questdb.test.cairo.composite;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnTopRecorder;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.frm.file.CompositeFrameCache;
import io.questdb.cairo.frm.file.ContiguousFileFixFrameColumn;
import io.questdb.cairo.frm.file.ContiguousFileVarFrameColumn;
import io.questdb.cairo.frm.file.FrameImpl;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/**
 * Verifies that cached merge-append partition frames amortize file extensions geometrically across
 * consecutive commits, avoid per-commit fstat/open/mmap overhead on ts.d and column files, fall back
 * to exact-size allocation on ENOSPC, and trim preallocated tail space on rollover, eviction, and close.
 */
public class CompositePreallocationTest extends AbstractCairoTest {
    private static final String ARRAY_20 = "ARRAY[1.0,2.0,3.0,4.0,5.0,6.0,7.0,8.0,9.0,10.0,11.0,12.0,13.0,14.0,15.0,16.0,17.0,18.0,19.0,20.0]";
    private static final long ARRAY_20_BYTES = 21L * Double.BYTES;

    @Test
    public void testCachedNoopFirstCommitThenPreallocatedAppendWithDroppedColumn() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01T10");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, drop_me INT, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, drop_me INT, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            ff.setTableDir(engine.verifyTableName("t").getDirName());

            final String first = "SELECT dateadd('u', x::int, '2026-01-01T10:00:00'::TIMESTAMP), 1000 + x, x::INT, " + ARRAY_20 + " FROM long_sequence(40)";
            execute("INSERT INTO t " + first);
            execute("INSERT INTO ref " + first);
            drainWalQueue();

            // Drop a column so DeletedFrameColumn sits in keptColumns while frames cache and preallocate.
            execute("ALTER TABLE t DROP COLUMN drop_me");
            execute("ALTER TABLE ref DROP COLUMN drop_me");
            drainWalQueue();

            // First commit into the cache is a 100% identical dedup no-op: leaves keptColumns empty at certify().
            final String replay = "SELECT dateadd('u', x::int, '2026-01-01T10:00:00'::TIMESTAMP), 1000 + x, " + ARRAY_20 + " FROM long_sequence(40)";
            execute("INSERT INTO t " + replay);
            drainWalQueue();

            // Next commits reuse the certified cache entry with maxPreallocSize > 0 and lazily open columns on demand.
            ff.arm();
            for (int i = 1; i <= 40; i++) {
                insertArrayBatch("2026-01-01T10:" + String.format("%02d", i) + ":00", 10 + i, 40);
                drainWalQueue();
            }
            ff.disarm();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            Assert.assertTrue("expected geometric preallocation after no-op cache fill: " + ff.report(),
                    ff.allocationsFor("a.d") <= 4);
            Assert.assertEquals("ts.d should not reopen on cached plain appends: " + ff.report(), 0, ff.tsOpenRo.get());

            engine.releaseAllWriters();
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testReplaceRangeEndingMidPartitionLazilyMapsTimestampColumn() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            ff.setTableDir(token.getDirName());

            // Create partition and populate cache with plain bounds [02:00, 04:00].
            execute("INSERT INTO t SELECT timestamp_sequence('2026-01-01T02:00:00', 60_000_000L), x FROM long_sequence(60)");
            drainWalQueue();
            execute("INSERT INTO t SELECT timestamp_sequence('2026-01-01T03:00:00', 60_000_000L), 1000 + x FROM long_sequence(60)");
            drainWalQueue();

            // Replace-range starts BEFORE piece tsLo (01:00 < 02:00) and ends MID-piece (02:30): low edge needs no cut,
            // high edge must lazily open and map ts.d to split the piece cleanly.
            final long lo = MicrosTimestampDriver.floor("2026-01-01T01:00:00.000000Z");
            final long hi = MicrosTimestampDriver.floor("2026-01-01T02:30:00.000000Z");
            ff.arm();
            try (WalWriter ww = engine.getWalWriter(token)) {
                final TableWriter.Row row = ww.newRow(MicrosTimestampDriver.floor("2026-01-01T02:15:00.000000Z"));
                row.putLong(1, 999_999L);
                row.append();
                ww.commitWithParams(lo, hi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalQueue();
            ff.disarm();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertTrue("high-edge replace cut should lazily open ts.d", ff.tsOpenRo.get() >= 1);
            Assert.assertTrue("high-edge replace cut should lazily map ts.d", ff.tsMmap.get() >= 1);
            assertQuery("SELECT count() c, min(v) mn, max(v) mx FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\n91\t31\t999999\n");
        });
    }

    @Test
    public void testRolloverWithUncachedWriterAndStaleEntrySafety() throws Exception {
        assertMemoryLeak(() -> {
            // Exercise evictCompositeFrames when frame cache is disabled (cacheSize == 0).
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "0");
            engine.resetFrameFactory();

            execute("CREATE TABLE t0 (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t0 SELECT timestamp_sequence('2026-01-01T00:00:00', 60_000_000L), x FROM long_sequence(200)");
            drainWalQueue();
            execute("INSERT INTO t0 SELECT timestamp_sequence('2026-01-01T01:00:30', 60_000_000L), 1000 + x FROM long_sequence(20)");
            drainWalQueue();
            execute("ALTER TABLE t0 SQUASH PARTITIONS");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t0")));
            assertQuery("SELECT count() c, min(v) mn, max(v) mx FROM t0")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\n220\t1\t1020\n");
            execute("DROP TABLE t0");
            drainWalQueue();
        });
    }

    @Test
    public void testCacheVictimEvictionAndAlterTrimCachedSlots() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "1");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");

            // Create two partitions first.
            insertArrayBatch("2026-01-01T10:00:00", 1, 40);
            insertArrayBatch("2026-01-01T11:00:00", 2, 40);
            drainWalQueue();

            // Grow hour 10 strictly in order so its cached frame preallocates ahead of usedBytes.
            for (int i = 0; i < 40; i++) {
                insertArrayBatch("2026-01-01T10:" + String.format("%02d", 1 + i / 2) + ":" + String.format("%02d", (i % 2) * 30), 10 + i, 40);
                drainWalQueue();
            }
            final long hour10LiveDataBytes = 41L * 40 * ARRAY_20_BYTES;
            final TableToken token = engine.verifyTableName("t");
            final long activeLen = columnFileLength(token, 0, "a.d");
            Assert.assertTrue("expected geometric preallocation while cached [len=" + activeLen + ", live=" + hour10LiveDataBytes + ']',
                    activeLen > Files.ceilPageSize(hour10LiveDataBytes));

            // Writing hour 11 evicts hour 10 from the 1-slot cache inside acquire(), trimming its certified tail.
            insertArrayBatch("2026-01-01T11:05:00", 100, 40);
            drainWalQueue();
            Assert.assertEquals("certified victim was not trimmed on eviction",
                    Files.ceilPageSize(hour10LiveDataBytes), columnFileLength(token, 0, "a.d"));

            // Now grow hour 11 until a.d holds preallocated slack across 4 KiB, 16 KiB, and 64 KiB OS page sizes,
            // then ALTER TABLE ADD COLUMN: addColumn() evicts and trims the cached frame immediately.
            int h11Batches = 2; // 1 initial batch + 1 fresh-open batch above
            long hour11PreAlterLiveDataBytes = h11Batches * 40L * ARRAY_20_BYTES;
            for (int i = 0; i < 60 && (i < 30 || columnFileLength(token, 1, "a.d") <= Files.ceilPageSize(hour11PreAlterLiveDataBytes)); i++) {
                insertArrayBatch("2026-01-01T11:" + String.format("%02d", 6 + i / 2) + ":" + String.format("%02d", (i % 2) * 30), 200 + i, 40);
                drainWalQueue();
                h11Batches++;
                hour11PreAlterLiveDataBytes = h11Batches * 40L * ARRAY_20_BYTES;
            }
            Assert.assertTrue("expected preallocated slack on hour 11 before ALTER",
                    columnFileLength(token, 1, "a.d") > Files.ceilPageSize(hour11PreAlterLiveDataBytes));

            execute("ALTER TABLE t ADD COLUMN extra INT");
            execute("ALTER TABLE ref ADD COLUMN extra INT");
            drainWalQueue();
            Assert.assertEquals("hour 11 a.d was not trimmed on ALTER TABLE ADD COLUMN",
                    Files.ceilPageSize(hour11PreAlterLiveDataBytes), columnFileLength(token, 1, "a.d"));

            // Appending into hour 11 opens a fresh frame at exact size and continues cleanly.
            execute("INSERT INTO t SELECT dateadd('u', x::int, '2026-01-01T11:40:00'::TIMESTAMP), 500_000 + x, " + ARRAY_20 + ", x::INT FROM long_sequence(40)");
            execute("INSERT INTO ref SELECT dateadd('u', x::int, '2026-01-01T11:40:00'::TIMESTAMP), 500_000 + x, " + ARRAY_20 + ", x::INT FROM long_sequence(40)");
            drainWalQueue();
            Assert.assertEquals("hour 11 a.d grew slack after post-ALTER first commit",
                    Files.ceilPageSize((h11Batches + 1L) * 40 * ARRAY_20_BYTES), columnFileLength(token, 1, "a.d"));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testCachedPlainBoundsSupportEpochZeroAndOutOfOrderCut() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("1970-01-01");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "8K");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 16);
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, v)");
            execute("CREATE TABLE ref (ts TIMESTAMP, v LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            ff.setTableDir(engine.verifyTableName("t").getDirName());

            // Warm up starting at epoch 0 (tsLo == 0L, verifying boolean flag rather than 0 sentinel): 1st creates partition, 2nd populates cache.
            for (int i = 0; i < 3; i++) {
                final String sql = "SELECT dateadd('s', (x - 1)::int, '1970-01-01T0" + i + ":00:00'::TIMESTAMP), " + (i * 1000) + " + x, " + ARRAY_20 + " FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }

            // Consecutive in-order commits must not open or map ts.d.
            ff.arm();
            for (int i = 0; i < 10; i++) {
                final String sql = "SELECT dateadd('s', x::int, '1970-01-01T0" + (3 + i / 2) + ":" + String.format("%02d", (i % 2) * 20) + ":00'::TIMESTAMP), "
                        + ((10 + i) * 1000) + " + x, " + ARRAY_20 + " FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            ff.disarm();

            Assert.assertEquals("ts.d opened RO during cached plain in-order commits", 0, ff.tsOpenRo.get());
            Assert.assertEquals("ts.d mapped during cached plain in-order commits", 0, ff.tsMmap.get());
            Assert.assertEquals("fstat called on cached column files", 0, ff.lengthCalls.get());

            // Out-of-order batch landing inside the partition must lazily open/map ts.d for cuts and turn composite.
            final String ooo = "SELECT dateadd('s', x::int, '1970-01-01T01:30:00'::TIMESTAMP), 900_000 + x, " + ARRAY_20 + " FROM long_sequence(40)";
            execute("INSERT INTO t " + ooo);
            execute("INSERT INTO ref " + ooo);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));

            // Subsequent tail append onto the now-composite partition needs no ts.d map either (pieces already carry bounds).
            ff.arm();
            final String tail = "SELECT dateadd('s', x::int, '1970-01-01T20:00:00'::TIMESTAMP), 950_000 + x, " + ARRAY_20 + " FROM long_sequence(40)";
            execute("INSERT INTO t " + tail);
            execute("INSERT INTO ref " + tail);
            drainWalQueue();
            ff.disarm();
            Assert.assertEquals("ts.d opened RO during composite tail append with no cuts", 0, ff.tsOpenRo.get());
            Assert.assertEquals("ts.d mapped during composite tail append with no cuts", 0, ff.tsMmap.get());

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testInOrderDedupSmallCommitsWithMixedIoAmortizeAllocationsAndAvoidTsReopen() throws Exception {
        assertInOrderDedupSmallCommits(true);
    }

    @Test
    public void testInOrderDedupSmallCommitsWithMmapIoAmortizeAllocationsAndMremap() throws Exception {
        assertInOrderDedupSmallCommits(false);
    }

    @Test
    public void testInOrderNonDedupSmallCommitsAmortizeAllocations() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01T10");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "4M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, s STRING, v VARCHAR, a DOUBLE[], sym SYMBOL, d DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, s STRING, v VARCHAR, a DOUBLE[], sym SYMBOL, d DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            ff.setTableDir(engine.verifyTableName("t").getDirName());

            // Warm up: create partition and warm cache.
            for (int i = 0; i < 5; i++) {
                final String select = nonDedupSelect(i);
                execute("INSERT INTO t " + select);
                execute("INSERT INTO ref " + select);
                drainWalQueue();
            }

            ff.arm();
            final int commits = 80;
            for (int i = 0; i < commits; i++) {
                final String select = nonDedupSelect(100 + i);
                execute("INSERT INTO t " + select);
                execute("INSERT INTO ref " + select);
                drainWalQueue();
            }
            ff.disarm();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
            Assert.assertTrue("too many fallocate calls on non-DEDUP in-order commits: " + ff.report(),
                    ff.allocateCalls.get() <= 24);
            Assert.assertEquals("unexpected fstat on cached non-DEDUP column files: " + ff.report(),
                    0, ff.lengthCalls.get());
            Assert.assertEquals("unexpected ts.d openRO: " + ff.report(), 0, ff.tsOpenRo.get());
            Assert.assertEquals("unexpected ts.d mmap: " + ff.report(), 0, ff.tsMmap.get());

            engine.releaseAllWriters();
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testIndexedTablesPreallocateAvoidReopenAndTrimOnRollover() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01T10");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "1");
            engine.resetFrameFactory();

            for (String indexClause : new String[]{"BITMAP", "POSTING", "POSTING INCLUDE (seq, a)"}) {
                final String ddl = " (ts TIMESTAMP, seq LONG, sym SYMBOL INDEX TYPE " + indexClause + ", a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR";
                execute("CREATE TABLE t" + ddl + " WAL");
                execute("CREATE TABLE ref" + ddl + " BYPASS WAL");
                final TableToken token = engine.verifyTableName("t");
                ff.setTableDir(token.getDirName());

                // Warm up: commit 0 creates the partition, commit 1 populates the cache, commit 2 activates preallocation.
                for (int i = 0; i < 3; i++) {
                    final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:0" + i + ":00'::TIMESTAMP), "
                            + (i * 1000L) + " + x, 'sym' || ((x + " + i + ") % 7), " + ARRAY_20 + " FROM long_sequence(40)";
                    execute("INSERT INTO t " + sql);
                    execute("INSERT INTO ref " + sql);
                    drainWalQueue();
                }

                // 36 consecutive commits cross the default 16-gen posting seal threshold twice while staying cached.
                ff.arm();
                for (int i = 0; i < 36; i++) {
                    final int minute = 4 + (i / 2);
                    final int second = (i % 2) * 30;
                    final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d:%02d", minute, second)
                            + "'::TIMESTAMP), " + ((10 + i) * 1000L) + " + x, 'sym' || ((x + " + i + ") % 7), " + ARRAY_20 + " FROM long_sequence(40)";
                    execute("INSERT INTO t " + sql);
                    execute("INSERT INTO ref " + sql);
                    drainWalQueue();
                }
                ff.disarm();

                Assert.assertFalse("table suspended for " + indexClause, engine.getTableSequencerAPI().isSuspended(token));
                if (!indexClause.contains("INCLUDE")) {
                    Assert.assertEquals("ts.d reopened on cached indexed appends (" + indexClause + "): " + ff.report(), 0, ff.tsOpenRo.get());
                } else {
                    // Covering POSTING auto-includes the designated timestamp column and maps ts.d RO to copy covered values;
                    // every mapping must be released before return so Windows trims never fail.
                    Assert.assertEquals("ts.d RO mapping leaked (" + indexClause + "): " + ff.report(), ff.tsMmap.get(), ff.tsMunmap.get());
                }
                Assert.assertEquals("index key file reopened on cached appends (" + indexClause + "): " + ff.report(), 0, ff.indexKeyOpenRw.get());
                Assert.assertTrue("expected geometric preallocation on a.d (" + indexClause + "): " + ff.report(),
                        ff.allocationsFor("a.d") <= 4);

                // Roll over to hour 11 to evict hour 10 from the 1-slot cache and verify Windows-safe trim of all columns.
                final String nextHour = "SELECT dateadd('u', x::int, '2026-01-01T11:00:00'::TIMESTAMP), 900_000 + x, 'sym' || (x % 7), " + ARRAY_20 + " FROM long_sequence(40)";
                execute("INSERT INTO t " + nextHour);
                execute("INSERT INTO ref " + nextHour);
                drainWalQueue();
                final String nextHour2 = "SELECT dateadd('u', x::int, '2026-01-01T11:01:00'::TIMESTAMP), 910_000 + x, 'sym' || (x % 7), " + ARRAY_20 + " FROM long_sequence(40)";
                execute("INSERT INTO t " + nextHour2);
                execute("INSERT INTO ref " + nextHour2);
                drainWalQueue();

                Assert.assertFalse("table suspended on rollover for " + indexClause, engine.getTableSequencerAPI().isSuspended(token));
                assertPartitionHasNoExcessSlack(token, 0);

                engine.releaseAllWriters();
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
                for (int k = 0; k < 7; k++) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "SELECT ts, seq, a FROM ref WHERE sym = 'sym" + k + "'",
                            "SELECT ts, seq, a FROM t WHERE sym = 'sym" + k + "'",
                            LOG
                    );
                }

                execute("DROP TABLE t");
                execute("DROP TABLE ref");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testPreallocatedCompositePartitionTailAppendsAndDedupMerges() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "8K");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 32);
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "2M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[], w VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[], w VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            ff.setTableDir(engine.verifyTableName("t").getDirName());

            // Initial data + backdated batch to make the day composite.
            final String base = "SELECT timestamp_sequence('2026-01-01T00:00:00', 60_000_000L), x, " + ARRAY_20 + ", ('base-value-long-' || x)::VARCHAR FROM long_sequence(600)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();
            final String ooo = "SELECT timestamp_sequence('2026-01-01T02:00:30', 1_000_000L), 100_000 + x, " + ARRAY_20 + ", ('ooo-value-long-' || x)::VARCHAR FROM long_sequence(40)";
            execute("INSERT INTO t " + ooo);
            execute("INSERT INTO ref " + ooo);
            drainWalQueue();

            // Add a column after data exists so column tops are exercised alongside preallocation.
            execute("ALTER TABLE t ADD COLUMN added LONG");
            execute("ALTER TABLE ref ADD COLUMN added LONG");
            drainWalQueue();

            // Warm cache after ALTER.
            for (int i = 0; i < 2; i++) {
                final String warm = "SELECT dateadd('u', x::int, '2026-01-01T11:0" + i + ":00'::TIMESTAMP), " + (200_000 + i * 1000)
                        + " + x, " + ARRAY_20 + ", ('warm-long-payload-' || x)::VARCHAR, x * 10 FROM long_sequence(40)";
                execute("INSERT INTO t " + warm);
                execute("INSERT INTO ref " + warm);
                drainWalQueue();
            }

            ff.arm();
            for (int i = 0; i < 40; i++) {
                final String tail = "SELECT dateadd('u', x::int, '2026-01-01T" + String.format("%02d:%02d", 12 + i / 6, (i % 6) * 10)
                        + ":00'::TIMESTAMP), " + (300_000 + i * 1000) + " + x, " + ARRAY_20
                        + ", ('tail-long-payload-' || x)::VARCHAR, x + " + i + " FROM long_sequence(40)";
                execute("INSERT INTO t " + tail);
                execute("INSERT INTO ref " + tail);
                drainWalQueue();
            }
            ff.disarm();

            final TableToken token = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertTrue("composite partition tail appends allocated too often: " + ff.report(),
                    ff.allocateCalls.get() <= 16);
            Assert.assertEquals("composite partition tail appends called fstat: " + ff.report(),
                    0, ff.lengthCalls.get());
            Assert.assertEquals("composite partition tail appends opened ts.d RO: " + ff.report(),
                    0, ff.tsOpenRo.get());

            engine.releaseAllWriters();
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testPreallocationCapsAtDataAppendPageSize() throws Exception {
        assertCapBehavior("256K", 256 * 1024L, 12);
        // When dataAppendPageSize equals OS page size, geometric preallocation degrades cleanly to exact page rounding.
        assertCapBehavior(String.valueOf(Files.PAGE_SIZE), Files.PAGE_SIZE, 120);
    }

    @Test
    public void testPreallocationTrimsOnPartitionRollover() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "2M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");

            final int commits = 50;
            for (int i = 0; i < commits; i++) {
                insertArrayBatch("2026-01-01T10:" + String.format("%02d", i) + ":00", i + 1, 40);
                drainWalQueue();
            }

            final TableToken token = engine.verifyTableName("t");
            final long liveRows = commits * 40L;
            final long liveDataBytes = liveRows * ARRAY_20_BYTES;
            final long liveAuxBytes = liveRows * 16L;
            final long liveFixedBytes = liveRows * Long.BYTES;

            // While hour 10 is active and cached, a.d holds preallocated tail space past liveDataBytes.
            final long lenBeforeRollover = columnFileLength(token, 0, "a.d");
            Assert.assertTrue("expected preallocated slack on active partition [len=" + lenBeforeRollover + ", live=" + liveDataBytes + ']',
                    lenBeforeRollover > Files.ceilPageSize(liveDataBytes));

            // Roll over to hour 11 WITHOUT closing the writer: certify() evicts and trims hour 10 immediately.
            insertArrayBatch("2026-01-01T11:00:00", commits + 1, 40);
            drainWalQueue();

            Assert.assertEquals("a.d was not trimmed on partition rollover",
                    Files.ceilPageSize(liveDataBytes), columnFileLength(token, 0, "a.d"));
            Assert.assertEquals("a.i was not trimmed on partition rollover",
                    Files.ceilPageSize(liveAuxBytes), columnFileLength(token, 0, "a.i"));
            Assert.assertEquals("seq.d was not trimmed on partition rollover",
                    Files.ceilPageSize(liveFixedBytes), columnFileLength(token, 0, "seq.d"));
            Assert.assertEquals("ts.d was not trimmed on partition rollover",
                    Files.ceilPageSize(liveFixedBytes), columnFileLength(token, 0, "ts.d"));

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testPreallocationWithConcurrentWorkersAndRefusedTrim() throws Exception {
        final WindowsMappedTruncateFacade ff = new WindowsMappedTruncateFacade();
        assertMemoryLeak(ff, () -> {
            final long minPreallocStep = Math.max(Files.PAGE_SIZE, 64 * 1024L);
            final long maxPreallocSize = Math.max(1024 * 1024L, 4L * minPreallocStep);
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, String.valueOf(maxPreallocSize));
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[], b DOUBLE[], x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[], b DOUBLE[], x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");

            final TableToken token = engine.verifyTableName("t");
            final WorkerPool pool = new TestWorkerPool(4, node1.getMetrics());
            WorkerPoolUtils.setupWriterJobs(pool, engine);
            pool.start(LOG);
            try {
                // Commit until a.d holds preallocated tail slack above its page-rounded live size so close
                // actually issues a truncate across 4 KiB, 16 KiB, and 64 KiB OS page sizes.
                int commits = 0;
                long liveDataBytes = 0;
                long activeLen = 0;
                while (commits < 41 || (commits < 100 && activeLen <= Files.ceilPageSize(liveDataBytes))) {
                    final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:"
                            + String.format("%02d:%02d", commits / 2, (commits % 2) * 30) + "'::TIMESTAMP), "
                            + ((commits + 1) * 1000L) + " + x, " + ARRAY_20 + ", " + ARRAY_20 + ", x::DOUBLE, x::DOUBLE FROM long_sequence(40)";
                    execute("INSERT INTO t " + sql);
                    execute("INSERT INTO ref " + sql);
                    drainWalQueue();
                    commits++;
                    liveDataBytes = commits * 40L * ARRAY_20_BYTES;
                    if (commits >= 41) {
                        activeLen = columnFileLength(token, 0, "a.d");
                    }
                }
                Assert.assertTrue(
                        "expected preallocated slack before writer close [commits=" + commits + ", len=" + activeLen + ", live=" + liveDataBytes + ']',
                        activeLen > Files.ceilPageSize(liveDataBytes)
                );

                // Hold a reader open while closing the writer so WindowsMappedTruncateFacade refuses the trim.
                try (TableReader reader = engine.getReader(token)) {
                    reader.openPartition(0);
                    engine.releaseAllWriters();
                }
                Assert.assertTrue("expected refused trim under mapped reader", ff.getRefusedTruncateCount() > 0);
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

                // Subsequent commits must reuse the untrimmed space cleanly.
                for (int i = commits; i < commits + 10; i++) {
                    final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:"
                            + String.format("%02d:%02d", i / 2, (i % 2) * 30) + "'::TIMESTAMP), "
                            + ((i + 1) * 1000L) + " + x, " + ARRAY_20 + ", " + ARRAY_20 + ", x::DOUBLE, x::DOUBLE FROM long_sequence(40)";
                    execute("INSERT INTO t " + sql);
                    execute("INSERT INTO ref " + sql);
                    drainWalQueue();
                }
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            } finally {
                pool.halt();
            }
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testSpeculativePreallocationEnospcFallsBackToExactSize() throws Exception {
        final long pageSize = Files.PAGE_SIZE;
        final long minPreallocStep = Math.max(pageSize, 64 * 1024L);
        final long maxPreallocSize = Math.max(2L * 1024 * 1024, 4L * minPreallocStep);
        final AtomicBoolean failSpeculative = new AtomicBoolean();
        final AtomicBoolean failAll = new AtomicBoolean();
        final AtomicInteger fixedRejections = new AtomicInteger();
        final AtomicInteger auxRejections = new AtomicInteger();
        final AtomicInteger dataRejections = new AtomicInteger();
        final ConcurrentHashMap<Long, String> partitionFds = new ConcurrentHashMap<>();
        final AtomicReference<String> partitionPathNeedle = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long allocatedSize, long size) {
                final String file = partitionFds.get(fd);
                if (file != null) {
                    if (failAll.get()) {
                        return false;
                    }
                    // Reject speculative growth past one preallocation step while allowing exact-size retries
                    // up to minPreallocStep across 4 KiB, 16 KiB, and 64 KiB OS page sizes.
                    if (failSpeculative.get() && size - allocatedSize > minPreallocStep) {
                        if ("a.i".equals(file)) {
                            auxRejections.incrementAndGet();
                        } else if ("a.d".equals(file)) {
                            dataRejections.incrementAndGet();
                        } else if ("ts.d".equals(file) || "seq.d".equals(file)) {
                            fixedRejections.incrementAndGet();
                        }
                        return false;
                    }
                }
                return super.allocate(fd, allocatedSize, size);
            }

            @Override
            public boolean close(long fd) {
                partitionFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                final String needle = partitionPathNeedle.get();
                if (fd > 0 && needle != null && Utf8s.containsAscii(name, needle)) {
                    final String path = Utf8s.stringFromUtf8Bytes(name);
                    partitionFds.put(fd, path.substring(path.lastIndexOf(Files.SEPARATOR) + 1));
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, String.valueOf(maxPreallocSize));
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");

            final TableToken token = engine.verifyTableName("t");
            partitionPathNeedle.set(Files.SEPARATOR + token.getDirName() + Files.SEPARATOR + "2026-01-01T10");

            // 4-element DOUBLE[] takes 40 B/row in a.d, 16 B/row in a.i, and 8 B/row in ts.d/seq.d.
            final long smallArrayBytes = 40L;
            final long fixedRowsPerPage = pageSize / Long.BYTES;
            final long fixedRowsPerStep = minPreallocStep / Long.BYTES;

            // Commit 1 creates the partition at exact page boundaries; commit 2 populates the cache at exact sizes.
            insertSmallArrayBatch("2026-01-01T10:00:00", 0L, fixedRowsPerPage);
            drainWalQueue();
            insertSmallArrayBatch("2026-01-01T10:01:00", 100_000L, fixedRowsPerPage);
            drainWalQueue();

            // Commit 3 pushes every cached file through its first minPreallocStep so preallocStep >= minPreallocStep;
            // commit 4 fills ts.d/seq.d and a.d to their allocation boundaries (leaving a.i with one step of headroom).
            insertSmallArrayBatch("2026-01-01T10:02:00", 200_000L, 1L);
            drainWalQueue();
            insertSmallArrayBatch("2026-01-01T10:03:00", 300_000L, fixedRowsPerStep - 1);
            drainWalQueue();

            // Each armed batch adds <= minPreallocStep bytes to every file (exact retry <= minPreallocStep), while
            // the doubled speculative step (>= 2 * minPreallocStep) triggers rejection and exact-size fallback on
            // fixed (ts.d/seq.d), aux (a.i), and data (a.d) files.
            final long batchRows = minPreallocStep / smallArrayBytes;
            failSpeculative.set(true);
            for (int i = 0; i < 3; i++) {
                insertSmallArrayBatch("2026-01-01T10:0" + (4 + i) + ":00", 400_000L + i * 10_000L, batchRows);
                drainWalQueue();
            }
            failSpeculative.set(false);

            Assert.assertFalse("speculative ENOSPC fallback should not suspend table", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertTrue("expected speculative fallback on fixed columns", fixedRejections.get() > 0);
            Assert.assertTrue("expected speculative fallback on aux column", auxRejections.get() > 0);
            Assert.assertTrue("expected speculative fallback on data column", dataRejections.get() > 0);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // When even exact allocation fails, the table suspends cleanly and RESUME WAL recovers.
            final long failAllRows = (minPreallocStep / ARRAY_20_BYTES) + 1;
            execute("INSERT INTO t SELECT dateadd('u', x::int, '2026-01-01T10:20:00'::TIMESTAMP), 900_000 + x, " + ARRAY_20 + " FROM long_sequence(" + failAllRows + ")");
            failAll.set(true);
            drainWalQueue();
            failAll.set(false);
            Assert.assertTrue("total ENOSPC must suspend table", engine.getTableSequencerAPI().isSuspended(token));

            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            Assert.assertFalse("RESUME WAL failed to recover", engine.getTableSequencerAPI().isSuspended(token));
            execute("INSERT INTO ref SELECT dateadd('u', x::int, '2026-01-01T10:20:00'::TIMESTAMP), 900_000 + x, " + ARRAY_20 + " FROM long_sequence(" + failAllRows + ")");
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testSpeculativePreallocationPartialEnospcReclaimsTailMixedIo() throws Exception {
        assertPartialEnospcReclaimsTail(true);
    }

    @Test
    public void testSpeculativePreallocationPartialEnospcReclaimsTailMmap() throws Exception {
        Assume.assumeFalse("Windows forbids truncating a mapped file and does not partially extend on ENOSPC", Os.isWindows());
        assertPartialEnospcReclaimsTail(false);
    }

    @Test
    public void testSpeculativePreallocationPartialEnospcDoesNotLeakAcrossCloseAndResume() throws Exception {
        final PartialEnospcFacade ff = new PartialEnospcFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, true);
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "16M");
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, true);
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken token = engine.verifyTableName("t");
            ff.setPathNeedle(Files.SEPARATOR + token.getDirName() + Files.SEPARATOR + "2026-01-01T10");

            final long pageSize = Files.PAGE_SIZE;
            final long minStep = Math.max(pageSize, 64 * 1024L);
            final String val512 = "a".repeat(512);
            final long rowsPerPage = pageSize / 512L;
            long totalRows = 0;

            // Commit 1 creates the partition; commit 2 populates the cache at exact page boundaries.
            insertVarcharBatch("2026-01-01T10:00:00", val512, rowsPerPage);
            drainWalQueue();
            totalRows += rowsPerPage;
            insertVarcharBatch("2026-01-01T10:05:00", val512, rowsPerPage);
            drainWalQueue();
            totalRows += rowsPerPage;

            // Grow v.d until its next speculative step exceeds pageSize + 64 KiB while ts.d and v.i stay in 1 page.
            long step = minStep;
            int minute = 10;
            while (step <= pageSize + 64 * 1024L) {
                final long fillRows = step / 512L;
                insertVarcharBatch("2026-01-01T10:" + String.format("%02d", minute) + ":00", val512, fillRows);
                drainWalQueue();
                totalRows += fillRows;
                minute += 5;
                step <<= 1;
            }

            final long vdBefore = columnFileLength(token, 0, "v.d");
            final long viBefore = columnFileLength(token, 0, "v.i");

            // Commit under tight free space: v.d needs 1 page exact and leaves 64 KiB for the next commit.
            final long spareBytes = 64 * 1024L;
            final long budget = pageSize + spareBytes;
            insertVarcharBatch("2026-01-01T10:25:00", val512, rowsPerPage);
            ff.arm(budget);
            drainWalQueue();
            totalRows += rowsPerPage;

            Assert.assertFalse("fallback commit should not suspend table", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(1, ff.getEnospcCount());
            Assert.assertEquals(1, ff.getTruncateCalls());
            Assert.assertEquals(spareBytes, ff.getFreeBytes());

            // Clean writer close must leave v.d at exact size with zero leaked tail.
            engine.releaseAllWriters();
            Assert.assertEquals(vdBefore + pageSize, columnFileLength(token, 0, "v.d"));
            Assert.assertEquals(spareBytes, ff.getFreeBytes());

            // Subsequent commit pushes v.i past its initial page using the reclaimed 64 KiB.
            final long viRowsToNextPage = (viBefore / 16L) - totalRows + 1;
            insertVarcharBatch("2026-01-01T10:30:00", "x", viRowsToNextPage);
            drainWalQueue();
            ff.disarm();

            Assert.assertFalse("subsequent commit should succeed with reclaimed space", engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testAllocateRangePartialEnospcRollsBackAndPreservesErrno() throws Exception {
        final PartialEnospcFacade ff = new PartialEnospcFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, true);
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "16M");
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, true);
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken token = engine.verifyTableName("t");
            ff.setPathNeedle(Files.SEPARATOR + token.getDirName() + Files.SEPARATOR + "2026-01-01T10");

            final long pageSize = Files.PAGE_SIZE;
            final long minStep = Math.max(pageSize, 64 * 1024L);
            final String val512 = "a".repeat(512);
            final long rowsPerPage = pageSize / 512L;

            // Populate cache at exact page boundaries; on 64 KiB pages warm preallocStep past 2 * pageSize.
            insertVarcharBatch("2026-01-01T10:00:00", val512, rowsPerPage);
            drainWalQueue();
            insertVarcharBatch("2026-01-01T10:02:00", val512, rowsPerPage);
            drainWalQueue();
            int minute = 4;
            long step = minStep;
            while (step <= 2 * pageSize) {
                insertVarcharBatch("2026-01-01T10:" + String.format("%02d", minute) + ":00", val512, step / 512L);
                drainWalQueue();
                minute += 2;
                step <<= 1;
            }

            // Case 1: speculative + exact both fail after partial allocation; rollback restores file size and budget.
            final long vdBeforeCase1 = columnFileLength(token, 0, "v.d");
            insertVarcharBatch("2026-01-01T10:12:00", val512, 2 * rowsPerPage);
            ff.arm(pageSize);
            drainWalQueue();

            Assert.assertTrue("total ENOSPC must suspend table", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals("partial allocation must roll back on total failure", vdBeforeCase1, columnFileLength(token, 0, "v.d"));
            Assert.assertEquals("reclaimed space must return to budget", pageSize, ff.getFreeBytes());
            Assert.assertEquals(1, ff.getTruncateCalls());

            ff.disarm();
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            Assert.assertFalse("RESUME WAL must recover after case 1", engine.getTableSequencerAPI().isSuspended(token));

            // Case 2: speculative + exact both fail with zero free space (no partial extension).
            minute = 14;
            if (minStep <= pageSize) {
                insertVarcharBatch("2026-01-01T10:" + minute + ":00", val512, minStep / 512L);
                drainWalQueue();
                minute += 2;
            }
            final long vdBeforeCase2 = columnFileLength(token, 0, "v.d");
            insertVarcharBatch("2026-01-01T10:" + minute + ":00", val512, rowsPerPage);
            ff.arm(0L);
            drainWalQueue();

            Assert.assertTrue("zero-space ENOSPC must suspend table", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(vdBeforeCase2, columnFileLength(token, 0, "v.d"));
            Assert.assertEquals(2, ff.getEnospcCount());
            Assert.assertEquals("no truncate needed when file was not extended", 0, ff.getTruncateCalls());

            ff.disarm();
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            Assert.assertFalse("RESUME WAL must recover after case 2", engine.getTableSequencerAPI().isSuspended(token));

            // Case 3: speculative partial ENOSPC where truncate() fails initially on both data (v.d) and aux (a.i);
            // exact retry succeeds, and pending partial trim reclaims the tail on close once truncate recovers.
            step = minStep;
            minute = 20;
            while (step <= 2 * pageSize) {
                insertVarcharBatch("2026-01-01T10:" + String.format("%02d", minute) + ":00", val512, step / 512L);
                drainWalQueue();
                minute += 5;
                step <<= 1;
            }
            final long vdBeforeCase3 = columnFileLength(token, 0, "v.d");
            insertVarcharBatch("2026-01-01T10:" + String.format("%02d", minute) + ":00", val512, rowsPerPage);
            ff.setFailTruncate(true);
            ff.arm(2 * pageSize);
            drainWalQueue();
            Assert.assertFalse("refused partial trim must still allow exact fallback", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(1, ff.getTruncateCalls());
            // While truncate failed in allocateRange(), the untrimmed partial tail remains on disk until trim recovers.
            Assert.assertEquals(vdBeforeCase3 + 2 * pageSize, columnFileLength(token, 0, "v.d"));
            // Once truncate recovers, clean writer close trims the pending partial tail down to exact size.
            ff.setFailTruncate(false);
            engine.releaseAllWriters();
            ff.disarm();
            Assert.assertEquals(vdBeforeCase3 + pageSize, columnFileLength(token, 0, "v.d"));
            Assert.assertEquals(pageSize, ff.getFreeBytes());

            // Second refused partial trim on v.d followed by partition rollover while truncate still fails:
            // exercises trimUnused() refusal inside trimUnusedReservation() on dataFd, then reopen-driven reclaim.
            ff.setFileSuffix(Files.SEPARATOR + "v.d");
            insertVarcharBatch("2026-01-01T10:36:00", val512, rowsPerPage);
            drainWalQueue();
            step = minStep;
            minute = 38;
            while (step <= 3 * pageSize) {
                insertVarcharBatch("2026-01-01T10:" + String.format("%02d", minute) + ":00", val512, step / 512L);
                drainWalQueue();
                minute += 2;
                step <<= 1;
            }
            final long vdBeforeCase3Roll = columnFileLength(token, 0, "v.d");
            insertVarcharBatch("2026-01-01T10:50:00", val512, rowsPerPage);
            ff.setFailTruncate(true);
            ff.arm(3 * pageSize);
            drainWalQueue();
            Assert.assertFalse("second refused v.d partial trim must allow exact fallback", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(vdBeforeCase3Roll + 3 * pageSize, columnFileLength(token, 0, "v.d"));
            insertVarcharBatch("2026-01-01T11:00:00", val512, rowsPerPage);
            drainWalQueue();
            Assert.assertEquals(vdBeforeCase3Roll + 3 * pageSize, columnFileLength(token, 0, "v.d"));
            ff.setFailTruncate(false);
            ff.disarm();
            ff.setFileSuffix(null);
            // Reopening hour 10 with a non-inlined VARCHAR write touches v.d, derives used bytes from committed rows,
            // and reclaims the remaining partial tail page on writer close.
            insertVarcharBatch("2026-01-01T10:55:00", "a".repeat(20), 1);
            drainWalQueue();
            engine.releaseAllWriters();
            Assert.assertEquals(vdBeforeCase3Roll + 2 * pageSize, columnFileLength(token, 0, "v.d"));

            // Also cover var aux (a.i) refused partial trim (direct close trim and rollover refusal) + total aux ENOSPC rollback.
            execute("CREATE TABLE t_aux (ts TIMESTAMP, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref_aux (ts TIMESTAMP, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken auxToken = engine.verifyTableName("t_aux");
            ff.setPathNeedle(Files.SEPARATOR + auxToken.getDirName() + Files.SEPARATOR + "2026-01-01T10");
            ff.setFileSuffix(Files.SEPARATOR + "a.i");
            final long auxRowsPerPage = pageSize / 16L;
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:00:00", auxRowsPerPage);
            drainWalQueue();
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:02:00", auxRowsPerPage);
            drainWalQueue();
            long auxStep = minStep;
            int auxMinute = 4;
            while (auxStep <= 2 * pageSize) {
                insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:" + String.format("%02d", auxMinute) + ":00", auxStep / 16L);
                drainWalQueue();
                auxMinute += 2;
                auxStep <<= 1;
            }
            // Refused partial trim on a.i: exact fallback succeeds, then writer close trims a.i once truncate recovers.
            final long aiBeforeRefuse1 = columnFileLength(auxToken, 0, "a.i");
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:20:00", auxRowsPerPage);
            ff.setFailTruncate(true);
            ff.arm(2 * pageSize);
            drainWalQueue();
            Assert.assertFalse("refused aux partial trim must allow exact fallback", engine.getTableSequencerAPI().isSuspended(auxToken));
            Assert.assertEquals(aiBeforeRefuse1 + 2 * pageSize, columnFileLength(auxToken, 0, "a.i"));
            ff.setFailTruncate(false);
            engine.releaseAllWriters();
            ff.disarm();
            Assert.assertEquals(aiBeforeRefuse1 + pageSize, columnFileLength(auxToken, 0, "a.i"));
            Assert.assertEquals(pageSize, ff.getFreeBytes());

            // Second refused partial trim on a.i followed by partition rollover while truncate still fails.
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:21:00", auxRowsPerPage);
            drainWalQueue();
            auxStep = minStep;
            auxMinute = 22;
            while (auxStep <= 2 * pageSize) {
                insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:" + String.format("%02d", auxMinute) + ":00", auxStep / 16L);
                drainWalQueue();
                auxMinute += 2;
                auxStep <<= 1;
            }
            final long aiBeforeRefuse2 = columnFileLength(auxToken, 0, "a.i");
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T10:40:00", auxRowsPerPage);
            ff.setFailTruncate(true);
            ff.arm(2 * pageSize);
            drainWalQueue();
            Assert.assertFalse("second refused aux partial trim must allow exact fallback", engine.getTableSequencerAPI().isSuspended(auxToken));
            Assert.assertEquals(aiBeforeRefuse2 + 2 * pageSize, columnFileLength(auxToken, 0, "a.i"));
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T11:00:00", auxRowsPerPage);
            drainWalQueue();
            Assert.assertEquals(aiBeforeRefuse2 + 2 * pageSize, columnFileLength(auxToken, 0, "a.i"));
            ff.setFailTruncate(false);
            engine.releaseAllWriters();
            ff.disarm();

            // Total aux ENOSPC failure on hour 11 rolls back partial a.i extension.
            ff.setPathNeedle(Files.SEPARATOR + auxToken.getDirName() + Files.SEPARATOR + "2026-01-01T11");
            ff.setFileSuffix(Files.SEPARATOR + "a.i");
            long hour11Rows = auxRowsPerPage;
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T11:05:00", auxRowsPerPage);
            drainWalQueue();
            hour11Rows += auxRowsPerPage;
            // Warm auxPreallocStep past 2 * pageSize so the failing commit hits speculative + exact ENOSPC on all page sizes.
            auxStep = minStep;
            auxMinute = 10;
            while (auxStep <= 2 * pageSize) {
                final long fillRows = auxStep / 16L;
                insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T11:" + String.format("%02d", auxMinute) + ":00", fillRows);
                drainWalQueue();
                hour11Rows += fillRows;
                auxMinute += 2;
                auxStep <<= 1;
            }
            final long aiBeforeFail = columnFileLength(auxToken, 1, "a.i");
            Assert.assertEquals(hour11Rows * 16L, aiBeforeFail);
            insertNullArrayBatch("t_aux", "ref_aux", "2026-01-01T11:30:00", 2 * auxRowsPerPage);
            ff.arm(pageSize);
            drainWalQueue();
            Assert.assertTrue("total aux ENOSPC must suspend table", engine.getTableSequencerAPI().isSuspended(auxToken));
            Assert.assertEquals("partial aux allocation must roll back", aiBeforeFail, columnFileLength(auxToken, 1, "a.i"));
            Assert.assertEquals(pageSize, ff.getFreeBytes());
            Assert.assertEquals(2, ff.getEnospcCount());
            Assert.assertEquals(1, ff.getTruncateCalls());
            ff.disarm();
            execute("ALTER TABLE t_aux RESUME WAL");
            drainWalQueue();
            Assert.assertFalse("RESUME WAL must recover aux table", engine.getTableSequencerAPI().isSuspended(auxToken));

            // Case 4: exact-only allocation (targetSize == exactSize) rolls back partial allocation on ENOSPC.
            engine.releaseAllWriters();
            ff.setFileSuffix(null);
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, String.valueOf(pageSize));
            execute("CREATE TABLE t_exact (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref_exact (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken exactToken = engine.verifyTableName("t_exact");
            ff.setPathNeedle(Files.SEPARATOR + exactToken.getDirName() + Files.SEPARATOR + "2026-01-01T10");

            insertVarcharBatch("t_exact", "ref_exact", "2026-01-01T10:00:00", val512, rowsPerPage);
            drainWalQueue();
            // Second commit populates the cache and page-aligns ts.d, v.i, and v.d.
            insertVarcharBatch("t_exact", "ref_exact", "2026-01-01T10:02:00", val512, rowsPerPage);
            drainWalQueue();

            final long exactBefore = columnFileLength(exactToken, 0, "v.d");
            insertVarcharBatch("t_exact", "ref_exact", "2026-01-01T10:05:00", val512, 2 * rowsPerPage);
            ff.arm(pageSize);
            drainWalQueue();

            Assert.assertTrue("exact-only ENOSPC must suspend table", engine.getTableSequencerAPI().isSuspended(exactToken));
            Assert.assertEquals("exact-only partial allocation must roll back", exactBefore, columnFileLength(exactToken, 0, "v.d"));
            Assert.assertEquals(pageSize, ff.getFreeBytes());
            Assert.assertEquals(1, ff.getEnospcCount());
            Assert.assertEquals(1, ff.getTruncateCalls());

            ff.disarm();
            execute("ALTER TABLE t_exact RESUME WAL");
            drainWalQueue();
            Assert.assertFalse("RESUME WAL must recover exact-only table", engine.getTableSequencerAPI().isSuspended(exactToken));

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref_aux", "t_aux", LOG);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref_exact", "t_exact", LOG);

            // Case 5: direct public ContiguousFileFixFrameColumn / ContiguousFileVarFrameColumn checks for errno preservation,
            // successful vs refused partial trim, fstat/length failure handling, and close-time pending-trim cleanup.
            try (Path colDir = new Path(); ContiguousFileFixFrameColumn col = new ContiguousFileFixFrameColumn(configuration)) {
                colDir.of(configuration.getDbRoot()).concat("errno_probe");
                ff.mkdirs(colDir.slash(), configuration.getMkDirMode());
                colDir.trimTo(colDir.size() - 1);
                ff.setPathNeedle(Files.SEPARATOR + "errno_probe" + Files.SEPARATOR);
                col.ofRW(colDir, "c", -1, ColumnType.LONG, 0, 0);
                Assert.assertFalse(col.hasUnusedReservation());
                final long rowsFor1Page = pageSize / Long.BYTES;
                col.setMaxPreallocSize(0);
                col.reserve(0, rowsFor1Page, 0, false);
                Assert.assertTrue(col.hasUnusedReservation());
                col.setMaxPreallocSize(Math.max(16L * 1024 * 1024, 8 * minStep));
                long curRows = warmFixColumnPrealloc(col, rowsFor1Page, pageSize, minStep);
                final long baselineLen = Files.length(col.getPrimaryFd());
                Assert.assertEquals(curRows * Long.BYTES, baselineLen);
                Assert.assertFalse(col.hasUnusedReservation());
                final long targetRows = curRows + (2 * pageSize) / Long.BYTES;

                // 5a: speculative ENOSPC + retry errno 0 with truncate clobbering errno=13 must still preserve initial ENOSPC.
                ff.setRetryErrnoOverride(0);
                ff.setTruncateErrnoOverride(13);
                ff.arm(pageSize);
                try {
                    col.reserve(curRows, targetRows, 0, false);
                    Assert.fail("expected CairoException on ENOSPC");
                } catch (CairoException e) {
                    Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                }
                Assert.assertEquals(baselineLen, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                // After rollback succeeded, pending trim sees fileLength == baselineLen and clears without truncating.
                Assert.assertTrue(col.hasUnusedReservation());
                col.trimUnusedReservation();
                Assert.assertFalse(col.hasUnusedReservation());
                Assert.assertEquals(1, ff.getTruncateCalls());

                // 5b: speculative ENOSPC + non-zero retry errno (EIO=5) with truncate clobbering errno=13 must surface retry errno 5.
                ff.setRetryErrnoOverride(5);
                ff.arm(pageSize);
                try {
                    col.reserve(curRows, targetRows, 0, false);
                    Assert.fail("expected CairoException on retry failure");
                } catch (CairoException e) {
                    Assert.assertEquals(5, e.getErrno());
                }
                Assert.assertEquals(baselineLen, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                ff.setRetryErrnoOverride(-1);

                // 5c: exact-only ENOSPC with truncate clobbering errno=13 must preserve original ENOSPC errno.
                col.setMaxPreallocSize(0);
                ff.arm(pageSize);
                try {
                    col.reserve(curRows, targetRows, 0, false);
                    Assert.fail("expected CairoException on exact-only ENOSPC");
                } catch (CairoException e) {
                    Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                }
                Assert.assertEquals(baselineLen, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                ff.setTruncateErrnoOverride(-1);

                // 5d: ff.length(fd) throwing CairoException inside trimPartialAllocation must not abort exact retry or mask ENOSPC.
                col.setMaxPreallocSize(Math.max(16L * 1024 * 1024, 8 * minStep));
                ff.setFailLength(true);
                ff.arm(pageSize);
                try {
                    col.reserve(curRows, targetRows, 0, false);
                    Assert.fail("expected CairoException on ENOSPC despite failing length()");
                } catch (CairoException e) {
                    Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                    TestUtils.assertContains(e.getFlyweightMessage(), "No space left");
                }
                // trimUnusedReservation() handles throwing ff.length(fd) gracefully and retains pending trim.
                Assert.assertTrue(col.hasUnusedReservation());
                col.trimUnusedReservation();
                Assert.assertTrue(col.hasUnusedReservation());
                ff.setFailLength(false);
                // Once length() recovers, trimUnusedReservation() rolls back the partial page left above baselineLen.
                col.trimUnusedReservation();
                Assert.assertEquals(baselineLen, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                Assert.assertFalse(col.hasUnusedReservation());

                // Speculative partial ENOSPC where ff.length(fd) throws during trimPartialAllocation(exactSize),
                // while exact retry succeeds: allocateRange() must return -exactSize so isPartialTrimPending triggers deferred trim.
                final long rowsAfter5d = curRows + rowsFor1Page;
                ff.setFailLength(true);
                ff.arm(2 * pageSize);
                col.reserve(curRows, rowsAfter5d, 0, false);
                col.appendNulls(curRows, rowsFor1Page, CommitMode.NOSYNC);
                Assert.assertEquals(baselineLen + 2 * pageSize, Files.length(col.getPrimaryFd()));
                Assert.assertTrue(col.hasUnusedReservation());
                col.trimUnusedReservation();
                Assert.assertTrue(col.hasUnusedReservation());
                ff.setFailLength(false);
                col.trimUnusedReservation();
                Assert.assertEquals(baselineLen + pageSize, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                Assert.assertFalse(col.hasUnusedReservation());
                curRows = rowsAfter5d;
                ff.disarm();

                // Speculative partial ENOSPC where trimPartialAllocation(exactSize) succeeds:
                // allocateRange() returns +exactSize so isPartialTrimPending stays false.
                curRows = warmFixColumnPrealloc(col, curRows, pageSize, minStep);
                final long baselineBeforeCleanFallback = Files.length(col.getPrimaryFd());
                ff.arm(2 * pageSize);
                col.reserve(curRows, curRows + rowsFor1Page, 0, false);
                col.appendNulls(curRows, rowsFor1Page, CommitMode.NOSYNC);
                Assert.assertEquals(baselineBeforeCleanFallback + pageSize, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                Assert.assertEquals(1, ff.getTruncateCalls());
                Assert.assertFalse("successful partial trim must not leave pending trim", col.hasUnusedReservation());
                curRows += rowsFor1Page;
                ff.disarm();

                // 5e: speculative partial ENOSPC with refused truncate sets pending trim, which succeeds on trimUnusedReservation().
                curRows = warmFixColumnPrealloc(col, curRows, pageSize, minStep);
                final long baselineBefore5e = Files.length(col.getPrimaryFd());
                Assert.assertEquals(curRows * Long.BYTES, baselineBefore5e);
                final long rowsAfter5e = curRows + rowsFor1Page;
                ff.setFailTruncate(true);
                ff.arm(2 * pageSize);
                col.reserve(curRows, rowsAfter5e, 0, false);
                col.appendNulls(curRows, rowsFor1Page, CommitMode.NOSYNC);
                Assert.assertEquals(baselineBefore5e + 2 * pageSize, Files.length(col.getPrimaryFd()));
                Assert.assertTrue(col.hasUnusedReservation());
                col.trimUnusedReservation();
                Assert.assertTrue(col.hasUnusedReservation());
                ff.setFailTruncate(false);
                col.trimUnusedReservation();
                Assert.assertEquals(baselineBefore5e + pageSize, Files.length(col.getPrimaryFd()));
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                Assert.assertFalse(col.hasUnusedReservation());
                // setTrimOnClose(true) + close() handles clean state (no pending trim) and closed fd check.
                col.setTrimOnClose(true);
                col.close();
                Assert.assertFalse(col.hasUnusedReservation());
                ff.disarm();

                // setTrimOnClose(true) + close() also trims a pending partial tail when allocatedBytes == usedBytes.
                col.ofRW(colDir, "c", -1, ColumnType.LONG, 0, 0);
                col.setMaxPreallocSize(0);
                ff.setFailTruncate(true);
                ff.arm(pageSize);
                try {
                    col.reserve(rowsAfter5e, rowsAfter5e + 2 * rowsFor1Page, 0, false);
                    Assert.fail("expected CairoException on ENOSPC before close");
                } catch (CairoException e) {
                    Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                }
                Assert.assertEquals(baselineBefore5e + 2 * pageSize, Files.length(col.getPrimaryFd()));
                ff.setFailTruncate(false);
                col.setTrimOnClose(true);
                col.close();
                final int colDirLen = colDir.size();
                Assert.assertEquals(baselineBefore5e + pageSize, Files.length(colDir.concat("c.d").$()));
                colDir.trimTo(colDirLen);
                Assert.assertEquals(pageSize, ff.getFreeBytes());
                ff.disarm();

                // Read-only column never reports unused reservation.
                col.ofRO(colDir, "c", -1, ColumnType.LONG, 0, 0, false);
                Assert.assertFalse(col.hasUnusedReservation());
                col.close();

                // 5f: direct ContiguousFileVarFrameColumn reservation, pending partial trim on close, and RO/closed guards.
                try (ContiguousFileVarFrameColumn varCol = new ContiguousFileVarFrameColumn(configuration)) {
                    varCol.ofRW(colDir, "vc", -1, ColumnType.VARCHAR, 0, 1);
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    varCol.setMaxPreallocSize(0);
                    varCol.reserve(0, auxRowsPerPage, 0, false);
                    Assert.assertTrue(varCol.hasUnusedReservation());
                    varCol.trimUnusedReservation();
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    varCol.reserve(0, auxRowsPerPage, 0, false);
                    varCol.appendNulls(0, auxRowsPerPage, CommitMode.NOSYNC);
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    varCol.reserve(0, auxRowsPerPage, pageSize, false);
                    Assert.assertTrue(varCol.hasUnusedReservation());
                    varCol.trimUnusedReservation();
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    varCol.trimUnusedReservation();
                    // Failed aux and data allocations set isAuxPartialTrimPending / isDataPartialTrimPending
                    // even when allocated == used, surfacing through hasUnusedReservation() and trimUnusedReservation().
                    ff.setFailTruncate(true);
                    ff.arm(pageSize);
                    try {
                        varCol.reserve(0, 3 * auxRowsPerPage, 0, false);
                        Assert.fail("expected CairoException on aux ENOSPC");
                    } catch (CairoException e) {
                        Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                    }
                    Assert.assertTrue(varCol.hasUnusedReservation());
                    ff.setFailTruncate(false);
                    varCol.trimUnusedReservation();
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    Assert.assertEquals(pageSize, ff.getFreeBytes());

                    ff.setFailTruncate(true);
                    ff.arm(pageSize);
                    try {
                        varCol.reserve(0, auxRowsPerPage, 2 * pageSize, false);
                        Assert.fail("expected CairoException on data ENOSPC");
                    } catch (CairoException e) {
                        Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                    }
                    Assert.assertTrue(varCol.hasUnusedReservation());
                    ff.setFailTruncate(false);
                    varCol.trimUnusedReservation();
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    Assert.assertEquals(pageSize, ff.getFreeBytes());

                    // Leave pending partial tails on BOTH vc.i (allocatedAux == usedAux == pageSize) and
                    // vc.d (allocatedData == usedData == 0), then rely on setTrimOnClose(true) + close() to reclaim both.
                    ff.setFailTruncate(true);
                    ff.arm(pageSize);
                    try {
                        varCol.reserve(0, 3 * auxRowsPerPage, 0, false);
                        Assert.fail("expected CairoException on aux ENOSPC before close");
                    } catch (CairoException e) {
                        Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                    }
                    ff.arm(pageSize);
                    try {
                        varCol.reserve(0, auxRowsPerPage, 2 * pageSize, false);
                        Assert.fail("expected CairoException on data ENOSPC before close");
                    } catch (CairoException e) {
                        Assert.assertEquals(PartialEnospcFacade.ERRNO_ENOSPC, e.getErrno());
                    }
                    Assert.assertEquals(2 * pageSize, Files.length(colDir.concat("vc.i").$()));
                    colDir.trimTo(colDirLen);
                    Assert.assertEquals(pageSize, Files.length(colDir.concat("vc.d").$()));
                    colDir.trimTo(colDirLen);
                    ff.setFailTruncate(false);
                    varCol.setTrimOnClose(true);
                    varCol.close();
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    Assert.assertEquals(pageSize, Files.length(colDir.concat("vc.i").$()));
                    colDir.trimTo(colDirLen);
                    Assert.assertEquals(0, Files.length(colDir.concat("vc.d").$()));
                    colDir.trimTo(colDirLen);
                    ff.disarm();

                    varCol.ofRO(colDir, "vc", -1, ColumnType.VARCHAR, 0, 1, false);
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    varCol.close();
                }
            }
        });
    }

    @Test
    public void testNonWalTableDoesNotAllocateCompositeFrameCache() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");

            execute("CREATE TABLE non_wal_part (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE non_wal_unpart (ts TIMESTAMP, v LONG)");
            execute("CREATE TABLE wal_part (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (TableWriter w = getWriter("non_wal_part")) {
                Assert.assertNull(w.getCompositeFrameCache());
            }
            try (TableWriter w = getWriter("non_wal_unpart")) {
                Assert.assertNull(w.getCompositeFrameCache());
            }
            try (TableWriter w = getWriter("wal_part")) {
                Assert.assertNotNull(w.getCompositeFrameCache());
            }

            engine.releaseAllWriters();
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            try (TableWriter w = getWriter("wal_part")) {
                Assert.assertNull(w.getCompositeFrameCache());
            }
        });
    }

    @Test
    public void testPreallocationTrimsAcrossDdlUpdateParquetScaleAndIndex() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "2M");
            engine.resetFrameFactory();

            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        seq LONG,
                        sym SYMBOL CAPACITY 2,
                        a DOUBLE[],
                        v VARCHAR,
                        drop_col INT,
                        ren_col LONG,
                        conv_col INT
                    ) TIMESTAMP(ts) PARTITION BY HOUR WAL
                    """);
            execute("""
                    CREATE TABLE ref (
                        ts TIMESTAMP,
                        seq LONG,
                        sym SYMBOL CAPACITY 2,
                        a DOUBLE[],
                        v VARCHAR,
                        drop_col INT,
                        ren_col LONG,
                        conv_col INT
                    ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                    """);
            final TableToken token = engine.verifyTableName("t");

            // Hour 10: preallocate slack, then trigger automatic scaleSymbolCapacities() in housekeep(),
            // then roll over to hour 11 -> hour 10 must trim cleanly.
            for (int i = 0; i < 45; i++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (i * 1000L) + " + x, 'sym_' || (" + i + " * 40 + x), "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x::INT, x, x::INT FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            // Roll over to hour 11.
            final String h11Start = "SELECT dateadd('u', x::int, '2026-01-01T11:00:00'::TIMESTAMP), 100_000 + x, 's0', "
                    + ARRAY_20 + ", ('val-' || x)::VARCHAR, x::INT, x, x::INT FROM long_sequence(40)";
            execute("INSERT INTO t " + h11Start);
            execute("INSERT INTO ref " + h11Start);
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 0);

            // Hour 11: preallocate slack, then run UPDATE on same partition AND UPDATE on older partition, then roll over.
            for (int i = 1; i < 45; i++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T11:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (100_000L + i * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x::INT, x, x::INT FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            execute("UPDATE t SET conv_col = conv_col + 1 WHERE ts >= '2026-01-01T11:00:00'");
            execute("UPDATE ref SET conv_col = conv_col + 1 WHERE ts >= '2026-01-01T11:00:00'");
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 1);

            // Grow hour 11 again until a.d has preallocated slack across all page sizes, then UPDATE older hour 10.
            long h11Rows = 45L * 40;
            for (int i = 45; i < 58 && columnFileLength(token, 1, "a.d") <= Files.ceilPageSize(h11Rows * ARRAY_20_BYTES); i++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T11:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (100_000L + i * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x::INT, x, x::INT FROM long_sequence(200)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                h11Rows += 200;
            }
            Assert.assertTrue("expected slack on hour 11 before UPDATE on hour 10",
                    columnFileLength(token, 1, "a.d") > Files.ceilPageSize(h11Rows * ARRAY_20_BYTES));
            execute("UPDATE t SET conv_col = conv_col + 2 WHERE ts < '2026-01-01T11:00:00'");
            execute("UPDATE ref SET conv_col = conv_col + 2 WHERE ts < '2026-01-01T11:00:00'");
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 0);
            assertPartitionHasNoExcessSlack(token, 1);

            // Hour 12: preallocate slack, then RENAME COLUMN, DROP COLUMN, ALTER COLUMN TYPE -> each trims cleanly.
            long h12Rows = 0;
            int h12Min = 0;
            while (h12Min < 45 || (h12Min < 50 && columnFileLength(token, 2, "a.d") <= Files.ceilPageSize(h12Rows * ARRAY_20_BYTES))) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T12:" + String.format("%02d", h12Min)
                        + ":00'::TIMESTAMP), " + (200_000L + h12Min * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x::INT, x, x::INT FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                h12Min++;
                h12Rows += 40;
            }
            Assert.assertTrue("expected slack on hour 12 before RENAME COLUMN",
                    columnFileLength(token, 2, "a.d") > Files.ceilPageSize(h12Rows * ARRAY_20_BYTES));
            execute("ALTER TABLE t RENAME COLUMN ren_col TO ren_col2");
            execute("ALTER TABLE ref RENAME COLUMN ren_col TO ren_col2");
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 2);

            for (int step = 0; step < 5 && columnFileLength(token, 2, "a.d") <= Files.ceilPageSize(h12Rows * ARRAY_20_BYTES); step++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T12:" + String.format("%02d", h12Min++)
                        + ":00'::TIMESTAMP), " + (200_000L + h12Min * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x::INT, x, x::INT FROM long_sequence(400)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                h12Rows += 400;
            }
            Assert.assertTrue("expected slack on hour 12 before DROP COLUMN",
                    columnFileLength(token, 2, "a.d") > Files.ceilPageSize(h12Rows * ARRAY_20_BYTES));
            execute("ALTER TABLE t DROP COLUMN drop_col");
            execute("ALTER TABLE ref DROP COLUMN drop_col");
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 2);

            for (int step = 0; step < 5 && columnFileLength(token, 2, "a.d") <= Files.ceilPageSize(h12Rows * ARRAY_20_BYTES); step++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T12:" + String.format("%02d", h12Min++)
                        + ":00'::TIMESTAMP), " + (200_000L + h12Min * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x, x::INT FROM long_sequence(400)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                h12Rows += 400;
            }
            Assert.assertTrue("expected slack on hour 12 before ALTER COLUMN TYPE",
                    columnFileLength(token, 2, "a.d") > Files.ceilPageSize(h12Rows * ARRAY_20_BYTES));
            execute("ALTER TABLE t ALTER COLUMN conv_col TYPE LONG");
            execute("ALTER TABLE ref ALTER COLUMN conv_col TYPE LONG");
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 2);

            // Hour 13: preallocate slack, then CONVERT older hour 10 TO PARQUET -> roll over to hour 14.
            for (int i = 0; i < 45; i++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T13:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (300_000L + i * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x, x FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2026-01-01T10'");
            drainWalQueue();
            final String h14Start = "SELECT dateadd('u', x::int, '2026-01-01T14:00:00'::TIMESTAMP), 400_000 + x, 's0', "
                    + ARRAY_20 + ", ('val-' || x)::VARCHAR, x, x FROM long_sequence(40)";
            execute("INSERT INTO t " + h14Start);
            execute("INSERT INTO ref " + h14Start);
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 3);

            // Hour 14: preallocate slack, then ADD INDEX on sym -> evicts and trims immediately.
            for (int i = 1; i < 45; i++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T14:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (400_000L + i * 1000L) + " + x, 's0', "
                        + ARRAY_20 + ", ('val-' || x)::VARCHAR, x, x FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX");
            execute("ALTER TABLE ref ALTER COLUMN sym ADD INDEX");
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 4);

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testPreallocationTrimsAfterFailedCommitAndResumeWal() throws Exception {
        final AtomicBoolean failAllocate = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long allocatedSize, long size) {
                if (failAllocate.get()) {
                    return false;
                }
                return super.allocate(fd, allocatedSize, size);
            }

            @Override
            public boolean allocate(long fd, long size) {
                if (failAllocate.get()) {
                    return false;
                }
                return super.allocate(fd, size);
            }
        };
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "2M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken token = engine.verifyTableName("t");

            // Populate both hour 9 and hour 10 so both sit in the 2-slot cache with preallocated slack.
            for (int i = 0; i < 40; i++) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T09:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (i * 1000L) + " + x, " + ARRAY_20 + " FROM long_sequence(40) "
                        + "UNION ALL SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d", i)
                        + ":00'::TIMESTAMP), " + (100_000L + i * 1000L) + " + x, " + ARRAY_20 + " FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
            }
            Assert.assertTrue("expected preallocated slack on hour 9",
                    columnFileLength(token, 0, "a.d") > Files.ceilPageSize(40L * 40 * ARRAY_20_BYTES));
            Assert.assertTrue("expected preallocated slack on hour 10",
                    columnFileLength(token, 1, "a.d") > Files.ceilPageSize(40L * 40 * ARRAY_20_BYTES));

            // Queue a large batch into hour 10 that forces a new allocation and fail allocation during WAL apply.
            final String bigBatch = "SELECT dateadd('u', x::int, '2026-01-01T10:50:00'::TIMESTAMP), 900_000 + x, " + ARRAY_20 + " FROM long_sequence(20_000)";
            execute("INSERT INTO t " + bigBatch);
            failAllocate.set(true);
            drainWalQueue();
            failAllocate.set(false);
            Assert.assertTrue("failed allocation must suspend table", engine.getTableSequencerAPI().isSuspended(token));

            // Both cached partitions must already be trimmed after the failed commit evicted the cache.
            assertPartitionHasNoExcessSlack(token, 0);
            assertPartitionHasNoExcessSlack(token, 1);

            // Resume WAL and roll over to hour 11: both hour 9 and hour 10 remain trimmed with 0 excess slack.
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            execute("INSERT INTO ref " + bigBatch);
            insertArrayBatch("2026-01-01T11:00:00", 500, 40);
            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertPartitionHasNoExcessSlack(token, 0);
            assertPartitionHasNoExcessSlack(token, 1);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testDataSyncFailureInExecuteCompositePlanDoesNotTruncateOnRelease() throws Exception {
        final AtomicBoolean failFsync = new AtomicBoolean();
        final AtomicBoolean isFsyncFailed = new AtomicBoolean();
        final AtomicInteger postFsyncTruncates = new AtomicInteger();
        final CountDownLatch h11FsyncFailedLatch = new CountDownLatch(1);
        final CountDownLatch h12PostAcquireLatch = new CountDownLatch(1);
        final ConcurrentHashMap<Long, String> fdPaths = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                fdPaths.remove(fd);
                return super.close(fd);
            }

            @Override
            public void fsync(long fd) {
                final String p = fdPaths.get(fd);
                if (failFsync.get() && p != null
                        && ((p.contains("2026-01-01T11") && p.endsWith(Files.SEPARATOR + "a.d"))
                        || p.endsWith(Files.SEPARATOR + "s.d"))) {
                    final CairoException ex = CairoException.dataSyncFailureOfFd(this, fd, 5, "fsync", "simulated fsync failure");
                    isFsyncFailed.set(true);
                    if (p.contains("2026-01-01T11")) {
                        h11FsyncFailedLatch.countDown();
                        try {
                            h12PostAcquireLatch.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    throw ex;
                }
                super.fsync(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                if (failFsync.get()) {
                    final String s = Utf8s.stringFromUtf8Bytes(name);
                    if (s.contains("2026-01-01T12")) {
                        try {
                            h11FsyncFailedLatch.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (failFsync.get()) {
                    final String s = Utf8s.stringFromUtf8Bytes(name);
                    if (s.contains("2026-01-01T12")) {
                        h12PostAcquireLatch.countDown();
                    }
                }
                final long fd = super.openRW(name, opts);
                if (fd != -1) {
                    fdPaths.put(fd, Utf8s.stringFromUtf8Bytes(name));
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                final String p = fdPaths.get(fd);
                if (isFsyncFailed.get() && p != null
                        && (p.contains("2026-01-01T10")
                        || p.contains("2026-01-01T11")
                        || p.contains("2026-01-01T12"))) {
                    postFsyncTruncates.incrementAndGet();
                }
                return super.truncate(fd, size);
            }
        };
        assertMemoryLeak(ff, () -> {
            try {
                node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, 2);
                node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "2M");
                engine.resetFrameFactory();

                execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL");
                final TableToken token = engine.verifyTableName("t");

                // Seed hour 12 first, then push hours 10 and 11 into geometric preallocation while keeping
                // hours 10 and 11 in the 2-slot compositeFrameCache (straddling commits keep both certified).
                execute("INSERT INTO t SELECT '2026-01-01T12:00:00'::TIMESTAMP, 1L, " + ARRAY_20);
                drainWalQueue();
                execute("INSERT INTO t SELECT '2026-01-01T10:00:00'::TIMESTAMP, 1L, " + ARRAY_20
                        + " UNION ALL SELECT '2026-01-01T11:00:00'::TIMESTAMP, 2L, " + ARRAY_20);
                drainWalQueue();
                int batch = 1;
                long rowsPerHour = 1;
                while (batch < 4 || (batch < 20
                        && (columnFileLength(token, 0, "a.d") <= Files.ceilPageSize(rowsPerHour * ARRAY_20_BYTES)
                        || columnFileLength(token, 1, "a.d") <= Files.ceilPageSize(rowsPerHour * ARRAY_20_BYTES)))) {
                    final int batchRows = batch < 2 ? 1 : 400;
                    execute("INSERT INTO t SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d", batch)
                            + ":00'::TIMESTAMP), " + (batch * 1000L) + " + x, " + ARRAY_20 + " FROM long_sequence(" + batchRows + ")"
                            + " UNION ALL SELECT dateadd('u', x::int, '2026-01-01T11:" + String.format("%02d", batch)
                            + ":00'::TIMESTAMP), " + (100_000L + batch * 1000L) + " + x, " + ARRAY_20 + " FROM long_sequence(" + batchRows + ")");
                    drainWalQueue();
                    rowsPerHour += batchRows;
                    batch++;
                }
                final long preFailH10Len = columnFileLength(token, 0, "a.d");
                final long preFailH11Len = columnFileLength(token, 1, "a.d");
                Assert.assertTrue("expected preallocated slack on hour 10 before fsync failure",
                        preFailH10Len > Files.ceilPageSize(rowsPerHour * ARRAY_20_BYTES));
                Assert.assertTrue("expected preallocated slack on hour 11 before fsync failure",
                        preFailH11Len > Files.ceilPageSize(rowsPerHour * ARRAY_20_BYTES));

                // Concurrent 2-partition commit touching hours 11 (on worker) and 12 (inline) while hour 10 sits idle
                // in compositeFrameCache:
                // - hour 11 fails fsync (poisoning engine.isDurabilityFailed()) while still holding its cache slot;
                // - hour 12 then calls frameCache.acquire(), evicting idle hour 10 while durability has failed;
                // - neither acquire(), release(), nor processO3Block's eviction may truncate after data-sync failure.
                execute("INSERT INTO t SELECT dateadd('u', x::int, '2026-01-01T11:30:00'::TIMESTAMP), 900_000 + x, "
                        + ARRAY_20 + " FROM long_sequence(40)"
                        + " UNION ALL SELECT dateadd('u', x::int, '2026-01-01T12:30:00'::TIMESTAMP), 910_000 + x, "
                        + ARRAY_20 + " FROM long_sequence(40)");
                final WorkerPool pool = new TestWorkerPool(2, node1.getMetrics());
                WorkerPoolUtils.setupWriterJobs(pool, engine);
                pool.start(LOG);
                failFsync.set(true);
                try {
                    drainWalQueue();
                    Assert.fail("expected fatal data-sync CairoError");
                } catch (CairoError expected) {
                    // Expected fail-stop on SYNC fsync failure.
                } finally {
                    failFsync.set(false);
                    h11FsyncFailedLatch.countDown();
                    h12PostAcquireLatch.countDown();
                    pool.halt();
                }
                Assert.assertTrue("fsync failure did not fire", isFsyncFailed.get());
                Assert.assertEquals("acquire/release/evictAll must not truncate partition files after data-sync failure",
                        0, postFsyncTruncates.get());
                Assert.assertTrue("idle cached hour 10 shrunk after data-sync failure",
                        columnFileLength(token, 0, "a.d") >= preFailH10Len);
                Assert.assertTrue("failing hour 11 shrunk after data-sync failure",
                        columnFileLength(token, 1, "a.d") >= preFailH11Len);
                engine.resetDurabilityFailure();
                execute("DROP TABLE t");
                drainWalQueue();

                // Uncached path (frameCacheSize = 0 -> cacheEntry == null): dedup over-reservation must also skip
                // trim-on-close when target.sync() fails with a data-sync error.
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, 0);
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
                node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
                execute("CREATE TABLE t_uncached (ts TIMESTAMP, seq LONG, s STRING) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts)");
                execute("INSERT INTO t_uncached SELECT dateadd('s', x::int, '2026-01-01T10:00:00'::TIMESTAMP), x, 'long-base-payload-' || x FROM long_sequence(2_000)");
                drainWalQueue();
                execute("INSERT INTO t_uncached SELECT dateadd('s', x::int, '2026-01-01T10:00:00'::TIMESTAMP), 10_000 + x, 'a' FROM long_sequence(1_500)");
                isFsyncFailed.set(false);
                postFsyncTruncates.set(0);
                failFsync.set(true);
                try {
                    drainWalQueue();
                    Assert.fail("expected fatal data-sync CairoError on uncached path");
                } catch (CairoError expected) {
                    // Expected fail-stop on SYNC fsync failure.
                } finally {
                    failFsync.set(false);
                }
                Assert.assertTrue("fsync failure did not fire on uncached path", isFsyncFailed.get());
                Assert.assertEquals("uncached finally must not truncate partition files after data-sync failure",
                        0, postFsyncTruncates.get());
            } finally {
                failFsync.set(false);
                engine.resetDurabilityFailure();
            }
        });
    }

    @Test
    public void testFirstCommitDedupOverReservationTrimsAndReusesCachedFrame() throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute("CREATE TABLE ref (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken token = engine.verifyTableName("t");
            ff.setTableDir(token.getDirName());

            // Seed 2026-01-01 with 20,000 rows + newer day so day 1 is not active.
            final String base = "SELECT timestamp_sequence('2026-01-01T00:00:00', 1_000_000L), x, 'base-string-value-' || x FROM long_sequence(20_000)"
                    + " UNION ALL SELECT '2026-01-03T00:00:00'::TIMESTAMP, 0L, 'end' FROM long_sequence(1)";
            execute("INSERT INTO t " + base);
            execute("INSERT INTO ref " + base);
            drainWalQueue();

            // First commit on freshly opened cached frame (maxPreallocSize == 0) replaces 10,000 existing rows via dedup:
            // reserve over-estimates s.d by ~250 KiB; certify() must immediately call trimUnusedReservation() AND update
            // allocatedDataBytes = trimmedData so subsequent commits reuse the SAME cached frame without opening files or SIGBUS.
            execute("INSERT INTO t SELECT timestamp_sequence('2026-01-01T01:00:00', 1_000_000L), x + 100_000, 'short' FROM long_sequence(10_000)");
            drainWalQueue();
            execute("UPDATE ref SET v = v - 3_600 + 100_000, s = 'short' WHERE ts >= '2026-01-01T01:00:00' AND ts < '2026-01-01T03:46:40'");
            assertPartitionHasNoExcessSlack(token, 0);

            // Reuse the SAME cached frame right after certify()'s trimUnusedReservation() — append strictly past
            // the 20,000-row seed (ending at 05:33:19) so every commit is a pure cached-frame append with zero opens.
            // The first reuse commit writes ~56 KiB (< the ~360 KiB just trimmed): it MUST allocate s.d again because
            // trimUnusedReservation() lowered allocatedDataBytes to trimmedData.
            ff.arm();
            for (int i = 0; i < 5; i++) {
                final String append = "SELECT timestamp_sequence('2026-01-01T" + String.format("%02d", 6 + i) + ":00:00', 1_000_000L), "
                        + (500_000L + i * 10_000L) + " + x, 'reused-frame-payload-' || x FROM long_sequence(1_000)";
                execute("INSERT INTO t " + append);
                execute("INSERT INTO ref " + append);
                drainWalQueue();
                if (i == 0) {
                    Assert.assertTrue("first append after trimUnusedReservation must re-allocate s.d",
                            ff.allocationsFor("s.d") > 0);
                }
            }
            ff.disarm();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals("certify() must release e.source RO mappings before trimming target on Windows",
                    0, ff.getRefusedTruncateCount());
            Assert.assertEquals("cached frame should have been reused without reopening column files RW", 0, ff.openRw.get());
            Assert.assertEquals("cached frame should have been reused without reopening ts.d RO", 0, ff.tsOpenRo.get());

            // Also run a MERGE on the same cached frame after releaseKeptColumns() to prove e.source reopens cleanly.
            execute("INSERT INTO t SELECT timestamp_sequence('2026-01-01T00:00:00', 1_000_000L), x + 900_000, 'merged' FROM long_sequence(500)");
            execute("UPDATE ref SET v = v + 900_000, s = 'merged' WHERE ts >= '2026-01-01T00:00:00' AND ts < '2026-01-01T00:08:20'");
            drainWalQueue();

            engine.releaseAllWriters();
            assertPartitionHasNoExcessSlack(token, 0);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testPageSizeAppendCapTrimsDedupOverReservationOnReusedFrame() throws Exception {
        final WindowsMappedTruncateFacade ff = new WindowsMappedTruncateFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, String.valueOf(Files.PAGE_SIZE));
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute("CREATE TABLE ref (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken token = engine.verifyTableName("t");

            // Commit 1 seeds day 1 + day 3.
            final String seed = "SELECT timestamp_sequence('2026-01-01T00:00:00', 1_000_000L), x, 'base-string-value-' || x FROM long_sequence(20_000)"
                    + " UNION ALL SELECT '2026-01-03T00:00:00'::TIMESTAMP, 0L, 'end' FROM long_sequence(1)";
            execute("INSERT INTO t " + seed);
            execute("INSERT INTO ref " + seed);
            drainWalQueue();

            // Commit 2 populates the cached frame for day 1 (maxPreallocSize == 0).
            final String c2 = "SELECT timestamp_sequence('2026-01-01T06:00:00', 1_000_000L), 100_000 + x, 'append-' || x FROM long_sequence(1_000)";
            execute("INSERT INTO t " + c2);
            execute("INSERT INTO ref " + c2);
            drainWalQueue();

            // Commit 3 reuses the cached frame (maxPreallocSize == Files.PAGE_SIZE) and runs a dedup over-reservation:
            // certify() must trim unused reservation immediately even on commit 2+ when dataAppendPageSize <= PAGE_SIZE
            // and must release e.source RO mappings first so Windows mapped-truncate succeeds.
            execute("INSERT INTO t SELECT timestamp_sequence('2026-01-01T01:00:00', 1_000_000L), 200_000 + x, 'short' FROM long_sequence(10_000)");
            execute("UPDATE ref SET v = v - 3_600 + 200_000, s = 'short' WHERE ts >= '2026-01-01T01:00:00' AND ts < '2026-01-01T03:46:40'");
            drainWalQueue();

            Assert.assertEquals(0, ff.getRefusedTruncateCount());
            assertPartitionHasNoExcessSlack(token, 0);
            engine.releaseAllWriters();
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testRebaseWalWithCachedPreallocationDoesNotTruncateRebasedFiles() throws Exception {
        // Sub-case 1 (POSIX + releaseInactive/releaseAllWriters): pooled pre-rebase writer has warm preallocated
        // cached frames before REBASE WAL; subsequent writes to the rebased table + writer eviction must not
        // truncate shared hard-linked inodes.
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken oldToken = engine.verifyTableName("t");

            // Push hour 10 into geometric preallocation across all OS page sizes (4K/16K/64K).
            int batch = 0;
            long rows = 0;
            while (batch < 4 || (batch < 30 && columnFileLength(oldToken, 0, "v.d") <= Files.ceilPageSize(rows * Long.BYTES))) {
                final int batchRows = batch < 2 ? 1 : 4_096;
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d", batch)
                        + ":00'::TIMESTAMP), " + (batch * 10_000L) + " + x, 'pre-rebase-' || x FROM long_sequence(" + batchRows + ")";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                rows += batchRows;
                batch++;
            }
            Assert.assertTrue("expected preallocated slack before REBASE WAL",
                    columnFileLength(oldToken, 0, "v.d") > Files.ceilPageSize(rows * Long.BYTES));

            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            final TableToken newToken = engine.verifyTableName("t");
            Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());
            // releaseCompositeFramesBeforeRebase() must trim preallocated slack before hard-linking.
            assertPartitionHasNoExcessSlack(newToken, 0);

            // Append rows to the same hard-linked partition well past pre-rebase usedBytes.
            final String postRebase = "SELECT dateadd('u', x::int, '2026-01-01T10:50:00'::TIMESTAMP), 900_000 + x, 'post-rebase-' || x FROM long_sequence(10_000)";
            execute("INSERT INTO t " + postRebase);
            execute("INSERT INTO ref " + postRebase);
            drainWalQueue();

            // Evict pooled writers (both inactive TTL and full release) — oldWriter must not truncate newToken's files.
            engine.releaseInactive();
            engine.releaseAllWriters();

            TestUtils.assertPhysicalRowCountsMatchFiles(engine);
            assertPartitionHasNoExcessSlack(newToken, 0);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });

        // Sub-case 2 (Windows mapped reader pinning oldToken during REBASE WAL): even when trim is refused during
        // releaseCompositeFramesBeforeRebase(), oldWriter's cache is empty so closing writers later never truncates
        // newToken's shared inodes via oldToken's hard-linked path, and newToken's next reopen + close reclaims the slack.
        final WindowsMappedTruncateFacade ff = new WindowsMappedTruncateFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t_win (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref_win (ts TIMESTAMP, v LONG, s STRING) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken oldToken = engine.verifyTableName("t_win");

            int batch = 0;
            long rows = 0;
            while (batch < 4 || (batch < 30 && columnFileLength(oldToken, 0, "v.d") <= Files.ceilPageSize(rows * Long.BYTES))) {
                final int batchRows = batch < 2 ? 1 : 4_096;
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d", batch)
                        + ":00'::TIMESTAMP), " + (batch * 10_000L) + " + x, 'pre-rebase-' || x FROM long_sequence(" + batchRows + ")";
                execute("INSERT INTO t_win " + sql);
                execute("INSERT INTO ref_win " + sql);
                drainWalQueue();
                rows += batchRows;
                batch++;
            }
            Assert.assertTrue("hour 10 must hold preallocated slack before REBASE WAL",
                    columnFileLength(oldToken, 0, "v.d") > Files.ceilPageSize(rows * Long.BYTES));

            final long refusedBeforeRebase = ff.getRefusedTruncateCount();
            try (TableReader pinned = engine.getReader(oldToken)) {
                pinned.openPartition(0);
                execute("ALTER TABLE t_win SUSPEND WAL");
                execute("ALTER TABLE t_win REBASE WAL");
            }
            Assert.assertTrue("pinned hour 10 trim must be refused during releaseCompositeFramesBeforeRebase()",
                    ff.getRefusedTruncateCount() > refusedBeforeRebase);
            engine.releaseAllReaders();
            final TableToken newToken = engine.verifyTableName("t_win");

            final String postRebase = "SELECT dateadd('u', x::int, '2026-01-01T10:50:00'::TIMESTAMP), 900_000 + x, 'post-rebase-' || x FROM long_sequence(10_000)";
            execute("INSERT INTO t_win " + postRebase);
            execute("INSERT INTO ref_win " + postRebase);
            drainWalQueue();

            engine.releaseInactive();
            engine.releaseAllWriters();

            TestUtils.assertPhysicalRowCountsMatchFiles(engine);
            assertPartitionHasNoExcessSlack(newToken, 0);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref_win", "t_win", LOG);
        });
    }

    @Test
    public void testReopenReclaimsPreexistingTailSlackAfterRefusedTrim() throws Exception {
        final WindowsMappedTruncateFacade ff = new WindowsMappedTruncateFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "2M");
            engine.resetFrameFactory();

            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        seq LONG,
                        a DOUBLE[],
                        v VARCHAR,
                        s STRING
                    ) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)
                    """);
            execute("""
                    CREATE TABLE ref (
                        ts TIMESTAMP,
                        seq LONG,
                        a DOUBLE[],
                        v VARCHAR,
                        s STRING
                    ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                    """);
            final TableToken token = engine.verifyTableName("t");

            // Grow hour 10 into geometric preallocation across fixed and var-size columns (4 KiB, 16 KiB, and 64 KiB pages).
            final long batchRows = Math.max(40L, Files.PAGE_SIZE / (Long.BYTES * 10L));
            int commits = 0;
            long rows = 0;
            while (commits < 45 || (commits < 120 && (
                    columnFileLength(token, 0, "a.d") <= Files.ceilPageSize(rows * ARRAY_20_BYTES)
                            || columnFileLength(token, 0, "ts.d") <= Files.ceilPageSize(rows * Long.BYTES)))) {
                final long commitRows = commits == 0 ? 40L : batchRows;
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:"
                        + String.format("%02d:%02d", commits / 2, (commits % 2) * 30)
                        + "'::TIMESTAMP), " + (commits * 10_000L) + " + x, " + ARRAY_20
                        + ", ('varchar-payload-long-' || x)::VARCHAR, 'string-payload-' || x FROM long_sequence(" + commitRows + ")";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                commits++;
                rows += commitRows;
            }
            Assert.assertTrue("expected preallocated slack on a.d",
                    columnFileLength(token, 0, "a.d") > Files.ceilPageSize(rows * ARRAY_20_BYTES));
            Assert.assertTrue("expected preallocated slack on ts.d",
                    columnFileLength(token, 0, "ts.d") > Files.ceilPageSize(rows * Long.BYTES));

            // Pin hour 10 while closing the writer so every trim is refused, leaving slack stranded on disk
            // (simulates a Windows reader lock across writer close or a process crash).
            final long refusedBefore = ff.getRefusedTruncateCount();
            try (TableReader pinned = engine.getReader(token)) {
                pinned.openPartition(0);
                engine.releaseAllWriters();
            }
            Assert.assertTrue("expected refused trim while reader pinned partition",
                    ff.getRefusedTruncateCount() > refusedBefore);
            engine.releaseAllReaders();
            Assert.assertTrue("slack must remain on disk after refused close",
                    columnFileLength(token, 0, "a.d") > Files.ceilPageSize(rows * ARRAY_20_BYTES));

            // Reopen and run a dedup commit that updates existing keys (0 net new live rows, but touches
            // target files), then close cleanly: must preserve all committed data while reclaiming the
            // stranded tail on both fixed and var-size files.
            final String dedupUpsert = "SELECT dateadd('u', x::int, '2026-01-01T10:00:00'::TIMESTAMP), x, "
                    + ARRAY_20 + ", ('varchar-updated-' || x)::VARCHAR, 'string-updated-' || x FROM long_sequence(40)";
            execute("INSERT INTO t " + dedupUpsert);
            execute("UPDATE ref SET v = ('varchar-updated-' || seq)::VARCHAR, s = 'string-updated-' || seq WHERE ts >= '2026-01-01T10:00:00' AND ts <= '2026-01-01T10:00:00.000040'");
            drainWalQueue();
            engine.releaseAllWriters();
            assertPartitionHasNoExcessSlack(token, 0);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // Repeat with a real append after a refused close: must reuse the stranded slack and then trim cleanly on rollover.
            // Append until a.d holds slack again: the reopened writer starts over at the first preallocation step, which
            // is one page on 64 KiB pages (Windows) and leaves no slack above the page-rounded size.
            int appends = 0;
            while (appends < 10 || (appends < 60 && columnFileLength(token, 0, "a.d") <= Files.ceilPageSize(rows * ARRAY_20_BYTES))) {
                final String sql = "SELECT dateadd('u', x::int, '2026-01-01T10:45:" + String.format("%02d", appends)
                        + "'::TIMESTAMP), " + ((45 + appends) * 1000L) + " + x, " + ARRAY_20
                        + ", ('varchar-payload-long-' || x)::VARCHAR, 'string-payload-' || x FROM long_sequence(40)";
                execute("INSERT INTO t " + sql);
                execute("INSERT INTO ref " + sql);
                drainWalQueue();
                appends++;
                rows += 40;
            }
            try (TableReader pinned = engine.getReader(token)) {
                pinned.openPartition(0);
                engine.releaseAllWriters();
            }
            engine.releaseAllReaders();
            Assert.assertTrue("slack must remain on disk after second refused close",
                    columnFileLength(token, 0, "a.d") > Files.ceilPageSize(rows * ARRAY_20_BYTES));

            final String appendMore = "SELECT dateadd('u', x::int, '2026-01-01T10:56:00'::TIMESTAMP), 90_000 + x, "
                    + ARRAY_20 + ", ('varchar-payload-long-' || x)::VARCHAR, 'string-payload-' || x FROM long_sequence(40)";
            execute("INSERT INTO t " + appendMore);
            execute("INSERT INTO ref " + appendMore);
            drainWalQueue();
            final String rollover = "SELECT dateadd('u', x::int, '2026-01-01T11:00:00'::TIMESTAMP), 100_000 + x, "
                    + ARRAY_20 + ", ('varchar-payload-long-' || x)::VARCHAR, 'string-payload-' || x FROM long_sequence(40)";
            execute("INSERT INTO t " + rollover);
            execute("INSERT INTO ref " + rollover);
            drainWalQueue();
            assertPartitionHasNoExcessSlack(token, 0);

            engine.releaseAllWriters();
            assertPartitionHasNoExcessSlack(token, 1);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testReopenPreservesHalfwayMakePlainExtentDuringCheckpoint() throws Exception {
        // CHECKPOINT CREATE calls sync(), which Windows does not have.
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertMemoryLeak(() -> {
            final long baseClock = MicrosTimestampDriver.floor("2024-03-01T00:00:00.000000Z");
            setCurrentMicros(baseClock);
            try {
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "100K");
                node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
                node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_MIN_SIZE, "64K");
                node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "0.25");
                engine.resetFrameFactory();

                execute("CREATE TABLE x (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = engine.verifyTableName("x");

                execute("INSERT INTO x SELECT x::INT, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(20_000)");
                drainWalQueue();
                execute("INSERT INTO x SELECT (20_000 + x)::INT, timestamp_sequence('2024-01-01T05:33:20', 1_000_000L) FROM long_sequence(5_000)");
                drainWalQueue();
                execute("INSERT INTO x SELECT (25_000 + x)::INT, timestamp_sequence('2024-01-01T06:56:40', 1_000_000L) FROM long_sequence(9_000)");
                drainWalQueue();

                // Backdated insert triggers MOVE-TAIL leaving partition 0 with 1 piece at row 0, liveRows = 24,000, E_old >= 34,000.
                try (TableReader pinned = engine.getReader(token)) {
                    pinned.openPartition(0);
                    execute("INSERT INTO x SELECT (100_000 + x)::INT, timestamp_sequence('2024-01-01T06:40:00', 1_000_000L) FROM long_sequence(200)");
                    drainWalQueue();
                    setCurrentMicros(baseClock + 15 * Micros.SECOND_MICROS);
                    execute("INSERT INTO x SELECT x::INT, timestamp_sequence('2024-03-01', 1_000_000L) FROM long_sequence(2)");
                    drainWalQueue();
                    setCurrentMicros(baseClock + 30 * Micros.SECOND_MICROS);
                    execute("INSERT INTO x SELECT x::INT, timestamp_sequence('2024-03-02', 1_000_000L) FROM long_sequence(2)");
                    drainWalQueue();
                }
                engine.releaseAllReaders();

                final long liveRows;
                final long eOld;
                try (TableReader r = engine.getReader(token)) {
                    liveRows = r.getTxFile().getPartitionSize(0);
                    eOld = r.getPartitionPhysicalRowCount(0);
                    Assert.assertEquals(24_000L, liveRows);
                    Assert.assertTrue(eOld >= 34_000L);
                }
                final long minIBytesForEOld = eOld * Integer.BYTES;
                final long minTsBytesForEOld = eOld * Long.BYTES;

                // Start CHECKPOINT CREATE (snapshots E_old), then trigger halfway MAKE-PLAIN (lowers E to liveRows, declines TRIM-FILES).
                execute("CHECKPOINT CREATE");
                try {
                    setCurrentMicros(baseClock + 3 * Micros.MINUTE_MICROS);
                    execute("INSERT INTO x SELECT x::INT, timestamp_sequence('2024-03-20', 1_000_000L) FROM long_sequence(2)");
                    drainWalQueue();
                    try (TableReader r = engine.getReader(token)) {
                        Assert.assertEquals(liveRows, r.getPartitionPhysicalRowCount(0));
                    }

                    // Reopen partition 0 and append a small batch while the checkpoint is STILL active, then close writer:
                    // must NOT truncate i.d or ts.d below E_old while the checkpoint expects E_old bytes.
                    execute("INSERT INTO x SELECT (200_000 + x)::INT, timestamp_sequence('2024-01-01T06:39:00', 1_000L) FROM long_sequence(10)");
                    drainWalQueue();
                    engine.releaseAllWriters();
                    Assert.assertTrue("i.d must remain >= E_old bytes during active checkpoint",
                            columnFileLength(token, 0, "i.d") >= minIBytesForEOld);
                    Assert.assertTrue("ts.d must remain >= E_old bytes during active checkpoint",
                            columnFileLength(token, 0, "ts.d") >= minTsBytesForEOld);
                } finally {
                    execute("CHECKPOINT RELEASE");
                }

                // After checkpoint release, reopening partition 0 and closing cleanly reclaims the dead tail.
                execute("INSERT INTO x SELECT (300_000 + x)::INT, timestamp_sequence('2024-01-01T06:39:30', 1_000L) FROM long_sequence(10)");
                drainWalQueue();
                engine.releaseAllWriters();
                assertPartitionHasNoExcessSlack(token, 0);
                TestUtils.assertPhysicalRowCountsMatchFiles(engine);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPreallocationTrimsOnRolloverAfterTtlStraddle() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "4M");
            engine.resetFrameFactory();

            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        seq LONG,
                        a DOUBLE[],
                        v VARCHAR,
                        s STRING,
                        sym SYMBOL,
                        d DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY HOUR TTL 2 HOURS WAL DEDUP UPSERT KEYS(ts, seq)
                    """);
            execute("""
                    CREATE TABLE ref (
                        ts TIMESTAMP,
                        seq LONG,
                        a DOUBLE[],
                        v VARCHAR,
                        s STRING,
                        sym SYMBOL,
                        d DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY HOUR TTL 2 HOURS BYPASS WAL
                    """);
            final TableToken token = engine.verifyTableName("t");

            // Continuously ingest across 5 hours (10..14). Every hour boundary is crossed by a single commit
            // straddling the previous hour's last minute and the new hour's first minute so enforceTtl() drops
            // expired partitions in housekeep() while the previous hour is still cached.
            for (int h = 10; h <= 14; h++) {
                final String hourStr = String.format("2026-01-01T%02d", h);
                for (int i = 1; i <= 45; i++) {
                    final String sql = "SELECT dateadd('u', x::int, '" + hourStr + ":" + String.format("%02d", i)
                            + ":00'::TIMESTAMP), " + (h * 100_000L + i * 1000L) + " + x, " + ARRAY_20
                            + ", ('varchar-payload-' || x)::VARCHAR, 'string-payload-' || x, 'sym' || (x % 5), x::DOUBLE FROM long_sequence(40)";
                    execute("INSERT INTO t " + sql);
                    execute("INSERT INTO ref " + sql);
                    drainWalQueue();
                }
                if (h < 14) {
                    final String nextHourStr = String.format("2026-01-01T%02d", h + 1);
                    final String straddle = "SELECT dateadd('u', x::int, '" + hourStr + ":59:00'::TIMESTAMP), "
                            + (h * 100_000L + 90_000L) + " + x, " + ARRAY_20
                            + ", ('varchar-payload-' || x)::VARCHAR, 'string-payload-' || x, 'sym' || (x % 5), x::DOUBLE FROM long_sequence(40)"
                            + " UNION ALL SELECT dateadd('u', x::int, '" + nextHourStr + ":00:00'::TIMESTAMP), "
                            + ((h + 1) * 100_000L) + " + x, " + ARRAY_20
                            + ", ('varchar-payload-' || x)::VARCHAR, 'string-payload-' || x, 'sym' || (x % 5), x::DOUBLE FROM long_sequence(40)";
                    execute("INSERT INTO t " + straddle);
                    execute("INSERT INTO ref " + straddle);
                    drainWalQueue();
                }
            }

            // Every finished surviving partition (all except the active last one) must have 0 bytes excess slack.
            try (TableReader reader = engine.getReader(token)) {
                final int partitionCount = reader.getPartitionCount();
                Assert.assertTrue("expected TTL to keep >= 2 partitions", partitionCount >= 2);
                for (int p = 0; p < partitionCount - 1; p++) {
                    assertPartitionHasNoExcessSlack(token, p);
                }
            }

            // Writer close trims the active partition too.
            engine.releaseAllWriters();
            try (TableReader reader = engine.getReader(token)) {
                for (int p = 0, n = reader.getPartitionCount(); p < n; p++) {
                    assertPartitionHasNoExcessSlack(token, p);
                }
            }
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    private void assertCapBehavior(String pageSizeProp, long expectedCap, int maxAllocationsOnArrayData) throws Exception {
        final AtomicLong maxObservedDelta = new AtomicLong();
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01T10") {
            @Override
            public boolean allocate(long fd, long allocatedSize, long size) {
                if (isArmed && isPartitionFd(fd)) {
                    maxObservedDelta.accumulateAndGet(size - allocatedSize, Math::max);
                }
                return super.allocate(fd, allocatedSize, size);
            }
        };
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, pageSizeProp);
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            ff.setTableDir(engine.verifyTableName("t").getDirName());

            // 1st creates partition, 2nd populates cache.
            insertArrayBatch("2026-01-01T10:00:00", 1, 40);
            drainWalQueue();
            insertArrayBatch("2026-01-01T10:01:00", 2, 40);
            drainWalQueue();

            ff.arm();
            // 110 commits * 6,720 B ~= 739 KiB (> 256 KiB cap multiple times).
            for (int i = 0; i < 110; i++) {
                insertArrayBatch("2026-01-01T10:" + String.format("%02d:%02d", 2 + i / 2, (i % 2) * 30), 10 + i, 40);
                drainWalQueue();
            }
            ff.disarm();

            final int arrayDataAllocs = ff.allocationsFor("a.d");
            Assert.assertTrue("a.d allocations exceeded budget [cap=" + pageSizeProp + ", allocs=" + arrayDataAllocs + ']',
                    arrayDataAllocs <= maxAllocationsOnArrayData);
            Assert.assertTrue("allocation delta exceeded configured cap [cap=" + expectedCap + ", observed=" + maxObservedDelta.get() + ']',
                    maxObservedDelta.get() <= Math.max(expectedCap, Files.ceilPageSize(40 * ARRAY_20_BYTES)));

            engine.releaseAllWriters();
            final TableToken token = engine.verifyTableName("t");
            final long liveRows = 112L * 40;
            Assert.assertEquals(Files.ceilPageSize(liveRows * ARRAY_20_BYTES), columnFileLength(token, 0, "a.d"));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
            execute("DROP TABLE t");
            execute("DROP TABLE ref");
            drainWalQueue();
        });
    }

    private void assertInOrderDedupSmallCommits(boolean isMixedIo) throws Exception {
        final PartitionSyscallFacade ff = new PartitionSyscallFacade("2026-01-01T10");
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, isMixedIo);
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "16M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, seq LONG, a DOUBLE[], b DOUBLE[], c DOUBLE[], d DOUBLE[], x DOUBLE, y DOUBLE) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, seq)");
            execute("CREATE TABLE ref (ts TIMESTAMP, seq LONG, a DOUBLE[], b DOUBLE[], c DOUBLE[], d DOUBLE[], x DOUBLE, y DOUBLE) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            ff.setTableDir(engine.verifyTableName("t").getDirName());

            // 30 warm-up commits (matches issue #8849 repro.sh).
            for (int i = 1; i <= 30; i++) {
                final String select = fourArraySelect(i);
                execute("INSERT INTO t " + select);
                execute("INSERT INTO ref " + select);
                drainWalQueue();
            }

            // 130 measured commits (before fix: ~642 fallocate, ~1560 fstat, 130 ts.d openRO/mmap/munmap).
            ff.arm();
            final int commits = 130;
            for (int i = 1; i <= commits; i++) {
                final String select = fourArraySelect(100 + i);
                execute("INSERT INTO t " + select);
                execute("INSERT INTO ref " + select);
                drainWalQueue();
            }
            ff.disarm();

            final String report = "[mixedIo=" + isMixedIo + "] " + ff.report();
            LOG.info().$("in-order DEDUP 130 commits ").$(report).$();

            final TableToken token = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertTrue("too many fallocate calls: " + report, ff.allocateCalls.get() <= 24);
            Assert.assertTrue("too many a.d allocations: " + report, ff.allocationsFor("a.d") <= 4);
            Assert.assertEquals("unexpected fstat calls on cached partition files: " + report, 0, ff.lengthCalls.get());
            Assert.assertEquals("unexpected ts.d openRO calls: " + report, 0, ff.tsOpenRo.get());
            Assert.assertEquals("unexpected ts.d mmap calls: " + report, 0, ff.tsMmap.get());
            Assert.assertEquals("unexpected ts.d munmap calls: " + report, 0, ff.tsMunmap.get());
            if (isMixedIo) {
                Assert.assertEquals("mixed I/O should not mremap: " + report, 0, ff.mremapCalls.get());
            } else {
                Assert.assertTrue("mmap I/O remapped too often: " + report, ff.mremapCalls.get() <= 24);
            }

            // Writer close must trim every column file down to its page-rounded live size.
            engine.releaseAllWriters();
            final long totalRows = 160L * 40;
            Assert.assertEquals(Files.ceilPageSize(totalRows * ARRAY_20_BYTES), columnFileLength(token, 0, "a.d"));
            Assert.assertEquals(Files.ceilPageSize(totalRows * 16L), columnFileLength(token, 0, "a.i"));
            Assert.assertEquals(Files.ceilPageSize(totalRows * Long.BYTES), columnFileLength(token, 0, "ts.d"));
            Assert.assertEquals(Files.ceilPageSize(totalRows * Double.BYTES), columnFileLength(token, 0, "x.d"));

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // Partition stays single-piece plain with 0 dead rows and converts to parquet cleanly.
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2026-01-01T10'");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    private void assertPartialEnospcReclaimsTail(boolean isMixedIo) throws Exception {
        final PartialEnospcFacade ff = new PartialEnospcFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, true);
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "16M");
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, isMixedIo);
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE ref (ts TIMESTAMP, v LONG, a DOUBLE[]) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken token = engine.verifyTableName("t");
            ff.setPathNeedle(Files.SEPARATOR + token.getDirName() + Files.SEPARATOR + "2026-01-01T10");

            final long pageSize = Files.PAGE_SIZE;
            final long minStep = Math.max(pageSize, 64 * 1024L);
            final long rowsPerFixedPage = pageSize / Long.BYTES;

            // Commit 1 creates the partition; commit 2 populates the cache at exact page boundaries across all 4 files.
            final String batch1 = "SELECT dateadd('u', x::INT, '2026-01-01T10:00:00'::TIMESTAMP), x, ARRAY[1.0] FROM long_sequence(" + (rowsPerFixedPage - 1) + ")";
            execute("INSERT INTO t " + batch1);
            execute("INSERT INTO ref " + batch1);
            drainWalQueue();
            final String batch2 = "VALUES ('2026-01-01T10:05:00'::TIMESTAMP, 999_999, ARRAY[1.0])";
            execute("INSERT INTO t " + batch2);
            execute("INSERT INTO ref " + batch2);
            drainWalQueue();

            // On 16 KiB and 64 KiB page systems, advance preallocStep until the next speculative step exceeds 5 * pageSize.
            long step = minStep;
            int minute = 10;
            while (step <= 5 * pageSize) {
                final long fillRows = step / Long.BYTES;
                final String fill = "SELECT dateadd('u', x::INT, '2026-01-01T10:" + String.format("%02d", minute)
                        + ":00'::TIMESTAMP), " + (minute * 100_000L) + " + x, ARRAY[1.0] FROM long_sequence(" + fillRows + ")";
                execute("INSERT INTO t " + fill);
                execute("INSERT INTO ref " + fill);
                drainWalQueue();
                minute += 5;
                step <<= 1;
            }

            final long tsBefore = columnFileLength(token, 0, "ts.d");
            final long vBefore = columnFileLength(token, 0, "v.d");
            final long aiBefore = columnFileLength(token, 0, "a.i");
            final long adBefore = columnFileLength(token, 0, "a.d");

            // 1-row commit crosses all 4 file boundaries (exact need = 4 * pageSize, budget = 5 * pageSize < nextStep).
            final long budget = 5 * pageSize;
            final String trigger = "VALUES ('2026-01-01T10:50:00'::TIMESTAMP, 1_000_000, ARRAY[1.0])";
            execute("INSERT INTO t " + trigger);
            execute("INSERT INTO ref " + trigger);
            ff.arm(budget);
            drainWalQueue();
            ff.disarm();

            Assert.assertFalse("mixedIo=" + isMixedIo + " commit should not suspend table", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals(4, ff.getEnospcCount());
            Assert.assertEquals(4, ff.getTruncateCalls());
            Assert.assertEquals(pageSize, ff.getFreeBytes());
            Assert.assertEquals(tsBefore + pageSize, columnFileLength(token, 0, "ts.d"));
            Assert.assertEquals(vBefore + pageSize, columnFileLength(token, 0, "v.d"));
            Assert.assertEquals(aiBefore + pageSize, columnFileLength(token, 0, "a.i"));
            Assert.assertEquals(adBefore + pageSize, columnFileLength(token, 0, "a.d"));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
    }

    @Test
    public void testAuxReadFailureDuringTrimEvictionCertifyAndUncachedClose() throws Exception {
        final AuxReadFaultFacade ff = new AuxReadFaultFacade();
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");

            final String longPayload = "long-varchar-payload-0123456789-abcdefghijklmnopqrstuvwxyz-";

            // 1. Fresh-frame certify() trim (cacheSize = 2, maxPreallocSize == 0 <= PAGE_SIZE):
            //    dedup merge estimates dataBytes > 0 from source1's long varchars, then writes 0 data bytes
            //    (inlined replacement). The initial reserve() reads s.i once; certify() must not re-read s.i.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            engine.resetFrameFactory();

            execute("CREATE TABLE t_cert (ts TIMESTAMP, k INT, s VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, k)");
            final TableToken certToken = engine.verifyTableName("t_cert");
            ff.setPathNeedle(Files.SEPARATOR + certToken.getDirName() + Files.SEPARATOR);

            final String initBatch = "SELECT dateadd('u', x::INT, '2026-01-01T10:00:00'::TIMESTAMP), x::INT, '"
                    + longPayload + "' || x FROM long_sequence(120)";
            execute("INSERT INTO t_cert " + initBatch);
            drainWalQueue();
            engine.releaseAllWriters();

            final String inlineReplace = "SELECT dateadd('u', x::INT, '2026-01-01T10:00:00'::TIMESTAMP), x::INT, 'a' FROM long_sequence(120)";
            execute("INSERT INTO t_cert " + inlineReplace);
            // Allow the single reserve() lookup (6 readIntAsUnsignedLong calls on non-inlined VARCHAR row > 0);
            // fail any subsequent .i read (e.g. from certify()).
            ff.armFailAfter(6, false);
            drainWalQueue();
            ff.disarm();

            Assert.assertFalse("table must not suspend after committed certify()", engine.getTableSequencerAPI().isSuspended(certToken));
            Assert.assertEquals("expected exactly one reserve() aux lookup", 6, ff.getSuccessfulReads());
            Assert.assertEquals("certify() must not re-read .i", 0, ff.getFailedReads());
            assertPartitionHasNoExcessSlack(certToken, 0);
            assertQuery("SELECT count() c, min(k) mn, max(k) mx, min(s) ms, max(s) xs FROM t_cert")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\tms\txs\n120\t1\t120\ta\ta\n");

            // 2. Victim eviction (cacheSize = 1):
            //    evict hour 10 from the 1-slot cache while all .i reads on hour 10 are armed to fail.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "1");
            engine.resetFrameFactory();

            execute("CREATE TABLE t_evict (ts TIMESTAMP, k INT, s VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, k)");
            final TableToken evictToken = engine.verifyTableName("t_evict");
            ff.setPathNeedle(Files.SEPARATOR + evictToken.getDirName() + Files.SEPARATOR + "2026-01-01T10");

            execute("INSERT INTO t_evict " + initBatch);
            final String h11Init = "SELECT dateadd('u', x::INT, '2026-01-01T11:00:00'::TIMESTAMP), x::INT, '"
                    + longPayload + "' || x FROM long_sequence(40)";
            execute("INSERT INTO t_evict " + h11Init);
            drainWalQueue();
            engine.releaseAllWriters();

            // Reopen hour 10 in cache with an inlined-only append: keeps s.d untouched (isAllocatedDataBytesKnown=false)
            // while certifying the cached frame so the next commit runs with geometric preallocation (maxPreallocSize > PAGE_SIZE).
            final String h10InlineWarm = "SELECT dateadd('u', x::INT, '2026-01-01T10:05:00'::TIMESTAMP), 500 + x::INT, 'b' FROM long_sequence(10)";
            execute("INSERT INTO t_evict " + h10InlineWarm);
            drainWalQueue();

            // Reuse the cached frame for a dedup inline replace (reserve dataBytes > 0 allocates s.d geometrically,
            // merge writes 0 data bytes). certify() skips trimming because maxPreallocSize > PAGE_SIZE, leaving the
            // cached frame ready to trim on victim eviction.
            execute("INSERT INTO t_evict " + inlineReplace);
            drainWalQueue();

            final String h11Append = "SELECT dateadd('u', x::INT, '2026-01-01T11:10:00'::TIMESTAMP), 1000 + x::INT, 'b' FROM long_sequence(40)";
            execute("INSERT INTO t_evict " + h11Append);
            ff.armFailAfter(0, false);
            drainWalQueue();
            ff.disarm();

            Assert.assertFalse("table must not suspend on victim eviction", engine.getTableSequencerAPI().isSuspended(evictToken));
            Assert.assertEquals("eviction must not read .i", 0, ff.getFailedReads());
            assertPartitionHasNoExcessSlack(evictToken, 0);
            assertQuery("SELECT count() c, min(k) mn, max(k) mx FROM t_evict")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\n210\t1\t1040\n");

            // 3. Cache size 0 (ContiguousFileVarFrameColumn.close() trim):
            //    reserve() reads s.i once; close() must not re-read s.i or leak fds.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "0");
            engine.resetFrameFactory();

            execute("CREATE TABLE t_nocache (ts TIMESTAMP, k INT, s VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, k)");
            final TableToken noCacheToken = engine.verifyTableName("t_nocache");
            ff.setPathNeedle(Files.SEPARATOR + noCacheToken.getDirName() + Files.SEPARATOR);

            execute("INSERT INTO t_nocache " + initBatch);
            drainWalQueue();

            execute("INSERT INTO t_nocache " + inlineReplace);
            ff.armFailAfter(6, false);
            drainWalQueue();
            ff.disarm();

            Assert.assertFalse("table must not suspend with cache size 0", engine.getTableSequencerAPI().isSuspended(noCacheToken));
            Assert.assertEquals("expected exactly one reserve() aux lookup", 6, ff.getSuccessfulReads());
            Assert.assertEquals("close() must not re-read .i", 0, ff.getFailedReads());
            assertPartitionHasNoExcessSlack(noCacheToken, 0);
            assertQuery("SELECT count() c, min(k) mn, max(k) mx, min(s) ms, max(s) xs FROM t_nocache")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\tms\txs\n120\t1\t120\ta\ta\n");
        });
    }

    @Test
    public void testVarColumnEnsureCommittedDataBytesFallbackOnAuxReadFailure() throws Exception {
        final AuxReadFaultFacade ff = new AuxReadFaultFacade();
        assertMemoryLeak(ff, () -> {
            final long pageSize = Files.PAGE_SIZE;
            // Create a real VARCHAR partition with 2 pages of committed data bytes, then extend s.d with 2 extra pages of slack.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            execute("CREATE TABLE t (ts TIMESTAMP, s VARCHAR, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String longPayload = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
            final long rowCount = (2 * pageSize) / longPayload.length() + 4;
            execute("INSERT INTO t SELECT timestamp_sequence('2026-01-01T00:00:00', 1_000_000L), '"
                    + longPayload + "', x FROM long_sequence(" + rowCount + ")");
            final TableToken token = engine.verifyTableName("t");
            engine.releaseAllWriters();

            try (Path partDir = new Path()) {
                partDir.of(configuration.getDbRoot()).concat(token.getDirName()).concat("2026-01-01");
                final int dirLen = partDir.size();
                final long committedDataLen = Files.length(partDir.concat("s.d").$());
                partDir.trimTo(dirLen);
                final long expectedTrimmedLen = Files.ceilPageSize(committedDataLen);
                Assert.assertTrue("expected multi-page committed data", expectedTrimmedLen >= 2 * pageSize);

                // Extend s.d by 2 extra pages to simulate preallocated tail slack left on disk.
                final long slackLen = expectedTrimmedLen + 2 * pageSize;
                final long growFd = TableUtils.openRW(ff, partDir.concat("s.d").$(), LOG, configuration.getWriterFileOpenOpts());
                partDir.trimTo(dirLen);
                try {
                    Assert.assertTrue(ff.allocate(growFd, slackLen));
                } finally {
                    ff.close(growFd);
                }
                Assert.assertEquals(slackLen, Files.length(partDir.concat("s.d").$()));
                partDir.trimTo(dirLen);

                ff.setPathNeedle(Files.SEPARATOR + token.getDirName() + Files.SEPARATOR);

                // Case 1: fallback path (reserve at row 0 < committedRowCount) with .i read returning CairoException.
                //         hasUnusedReservation(), trimUnusedReservation(), and close() must not throw, must not
                //         truncate live committed bytes, and must close both fds cleanly.
                try (ContiguousFileVarFrameColumn varCol = new ContiguousFileVarFrameColumn(configuration)) {
                    varCol.ofRW(partDir, "s", -1, ColumnType.VARCHAR, 0, 1);
                    varCol.setCommittedRowCount(rowCount);
                    varCol.setMaxPreallocSize(0);
                    // Reserve from row 0 (< committedRowCount) so ensureDataAllocated leaves isCommittedDataBytesKnown=false.
                    varCol.reserve(0, 1, pageSize, false);

                    ff.armFailAfter(0, false);
                    Assert.assertFalse("failed .i read must suppress data trim", varCol.hasUnusedReservation());
                    Assert.assertEquals(1, ff.getFailedReads());

                    varCol.trimUnusedReservation();
                    Assert.assertEquals(2, ff.getFailedReads());
                    Assert.assertEquals("failed .i read must leave s.d untouched", slackLen, Files.length(partDir.concat("s.d").$()));
                    partDir.trimTo(dirLen);

                    varCol.setTrimOnClose(true);
                    varCol.close();
                    Assert.assertEquals(3, ff.getFailedReads());
                    Assert.assertEquals("failed .i read on close must leave s.d untouched", slackLen, Files.length(partDir.concat("s.d").$()));
                    partDir.trimTo(dirLen);
                    ff.disarm();
                }

                // Case 2: once the .i read fault clears on a live column, retry trims s.d to exact committed size.
                try (ContiguousFileVarFrameColumn varCol = new ContiguousFileVarFrameColumn(configuration)) {
                    varCol.ofRW(partDir, "s", -1, ColumnType.VARCHAR, 0, 1);
                    varCol.setCommittedRowCount(rowCount);
                    varCol.setMaxPreallocSize(0);
                    varCol.reserve(0, 1, pageSize, false);

                    ff.armFailAfter(0, false);
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    Assert.assertEquals(1, ff.getFailedReads());
                    ff.disarm();

                    Assert.assertTrue("disarmed retry must detect unused slack", varCol.hasUnusedReservation());
                    varCol.trimUnusedReservation();
                    Assert.assertFalse(varCol.hasUnusedReservation());
                    Assert.assertEquals(expectedTrimmedLen, Files.length(partDir.concat("s.d").$()));
                    partDir.trimTo(dirLen);
                }

                // Case 2b: fallback path succeeds when s.d has no slack past committedDataBytes -> hasUnusedReservation() is false.
                try (ContiguousFileVarFrameColumn varCol = new ContiguousFileVarFrameColumn(configuration)) {
                    varCol.ofRW(partDir, "s", -1, ColumnType.VARCHAR, 0, 1);
                    varCol.setCommittedRowCount(rowCount);
                    varCol.setMaxPreallocSize(0);
                    varCol.reserve(0, 1, pageSize, false);
                    Assert.assertFalse("exact committed file has no unused reservation", varCol.hasUnusedReservation());
                }

                // Case 3: setCommittedRowCount matching appendOffsetRowCount uses cached dataAppendOffsetBytes without reading .i.
                final long growFd2 = TableUtils.openRW(ff, partDir.concat("s.d").$(), LOG, configuration.getWriterFileOpenOpts());
                partDir.trimTo(dirLen);
                try {
                    Assert.assertTrue(ff.allocate(growFd2, slackLen));
                } finally {
                    ff.close(growFd2);
                }
                try (ContiguousFileVarFrameColumn varCol = new ContiguousFileVarFrameColumn(configuration)) {
                    varCol.ofRW(partDir, "s", -1, ColumnType.VARCHAR, 0, 1);
                    varCol.setCommittedRowCount(rowCount);
                    varCol.setMaxPreallocSize(0);
                    varCol.reserve(rowCount, rowCount + 1, pageSize, false);
                    // Re-arm committedRowCount after reserve() so ensureCommittedDataBytesKnown() takes the cached equality branch.
                    varCol.setCommittedRowCount(rowCount);
                    ff.armFailAfter(0, false);
                    Assert.assertTrue(varCol.hasUnusedReservation());
                    varCol.trimUnusedReservation();
                    ff.disarm();
                    Assert.assertEquals(0, ff.getFailedReads());
                    Assert.assertEquals(expectedTrimmedLen, Files.length(partDir.concat("s.d").$()));
                    partDir.trimTo(dirLen);
                }

                // Case 4: unexpected RuntimeException during trim still closes all fds and frames across
                //         ContiguousFileVarFrameColumn.close(), FrameImpl.close(), and CompositeFrameCache.evictAll().
                final long growFd3 = TableUtils.openRW(ff, partDir.concat("s.d").$(), LOG, configuration.getWriterFileOpenOpts());
                partDir.trimTo(dirLen);
                try {
                    Assert.assertTrue(ff.allocate(growFd3, slackLen));
                } finally {
                    ff.close(growFd3);
                }
                try (ContiguousFileVarFrameColumn varCol = new ContiguousFileVarFrameColumn(configuration)) {
                    varCol.ofRW(partDir, "s", -1, ColumnType.VARCHAR, 0, 1);
                    varCol.setCommittedRowCount(rowCount);
                    varCol.setMaxPreallocSize(0);
                    varCol.reserve(0, 1, pageSize, false);
                    varCol.setTrimOnClose(true);
                    ff.armFailAfter(0, true);
                    try {
                        varCol.close();
                        Assert.fail("expected RuntimeException");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("injected unexpected aux read failure", expected.getMessage());
                    } finally {
                        ff.disarm();
                    }
                }

                // FrameImpl.close() direct test: column 1 (s VARCHAR) throws during close; column 2 (v LONG) must
                // still close immediately and tgt must recycle cleanly with zero open fd delta.
                final ColumnTopRecorder topRecorder = new ColumnTopRecorder();
                try (TableReader reader = engine.getReader(token)) {
                    final long partTs = reader.getPartitionTimestampByIndex(0);
                    final long fdsBefore = Files.getOpenFileCount();
                    final FrameImpl tgt = (FrameImpl) engine.getFrameFactory().openRW(
                            partDir,
                            partTs,
                            reader.getMetadata(),
                            reader.getColumnVersionReader(),
                            topRecorder,
                            rowCount
                    );
                    tgt.setKeepColumnsOpen(true);
                    tgt.setFloorUsedBytesToFileLength(false);
                    tgt.openColumn(0);
                    final ContiguousFileVarFrameColumn vc = (ContiguousFileVarFrameColumn) tgt.openColumn(1);
                    tgt.openColumn(2);
                    vc.reserve(0, 1, pageSize, false);
                    ff.armFailAfter(0, true);
                    try {
                        tgt.close();
                        Assert.fail("expected RuntimeException from FrameImpl.close()");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("injected unexpected aux read failure", expected.getMessage());
                        Assert.assertEquals("all kept column fds must close before FrameImpl.close() throws",
                                fdsBefore, Files.getOpenFileCount());
                    } finally {
                        ff.disarm();
                    }
                }

                // CompositeFrameCache.evictAll(true) with two populated entries:
                // an unexpected exception on the first entry must still close its source, skip redundant target trim
                // on that slot, close its target's columns, and evict and close the second cache entry before returning.
                try (
                        TableReader reader = engine.getReader(token);
                        CompositeFrameCache cache = new CompositeFrameCache(2, MicrosTimestampDriver.INSTANCE)
                ) {
                    final long partTs = reader.getPartitionTimestampByIndex(0);
                    final long fdsBefore = Files.getOpenFileCount();
                    CompositeFrameCache.Entry entry0 = null;
                    CompositeFrameCache.Entry entry1 = null;
                    for (int slot = 0; slot < 2; slot++) {
                        final FrameImpl src = (FrameImpl) engine.getFrameFactory().openRO(
                                partDir,
                                partTs,
                                reader.getMetadata(),
                                reader.getColumnVersionReader(),
                                rowCount
                        );
                        src.setKeepColumnsOpen(true);
                        src.openColumn(0);
                        src.openColumn(1);
                        src.openColumn(2);

                        final FrameImpl tgt = (FrameImpl) engine.getFrameFactory().openRW(
                                partDir,
                                partTs,
                                reader.getMetadata(),
                                reader.getColumnVersionReader(),
                                topRecorder,
                                rowCount
                        );
                        tgt.setKeepColumnsOpen(true);
                        tgt.setFloorUsedBytesToFileLength(false);
                        final ContiguousFileFixFrameColumn tsCol = (ContiguousFileFixFrameColumn) tgt.openColumn(0);
                        final ContiguousFileVarFrameColumn vc = (ContiguousFileVarFrameColumn) tgt.openColumn(1);
                        tgt.openColumn(2);
                        if (slot == 1) {
                            // Make column 0 short-circuit hasUnusedReservation() == true so resetReservation(true)
                            // hits column 1's injected RuntimeException inside closeDetachedFrames().
                            tsCol.reserve(rowCount, rowCount + pageSize / Long.BYTES + 1, 0, false);
                        }
                        vc.reserve(0, 1, pageSize, false);

                        final CompositeFrameCache.Entry entry = cache.acquire(partTs + slot, -1L, 0L, rowCount, 0L);
                        Assert.assertNotNull(entry);
                        cache.fill(entry, tgt, src);
                        cache.release(entry, true, false, rowCount, false, 0L, 0L);
                        if (slot == 0) {
                            entry0 = entry;
                        } else {
                            entry1 = entry;
                        }
                    }

                    ff.armFailAfter(0, true);
                    try {
                        cache.evictAll(true);
                        Assert.fail("expected RuntimeException from evictAll");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("injected unexpected aux read failure", expected.getMessage());
                        Assert.assertFalse("first slot must be cleared", entry0.isPopulated());
                        Assert.assertFalse("second slot must be cleared before evictAll throws", entry1.isPopulated());
                        Assert.assertEquals("second slot failure must attach as suppressed", 1, expected.getSuppressed().length);
                        Assert.assertEquals("slot 0 skips secondary trim (1 read); slot 1 fails in resetReservation and close (2 reads)",
                                3, ff.getFailedReads());
                        Assert.assertEquals("all cached fds must close before evictAll throws",
                                fdsBefore, Files.getOpenFileCount());
                    } finally {
                        ff.disarm();
                    }
                }
            }

            // Table data must remain intact after all fault injections.
            assertQuery("SELECT count() FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + rowCount + "\n");
        });
    }

    @Test
    public void testWriterCloseHandlesCompositeFrameCacheEvictFailure() throws Exception {
        final AtomicBoolean failNextColumnClose = new AtomicBoolean();
        final AtomicInteger injectedFailures = new AtomicInteger();
        final ConcurrentHashMap.KeySetView<Long, Boolean> trackedColumnFds = ConcurrentHashMap.newKeySet();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean wasTracked = trackedColumnFds.remove(fd);
                final boolean closed = super.close(fd);
                if (wasTracked && failNextColumnClose.compareAndSet(true, false)) {
                    injectedFailures.incrementAndGet();
                    throw new RuntimeException("injected cached frame close failure");
                }
                return closed;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1
                        && Utf8s.containsAscii(name, "2026-01-01T10")
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + "v.d")) {
                    trackedColumnFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, "2");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, "1M");
            engine.resetFrameFactory();

            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            final TableToken token = engine.verifyTableName("t");
            // Each commit fills at least a page. The first preallocation step is one page on 64 KiB pages (Windows),
            // which leaves no slack above the page-rounded size, so slack waits for the doubled second step there.
            final long commitRows = Math.max(1_000L, Files.PAGE_SIZE / Long.BYTES);

            // 1. Normal close: commit 1 creates the partition, commit 2 caches it, later commits preallocate slack.
            long rows = 0;
            int commits = 0;
            do {
                insertSequentialRows(rows, commitRows);
                rows += commitRows;
                commits++;
            } while (commits < 3 || (commits < 8 && columnFileLength(token, 0, "v.d") <= Files.ceilPageSize(rows * Long.BYTES)));

            try (TableWriter writer = engine.getWriter(token, "verify cache populated")) {
                Assert.assertNotNull(writer.getCompositeFrameCache());
                Assert.assertEquals(1, writer.getCompositeFrameCache().getReusableCount(writer.getTxn()));
            }
            Assert.assertTrue(
                    "expected preallocated slack before normal close [commits=" + commits + ", rows=" + rows + ']',
                    columnFileLength(token, 0, "v.d") > Files.ceilPageSize(rows * Long.BYTES)
            );
            failNextColumnClose.set(true);
            try {
                engine.releaseAllWriters();
            } finally {
                failNextColumnClose.set(false);
            }
            Assert.assertEquals("expected failure during evictAll(true)", 1, injectedFailures.get());
            assertPartitionHasNoExcessSlack(token, 0);

            // 2. Non-truncate close via destroy(): skips trim and must still finish teardown. The reopened writer
            // caches the partition on its first commit and preallocates from its second.
            commits = 0;
            do {
                insertSequentialRows(rows, commitRows);
                rows += commitRows;
                commits++;
            } while (commits < 2 || (commits < 8 && columnFileLength(token, 0, "v.d") <= Files.ceilPageSize(rows * Long.BYTES)));

            final long preDestroyLen = columnFileLength(token, 0, "v.d");
            Assert.assertTrue(
                    "expected preallocated slack before destroy [commits=" + commits + ", rows=" + rows + ']',
                    preDestroyLen > Files.ceilPageSize(rows * Long.BYTES)
            );
            try (TableWriter writer = engine.getWriter(token, "destroy with cached frame")) {
                Assert.assertNotNull(writer.getCompositeFrameCache());
                Assert.assertEquals(1, writer.getCompositeFrameCache().getReusableCount(writer.getTxn()));
                failNextColumnClose.set(true);
                try {
                    writer.destroy();
                } finally {
                    failNextColumnClose.set(false);
                }
            }
            Assert.assertEquals("expected failure during Misc.free(compositeFrameCache)", 2, injectedFailures.get());
            Assert.assertEquals("destroy() must not trim preallocated slack", preDestroyLen, columnFileLength(token, 0, "v.d"));

            insertSequentialRows(rows, commitRows);
            rows += commitRows;

            assertQuery("SELECT count() c, min(v) mn, max(v) mx FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\tmn\tmx\n" + rows + "\t1\t" + rows + "\n");
        });
    }

    private void assertPartitionHasNoExcessSlack(TableToken token, int partitionIndex) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            final long partitionTs = reader.getPartitionTimestampByIndex(partitionIndex);
            final long nameTxn = reader.getTxFile().getPartitionNameTxn(partitionIndex);
            final long physicalRows = reader.getPartitionPhysicalRowCount(partitionIndex);
            path.of(configuration.getDbRoot()).concat(token.getDirName());
            TableUtils.setPathForNativePartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    partitionTs,
                    nameTxn
            );
            final int plen = path.size();
            final int colCount = reader.getMetadata().getColumnCount();
            for (int colIdx = 0; colIdx < colCount; colIdx++) {
                final int colType = reader.getMetadata().getColumnType(colIdx);
                if (colType <= 0) {
                    continue;
                }
                final int writerIdx = reader.getMetadata().getWriterIndex(colIdx);
                final long colTop = reader.getColumnVersionReader().getColumnTop(partitionTs, writerIdx);
                if (colTop == -1) {
                    continue;
                }
                final long colRows = physicalRows - colTop;
                if (colRows <= 0) {
                    continue;
                }
                final CharSequence colName = reader.getMetadata().getColumnName(colIdx);
                final long colNameTxn = reader.getColumnVersionReader().getColumnNameTxn(partitionTs, writerIdx);
                if (ColumnType.isVarSize(colType)) {
                    final ColumnTypeDriver driver = ColumnType.getDriver(colType);
                    final long exactAux = driver.getAuxVectorSize(colRows);
                    final long maxAux = Files.ceilPageSize(exactAux);
                    final long auxLen = ff.length(TableUtils.iFile(path.trimTo(plen), colName, colNameTxn));
                    Assert.assertTrue("unexpected size in " + colName + ".i (partition " + partitionIndex
                                    + ") [actual=" + auxLen + ", exact=" + exactAux + ", max=" + maxAux + ']',
                            auxLen >= exactAux && auxLen <= maxAux);
                    final long auxFd = TableUtils.openRO(ff, path.$(), LOG);
                    final long exactData;
                    try {
                        exactData = driver.getDataVectorSizeAtFromFd(ff, auxFd, colRows - 1);
                    } finally {
                        ff.close(auxFd);
                    }
                    final long maxData = Files.ceilPageSize(exactData);
                    final long dataLen = ff.length(TableUtils.dFile(path.trimTo(plen), colName, colNameTxn));
                    Assert.assertTrue("unexpected size in " + colName + ".d (partition " + partitionIndex
                                    + ") [actual=" + dataLen + ", exact=" + exactData + ", max=" + maxData + ']',
                            dataLen >= exactData && dataLen <= maxData);
                } else {
                    final long exact = colRows << ColumnType.pow2SizeOf(colType);
                    final long max = Files.ceilPageSize(exact);
                    final long actual = ff.length(TableUtils.dFile(path.trimTo(plen), colName, colNameTxn));
                    Assert.assertTrue("unexpected size in " + colName + ".d (partition " + partitionIndex
                                    + ") [actual=" + actual + ", exact=" + exact + ", max=" + max + ']',
                            actual >= exact && actual <= max);
                }
            }
        }
    }

    private long partitionPhysicalRowCount(TableToken token, int partitionIndex) {
        try (TableReader reader = engine.getReader(token)) {
            return reader.getPartitionPhysicalRowCount(partitionIndex);
        }
    }

    private long columnFileLength(TableToken token, int partitionIndex, String fileName) {
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token.getDirName());
            TableUtils.setPathForNativePartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    reader.getPartitionTimestampByIndex(partitionIndex),
                    reader.getTxFile().getPartitionNameTxn(partitionIndex)
            );
            return configuration.getFilesFacade().length(path.concat(fileName).$());
        }
    }

    private String fourArraySelect(int batch) {
        final int minute = (batch * 10) / 60;
        final int second = (batch * 10) % 60;
        return "SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d:%02d", minute, second)
                + "'::TIMESTAMP), " + (batch * 1000L) + " + x, "
                + ARRAY_20 + ", " + ARRAY_20 + ", " + ARRAY_20 + ", " + ARRAY_20
                + ", x::DOUBLE, x::DOUBLE FROM long_sequence(40)";
    }

    // Appends rows firstRow + 1 .. firstRow + rowCount to t (ts TIMESTAMP, v LONG), one microsecond apart from
    // 2026-01-01T10:00, with v equal to the row number, and applies the commit.
    private void insertSequentialRows(long firstRow, long rowCount) throws Exception {
        execute("INSERT INTO t SELECT dateadd('u', (" + firstRow + " + x)::INT, '2026-01-01T10:00:00'::TIMESTAMP), "
                + firstRow + " + x FROM long_sequence(" + rowCount + ")");
        drainWalQueue();
    }

    private void insertArrayBatch(String baseTs, int batchId, int rows) throws Exception {
        final String select = "SELECT dateadd('u', x::int, '" + baseTs + "'::TIMESTAMP), "
                + (batchId * 1000L) + " + x, " + ARRAY_20 + " FROM long_sequence(" + rows + ")";
        execute("INSERT INTO t " + select);
        execute("INSERT INTO ref " + select);
    }

    private void insertNullArrayBatch(String table, String refTable, String baseTs, long rows) throws Exception {
        final String select = "SELECT dateadd('u', x::INT, '" + baseTs + "'::TIMESTAMP), NULL::DOUBLE[] FROM long_sequence(" + rows + ")";
        execute("INSERT INTO " + table + " " + select);
        execute("INSERT INTO " + refTable + " " + select);
    }

    private void insertSmallArrayBatch(String baseTs, long seqOffset, long rows) throws Exception {
        final String select = "SELECT dateadd('u', x::int, '" + baseTs + "'::TIMESTAMP), "
                + seqOffset + " + x, ARRAY[1.0,2.0,3.0,4.0] FROM long_sequence(" + rows + ")";
        execute("INSERT INTO t " + select);
        execute("INSERT INTO ref " + select);
    }

    private void insertVarcharBatch(String baseTs, String value, long rows) throws Exception {
        insertVarcharBatch("t", "ref", baseTs, value, rows);
    }

    private void insertVarcharBatch(String table, String refTable, String baseTs, String value, long rows) throws Exception {
        final String select = "SELECT dateadd('u', x::INT, '" + baseTs + "'::TIMESTAMP), '" + value + "' FROM long_sequence(" + rows + ")";
        execute("INSERT INTO " + table + " " + select);
        execute("INSERT INTO " + refTable + " " + select);
    }

    private String nonDedupSelect(int batch) {
        final int minute = (batch * 10) / 60;
        final int second = (batch * 10) % 60;
        return "SELECT dateadd('u', x::int, '2026-01-01T10:" + String.format("%02d:%02d", minute, second)
                + "'::TIMESTAMP), " + (batch * 1000L) + " + x, "
                + "CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN '' ELSE 'str-' || x END, "
                + "CASE WHEN x % 4 = 0 THEN NULL WHEN x % 4 = 1 THEN ''::VARCHAR ELSE ('varchar-payload-' || x)::VARCHAR END, "
                + "CASE WHEN x % 10 = 0 THEN NULL ELSE " + ARRAY_20 + " END, "
                + "'sym' || (x % 7), x::DOUBLE FROM long_sequence(40)";
    }

    private long warmFixColumnPrealloc(ContiguousFileFixFrameColumn col, long curRows, long pageSize, long minStep) {
        final long rowsFor1Page = pageSize / Long.BYTES;
        long curStep = minStep;
        while (curStep <= 2 * pageSize) {
            curRows += curStep / Long.BYTES;
            col.reserve(0, curRows, 0, false);
            curStep <<= 1;
        }
        // Reserve one extra page, advance usedBytes via appendNulls, then trimUnusedReservation() so
        // mapAddr is unmapped (Windows forbids truncating a mapped file) while preallocStep stays warm.
        col.reserve(0, curRows + rowsFor1Page, 0, false);
        col.appendNulls(0, curRows, CommitMode.NOSYNC);
        col.trimUnusedReservation();
        return curRows;
    }

    private static class AuxReadFaultFacade extends TestFilesFacadeImpl {
        private final AtomicInteger allowedReads = new AtomicInteger(Integer.MAX_VALUE);
        private final AtomicInteger failedReads = new AtomicInteger();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isThrowRuntime = new AtomicBoolean();
        private final AtomicReference<String> pathNeedle = new AtomicReference<>();
        private final AtomicInteger successfulReads = new AtomicInteger();
        private final ConcurrentHashMap<Long, Boolean> trackedAuxFds = new ConcurrentHashMap<>();

        @Override
        public boolean close(long fd) {
            trackedAuxFds.remove(fd);
            return super.close(fd);
        }

        @Override
        public int errno() {
            return isArmed.get() && failedReads.get() > 0 ? 5 : super.errno();
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            final String needle = pathNeedle.get();
            if (fd > 0 && needle != null && Utf8s.containsAscii(name, needle)) {
                final String path = Utf8s.stringFromUtf8Bytes(name);
                if (path.endsWith(".i") || path.contains(".i.")) {
                    trackedAuxFds.put(fd, Boolean.TRUE);
                }
            }
            return fd;
        }

        @Override
        public long readIntAsUnsignedLong(long fd, long offset) {
            if (shouldFailRead(fd)) {
                return -1;
            }
            return super.readIntAsUnsignedLong(fd, offset);
        }

        void armFailAfter(int allowCount, boolean isThrowRuntime) {
            failedReads.set(0);
            successfulReads.set(0);
            allowedReads.set(allowCount);
            this.isThrowRuntime.set(isThrowRuntime);
            isArmed.set(true);
        }

        void disarm() {
            isArmed.set(false);
            isThrowRuntime.set(false);
            allowedReads.set(Integer.MAX_VALUE);
        }

        int getFailedReads() {
            return failedReads.get();
        }

        int getSuccessfulReads() {
            return successfulReads.get();
        }

        void setPathNeedle(String needle) {
            pathNeedle.set(needle);
        }

        private boolean shouldFailRead(long fd) {
            if (isArmed.get() && trackedAuxFds.containsKey(fd)) {
                if (allowedReads.getAndDecrement() <= 0) {
                    failedReads.incrementAndGet();
                    if (isThrowRuntime.get()) {
                        throw new RuntimeException("injected unexpected aux read failure");
                    }
                    return true;
                }
                successfulReads.incrementAndGet();
            }
            return false;
        }
    }

    private static class PartialEnospcFacade extends TestFilesFacadeImpl {
        static final int ERRNO_ENOSPC = Os.isWindows() ? 112 : 28;
        private final AtomicInteger enospcCount = new AtomicInteger();
        private final AtomicReference<String> fileSuffix = new AtomicReference<>();
        private final ThreadLocal<Integer> forcedErrno = new ThreadLocal<>();
        private final AtomicLong freeBytes = new AtomicLong(Long.MAX_VALUE);
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isFailLength = new AtomicBoolean();
        private final AtomicBoolean isFailTruncate = new AtomicBoolean();
        private final AtomicReference<String> pathNeedle = new AtomicReference<>();
        private final AtomicInteger retryErrnoOverride = new AtomicInteger(-1);
        private final ConcurrentHashMap<Long, String> trackedFds = new ConcurrentHashMap<>();
        private final AtomicInteger truncateCalls = new AtomicInteger();
        private final AtomicInteger truncateErrnoOverride = new AtomicInteger(-1);

        @Override
        public synchronized boolean allocate(long fd, long allocatedSize, long size) {
            final String path = trackedFds.get(fd);
            if (path != null && isArmed.get()) {
                final long currentLen = Files.length(fd);
                final long need = size - currentLen;
                if (need > 0) {
                    final long avail = freeBytes.get();
                    if (need > avail) {
                        final long partial = (avail / Files.PAGE_SIZE) * Files.PAGE_SIZE;
                        if (partial > 0 && Files.allocate(fd, currentLen, currentLen + partial)) {
                            freeBytes.addAndGet(-partial);
                        }
                        final int count = enospcCount.incrementAndGet();
                        final int override = retryErrnoOverride.get();
                        forcedErrno.set(override >= 0 && count > 1 ? override : ERRNO_ENOSPC);
                        return false;
                    }
                    forcedErrno.remove();
                    if (!Files.allocate(fd, allocatedSize, size)) {
                        return false;
                    }
                    freeBytes.addAndGet(-need);
                }
                forcedErrno.remove();
                return true;
            }
            forcedErrno.remove();
            return Files.allocate(fd, allocatedSize, size);
        }

        @Override
        public synchronized boolean allocate(long fd, long size) {
            return allocate(fd, 0, size);
        }

        @Override
        public boolean close(long fd) {
            trackedFds.remove(fd);
            return super.close(fd);
        }

        @Override
        public int errno() {
            final Integer e = isArmed.get() ? forcedErrno.get() : null;
            return e != null ? e : super.errno();
        }

        @Override
        public long length(long fd) {
            if (isArmed.get() && isFailLength.get() && trackedFds.containsKey(fd)) {
                throw CairoException.critical(5).put("Checking file size failed");
            }
            return super.length(fd);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            final String needle = pathNeedle.get();
            if (fd > 0 && needle != null && Utf8s.containsAscii(name, needle)) {
                final String p = Utf8s.stringFromUtf8Bytes(name);
                final String suffix = fileSuffix.get();
                if (suffix != null ? p.endsWith(suffix) : (p.endsWith(".d") || p.endsWith(".i"))) {
                    trackedFds.put(fd, p);
                }
            }
            return fd;
        }

        @Override
        public synchronized boolean truncate(long fd, long size) {
            final String path = trackedFds.get(fd);
            if (path != null && isArmed.get()) {
                truncateCalls.incrementAndGet();
                if (isFailTruncate.get()) {
                    forcedErrno.set(5);
                    return false;
                }
                forcedErrno.remove();
                final long currentLen = Files.length(fd);
                final boolean isTruncated = Files.truncate(fd, size);
                if (isTruncated && size < currentLen) {
                    freeBytes.addAndGet(currentLen - size);
                }
                final int override = truncateErrnoOverride.get();
                if (override >= 0) {
                    forcedErrno.set(override);
                }
                return isTruncated;
            }
            forcedErrno.remove();
            return Files.truncate(fd, size);
        }

        synchronized void arm(long budgetBytes) {
            freeBytes.set(budgetBytes);
            enospcCount.set(0);
            truncateCalls.set(0);
            forcedErrno.remove();
            isArmed.set(true);
        }

        synchronized void disarm() {
            isArmed.set(false);
            forcedErrno.remove();
        }

        int getEnospcCount() {
            return enospcCount.get();
        }

        long getFreeBytes() {
            return freeBytes.get();
        }

        int getTruncateCalls() {
            return truncateCalls.get();
        }

        void setFailLength(boolean isFailLength) {
            this.isFailLength.set(isFailLength);
        }

        void setFailTruncate(boolean isFailTruncate) {
            this.isFailTruncate.set(isFailTruncate);
        }

        void setFileSuffix(String suffix) {
            fileSuffix.set(suffix);
        }

        void setPathNeedle(String needle) {
            pathNeedle.set(needle);
        }

        void setRetryErrnoOverride(int retryErrno) {
            retryErrnoOverride.set(retryErrno);
        }

        void setTruncateErrnoOverride(int truncateErrno) {
            truncateErrnoOverride.set(truncateErrno);
        }
    }

    private static class PartitionSyscallFacade extends WindowsMappedTruncateFacade {
        private static final Pattern COLUMN_FILE = Pattern.compile("[^/\\\\]+\\.[di](\\.\\d+)?$");
        private static final Pattern INDEX_KEY_FILE = Pattern.compile("[^/\\\\]+\\.(k|pk)(\\.\\d+)?$");
        final AtomicInteger allocateCalls = new AtomicInteger();
        final AtomicInteger indexKeyOpenRw = new AtomicInteger();
        final AtomicInteger lengthCalls = new AtomicInteger();
        final AtomicInteger mremapCalls = new AtomicInteger();
        final AtomicInteger openRw = new AtomicInteger();
        final AtomicInteger tsMmap = new AtomicInteger();
        final AtomicInteger tsMunmap = new AtomicInteger();
        final AtomicInteger tsOpenRo = new AtomicInteger();
        private final ConcurrentHashMap<String, AtomicInteger> fileAllocations = new ConcurrentHashMap<>();
        private final String partitionDir;
        private volatile String pathNeedle;
        private final ConcurrentHashMap<Long, String> partitionFds = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Long, Boolean> tsMappings = new ConcurrentHashMap<>();
        volatile boolean isArmed;

        PartitionSyscallFacade(String partitionDir) {
            this.partitionDir = Files.SEPARATOR + partitionDir;
            this.pathNeedle = this.partitionDir;
        }

        void setTableDir(String tableDir) {
            this.pathNeedle = Files.SEPARATOR + tableDir + partitionDir;
        }

        @Override
        public boolean allocate(long fd, long allocatedSize, long size) {
            final String file = partitionFds.get(fd);
            if (isArmed && file != null) {
                allocateCalls.incrementAndGet();
                fileAllocations.computeIfAbsent(file, k -> new AtomicInteger()).incrementAndGet();
            }
            return Files.allocate(fd, allocatedSize, size);
        }

        @Override
        public boolean allocate(long fd, long size) {
            final String file = partitionFds.get(fd);
            if (isArmed && file != null) {
                allocateCalls.incrementAndGet();
                fileAllocations.computeIfAbsent(file, k -> new AtomicInteger()).incrementAndGet();
            }
            return super.allocate(fd, size);
        }

        @Override
        public boolean close(long fd) {
            partitionFds.remove(fd);
            return super.close(fd);
        }

        @Override
        public long length(long fd) {
            if (isArmed && partitionFds.containsKey(fd)) {
                lengthCalls.incrementAndGet();
            }
            return super.length(fd);
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmap(fd, len, offset, flags, memoryTag);
            if (isArmed && addr != MAP_FAILED && "ts.d".equals(partitionFds.get(fd))) {
                tsMmap.incrementAndGet();
                tsMappings.put(addr, Boolean.TRUE);
            }
            return addr;
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            if (isArmed && partitionFds.containsKey(fd)) {
                mremapCalls.incrementAndGet();
            }
            return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
        }

        @Override
        public void munmap(long address, long size, int memoryTag) {
            if (tsMappings.remove(address) != null && isArmed) {
                tsMunmap.incrementAndGet();
            }
            super.munmap(address, size, memoryTag);
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            final String file = matchColumnFile(name);
            if (fd > 0 && file != null) {
                partitionFds.put(fd, file);
                if (isArmed && "ts.d".equals(file)) {
                    tsOpenRo.incrementAndGet();
                }
            }
            return fd;
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            final String file = matchColumnFile(name);
            if (fd > 0 && file != null) {
                partitionFds.put(fd, file);
                if (isArmed) {
                    openRw.incrementAndGet();
                }
            } else if (fd > 0 && isArmed && isIndexKeyFile(name)) {
                indexKeyOpenRw.incrementAndGet();
            }
            return fd;
        }

        int allocationsFor(String fileName) {
            final AtomicInteger count = fileAllocations.get(fileName);
            return count != null ? count.get() : 0;
        }

        void arm() {
            allocateCalls.set(0);
            indexKeyOpenRw.set(0);
            lengthCalls.set(0);
            mremapCalls.set(0);
            openRw.set(0);
            tsOpenRo.set(0);
            tsMmap.set(0);
            tsMunmap.set(0);
            fileAllocations.clear();
            tsMappings.clear();
            isArmed = true;
        }

        void disarm() {
            isArmed = false;
        }

        boolean isPartitionFd(long fd) {
            return partitionFds.containsKey(fd);
        }

        String report() {
            return "[allocate=" + allocateCalls.get()
                    + ", indexKeyOpenRw=" + indexKeyOpenRw.get()
                    + ", length=" + lengthCalls.get()
                    + ", mremap=" + mremapCalls.get()
                    + ", tsOpenRo=" + tsOpenRo.get()
                    + ", tsMmap=" + tsMmap.get()
                    + ", tsMunmap=" + tsMunmap.get()
                    + ", perFile=" + fileAllocations + ']';
        }

        private boolean isIndexKeyFile(LPSZ name) {
            if (!Utf8s.containsAscii(name, pathNeedle)) {
                return false;
            }
            final String path = Utf8s.stringFromUtf8Bytes(name);
            final String file = path.substring(path.lastIndexOf(Files.SEPARATOR) + 1);
            return INDEX_KEY_FILE.matcher(file).matches();
        }

        private String matchColumnFile(LPSZ name) {
            if (!Utf8s.containsAscii(name, pathNeedle)) {
                return null;
            }
            final String path = Utf8s.stringFromUtf8Bytes(name);
            final String file = path.substring(path.lastIndexOf(Files.SEPARATOR) + 1);
            return COLUMN_FILE.matcher(file).matches() ? file : null;
        }
    }
}
