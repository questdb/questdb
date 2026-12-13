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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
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
            // Exercise evictCompositeFrames(txn) when frame cache is disabled (cacheSize == 0).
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
            execute("DROP TABLE t0");
            drainWalQueue();
        });
    }

    @Test
    public void testCacheVictimEvictionTrimsCertifiedSlotAndSkipsStaleSlot() throws Exception {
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

            // Now grow hour 11 so it has preallocated tail space, then ALTER TABLE to make its cached entry stale.
            for (int i = 0; i < 30; i++) {
                insertArrayBatch("2026-01-01T11:" + String.format("%02d", 6 + i / 2) + ":" + String.format("%02d", (i % 2) * 30), 200 + i, 40);
                drainWalQueue();
            }
            execute("ALTER TABLE t ADD COLUMN extra INT");
            execute("ALTER TABLE ref ADD COLUMN extra INT");
            drainWalQueue();

            // Appending into hour 11 evicts the stale entry without trimming and continues cleanly.
            execute("INSERT INTO t SELECT dateadd('u', x::int, '2026-01-01T11:40:00'::TIMESTAMP), 500_000 + x, " + ARRAY_20 + ", x::INT FROM long_sequence(40)");
            execute("INSERT INTO ref SELECT dateadd('u', x::int, '2026-01-01T11:40:00'::TIMESTAMP), 500_000 + x, " + ARRAY_20 + ", x::INT FROM long_sequence(40)");
            drainWalQueue();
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
            if (!Os.isWindows()) {
                Assert.assertEquals(Files.ceilPageSize(totalRows * ARRAY_20_BYTES), columnFileLength(token, 0, "a.d"));
                Assert.assertEquals(Files.ceilPageSize(totalRows * 16L), columnFileLength(token, 0, "a.i"));
                Assert.assertEquals(Files.ceilPageSize(totalRows * Long.BYTES), columnFileLength(token, 0, "ts.d"));
                Assert.assertEquals(Files.ceilPageSize(totalRows * Double.BYTES), columnFileLength(token, 0, "x.d"));
            }

            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);

            // Partition stays single-piece plain with 0 dead rows and converts to parquet cleanly.
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2026-01-01T10'");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "ref", "t", LOG);
        });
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

    private void insertArrayBatch(String baseTs, int batchId, int rows) throws Exception {
        final String select = "SELECT dateadd('u', x::int, '" + baseTs + "'::TIMESTAMP), "
                + (batchId * 1000L) + " + x, " + ARRAY_20 + " FROM long_sequence(" + rows + ")";
        execute("INSERT INTO t " + select);
        execute("INSERT INTO ref " + select);
    }

    private void insertSmallArrayBatch(String baseTs, long seqOffset, long rows) throws Exception {
        final String select = "SELECT dateadd('u', x::int, '" + baseTs + "'::TIMESTAMP), "
                + seqOffset + " + x, ARRAY[1.0,2.0,3.0,4.0] FROM long_sequence(" + rows + ")";
        execute("INSERT INTO t " + select);
        execute("INSERT INTO ref " + select);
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

    private static class PartitionSyscallFacade extends TestFilesFacadeImpl {
        private static final Pattern COLUMN_FILE = Pattern.compile("[^/\\\\]+\\.[di](\\.\\d+)?$");
        final AtomicInteger allocateCalls = new AtomicInteger();
        final AtomicInteger lengthCalls = new AtomicInteger();
        final AtomicInteger mremapCalls = new AtomicInteger();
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
            }
            return fd;
        }

        int allocationsFor(String fileName) {
            final AtomicInteger count = fileAllocations.get(fileName);
            return count != null ? count.get() : 0;
        }

        void arm() {
            allocateCalls.set(0);
            lengthCalls.set(0);
            mremapCalls.set(0);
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
                    + ", length=" + lengthCalls.get()
                    + ", mremap=" + mremapCalls.get()
                    + ", tsOpenRo=" + tsOpenRo.get()
                    + ", tsMmap=" + tsMmap.get()
                    + ", tsMunmap=" + tsMunmap.get()
                    + ", perFile=" + fileAllocations + ']';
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
