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

package io.questdb.test.griffin.engine.table;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.async.PageFrameReduceDispatcher;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.table.AsyncLatestByAtom;
import io.questdb.griffin.engine.table.AsyncLatestByRecordCursorFactory;
import io.questdb.griffin.engine.table.GroupByMapFragment;
import io.questdb.griffin.engine.table.LatestByAllFilteredRecordCursorFactory;
import io.questdb.jit.CompiledFilter;
import io.questdb.jit.JitUtil;
import io.questdb.mp.Job;
import io.questdb.mp.Sequence;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.sql.async.SlotGatedWorkStealingStrategy;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class AsyncLatestByRecordCursorFactoryTest extends AbstractCairoTest {
    private static final String[] KEY_COLUMNS = {
            "c_bool", "c_byte", "c_short", "c_char", "c_int", "c_long", "c_float", "c_double", "c_date", "c_ts",
            "c_ipv4", "c_uuid", "c_long256", "c_long128", "c_geo1", "c_geo2", "c_geo4", "c_geo8", "c_str",
            "c_varchar", "c_varchar_long"
    };
    private static final int WORKER_COUNT = 4;

    @Test
    public void testBindVariableFilter() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            bindVariableService.clear();
            bindVariableService.setLong("lo", 5);
            bindVariableService.setStr("pattern", "lon%");
            final String query = "SELECT * FROM tab WHERE c_long > :lo AND c_varchar_long LIKE :pattern LATEST ON ts PARTITION BY c_varchar";
            assertParallelMatchesSerial(sqlExecutionContext, query);
            bindVariableService.setLong("lo", 2);
            bindVariableService.setStr("pattern", "%b");
            assertParallelMatchesSerial(sqlExecutionContext, query);
        });
    }

    @Test
    public void testCachedFilteredSelectiveRunDoesNotOpenWorkerShards() throws Exception {
        // D3 regression: a cached parameterized filtered factory that sharded on Run 1 must not
        // eagerly open 256 Run-1-sized shards per worker on a subsequent selective Run 2.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 500);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sel (grp INT, k STRING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String pad = "p".repeat(128);
            for (int day = 1; day <= 4; day++) {
                final String dayPrefix = "2024-01-0" + day;
                execute("INSERT INTO tab_sel SELECT 1, '" + pad + "_' || (x % 1_000), x,"
                        + " timestamp_sequence('" + dayPrefix + "', 1_000_000L) FROM long_sequence(1_000)");
                execute("INSERT INTO tab_sel SELECT 2, 'sel_' || x, x + 10_000,"
                        + " timestamp_sequence('" + dayPrefix + "T12:00:00', 1_000_000L) FROM long_sequence(3)");
            }

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                bvs.setInt("g", 1);

                final String query = "SELECT * FROM tab_sel WHERE grp = :g LATEST ON ts PARTITION BY k";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();

                    // Run 1: high-cardinality -> shards cleanly.
                    final long mergeBeforeRun1 = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertTrue("Run 1 should have sharded", mergePubSeq.current() > mergeBeforeRun1);

                    // Run 2: selective filter (12 rows across 4 partitions) -> stays unsharded, 0 shard merges.
                    bvs.setInt("g", 2);
                    final long mergeBeforeRun2 = mergePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(3L, count);
                        Assert.assertFalse("selective Run 2 must not shard", atom.isSharded());
                    }
                    Assert.assertEquals("selective Run 2 must not dispatch shard merges", mergeBeforeRun2, mergePubSeq.current());
                    assertFactoryMatchesSerial(factory, ctx, query);

                    // Run 3: high-cardinality again -> re-shards cleanly.
                    bvs.setInt("g", 1);
                    final long mergeBeforeRun3 = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertTrue("Run 3 should re-shard", mergePubSeq.current() > mergeBeforeRun3);
                }
            });
        });
    }

    @Test
    public void testCachedLocalScanCapsOwnerPresizeUnderTightMemoryLimit() throws Exception {
        // D2 regression: cached local single-frame and small multi-frame runs must cap owner map
        // presizing by exact row count and retry without presizing on per-query OOM.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 20_000);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_d2 (k STRING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String bigPad = "b".repeat(120);
            // Day 1: 4,000 distinct long STRING keys (~1 MiB owner map).
            execute("INSERT INTO tab_d2 SELECT '" + bigPad + "_' || x, x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(4_000)");
            // Day 2: 5 rows only.
            execute("INSERT INTO tab_d2 SELECT 'tiny_' || x, x,"
                    + " timestamp_sequence('2024-01-02', 1_000_000L) FROM long_sequence(5)");
            // Days 3 & 4: 150 rows each of huge strings (300 total <= LOCAL_SCAN_ROW_THRESHOLD).
            final String hugePad = "h".repeat(1_500);
            execute("INSERT INTO tab_d2 SELECT '" + hugePad + "_' || x, x,"
                    + " timestamp_sequence('2024-01-03', 1_000_000L) FROM long_sequence(150)");
            execute("INSERT INTO tab_d2 SELECT '" + hugePad + "_' || (x + 150), x,"
                    + " timestamp_sequence('2024-01-04', 1_000_000L) FROM long_sequence(150)");
            // Days 5 & 6: 150 rows each of tiny strings (300 total <= LOCAL_SCAN_ROW_THRESHOLD).
            execute("INSERT INTO tab_d2 SELECT 's' || x, x,"
                    + " timestamp_sequence('2024-01-05', 1_000_000L) FROM long_sequence(150)");
            execute("INSERT INTO tab_d2 SELECT 't' || x, x,"
                    + " timestamp_sequence('2024-01-06', 1_000_000L) FROM long_sequence(150)");
            // Day 7: 200 distinct long STRING keys (minCap < 200 < 4,000) to exercise proportional
            // heap scaling in GroupByMapFragment.reopenMap(long maxKeyCount).
            execute("INSERT INTO tab_d2 SELECT '" + bigPad + "_d7_' || x, x,"
                    + " timestamp_sequence('2024-01-07', 1_000_000L) FROM long_sequence(200)");

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
                final String query = "SELECT k, v, ts FROM tab_d2 WHERE ts >= :lo AND ts < :hi LATEST ON ts PARTITION BY k";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;

                    // Run 1: single frame with 4,000 long STRING keys under generous limit.
                    try (LimitedMemoryTracker generous = new LimitedMemoryTracker(16 * 1024 * 1024L)) {
                        ctx.setMemoryTracker(generous);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            long count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(4_000L, count);
                            Assert.assertTrue("tracker must observe live cursor allocations", generous.getUsed() > 0L);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, generous.getUsed());
                    }

                    // Run 1b: single frame with 200 long STRING keys (minCap=64 < 200 < 4,000) under tight
                    // 140 KiB limit -> exercises proportional heap scaling without OOM retry (presize stats retained).
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-07T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-08T00:00:00.000000Z"));
                    try (LimitedMemoryTracker tight = new LimitedMemoryTracker(140 * 1024L)) {
                        ctx.setMemoryTracker(tight);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            long count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(200L, count);
                            Assert.assertTrue("tracker must observe live cursor allocations", tight.getUsed() > 0L);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tight.getUsed());
                        Assert.assertTrue(
                                "proportional heap scaling should succeed without OOM-retry presize reset",
                                atom.getShardingContext().hasOwnerPresizeStats()
                        );
                    }

                    // Run 2: single frame with 5 rows under tight 256 KiB limit -> capped by totalRows, no OOM.
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                    try (LimitedMemoryTracker tight = new LimitedMemoryTracker(256 * 1024L)) {
                        ctx.setMemoryTracker(tight);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            long count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(5L, count);
                            Assert.assertTrue("tracker must observe live cursor allocations", tight.getUsed() > 0L);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tight.getUsed());
                    }

                    // Run 3: 300 huge STRING keys (~900 KiB owner map) across 2 frames under generous limit.
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
                    try (LimitedMemoryTracker generous = new LimitedMemoryTracker(16 * 1024 * 1024L)) {
                        ctx.setMemoryTracker(generous);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            long count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(300L, count);
                            Assert.assertTrue("tracker must observe live cursor allocations", generous.getUsed() > 0L);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, generous.getUsed());
                    }

                    // Run 4: 300 tiny STRING keys across 2 frames under tight 256 KiB limit.
                    // Exact totalRows matches Run 3 (300), so owner presize tries ~900 KiB, trips OOM,
                    // resets presize state, and succeeds on the local retry.
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-07T00:00:00.000000Z"));
                    try (LimitedMemoryTracker tight = new LimitedMemoryTracker(256 * 1024L)) {
                        ctx.setMemoryTracker(tight);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            long count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(300L, count);
                            Assert.assertTrue("tracker must observe live cursor allocations", tight.getUsed() > 0L);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tight.getUsed());
                    }
                }
            });
        });
    }

    @Test
    public void testCancellationDuringReduce() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(5_000);
            // The breaker trips once the first frame is queued, before the frames are reduced.
            final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
            assertCancelled(reducePubSeq, "SELECT * FROM tab LATEST ON ts PARTITION BY c_varchar");
            assertCancelled(reducePubSeq, "SELECT * FROM tab WHERE c_long > 2 LATEST ON ts PARTITION BY c_varchar");
        });
    }

    @Test
    public void testCancellationDuringShardMerge() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT ('k' || (x % 5_000))::VARCHAR v, x,"
                    + " timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // The breaker trips once the merge of the shards starts. The merge queue is shorter than the shard
            // count, so the owner helps merge before it has queued every shard, and stops there.
            // AsyncLatestByShardMergeTest covers a queue that takes every shard.
            assertCancelled(engine.getMessageBus().getGroupByMergeShardPubSeq(), "SELECT * FROM tab LATEST ON ts PARTITION BY v");
        });
    }

    @Test
    public void testCancellationDuringTailAndLargeFrame() throws Exception {
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            // (a) Unsharded tail cancellation: cancelling on the final worker slot release must be
            // observed by buildRows() before merging/collecting rows instead of returning results.
            execute("CREATE TABLE tab_tail AS (SELECT ('k' || (x % 100))::VARCHAR v, x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(4_000))"
                    + " TIMESTAMP(ts) PARTITION BY DAY");
            withPool(ctx -> {
                ctx.changePageFrameSizes(1, 1_000);
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ctx.with(breaker);
                final String query = "SELECT * FROM tab_tail LATEST ON ts PARTITION BY v";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final PerWorkerLocks locks = atom.getPerWorkerLocks();
                    final AtomicInteger releases = new AtomicInteger();
                    // Gate stealing until all 4 frames have been picked up by workers so the 4th
                    // slot release deterministically cancels right at the end of the reduce phase.
                    final CountDownLatch acquired = new CountDownLatch(4);
                    locks.setTestAcquireLatch(acquired);
                    locks.setTestBeforeSlotRelease(() -> {
                        if (releases.incrementAndGet() == 4) {
                            breaker.cancel();
                        }
                    });
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected cancellation on final worker release");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    } finally {
                        locks.setTestBeforeSlotRelease(null);
                        locks.setTestAcquireLatch(null);
                    }
                    Assert.assertEquals(0L, acquired.getCount());
                    Assert.assertEquals(0, locks.getAcquiredSlotCount());
                    breaker.reset();
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });

            // (b) Sharded post-merge / collectRowIds cancellation: cancelling once collectRowIds starts
            // must interrupt row collection before rows.sortAsUnsigned() completes.
            execute("CREATE TABLE tab_tail_sharded AS (SELECT ('k' || (x % 5_000))::VARCHAR v, x,"
                    + " timestamp_sequence('2024-01-01', 100_000L) ts FROM long_sequence(20_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR");
            withPool(ctx -> {
                final AtomicBoolean cancelInCollect = new AtomicBoolean(true);
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                        if (cancelInCollect.compareAndSet(true, false)) {
                            cancel();
                        }
                        super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    }
                };
                ctx.with(breaker);
                final String query = "SELECT * FROM tab_tail_sharded LATEST ON ts PARTITION BY v";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected cancellation during collectRowIds");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    }
                    Assert.assertFalse("expected collectRowIds breaker hook to fire", cancelInCollect.get());
                    breaker.reset();
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });

            // (c) Mid-large-frame cancellation (> 4,096 rows per frame, both unfiltered and filtered):
            // cancel the shared circuit-breaker flag from a helper thread as soon as a worker
            // acquires a slot and enters a large frame, exercising checkMidFrameCancelled() inside
            // the reducer loop (workers wrap the shared cancelledFlag rather than the breaker instance).
            execute("CREATE TABLE tab_large_frame (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (int day = 1; day <= 4; day++) {
                execute("INSERT INTO tab_large_frame SELECT ('k' || (x % 60_000))::VARCHAR, x,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000L) FROM long_sequence(100_000)");
            }
            withPool(ctx -> {
                for (String query : new String[]{
                        "SELECT * FROM tab_large_frame LATEST ON ts PARTITION BY v",
                        "SELECT * FROM tab_large_frame WHERE x > 0 LATEST ON ts PARTITION BY v"
                }) {
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                    ctx.with(breaker);
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        assertAsync(factory, query);
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                        final PerWorkerLocks locks = atom.getPerWorkerLocks();
                        final CountDownLatch acquired = new CountDownLatch(1);
                        locks.setTestAcquireLatch(acquired);
                        final Thread canceller = new Thread(() -> {
                            try {
                                if (acquired.await(10, TimeUnit.SECONDS)) {
                                    breaker.cancel();
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });
                        canceller.start();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected mid-frame cancellation on " + query);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        } finally {
                            acquired.countDown();
                            canceller.join(10_000);
                            locks.setTestAcquireLatch(null);
                        }
                        Assert.assertEquals(0, locks.getAcquiredSlotCount());
                        breaker.reset();
                        assertFactoryMatchesSerial(factory, ctx, query);
                    }
                }
            });
        });
    }

    @Test
    public void testCursorStateBeforeAndAfterBuild() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            final String query = "SELECT * FROM tab WHERE c_long > 2 LATEST ON ts PARTITION BY c_varchar_long";
            sqlExecutionContext.setParallelLatestByEnabled(false);
            final long expectedSize;
            try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long rowCount = 0;
                while (cursor.hasNext()) {
                    rowCount++;
                }
                expectedSize = rowCount;
            } finally {
                sqlExecutionContext.setParallelLatestByEnabled(true);
            }
            Assert.assertEquals(4, expectedSize);
            try (RecordCursorFactory factory = select(query)) {
                assertAsync(factory, query);
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // The rows are found when the cursor first needs them.
                        Assert.assertEquals(-1, cursor.size());
                        Assert.assertEquals(0, cursor.preComputedStateSize());
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        if (i == 0) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(expectedSize, cursor.size());
                            Assert.assertEquals(1, cursor.preComputedStateSize());
                            // the size counts the rows left after the first
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                            Assert.assertEquals(expectedSize - 1, counter.get());
                            Assert.assertFalse(cursor.hasNext());
                        } else {
                            counter.set(2);
                            cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(1, cursor.preComputedStateSize());
                            long rowCount = 0;
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.assertEquals(expectedSize - 2, rowCount);
                        }
                        // Skipping past the end leaves what could not be skipped.
                        cursor.toTop();
                        counter.set(expectedSize + 5);
                        cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                        Assert.assertEquals(5, counter.get());
                        Assert.assertFalse(cursor.hasNext());
                        cursor.toTop();
                        counter.clear();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(expectedSize, counter.get());
                    }
                }
            }
        });
    }

    @Test
    public void testColumnTopKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x, timestamp_sequence(0, 60_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE tab ADD COLUMN v VARCHAR");
            execute("INSERT INTO tab SELECT x + 200, timestamp_sequence(12_000_000_000, 60_000_000), rnd_varchar('a', 'b', null) FROM long_sequence(200)");
            // The rows before the column top read a NULL key.
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY v");
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE x % 3 = 0 LATEST ON ts PARTITION BY v");
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE ts < '1970-01-01T03:30' LATEST ON ts PARTITION BY v");
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                // A frame with a column top takes the Java filter, the others the compiled one.
                final String query = "SELECT * FROM tab WHERE x > 150 AND v IS NULL LATEST ON ts PARTITION BY v";
                if (JitUtil.isJitSupported()) {
                    assertQuery(query).noLeakCheck().assertsPlanContaining("Async JIT Latest By");
                }
                assertParallelMatchesSerial(sqlExecutionContext, query);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testEmptyResults() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT * FROM tab LATEST ON ts PARTITION BY v")
                    .noLeakCheck().timestamp("ts").expectSize().withPlanContaining("Async Latest By")
                    .returns("v\tx\tts\n");
            execute("INSERT INTO tab VALUES ('a', 1, '2024-01-01'), ('b', 2, '2024-01-02')");
            assertQuery("SELECT * FROM tab WHERE x > 10 LATEST ON ts PARTITION BY v")
                    .noLeakCheck().timestamp("ts").expectSize().withPlanContaining("Latest By")
                    .returns("v\tx\tts\n");
            assertQuery("SELECT * FROM tab WHERE ts > '2025-01-01' LATEST ON ts PARTITION BY v")
                    .noLeakCheck().timestamp("ts").expectSize().withPlanContaining("Async Latest By")
                    .returns("v\tx\tts\n");
        });
    }

    @Test
    public void testFilterCompileFailureReleasesResources() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createMatrixTable(100);
            final String query = "SELECT * FROM tab WHERE " + TestFaultFunctionFactory.CALL + " AND c_long > 1 LATEST ON ts PARTITION BY c_varchar";
            // test_fault() is not thread-safe, so every worker compiles its own copy of the filter. The first copy
            // fails, and nothing the generator built up to then may leak.
            TestFaultFunctionFactory.armToFailAfterCompiles(1);
            try {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.compile(query, sqlExecutionContext).getRecordCursorFactory().close();
                    Assert.fail("expected the per-worker filter to fail to compile");
                } catch (SqlException | CairoException e) {
                    TestUtils.assertContains(e.getMessage(), "test_fault");
                }
            } finally {
                TestFaultFunctionFactory.disarm();
            }
            assertParallelMatchesSerial(sqlExecutionContext, query);
        });
    }

    @Test
    public void testFilterTheJitCannotServe() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            execute("CREATE TABLE keys AS (SELECT x::INT c_int FROM long_sequence(4))");
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                // A filter that is a runtime constant as a whole, and one that is not stable within the execution,
                // run in Java.
                final String runtimeConstant = "SELECT * FROM tab WHERE (SELECT max(c_int) FROM keys) > 2 LATEST ON ts PARTITION BY c_varchar";
                assertQuery(runtimeConstant).noLeakCheck().assertsPlanContaining("Async Latest By");
                assertParallelMatchesSerial(sqlExecutionContext, runtimeConstant);
                // A bind-only comparison has isRuntimeConstant() == true and must stay on the Java path.
                bindVariableService.clear();
                bindVariableService.setLong("lo", 5);
                final String bindRuntimeConstant = "SELECT * FROM tab WHERE :lo > 2 LATEST ON ts PARTITION BY c_varchar";
                assertQuery(bindRuntimeConstant).noLeakCheck().assertsPlanContaining("Async Latest By");
                assertParallelMatchesSerial(sqlExecutionContext, bindRuntimeConstant);
                bindVariableService.setLong("lo", 1);
                assertParallelMatchesSerial(sqlExecutionContext, bindRuntimeConstant);
                assertQuery("SELECT * FROM tab WHERE rnd_long(0, 9, 0) > c_long LATEST ON ts PARTITION BY c_varchar")
                        .noLeakCheck()
                        .assertsPlanContaining("Async Latest By", "filter: c_long<rnd_long(0,9,0)");
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testFilteredParquetLateMaterializationSharded() throws Exception {
        // Exercises updateFilteredSharded() with non-null PageFrameFilteredMemoryRecord on Parquet
        // frames having > 4,096 passing rows (both mid-frame transition from updateFilteredNonSharded
        // at startPos = p + 1 and direct sharded entry at startPos = 0 on subsequent/warm frames),
        // across JIT and Java filters and multiple key shapes including column-top VARCHAR and ties.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 500);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_pq_lm_sharded ("
                    + "f INT,"
                    + " k_vc VARCHAR,"
                    + " k_long LONG,"
                    + " k_str STRING,"
                    + " k_sym SYMBOL,"
                    + " payload VARCHAR,"
                    + " ts TIMESTAMP"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 4; day++) {
                execute("INSERT INTO tab_pq_lm_sharded SELECT"
                        + " (x % 20)::INT,"
                        + " CASE WHEN x % 250 = 0 THEN NULL WHEN x % 250 = 1 THEN '' ELSE ('vc_é_' || (x % 2_000)) END::VARCHAR,"
                        + " x % 1_500,"
                        + " CASE WHEN x % 300 = 0 THEN NULL ELSE ('str_' || (x % 2_000)) END::STRING,"
                        + " ('sym_' || (x % 64))::SYMBOL,"
                        + " ('pay_' || " + day + " || '_' || x)::VARCHAR,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L)"
                        + " FROM long_sequence(25_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_lm_sharded ADD COLUMN k_top VARCHAR");
            for (int day = 5; day <= 6; day++) {
                execute("INSERT INTO tab_pq_lm_sharded SELECT"
                        + " (x % 20)::INT,"
                        + " CASE WHEN x % 250 = 0 THEN NULL WHEN x % 250 = 1 THEN '' ELSE ('vc_é_' || (x % 2_000)) END::VARCHAR,"
                        + " x % 1_500,"
                        + " CASE WHEN x % 300 = 0 THEN NULL ELSE ('str_' || (x % 2_000)) END::STRING,"
                        + " ('sym_' || (x % 64))::SYMBOL,"
                        + " ('pay_' || " + day + " || '_' || x)::VARCHAR,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L),"
                        + " CASE WHEN x % 100 = 0 THEN NULL ELSE ('top_' || (x % 2_000)) END::VARCHAR"
                        + " FROM long_sequence(25_000)");
            }
            // Exact 4,096 and 4,097 passing-row boundary partitions with timestamp ties.
            execute("INSERT INTO tab_pq_lm_sharded SELECT"
                    + " CASE WHEN x <= 4_096 THEN 0 ELSE 10 END::INT,"
                    + " ('vc_é_' || (x % 2_000))::VARCHAR,"
                    + " x % 1_500,"
                    + " ('str_' || (x % 2_000))::STRING,"
                    + " ('sym_' || (x % 64))::SYMBOL,"
                    + " ('pay_7_' || x)::VARCHAR,"
                    + " ('2024-01-07T00:00:00.000000Z'::TIMESTAMP + (x / 3) * 1_000L),"
                    + " ('top_' || (x % 2_000))::VARCHAR"
                    + " FROM long_sequence(25_000)");
            execute("INSERT INTO tab_pq_lm_sharded SELECT"
                    + " CASE WHEN x <= 4_097 THEN 0 ELSE 10 END::INT,"
                    + " CASE WHEN x % 199 = 0 THEN NULL WHEN x % 199 = 1 THEN '' ELSE ('vc_é_' || (x % 2_000)) END::VARCHAR,"
                    + " x % 1_500,"
                    + " ('str_' || (x % 2_000))::STRING,"
                    + " ('sym_' || (x % 64))::SYMBOL,"
                    + " ('pay_8_' || x)::VARCHAR,"
                    + " ('2024-01-08T00:00:00.000000Z'::TIMESTAMP + (x / 3) * 1_000L),"
                    + " ('top_' || (x % 2_000))::VARCHAR"
                    + " FROM long_sequence(25_000)");
            drainWalQueue();
            execute("ALTER TABLE tab_pq_lm_sharded CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            final String[] queries = {
                    "SELECT ts, k_vc, payload FROM tab_pq_lm_sharded WHERE f < 4 LATEST ON ts PARTITION BY k_vc",
                    "SELECT ts, k_vc, k_long, payload FROM tab_pq_lm_sharded WHERE f < 4 LATEST ON ts PARTITION BY k_vc, k_long",
                    "SELECT ts, k_str, payload FROM tab_pq_lm_sharded WHERE f < 4 LATEST ON ts PARTITION BY k_str",
                    "SELECT ts, f, k_str, payload FROM tab_pq_lm_sharded WHERE f < 4 LATEST ON ts PARTITION BY f, k_str",
                    "SELECT ts, k_sym, k_vc, payload FROM tab_pq_lm_sharded WHERE f < 4 LATEST ON ts PARTITION BY k_sym, k_vc",
                    "SELECT ts, k_top, payload FROM tab_pq_lm_sharded WHERE f < 4 LATEST ON ts PARTITION BY k_top"
            };
            final int[] jitModes = JitUtil.isJitSupported()
                    ? new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}
                    : new int[]{SqlJitMode.JIT_MODE_DISABLED};

            withPool(ctx -> {
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final int savedJitMode = ctx.getJitMode();
                try {
                    for (int jitMode : jitModes) {
                        ctx.setJitMode(jitMode);
                        for (String query : queries) {
                            try (RecordCursorFactory factory = select(query, ctx)) {
                                assertAsync(factory, query);
                                // Cold run triggers mid-frame non-sharded -> sharded transition.
                                final long mergeBeforeCold = mergePubSeq.current();
                                assertFactoryMatchesSerial(factory, ctx, query);
                                Assert.assertTrue(
                                        "expected sharding on cold Parquet late-mat run (jit=" + jitMode + "): " + query,
                                        mergePubSeq.current() > mergeBeforeCold
                                );
                                // Warm reuse enters updateFilteredSharded directly via shardedHint.
                                final long mergeBeforeWarm = mergePubSeq.current();
                                assertFactoryMatchesSerial(factory, ctx, query);
                                Assert.assertTrue(
                                        "expected sharding on warm Parquet late-mat run (jit=" + jitMode + "): " + query,
                                        mergePubSeq.current() > mergeBeforeWarm
                                );
                            }
                        }
                    }
                } finally {
                    ctx.setJitMode(savedJitMode);
                }
            });
        });
    }

    @Test
    public void testHighCardinalityShardsTheMaps() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT ('k' || (x % 5_000))::VARCHAR v, x % 7 k2, x, rnd_long(0, 100, 0) y,"
                    + " timestamp_sequence(0, 1_000_000) ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            for (int i = 0; i < 3; i++) {
                // Later runs start sharded, from the hint the first one left.
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY v");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE y > 50 LATEST ON ts PARTITION BY v");
            }
            withPool(ctx -> {
                ctx.changePageFrameSizes(1, 1_000);
                for (int i = 0; i < 3; i++) {
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab LATEST ON ts PARTITION BY v");
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE y > 50 LATEST ON ts PARTITION BY v");
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE y < 90 LATEST ON ts PARTITION BY v, k2");
                }
            });
        });
    }

    @Test
    public void testJitBindVariableFilterReusesFactory() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                assertJitBindVariableReuse(sqlExecutionContext, bindVariableService, "s_new_1", "1970-01-02T00:00:00.000000Z");
                withPool(ctx -> {
                    final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                    ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                    ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    ctx.changePageFrameSizes(1, 200);
                    assertJitBindVariableReuse(ctx, bvs, "s_new_2", "1970-01-03T00:00:00.000000Z");
                });
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testKeyTypesMatchSerial() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(2_000);
            sqlExecutionContext.changePageFrameSizes(1, 64);
            try {
                for (String key : KEY_COLUMNS) {
                    assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY " + key);
                    assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_long > 3 LATEST ON ts PARTITION BY " + key);
                    assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE ts IN '1970-01-01T01' LATEST ON ts PARTITION BY " + key);
                }
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY c_varchar, c_sym");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY c_sym, c_int, c_str");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_sym = 's1' LATEST ON ts PARTITION BY c_varchar");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_varchar IN ('a', 'b') LATEST ON ts PARTITION BY c_varchar");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_varchar_long LIKE '%a%' LATEST ON ts PARTITION BY c_int");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testKeyTypesMatchSerialWithWorkers() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(5_000);
            withPool(ctx -> {
                ctx.changePageFrameSizes(1, 64);
                for (String key : KEY_COLUMNS) {
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab LATEST ON ts PARTITION BY " + key);
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE c_long > 3 LATEST ON ts PARTITION BY " + key);
                }
                assertParallelMatchesSerial(ctx, "SELECT * FROM tab LATEST ON ts PARTITION BY c_varchar, c_sym");
                assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE c_varchar_long LIKE '%a%' LATEST ON ts PARTITION BY c_int");
                // regexp_replace() is not thread-safe, so every worker reads through its own copy of the filter.
                assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE regexp_replace(c_varchar_long, 'long', 'x') LIKE 'x%' LATEST ON ts PARTITION BY c_int");
            });
        });
    }

    @Test
    public void testMaxInFlightThrottlingCancellationAndErrorsOnFiberHost() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            // 120 hourly partitions x 400 rows (12,000 keys) >> MAX_WORKERS (8) so owner must throttle
            // in-flight dispatch on a 16-worker FIBER_HOST pool.
            execute("CREATE TABLE tab_w16_ctrl (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO tab_w16_ctrl SELECT ('k' || (x % 12_000))::VARCHAR, x,"
                    + " timestamp_sequence('2024-01-01', 9_000_000L) FROM long_sequence(48_000)");

            final String plainQuery = "SELECT * FROM tab_w16_ctrl LATEST ON ts PARTITION BY v";
            final String faultQuery = "SELECT * FROM tab_w16_ctrl WHERE " + TestFaultFunctionFactory.CALL
                    + " AND x > 0 LATEST ON ts PARTITION BY v";
            final StringSink expected = new StringSink();
            sqlExecutionContext.setParallelLatestByEnabled(false);
            try {
                TestUtils.printSql(engine, sqlExecutionContext, plainQuery, expected);
            } finally {
                sqlExecutionContext.setParallelLatestByEnabled(true);
            }

            final int poolWorkers = 16;
            final WorkerPool queryPool = new TestWorkerPool("latestByW16Ctrl", poolWorkers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
            final WorkerPool ownerPool = new TestWorkerPool("latestByW16CtrlOwner", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            queryPool.start(LOG);
            ownerPool.start(LOG);
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, poolWorkers)) {
                final long satBefore = queryPool.getFiberRuntime().getSaturationCount();

                // (a) User cancellation while all 8 slots are held and owner fiber is parked at maxInFlight=8,
                // tested with both plain AtomicBooleanCircuitBreaker and FiberCancellationSignal-backed owner.
                try (RecordCursorFactory factory = select(plainQuery, ctx)) {
                    assertAsync(factory, plainQuery);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, plainQuery);
                    final PerWorkerLocks locks = atom.getPerWorkerLocks();

                    for (boolean withFiberSignal : new boolean[]{false, true}) {
                        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                        final FiberCancellationSignal fiberSignal = withFiberSignal ? new FiberCancellationSignal() : null;
                        ctx.with(breaker);

                        final CountDownLatch all8Held = new CountDownLatch(AsyncLatestByRecordCursorFactory.MAX_WORKERS);
                        final CountDownLatch releaseWorkers = new CountDownLatch(1);
                        locks.setTestBeforeSlotRelease(() -> {
                            all8Held.countDown();
                            try {
                                releaseWorkers.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });

                        final CountDownLatch ownerDone = new CountDownLatch(1);
                        final AtomicReference<Throwable> ownerError = new AtomicReference<>();
                        final FiberTask owner = new FiberTask() {
                            @Override
                            public FiberCancellationSignal getCancellationSignal() {
                                return fiberSignal;
                            }

                            @Override
                            protected void onDone() {
                                ownerDone.countDown();
                            }

                            @Override
                            protected void onError(Throwable th) {
                                ownerError.compareAndSet(null, th);
                            }

                            @Override
                            protected boolean runStep() {
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    //noinspection StatementWithEmptyBody
                                    while (cursor.hasNext()) {
                                    }
                                } catch (Throwable th) {
                                    ownerError.compareAndSet(null, th);
                                }
                                return true;
                            }
                        };
                        try {
                            Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(owner));
                            Assert.assertTrue("expected all 8 worker slots to be held", all8Held.await(10, TimeUnit.SECONDS));
                            // Give owner fiber a moment to enter awaitProgress() while all 8 slots are held.
                            Os.sleep(10);
                            breaker.cancel();
                            if (fiberSignal != null) {
                                fiberSignal.cancel();
                            }
                        } finally {
                            releaseWorkers.countDown();
                        }
                        Assert.assertTrue("cancelled throttled owner timed out", ownerDone.await(10, TimeUnit.SECONDS));
                        locks.setTestBeforeSlotRelease(null);

                        final Throwable err = ownerError.get();
                        Assert.assertTrue("expected CairoException interruption, got: " + err, err instanceof CairoException);
                        final CairoException ce = (CairoException) err;
                        Assert.assertTrue("expected isInterruption(), got: " + ce.getFlyweightMessage(), ce.isInterruption());
                        TestUtils.assertContains(ce.getFlyweightMessage(), "cancelled by user");
                        Assert.assertEquals(0, locks.getAcquiredSlotCount());
                    }

                    // (d) Non-fiber (!canPark) owner on W=16 FIBER_HOST: normal execution + cancellation.
                    final AtomicBooleanCircuitBreaker nonFiberBreaker = new AtomicBooleanCircuitBreaker(engine);
                    ctx.with(nonFiberBreaker);
                    final StringSink nonFiberActual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), nonFiberActual);
                    }
                    TestUtils.assertEquals(expected, nonFiberActual);
                    Assert.assertEquals(0, locks.getAcquiredSlotCount());

                    final AtomicInteger nonFiberReleases = new AtomicInteger();
                    locks.setTestBeforeSlotRelease(() -> {
                        if (nonFiberReleases.incrementAndGet() == AsyncLatestByRecordCursorFactory.MAX_WORKERS) {
                            nonFiberBreaker.cancel();
                        }
                    });
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected non-fiber throttled cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    } finally {
                        locks.setTestBeforeSlotRelease(null);
                    }
                    Assert.assertEquals(0, locks.getAcquiredSlotCount());

                    // (c2) Worker OOM while throttled on FIBER_HOST: tiny limit fails with OOM, medium limit
                    // falls back to local scan cleanly, and factory remains reusable afterward.
                    nonFiberBreaker.reset();
                    for (long limit : new long[]{64 * 1024L, 1_500_000L}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        final CountDownLatch done = new CountDownLatch(1);
                        final AtomicReference<Throwable> error = new AtomicReference<>();
                        final StringSink sink = new StringSink();
                        final FiberTask task = new FiberTask() {
                            @Override
                            protected void onDone() {
                                done.countDown();
                            }

                            @Override
                            protected void onError(Throwable th) {
                                error.compareAndSet(null, th);
                            }

                            @Override
                            protected boolean runStep() {
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                                } catch (Throwable th) {
                                    error.compareAndSet(null, th);
                                }
                                return true;
                            }
                        };
                        try {
                            Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(task));
                            Assert.assertTrue("throttled OOM fiber timed out", done.await(30, TimeUnit.SECONDS));
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                        if (limit == 64 * 1024L) {
                            Assert.assertTrue("expected CairoException OOM, got: " + error.get(), error.get() instanceof CairoException);
                            final CairoException ce = (CairoException) error.get();
                            Assert.assertTrue("expected isOutOfMemory(), got: " + ce.getFlyweightMessage(), ce.isOutOfMemory());
                        } else {
                            if (error.get() != null) {
                                throw new AssertionError("expected local OOM fallback to succeed under " + limit, error.get());
                            }
                            TestUtils.assertEquals(expected, sink);
                        }
                        Assert.assertEquals(0, locks.getAcquiredSlotCount());
                    }
                }

                // (b) & (c1) Worker filter fault while throttled + superseded interruption hitting
                // UnorderedPageFrameSequence's break DISPATCH on the maxInFlight throttle branch.
                try (RecordCursorFactory faultFactory = select(faultQuery, ctx)) {
                    assertAsync(faultFactory, faultQuery);
                    final AsyncLatestByAtom faultAtom = (AsyncLatestByAtom) TestUtils.findAtom(faultFactory, faultQuery);
                    final PerWorkerLocks faultLocks = faultAtom.getPerWorkerLocks();

                    // Plain worker filter fault while throttled at maxInFlight=8.
                    ctx.with(new AtomicBooleanCircuitBreaker(engine));
                    TestFaultFunctionFactory.armToFailAfter(5_000);
                    final CountDownLatch faultDone = new CountDownLatch(1);
                    final AtomicReference<Throwable> faultError = new AtomicReference<>();
                    final FiberTask faultOwner = new FiberTask() {
                        @Override
                        protected void onDone() {
                            faultDone.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            faultError.compareAndSet(null, th);
                        }

                        @Override
                        protected boolean runStep() {
                            try (RecordCursor cursor = faultFactory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                            } catch (Throwable th) {
                                faultError.compareAndSet(null, th);
                            }
                            return true;
                        }
                    };
                    try {
                        Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(faultOwner));
                        Assert.assertTrue("faulted throttled owner timed out", faultDone.await(15, TimeUnit.SECONDS));
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                    Assert.assertTrue("expected test_fault, got: " + faultError.get(), faultError.get() instanceof CairoException);
                    TestUtils.assertContains(((CairoException) faultError.get()).getFlyweightMessage(), "test_fault");
                    Assert.assertEquals(0, faultLocks.getAcquiredSlotCount());

                    // Superseded interruption while throttled: 7 slots held, 8th frame fails with test_fault,
                    // then owner's workStealCircuitBreaker trips inside maxInFlight throttle -> break DISPATCH
                    // -> surfaces test_fault rather than query cancelled.
                    final AtomicInteger slotReleases = new AtomicInteger();
                    final CountDownLatch faultedWorkerReleased = new CountDownLatch(1);
                    final CountDownLatch releaseHeldWorkers = new CountDownLatch(1);
                    final AtomicBoolean triggeredSupercede = new AtomicBoolean();
                    final AtomicBooleanCircuitBreaker supersededBreaker = new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public void statefulThrowExceptionIfTrippedOrYield() {
                            if (triggeredSupercede.compareAndSet(true, false)) {
                                try {
                                    Assert.assertTrue("expected faulted worker to release slot", faultedWorkerReleased.await(10, TimeUnit.SECONDS));
                                    // Allow PageFrameFiberTask to record setError(test_fault) before tripping breaker.
                                    Os.sleep(50);
                                    cancel();
                                    super.statefulThrowExceptionIfTrippedOrYield();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } finally {
                                    releaseHeldWorkers.countDown();
                                }
                                return;
                            }
                            super.statefulThrowExceptionIfTrippedOrYield();
                        }
                    };
                    ctx.with(supersededBreaker);
                    // 7 frames x 400 rows = 2,800 rows; fail in the 8th frame (around row 2,900).
                    TestFaultFunctionFactory.armToFailAfter(2_900);
                    faultLocks.setTestBeforeSlotRelease(() -> {
                        final int n = slotReleases.incrementAndGet();
                        if (n <= AsyncLatestByRecordCursorFactory.MAX_WORKERS - 1) {
                            try {
                                releaseHeldWorkers.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        } else if (n == AsyncLatestByRecordCursorFactory.MAX_WORKERS) {
                            faultedWorkerReleased.countDown();
                        }
                    });
                    triggeredSupercede.set(true);
                    final CountDownLatch supersededDone = new CountDownLatch(1);
                    final AtomicReference<Throwable> supersededError = new AtomicReference<>();
                    final FiberTask supersededOwner = new FiberTask() {
                        @Override
                        protected void onDone() {
                            supersededDone.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            supersededError.compareAndSet(null, th);
                        }

                        @Override
                        protected boolean runStep() {
                            try (RecordCursor cursor = faultFactory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                            } catch (Throwable th) {
                                supersededError.compareAndSet(null, th);
                            }
                            return true;
                        }
                    };
                    try {
                        Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(supersededOwner));
                        Assert.assertTrue("superseded throttled owner timed out", supersededDone.await(15, TimeUnit.SECONDS));
                    } finally {
                        releaseHeldWorkers.countDown();
                        faultLocks.setTestBeforeSlotRelease(null);
                        TestFaultFunctionFactory.disarm();
                    }
                    Assert.assertFalse("expected superseded breaker check to run", triggeredSupercede.get());
                    Assert.assertTrue("expected test_fault, got: " + supersededError.get(), supersededError.get() instanceof CairoException);
                    TestUtils.assertContains(((CairoException) supersededError.get()).getFlyweightMessage(), "test_fault");
                    Assert.assertEquals(0, faultLocks.getAcquiredSlotCount());

                    // Factory recovers cleanly after errors and cancellations.
                    supersededBreaker.reset();
                    final StringSink recovered = new StringSink();
                    try (RecordCursor cursor = faultFactory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, faultFactory.getMetadata(), recovered);
                    }
                    TestUtils.assertEquals(expected, recovered);
                }

                Assert.assertEquals(
                        "throttled W=16 cancellation/error scenarios must not saturate FiberRuntime",
                        satBefore,
                        queryPool.getFiberRuntime().getSaturationCount()
                );
            } finally {
                ownerPool.halt();
                queryPool.halt();
            }
        });
    }

    @Test
    public void testMaxInFlightNonFiberAndAdaptiveStealingCompleteWithoutHang() throws Exception {
        // D1/D2 regression: non-fiber >8-worker queries with >= 17 frames must not miscount owner
        // reduceLocally() calls as active workers (line 331) or tight-spin when
        // cairo.sql.parallel.work.stealing.threshold <= 2 (lines 338-339).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_d1_d2 (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (int day = 1; day <= 20; day++) {
                final String dayStr = day < 10 ? "0" + day : String.valueOf(day);
                execute("INSERT INTO tab_d1_d2 SELECT ('k' || (x % 100))::VARCHAR, x + " + (day * 1_000L)
                        + ", timestamp_sequence('2024-01-" + dayStr + "', 1_000_000L) FROM long_sequence(100)");
            }
            final String query = "SELECT * FROM tab_d1_d2 LATEST ON ts PARTITION BY v";
            final StringSink expected = new StringSink();
            try (SqlExecutionContextImpl serialCtx = TestUtils.createSqlExecutionCtx(engine, 16)) {
                serialCtx.setParallelLatestByEnabled(false);
                TestUtils.printSql(engine, serialCtx, query, expected);
            }

            // 1. Default threshold=16, >16 frames, W=16, no worker pool started (canPark=false).
            for (int threshold : new int[]{16, 2, 1, 0}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, threshold);
                try (
                        NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(
                                engine,
                                configuration.getCircuitBreakerConfiguration()
                        );
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 16)
                                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, breaker)
                ) {
                    breaker.resetTimer();
                    breaker.setTimeout(5_000L);
                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        assertAsync(factory, query);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals("threshold=" + threshold, expected, actual);
                }
            }

            // 2. Active LEGACY 16-worker pool where workers stop after 1 frame (simulating saturation)
            // under threshold=1 (AdaptiveWorkStealingStrategy) and threshold=16 (AlwaysWorkStealingStrategy).
            for (int threshold : new int[]{16, 1}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, threshold);
                final WorkerPool busyPool = new TestWorkerPool("busyLegacy", 16, Metrics.DISABLED, WorkerPoolMode.LEGACY);
                final CountDownLatch workersOccupied = new CountDownLatch(16);
                final CountDownLatch releaseWorkers = new CountDownLatch(1);
                busyPool.assign((Job) workerContext -> {
                    workersOccupied.countDown();
                    try {
                        releaseWorkers.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    return false;
                });
                WorkerPoolUtils.setupQueryJobs(busyPool, engine, false);
                busyPool.start(LOG);
                try {
                    Assert.assertTrue("busy workers did not start", workersOccupied.await(15, TimeUnit.SECONDS));
                    try (
                            NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(
                                    engine,
                                    configuration.getCircuitBreakerConfiguration()
                            );
                            SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 16)
                                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, breaker)
                    ) {
                        breaker.resetTimer();
                        breaker.setTimeout(5_000L);
                        final StringSink actual = new StringSink();
                        try (RecordCursorFactory factory = select(query, ctx)) {
                            assertAsync(factory, query);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                        }
                        TestUtils.assertEquals("busy LEGACY threshold=" + threshold, expected, actual);
                    }
                } finally {
                    releaseWorkers.countDown();
                    busyPool.halt();
                }
            }
        });
    }

    @Test
    public void testMaxInFlightLegacyQueryPoolYieldsProtocolFiberCarrier() throws Exception {
        // D3 regression: when protocol fibers are enabled (FIBER_HOST owner) and shared query
        // pool runs in LEGACY mode with > 8 workers (dispatcher == null, maxInFlight == 8),
        // maxInFlight throttling must call yieldOrPause(isFiberSuspendable) so sibling protocol
        // fibers on the same carrier run instead of stalling until query workers release.
        // Setting work stealing threshold=1 also ensures the owner waits rather than stealing
        // frames 0..7 before all 8 legacy workers acquire their slots (covering both lines 336 and 340).
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_d3 (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (int day = 1; day <= 40; day++) {
                execute("INSERT INTO tab_d3 SELECT ('k' || (x % 50))::VARCHAR, x,"
                        + " timestamp_sequence(" + ((day - 1) * 86_400_000_000L) + "L, 1_000_000L) FROM long_sequence(100)");
            }
            final String query = "SELECT * FROM tab_d3 LATEST ON ts PARTITION BY v";
            final StringSink expected = new StringSink();
            try (SqlExecutionContextImpl serialCtx = TestUtils.createSqlExecutionCtx(engine, 16)) {
                serialCtx.setParallelLatestByEnabled(false);
                TestUtils.printSql(engine, serialCtx, query, expected);
            }

            final WorkerPool queryPool = new TestWorkerPool("legacyQ", 16, Metrics.DISABLED, WorkerPoolMode.LEGACY);
            WorkerPoolUtils.setupQueryJobs(queryPool, engine, false);
            queryPool.start(LOG);
            final WorkerPool ownerPool = new TestWorkerPool("protoF", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            ownerPool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 16);
                    RecordCursorFactory factory = select(query, ctx)
            ) {
                assertAsync(factory, query);
                Assert.assertNull(engine.getMessageBus().getPageFrameReduceDispatcher());
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                final PerWorkerLocks locks = atom.getPerWorkerLocks();

                final CountDownLatch eightWorkersHeld = new CountDownLatch(8);
                final CountDownLatch releaseWorkers = new CountDownLatch(1);
                final CountDownLatch siblingRan = new CountDownLatch(1);
                final CountDownLatch ownerDone = new CountDownLatch(1);
                final AtomicReference<Throwable> ownerError = new AtomicReference<>();
                final StringSink actual = new StringSink();

                locks.setTestBeforeSlotRelease(() -> {
                    eightWorkersHeld.countDown();
                    try {
                        releaseWorkers.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                });
                try {
                    final FiberTask ownerTask = new FiberTask() {
                        @Override
                        protected void onDone() {
                            ownerDone.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            ownerError.compareAndSet(null, th);
                        }

                        @Override
                        protected boolean runStep() {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            } catch (Throwable th) {
                                ownerError.compareAndSet(null, th);
                            }
                            return true;
                        }
                    };
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(ownerTask));
                    Assert.assertTrue("expected 8 legacy workers held in slots", eightWorkersHeld.await(15, TimeUnit.SECONDS));

                    // Launch sibling fiber on the same 1-carrier protocol FIBER_HOST while all 8
                    // maxInFlight query workers are held; it must run BEFORE releaseWorkers opens.
                    final FiberTask siblingTask = new FiberTask() {
                        @Override
                        protected boolean runStep() {
                            siblingRan.countDown();
                            return true;
                        }
                    };
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(siblingTask));
                    Assert.assertTrue(
                            "protocol fiber carrier was pinned by maxInFlight throttling instead of yielding",
                            siblingRan.await(5, TimeUnit.SECONDS)
                    );
                } finally {
                    releaseWorkers.countDown();
                    locks.setTestBeforeSlotRelease(null);
                }
                Assert.assertTrue("owner fiber timed out", ownerDone.await(15, TimeUnit.SECONDS));
                if (ownerError.get() != null) {
                    throw new AssertionError("owner fiber failed", ownerError.get());
                }
                TestUtils.assertEquals(expected, actual);
                Assert.assertEquals(0, locks.getAcquiredSlotCount());
            } finally {
                ownerPool.halt();
                queryPool.halt();
            }
        });
    }

    @Test
    public void testMaxInFlightClaimModeBatchesFramesAndStealsWhenWorkersBusy() throws Exception {
        // On > MAX_WORKERS (W=16) FIBER_HOST pools with many small frames, claim-mode dispatch
        // must keep active workers capped at MAX_WORKERS while batching multiple frames per
        // worker fiber (bounded mounts/launches, 0 saturation), and when all query workers are
        // occupied the owner must still complete by stealing frames locally.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_claim (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            // 120 hourly partitions x 200 rows = 24,000 rows, 50 keys.
            execute("INSERT INTO tab_claim SELECT ('k' || (x % 50))::VARCHAR, x,"
                    + " timestamp_sequence('2024-01-01', 18_000_000L) FROM long_sequence(24_000)");

            final String query = "SELECT * FROM tab_claim LATEST ON ts PARTITION BY v";
            final StringSink expected = new StringSink();
            sqlExecutionContext.setParallelLatestByEnabled(false);
            try {
                TestUtils.printSql(engine, sqlExecutionContext, query, expected);
            } finally {
                sqlExecutionContext.setParallelLatestByEnabled(true);
            }

            final int poolWorkers = 16;
            final WorkerPool queryPool = new TestWorkerPool("claimQ", poolWorkers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
            final WorkerPool ownerPool = new TestWorkerPool("claimOwner", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            queryPool.start(LOG);
            ownerPool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, poolWorkers);
                    RecordCursorFactory factory = select(query, ctx)
            ) {
                assertAsync(factory, query);
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);

                // (a) Uncontended W=16 FIBER_HOST run: workers claim batches instead of 1 frame per launch.
                final long satBefore = queryPool.getFiberRuntime().getSaturationCount();
                final long launchesBefore = queryPool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                final long ownerMountsBefore = ownerPool.getFiberRuntime().getMountCount();

                final StringSink actual = new StringSink();
                final CountDownLatch done = new CountDownLatch(1);
                final AtomicReference<Throwable> error = new AtomicReference<>();
                Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected void onDone() {
                        done.countDown();
                    }

                    @Override
                    protected void onError(Throwable th) {
                        error.compareAndSet(null, th);
                    }

                    @Override
                    protected boolean runStep() {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        } catch (Throwable th) {
                            error.compareAndSet(null, th);
                        }
                        return true;
                    }
                }));
                Assert.assertTrue("claim-mode run timed out", done.await(30, TimeUnit.SECONDS));
                if (error.get() != null) {
                    throw new AssertionError("owner fiber failed", error.get());
                }
                TestUtils.assertEquals(expected, actual);
                Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                Assert.assertEquals(
                        "claim-mode dispatch must not saturate FiberRuntime",
                        satBefore,
                        queryPool.getFiberRuntime().getSaturationCount()
                );
                final long queryLaunches = queryPool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) - launchesBefore;
                final long ownerMounts = ownerPool.getFiberRuntime().getMountCount() - ownerMountsBefore;
                Assert.assertTrue(
                        "expected claim-mode batching to launch far fewer than 120 worker fibers, got " + queryLaunches,
                        queryLaunches <= 32
                );
                Assert.assertTrue(
                        "expected claim-mode batching to avoid per-frame owner wakeups, got " + ownerMounts,
                        ownerMounts <= 32
                );

                // (b) All 16 query carriers blocked: owner must steal work locally and complete while workers remain blocked.
                final CountDownLatch workersBlocked = new CountDownLatch(poolWorkers);
                final CountDownLatch releaseWorkers = new CountDownLatch(1);
                for (int i = 0; i < poolWorkers; i++) {
                    Assert.assertSame(LaunchResult.LAUNCHED, queryPool.getFiberRuntime().launch(new FiberTask() {
                        @Override
                        protected boolean runStep() {
                            workersBlocked.countDown();
                            try {
                                releaseWorkers.await(15, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                            return true;
                        }
                    }));
                }
                try {
                    Assert.assertTrue("query workers did not block", workersBlocked.await(15, TimeUnit.SECONDS));
                    final StringSink stolenActual = new StringSink();
                    final CountDownLatch stolenDone = new CountDownLatch(1);
                    final AtomicReference<Throwable> stolenError = new AtomicReference<>();
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            stolenDone.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            stolenError.compareAndSet(null, th);
                        }

                        @Override
                        protected boolean runStep() {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), stolenActual);
                            } catch (Throwable th) {
                                stolenError.compareAndSet(null, th);
                            }
                            return true;
                        }
                    }));
                    Assert.assertTrue("owner stalled instead of stealing while query pool was busy", stolenDone.await(15, TimeUnit.SECONDS));
                    if (stolenError.get() != null) {
                        throw new AssertionError("busy-pool owner fiber failed", stolenError.get());
                    }
                    TestUtils.assertEquals(expected, stolenActual);
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                } finally {
                    releaseWorkers.countDown();
                }
            } finally {
                ownerPool.halt();
                queryPool.halt();
            }
        });
    }

    @Test
    public void testMemoryLimitAtEveryStage() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT ('k' || (x % 20_000))::VARCHAR v, x,"
                    + " timestamp_sequence(0, 100_000) ts FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String query = "SELECT * FROM tab WHERE x > 1 LATEST ON ts PARTITION BY v";
            // A limit that grows by a fourth at a time runs out at each stage in turn: the maps of the reduce,
            // the shards of the merge, the row ids and the rows read back. Every stage frees what it took.
            int breachCount = 0;
            int successCount = 0;
            for (long limit = 64 * 1024; limit < 64 * 1024 * 1024; limit += limit / 4) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertAsync(factory, query);
                    long rowCount = 0;
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.assertEquals(20_000, rowCount);
                    successCount++;
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    breachCount++;
                }
            }
            Assert.assertTrue(breachCount > 0);
            Assert.assertTrue(successCount > 0);
        });
    }

    @Test
    public void testMultiFrameFilteredParquetUnretainedLocalScans() throws Exception {
        // M1 coverage: exercise buildLocalFrames() with !isSingleFrame && !isRetained && hasFilter
        // && isParquetFrame across all three production triggers (small >4-frame table, cached factory
        // toggled to serial via dynamic reload, and filtered Parquet parallel-to-local OOM fallback),
        // including selective late materialization and SCATTERED parent hint restoration.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 200);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_mf_small (k VARCHAR, f LONG, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 6; day++) {
                execute("INSERT INTO tab_mf_small SELECT ('k' || (x % 20))::VARCHAR, x % 15, ('p_' || x)::VARCHAR,"
                        + " timestamp_sequence('2024-01-0" + day + "', 60_000_000L) FROM long_sequence(60)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_mf_small CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            execute("CREATE TABLE tab_mf_large (k VARCHAR, f LONG, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String pad = "p".repeat(64);
            for (int day = 1; day <= 6; day++) {
                execute("INSERT INTO tab_mf_large SELECT ('" + pad + "_' || (x % 600))::VARCHAR, x % 20, ('val_' || x)::VARCHAR,"
                        + " timestamp_sequence('2024-01-0" + day + "', 60_000_000L) FROM long_sequence(1_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_mf_large CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            withPool(ctx -> {
                // 1. Small >4-frame filtered Parquet (360 rows <= 512) with ORDER BY (SCATTERED hint).
                final String smallOrdered = "SELECT * FROM tab_mf_small WHERE f = 7 LATEST ON ts PARTITION BY k ORDER BY payload DESC";
                final StringSink expectedSmall = new StringSink();
                ctx.setParallelLatestByEnabled(false);
                try {
                    TestUtils.printSql(engine, ctx, smallOrdered, expectedSmall);
                } finally {
                    ctx.setParallelLatestByEnabled(true);
                }
                assertQuery(smallOrdered)
                        .withContext(ctx)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expectedSmall);

                // 2. Cached factory toggled to isParallelLatestByEnabled=false over 6 filtered Parquet frames (> 512 rows).
                final String largeOrdered = "SELECT * FROM tab_mf_large WHERE f = 7 LATEST ON ts PARTITION BY k ORDER BY payload DESC";
                final StringSink expected = new StringSink();
                ctx.setParallelLatestByEnabled(false);
                try {
                    TestUtils.printSql(engine, ctx, largeOrdered, expected);
                } finally {
                    ctx.setParallelLatestByEnabled(true);
                }
                try (RecordCursorFactory factory = select(largeOrdered, ctx)) {
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, largeOrdered);
                    ctx.setParallelLatestByEnabled(false);
                    try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(32L * 1024 * 1024)) {
                        ctx.setMemoryTracker(tracker);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                            cursor.toTop();
                            actual.clear();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tracker.getUsed());
                    } finally {
                        ctx.setParallelLatestByEnabled(true);
                    }
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, atom.getFilterContext().getOwnerMemoryPool().getDecodeHint());
                }

                // 3. Parallel-to-local OOM fallback on 6 filtered Parquet frames.
                final String largeFiltered = "SELECT * FROM tab_mf_large WHERE f < 5 LATEST ON ts PARTITION BY k";
                final StringSink expectedFiltered = new StringSink();
                ctx.setParallelLatestByEnabled(false);
                try {
                    TestUtils.printSql(engine, ctx, largeFiltered, expectedFiltered);
                } finally {
                    ctx.setParallelLatestByEnabled(true);
                }
                // Find a tight limit where serial succeeds, then run parallel under it so OOM fallback triggers cleanly.
                long lo = 32 * 1024L;
                long hi = 16 * 1024 * 1024L;
                ctx.setParallelLatestByEnabled(false);
                try {
                    while (hi - lo > 32 * 1024L) {
                        final long mid = (lo + hi) >>> 1;
                        boolean ok;
                        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(mid)) {
                            ctx.setMemoryTracker(tracker);
                            try (RecordCursorFactory f = select(largeFiltered, ctx);
                                 RecordCursor c = f.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (c.hasNext()) {
                                }
                                ok = true;
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isOutOfMemory());
                                ok = false;
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals(0L, tracker.getUsed());
                        }
                        if (ok) {
                            hi = mid;
                        } else {
                            lo = mid;
                        }
                    }
                } finally {
                    ctx.setParallelLatestByEnabled(true);
                }
                try (LimitedMemoryTracker tight = new LimitedMemoryTracker(hi + 128 * 1024L)) {
                    ctx.setMemoryTracker(tight);
                    try {
                        assertQuery(largeFiltered)
                                .withContext(ctx)
                                .noLeakCheck()
                                .timestamp("ts")
                                .expectSize()
                                .withPlanContaining("Latest By workers:")
                                .returns(expectedFiltered);
                    } finally {
                        ctx.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0L, tight.getUsed());
                }
            });
        });
    }

    @Test
    public void testMultiFrameParquetRespectsCacheBudgetAndFilteredParallelism() throws Exception {
        // Multi-frame Parquet local-retention shortcut must respect cairo.sql.parquet.cache.memory.size
        // (including cache=0), avoid serializing filtered exact scans on Run 1, fall back to parallel
        // when MONOTONIC cache budget evicts decoded frames, and keep narrowRecordAtRows active on
        // evicted frames during the overflowed run.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        assertMemoryLeak(() -> {
            final String pad = "p".repeat(100);
            execute("CREATE TABLE tab_pq_budget (k STRING, v LONG, payload STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 4; day++) {
                execute("INSERT INTO tab_pq_budget SELECT ('" + pad + "_" + day + "_' || (x % 1_000))::STRING,"
                        + " x % 20, ('val_' || x)::STRING,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L) FROM long_sequence(2_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_budget CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            withPool(ctx -> {
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                final String narrowUnfiltered = "SELECT k, ts FROM tab_pq_budget LATEST ON ts PARTITION BY k";
                final String narrowFiltered = "SELECT k, v, ts FROM tab_pq_budget WHERE v = 0 LATEST ON ts PARTITION BY k";
                final String wideUnfiltered = "SELECT * FROM tab_pq_budget LATEST ON ts PARTITION BY k";

                // 1. cache=0: 4-frame Parquet scan must dispatch parallel rather than running locally with no cache.
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 0L);
                try (RecordCursorFactory factory = select(narrowUnfiltered, ctx)) {
                    assertAsync(factory, narrowUnfiltered);
                    final long reduceBefore = reducePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, narrowUnfiltered);
                    Assert.assertTrue(
                            "cache=0 must dispatch parallel instead of local retained scan",
                            reducePubSeq.current() > reduceBefore
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 2 * 1024 * 1024L);
                }

                // 2. Tight cache budget (2 MiB total -> 512 KiB MONOTONIC budget, fits < 2 wide-STRING frames):
                try {
                    // 2a. Filtered exact scan dispatches parallel immediately on Run 1.
                    try (RecordCursorFactory factory = select(narrowFiltered, ctx)) {
                        assertAsync(factory, narrowFiltered);
                        final long reduceBefore = reducePubSeq.current();
                        assertFactoryMatchesSerial(factory, ctx, narrowFiltered);
                        Assert.assertTrue(
                                "filtered 4-frame Parquet scan must dispatch parallel on Run 1",
                                reducePubSeq.current() > reduceBefore
                        );
                    }

                    // 2b. Unfiltered narrow scan overflows MONOTONIC cache on Run 1 -> marks overflowed,
                    // installs row-filtered fallback for evicted frames, and switches to parallel on Run 2.
                    try (RecordCursorFactory factory = select(narrowUnfiltered, ctx)) {
                        assertAsync(factory, narrowUnfiltered);
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, narrowUnfiltered);
                        final StringSink expected = new StringSink();
                        ctx.setParallelLatestByEnabled(false);
                        try {
                            TestUtils.printSql(engine, ctx, narrowUnfiltered, expected);
                        } finally {
                            ctx.setParallelLatestByEnabled(true);
                        }

                        long reduceBefore = reducePubSeq.current();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        }
                        Assert.assertEquals("Run 1 narrow unfiltered starts locally", reduceBefore, reducePubSeq.current());
                        Assert.assertTrue("Run 1 cache eviction must mark localSmallDecodedOverflowed", atom.isLocalSmallDecodedOverflowed());
                        Assert.assertFalse("Run 1 cache eviction must clear preferLocalSmallDecoded", atom.isPreferLocalSmallDecoded());

                        reduceBefore = reducePubSeq.current();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        }
                        Assert.assertTrue(
                                "Run 2 must dispatch parallel after Run 1 overflowed MONOTONIC cache",
                                reducePubSeq.current() > reduceBefore
                        );
                    }

                    // 2c. Wide scan (SELECT *, K = 4,000, 20*K >= 8,000) runs parallel on Run 1, observes
                    // cache eviction at close(), keeps preferLocalSmallDecoded=false, and stays parallel on Run 2.
                    try (RecordCursorFactory factory = select(wideUnfiltered, ctx)) {
                        assertAsync(factory, wideUnfiltered);
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, wideUnfiltered);
                        final StringSink expected = new StringSink();
                        ctx.setParallelLatestByEnabled(false);
                        try {
                            TestUtils.printSql(engine, ctx, wideUnfiltered, expected);
                        } finally {
                            ctx.setParallelLatestByEnabled(true);
                        }

                        long reduceBefore = reducePubSeq.current();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        }
                        Assert.assertTrue("Run 1 wide scan must run parallel", reducePubSeq.current() > reduceBefore);
                        Assert.assertFalse("wide scan that overflowed cache must not enable preferLocalSmallDecoded", atom.isPreferLocalSmallDecoded());
                        Assert.assertTrue("wide scan that overflowed cache must mark localSmallDecodedOverflowed", atom.isLocalSmallDecodedOverflowed());

                        reduceBefore = reducePubSeq.current();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        }
                        Assert.assertTrue("Run 2 wide scan must remain parallel", reducePubSeq.current() > reduceBefore);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 128 * 1024 * 1024L);
                }
            });
        });
    }

    @Test
    public void testOomFallbackMatchesSerialVarcharFootprintAndSkipsRepeatedParallelBreaches() throws Exception {
        // D4/D5 regression:
        // - D4: local OOM fallback uses key-only OrderedMap so high-cardinality VARCHAR queries
        //   succeed at the serial memory footprint (where UnorderedVarcharMap rehashing breaches).
        // - D5: after a cached factory falls back on OOM, subsequent executions at the same or
        //   tighter memory limit skip the doomed parallel pass (0 dispatches), and resume
        //   parallel execution once headroom rises.
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_d4_d5 AS (SELECT ('ORD-' || (x % 100_000))::VARCHAR k, x,"
                    + " timestamp_sequence('2024-01-01', 432_000L) ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT * FROM tab_d4_d5 LATEST ON ts PARTITION BY k",
                    "SELECT * FROM tab_d4_d5 WHERE x > 0 LATEST ON ts PARTITION BY k"
            };

            withPool(ctx -> {
                for (String query : queries) {
                    final StringSink expected = new StringSink();
                    // Measure exact serial peak memory for the 100K-key VARCHAR query.
                    long lo = 1024 * 1024L;
                    long hi = 32 * 1024 * 1024L;
                    ctx.setParallelLatestByEnabled(false);
                    try {
                        TestUtils.printSql(engine, ctx, query, expected);
                        while (hi - lo > 64 * 1024L) {
                            final long mid = (lo + hi) >>> 1;
                            boolean isOk;
                            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(mid)) {
                                ctx.setMemoryTracker(tracker);
                                try (RecordCursorFactory f = select(query, ctx)) {
                                    final RecordCursorFactory inner = f instanceof QueryProgress ? f.getBaseFactory() : f;
                                    try (RecordCursor c = inner.getCursor(ctx)) {
                                        //noinspection StatementWithEmptyBody
                                        while (c.hasNext()) {
                                        }
                                        isOk = true;
                                    }
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isOutOfMemory());
                                    isOk = false;
                                } finally {
                                    ctx.setMemoryTracker(null);
                                }
                                Assert.assertEquals(0L, tracker.getUsed());
                            }
                            if (isOk) {
                                hi = mid;
                            } else {
                                lo = mid;
                            }
                        }
                    } finally {
                        ctx.setParallelLatestByEnabled(true);
                    }

                    final long tightLimit = hi + 256 * 1024L;
                    final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        assertAsync(factory, query);
                        final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;

                        // Run 1 at tightLimit (~1.03x serial peak): parallel breaches OOM, falls back to
                        // key-only OrderedMap, and succeeds matching serial (D4).
                        final long pubBeforeRun1 = reducePubSeq.current();
                        try (LimitedMemoryTracker tight = new LimitedMemoryTracker(tightLimit)) {
                            ctx.setMemoryTracker(tight);
                            try (RecordCursor cursor = inner.getCursor(ctx)) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, inner.getMetadata(), actual);
                                TestUtils.assertEquals(expected, actual);
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals(0L, tight.getUsed());
                        }
                        Assert.assertTrue("Run 1 should attempt parallel dispatch before OOM fallback", reducePubSeq.current() > pubBeforeRun1);

                        // Runs 2..4 on the same cached factory at the same limit must skip parallel dispatch
                        // altogether instead of repeating failed parallel passes (D5).
                        final long pubBeforeCached = reducePubSeq.current();
                        for (int run = 0; run < 3; run++) {
                            try (LimitedMemoryTracker tight = new LimitedMemoryTracker(tightLimit)) {
                                ctx.setMemoryTracker(tight);
                                try (RecordCursor cursor = inner.getCursor(ctx)) {
                                    long count = 0;
                                    while (cursor.hasNext()) {
                                        count++;
                                    }
                                    Assert.assertEquals(100_000L, count);
                                } finally {
                                    ctx.setMemoryTracker(null);
                                }
                                Assert.assertEquals(0L, tight.getUsed());
                            }
                        }
                        Assert.assertEquals(
                                "cached executions at the same tight limit must skip doomed parallel dispatch",
                                pubBeforeCached,
                                reducePubSeq.current()
                        );

                        // Run 5 with generous headroom must resume parallel execution cleanly.
                        final long pubBeforeGenerous = reducePubSeq.current();
                        try (LimitedMemoryTracker generous = new LimitedMemoryTracker(128L * 1024 * 1024)) {
                            ctx.setMemoryTracker(generous);
                            try (RecordCursor cursor = inner.getCursor(ctx)) {
                                long count = 0;
                                while (cursor.hasNext()) {
                                    count++;
                                }
                                Assert.assertEquals(100_000L, count);
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals(0L, generous.getUsed());
                        }
                        Assert.assertTrue(
                                "increasing memory headroom must resume parallel dispatch",
                                reducePubSeq.current() > pubBeforeGenerous
                        );
                    }
                }
            });
        });
    }

    @Test
    public void testParallelOomFallsBackToLocalSingleMapScan() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            // 8 partitions x 10,000 rows with 20,000 recurring STRING keys (OrderedMap):
            // 8-worker parallel sharding replicates recurring keys across fragments + destShards
            // (~25-40 MiB), while a single-map backward scan fits well under 6 MiB.
            execute("CREATE TABLE tab_oom_fb AS (SELECT ('dev_key_' || (x % 20_000))::STRING s, x,"
                    + " timestamp_sequence('2024-01-01', 10_000_000L) ts FROM long_sequence(80_000)) TIMESTAMP(ts) PARTITION BY DAY");

            final TestWorkerPool pool = new TestWorkerPool(8, WorkerPoolMode.FIBER_HOST);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start(LOG);
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 8)) {
                for (String query : new String[]{
                        "SELECT * FROM tab_oom_fb LATEST ON ts PARTITION BY s",
                        "SELECT * FROM tab_oom_fb WHERE x > 10 LATEST ON ts PARTITION BY s"
                }) {
                    final StringSink expected = new StringSink();
                    ctx.setParallelLatestByEnabled(false);
                    TestUtils.printSql(engine, ctx, query, expected);
                    ctx.setParallelLatestByEnabled(true);

                    try (RecordCursorFactory factory = select(query, ctx)) {
                        assertAsync(factory, query);
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);

                        // Under a 6 MiB per-query limit, 8-worker sharded parallel execution breaches
                        // and must fall back cleanly to the single-map backward local scan and succeed.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6 * 1024 * 1024L);
                        try {
                            assertFactory(factory).withContext(ctx).timestamp("ts").expectSize().returns(expected);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                        Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());

                        // A limit smaller than even the single-map scan still reports OOM cleanly
                        // and leaves the cached factory reusable.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024L);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected OOM when even serial fallback exceeds 64 KiB on " + query);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                        Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                        assertFactoryMatchesSerial(factory, ctx, query);
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testMidFrameShardingAndIdleFragments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100);
        assertMemoryLeak(() -> {
            // Two partitions of 10,000 rows each exceed the 4,096-row mid-frame sharding check interval
            // and cross the 100-key threshold mid-frame. With 4 workers and 2 frames, at least 2 worker
            // fragments stay idle and must never allocate shards.
            execute("CREATE TABLE tab (v STRING, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab SELECT ('k' || (x % 5_000))::STRING, x, timestamp_sequence(0, 1_000_000) FROM long_sequence(10_000)");
            execute("INSERT INTO tab SELECT ('k' || (x % 5_000))::STRING, x + 10_000, timestamp_sequence(86_400_000_000, 1_000_000) FROM long_sequence(10_000)");

            withPool(ctx -> {
                // Keep each 10,000-row partition as a single frame so both frames exceed the 4,096-row
                // mid-frame sharding check and at least 3 of the 5 slots stay idle.
                ctx.changePageFrameSizes(10_000, 10_000);
                try {
                    for (String query : new String[]{
                            "SELECT * FROM tab LATEST ON ts PARTITION BY v",
                            "SELECT * FROM tab WHERE x > 0 LATEST ON ts PARTITION BY v"
                    }) {
                        try (RecordCursorFactory factory = select(query, ctx)) {
                            assertAsync(factory, query);
                            final StringSink expected = new StringSink();
                            ctx.setParallelLatestByEnabled(false);
                            try {
                                TestUtils.printSql(engine, ctx, query, expected);
                            } finally {
                                ctx.setParallelLatestByEnabled(true);
                            }
                            final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                            final long mergePubBefore = mergePubSeq.current();
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(query + " should merge shards", mergePubSeq.current() > mergePubBefore);
                                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                                int shardedFragments = 0;
                                int idleUnsharded = 0;
                                for (int slot = -1; slot < WORKER_COUNT; slot++) {
                                    final GroupByMapFragment fragment = atom.getFragment(slot);
                                    if (fragment.getShards().size() == 0) {
                                        idleUnsharded++;
                                    } else {
                                        Assert.assertEquals(GroupByMapFragment.NUM_SHARDS, fragment.getShards().size());
                                        shardedFragments++;
                                    }
                                }
                                Assert.assertTrue("expected at least one sharded fragment", shardedFragments > 0);
                                Assert.assertTrue("expected at least one idle unsharded fragment", idleUnsharded > 0);
                            }
                            // Second execution verifies exact parity with serial on the reused factory.
                            assertFactory(factory).withContext(ctx).timestamp("ts").expectSize().returns(expected);
                        }
                    }
                    // Multi-frame filtered query with zero matching rows exercises the empty unsharded path.
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE x < 0 LATEST ON ts PARTITION BY v");
                } finally {
                    ctx.restoreToDefaultPageFrameSizes();
                }
            });
        });
    }

    @Test
    public void testParquetColumnTypeCasts() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT rnd_int(0, 9, 0)::VARCHAR n, rnd_varchar('a', 'b', 'c', null) k, x,"
                    + " timestamp_sequence(0, 10_000_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO tab(ts) VALUES ('1971-01-01')");
            execute("ALTER TABLE tab CONVERT PARTITION TO PARQUET WHERE ts < '1971-01-01'");
            // The Parquet partitions keep n as text, which a read parses to LONG, so the workers filter those
            // frames in Java and the native one with the compiled filter.
            execute("ALTER TABLE tab ALTER COLUMN n TYPE LONG");
            execute("INSERT INTO tab SELECT rnd_long(0, 9, 0), rnd_varchar('a', 'b', 'c', null), x + 2_000,"
                    + " timestamp_sequence('1971-01-01T01', 10_000_000) FROM long_sequence(100)");
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                final String query = "SELECT * FROM tab WHERE n > 3 LATEST ON ts PARTITION BY k";
                assertQuery(query).noLeakCheck().assertsPlanContaining("Async JIT Latest By");
                assertParallelMatchesSerial(sqlExecutionContext, query);
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE ts < '1971-01-01' AND n > 3 LATEST ON ts PARTITION BY k");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE x > 10 LATEST ON ts PARTITION BY n");
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY n, k");
                // Narrow projections where every projected column is in scanColumnIndexes leave no undecoded
                // columns, so hasColumnTops() is false and hasColumnTypeCasts() is the sole JIT guard.
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT n, k FROM tab WHERE n > 3 LATEST ON ts PARTITION BY k", false, true);
                assertParallelMatchesSerial(sqlExecutionContext, "SELECT n FROM tab WHERE n > 3 LATEST ON ts PARTITION BY n", false, true);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testParquetDecodeHintDefaultsToMonotonicAndHonorsParentHint() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 64);
        assertMemoryLeak(() -> {
            createMatrixTable(500);
            execute("INSERT INTO tab(ts) VALUES ('1971-01-01')");
            execute("ALTER TABLE tab CONVERT PARTITION TO PARQUET WHERE ts < '1971-01-01'");
            final String query = "SELECT * FROM tab WHERE ts < '1971-01-01' LATEST ON ts PARTITION BY c_varchar";
            final long fullBudget = configuration.getSqlParquetCacheMemorySize();
            try (RecordCursorFactory factory = select(query)) {
                assertAsync(factory, query);
                final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, query))
                        .getFilterContext()
                        .getOwnerMemoryPool();
                // Standalone scan emits rows in ascending row-id order, so it defaults to MONOTONIC (25% budget).
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(ParquetDecodeHint.MONOTONIC, ownerPool.getDecodeHint());
                    Assert.assertEquals(fullBudget >>> 2, ownerPool.getEffectiveBudgetBytes());
                }
                // A parent hint set before the first hasNext() must survive buildRows()'s initMemoryPools().
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, ownerPool.getDecodeHint());
                    Assert.assertEquals(fullBudget, ownerPool.getEffectiveBudgetBytes());
                }
                // Reopening the cached factory resets the hint to MONOTONIC.
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(ParquetDecodeHint.MONOTONIC, ownerPool.getDecodeHint());
                    Assert.assertEquals(fullBudget >>> 2, ownerPool.getEffectiveBudgetBytes());
                }
            }
        });
    }

    @Test
    public void testParquetOrderByLimitForwardsSetRecordAtRows() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 200);
        // Keep only a couple of full row groups in cache so Phase 1 evicts earlier frames before Phase 2 emit.
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256 * 1024);
        assertMemoryLeak(() -> {
            // 10 Parquet frames x 200 rows; 80% distinct keys per frame so AsyncLatestByRecordCursor's own
            // setRecordAtRows(this) bails out (>= 50%), relying on the parent ORDER BY ... LIMIT to narrow Phase 2.
            execute("CREATE TABLE tab_pq_lim (k INT, sort_col LONG, s1 STRING, s2 STRING, ts TIMESTAMP)"
                    + " TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String pad = "p".repeat(120);
            for (int day = 0; day < 10; day++) {
                final long baseTs = day * 86_400_000_000L;
                execute("INSERT INTO tab_pq_lim SELECT"
                        + " (" + (day * 160) + " + (x % 160))::INT,"
                        + " CASE WHEN x = 170 THEN " + day + " ELSE 1_000_000 + x END,"
                        + " '" + pad + "' || x,"
                        + " '" + pad + "' || (x + 1),"
                        + " timestamp_sequence(" + baseTs + ", 1_000_000L)"
                        + " FROM long_sequence(200)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_lim CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            final String query = "SELECT * FROM tab_pq_lim LATEST ON ts PARTITION BY k ORDER BY sort_col LIMIT 5";
            assertParallelMatchesSerial(sqlExecutionContext, query, false, false);
            try (RecordCursorFactory factory = select(query)) {
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(5, count);
                    // Frame 0 was evicted during Phase 1 and re-decoded in Phase 2 using the parent LIMIT's
                    // narrowed row set: an undeclared row in frame 0 must read as NULL.
                    final PageFrameMemoryRecord probe = atom.getOwnerRecordB();
                    ownerPool.navigateTo(0, probe);
                    probe.setRowIndex(1);
                    Assert.assertEquals(Numbers.INT_NULL, probe.getInt(0));
                }
            }
        });
    }

    @Test
    public void testParquetOrderByPreservesWarmRowFilteredBuffers() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        assertMemoryLeak(() -> {
            // 6 Parquet partitions x 1,000 rows, 100 distinct keys (10% survival < 50% threshold),
            // 4 projected columns so Pass 1 does not cover full projection.
            execute("CREATE TABLE tab_pq_ob (k VARCHAR, sort_col LONG, payload STRING, ts TIMESTAMP)"
                    + " TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 0; day < 6; day++) {
                final long baseTs = day * 86_400_000_000L;
                execute("INSERT INTO tab_pq_ob SELECT"
                        + " ('k' || (x % 100))::VARCHAR,"
                        + " ((x * 31) % 1_000) + " + (day * 1_000) + ","
                        + " 'payload_' || x,"
                        + " timestamp_sequence(" + baseTs + ", 1_000_000L)"
                        + " FROM long_sequence(1_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_ob CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            // Deterministic owner-only decode counts (no worker pool, so owner reduces every frame):
            // 1. All 100 winning rows come from partition 5:
            //    6 key-only reduce decodes + 1 Phase-1 row-filtered readback decode + 0 Phase-2 re-decodes = 7.
            final String multiAll = "SELECT * FROM tab_pq_ob LATEST ON ts PARTITION BY k ORDER BY sort_col";
            assertParallelMatchesSerial(sqlExecutionContext, multiAll, false, false);
            try (RecordCursorFactory factory = select(multiAll)) {
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, multiAll);
                final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(100L, count);
                    Assert.assertEquals("warm Phase-1 row-filtered buffer must not be evicted", 7L, ownerPool.getDecodeCount());
                }
            }

            // 2. Multi-partition with distinct keys per partition (600 winning rows across 6 partitions):
            //    6 key-only reduce decodes + 6 Phase-1 row-filtered readback decodes + 0 Phase-2 re-decodes = 12
            //    (vs 18 without warm buffer preservation).
            execute("CREATE TABLE tab_pq_ob6 (k VARCHAR, sort_col LONG, payload STRING, ts TIMESTAMP)"
                    + " TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 0; day < 6; day++) {
                final long baseTs = day * 86_400_000_000L;
                execute("INSERT INTO tab_pq_ob6 SELECT"
                        + " ('d" + day + "_k' || (x % 100))::VARCHAR,"
                        + " (((x * 37) % 1_000) * 10) + " + day + ","
                        + " 'payload_' || x,"
                        + " timestamp_sequence(" + baseTs + ", 1_000_000L)"
                        + " FROM long_sequence(1_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_ob6 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            for (String query : new String[]{
                    "SELECT * FROM tab_pq_ob6 LATEST ON ts PARTITION BY k ORDER BY sort_col",
                    "SELECT * FROM tab_pq_ob6 LATEST ON ts PARTITION BY k ORDER BY sort_col LIMIT 10"
            }) {
                assertParallelMatchesSerial(sqlExecutionContext, query, false, false);
                try (RecordCursorFactory factory = select(query)) {
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(query.contains("LIMIT 10") ? 10L : 600L, count);
                        Assert.assertEquals("warm Phase-1 row-filtered buffers must not be evicted for " + query, 12L, ownerPool.getDecodeCount());
                    }
                }
            }

            // 3. Single exact Parquet partition (<50% survival, >=3 projected columns):
            //    Pass 1 decodes key column (1 decode) + Phase 1 decodes row-filtered (1 decode) + 0 Phase-2 = 2 decodes, not 3.
            final String singlePart = "SELECT * FROM tab_pq_ob6 WHERE ts < '1970-01-02' LATEST ON ts PARTITION BY k ORDER BY sort_col";
            assertParallelMatchesSerial(sqlExecutionContext, singlePart, false, false);
            try (RecordCursorFactory factory = select(singlePart)) {
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, singlePart);
                final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(100L, count);
                    Assert.assertEquals("single-partition ORDER BY must not re-decode warm row-filtered buffer", 2L, ownerPool.getDecodeCount());
                }
            }

            // 4. Calling setRecordAtRows(null) and subsequent non-null setRecordAtRows() resets
            //    row-filtered state cleanly, and multi-worker parallel execution matches serial.
            final String directQuery = "SELECT * FROM tab_pq_ob6 WHERE ts < '1970-01-02' LATEST ON ts PARTITION BY k";
            try (RecordCursorFactory factory = select(directQuery);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                cursor.setRecordAtRows(null);
                cursor.setRecordAtRows((target, cache) -> target.add(Rows.toRowID(0, 999)));
                cursor.toTop();
                long count = 0;
                while (cursor.hasNext()) {
                    count++;
                }
                Assert.assertEquals(100L, count);
            }
            withPool(ctx -> {
                assertParallelMatchesSerial(ctx, multiAll, false, false);
                assertParallelMatchesSerial(ctx, "SELECT * FROM tab_pq_ob6 LATEST ON ts PARTITION BY k ORDER BY sort_col", false, false);
                assertParallelMatchesSerial(ctx, "SELECT * FROM tab_pq_ob6 LATEST ON ts PARTITION BY k ORDER BY sort_col LIMIT 10", false, false);
            });
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 64);
        assertMemoryLeak(() -> {
            createMatrixTable(2_000);
            execute("INSERT INTO tab(ts) VALUES ('1971-01-01')");
            execute("ALTER TABLE tab CONVERT PARTITION TO PARQUET WHERE ts < '1971-01-01'");
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String key : new String[]{"c_varchar", "c_varchar_long", "c_long", "c_str", "c_uuid"}) {
                        assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY " + key);
                        // A selective filter makes the workers decode the filter columns first and the keys after.
                        for (int i = 0; i < 3; i++) {
                            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_long = 7 LATEST ON ts PARTITION BY " + key);
                        }
                        assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_long > 1 AND ts < '1970-01-01T08' LATEST ON ts PARTITION BY " + key);
                    }
                    assertParallelMatchesSerial(sqlExecutionContext, "SELECT c_varchar, c_long, ts FROM tab WHERE c_int = 3 LATEST ON ts PARTITION BY c_varchar, c_sym");
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testParquetPartitionsUnderSort() throws Exception {
        assertMemoryLeak(() -> {
            // 100 rows of 20 keys on the first day, and 100 rows of 10 keys on the second: the second day holds 10
            // winning rows of 100, so its Parquet frame decodes only those. A WAL table converts every partition,
            // the active one included; a non-WAL table keeps its active partition native, which the filter on the
            // timestamp leaves out. Either way the cursor reads its last row from that frame, then the sort above
            // reads the rows back.
            execute("CREATE TABLE tw (k INT, v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tn (k INT, v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (String table : new String[]{"tw", "tn"}) {
                execute("INSERT INTO " + table + " SELECT x % 20, 'v' || x, x,"
                        + " timestamp_sequence('2024-01-01', 600_000_000L) FROM long_sequence(100)");
                execute("INSERT INTO " + table + " SELECT x % 10, 'v' || (x + 100), x + 100,"
                        + " timestamp_sequence('2024-01-02', 600_000_000L) FROM long_sequence(100)");
            }
            execute("INSERT INTO tn VALUES (0, 'v201', 201, '2024-01-03')");
            drainWalQueue();
            execute("ALTER TABLE tw CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            execute("ALTER TABLE tn CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            drainWalQueue();
            for (String from : new String[]{"tw", "tn WHERE ts < '2024-01-03'"}) {
                final String latest = "SELECT * FROM " + from + " LATEST ON ts PARTITION BY k";
                assertParallelMatchesSerial(sqlExecutionContext, latest + " ORDER BY ts DESC", false, false);
                assertParallelMatchesSerial(sqlExecutionContext, latest + " ORDER BY v", false, false);
                assertParallelMatchesSerial(sqlExecutionContext, latest + " ORDER BY ts DESC LIMIT 5", false, false);
                // a projection with a function between the sort and the LATEST ON passes the declaration on
                assertParallelMatchesSerial(
                        sqlExecutionContext,
                        "SELECT 'x' s, k + 1 k1, v, ts FROM (" + latest + ") ORDER BY ts DESC",
                        false,
                        false
                );
            }
        });
    }

    @Test
    public void testParquetRowFilteredReadbackEngaged() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 300);
        assertMemoryLeak(() -> {
            // 2 Parquet partitions of 300 rows each (600 > local scan threshold) with only 5 distinct keys (< 50%),
            // so parallel scan + readback must engage row-filtered decoding via copyParquetRowIdsTo().
            execute("CREATE TABLE tab_pq_rf (k VARCHAR, payload LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tab_pq_rf SELECT ('k' || (x % 5))::VARCHAR, x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(300)");
            execute("INSERT INTO tab_pq_rf SELECT ('k' || (x % 5))::VARCHAR, x + 1_000,"
                    + " timestamp_sequence('2024-01-02', 1_000_000L) FROM long_sequence(300)");
            drainWalQueue();
            execute("ALTER TABLE tab_pq_rf CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            final String query = "SELECT * FROM tab_pq_rf LATEST ON ts PARTITION BY k";
            assertParallelMatchesSerial(sqlExecutionContext, query);
            try (RecordCursorFactory factory = select(query)) {
                assertAsync(factory, query);
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    // Winning rows are the last 5 rows of frame 1 (rows 295..299); row 0 of frame 1 is undeclared
                    // and must read as NULL when row-filtered Parquet decoding is active.
                    final Record recB = cursor.getRecordB();
                    cursor.recordAt(recB, Rows.toRowID(1, 0));
                    Assert.assertEquals(Numbers.LONG_NULL, recB.getLong(1));
                }
                Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
            }
        });
    }

    @Test
    public void testPartialJitFilter() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                final String[] queries = {
                        "SELECT * FROM tab WHERE c_long > 2 AND c_varchar_long LIKE 'lon%' LATEST ON ts PARTITION BY c_varchar",
                        "SELECT * FROM tab WHERE c_varchar_long LIKE 'lon%' AND c_long > 2 LATEST ON ts PARTITION BY c_varchar",
                        "SELECT * FROM tab WHERE c_varchar_long ~ '.*long.*' AND c_long > 2 LATEST ON ts PARTITION BY c_varchar"
                };
                withPool(ctx -> {
                    ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    for (String query : queries) {
                        try (RecordCursorFactory factory = select(query, ctx)) {
                            final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                            final CompiledFilter compiledFilter = atom.getFilterContext().getCompiledFilter();
                            Assert.assertNotNull(query, compiledFilter);
                            Assert.assertTrue("expected partial JIT filter: " + query, compiledFilter.isPartial());
                            assertFactoryMatchesSerial(factory, ctx, query);
                        }
                        // Also exercise the single-frame local path with partial JIT.
                        ctx.changePageFrameSizes(10_000, 100_000);
                        try {
                            assertParallelMatchesSerial(ctx, query);
                        } finally {
                            ctx.restoreToDefaultPageFrameSizes();
                        }
                    }
                });
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testPlanJavaFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT * FROM tab WHERE v LIKE '%a%' LATEST ON ts PARTITION BY v")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Latest By workers: 1
                              keys: [v]
                              filter: v like %a%
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);
        });
    }

    @Test
    public void testPlanJitFilter() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                assertQuery("SELECT * FROM tab WHERE x > 1 AND ts > '2024-01-01' LATEST ON ts PARTITION BY v")
                        .noLeakCheck()
                        .assertsPlan("""
                                Async JIT Latest By workers: 1
                                  keys: [v]
                                  filter: 1<x
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: tab
                                          intervals: [("2024-01-01T00:00:00.000001Z","MAX")]
                                """);
                // The LATEST ON JIT switch governs the parallel factory too.
                setProperty(PropertyKey.CAIRO_SQL_LATEST_BY_JIT_ENABLED, "false");
                assertQuery("SELECT * FROM tab WHERE x > 1 LATEST ON ts PARTITION BY v")
                        .noLeakCheck()
                        .assertsPlan("""
                                Async Latest By workers: 1
                                  keys: [v]
                                  filter: 1<x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab
                                """);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testPlanKeyShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, s2 SYMBOL, v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT * FROM tab LATEST ON ts PARTITION BY v, s")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Latest By workers: 1
                              keys: [v, s]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);
            // The scans over symbol keys only stop once they have found every key, so they stay serial.
            assertQuery("SELECT * FROM tab LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .assertsPlan("""
                            LatestByDeferredListValuesFiltered
                                Frame backward scan on: tab
                            """);
            assertQuery("SELECT * FROM tab LATEST ON ts PARTITION BY s, s2")
                    .noLeakCheck()
                    .assertsPlanContaining("LatestByAllSymbolsFiltered", "Frame backward scan on: tab");
            // With the switch off, the other keys take the serial scan.
            sqlExecutionContext.setParallelLatestByEnabled(false);
            assertQuery("SELECT * FROM tab LATEST ON ts PARTITION BY v")
                    .noLeakCheck()
                    .assertsPlan("""
                            LatestByAllFiltered
                                Row backward scan
                                Frame backward scan on: tab
                            """);
        });
    }

    @Test
    public void testRandomAccessAndSize() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            final String latest = "(SELECT * FROM tab WHERE c_long > 2 LATEST ON ts PARTITION BY c_varchar_long)";
            // A sort over the result reads its rows back by row id.
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM " + latest + " ORDER BY c_long, ts", false, false);
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM " + latest + " ORDER BY ts DESC", false, false);
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM " + latest + " LIMIT -2", true, true);
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM " + latest + " LIMIT 1, 3", true, false);
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT count() FROM " + latest, false, true);
            assertParallelMatchesSerial(
                    sqlExecutionContext,
                    "SELECT a.c_varchar_long, a.c_long, b.c_long FROM " + latest + " a JOIN " + latest
                            + " b ON a.c_varchar_long = b.c_varchar_long ORDER BY a.c_varchar_long",
                    false,
                    false
            );
        });
    }

    @Test
    public void testRefreshContextFollowsItsParallelSwitch() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isParallel : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, String.valueOf(isParallel));
                try (MatViewRefreshSqlExecutionContext ctx = new MatViewRefreshSqlExecutionContext(engine, WORKER_COUNT)) {
                    Assert.assertEquals(isParallel, ctx.isParallelLatestByEnabled());
                }
            }
        });
    }

    @Test
    public void testReusedShardedFactoryLowCardinalityDoesNotShard() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_card (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Days 1-2: 20,000 distinct keys across 2 partitions -> shards and arms shardedHint.
            execute("INSERT INTO tab_card SELECT ('hi_' || (x % 20_000))::VARCHAR, x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(20_000)");
            execute("INSERT INTO tab_card SELECT ('hi_' || (x % 20_000))::VARCHAR, x + 20_000,"
                    + " timestamp_sequence('2024-01-02', 1_000_000L) FROM long_sequence(20_000)");
            // Days 3-6: 40,000 rows (> shardingThreshold) across 4 partitions, but only 10 distinct keys.
            for (int day = 3; day <= 6; day++) {
                execute("INSERT INTO tab_card SELECT ('lo_' || (x % 10))::VARCHAR, x,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L) FROM long_sequence(10_000)");
            }

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();

                for (String query : new String[]{
                        "SELECT * FROM tab_card WHERE ts >= :lo AND ts < :hi LATEST ON ts PARTITION BY v",
                        "SELECT * FROM tab_card WHERE ts >= :lo AND ts < :hi AND x >= 0 LATEST ON ts PARTITION BY v"
                }) {
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        assertAsync(factory, query);
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                        final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;

                        // Run 1: high-cardinality multi-frame sets shardedHint = true.
                        long mergeBefore = mergePubSeq.current();
                        assertFactoryMatchesSerial(factory, ctx, query);
                        Assert.assertTrue("run 1 should merge shards for " + query, mergePubSeq.current() > mergeBefore);

                        // Run 2: 40,000 rows across 4 partitions with only 10 distinct keys. Workers must
                        // gate eager sharding on distinct key count rather than raw row count, so no shards
                        // open, 0 merge tasks dispatch, and the query stays well under 512 KiB.
                        bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                        bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-07T00:00:00.000000Z"));
                        mergeBefore = mergePubSeq.current();
                        try (LimitedMemoryTracker tight = new LimitedMemoryTracker(512 * 1024L)) {
                            ctx.setMemoryTracker(tight);
                            try (RecordCursor cursor = inner.getCursor(ctx)) {
                                Assert.assertTrue("run 2 should inherit shardedHint", atom.isSharded());
                                long count = 0;
                                while (cursor.hasNext()) {
                                    count++;
                                }
                                Assert.assertEquals(10L, count);
                                Assert.assertFalse("run 2 must disable sharding when no worker sharded", atom.isSharded());
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals(0L, tight.getUsed());
                        }
                        Assert.assertEquals("low-cardinality run 2 must not dispatch shard merges for " + query,
                                mergeBefore, mergePubSeq.current());
                        assertFactoryMatchesSerial(factory, ctx, query);
                    }
                }
            });
        });
    }

    @Test
    public void testReusedShardedFactoryZeroMatchMultiFrame() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab SELECT ('k' || (x % 20_000))::VARCHAR, x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(20_000)");
            execute("INSERT INTO tab SELECT ('k' || (x % 20_000))::VARCHAR, x + 20_000, timestamp_sequence('2024-01-02', 1_000_000L) FROM long_sequence(20_000)");

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                final String query = "SELECT * FROM tab WHERE x > :lo LATEST ON ts PARTITION BY v";
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();

                bvs.setLong("lo", 0);
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);

                    // Run 1: high-cardinality multi-frame sets shardedHint = true and populates lastShardStats.
                    long mergeBefore = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertTrue("run 1 should merge shards", mergePubSeq.current() > mergeBefore);

                    // Run 2: multi-frame 0-match starts with sharded = true, skips mergeShards() when
                    // every fragment stayed empty/unsharded, avoids presizing 256 Run-1 destShards
                    // (succeeds under a tight 512 KiB limit), emits 0 rows, and resets shardedHint = false.
                    bvs.setLong("lo", 100_000);
                    long reduceBefore = reducePubSeq.current();
                    mergeBefore = mergePubSeq.current();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue("run 2 should inherit shardedHint", atom.isSharded());
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(0, cursor.size());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    Assert.assertTrue("run 2 should dispatch multi-frame scan", reducePubSeq.current() > reduceBefore);
                    Assert.assertEquals("run 2 must skip shard merge when all fragments are empty", mergeBefore, mergePubSeq.current());
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());

                    // Run 3: low-cardinality multi-frame stays unsharded after run 2 cleared shardedHint.
                    bvs.setLong("lo", 39_995);
                    mergeBefore = mergePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertFalse("run 3 should start unsharded", atom.isSharded());
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(5, count);
                    }
                    Assert.assertEquals("run 3 should not merge shards", mergeBefore, mergePubSeq.current());
                    assertFactoryMatchesSerial(factory, ctx, query);

                    // Run 4: re-arm shardedHint = true and lastShardStats from Run 1, then run a 1-row
                    // sparse match. Because the worker matches fewer than EAGER_SHARD_KEY_THRESHOLD
                    // keys, it stays unsharded (0 worker shards, 0 shard merges) and succeeds under 512 KiB.
                    bvs.setLong("lo", 0);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                    }
                    bvs.setLong("lo", 39_999);
                    mergeBefore = mergePubSeq.current();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue("run 4 should inherit shardedHint", atom.isSharded());
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(1, count);
                        Assert.assertFalse("run 4 should disable sharding when no fragment sharded", atom.isSharded());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    Assert.assertEquals("run 4 should skip shard merge for 1-row selective match", mergeBefore, mergePubSeq.current());
                    assertFactoryMatchesSerial(factory, ctx, query);

                    // Run 5: re-arm shardedHint = true and lastShardStats from Run 1, then run a
                    // filtered query matching 1,500 rows with 1,500 keys on one partition (> EAGER_SHARD_KEY_THRESHOLD).
                    // Sharding engages, and empty dest shards skip Run-1 presizing cleanly under 4 MiB.
                    bvs.setLong("lo", 0);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                    }
                    bvs.setLong("lo", 38_500);
                    mergeBefore = mergePubSeq.current();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue("run 5 should inherit shardedHint", atom.isSharded());
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(1_500, count);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    Assert.assertTrue("run 5 should run sharded merge for >= 1024 matching rows", mergePubSeq.current() > mergeBefore);
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });
        });
    }

    @Test
    public void testSelectiveParquetLateMaterializationUsesCompactBuffers() throws Exception {
        // D1 regression: filterAndLatestBy() and unretained multi-frame buildLocalFrames() use
        // fillWithNulls=false + PageFrameFilteredMemoryRecord so selective non-key Parquet filters
        // decode compact key buffers instead of allocating full frameRowCount null-filled arrays.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50_000);
        setProperty(PropertyKey.CAIRO_SQL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_compact_pq (k_long LONG, k_var VARCHAR, f INT, payload VARCHAR, ts TIMESTAMP)"
                    + " TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 6; day++) {
                execute("INSERT INTO tab_compact_pq SELECT x, ('key_' || (x % 1_009))::VARCHAR, (x % 5_000)::INT,"
                        + " ('p_' || x)::VARCHAR, timestamp_sequence('2024-01-0" + day + "', 1_000_000L)"
                        + " FROM long_sequence(50_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_compact_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            // Each 50,000-row frame matches only 10 rows for f = 777:
            // - filter column f (INT) decodes ~200 KiB/frame
            // - null-filled k_var (VARCHAR) would decode 50,000 * 16 = 800 KiB/frame (+ data)
            // - compact fillWithNulls=false k_var decodes 10 rows (< 1 KiB/frame)
            withPool(ctx -> {
                for (String query : new String[]{
                        "SELECT ts, k_long, payload FROM tab_compact_pq WHERE f = 777 LATEST ON ts PARTITION BY k_long",
                        "SELECT ts, k_var, payload FROM tab_compact_pq WHERE f = 777 LATEST ON ts PARTITION BY k_var",
                        "SELECT ts, k_long, k_var, payload FROM tab_compact_pq WHERE f = 777 LATEST ON ts PARTITION BY k_long, k_var"
                }) {
                    assertParallelMatchesSerial(ctx, query);
                }

                // 1. Parallel filterAndLatestBy() stays under 3 MiB across 4 workers during Pass 1
                //    without triggering OOM fallback (calculateSize triggers buildRows without Pass-2
                //    payload decode; null-filled k_var across 4 workers would require > 5.5 MiB).
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                final String keyQuery = "SELECT ts, k_var, payload FROM tab_compact_pq WHERE f = 777 LATEST ON ts PARTITION BY k_var";
                try (RecordCursorFactory factory = select(keyQuery, ctx)) {
                    assertAsync(factory, keyQuery);
                    final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    final long reduceBeforeParallel = reducePubSeq.current();
                    try (LimitedMemoryTracker parallelTracker = new LimitedMemoryTracker(3 * 1024 * 1024L)) {
                        ctx.setMemoryTracker(parallelTracker);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            counter.clear();
                            cursor.calculateSize(ctx.getCircuitBreaker(), counter);
                            Assert.assertEquals(10L, counter.get());
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, parallelTracker.getUsed());
                    }
                    Assert.assertTrue("expected parallel filterAndLatestBy() to dispatch reduce tasks", reducePubSeq.current() > reduceBeforeParallel);

                    // 2. Unretained multi-frame buildLocalFrames() (6 frames > 4 MONOTONIC frames,
                    //    forced local via setParallelLatestByEnabled(false) on the cached parallel factory)
                    //    caches up to 4 frames of filter column f (~200 KiB each) + compact k_var
                    //    (10-row aux = 160 B instead of 50,000 * 16 = 800 KiB/frame), staying under
                    //    3 MiB during Pass 1 (~2.14 MiB actual vs > 5.4 MiB with fillWithNulls=true).
                    final long reduceBeforeLocal = reducePubSeq.current();
                    ctx.setParallelLatestByEnabled(false);
                    try (LimitedMemoryTracker localTracker = new LimitedMemoryTracker(3 * 1024 * 1024L)) {
                        ctx.setMemoryTracker(localTracker);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            counter.clear();
                            cursor.calculateSize(ctx.getCircuitBreaker(), counter);
                            Assert.assertEquals(10L, counter.get());
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, localTracker.getUsed());
                    } finally {
                        ctx.setParallelLatestByEnabled(true);
                    }
                    Assert.assertEquals("expected local buildLocalFrames() without reduce dispatch", reduceBeforeLocal, reducePubSeq.current());
                }
            });
        });
    }

    @Test
    public void testSerialWithoutWorkers() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(100);
            final String query = "SELECT * FROM tab WHERE c_long > 2 LATEST ON ts PARTITION BY c_varchar";
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 0)) {
                // A context without query workers has the parallel LATEST ON off, and even when a caller turns it
                // on, a query needs the workers to run in parallel.
                Assert.assertFalse(ctx.isParallelLatestByEnabled());
                ctx.setParallelLatestByEnabled(true);
                assertQuery(query).withContext(ctx).noLeakCheck().assertsPlanContaining("LatestByAllFiltered");
            }
        });
    }

    @Test
    public void testShardAllMergesUnshardedWorkerFragment() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_SPIN_TIMEOUT, 1_000_000_000L);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        assertMemoryLeak(() -> {
            // Day 0 exceeds shardingThreshold (5,000 keys); Days 1..4 stay tiny (5 keys each, containing
            // both disjoint keys and overlapping keys with later timestamps) so workers finishing Days 1..4
            // before Day 0 crosses row 4,095 leave populated unsharded fragments for shardAll() to shard.
            execute("CREATE TABLE tab (v STRING, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab SELECT ('k' || x)::STRING, x, timestamp_sequence(0, 1_000_000) FROM long_sequence(5_000)");
            for (int day = 1; day <= 4; day++) {
                final long dayStart = day * 86_400_000_000L;
                execute("INSERT INTO tab VALUES"
                        + " ('d" + day + "_1', " + (10_000 + day * 10 + 1) + ", " + (dayStart + 1_000_000L) + "),"
                        + " ('d" + day + "_2', " + (10_000 + day * 10 + 2) + ", " + (dayStart + 2_000_000L) + "),"
                        + " ('k" + day + "', " + (20_000 + day) + ", " + (dayStart + 3_000_000L) + ")");
            }

            withPool(ctx -> {
                ctx.changePageFrameSizes(10_000, 10_000);
                try {
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab LATEST ON ts PARTITION BY v");
                    assertParallelMatchesSerial(ctx, "SELECT * FROM tab WHERE x > 0 LATEST ON ts PARTITION BY v");
                } finally {
                    ctx.restoreToDefaultPageFrameSizes();
                }
            });
        });
    }

    @Test
    public void testShardedRowsListPreSizesToTotalKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100);
        assertMemoryLeak(() -> {
            final int distinctKeys = 2_500;
            execute("CREATE TABLE tab AS (SELECT ('k' || (x % " + distinctKeys + "))::VARCHAR v, x,"
                    + " timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            withPool(ctx -> {
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final String query = "SELECT * FROM tab LATEST ON ts PARTITION BY v";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final long mergeBefore = mergePubSeq.current();
                    final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LATEST_BY_LONG_LIST);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue("expected sharded merge", mergePubSeq.current() > mergeBefore);
                        Assert.assertEquals(distinctKeys, cursor.size());
                        // rows must be pre-sized to the exact total key count across shards, not doubled per shard.
                        final long rowsMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) - memBefore;
                        Assert.assertEquals((long) distinctKeys * Long.BYTES, rowsMem);
                    }
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });
        });
    }

    @Test
    public void testShardsOfIdleWorkersStaySmall() throws Exception {
        // the page size of a small map at the server's default
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT ('k' || (x % 20_000))::STRING s, (x % 20_000)::INT i, x,"
                    + " timestamp_sequence(0, 1_000_000) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String query = "SELECT * FROM tab LATEST ON ts PARTITION BY s, i";
            final StringSink expected = new StringSink();
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 8)) {
                ctx.setParallelLatestByEnabled(false);
                TestUtils.printSql(engine, ctx, query, expected);
                ctx.setParallelLatestByEnabled(true);
                // No worker runs, so the owner holds the 20,000 keys, about a megabyte, and passes the sharding
                // threshold. The owner map and destination shards split into 256 shards for the merge (idle workers
                // stay unsharded); shards starting at a full 32 KiB page would still take 2 x 256 x 32 KiB (~16 MiB)
                // on top of the unsharded map, exceeding the 16 MiB query limit.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024 * 1024);
                assertQuery(query).withContext(ctx).noLeakCheck().withPlanContaining("Async Latest By workers: 8")
                        .timestamp("ts").expectSize().returns(expected);
            }
        });
    }

    @Test
    public void testSingleFrameStaysUnsharded() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v STRING, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab SELECT ('k' || (x % 100))::STRING, x, timestamp_sequence(0, 1_000_000) FROM long_sequence(200)");
            execute("INSERT INTO tab SELECT ('k' || (x % 100))::STRING, x + 200, timestamp_sequence(86_400_000_000, 1_000_000) FROM long_sequence(200)");

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);

                // Fresh single-frame factory with keys > shardingThreshold stays unsharded, opens no shards,
                // and runs locally on the owner without dispatching tasks to the reduce queue.
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                final String singleFrameQuery = "SELECT * FROM tab WHERE ts >= 86_400_000_000L LATEST ON ts PARTITION BY v";
                try (RecordCursorFactory factory = select(singleFrameQuery, ctx)) {
                    assertAsync(factory, singleFrameQuery);
                    final long mergePubBefore = mergePubSeq.current();
                    final long reducePubBefore = reducePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals("single-frame query must not merge shards", mergePubBefore, mergePubSeq.current());
                        Assert.assertEquals("single-frame query must not dispatch reduce tasks", reducePubBefore, reducePubSeq.current());
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, singleFrameQuery);
                        for (int slot = -1; slot < WORKER_COUNT; slot++) {
                            final GroupByMapFragment fragment = atom.getFragment(slot);
                            Assert.assertTrue(fragment.isNotSharded());
                            Assert.assertEquals(0, fragment.getShards().size());
                        }
                    }
                    assertFactoryMatchesSerial(factory, ctx, singleFrameQuery);
                }

                // Single-frame filtered queries (matching and empty) also run locally without queue dispatch.
                for (String filteredQuery : new String[]{
                        "SELECT * FROM tab WHERE ts >= 86_400_000_000L AND x > 250 LATEST ON ts PARTITION BY v",
                        "SELECT * FROM tab WHERE ts >= 86_400_000_000L AND x > 10_000 LATEST ON ts PARTITION BY v"
                }) {
                    final long reducePubBefore = reducePubSeq.current();
                    try (RecordCursorFactory factory = select(filteredQuery, ctx)) {
                        assertAsync(factory, filteredQuery);
                        assertFactoryMatchesSerial(factory, ctx, filteredQuery);
                    }
                    Assert.assertEquals("single-frame filtered query must not dispatch reduce tasks", reducePubBefore, reducePubSeq.current());
                }

                // Reused factory: multi-frame sets shardedHint=true, then single-frame disables sharding,
                // then zero-frame returns empty and resets the hint.
                final String bindQuery = "SELECT * FROM tab WHERE ts >= :lo LATEST ON ts PARTITION BY v";
                bvs.setTimestamp("lo", 0L);
                try (RecordCursorFactory factory = select(bindQuery, ctx)) {
                    assertAsync(factory, bindQuery);

                    // Run 1: 2 frames -> shards and records shardedHint=true.
                    long mergePubBefore = mergePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue("multi-frame query should merge shards", mergePubSeq.current() > mergePubBefore);
                    }
                    assertFactoryMatchesSerial(factory, ctx, bindQuery);

                    // Run 2: 1 frame on the same factory -> disables sharding despite shardedHint=true and runs locally.
                    bvs.setTimestamp("lo", 86_400_000_000L);
                    mergePubBefore = mergePubSeq.current();
                    long reducePubBefore = reducePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals("single-frame reuse must not merge shards", mergePubBefore, mergePubSeq.current());
                        Assert.assertEquals("single-frame reuse must not dispatch reduce tasks", reducePubBefore, reducePubSeq.current());
                    }
                    assertFactoryMatchesSerial(factory, ctx, bindQuery);

                    // Run 3: 0 frames on the same factory -> empty result and resets shardedHint.
                    bvs.setTimestamp("lo", 2 * 86_400_000_000L);
                    mergePubBefore = mergePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals("zero-frame reuse must not merge shards", mergePubBefore, mergePubSeq.current());
                    }
                    assertFactoryMatchesSerial(factory, ctx, bindQuery);

                    // Run 4: back to 1 frame after 0 frames -> still matches serial and stays unsharded.
                    bvs.setTimestamp("lo", 86_400_000_000L);
                    mergePubBefore = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, bindQuery);
                    Assert.assertEquals("single-frame after zero-frame must not merge shards", mergePubBefore, mergePubSeq.current());
                }

                // Single-frame Parquet partition with a selective filter exercises late materialization on the local path.
                execute("CREATE TABLE tab_pq (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO tab_pq SELECT ('k' || (x % 50))::VARCHAR, x, timestamp_sequence(0, 1_000_000) FROM long_sequence(200)");
                drainWalQueue();
                execute("ALTER TABLE tab_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String pqQuery = "SELECT * FROM tab_pq WHERE x = 150 LATEST ON ts PARTITION BY v";
                final long reducePubBefore = reducePubSeq.current();
                try (RecordCursorFactory factory = select(pqQuery, ctx)) {
                    assertAsync(factory, pqQuery);
                    for (int i = 0; i < 3; i++) {
                        assertFactoryMatchesSerial(factory, ctx, pqQuery);
                    }
                }
                Assert.assertEquals("single-frame Parquet query must not dispatch reduce tasks", reducePubBefore, reducePubSeq.current());
            });
        });
    }

    @Test
    public void testSingleFrameHighCardinalityDoesNotPoisonUnshardedPresize() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sf_presize (s STRING, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Day 1: single frame with 10,000 distinct STRING keys (well above shardingThreshold=1,000).
            execute("INSERT INTO tab_sf_presize SELECT ('key_long_payload_' || x)::STRING, x,"
                    + " timestamp_sequence('2024-01-01', 1_000L) FROM long_sequence(10_000)");
            // Days 2..5: 4 frames of 200 rows each = 800 rows (> LOCAL_SCAN_ROW_THRESHOLD=512, <= shardingThreshold), 50 keys.
            for (int day = 2; day <= 5; day++) {
                execute("INSERT INTO tab_sf_presize SELECT ('small_' || (x % 50))::STRING, x,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L) FROM long_sequence(200)");
            }

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                final String query = "SELECT * FROM tab_sf_presize WHERE ts >= :lo AND ts < :hi LATEST ON ts PARTITION BY s";
                final long d1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                final long d2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
                final long d6 = MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z");
                final long d7 = MicrosFormatUtils.parseTimestamp("2024-01-07T00:00:00.000000Z");

                bvs.setTimestamp("lo", d1);
                bvs.setTimestamp("hi", d2);
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);

                    // Run 1: single-frame high-cardinality local scan (10,000 keys, ~1.5 MiB map).
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(10_000L, count);
                    }

                    // Run 2 (Path A): 800 rows / 50 keys across 4 frames (unsharded parallel dispatch).
                    // If Run 1 poisoned lastOwnerStats with 10,000 keys / ~1 MiB heap, 4 workers + owner
                    // would allocate > 5 MiB and breach a 1 MiB per-query memory limit.
                    bvs.setTimestamp("lo", d2);
                    bvs.setTimestamp("hi", d6);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(50L, count);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }

                    // Re-run Run 1, then Run 3 (Path B): empty range followed by multi-frame run under the same 1 MiB limit.
                    bvs.setTimestamp("lo", d1);
                    bvs.setTimestamp("hi", d2);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                    }
                    bvs.setTimestamp("lo", d6);
                    bvs.setTimestamp("hi", d7);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                    bvs.setTimestamp("lo", d2);
                    bvs.setTimestamp("hi", d6);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(50L, count);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }

                    // Run 4: force an unsharded OOM, then verify retrying on the same cached factory succeeds cleanly.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // expected OOM
                        }
                        Assert.fail("expected per-query OOM under 16 KiB limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });
        });
    }

    @Test
    public void testSingleFrameParquetRetainsFullProjection() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sf_pq (k VARCHAR, s STRING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tab_sf_pq SELECT ('k' || (x % 800))::VARCHAR, 's' || x, x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(1_000)");
            drainWalQueue();
            execute("ALTER TABLE tab_sf_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            // Key-only and key+fixed-ts single-frame Parquet projections must decode frame 0 only once.
            for (String query : new String[]{
                    "SELECT k FROM tab_sf_pq LATEST ON ts PARTITION BY k",
                    "SELECT k, ts FROM tab_sf_pq LATEST ON ts PARTITION BY k"
            }) {
                assertParallelMatchesSerial(sqlExecutionContext, query, query.startsWith("SELECT k, ts"), true);
                try (RecordCursorFactory factory = select(query)) {
                    assertAsync(factory, query);
                    final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, query))
                            .getFilterContext()
                            .getOwnerMemoryPool();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(800, count);
                        Assert.assertEquals("expected single decode for " + query, 1L, ownerPool.getDecodeCount());
                    }
                }
            }
            // Adding a var-size non-key column populates remaining columns in place and retains the frame.
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT k, s FROM tab_sf_pq LATEST ON ts PARTITION BY k", false, true);
        });
    }

    @Test
    public void testSingleFrameParquetFilteredAndHighCardinalityRetainsPass1() throws Exception {
        // D5 & D7 regression: single-frame filtered Parquet (narrow and wide) and unfiltered
        // high-cardinality (K == N) wide Parquet must not discard Pass 1 and re-decode during hasNext().
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sf_d57 (k VARCHAR, x LONG, s STRING, v1 LONG, v2 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tab_sf_d57 SELECT ('k' || x)::VARCHAR, x, 'str_' || x, x * 2, x * 0.5,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(1_000)");
            drainWalQueue();
            execute("ALTER TABLE tab_sf_d57 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            // Narrow filtered single-frame Parquet (k, x, ts): full projection in Pass 1 -> 1 decode.
            final String narrowFiltered = "SELECT k, x, ts FROM tab_sf_d57 WHERE x > 400 LATEST ON ts PARTITION BY k";
            assertParallelMatchesSerial(sqlExecutionContext, narrowFiltered, true, true);
            try (RecordCursorFactory factory = select(narrowFiltered)) {
                assertAsync(factory, narrowFiltered);
                final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, narrowFiltered))
                        .getFilterContext()
                        .getOwnerMemoryPool();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(600L, count);
                    Assert.assertEquals("expected single decode for narrow filtered Parquet", 1L, ownerPool.getDecodeCount());
                }
            }

            // Wide filtered single-frame Parquet (SELECT *): Pass 1 + in-place remaining columns, 0 extra decodes in hasNext().
            final String wideFiltered = "SELECT * FROM tab_sf_d57 WHERE x > 400 LATEST ON ts PARTITION BY k";
            assertParallelMatchesSerial(sqlExecutionContext, wideFiltered, true, true);
            try (RecordCursorFactory factory = select(wideFiltered)) {
                assertAsync(factory, wideFiltered);
                final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, wideFiltered))
                        .getFilterContext()
                        .getOwnerMemoryPool();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final long decodeAfterFirst = ownerPool.getDecodeCount();
                    long count = 1;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(600L, count);
                    Assert.assertEquals("hasNext() must not trigger additional decodes", decodeAfterFirst, ownerPool.getDecodeCount());
                    Assert.assertTrue("expected <= 3 partial decodes (never re-decoding filter/key), got " + decodeAfterFirst, decodeAfterFirst <= 3L);
                }
            }

            // Unfiltered high-cardinality (K == N) wide single-frame Parquet: 1 decode for k + 1 in-place decode for remaining cols.
            final String wideHighCard = "SELECT * FROM tab_sf_d57 LATEST ON ts PARTITION BY k";
            assertParallelMatchesSerial(sqlExecutionContext, wideHighCard, true, true);
            try (RecordCursorFactory factory = select(wideHighCard)) {
                assertAsync(factory, wideHighCard);
                final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, wideHighCard))
                        .getFilterContext()
                        .getOwnerMemoryPool();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final long decodeAfterFirst = ownerPool.getDecodeCount();
                    long count = 1;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(1_000L, count);
                    Assert.assertEquals("expected key decode + remaining-column decode only", 2L, decodeAfterFirst);
                    Assert.assertEquals("hasNext() must read warm buffer without re-decoding", decodeAfterFirst, ownerPool.getDecodeCount());
                }
            }
        });
    }

    @Test
    public void testSmallMultiFrameHighCardinalityParquetAvoidsDoubleDecode() throws Exception {
        // D2 regression: 2-4 frame Parquet scans whose Pass 1 already covers the projection run
        // locally retained on Run 1, and wide 2-4 frame high-cardinality (>= 50% winning keys)
        // scans switch to single-pass retained local execution on Run 2+.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_d2_pq (v VARCHAR, x LONG, p1 LONG, p2 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 3; day++) {
                execute("INSERT INTO tab_d2_pq SELECT ('d" + day + "_k' || x)::VARCHAR, x, x * 2, x * 3,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L) FROM long_sequence(1_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_d2_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            withPool(ctx -> {
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                // 1. Narrow projection (all columns covered by Pass 1 + ts): single decode on Run 1.
                final String narrowQuery = "SELECT v, ts FROM tab_d2_pq LATEST ON ts PARTITION BY v";
                assertParallelMatchesSerial(ctx, narrowQuery);
                try (RecordCursorFactory factory = select(narrowQuery, ctx)) {
                    final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, narrowQuery))
                            .getFilterContext()
                            .getOwnerMemoryPool();
                    final long reduceBefore = reducePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(3_000L, count);
                        Assert.assertEquals("narrow 3-frame Parquet should decode once", 3L, ownerPool.getDecodeCount());
                    }
                    Assert.assertEquals("narrow 3-frame Parquet should stay local", reduceBefore, reducePubSeq.current());
                }

                // 2. Wide 100%-distinct projection: Run 1 detects >= 50% winning keys, Run 2 decodes once locally.
                final String wideQuery = "SELECT * FROM tab_d2_pq LATEST ON ts PARTITION BY v";
                assertParallelMatchesSerial(ctx, wideQuery);
                try (RecordCursorFactory factory = select(wideQuery, ctx)) {
                    final PageFrameMemoryPool ownerPool = ((AsyncLatestByAtom) TestUtils.findAtom(factory, wideQuery))
                            .getFilterContext()
                            .getOwnerMemoryPool();
                    // Run 1
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(3_000L, count);
                    }
                    // Run 2 (warm): single pass local retained, 0 async reduce dispatches
                    final long reduceBeforeRun2 = reducePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(3_000L, count);
                        Assert.assertEquals("warm high-cardinality 3-frame Parquet should decode once", 3L, ownerPool.getDecodeCount());
                    }
                    Assert.assertEquals("warm high-cardinality 3-frame Parquet should stay local", reduceBeforeRun2, reducePubSeq.current());

                    // Run 3 (warm): preferLocalSmallDecoded must persist across local runs so odd warm runs do not double-decode (M1).
                    final long reduceBeforeRun3 = reducePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(3_000L, count);
                        Assert.assertEquals("Run 3 high-cardinality 3-frame Parquet should still decode once", 3L, ownerPool.getDecodeCount());
                    }
                    Assert.assertEquals("Run 3 high-cardinality 3-frame Parquet should still stay local", reduceBeforeRun3, reducePubSeq.current());
                    assertFactoryMatchesSerial(factory, ctx, wideQuery);
                }
            });
        });
    }

    @Test
    public void testSmallMultiFrameParquetDecodesOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sm_pq (k VARCHAR, x LONG, payload STRING, ts TIMESTAMP)"
                    + " TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 3; day++) {
                execute("INSERT INTO tab_sm_pq SELECT ('p" + day + "_k' || (x % 10))::VARCHAR, x, 'payload_' || x,"
                        + " timestamp_sequence('2024-01-0" + day + "', 1_000_000L) FROM long_sequence(100)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_sm_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            for (String query : new String[]{
                    "SELECT k, ts FROM tab_sm_pq LATEST ON ts PARTITION BY k",
                    "SELECT * FROM tab_sm_pq LATEST ON ts PARTITION BY k",
                    "SELECT * FROM tab_sm_pq WHERE x % 2 = 0 LATEST ON ts PARTITION BY k",
                    "SELECT * FROM tab_sm_pq LATEST ON ts PARTITION BY k ORDER BY x DESC, k"
            }) {
                assertParallelMatchesSerial(sqlExecutionContext, query, false, false);
                try (RecordCursorFactory factory = select(query)) {
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertTrue(count > 0);
                        Assert.assertEquals("expected one decode per small Parquet frame for " + query,
                                3L, ownerPool.getDecodeCount());
                    }
                }
            }
        });
    }

    @Test
    public void testSmallMultiFrameRunsLocallyAndAvoidsStaleSharding() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sm (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab_sm SELECT ('k' || (x % 2_000))::VARCHAR, x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(4_000)");
            execute("INSERT INTO tab_sm SELECT ('k' || (x % 2_000))::VARCHAR, x + 4_000, timestamp_sequence('2024-01-02', 1_000_000L) FROM long_sequence(4_000)");
            // 400 rows each on days 3 and 4 -> 800 total rows (between LOCAL_SCAN_ROW_THRESHOLD=512 and shardingThreshold=1000).
            execute("INSERT INTO tab_sm SELECT ('m' || (x % 200))::VARCHAR, x + 8_000, timestamp_sequence('2024-01-03', 1_000_000L) FROM long_sequence(400)");
            execute("INSERT INTO tab_sm SELECT ('m' || (x % 200))::VARCHAR, x + 8_400, timestamp_sequence('2024-01-04', 1_000_000L) FROM long_sequence(400)");
            // 10 rows each on days 5 and 6 -> 20 total rows (<= LOCAL_SCAN_ROW_THRESHOLD=512).
            execute("INSERT INTO tab_sm SELECT ('s' || x)::VARCHAR, x + 9_000, timestamp_sequence('2024-01-05', 1_000_000L) FROM long_sequence(10)");
            execute("INSERT INTO tab_sm SELECT ('s' || x)::VARCHAR, x + 9_010, timestamp_sequence('2024-01-06', 1_000_000L) FROM long_sequence(10)");

            withPool(ctx -> {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final String query = "SELECT * FROM tab_sm WHERE ts >= :lo AND ts < :hi LATEST ON ts PARTITION BY v";

                bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);

                    // Run 1: 8,000 rows / 2,000 keys across 2 frames -> shards and sets shardedHint = true.
                    long mergeBefore = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertTrue("run 1 should merge shards", mergePubSeq.current() > mergeBefore);

                    // Run 2: 20 rows across 2 frames -> runs locally on owner (0 reduce tasks, 0 shard merges).
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-07T00:00:00.000000Z"));
                    long reduceBefore = reducePubSeq.current();
                    mergeBefore = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertEquals("small multi-frame run must not dispatch reduce tasks", reduceBefore, reducePubSeq.current());
                    Assert.assertEquals("small multi-frame run must not merge shards", mergeBefore, mergePubSeq.current());

                    // Re-arm shardedHint = true on Run 1 again.
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                    mergeBefore = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertTrue("re-arm run should merge shards", mergePubSeq.current() > mergeBefore);

                    // Run 3: 800 rows across 2 frames (> 512, <= shardingThreshold=1000) -> dispatches reduce
                    // tasks but suppresses stale shardedHint (0 shard merges).
                    bvs.setTimestamp("lo", MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                    bvs.setTimestamp("hi", MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
                    reduceBefore = reducePubSeq.current();
                    mergeBefore = mergePubSeq.current();
                    assertFactoryMatchesSerial(factory, ctx, query);
                    Assert.assertTrue("medium multi-frame run should dispatch reduce tasks", reducePubSeq.current() > reduceBefore);
                    Assert.assertEquals("totalRows <= shardingThreshold must suppress stale shardedHint", mergeBefore, mergePubSeq.current());
                    Assert.assertFalse(atom.isSharded());
                }
            });
        });
    }

    @Test
    public void testShardingWithTinyMapPageSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            ('k' || (x % 64))::VARCHAR v,
                            (x % 32)::INT k,
                            (x % 16)::LONG l,
                            x,
                            (x * 10_000_000L)::TIMESTAMP ts
                        FROM long_sequence(256)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 4);
            // 8B is the smallest page OrderedMap accepts for a var-size key with an 8B row-id value (-1 + 8 = 7 < 8);
            // 9B is the exact page size where QueryFuzzTest caught shardPageSize() collapsing to 1B.
            for (long pageSize : new long[]{8L, 9L}) {
                node1.setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, pageSize);
                withPool(ctx -> {
                    ctx.changePageFrameSizes(1, 32);
                    final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                    for (String query : new String[]{
                            "SELECT * FROM tab LATEST ON ts PARTITION BY v, k",
                            "SELECT * FROM tab WHERE x > 10 LATEST ON ts PARTITION BY v, k"
                    }) {
                        final long mergePubBefore = mergePubSeq.current();
                        assertParallelMatchesSerial(ctx, query);
                        Assert.assertTrue(
                                "expected sharding to engage for pageSize=" + pageSize + ": " + query,
                                mergePubSeq.current() > mergePubBefore
                        );
                    }
                });
            }
            // Fixed-size multi-column key (INT + LONG = 12B key + 8B row-id value = 20B -> 21B minimum page).
            node1.setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 21L);
            withPool(ctx -> {
                ctx.changePageFrameSizes(1, 32);
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final String query = "SELECT * FROM tab LATEST ON ts PARTITION BY k, l";
                final long mergePubBefore = mergePubSeq.current();
                assertParallelMatchesSerial(ctx, query);
                Assert.assertTrue("expected sharding to engage for fixed-size key at 21B page", mergePubSeq.current() > mergePubBefore);
            });
        });
    }

    @Test
    public void testSubQueryFilter() throws Exception {
        assertMemoryLeak(() -> {
            createMatrixTable(1_000);
            execute("CREATE TABLE keys AS (SELECT x::INT c_int, ('s' || x)::SYMBOL s FROM long_sequence(4))");
            // A sub-query in a filter that is not thread-safe compiles once more for every worker.
            final String inSubQuery = "SELECT * FROM tab WHERE c_sym IN (SELECT s FROM keys WHERE c_int > 1) LATEST ON ts PARTITION BY c_varchar";
            assertParallelMatchesSerial(sqlExecutionContext, inSubQuery);
            assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE c_long > (SELECT max(c_int) FROM keys WHERE c_int < 4) LATEST ON ts PARTITION BY c_varchar");
            withPool(ctx -> assertParallelMatchesSerial(ctx, inSubQuery));
        });
    }

    @Test
    public void testTiesPickTheLastRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tab VALUES
                    ('a', 1, '2024-01-01T00:00:00'),
                    ('b', 2, '2024-01-01T00:00:00'),
                    ('a', 3, '2024-01-01T00:00:01'),
                    ('a', 4, '2024-01-01T00:00:01'),
                    ('b', 5, '2024-01-01T00:00:01'),
                    ('a', 6, '2024-01-01T00:00:01'),
                    ('c', 7, '2024-01-02T00:00:00'),
                    ('c', 8, '2024-01-02T00:00:00'),
                    (NULL, 9, '2024-01-02T00:00:00'),
                    ('', 10, '2024-01-02T00:00:00'),
                    (NULL, 11, '2024-01-02T00:00:00')
                    """);
            // Tiny frames put the rows with the same timestamp into different frames.
            for (int maxRows : new int[]{1, 2, 3, 1_000}) {
                sqlExecutionContext.changePageFrameSizes(1, maxRows);
                try {
                    assertQuery("SELECT * FROM tab LATEST ON ts PARTITION BY v")
                            .noLeakCheck().timestamp("ts").expectSize().withPlanContaining("Async Latest By")
                            .returns("""
                                    v\tx\tts
                                    b\t5\t2024-01-01T00:00:01.000000Z
                                    a\t6\t2024-01-01T00:00:01.000000Z
                                    c\t8\t2024-01-02T00:00:00.000000Z
                                    \t10\t2024-01-02T00:00:00.000000Z
                                    \t11\t2024-01-02T00:00:00.000000Z
                                    """);
                    assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab LATEST ON ts PARTITION BY v");
                    assertParallelMatchesSerial(sqlExecutionContext, "SELECT * FROM tab WHERE x < 6 LATEST ON ts PARTITION BY v");
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
            }
        });
    }

    @Test
    public void testUnfilteredWorkerOomAndMultiWorkerCancellation() throws Exception {
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 100);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_wf AS (SELECT ('k' || (x % 5_000))::VARCHAR v, x,"
                    + " timestamp_sequence(0, 100_000L) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");

            for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.LEGACY, WorkerPoolMode.FIBER_HOST}) {
                final TestWorkerPool pool = new TestWorkerPool(WORKER_COUNT, mode);
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                try {
                    // 1. Multi-frame worker OOM on both unfiltered and filtered paths (covers reducer catch blocks,
                    // peer !frameSequence.isActive() early returns, slot release, and factory reuse).
                    for (String query : new String[]{
                            "SELECT * FROM tab_wf LATEST ON ts PARTITION BY v",
                            "SELECT * FROM tab_wf WHERE x > 0 LATEST ON ts PARTITION BY v"
                    }) {
                        try (
                                SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT);
                                RecordCursorFactory factory = select(query, ctx)
                        ) {
                            assertAsync(factory, query);
                            ctx.changePageFrameSizes(1, 500);
                            final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                            final PerWorkerLocks locks = atom.getPerWorkerLocks();
                            locks.setTestAcquireLatch(new CountDownLatch(1));
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                                Assert.fail("expected worker OOM on " + query);
                            } catch (CairoException e) {
                                Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            } finally {
                                locks.setTestAcquireLatch(null);
                            }
                            Assert.assertEquals(0, locks.getAcquiredSlotCount());
                            // Factory stays reusable once the memory limit is raised (and shardedHint was cleared).
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            assertFactoryMatchesSerial(factory, ctx, query);
                        }
                    }

                    // 2. Active multi-worker cancellation for both unfiltered and filtered queries.
                    for (String query : new String[]{
                            "SELECT * FROM tab_wf LATEST ON ts PARTITION BY v",
                            "SELECT * FROM tab_wf WHERE x > 0 LATEST ON ts PARTITION BY v"
                    }) {
                        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                        try (
                                SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT);
                                RecordCursorFactory factory = select(query, ctx)
                        ) {
                            ctx.with(breaker);
                            ctx.changePageFrameSizes(1, 50);
                            assertAsync(factory, query);
                            final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                            final PerWorkerLocks locks = atom.getPerWorkerLocks();
                            final CountDownLatch acquired = new CountDownLatch(1);
                            final AtomicInteger releases = new AtomicInteger();
                            locks.setTestAcquireLatch(acquired);
                            locks.setTestBeforeSlotRelease(() -> {
                                if (releases.incrementAndGet() == 1) {
                                    breaker.cancel();
                                }
                            });
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                                Assert.fail("expected cancellation on " + query);
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isInterruption());
                                TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                            } finally {
                                locks.setTestBeforeSlotRelease(null);
                                locks.setTestAcquireLatch(null);
                            }
                            Assert.assertEquals("expected worker to acquire a slot before cancellation", 0L, acquired.getCount());
                            Assert.assertEquals(0, locks.getAcquiredSlotCount());
                            breaker.reset();
                            assertFactoryMatchesSerial(factory, ctx, query);
                        }
                    }
                } finally {
                    pool.halt();
                }
            }
        });
    }

    @Test
    public void testUnshardedRowsListGrowsBeyondInitialCapacity() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 10_000);
        assertMemoryLeak(() -> {
            // 1,500 distinct keys > default sqlLatestByRowCount (1,000) and <= shardingThreshold (10,000)
            // across 2 partitions forces collectRowIds() on the unsharded path to grow rows via setCapacity().
            final int distinctKeys = 1_500;
            execute("CREATE TABLE tab_unsharded_grow AS (SELECT ('k' || (x % " + distinctKeys + "))::VARCHAR v, x,"
                    + " timestamp_sequence('2024-01-01', 60_000_000L) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            withPool(ctx -> {
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final String query = "SELECT * FROM tab_unsharded_grow LATEST ON ts PARTITION BY v";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);
                    final long mergeBefore = mergePubSeq.current();
                    final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LATEST_BY_LONG_LIST);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals("expected unsharded execution", mergeBefore, mergePubSeq.current());
                        Assert.assertEquals(distinctKeys, cursor.size());
                        final long rowsMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) - memBefore;
                        Assert.assertEquals((long) distinctKeys * Long.BYTES, rowsMem);
                    }
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });
        });
    }

    @Test
    public void testWarmShardedOrderedMapDoesNotAmplifyHeapAcrossShards() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            // 20,000 recurring STRING keys (OrderedMap) across 4 partitions so all workers shard and merge.
            execute("CREATE TABLE tab_warm_heap AS (SELECT ('dev_key_' || (x % 20_000))::STRING s, x,"
                    + " timestamp_sequence('2024-01-01', 3_600_000L) ts FROM long_sequence(80_000)) TIMESTAMP(ts) PARTITION BY DAY");
            withPool(ctx -> {
                final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
                final String query = "SELECT * FROM tab_warm_heap LATEST ON ts PARTITION BY s";
                try (RecordCursorFactory factory = select(query, ctx)) {
                    assertAsync(factory, query);

                    // Run 1 (cold): discovers shard sizes and populates shard presize stats.
                    final long mergeBefore = mergePubSeq.current();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(20_000L, count);
                    }
                    Assert.assertTrue("expected sharded merge on cold run", mergePubSeq.current() > mergeBefore);

                    // Run 2 (warm): each shard presizes from its used heap (~3 KiB/shard -> ~5 MiB across 4 workers
                    // + dest shards) rather than broadcasting the single largest doubled power-of-2 heap across all
                    // 256 shards. An 8 MiB per-query limit accommodates used-heap presizing while catching
                    // global max-allocated-heap broadcast blowups.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1024 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(20_000L, count);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    assertFactoryMatchesSerial(factory, ctx, query);
                }
            });
        });
    }

    @Test
    public void testWorkerCapAboveMaxWorkersDoesNotSaturateFiberPool() throws Exception {
        // B2 & B3 regressions: on > 8-worker pools (W = 16 > MAX_WORKERS = 8), bounding in-flight
        // reduce tasks to workerCount and bypassing PerWorkerLocks in stateless shard merge must keep
        // FiberRuntime saturation at 0 in FIBER_HOST mode and complete cleanly in LEGACY mode.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_w16 (v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            // 150 hourly partitions (> 128 default maxLiveFiberCount on 16 workers), 200 rows each, 12,000 keys.
            execute("INSERT INTO tab_w16 SELECT ('k' || (x % 12_000))::VARCHAR, x,"
                    + " timestamp_sequence('2024-01-01', 18_000_000L) FROM long_sequence(30_000)");

            final String query = "SELECT * FROM tab_w16 LATEST ON ts PARTITION BY v";
            final StringSink expected = new StringSink();
            sqlExecutionContext.setParallelLatestByEnabled(false);
            try {
                TestUtils.printSql(engine, sqlExecutionContext, query, expected);
            } finally {
                sqlExecutionContext.setParallelLatestByEnabled(true);
            }

            for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
                final int poolWorkers = 16;
                final WorkerPool queryPool = new TestWorkerPool("latestByW16", poolWorkers, Metrics.DISABLED, mode);
                WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
                final WorkerPool ownerPool = mode == WorkerPoolMode.FIBER_HOST
                        ? new TestWorkerPool("latestByW16Owner", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST)
                        : null;
                queryPool.start(LOG);
                if (ownerPool != null) {
                    ownerPool.start(LOG);
                }
                try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, poolWorkers)) {
                    try (RecordCursorFactory factory = select(query, ctx)) {
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                        final PageFrameReduceDispatcher dispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
                        final long satBefore = mode == WorkerPoolMode.FIBER_HOST
                                ? queryPool.getFiberRuntime().getSaturationCount()
                                : 0L;
                        final long mergePubBefore = engine.getMessageBus().getGroupByMergeShardPubSeq().current();

                        final StringSink actual = new StringSink();
                        if (ownerPool != null) {
                            final CountDownLatch doneLatch = new CountDownLatch(1);
                            final AtomicReference<Throwable> error = new AtomicReference<>();
                            final FiberTask owner = new FiberTask() {
                                @Override
                                protected void onDone() {
                                    doneLatch.countDown();
                                }

                                @Override
                                protected void onError(Throwable th) {
                                    error.compareAndSet(null, th);
                                }

                                @Override
                                protected boolean runStep() {
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    } catch (Throwable th) {
                                        error.compareAndSet(null, th);
                                    }
                                    return true;
                                }
                            };
                            Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(owner));
                            Assert.assertTrue("W=16 LATEST ON timed out on FIBER_HOST", doneLatch.await(30, TimeUnit.SECONDS));
                            if (error.get() != null) {
                                throw new AssertionError("owner fiber failed", error.get());
                            }
                        } else {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                        }

                        TestUtils.assertEquals(expected, actual);
                        Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                        Assert.assertTrue(
                                "expected sharded merge on W=16 (" + mode + ")",
                                engine.getMessageBus().getGroupByMergeShardPubSeq().current() > mergePubBefore
                        );
                        if (mode == WorkerPoolMode.FIBER_HOST) {
                            Assert.assertNotNull(dispatcher);
                            Assert.assertEquals(
                                    "W=16 LATEST ON must not saturate FiberRuntime",
                                    satBefore,
                                    queryPool.getFiberRuntime().getSaturationCount()
                            );
                        }
                    }
                } finally {
                    if (ownerPool != null) {
                        ownerPool.halt();
                    }
                    queryPool.halt();
                }
            }
        });
    }

    @Test
    public void testWorkerCountIsCappedAtMaxWorkers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_cap AS (SELECT ('k' || (x % 100))::VARCHAR v, x,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 32)) {
                for (String query : new String[]{
                        "SELECT * FROM tab_cap LATEST ON ts PARTITION BY v",
                        "SELECT * FROM tab_cap WHERE x > 10 LATEST ON ts PARTITION BY v",
                        "SELECT * FROM tab_cap WHERE regexp_replace(v, 'k', 'p') LIKE 'p%' LATEST ON ts PARTITION BY v"
                }) {
                    assertQuery(query).withContext(ctx).noLeakCheck()
                            .assertsPlanContaining("workers: " + AsyncLatestByRecordCursorFactory.MAX_WORKERS);
                    assertParallelMatchesSerial(ctx, query);
                }
            }
        });
    }

    @Test
    public void testWorkerFailureIsReported() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createMatrixTable(5_000);
            withPool(ctx -> {
                ctx.changePageFrameSizes(1, 64);
                final String query = "SELECT * FROM tab WHERE " + TestFaultFunctionFactory.CALL + " AND c_long > 2 LATEST ON ts PARTITION BY c_varchar";
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()
                ) {
                    assertAsync(factory, query);
                    for (int i = 0; i < 3; i++) {
                        TestFaultFunctionFactory.armToFailAfter(1_000);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected the filter to fail");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "test_fault");
                        } finally {
                            TestFaultFunctionFactory.disarm();
                        }
                        // The failed reduce released every per-worker slot it took.
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                        Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                        // The factory recovers once the fault is gone.
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                        }
                        Assert.assertEquals(5, rowCount);
                    }
                }
            });
        });
    }

    private static void assertAsync(RecordCursorFactory factory, String query) {
        Assert.assertTrue(query, isAsync(factory, query));
    }

    private static void createMatrixTable(int rowCount) throws SqlException {
        execute("CREATE TABLE tab AS (SELECT" +
                " rnd_boolean() c_bool," +
                " rnd_byte(0, 4) c_byte," +
                " rnd_short(0, 4) c_short," +
                " rnd_char() c_char," +
                " rnd_int(0, 6, 2) c_int," +
                " rnd_long(0, 9, 2) c_long," +
                " rnd_int(0, 4, 2)::FLOAT c_float," +
                " rnd_int(0, 4, 2)::DOUBLE c_double," +
                " rnd_date(0, 5, 2) c_date," +
                " rnd_timestamp(0, 5, 2) c_ts," +
                " rnd_ipv4('10.0.0.0/30', 2) c_ipv4," +
                " rnd_uuid4() c_uuid," +
                " rnd_long256() c_long256," +
                " to_long128(rnd_long(0, 3, 0), 0) c_long128," +
                " rnd_geohash(2) c_geo1," +
                " rnd_geohash(9) c_geo2," +
                " rnd_geohash(17) c_geo4," +
                " rnd_geohash(33) c_geo8," +
                " rnd_str('a', 'b', 'c', null) c_str," +
                " rnd_varchar('a', 'b', 'é', '', null) c_varchar," +
                " rnd_varchar('long_value_a', 'long_value_b', 'long_é_value', null) c_varchar_long," +
                " rnd_symbol('s1', 's2', 's3', null) c_sym," +
                " x," +
                " ((x / 2) * 10_000_000L)::TIMESTAMP ts" +
                " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR");
    }

    private static boolean isAsync(RecordCursorFactory factory, String query) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            Assert.assertFalse(query, f instanceof LatestByAllFilteredRecordCursorFactory);
            if (f instanceof AsyncLatestByRecordCursorFactory) {
                return true;
            }
        }
        return false;
    }

    private static void withPool(PooledCode code) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(WORKER_COUNT, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.setupWorkerPool(pool, engine);
        pool.start(LOG);
        try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT)) {
            code.run(ctx);
        } finally {
            pool.halt();
        }
    }

    private void assertCancelled(Sequence tripSequence, String query) throws Exception {
        final AtomicLong tripAfter = new AtomicLong(Long.MAX_VALUE);
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
            @Override
            public boolean checkIfTripped() {
                maybeTrip();
                return super.checkIfTripped();
            }

            @Override
            public int getState() {
                maybeTrip();
                return super.getState();
            }

            @Override
            public void statefulThrowExceptionIfTrippedNoThrottle() {
                maybeTrip();
                super.statefulThrowExceptionIfTrippedNoThrottle();
            }

            private void maybeTrip() {
                if (tripSequence.current() > tripAfter.get()) {
                    cancel();
                }
            }
        };
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT).with(breaker);
                RecordCursorFactory factory = select(query, ctx)
        ) {
            assertAsync(factory, query);
            for (int i = 0; i < 2; i++) {
                breaker.reset();
                tripAfter.set(tripSequence.current());
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected the query to be cancelled");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    Assert.assertTrue(e.isInterruption());
                }
                final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
            }
            // The factory serves the query once nothing cancels it.
            tripAfter.set(Long.MAX_VALUE);
            breaker.reset();
            final StringSink expected = new StringSink();
            ctx.setParallelLatestByEnabled(false);
            try {
                TestUtils.printSql(engine, ctx, query, expected);
            } finally {
                ctx.setParallelLatestByEnabled(true);
            }
            assertFactory(factory).withContext(ctx).timestamp("ts").expectSize().returns(expected);
        }
    }

    private void assertFactoryMatchesSerial(RecordCursorFactory factory, SqlExecutionContext ctx, String query) throws Exception {
        final StringSink expected = new StringSink();
        ctx.setParallelLatestByEnabled(false);
        try {
            TestUtils.printSql(engine, ctx, query, expected);
        } finally {
            ctx.setParallelLatestByEnabled(true);
        }
        assertFactory(factory).withContext(ctx).timestamp("ts").expectSize().returns(expected);
    }

    private void assertJitBindVariableReuse(SqlExecutionContext ctx, BindVariableService bvs, String newSym, String newTs) throws Exception {
        bvs.clear();
        bvs.setLong("lo", 2);
        bvs.setDouble("hi", 4.0);
        final String numericQuery = "SELECT * FROM tab WHERE c_long > :lo AND c_double <= :hi LATEST ON ts PARTITION BY c_varchar";
        assertQuery(numericQuery).withContext(ctx).noLeakCheck().assertsPlanContaining("Async JIT Latest By");
        try (RecordCursorFactory factory = select(numericQuery, ctx)) {
            assertAsync(factory, numericQuery);
            Assert.assertTrue(numericQuery + " should use compiled filter", factory.usesCompiledFilter());
            assertFactoryMatchesSerial(factory, ctx, numericQuery);

            bvs.setLong("lo", 0);
            bvs.setDouble("hi", 1.0);
            assertFactoryMatchesSerial(factory, ctx, numericQuery);

            bvs.setLong("lo", Numbers.LONG_NULL);
            bvs.setDouble("hi", Double.NaN);
            assertFactoryMatchesSerial(factory, ctx, numericQuery);

            bvs.setLong("lo", -100);
            bvs.setDouble("hi", 100.0);
            assertFactoryMatchesSerial(factory, ctx, numericQuery);
        }

        bvs.clear();
        bvs.setStr("sym", "s1");
        bvs.setLong("lo", 1);
        final String symbolQuery = "SELECT * FROM tab WHERE c_sym = :sym AND c_long > :lo LATEST ON ts PARTITION BY c_varchar";
        assertQuery(symbolQuery).withContext(ctx).noLeakCheck().assertsPlanContaining("Async JIT Latest By");
        try (RecordCursorFactory factory = select(symbolQuery, ctx)) {
            assertAsync(factory, symbolQuery);
            Assert.assertTrue(symbolQuery + " should use compiled filter", factory.usesCompiledFilter());
            assertFactoryMatchesSerial(factory, ctx, symbolQuery);

            bvs.setStr("sym", "s2");
            bvs.setLong("lo", 3);
            assertFactoryMatchesSerial(factory, ctx, symbolQuery);

            bvs.setStr("sym", null);
            bvs.setLong("lo", 0);
            assertFactoryMatchesSerial(factory, ctx, symbolQuery);

            bvs.setStr("sym", "missing_sym");
            bvs.setLong("lo", 0);
            assertFactoryMatchesSerial(factory, ctx, symbolQuery);

            // Insert a brand-new symbol value and reuse the same compiled JIT factory.
            execute("INSERT INTO tab (c_sym, c_long, c_varchar, ts) VALUES ('" + newSym + "', 99, 'a', '" + newTs + "')");
            bvs.setStr("sym", newSym);
            bvs.setLong("lo", 50);
            assertFactoryMatchesSerial(factory, ctx, symbolQuery);
        }
    }

    private void assertParallelMatchesSerial(SqlExecutionContext ctx, String query) throws Exception {
        assertParallelMatchesSerial(ctx, query, true, true);
    }

    private void assertParallelMatchesSerial(SqlExecutionContext ctx, String query, boolean hasTimestamp, boolean expectSize) throws Exception {
        final StringSink expected = new StringSink();
        ctx.setParallelLatestByEnabled(false);
        try {
            assertQuery(query).withContext(ctx).noLeakCheck().assertsPlanContaining("LatestByAllFiltered");
            TestUtils.printSql(engine, ctx, query, expected);
        } finally {
            ctx.setParallelLatestByEnabled(true);
        }
        final QueryAssertion assertion = assertQuery(query).withContext(ctx).noLeakCheck();
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()
        ) {
            if (!isAsync(factory, query)) {
                // A join may sit above the LATEST ON and hide its base; the plan still names the factory.
                assertion.withPlanContaining("Latest By");
            }
        }
        if (expectSize) {
            assertion.expectSize();
        } else {
            assertion.sizeMayVary();
        }
        if (hasTimestamp) {
            assertion.timestamp("ts");
        } else {
            // A sort, a join or an aggregate sits above the LATEST ON, and decides what the result supports.
            assertion.inferTimestamp().inferRandomAccess();
        }
        assertion.returns(expected);
    }

    @FunctionalInterface
    private interface PooledCode {
        void run(SqlExecutionContextImpl ctx) throws Exception;
    }
}
