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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncLatestByAtom;
import io.questdb.griffin.engine.table.AsyncLatestByRecordCursorFactory;
import io.questdb.mp.Sequence;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The parallel LATEST ON over a high-cardinality key shards its maps and merges the shards on the query workers.
 * Four workers run here, and the owner leaves the merge tasks to them: it does not take a task while a worker has one
 * in progress. Whatever stops a merge task then stops it on a worker, and reaches the owner through the
 * post-aggregation circuit breaker.
 */
public class AsyncLatestByShardMergeTest extends AbstractTest {
    private static final int KEY_COUNT = 20_000;
    private static final String QUERY = "SELECT * FROM tab WHERE x > 1 LATEST ON ts PARTITION BY v";
    private static final int WORKER_COUNT = 4;

    @Test
    public void testCancellationWhileShardsMerge() throws Exception {
        // The merge queue holds a task for every shard, so the owner queues them all before it waits for them.
        withEngine(1024, (engine, compiler, memoryLimit) -> {
            final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
            final AtomicLong tripAfter = new AtomicLong(Long.MAX_VALUE);
            // Trips once the owner has queued the merge tasks.
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public boolean checkIfTripped() {
                    if (mergePubSeq.current() > tripAfter.get()) {
                        cancel();
                    }
                    return super.checkIfTripped();
                }
            };
            try (
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT).with(breaker);
                    RecordCursorFactory factory = compiler.compile(QUERY, ctx).getRecordCursorFactory()
            ) {
                final AsyncLatestByAtom atom = findAtom(factory);
                for (int i = 0; i < 2; i++) {
                    breaker.reset();
                    tripAfter.set(mergePubSeq.current());
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected the query to be cancelled");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        Assert.assertTrue(e.isInterruption());
                    }
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                }
                tripAfter.set(Long.MAX_VALUE);
                breaker.reset();
                assertLatestRows(factory, ctx);
            }
        });
    }

    @Test
    public void testMemoryLimitWhileShardsMerge() throws Exception {
        withEngine(1024, (engine, compiler, memoryLimit) -> {
            try (
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT);
                    RecordCursorFactory factory = compiler.compile(QUERY, ctx).getRecordCursorFactory()
            ) {
                final AsyncLatestByAtom atom = findAtom(factory);
                // A limit that grows by a fourth at a time runs out at each stage in turn: the maps of the
                // reduce, the shards of the merge, the row ids and the rows read back. Every stage frees what it
                // took, and the factory serves the query once the limit allows it.
                int breachCount = 0;
                long limit = 64 * 1024;
                while (true) {
                    memoryLimit.set(limit);
                    try {
                        assertLatestRows(factory, ctx);
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        breachCount++;
                    }
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    limit += limit / 4;
                }
                Assert.assertTrue(breachCount > 0);
            }
        });
    }

    @Test
    public void testMemoryRunsOutOnWorkersWhileShardsMerge() throws Exception {
        // The merge queue is shorter than the shard count, so the owner waits for the workers before it has queued
        // every merge task, and checks the circuit breaker while it waits.
        withEngine(16, (engine, compiler, memoryLimit) -> {
            // A limit binds a per-query tracker. The merge frees the maps of the reduce as it fills its shards, so a
            // lower limit fails the reduce first: to fail the merge, the test takes what the query has left.
            memoryLimit.set(64L * 1024 * 1024);
            final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
            final AtomicLong mergeStartedAfter = new AtomicLong(Long.MAX_VALUE);
            final MemoryHog hog = new MemoryHog();
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT)) {
                // Takes the memory the query has left once the owner waits for the merge tasks it queued, so the
                // merge tasks that the workers run fail on the limit.
                ctx.with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                        if (mergePubSeq.current() > mergeStartedAfter.get()) {
                            hog.take(ctx.getMemoryTracker());
                        }
                        super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(QUERY, ctx).getRecordCursorFactory()) {
                    final AsyncLatestByAtom atom = findAtom(factory);
                    for (int i = 0; i < 2; i++) {
                        final int takeCountBefore = hog.getTakeCount();
                        mergeStartedAfter.set(mergePubSeq.current());
                        final RecordCursor cursor = factory.getCursor(ctx);
                        try {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected the merge to run out of memory");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        } finally {
                            // The tracker of the query stays bound until its cursor closes.
                            mergeStartedAfter.set(Long.MAX_VALUE);
                            hog.release();
                            cursor.close();
                        }
                        Assert.assertTrue("expected hog to drain query memory on iteration " + i, hog.getTakeCount() > takeCountBefore);
                        Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    }
                    assertLatestRows(factory, ctx);
                }
            }
        });
    }

    @Test
    public void testShardAllShardsUnshardedWorkerFragment() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByShardingThreshold() {
                    return 10;
                }

                @Override
                public long getSqlParallelWorkStealingSpinTimeout() {
                    return 1_000_000_000L;
                }

                @Override
                public int getSqlParallelWorkStealingThreshold() {
                    return 1;
                }

                @Override
                public boolean isSqlParallelGroupByEnabled() {
                    return true;
                }
            };
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 1)
            ) {
                engine.execute("DROP TABLE IF EXISTS tab", ctx);
                // Single partition / single frame with 50 distinct keys (> shardingThreshold=10).
                // With 1 worker and non-stealing owner config, worker slot 0 processes the sole frame
                // while atom.isSharded() is false and flips sharded=true at frame end without sharding
                // its fragment, so shardAll() must shard perWorkerFragments[0] before mergeShard() runs.
                engine.execute("CREATE TABLE tab AS (SELECT ('k' || (x % 50))::STRING v, x,"
                        + " timestamp_sequence(0, 1_000_000) ts FROM long_sequence(100))"
                        + " TIMESTAMP(ts) PARTITION BY DAY", ctx);

                final TestWorkerPool pool = new TestWorkerPool(1, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                WorkerPoolUtils.setupQueryJobs(pool, engine, true);
                pool.start(LOG);
                try (RecordCursorFactory factory = compiler.compile("SELECT v, count() c FROM tab GROUP BY v", ctx).getRecordCursorFactory()) {
                    final long mergePubBefore = engine.getMessageBus().getGroupByMergeShardPubSeq().current();
                    long rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            Assert.assertEquals(2L, record.getLong(1));
                            rowCount++;
                        }
                    }
                    Assert.assertEquals(50L, rowCount);
                    Assert.assertTrue(
                            "expected sharded merge tasks to be published",
                            engine.getMessageBus().getGroupByMergeShardPubSeq().current() > mergePubBefore
                    );
                } finally {
                    pool.halt();
                }
            }
        });
    }

    @Test
    public void testShardedMergeWorksWhenGroupByAndFilterParallelDisabled() throws Exception {
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            TestUtils.assertMemoryLeak(() -> {
                final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public int getGroupByShardingThreshold() {
                        return 10;
                    }

                    @Override
                    public boolean isSqlParallelFilterEnabled() {
                        return false;
                    }

                    @Override
                    public boolean isSqlParallelGroupByEnabled() {
                        return false;
                    }

                    @Override
                    public boolean isSqlParallelLatestByEnabled() {
                        return true;
                    }
                };
                try (
                        CairoEngine engine = new CairoEngine(configuration);
                        SqlCompiler compiler = engine.getSqlCompiler();
                        SqlExecutionContext setupCtx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT)
                ) {
                    engine.execute("DROP TABLE IF EXISTS tab", setupCtx);
                    engine.execute("CREATE TABLE tab AS (SELECT ('k' || (x % " + KEY_COUNT + "))::VARCHAR v, x,"
                            + " timestamp_sequence(0, 100_000) ts FROM long_sequence(" + 3 * KEY_COUNT + "))"
                            + " TIMESTAMP(ts) PARTITION BY HOUR", setupCtx);

                    final WorkerPool queryPool = new TestWorkerPool("latestByQuery", WORKER_COUNT, Metrics.DISABLED, mode);
                    WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
                    final WorkerPool ownerPool = mode == WorkerPoolMode.FIBER_HOST
                            ? new TestWorkerPool("latestByOwner", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST)
                            : null;
                    queryPool.start(LOG);
                    if (ownerPool != null) {
                        ownerPool.start(LOG);
                    }
                    try (
                            SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT);
                            RecordCursorFactory factory = compiler.compile(QUERY, ctx).getRecordCursorFactory()
                    ) {
                        findAtom(factory);
                        final long mergePubBefore = engine.getMessageBus().getGroupByMergeShardPubSeq().current();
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
                                    try {
                                        assertLatestRows(factory, ctx);
                                    } catch (Throwable th) {
                                        error.compareAndSet(null, th);
                                    }
                                    return true;
                                }
                            };
                            Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(owner));
                            Assert.assertTrue("sharded LATEST ON timed out on FIBER_HOST pool", doneLatch.await(15, TimeUnit.SECONDS));
                            if (error.get() != null) {
                                throw new AssertionError("owner fiber failed", error.get());
                            }
                        } else {
                            assertLatestRows(factory, ctx);
                        }
                        Assert.assertTrue(
                                "expected sharded merge tasks to be published",
                                engine.getMessageBus().getGroupByMergeShardPubSeq().current() > mergePubBefore
                        );
                    } finally {
                        if (ownerPool != null) {
                            ownerPool.halt();
                        }
                        queryPool.halt();
                    }
                }
            });
        }
    }

    private static void assertLatestRows(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        final StringSink expectedKey = new StringSink();
        long rowCount = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                final long expectedX = 2L * KEY_COUNT + 1L + rowCount;
                final Utf8Sequence actualKey = record.getVarcharA(0);
                expectedKey.clear();
                expectedKey.put('k').put(expectedX % KEY_COUNT);
                Assert.assertNotNull(actualKey);
                Assert.assertTrue(
                        "unexpected key at row " + rowCount + ": expected " + expectedKey + ", got " + actualKey,
                        Utf8s.equalsAscii(expectedKey, actualKey)
                );
                Assert.assertEquals("unexpected x at row " + rowCount, expectedX, record.getLong(1));
                Assert.assertEquals("unexpected ts at row " + rowCount, (expectedX - 1L) * 100_000L, record.getTimestamp(2));
                rowCount++;
            }
        }
        Assert.assertEquals(KEY_COUNT, rowCount);
    }

    private static AsyncLatestByAtom findAtom(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncLatestByRecordCursorFactory asyncFactory) {
                return asyncFactory.getAtom();
            }
        }
        Assert.fail("expected the parallel LATEST ON");
        return null;
    }

    private static void withEngine(int mergeQueueCapacity, EngineCode code) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicLong memoryLimit = new AtomicLong();
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByMergeShardQueueCapacity() {
                    return mergeQueueCapacity;
                }

                @Override
                public int getGroupByShardingThreshold() {
                    return 10;
                }

                @Override
                public long getQueryMemoryLimitBytes() {
                    return memoryLimit.get();
                }

                @Override
                public long getSqlParallelWorkStealingSpinTimeout() {
                    // the owner waits up to a second for a worker to take a task before it takes one itself
                    return 1_000_000_000L;
                }

                @Override
                public int getSqlParallelWorkStealingThreshold() {
                    // the owner does not take a task while a worker has one in progress
                    return 1;
                }
            };
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT)
            ) {
                engine.execute("CREATE TABLE tab AS (SELECT ('k' || (x % " + KEY_COUNT + "))::VARCHAR v, x,"
                        + " timestamp_sequence(0, 100_000) ts FROM long_sequence(" + 3 * KEY_COUNT + "))"
                        + " TIMESTAMP(ts) PARTITION BY HOUR", ctx);
                final TestWorkerPool pool = new TestWorkerPool(WORKER_COUNT, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                try {
                    code.run(engine, compiler, memoryLimit);
                } finally {
                    pool.halt();
                }
            }
        });
    }

    @FunctionalInterface
    private interface EngineCode {
        void run(CairoEngine engine, SqlCompiler compiler, AtomicLong memoryLimit) throws Exception;
    }

    /**
     * Takes all the memory a query has left, charged to its tracker, and gives it back before the query ends.
     * Repeated calls keep draining headroom freed as merge workers close completed source shards.
     */
    private static class MemoryHog {
        private final LongList chunks = new LongList();
        private int takeCount;
        private MemoryTracker tracker;

        synchronized int getTakeCount() {
            return takeCount;
        }

        synchronized void release() {
            for (int i = 0, n = chunks.size(); i < n; i += 2) {
                Unsafe.free(chunks.getQuick(i), chunks.getQuick(i + 1), MemoryTag.NATIVE_DEFAULT, tracker);
            }
            chunks.clear();
            tracker = null;
        }

        synchronized void take(MemoryTracker tracker) {
            if (tracker == null) {
                return;
            }
            final long available = tracker.getAvailableBytes();
            if (available <= 0) {
                return;
            }
            final long address;
            try {
                address = Unsafe.malloc(available, MemoryTag.NATIVE_DEFAULT, tracker);
            } catch (CairoException e) {
                // a merge task took memory since the read above; the next check takes what is left then
                return;
            }
            chunks.add(address, available);
            this.tracker = tracker;
            takeCount++;
        }
    }
}
