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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.ParallelFree;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * Verifies {@link ParallelFree} and parallel native teardown for large GROUP BY, hash join,
 * and stored window executions across full reads, early closes, and factory reuse.
 */
public class ParallelFreeTest extends AbstractCairoTest {

    @Test
    public void testLargeHashGroupsParallelReleaseAndEarlyClose() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("pfree-gb", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                // 200K distinct VARCHAR + LONG keys exceed 1 MiB so HashGroups.release() frees in parallel.
                engine.execute(
                        """
                                CREATE TABLE t_gb AS (
                                    SELECT
                                        x % 200_000 AS k,
                                        ('key_' || (x % 200_000))::VARCHAR AS s,
                                        x AS v
                                    FROM long_sequence(250_000)
                                )
                                """,
                        context
                );
                final String sql = "SELECT k, s, sum(v) AS sv, count() AS cnt FROM t_gb GROUP BY k, s";
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Run 1: full scan
                    long rows1 = 0;
                    long sum1 = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rows1++;
                            sum1 += rec.getLong(2);
                        }
                    }
                    Assert.assertEquals(200_000L, rows1);
                    Assert.assertEquals(250_000L * 250_001L / 2L, sum1);

                    // Run 2: early close after 1 row (leaves remaining partitions for parallel release)
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }

                    // Run 3: full scan after renew/parallel release must match Run 1 exactly
                    long rows3 = 0;
                    long sum3 = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rows3++;
                            sum3 += rec.getLong(2);
                        }
                    }
                    Assert.assertEquals(rows1, rows3);
                    Assert.assertEquals(sum1, sum3);
                }
            } finally {
                context.setQueryEngine(prev);
            }
        }, configuration, LOG));
    }

    @Test
    public void testLargeHashJoinParallelReleaseAndReuse() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("pfree-join", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                // 120K build rows with VARCHAR payload exceed 1 MiB so JoinBuild.releaseRows() frees in parallel.
                engine.execute(
                        """
                                CREATE TABLE t_build AS (
                                    SELECT
                                        (x * 1_000_003L) AS k,
                                        ('payload_' || x)::VARCHAR AS p,
                                        x AS v
                                    FROM long_sequence(120_000)
                                )
                                """,
                        context
                );
                engine.execute(
                        """
                                CREATE TABLE t_probe AS (
                                    SELECT
                                        (x * 1_000_003L) AS k,
                                        x AS q
                                    FROM long_sequence(150_000)
                                )
                                """,
                        context
                );
                final String sql = "SELECT count() AS cnt, sum(b.v) AS sv FROM t_probe p JOIN t_build b ON p.k = b.k";
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 2; run++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            final Record rec = cursor.getRecord();
                            Assert.assertEquals(120_000L, rec.getLong(0));
                            Assert.assertEquals(120_000L * 120_001L / 2L, rec.getLong(1));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // Early close on non-aggregated join after reading 1 row
                final String detailSql = "SELECT p.q, b.p, b.v FROM t_probe p JOIN t_build b ON p.k = b.k";
                try (
                        RecordCursorFactory factory = compiler.compile(detailSql, context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                }
            } finally {
                context.setQueryEngine(prev);
            }
        }, configuration, LOG));
    }

    @Test
    public void testLargeStoredWindowParallelReleasePartitionedAndUnpartitioned() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("pfree-win", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                // 150K rows exceed 1 MiB for both partitioned groups and unpartitioned column buffers.
                engine.execute(
                        """
                                CREATE TABLE t_win AS (
                                    SELECT
                                        x % 4096 AS k,
                                        x AS v,
                                        ('txt_' || x)::VARCHAR AS s
                                    FROM long_sequence(150_000)
                                )
                                """,
                        context
                );

                // 1) Partitioned window: full scan + early close + re-execution
                final String partSql = "SELECT k, v, s, sum(v) OVER (PARTITION BY k ORDER BY v) AS rs FROM t_win";
                try (RecordCursorFactory factory = compiler.compile(partSql, context).getRecordCursorFactory()) {
                    long rows = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            rows++;
                        }
                    }
                    Assert.assertEquals(150_000L, rows);

                    // Early close triggers parallel release of all groups and driver arenas
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }

                    // Re-execution produces identical row count
                    long rows2 = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            rows2++;
                        }
                    }
                    Assert.assertEquals(150_000L, rows2);
                }

                // 2) Unpartitioned window: full scan + early close
                final String unpartSql = "SELECT v, sum(v) OVER (ORDER BY v) AS rs FROM t_win";
                try (RecordCursorFactory factory = compiler.compile(unpartSql, context).getRecordCursorFactory()) {
                    long rows = 0;
                    double lastSum = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rows++;
                            lastSum = rec.getDouble(1);
                        }
                    }
                    Assert.assertEquals(150_000L, rows);
                    Assert.assertEquals((double) (150_000L * 150_001L / 2L), lastSum, 0.0);

                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                }
            } finally {
                context.setQueryEngine(prev);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParallelFreeHelperExecutesAllPartsAndFoldsFailures() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("pfree-unit", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // Edge cases: 0 parts, 1 part, null context
            Assert.assertNull(ParallelFree.runBestEffort(context, 0, i -> Assert.fail("unexpected"), null));
            final AtomicIntegerArray single = new AtomicIntegerArray(1);
            Assert.assertNull(ParallelFree.runBestEffort(context, 1, single::incrementAndGet, null));
            Assert.assertEquals(1, single.get(0));

            final AtomicIntegerArray nullCtx = new AtomicIntegerArray(8);
            Assert.assertNull(ParallelFree.runBestEffort(null, 8, nullCtx::incrementAndGet, null));
            for (int i = 0; i < 8; i++) {
                Assert.assertEquals(1, nullCtx.get(i));
            }

            // Multi-part parallel execution visits every part exactly once
            final int parts = 256;
            final AtomicIntegerArray seen = new AtomicIntegerArray(parts);
            final Throwable res = ParallelFree.runBestEffort(context, parts, seen::incrementAndGet, null);
            Assert.assertNull(res);
            for (int i = 0; i < parts; i++) {
                Assert.assertEquals("part " + i, 1, seen.get(i));
            }

            // Failures in specific parts are folded without skipping other parts
            final AtomicIntegerArray seenWithErr = new AtomicIntegerArray(32);
            final RuntimeException prior = new RuntimeException("prior");
            final Throwable folded = ParallelFree.runBestEffort(context, 32, part -> {
                seenWithErr.incrementAndGet(part);
                if (part == 7 || part == 23) {
                    throw new IllegalStateException("boom " + part);
                }
            }, prior);
            Assert.assertSame(prior, folded);
            Assert.assertEquals(2, folded.getSuppressed().length);
            for (int i = 0; i < 32; i++) {
                Assert.assertEquals("part " + i, 1, seenWithErr.get(i));
            }
        }, configuration, LOG));
    }

    @Test
    public void testParallelFreeQuiescingSaturatedAndMidLaunchFailure() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("pfree-edge", 4, engine.getMetrics(), WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // 1) Fully saturated dispatcher (all launches rejected): owner drains all parts serially.
            final AtomicIntegerArray saturatedAll = new AtomicIntegerArray(32);
            final AtomicInteger attemptsAll = new AtomicInteger();
            final Throwable satErr = ParallelFree.runBestEffortForTest(
                    context,
                    32,
                    saturatedAll::incrementAndGet,
                    null,
                    (dispatcher, task, dispatchContext) -> {
                        attemptsAll.incrementAndGet();
                        return LaunchResult.SATURATED;
                    }
            );
            Assert.assertNull(satErr);
            Assert.assertEquals(1, attemptsAll.get());
            for (int i = 0; i < 32; i++) {
                Assert.assertEquals("part " + i, 1, saturatedAll.get(i));
            }

            // 2) Partially saturated dispatcher (1st worker launched, 2nd rejected): all parts visited once.
            final AtomicIntegerArray partialSeen = new AtomicIntegerArray(64);
            final AtomicInteger partialCalls = new AtomicInteger();
            final Throwable partialErr = ParallelFree.runBestEffortForTest(
                    context,
                    64,
                    partialSeen::incrementAndGet,
                    null,
                    (dispatcher, task, dispatchContext) -> {
                        if (partialCalls.getAndIncrement() == 0) {
                            return dispatcher.launchQueryTask(task, dispatchContext);
                        }
                        return LaunchResult.SATURATED;
                    }
            );
            Assert.assertNull(partialErr);
            for (int i = 0; i < 64; i++) {
                Assert.assertEquals("part " + i, 1, partialSeen.get(i));
            }

            // 3) Mid-launch exception while task 0 is actively executing inside freePart:
            //    runBestEffort must fold the failure, drain all parts, and await task 0 exit before returning.
            final int parts = 32;
            final Thread ownerThread = Thread.currentThread();
            final CountDownLatch workerEntered = new CountDownLatch(1);
            final CountDownLatch releaseWorker = new CountDownLatch(1);
            final AtomicInteger activeWorkers = new AtomicInteger();
            final AtomicBoolean workerFinished = new AtomicBoolean();
            final AtomicIntegerArray midSeen = new AtomicIntegerArray(parts);
            final AtomicInteger launchIdx = new AtomicInteger();
            final Throwable midErr = ParallelFree.runBestEffortForTest(
                    context,
                    parts,
                    part -> {
                        if (Thread.currentThread() != ownerThread) {
                            activeWorkers.incrementAndGet();
                            try {
                                workerEntered.countDown();
                                Assert.assertTrue("timed out waiting for worker release", releaseWorker.await(5, TimeUnit.SECONDS));
                                midSeen.incrementAndGet(part);
                                workerFinished.set(true);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            } finally {
                                activeWorkers.decrementAndGet();
                            }
                        } else {
                            midSeen.incrementAndGet(part);
                            if (part == parts - 1) {
                                releaseWorker.countDown();
                            }
                        }
                    },
                    null,
                    (dispatcher, task, dispatchContext) -> {
                        if (launchIdx.getAndIncrement() == 0) {
                            return dispatcher.launchQueryTask(task, dispatchContext);
                        }
                        try {
                            Assert.assertTrue("timed out waiting for task 0 entry", workerEntered.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        throw new IllegalStateException("launch boom");
                    }
            );
            Assert.assertEquals(0, activeWorkers.get());
            Assert.assertTrue(workerFinished.get());
            Assert.assertNotNull(midErr);
            Assert.assertEquals("launch boom", midErr.getMessage());
            for (int i = 0; i < parts; i++) {
                Assert.assertEquals("part " + i, 1, midSeen.get(i));
            }

            // 4) Quiescing dispatcher bypasses launches completely and falls back to serial drain.
            final QueryParallelFiberDispatcher dispatcher = engine.getMessageBus().getQueryParallelFiberDispatcher();
            Assert.assertNotNull(dispatcher);
            dispatcher.beginQuiesce();
            Assert.assertTrue(dispatcher.isQuiescing());
            final AtomicIntegerArray quiesceSeen = new AtomicIntegerArray(24);
            final Throwable quiesceErr = ParallelFree.runBestEffortForTest(
                    context,
                    24,
                    quiesceSeen::incrementAndGet,
                    null,
                    (d, task, dispatchContext) -> {
                        Assert.fail("must not launch while dispatcher is quiescing");
                        return LaunchResult.QUIESCING;
                    }
            );
            Assert.assertNull(quiesceErr);
            for (int i = 0; i < 24; i++) {
                Assert.assertEquals("part " + i, 1, quiesceSeen.get(i));
            }
        }, configuration, LOG));
    }
}
