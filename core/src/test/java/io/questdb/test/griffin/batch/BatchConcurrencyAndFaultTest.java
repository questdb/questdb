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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Concurrency, deadlock-freedom, lifecycle, and fault-injection regression tests for the batch threading, DAG,
 * exchange, and morsel scheduler runtime (Test Gaps 1, 2, 3, 4, 5, 7, 8, 11, 12, and 14).
 */
public class BatchConcurrencyAndFaultTest extends AbstractCairoTest {

    /**
     * Gap 1 (C1): Two-input Parquet consumers (ASOF JOIN, BatchMerge / UNION ALL ORDER BY, and Hash Join) under tight
     * memory limits must never deadlock when drivers in one segment park holding decode pages while another segment
     * needs decode-page capacity.
     */
    @Test(timeout = 60_000)
    public void testCrossSegmentParquetAsofAndMergeNoDecodePageDeadlock() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            // 4 daily Parquet partitions of 1_000 rows each with 2_000-byte strings (~2 MiB per day page),
            // matching BatchEngineTest's page-admission pressure so tight limits trigger real page waits
            // and evictParkedPages() across segments without deadlocking.
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT x, (x % 17)::INT k, rpad('a' || x, 2_000, 'x')::VARCHAR v,
                            timestamp_sequence('2024-01-01', 86_400_000L) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE b AS (
                        SELECT x, (x % 17)::INT k, rpad('b' || x, 2_000, 'y')::VARCHAR v,
                            timestamp_sequence('2024-01-01', 86_400_000L) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE a CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            final String[] queries = {
                    "SELECT count(), sum(a.x), sum(b.x), sum(length(a.v)), sum(length(b.v)) FROM a ASOF JOIN b",
                    "SELECT count(), sum(x), sum(length(v)) FROM (SELECT x, v, ts FROM a UNION ALL SELECT x, v, ts FROM b ORDER BY ts)",
                    "SELECT count(), sum(a.x), sum(length(a.v)) FROM a JOIN (SELECT k, max(length(v)) mx FROM b GROUP BY k) m ON a.k = m.k",
            };
            // Each table has x=1..4_000 (sum=8_002_000), length(v)=2_000 (sum=8_000_000), identical ts, and k=x%17 (0..16).
            final String[] expected = {
                    "count\tsum\tsum1\tsum2\tsum3\n4000\t8002000\t8002000\t8000000\t8000000\n",
                    "count\tsum\tsum1\n8000\t16004000\t16000000\n",
                    "count\tsum\tsum1\n4000\t8002000\t8000000\n",
            };
            final AtomicInteger pageWaits = new AtomicInteger();
            final int[] successes = new int[queries.length];
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.getBatchTestHooks().setPageWaitObserver(pageWaits::incrementAndGet);
            try {
                for (long limit : new long[]{16L << 20, 7L << 19, 3L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    for (int i = 0; i < queries.length; i++) {
                        try {
                            final String actual = batchRows(compiler, context, queries[i]);
                            TestUtils.assertEquals(queries[i] + " limit=" + limit, expected[i], actual);
                            successes[i]++;
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM failure: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        }
                    }
                }
                for (int i = 0; i < queries.length; i++) {
                    Assert.assertTrue("expected at least one tight limit to succeed for " + queries[i], successes[i] >= 1);
                }
                Assert.assertTrue("expected decode page waits under tight limits", pageWaits.get() > 0);
            } finally {
                engine.getBatchTestHooks().setPageWaitObserver(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    /**
     * Gap 2 (C2): Cross-thread {@code BufferOwner.unpin()} detaches the unpinning thread's Resource Group carrier delta
     * before {@code MemoryTracker.releaseRetained()}, both while the query tracker is open and when two worker threads
     * unpin after the query thread closes its tracker reference.
     */
    @Test(timeout = 30_000)
    public void testResourceGroupCrossThreadBufferOwnerUnpin() throws Exception {
        assertMemoryLeak(BatchWhiteBoxVerifiers::verifyCrossThreadResourceGroupUnpin);
    }

    /**
     * Gap 3 (C3): Latch-synchronized unit verification of {@code SharedRows.finish()} racing with {@code isProducing},
     * {@code SharedInput.stop()} synchronized against {@code complete()}, and unopened {@code GuardedInput} readers.
     */
    @Test(timeout = 30_000)
    public void testSharedRowsFinishWhileProducingAndStopRace() throws Exception {
        assertMemoryLeak(() -> BatchWhiteBoxVerifiers.verifySharedRowsFinishWhileProducingAndStopRace(sqlExecutionContext));
    }

    /**
     * Gap 3 (C3): A shared result referenced inside a guarded read branch that is skipped at runtime releases cleanly
     * without leaking {@code unfinishedReaders} or native buffers across executions that flip the guard.
     */
    @Test(timeout = 30_000)
    public void testSharedResultInsideUnchosenGuardedBranch() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k FROM long_sequence(12))", context);
            final String sql = """
                    WITH g AS (SELECT k, sum(v) s, max(ts) ts FROM t GROUP BY k)
                    SELECT l.k, g.s FROM d l LEFT JOIN g ON l.k = g.k WHERE g.ts >= $1
                    UNION ALL
                    SELECT k, s FROM g ORDER BY 1, 2""";
            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setStr(0, "2024-01-02T00:00:00.000000Z");
            final String plan = batchRows(compiler, context, "EXPLAIN " + sql);
            TestUtils.assertContains(plan, "Shared Result");
            // g has k=0..9 with sum(v): k=0 -> 12750, k=1..9 -> 12250+50*k; all max(ts) are on 2024-01-21.
            // d has k=1..12; LEFT JOIN produces NULL g.ts/g.s for k=10..12.
            // QuestDB evaluates NULL >= NULL as true, so $1=null matches k=10..12 while $1='2025-...' matches none.
            final String expectedAllMatched = """
                    k\ts
                    0\t12750
                    1\t12300
                    1\t12300
                    2\t12350
                    2\t12350
                    3\t12400
                    3\t12400
                    4\t12450
                    4\t12450
                    5\t12500
                    5\t12500
                    6\t12550
                    6\t12550
                    7\t12600
                    7\t12600
                    8\t12650
                    8\t12650
                    9\t12700
                    9\t12700
                    """;
            final String expectedNullBind = """
                    k\ts
                    0\t12750
                    1\t12300
                    2\t12350
                    3\t12400
                    4\t12450
                    5\t12500
                    6\t12550
                    7\t12600
                    8\t12650
                    9\t12700
                    10\tnull
                    11\tnull
                    12\tnull
                    """;
            final String expectedNoneMatched = """
                    k\ts
                    0\t12750
                    1\t12300
                    2\t12350
                    3\t12400
                    4\t12450
                    5\t12500
                    6\t12550
                    7\t12600
                    8\t12650
                    9\t12700
                    """;
            final String[][] tsCases = {
                    {"2024-01-02T00:00:00.000000Z", expectedAllMatched},
                    {null, expectedNullBind},
                    {"2025-01-01T00:00:00.000000Z", expectedNoneMatched},
                    {"2024-01-02T00:00:00.000000Z", expectedAllMatched},
            };
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (String[] tc : tsCases) {
                    binds.setStr(0, tc[0]);
                    TestUtils.assertEquals("ts=" + tc[0], tc[1], rows(factory, context));
                }
            }
        });
    }

    /**
     * Gap 4 (C4): Nested {@code HandedOutRows} ({@code S1 -> S2 -> C1}) with downstream {@code StagePreparation}
     * ({@code JoinBuild}, {@code Gate}, and {@code RIGHT JOIN LateRows}) must register and run every stage preparation
     * before probing or emitting unmatched rows.
     */
    @Test(timeout = 30_000)
    public void testNestedHandedOutRowsWithDownstreamStagePreparation() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 20)::INT k, (x % 7)::INT x, x v FROM long_sequence(4_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, (x % 5)::INT w FROM long_sequence(25))", context);
            engine.execute("CREATE TABLE e AS (SELECT x::INT w, (x * 10)::LONG bonus FROM long_sequence(10))", context);

            final String[] queries = {
                    """
                    WITH g AS (SELECT k, x, sum(v) s FROM t GROUP BY k, x),
                         h AS (SELECT g.x, g.s, d.w FROM g JOIN d ON g.k = d.k)
                    SELECT e.w, sum(h.s) hs, count(e.bonus) eb FROM h RIGHT JOIN e ON h.w = e.w GROUP BY e.w
                    UNION ALL
                    SELECT w, max(s), count() FROM h WHERE s > (SELECT avg(bonus) FROM e) GROUP BY w
                    UNION ALL
                    SELECT k, sum(s), count() FROM g GROUP BY k""",
                    """
                    WITH g AS (SELECT k, x, sum(v) s FROM t GROUP BY k, x),
                         h AS (SELECT g.k, g.s, d.w FROM g JOIN d ON g.k = d.k)
                    SELECT h.w, sum(h.s) hs, count(e.w) ec FROM h FULL JOIN e ON h.w = e.w GROUP BY h.w
                    UNION ALL
                    SELECT w, min(s), max(k)::LONG FROM h GROUP BY w
                    UNION ALL
                    SELECT x, sum(s), count() FROM g GROUP BY x""",
            };
            final String[] expectedQueries = {
                    expectedNestedHandedOutQuery0(),
                    expectedNestedHandedOutQuery1(),
            };
            for (boolean shareSmall : new boolean[]{false, true}) {
                engine.getBatchTestHooks().setSmallDataShared(shareSmall);
                try {
                    for (int i = 0; i < queries.length; i++) {
                        final String sql = queries[i];
                        final String expected = expectedQueries[i];
                        final String plan = batchRows(compiler, context, "EXPLAIN " + sql);
                        TestUtils.assertContains(plan, "handed out to");
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (int run = 0; run < 2; run++) {
                                TestUtils.assertEquals(sql + " shareSmall=" + shareSmall + " run=" + run,
                                        expected, sortedLines(rows(factory, context)));
                            }
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }
        });
    }

    /**
     * Gap 5 (C5 & H8): Early cursor close, {@code LIMIT}, row error, and cancellation during overlapped
     * {@code UnionInput.prepareBranch()} / {@code phaseAhead} must stop all started branches and release preparations
     * cleanly before driver pipelines release.
     */
    @Test(timeout = 30_000)
    public void testUnionInputOverlappedPrepareEarlyCloseErrorAndCancel() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t1 AS (SELECT (x % 100)::INT k, x v FROM long_sequence(8_000))", context);
            engine.execute("CREATE TABLE t2 AS (SELECT (x % 100)::INT k, x v FROM long_sequence(8_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, x w FROM long_sequence(100))", context);

            final String unionSql = """
                    SELECT a.k, a.v, d.w FROM t1 a JOIN d ON a.k = d.k
                    UNION ALL
                    SELECT b.k, b.v, d.w FROM t2 b JOIN d ON b.k = d.k WHERE (b.v::DOUBLE * $1)::DECIMAL(5, 1) >= 0::DECIMAL(5, 1)
                    UNION ALL
                    SELECT k, sum(v), count() FROM t1 GROUP BY k""";

            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setDouble(0, 1.0);
            final String expected = expectedUnionOverlapRows();

            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(unionSql, context).getRecordCursorFactory()) {
                // Early close after 1 row while branch 1/2 may prepare ahead
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                // Branch 1 failure during execution -> stops overlapped branches cleanly
                binds.setDouble(0, 100.0);
                Assert.assertThrows(ImplicitCastException.class, () -> rows(factory, context));
                // Clean recovery on the same factory
                binds.setDouble(0, 1.0);
                TestUtils.assertEquals(expected, sortedLines(rows(factory, context)));
                // Cancellation mid-execution via circuit breaker
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            // drain until cancelled
                        }
                    });
                    Assert.assertTrue(err.getFlyweightMessage().toString(), err.isInterruption());
                } finally {
                    breaker.reset();
                }
                // Still works cleanly after cancel
                TestUtils.assertEquals(expected, sortedLines(rows(factory, context)));
            }
        });
    }

    /**
     * Gap 5 (C5): {@code JoinSides} ({@code BuildSide.SMALLER}) with nested {@code JoinBuild}s, flipping
     * {@code isMasterBuilt} between executions while injecting an open failure on execution 2 so
     * {@code EitherInput.Reader}'s {@code isOpen} guard never releases the wrong branch's pipeline.
     */
    @Test(timeout = 30_000)
    public void testJoinSidesNestedBuildsAndMasterFlipOpenFailure() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t1 AS (SELECT (x % 10)::INT k, x v FROM long_sequence(20))", context);
            engine.execute("CREATE TABLE t2 AS (SELECT (x % 10)::INT k, x v FROM long_sequence(200))", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, x w FROM long_sequence(10))", context);

            final String sql = """
                    SELECT a.k, b.k bk, a.s, b.s bs
                    FROM (SELECT t1.k, sum(t1.v) s FROM t1 JOIN d ON t1.k = d.k GROUP BY t1.k) a
                    CROSS JOIN (SELECT t2.k, sum(t2.v) s FROM t2 JOIN d ON t2.k = d.k GROUP BY t2.k) b
                    WHERE a.s + b.s > 0
                    ORDER BY 1, 2""";

            final String expected1 = expectedJoinSidesRows(false);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // Execution 1: t1 < t2 (builds master)
                TestUtils.assertEquals(expected1, rows(factory, context));

                // Grow t1 well past t2 so execution 2 flips BuildSide.SMALLER from master to slave,
                // AND fail open at OPEN_STEP before EitherInput.Reader.beginOpen runs!
                engine.execute("INSERT INTO t1 SELECT (x % 10)::INT, x + 100 FROM long_sequence(1_000)", context);
                final AtomicInteger openSteps = new AtomicInteger();
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    if (stage == BatchTestHooks.OPEN_STEP && openSteps.incrementAndGet() == 2) {
                        throw new IllegalStateException("injected open failure on flip");
                    }
                });
                try {
                    final IllegalStateException err = Assert.assertThrows(IllegalStateException.class, () -> rows(factory, context));
                    Assert.assertEquals("injected open failure on flip", err.getMessage());
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                }

                // Execution 3 (flipped side, clean open): must match exact expected sums without UAF or corrupted pipeline
                final String expected2 = expectedJoinSidesRows(true);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals(expected2, rows(factory, context));

                // Early close after 1 row, followed by another full read
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                TestUtils.assertEquals(expected2, rows(factory, context));
            }
        });
    }

    /**
     * Gap 7 (C7 & H5): {@code MorselScheduler.openPhases()} / {@code stop()} monotonicity against {@code fail()} and
     * {@code endInput(int)}, plus {@code claimWaiters} wakeup on {@code endInput()} / exhaustion.
     */
    @Test(timeout = 30_000)
    public void testMorselSchedulerMonotonicityAndClaimWaiterWakeups() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) ->
                BatchWhiteBoxVerifiers.verifyMorselSchedulerMonotonicityAndWakeups(engine, context));
    }

    @Test(timeout = 30_000)
    public void testMorselSchedulerCompleteAndPhaseEndedClaimWakeups() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) ->
                BatchWhiteBoxVerifiers.verifyMorselSchedulerCompleteAndPhaseEndedClaimWakeups(engine, context));
    }

    /**
     * Gap 8 (C8): Reusing one compiled factory with a bind variable from {@code LIMIT -N} (where
     * {@code resumeAfterErrors()} runs with {@code openDriverCount == 1} or late-opened drivers) to {@code LIMIT +N}
     * with row errors on Driver 1+ must NEVER retain stale {@code isResumingAfterErrors} state or swallow errors.
     */
    @Test(timeout = 30_000)
    public void testPooledReuseFromNegativeLimitToPositiveLimitRowErrors() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            // Incompatible array shapes at row 100 (early) and row 15_000 (Driver 1+)
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id,
                            CASE WHEN x = 100 OR x = 15_000 THEN ARRAY[1.0, 2.0, 3.0] ELSE ARRAY[x::DOUBLE, 1.0] END a,
                            ARRAY[1.0, 1.0] b,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setLong(0, -5);
            final String sql = "SELECT id FROM t WHERE (a * b)[1] > 0 LIMIT $1";
            final String expectedTail = "id\n19996\n19997\n19998\n19999\n20000\n";
            final String expectedHead = "id\n1\n2\n3\n4\n5\n";

            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // 1) LIMIT -5: succeeds (last 5 rows follow last failing row 15_000)
                binds.setLong(0, -5);
                TestUtils.assertEquals(expectedTail, rows(factory, context));

                // 2) LIMIT +100_000 on the SAME factory: MUST throw incompatible shapes error!
                binds.setLong(0, 100_000);
                final CairoException err1 = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                TestUtils.assertContains(err1.getFlyweightMessage(), "arrays have incompatible shapes");

                // 3) LIMIT -5 again (with smallDataShared=false then true so late drivers also test propagation)
                binds.setLong(0, -5);
                TestUtils.assertEquals(expectedTail, rows(factory, context));

                // 4) LIMIT +5 (before row 100): succeeds cleanly
                binds.setLong(0, 5);
                TestUtils.assertEquals(expectedHead, rows(factory, context));

                // 5) LIMIT +16_000 (past row 15_000): MUST throw again!
                binds.setLong(0, 16_000);
                final CairoException err2 = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                TestUtils.assertContains(err2.getFlyweightMessage(), "arrays have incompatible shapes");
            }
        });
    }

    /**
     * Gap 11 (H3): Fault injection in {@code BatchDriver.Task.run()} when {@code wait.arm()} throws (both with normal
     * and throwing {@code wait.close()}) and when {@code letGoOfPagesFor()} throws during {@code QueryPendingException}.
     */
    @Test(timeout = 30_000)
    public void testBatchDriverTaskRunWaitArmAndLetGoOfPagesFaults() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x v FROM long_sequence(20_000))", context);
            final String sql = "SELECT sum(v) FROM t WHERE v > 0";
            final String expected = "sum\n200010000\n";

            // Part A: wait.arm() throws on a worker task (normal close and throwing close)
            engine.getBatchTestHooks().setSmallDataShared(true);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (boolean failClose : new boolean[]{false, true}) {
                    final AtomicInteger closeCount = new AtomicInteger();
                    final AtomicBoolean injected = new AtomicBoolean();
                    engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                        if (stage != BatchTestHooks.OPEN_STEP && injected.compareAndSet(false, true)) {
                            sink.accept(new TaskWait() {
                                @Override
                                public void arm(Runnable wake) {
                                    throw new RuntimeException("injected arm fault");
                                }

                                @Override
                                public void close() {
                                    closeCount.incrementAndGet();
                                    if (failClose) {
                                        throw new RuntimeException("injected close fault");
                                    }
                                }

                                @Override
                                public int getReason() {
                                    return FiberWaitCoordinator.REASON_PROGRESS;
                                }
                            });
                            throw QueryPendingException.INSTANCE;
                        }
                    });
                    try {
                        final RuntimeException err = Assert.assertThrows(RuntimeException.class, () -> rows(factory, context));
                        Assert.assertEquals("injected arm fault", err.getMessage());
                        Assert.assertEquals(1, closeCount.get());
                    } finally {
                        engine.getBatchTestHooks().setPendingInjection(null);
                    }
                    // Subsequent execution on the same factory succeeds cleanly
                    TestUtils.assertEquals(expected, rows(factory, context));
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }

            // Part B: letGoOfPagesFor() (via source.forgetPages()) throws under memory limit
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
            try {
                BatchWhiteBoxVerifiers.verifyBatchDriverLetGoOfPagesFault(engine, context);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Gap 11 (H4 & M6): Fault injection in {@code ExecutionMemory.leavePinned()} ({@code Kept.destroy()} and
     * {@code Kept.leave()} throwing) and {@code BatchOpen.resume()} ({@code sink.accept(wait)} throwing).
     */
    @Test(timeout = 30_000)
    public void testExecutionMemoryLeavePinnedAndBatchOpenResumeFaults() throws Exception {
        assertMemoryLeak(() -> {
            verifyExecutionMemoryLeavePinnedFaults();
            BatchWhiteBoxVerifiers.verifyBatchOpenResumeSinkFailure(sqlExecutionContext);
        });
    }

    private static void verifyExecutionMemoryLeavePinnedFaults() {
        // Case 1: destroy() throws for one Kept; remaining Kept destroys, pinned Kept receives PinnedMemory, close() is safe.
        {
            final ExecutionMemory memory = new ExecutionMemory(null);
            final AtomicInteger destroyed0 = new AtomicInteger();
            final AtomicInteger destroyed1 = new AtomicInteger();
            final AtomicReference<ExecutionMemory.PinnedMemory> pinnedRef = new AtomicReference<>();
            try {
                memory.setNext();
                memory.begin(null);
                final long[] addr0 = new long[]{memory.calloc(4096)};
                final long[] addr1 = new long[]{memory.calloc(4096)};
                final ExecutionMemory.Kept kept0 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyed0.incrementAndGet();
                        if (addr0[0] != 0) {
                            addr0[0] = memory.free(addr0[0], 4096);
                            memory.remove(this);
                        }
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept kept1 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyed1.incrementAndGet();
                        if (addr1[0] != 0) {
                            addr1[0] = memory.free(addr1[0], 4096);
                        }
                        // Deliberately throw before calling memory.remove(this)
                        throw new RuntimeException("injected destroy fault");
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept kept2 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        memory.remove(this);
                    }

                    @Override
                    public boolean isPinned() {
                        return true;
                    }

                    @Override
                    public boolean leave(ExecutionMemory.PinnedMemory pinned) {
                        pinned.retain();
                        pinnedRef.set(pinned);
                        return true;
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(kept0);
                memory.add(kept1);
                memory.add(kept2);
                final Throwable failure = memory.end(true, null);
                Assert.assertNotNull("expected injected destroy fault", failure);
                Assert.assertTrue(failure.getMessage(), failure.getMessage().contains("injected destroy fault"));
                Assert.assertEquals(1, destroyed0.get());
                Assert.assertEquals(1, destroyed1.get());
                Assert.assertNotNull("expected pinned object to receive PinnedMemory", pinnedRef.get());
                pinnedRef.get().release();
            } finally {
                memory.close();
            }
            Assert.assertEquals("ExecutionMemory.close() double-destroyed failed Kept", 1, destroyed1.get());
        }

        // Case 2: leave() itself throws; other Kept still destroys and pinned.release() still runs in finally.
        {
            final ExecutionMemory memory = new ExecutionMemory(null);
            final AtomicInteger destroyed0 = new AtomicInteger();
            try {
                memory.setNext();
                memory.begin(null);
                final long[] addr0 = new long[]{memory.calloc(4096)};
                final ExecutionMemory.Kept kept0 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyed0.incrementAndGet();
                        if (addr0[0] != 0) {
                            addr0[0] = memory.free(addr0[0], 4096);
                            memory.remove(this);
                        }
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept faultyLeave = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        memory.remove(this);
                    }

                    @Override
                    public boolean isPinned() {
                        return true;
                    }

                    @Override
                    public boolean leave(ExecutionMemory.PinnedMemory pinned) {
                        throw new RuntimeException("injected leave fault");
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(kept0);
                memory.add(faultyLeave);
                final Throwable failure = memory.end(true, null);
                Assert.assertNotNull("expected injected leave fault", failure);
                Assert.assertTrue(failure.getMessage(), failure.getMessage().contains("injected leave fault"));
                Assert.assertEquals("expected kept0 destroy after leave fault", 1, destroyed0.get());
            } finally {
                memory.close();
            }
        }
    }

    /**
     * Gap 12 (H6): {@code RIGHT JOIN} and {@code FULL JOIN} multi-phase {@code LateRows} over empty and 1-row
     * {@code HashGroupsInput}, {@code SortedInput}, {@code WindowInput}, and {@code StoredInput} must skip empty
     * phase 0 cleanly and preserve parallel drivers for unmatched right-side rows.
     */
    @Test(timeout = 30_000)
    public void testMultiPhaseLateRowsOverEmptyAndSinglePartInputs() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-late-rows-h6", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE empty_t (k INT, v LONG)", context);
                engine.execute("CREATE TABLE one_t AS (SELECT 1::INT k, 100L v FROM long_sequence(1))", context);
                engine.execute("CREATE TABLE r AS (SELECT x::INT k, (x * 10)::LONG w FROM long_sequence(60_000))", context);

                final String[] queries = {
                        // Empty & 1-row HashGroupsInput -> RIGHT / FULL JOIN
                        "SELECT count(), sum(r.w), count(g.k) FROM (SELECT k, sum(v) s FROM empty_t GROUP BY k) g RIGHT JOIN r ON g.k = r.k",
                        "SELECT count(), sum(r.w), count(g.k) FROM (SELECT k, sum(v) s FROM one_t GROUP BY k) g FULL JOIN r ON g.k = r.k",
                        // Empty & 1-row SortedInput -> RIGHT / FULL JOIN
                        "SELECT count(), sum(r.w), count(s.k) FROM (SELECT k, v FROM empty_t ORDER BY v) s RIGHT JOIN r ON s.k = r.k",
                        "SELECT count(), sum(r.w), count(s.k) FROM (SELECT k, v FROM one_t ORDER BY v) s FULL JOIN r ON s.k = r.k",
                        // Empty & 1-row WindowInput -> RIGHT / FULL JOIN
                        "SELECT count(), sum(r.w), count(w.k) FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) rn FROM empty_t) w RIGHT JOIN r ON w.k = r.k",
                        "SELECT count(), sum(r.w), count(w.k) FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) rn FROM one_t) w FULL JOIN r ON w.k = r.k",
                        // Empty & 1-row StoredInput (shared CTE read twice) -> RIGHT / FULL JOIN
                        "WITH g AS (SELECT k, sum(v) s FROM empty_t GROUP BY k) SELECT count(), sum(r.w) FROM g RIGHT JOIN r ON g.k = r.k UNION ALL SELECT count(), max(s) FROM g",
                        "WITH g AS (SELECT k, sum(v) s FROM one_t GROUP BY k) SELECT count(), sum(r.w) FROM g FULL JOIN r ON g.k = r.k UNION ALL SELECT count(), max(s) FROM g",
                };
                final String[] expectedQueries = {
                        "count\tsum\tcount1\n60000\t18000300000\t0\n",
                        "count\tsum\tcount1\n60000\t18000300000\t1\n",
                        "count\tsum\tcount1\n60000\t18000300000\t0\n",
                        "count\tsum\tcount1\n60000\t18000300000\t1\n",
                        "count\tsum\tcount1\n60000\t18000300000\t0\n",
                        "count\tsum\tcount1\n60000\t18000300000\t1\n",
                        "count\tsum\n0\tnull\n60000\t18000300000\n",
                        "count\tsum\n1\t100\n60000\t18000300000\n",
                };
                final FiberRuntime runtime = pool.getFiberRuntime();
                for (boolean shareSmall : new boolean[]{false, true}) {
                    engine.getBatchTestHooks().setSmallDataShared(shareSmall);
                    try {
                        for (int i = 0; i < queries.length; i++) {
                            final String sql = queries[i];
                            final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                            final String actual = sortedLines(batchRows(compiler, context, sql));
                            TestUtils.assertEquals(sql + " shareSmall=" + shareSmall, expectedQueries[i], actual);
                            Assert.assertTrue("expected parallel drivers preserved for LateRows on " + sql,
                                    runtime.getLaunchCount(LaunchResult.LAUNCHED) > launchesBefore);
                        }
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            }, configuration, LOG);
        });
    }

    /**
     * Gap 12 (H7): {@code WindowStream.leaveMorsel()} must drop kept batches and wake sibling drivers waiting on the
     * stream turn under {@code LIMIT}, row errors, and tight memory limits without deadlock or native leak.
     */
    @Test(timeout = 30_000)
    public void testWindowStreamLeaveMorselUnderLimitErrorAndMemoryLimit() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 5)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            engine.getBatchTestHooks().setStreamedWindowSplit(true);
            try {
                // Early exit via LIMIT while drivers hold kept batches in WindowStream
                final String limitSql = "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM t LIMIT 50";
                final String expectedLimit = expectedWindowStreamRows(50, false);
                TestUtils.assertEquals(expectedLimit, batchRows(compiler, context, limitSql));

                // Row error mid-window while other drivers wait on turn -> wakes all and recovers cleanly
                final String errSql = "SELECT k, (v::DOUBLE * $1)::DECIMAL(6, 1) d, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM t";
                final BindVariableService binds = context.getBindVariableService();
                binds.clear();
                binds.setDouble(0, 1.0);
                final String expectedFull = expectedWindowStreamRows(40_000, true);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(errSql, context).getRecordCursorFactory()) {
                    binds.setDouble(0, 100.0);
                    Assert.assertThrows(ImplicitCastException.class, () -> rows(factory, context));
                    binds.setDouble(0, 1.0);
                    TestUtils.assertEquals(expectedFull, rows(factory, context));
                }
            } finally {
                engine.getBatchTestHooks().setStreamedWindowSplit(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Gap 14: {@code enoughRows} wake-after-park with a consumer-side rejecting filter, {@code BatchUnnest} late driver
     * open under {@code LIMIT} and memory limit (M4), {@code RowView.toTop()} resetting {@code isConsumerWaiting} (M7),
     * and {@code SharedResult} + {@code SharedDictionaries} reuse across {@code TRUNCATE} / {@code ALTER TABLE}.
     */
    @Test(timeout = 60_000)
    public void testEnoughRowsUnnestLateOpenRowViewToTopAndSharedResultDdlReuse() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            // 1) enoughRows wake-after-park with consumer-side rejecting filter
            engine.execute("CREATE TABLE t AS (SELECT x v, ('s' || (x % 20))::SYMBOL s FROM long_sequence(50_000))", context);
            final String[][] enoughRowsCases = {
                    {
                            "SELECT v FROM (SELECT v FROM t UNION ALL SELECT v + 100_000 FROM t) WHERE v % 7_919 = 0 LIMIT 5",
                            "v\n7919\n15838\n23757\n31676\n39595\n"
                    },
                    {
                            "SELECT v FROM (SELECT v FROM t) WHERE test_latched_counter() AND v > 49_990 LIMIT 5",
                            "v\n49991\n49992\n49993\n49994\n49995\n"
                    },
            };
            for (String[] tc : enoughRowsCases) {
                TestLatchedCounterFunctionFactory.reset(null);
                TestUtils.assertEquals(tc[0], tc[1], batchRows(compiler, context, tc[0]));
            }

            // 2) BatchUnnest late open (openOtherDrivers) under LIMIT + memory limit (M4)
            engine.execute("""
                    CREATE TABLE u AS (
                        SELECT x id,
                            CASE WHEN x % 50 = 0 THEN ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE] ELSE NULL::DOUBLE[] END arr,
                            CASE WHEN x % 50 = 0 THEN ('[{"a":' || x || '},{"a":' || (x + 1) || '}]')::VARCHAR ELSE '[]'::VARCHAR END j
                        FROM long_sequence(40_000)
                    )""", context);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try {
                final String[][] unnestCases = {
                        {"SELECT u.id, e.v FROM u, UNNEST(u.arr) e(v) LIMIT 5", expectedUnnestArrayRows(5)},
                        {"SELECT u.id, e.v FROM u, UNNEST(u.arr) e(v) LIMIT 500", expectedUnnestArrayRows(500)},
                        {"SELECT u.id, e.a FROM u, UNNEST(u.j COLUMNS(a INT)) e(a) LIMIT 5", expectedUnnestJsonRows(5)},
                        {"SELECT u.id, e.a FROM u, UNNEST(u.j COLUMNS(a INT)) e(a) LIMIT 500", expectedUnnestJsonRows(500)},
                };
                for (String[] tc : unnestCases) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(tc[0], context).getRecordCursorFactory()) {
                        for (int run = 0; run < 2; run++) {
                            TestUtils.assertEquals(tc[0] + " run=" + run, tc[1], rows(factory, context));
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 3) RowView.toTop() resets isConsumerWaiting after PENDING (M7)
            final String rowViewSql = "SELECT v FROM t WHERE v <= 10";
            final String expectedRowView = "v\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n";
            final AtomicBoolean firedPending = new AtomicBoolean();
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (stage != BatchTestHooks.OPEN_STEP && firedPending.compareAndSet(false, true)) {
                    sink.accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                            wake.run();
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_PROGRESS;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }
            });
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile(rowViewSql, context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    final ResultBatch batch = ResultBatch.of(cursor, wait -> wait.close());
                    Assert.assertNotNull(batch);
                    // First poll returns PENDING (sets isConsumerWaiting = true on RowView)
                    Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                    // Rewind via toTop() without completing the pending poll: must reset isConsumerWaiting = false
                    cursor.toTop();
                    // Blocking then unblocking delivery must behave cleanly after toTop()
                    cursor.setDeliveryBlocked(true);
                    cursor.setDeliveryBlocked(false);
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    TestUtils.assertEquals(expectedRowView, actual);
                }
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
            }

            // 4) SharedResult + SharedDictionaries reuse across TRUNCATE and ALTER TABLE ADD COLUMN
            engine.execute("CREATE TABLE sd AS (SELECT ('s' || (x % 10))::SYMBOL s, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sharedDictSql = """
                    WITH g AS (SELECT s, count() c, sum(v) sv FROM sd WHERE s = 's1' OR s = 's2' GROUP BY s)
                    SELECT a.s, a.c, b.sv FROM g a JOIN g b ON a.s = b.s ORDER BY a.s""";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sharedDictSql, context).getRecordCursorFactory()) {
                TestUtils.assertEquals("s\tc\tsv\ns1\t500\t1248000\ns2\t500\t1248500\n", rows(factory, context));

                engine.execute("TRUNCATE TABLE sd", context);
                TestUtils.assertEquals("s\tc\tsv\n", rows(factory, context));

                engine.execute("ALTER TABLE sd ADD COLUMN extra LONG", context);
                engine.execute("INSERT INTO sd SELECT CASE WHEN x % 3 = 0 THEN 's99' WHEN x % 3 = 1 THEN 's1' ELSE 's2' END::SYMBOL, x, timestamp_sequence('2024-01-02', 1_000_000), x * 2 FROM long_sequence(3_000)", context);
                // Reusing the pre-ALTER factory raises TableReferenceOutOfDateException cleanly without leaking
                Assert.assertThrows(TableReferenceOutOfDateException.class, () -> rows(factory, context));
            }
            // Recompiling after ALTER TABLE ADD COLUMN runs cleanly with the new symbol dictionary
            TestUtils.assertEquals(
                    "s\tc\tsv\ns1\t1000\t1499500\ns2\t1000\t1500500\n",
                    batchRows(compiler, context, sharedDictSql)
            );
        });
    }

    /**
     * Gap 14: Deterministic cancellation while parked in {@code OrderedGather}, {@code ReadyGather}, {@code LocalSinks}
     * (join/group merge), and {@code MemoryTurns} ({@code Unnest} under memory limit) using latches/observers and zero
     * {@code Thread.sleep()}.
     */
    @Test(timeout = 60_000)
    public void testCancellationWhileDeterministicallyParked() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 50)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, x w FROM long_sequence(50))", context);

            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) context).with(breaker);

            // 1) Parked in OrderedGather: tight memory limit forces workers ahead of head to park in OrderedGather
            final CountDownLatch parkedInOrdered = new CountDownLatch(1);
            engine.getBatchTestHooks().setGatherWaitObserver(count -> {
                if (count >= 1) {
                    parkedInOrdered.countDown();
                }
            });
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile("SELECT k, v, rpad(v::VARCHAR, 256, 'x') p FROM t", context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue("driver did not park in OrderedGather", parkedInOrdered.await(20, TimeUnit.SECONDS));
                    breaker.cancel();
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            // drain until cancelled
                        }
                    });
                    Assert.assertTrue(err.getFlyweightMessage().toString(), err.isInterruption());
                }
            } finally {
                engine.getBatchTestHooks().setGatherWaitObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                breaker.reset();
            }

            // 2) Parked in ReadyGather under memory limit (leaseLimit == 1)
            engine.execute("CREATE TABLE rg (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            engine.execute("INSERT INTO rg SELECT CASE WHEN x % 7 = 0 THEN 'a' ELSE 'b' END, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(60_000)", context);
            context.changePageFrameSizes(32, 128);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final String readySql = "SELECT min(v), max(v), count(v), sum(v) FROM rg WHERE s = 'a' AND v + rnd_long(0, 1, 0) > 0";
                final StringSink plan = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "EXPLAIN " + readySql, plan);
                TestUtils.assertContains(plan, "delivers ready batches");

                final CountDownLatch parkedInReady = new CountDownLatch(1);
                engine.getBatchTestHooks().setGatherWaitObserver(count -> {
                    if (count >= 1) {
                        parkedInReady.countDown();
                        breaker.cancel();
                    }
                });
                try (RecordCursorFactory factory = compiler.compile(readySql, context).getRecordCursorFactory()) {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    Assert.assertTrue(err.getFlyweightMessage().toString(), err.isInterruption());
                    Assert.assertEquals("driver did not park in ReadyGather", 0, parkedInReady.getCount());
                }
            } finally {
                engine.getBatchTestHooks().setGatherWaitObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                breaker.reset();
            }

            // 3) Parked in LocalSinks during parallel Window merge round (StoredWindow)
            final CountDownLatch inMerge = new CountDownLatch(1);
            final CountDownLatch releaseMerge = new CountDownLatch(1);
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.getBatchTestHooks().setMergeObserver((meta, task, tasks) -> {
                if (task == 0) {
                    inMerge.countDown();
                    try {
                        releaseMerge.await(20, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            try {
                final Thread canceller = new Thread(() -> {
                    try {
                        if (inMerge.await(20, TimeUnit.SECONDS)) {
                            breaker.cancel();
                            releaseMerge.countDown();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, "cancel-local-sinks");
                canceller.start();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY v) FROM t", context).getRecordCursorFactory()) {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    Assert.assertTrue(err.getFlyweightMessage().toString(), err.isInterruption());
                    Assert.assertEquals("LocalSinks merge observer did not fire", 0, inMerge.getCount());
                }
                canceller.join(20_000);
            } finally {
                releaseMerge.countDown();
                engine.getBatchTestHooks().setMergeObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                breaker.reset();
            }

            // 4) Parked in MemoryTurns (Unnest of large JSON docs under 1-driver memory limit)
            engine.execute("CREATE TABLE un AS (SELECT x id, ('[{\"a\":' || x || ',\"s\":\"' || rpad('', 524_000, 'a') || '\"},{\"a\":-1}]')::VARCHAR j, "
                    + "timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(24)) TIMESTAMP(ts) PARTITION BY DAY", context);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            final AtomicInteger seen = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (seen.incrementAndGet() == 4) {
                        breaker.cancel();
                    }
                    return true;
                }
            });
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT un.id, e.a FROM un, UNNEST(un.j COLUMNS(a INT)) e(a) WHERE test_latched_counter()", context).getRecordCursorFactory()) {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    Assert.assertTrue(err.getFlyweightMessage().toString(), err.isInterruption());
                    Assert.assertTrue("callback did not cancel during UNNEST", seen.get() >= 4);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                breaker.reset();
            }
        });
    }

    /**
     * Round-2 #2: {@code OrderedGather.release()} and {@code ReadyGather.release()} must wait for any concurrent
     * {@code stop()} drainer so no lease is still being returned after {@code release()} completes.
     */
    @Test(timeout = 30_000)
    public void testGatherConcurrentStopAndReleaseDrain() throws Exception {
        assertOnWorkers(2, (engine, compiler, context) -> BatchWhiteBoxVerifiers.verifyGatherConcurrentStopAndReleaseDrain(engine, context));
    }

    /**
     * Round-2 #4: Cross-thread {@code SnapshotPages.release()} racing against {@code MorselReaderBase.openReader()}
     * must allocate a fresh {@code SnapshotPages} when {@code isUnreferenced() == true} but {@code free()} has not
     * finished yet.
     */
    @Test(timeout = 30_000)
    public void testSnapshotPagesCrossThreadReuseRace() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sp AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory f1 = select("SELECT x, ts FROM sp");
                    RecordCursorFactory f2 = select("SELECT x, ts FROM sp")
            ) {
                BatchOperatorWhiteBoxVerifiers.verifySnapshotPagesCrossThreadReuseRace(f1, f2, sqlExecutionContext);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Round-2 #5 & #6: Throwing {@code clear()} inside {@code BufferPool.LocalCache}, oversized column bypass, and
     * OOM on spent reopen in {@code BufferPool.takeColumn()} / {@code takeMapping()}.
     */
    @Test(timeout = 30_000)
    public void testBufferPoolLocalCacheAndSpentReopenFaults() throws Exception {
        assertMemoryLeak(BatchWhiteBoxVerifiers::verifyBufferPoolLocalCacheAndSpentReopenFaults);
    }

    /**
     * Round-2 #3, #9 & #12:
     * <ul>
     *   <li>{@code canSkipWaitScope} inside {@code SideWork} yields and honours cancellation cleanly on a fiber.</li>
     *   <li>Quiescing fallback between {@code openDrivers()} and {@code startDrivers()} under a memory limit binds
     *       {@code single}, decode window, and {@code batchWriters} cleanly.</li>
     *   <li>{@code JoinProbe} with a WAL-waiting {@code ON} residual on a 1-driver mapped scan suspends/resumes
     *       cleanly and closes {@code BatchExecution.reusableOpen} on completion of {@code resumeOpen()}.</li>
     * </ul>
     */
    @Test(timeout = 60_000)
    public void testSideWorkYieldCancelQuiesceFallbackAndJoinProbeWalResidual() throws Exception {
        // 1) SideWork yield + cancellation on 1-driver mapped scan running on a parkable fiber
        final AtomicLong ticks = new AtomicLong();
        final DefaultTestCairoConfiguration clockConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public @NotNull io.questdb.std.datetime.NanosecondClock getNanosecondClock() {
                return () -> ticks.addAndGet(5_000_000L);
            }
        };
        assertMemoryLeak(() -> {
            final TestWorkerPool queryPool = new TestWorkerPool("sidework-query", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final TestWorkerPool netPool = new TestWorkerPool("sidework-net", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(queryPool, (engine, compiler, ignored) -> {
                engine.execute("CREATE TABLE sw AS (SELECT (x % 10)::INT k, x v FROM long_sequence(8_000))", ignored);
                netPool.start(LOG);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 2).with(sqlExecutionContext.getSecurityContext())) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                    ctx.with(breaker);
                    // Two joins in UNION ALL overlap preparations via SideWork while each 8,000-row scan is 1-driver (isAloneOpen)
                    final String sql = "SELECT count() FROM sw a JOIN sw b ON a.k = b.k UNION ALL SELECT count() FROM sw a JOIN sw b ON a.k = b.k";
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        final AtomicReference<Throwable> err = new AtomicReference<>();
                        final CountDownLatch done = new CountDownLatch(1);
                        Assert.assertSame(LaunchResult.LAUNCHED, netPool.getFiberRuntime().launch(new FiberTask() {
                            @Override
                            protected void onDone() {
                                done.countDown();
                            }

                            @Override
                            protected void onError(Throwable th) {
                                err.set(th);
                                done.countDown();
                            }

                            @Override
                            protected boolean runStep() {
                                SuspensionScope.enterTimerShards(engine.getTimerShards());
                                Fiber.current().beginSlice(ticks.get());
                                Assert.assertSame(LaunchResult.LAUNCHED, netPool.getFiberRuntime().launch(new FiberTask() {
                                    @Override
                                    protected boolean runStep() {
                                        breaker.cancel();
                                        return true;
                                    }
                                }));
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    while (cursor.hasNext()) {
                                        // drain until cancelled
                                    }
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                                } catch (SqlException e) {
                                    throw new AssertionError(e);
                                }
                                return true;
                            }
                        }));
                        Assert.assertTrue(done.await(20, TimeUnit.SECONDS));
                        if (err.get() != null) {
                            throw new AssertionError(err.get());
                        }
                        breaker.reset();
                        // Subsequent non-cancelled run succeeds cleanly with no leaked progress registration
                        // 10 keys * 800 * 800 = 6_400_000 rows per UNION ALL branch.
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals("count\n6400000\n6400000\n", rows(factory, ctx));
                    }
                } finally {
                    netPool.halt();
                }
            }, clockConfig, LOG);
        });

        // 2) Quiescing fallback between openDrivers() and startDrivers() under a tight memory limit
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("quiesce-mem", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final DefaultTestCairoConfiguration quiesceConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public long getQueryMemoryLimitBytes() {
                    return 8L << 20;
                }
            };
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE qm AS (SELECT x, rpad('q' || x, 64, 'a')::VARCHAR s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("ALTER TABLE qm CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                final String sql = "SELECT /*+ parallel(1) */ count(), sum(length(s)) FROM qm";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Open cursor (openDrivers() sees !quiescing -> isAloneOpen = true), then beginQuiesce() before first hasNext() (startDrivers()):
                    // quiescing fallback materializes single.open(), decodeWindowBytes, and batchWriters cleanly before runtime refuses the task.
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        pool.getFiberRuntime().beginQuiesce();
                        final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                            final StringSink sink = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        });
                        Assert.assertTrue(err.getFlyweightMessage().toString(), err.isInterruption());
                    }
                }
            }, quiesceConfig, LOG);
        });

        // 3) JoinProbe with WAL-waiting ON residual on 1-driver mapped TableScan + RowView.resumeOpen() closes reusableOpen (#9 & #12)
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("wal-probe", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final DefaultTestCairoConfiguration walConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE wp_a AS (SELECT x::INT k, x v FROM long_sequence(200))", context);
                engine.execute("CREATE TABLE wp_b AS (SELECT x::INT k, x * 2 w FROM long_sequence(50))", context);
                engine.execute("CREATE TABLE wal_gate (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                engine.execute("INSERT INTO wal_gate VALUES ('2024-01-01T00:00:00.000000Z', 1)", context);
                drainWalQueue(engine);

                final String sql = "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM wp_a a JOIN wp_b b ON a.k = b.k AND wait_wal_table('wal_gate')";
                final String expected = "count\tsum\tsum1\n50\t1275\t2550\n";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Pending WAL row forces JoinProbe.openResidual() to suspend BatchOpen -> RowView.resumeOpen() completes and closes reusableOpen!
                    engine.execute("INSERT INTO wal_gate VALUES ('2024-01-01T00:00:01.000000Z', 2)", context);
                    final SeqTxnTracker txnTracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("wal_gate"));
                    final long prevRegistrations = txnTracker.getWaiterRegistrationCount();
                    final AtomicReference<Throwable> applierErr = new AtomicReference<>();
                    final Thread applier = new Thread(() -> {
                        try {
                            TestUtils.assertEventually(() -> Assert.assertTrue(txnTracker.getWaiterRegistrationCount() > prevRegistrations), 20);
                            drainWalQueue(engine);
                        } catch (Throwable th) {
                            applierErr.compareAndSet(null, th);
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "wal-probe-applier");
                    applier.start();
                    final AtomicReference<Throwable> queryErr = new AtomicReference<>();
                    final CountDownLatch queryDone = new CountDownLatch(1);
                    final StringSink actual = new StringSink();
                    Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                        @Override
                        protected void onDone() {
                            queryDone.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            queryErr.set(th);
                            queryDone.countDown();
                        }

                        @Override
                        protected boolean runStep() {
                            SuspensionScope.enterTimerShards(engine.getTimerShards());
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            } catch (Throwable th) {
                                queryErr.set(th);
                            }
                            return true;
                        }
                    }));
                    Assert.assertTrue(queryDone.await(20, TimeUnit.SECONDS));
                    applier.join(20_000);
                    if (applierErr.get() != null) {
                        throw new AssertionError(applierErr.get());
                    }
                    if (queryErr.get() != null) {
                        throw new AssertionError(queryErr.get());
                    }
                    TestUtils.assertEquals(expected, actual);
                    BatchWhiteBoxVerifiers.assertReusableOpenClosed(factory);
                }
            }, walConfig, LOG);
        });
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-conc-fault", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, test::run, configuration, LOG);
        });
    }

    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private static String expectedJoinSidesRows(boolean hasExtraT1) {
        final long[] aSum = new long[10];
        final long[] bSum = new long[10];
        for (int x = 1; x <= 20; x++) {
            aSum[x % 10] += x;
        }
        if (hasExtraT1) {
            for (int x = 1; x <= 1_000; x++) {
                aSum[x % 10] += x + 100L;
            }
        }
        for (int x = 1; x <= 200; x++) {
            bSum[x % 10] += x;
        }
        final StringSink sink = new StringSink();
        sink.put("k\tbk\ts\tbs\n");
        for (int ak = 1; ak <= 9; ak++) {
            for (int bk = 1; bk <= 9; bk++) {
                sink.put(ak).put('\t').put(bk).put('\t').put(aSum[ak]).put('\t').put(bSum[bk]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedNestedHandedOutQuery0() {
        final long[][] gSum = new long[20][7];
        for (int x = 1; x <= 4_000; x++) {
            gSum[x % 20][x % 7] += x;
        }
        final long[] hSumByW = new long[5];
        final long[] hMaxByW = new long[5];
        final long[] hCntByW = new long[5];
        Arrays.fill(hMaxByW, Long.MIN_VALUE);
        for (int k = 1; k <= 19; k++) {
            final int w = k % 5;
            for (int x = 0; x < 7; x++) {
                final long s = gSum[k][x];
                hSumByW[w] += s;
                if (s > hMaxByW[w]) {
                    hMaxByW[w] = s;
                }
                hCntByW[w]++;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("w\ths\teb\n");
        // Branch 1: h RIGHT JOIN e (e.w = 1..10)
        for (int w = 1; w <= 4; w++) {
            sink.put(w).put('\t').put(hSumByW[w]).put('\t').put(hCntByW[w]).put('\n');
        }
        for (int w = 5; w <= 10; w++) {
            sink.put(w).put("\tnull\t1\n");
        }
        // Branch 2: h WHERE s > avg(bonus) = 55.0 (every s in h > 55_000) GROUP BY w
        for (int w = 0; w < 5; w++) {
            sink.put(w).put('\t').put(hMaxByW[w]).put('\t').put(hCntByW[w]).put('\n');
        }
        // Branch 3: g GROUP BY k (k = 0..19)
        for (int k = 0; k < 20; k++) {
            long sumS = 0;
            for (int x = 0; x < 7; x++) {
                sumS += gSum[k][x];
            }
            sink.put(k).put('\t').put(sumS).put("\t7\n");
        }
        return sortedLines(sink.toString());
    }

    private static String expectedNestedHandedOutQuery1() {
        final long[][] gSum = new long[20][7];
        for (int x = 1; x <= 4_000; x++) {
            gSum[x % 20][x % 7] += x;
        }
        final long[] hSumByW = new long[5];
        final long[] hMinByW = new long[5];
        final int[] hMaxKByW = new int[5];
        final long[] hCntByW = new long[5];
        Arrays.fill(hMinByW, Long.MAX_VALUE);
        for (int k = 1; k <= 19; k++) {
            final int w = k % 5;
            if (k > hMaxKByW[w]) {
                hMaxKByW[w] = k;
            }
            for (int x = 0; x < 7; x++) {
                final long s = gSum[k][x];
                hSumByW[w] += s;
                if (s < hMinByW[w]) {
                    hMinByW[w] = s;
                }
                hCntByW[w]++;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("w\ths\tec\n");
        // Branch 1: h FULL JOIN e GROUP BY h.w (w=0 unmatched left -> ec=0; w=1..4 matched; w=NULL unmatched e.w=5..10 -> ec=6)
        sink.put(0).put('\t').put(hSumByW[0]).put("\t0\n");
        for (int w = 1; w <= 4; w++) {
            sink.put(w).put('\t').put(hSumByW[w]).put('\t').put(hCntByW[w]).put('\n');
        }
        sink.put("null\tnull\t6\n");
        // Branch 2: h GROUP BY w -> w, min(s), max(k)::LONG
        for (int w = 0; w < 5; w++) {
            sink.put(w).put('\t').put(hMinByW[w]).put('\t').put(hMaxKByW[w]).put('\n');
        }
        // Branch 3: g GROUP BY x (x = 0..6) -> x, sum(s), 20
        for (int x = 0; x < 7; x++) {
            long sumS = 0;
            for (int k = 0; k < 20; k++) {
                sumS += gSum[k][x];
            }
            sink.put(x).put('\t').put(sumS).put("\t20\n");
        }
        return sortedLines(sink.toString());
    }

    private static String expectedUnionOverlapRows() {
        final StringSink sink = new StringSink();
        sink.put("k\tv\tw\n");
        final long[] sumByK = new long[100];
        for (int x = 1; x <= 8_000; x++) {
            final int k = x % 100;
            sumByK[k] += x;
            if (k != 0) {
                // Branches 1 and 2 each emit (k, x, k) for k = 1..99
                sink.put(k).put('\t').put(x).put('\t').put(k).put('\n');
                sink.put(k).put('\t').put(x).put('\t').put(k).put('\n');
            }
        }
        for (int k = 0; k < 100; k++) {
            sink.put(k).put('\t').put(sumByK[k]).put("\t80\n");
        }
        return sortedLines(sink.toString());
    }

    private static String expectedUnnestArrayRows(int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\tv\n");
        int emitted = 0;
        for (int x = 50; emitted < limit; x += 50) {
            for (int j = 0; j < 3 && emitted < limit; j++) {
                sink.put(x).put('\t').put((double) (x + j)).put('\n');
                emitted++;
            }
        }
        return sink.toString();
    }

    private static String expectedUnnestJsonRows(int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\ta\n");
        int emitted = 0;
        for (int x = 50; emitted < limit; x += 50) {
            for (int j = 0; j < 2 && emitted < limit; j++) {
                sink.put(x).put('\t').put(x + j).put('\n');
                emitted++;
            }
        }
        return sink.toString();
    }

    private static String expectedWindowStreamRows(int rowCount, boolean isDecimal) {
        final long[] runSum = new long[5];
        final StringSink sink = new StringSink();
        sink.put(isDecimal ? "k\td\ts\n" : "k\tv\ts\n");
        for (int x = 1; x <= rowCount; x++) {
            final int k = x % 5;
            runSum[k] += x;
            sink.put(k).put('\t');
            if (isDecimal) {
                sink.put(x).put(".0");
            } else {
                sink.put(x);
            }
            sink.put('\t').put((double) runSum[k]).put('\n');
        }
        return sink.toString();
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String sortedLines(String output) {
        final String[] lines = output.split("\n");
        if (lines.length <= 2) {
            return output;
        }
        Arrays.sort(lines, 1, lines.length);
        final StringSink sink = new StringSink();
        for (String line : lines) {
            sink.put(line).put('\n');
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
