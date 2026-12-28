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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.async.SlotGatedWorkStealingStrategy;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Regression tests for parallel GROUP BY error paths where an aggregate argument
 * throws mid-frame (e.g. an {@link ImplicitCastException} from converting a VARCHAR
 * column to LONG). Verifies that failing frames neither corrupt map entries for
 * subsequent frames nor leak slots or native memory.
 */
public class ParallelGroupByErrorTest extends AbstractCairoTest {
    private static final int MIXED_TABLE_ROW_COUNT = 384;

    @Override
    @Before
    public void setUp() {
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 24);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 256);
        super.setUp();
    }

    @Test
    public void testParallelGroupByImplicitCastErrorParquetFiberHost() throws Exception {
        testParallelGroupByImplicitCastError(WorkerPoolMode.FIBER_HOST, true, false);
    }

    @Test
    public void testParallelGroupByImplicitCastErrorParquetLegacy() throws Exception {
        testParallelGroupByImplicitCastError(WorkerPoolMode.LEGACY, true, false);
    }

    @Test
    public void testParallelGroupByImplicitCastErrorSharded() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        testParallelGroupByImplicitCastError(WorkerPoolMode.LEGACY, false, true);
    }

    @Test
    public void testParallelGroupByReducerCancelsBeforeSlotRelease() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            eng.execute("CREATE TABLE err_t (ts TIMESTAMP, k INT, lk LONG, vk VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            eng.execute("""
                    INSERT INTO err_t
                    SELECT timestamp_sequence('2024-01-01', 1_000_000L), 1::INT, x, 's1'
                    FROM long_sequence(32)""", ctx);

            final String[] queries = {
                    "SELECT k, approx_count_distinct(vk) FROM err_t",
                    "SELECT k, approx_count_distinct(vk) FROM err_t WHERE lk IS NOT NULL",
            };
            for (String sql : queries) {
                if (ctx.getQueryEngine() == QueryEngine.BATCH) {
                    // PerWorkerLocks and UnorderedPageFrameSequence slot-release ordering are LEGACY AsyncGroupBy internals.
                    assertImplicitCastFailure(eng, ctx, sql);
                    continue;
                }
                try (RecordCursorFactory factory = eng.select(sql, ctx)) {
                    final AsyncGroupByRecordCursorFactory asyncFactory = unwrapAsyncGroupByFactory(factory);
                    final UnorderedPageFrameSequence<AsyncGroupByAtom> frameSequence = asyncFactory.getFrameSequence();
                    final PerWorkerLocks locks = TestUtils.findPerWorkerLocks(factory, sql);
                    final CountDownLatch workerAcquired = new CountDownLatch(1);
                    final AtomicBoolean sawActiveOnSlotRelease = new AtomicBoolean(false);
                    final AtomicInteger workerSlotReleases = new AtomicInteger(0);

                    locks.setTestAcquireLatch(workerAcquired);
                    locks.setTestBeforeSlotRelease(() -> {
                        if (frameSequence.isActive()) {
                            sawActiveOnSlotRelease.set(true);
                        }
                        workerSlotReleases.incrementAndGet();
                    });
                    try {
                        boolean failed = false;
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                // consume
                            }
                        } catch (ImplicitCastException e) {
                            Assert.assertTrue("unexpected message: " + e.getMessage(),
                                    e.getMessage().contains("inconvertible value:"));
                            failed = true;
                        }
                        Assert.assertTrue("expected ImplicitCastException for: " + sql, failed);
                        TestUtils.assertNoSlotLeak(factory, sql);
                    } finally {
                        locks.setTestAcquireLatch(null);
                        locks.setTestBeforeSlotRelease(null);
                    }

                    Assert.assertEquals("expected worker to acquire slot for: " + sql, 0, workerAcquired.getCount());
                    Assert.assertTrue("expected at least one worker slot release for: " + sql, workerSlotReleases.get() > 0);
                    Assert.assertFalse(
                            "failing reducer released per-worker slot while frame sequence was still active for: " + sql,
                            sawActiveOnSlotRelease.get()
                    );
                }
            }
        });
    }

    @Test
    public void testParallelGroupByLocalReduceError() throws Exception {
        // Without background workers draining the unordered reduce queue and with
        // work-stealing threshold 0, filling the queue makes shouldSteal(0) return
        // false and forces dispatch() onto the reduceLocally() fallback path.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 0);
        assertMemoryLeak(() -> {
            final int rows = engine.getMessageBus().getUnorderedPageFrameReduceQueue().getCycle() + 4;
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 2)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                ctx.initNow();
                engine.execute("CREATE TABLE local_t (ts TIMESTAMP, k INT, k2 INT, k3 INT, vk VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                engine.execute(
                        "INSERT INTO local_t SELECT timestamp_sequence('2024-01-01', 1_000_000L), 1::INT, 2::INT, 3::INT, 's1' FROM long_sequence(" + rows + ")",
                        ctx
                );
                assertImplicitCastFailure(engine, ctx, "SELECT k, k2, k3, approx_count_distinct(vk) FROM local_t");
            }
        });
    }

    @Test
    public void testParallelGroupingSetsImplicitCastError() throws Exception {
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, false);
            for (int i = 0; i < 4; i++) {
                assertImplicitCastFailure(
                        eng,
                        ctx,
                        "SELECT k, approx_count_distinct(vk), count_distinct(vk % 10L) FROM t WHERE lk IS NOT NULL GROUP BY ROLLUP(k)"
                );
                assertImplicitCastFailure(
                        eng,
                        ctx,
                        "SELECT k, approx_count_distinct(vk), count_distinct(vk % 10L) FROM t GROUP BY ROLLUP(k)"
                );
            }
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelHashJoinGroupByImplicitCastError() throws Exception {
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, false);
            eng.execute("CREATE TABLE dim (k INT, tag SYMBOL)", ctx);
            eng.execute("INSERT INTO dim VALUES (1, 'a'), (2, 'b')", ctx);
            for (int i = 0; i < 4; i++) {
                assertImplicitCastFailureWithPlan(
                        eng,
                        ctx,
                        "SELECT dim.tag, sum(t.vk % 10L) FROM t JOIN dim ON t.k = dim.k WHERE t.lk IS NOT NULL",
                        "Hash Join Group By"
                );
                assertImplicitCastFailureWithPlan(
                        eng,
                        ctx,
                        "SELECT dim.tag, sum(t.vk % 10L) FROM t JOIN dim ON t.k = dim.k",
                        "Hash Join Group By"
                );
            }
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelGroupByNotKeyedImplicitCastError() throws Exception {
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, true);
            for (int i = 0; i < 4; i++) {
                assertImplicitCastFailure(eng, ctx, "SELECT approx_count_distinct(vk), count_distinct(vk % 10L) FROM t");
                assertImplicitCastFailure(eng, ctx, "SELECT count(), approx_count_distinct(vk) FROM t");
                assertImplicitCastFailure(eng, ctx, "SELECT approx_count_distinct(vk), mode(vk % 10L) FROM t WHERE lk IS NOT NULL");
            }
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelGroupByUnfilteredImplicitCastError() throws Exception {
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, false);
            for (int i = 0; i < 16; i++) {
                assertImplicitCastFailure(eng, ctx, "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(vk % 10L), mode(vk % 10L) FROM t");
            }
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelHorizonJoinImplicitCastError() throws Exception {
        runWithPool(WorkerPoolMode.LEGACY, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, false);
            eng.execute("CREATE TABLE quotes (ts TIMESTAMP, k INT, p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            eng.execute("INSERT INTO quotes SELECT timestamp_sequence('2024-01-01', 60_000_000L), 1::INT, x::DOUBLE FROM long_sequence(100)", ctx);
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT t.k, t.k2, t.k3, approx_count_distinct(t.vk), count_distinct(t.vk % 10L) FROM t HORIZON JOIN quotes q ON (t.k = q.k) RANGE FROM 0s TO 1m STEP 1m AS h WHERE t.lk IS NOT NULL"
            );
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT t.k, t.k2, t.k3, approx_count_distinct(t.vk) FROM t HORIZON JOIN quotes q ON (t.k = q.k) RANGE FROM 0s TO 1m STEP 1m AS h"
            );
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT approx_count_distinct(t.vk) FROM t HORIZON JOIN quotes q ON (t.k = q.k) RANGE FROM 0s TO 1m STEP 1m AS h WHERE t.lk IS NOT NULL"
            );
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT approx_count_distinct(t.vk) FROM t HORIZON JOIN quotes q ON (t.k = q.k) RANGE FROM 0s TO 1m STEP 1m AS h"
            );
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelMultiHorizonJoinImplicitCastError() throws Exception {
        runWithPool(WorkerPoolMode.LEGACY, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, false);
            eng.execute("CREATE TABLE q1 (ts TIMESTAMP, k INT, p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            eng.execute("CREATE TABLE q2 (ts TIMESTAMP, k INT, p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            eng.execute("INSERT INTO q1 SELECT timestamp_sequence('2024-01-01', 60_000_000L), 1::INT, x::DOUBLE FROM long_sequence(100)", ctx);
            eng.execute("INSERT INTO q2 SELECT timestamp_sequence('2024-01-01', 60_000_000L), 1::INT, x::DOUBLE FROM long_sequence(100)", ctx);
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT t.k, t.k2, t.k3, approx_count_distinct(t.vk), avg(q1.p), avg(q2.p) FROM t HORIZON JOIN q1 ON (t.k = q1.k) HORIZON JOIN q2 ON (t.k = q2.k) RANGE FROM 0s TO 1m STEP 1m AS h WHERE t.lk IS NOT NULL"
            );
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT t.k, t.k2, t.k3, approx_count_distinct(t.vk), avg(q1.p), avg(q2.p) FROM t HORIZON JOIN q1 ON (t.k = q1.k) HORIZON JOIN q2 ON (t.k = q2.k) RANGE FROM 0s TO 1m STEP 1m AS h"
            );
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT approx_count_distinct(t.vk), avg(q1.p), avg(q2.p) FROM t HORIZON JOIN q1 ON (t.k = q1.k) HORIZON JOIN q2 ON (t.k = q2.k) RANGE FROM 0s TO 1m STEP 1m AS h WHERE t.lk IS NOT NULL"
            );
            assertImplicitCastFailure(
                    eng,
                    ctx,
                    "SELECT approx_count_distinct(t.vk), avg(q1.p), avg(q2.p) FROM t HORIZON JOIN q1 ON (t.k = q1.k) HORIZON JOIN q2 ON (t.k = q2.k) RANGE FROM 0s TO 1m STEP 1m AS h"
            );
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelTopKImplicitCastError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED, "true");
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, false);
            for (int i = 0; i < 4; i++) {
                assertImplicitCastFailureWithPlan(
                        eng,
                        ctx,
                        "SELECT k, lk FROM t WHERE vk % 10L = 5 ORDER BY lk LIMIT 5",
                        "Async Top K"
                );
            }
            assertValidQueryWorks(eng, ctx);
        });
    }

    @Test
    public void testParallelTopKUnfilteredError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_PAGE_SIZE, 1024);
        setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, 1024);
        runWithPool(WorkerPoolMode.LEGACY, 4, 2, (eng, ctx) -> {
            eng.execute("CREATE TABLE big_t (ts TIMESTAMP, k INT, vk VARCHAR) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            eng.execute("""
                    INSERT INTO big_t
                    SELECT timestamp_sequence('2024-01-01', 60_000_000L), (x % 100)::INT, lpad(x::VARCHAR, 64, 'a')
                    FROM long_sequence(2000)""", ctx);
            final String sql = "SELECT k, vk FROM big_t ORDER BY vk LIMIT 1000";
            // CAIRO_SQL_SORT_KEY_MAX_BYTES bounds LEGACY EncodedSort only; BATCH enforces CAIRO_QUERY_MEMORY_LIMIT_BYTES.
            if (ctx.getQueryEngine() != QueryEngine.BATCH) {
                for (int i = 0; i < 16; i++) {
                    try (RecordCursorFactory factory = eng.select(sql, ctx)) {
                        final TextPlanSink sink = new TextPlanSink();
                        sink.of(factory, ctx);
                        Assert.assertTrue(sink.getSink().toString().contains("Async Top K"));
                        boolean failed = false;
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                // consume
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue(
                                    "unexpected message: " + e.getMessage(),
                                    e.getMessage().contains("cairo.sql.sort.key.max.bytes")
                            );
                            failed = true;
                        }
                        Assert.assertTrue("expected EncodedSort memory cap breach", failed);
                        TestUtils.assertNoSlotLeak(factory, sql);
                    }
                }
            }
            assertQuery(sql).withEngine(eng).withContext(ctx).noLeakCheck()
                    .withBatchPlanContaining("Top K", "limit: 1000")
                    .assertsPlanContaining("Async Top K");
            assertBatchMemoryLimit(eng, ctx, sql, 4 * 1024L);
        });
    }

    private static AsyncGroupByRecordCursorFactory unwrapAsyncGroupByFactory(RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null && !(current instanceof AsyncGroupByRecordCursorFactory)) {
            current = current.getBaseFactory();
        }
        Assert.assertNotNull("expected AsyncGroupByRecordCursorFactory in plan", current);
        return (AsyncGroupByRecordCursorFactory) current;
    }

    private static void assertImplicitCastFailure(CairoEngine eng, SqlExecutionContext ctx, String sql) throws Exception {
        assertImplicitCastFailureWithPlan(eng, ctx, sql, null);
    }

    private static void assertImplicitCastFailureWithPlan(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String sql,
            String expectedPlanFragment
    ) throws Exception {
        try (RecordCursorFactory factory = eng.select(sql, ctx)) {
            if (expectedPlanFragment != null) {
                // BATCH names Top K and Hash Join operators without LEGACY's "Async Top K" / "Hash Join Group By" prefixes.
                final String expected = ctx.getQueryEngine() == QueryEngine.BATCH
                        ? switch (expectedPlanFragment) {
                    case "Async Top K" -> "Top K";
                    case "Hash Join Group By" -> "Hash Join";
                    default -> expectedPlanFragment;
                }
                        : expectedPlanFragment;
                final TextPlanSink sink = new TextPlanSink();
                sink.of(factory, ctx);
                Assert.assertTrue(
                        "expected plan containing '" + expected + "', got:\n" + sink.getSink(),
                        sink.getSink().toString().contains(expected)
                );
            }
            final AtomicBoolean failed = new AtomicBoolean(false);
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                while (cursor.hasNext()) {
                    // consume
                }
            } catch (ImplicitCastException e) {
                Assert.assertTrue("unexpected message: " + e.getMessage(),
                        e.getMessage().contains("inconvertible value:"));
                failed.set(true);
            }
            Assert.assertTrue("expected ImplicitCastException for: " + sql, failed.get());
            if (ctx.getQueryEngine() != QueryEngine.BATCH) {
                // assertNoSlotLeak inspects LEGACY Async* factory PerWorkerLocks atoms.
                TestUtils.assertNoSlotLeak(factory, sql);
            }
        }
    }

    private static void assertShardedImplicitCastFailure(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String sql,
            int iterations
    ) throws Exception {
        for (int iter = 0; iter < iterations; iter++) {
            if (ctx.getQueryEngine() == QueryEngine.BATCH) {
                // AsyncGroupByRecordCursorFactory sharding and PerWorkerLocks hooks are LEGACY-only internals.
                assertImplicitCastFailure(eng, ctx, sql);
                continue;
            }
            try (RecordCursorFactory factory = eng.select(sql, ctx)) {
                final AsyncGroupByRecordCursorFactory asyncFactory = unwrapAsyncGroupByFactory(factory);
                final AsyncGroupByAtom atom = asyncFactory.getAtom();
                final UnorderedPageFrameSequence<AsyncGroupByAtom> frameSequence = asyncFactory.getFrameSequence();
                final PerWorkerLocks locks = TestUtils.findPerWorkerLocks(factory, sql);
                // SlotGatedWorkStealingStrategy holds the owner off every frame until this latch
                // reaches zero. Each worker slot acquisition counts it down once, and a query never
                // acquires more slots than it has frames, so acquisitions alone never open it: only
                // the hook below does, once a worker releases its slot after a failure in a sharded
                // reducer. Until then the workers take every frame in queue order, so the first
                // failing frame runs on a worker, and the valid frames ahead of it have already
                // flipped sharding on.
                final CountDownLatch ownerGate = new CountDownLatch(MIXED_TABLE_ROW_COUNT + 1);
                final AtomicBoolean sawShardedFailure = new AtomicBoolean(false);
                locks.setTestAcquireLatch(ownerGate);
                locks.setTestBeforeSlotRelease(() -> {
                    if (atom.isSharded() && !frameSequence.isActive()) {
                        sawShardedFailure.set(true);
                        while (ownerGate.getCount() > 0) {
                            ownerGate.countDown();
                        }
                    }
                });
                try {
                    boolean failed = false;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // consume
                        }
                    } catch (ImplicitCastException e) {
                        Assert.assertTrue("unexpected message: " + e.getMessage(),
                                e.getMessage().contains("inconvertible value:"));
                        failed = true;
                    }
                    Assert.assertTrue("expected ImplicitCastException for: " + sql, failed);
                    TestUtils.assertNoSlotLeak(factory, sql);
                    Assert.assertTrue("expected a worker to fail inside a sharded reducer for: " + sql, sawShardedFailure.get());
                } finally {
                    locks.setTestAcquireLatch(null);
                    locks.setTestBeforeSlotRelease(null);
                }
            }
        }
    }

    private static void createMixedVarcharTable(CairoEngine eng, SqlExecutionContext ctx, boolean toParquet) throws Exception {
        createMixedVarcharTable(eng, ctx, toParquet, false);
    }

    private static void createMixedVarcharTable(
            CairoEngine eng,
            SqlExecutionContext ctx,
            boolean toParquet,
            boolean sharded
    ) throws Exception {
        eng.execute("""
                CREATE TABLE t (
                    ts TIMESTAMP,
                    k INT,
                    k2 INT,
                    k3 INT,
                    lk LONG,
                    vk VARCHAR
                ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
        // 8 daily partitions with 48 rows each, using a 12-byte composite key (k, k2, k3)
        // so MapFactory chooses OrderedMap (whose heap is not zeroed on clear/reopen).
        // Make lk IS NOT NULL selective (~20% of rows) so Parquet late materialization
        // returns PageFrameFilteredMemoryRecord and takes aggregateFilteredNonSharded().
        // For non-sharded runs, early partitions start with invalid varchars ('s1') to throw
        // in computeFirst(), while later partitions hold valid numeric varchars ('5') so a
        // frame reusing the same worker slot hits computeNext() on the same key.
        // For sharded runs, use 4 distinct keys with valid rows first so early frames flip
        // sharding on before the trailing partitions throw inside the sharded reducers.
        final String keyExpr = sharded ? "(x % 4)::INT" : "1::INT";
        final String vkExpr = sharded
                ? "CASE WHEN x > 336 THEN 's1' ELSE '5' END"
                : "CASE WHEN x <= 96 THEN 's1' ELSE '5' END";
        eng.execute(
                "INSERT INTO t SELECT timestamp_sequence('2024-01-01', 1_800_000_000L), "
                        + keyExpr + ", 2::INT, 3::INT, "
                        + "CASE WHEN x % 5 = 0 THEN x ELSE NULL END, "
                        + vkExpr
                        + " FROM long_sequence(" + MIXED_TABLE_ROW_COUNT + ")",
                ctx
        );
        if (toParquet) {
            eng.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
        }
    }

    private void assertValidQueryWorks(CairoEngine eng, SqlExecutionContext ctx) throws Exception {
        assertValidQueryWorks(eng, ctx, false);
    }

    private void assertValidQueryWorks(CairoEngine eng, SqlExecutionContext ctx, boolean sharded) throws Exception {
        final String sql = """
                SELECT
                    k,
                    k2,
                    k3,
                    approx_count_distinct(lk % 3L) acd,
                    count_distinct(lk) cd,
                    mode(CASE WHEN lk <= 200 THEN 10L ELSE lk END) m
                FROM t
                WHERE lk IS NOT NULL
                ORDER BY k""";
        final String expected = sharded ? """
                k\tk2\tk3\tacd\tcd\tm
                0\t2\t3\t3\t19\t10
                1\t2\t3\t3\t19\t10
                2\t2\t3\t3\t19\t10
                3\t2\t3\t3\t19\t10
                """ : """
                k\tk2\tk3\tacd\tcd\tm
                1\t2\t3\t3\t76\t10
                """;
        assertQuery(sql).withEngine(eng).withContext(ctx).expectSize().returns(expected);
    }

    private void runWithPool(WorkerPoolMode mode, PoolTask task) throws Exception {
        runWithPool(mode, 4, 2, task);
    }

    private void runWithPool(WorkerPoolMode mode, int poolWorkers, int sharedQueryWorkers, PoolTask task) throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool("parallelGroupByErr", poolWorkers, Metrics.DISABLED, mode);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, sharedQueryWorkers)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                ctx.initNow();
                task.run(engine, ctx);
            } finally {
                pool.halt();
            }
        });
    }

    private void testParallelGroupByImplicitCastError(WorkerPoolMode mode, boolean toParquet, boolean sharded) throws Exception {
        runWithPool(mode, (eng, ctx) -> {
            createMixedVarcharTable(eng, ctx, toParquet, sharded);
            // Warm the native allocator with a valid parallel GROUP BY so freed OrderedMap
            // heaps carry non-zero bytes (including former HLL/set pointers) if reused uninitialized.
            assertValidQueryWorks(eng, ctx, sharded);

            // Seed the native allocator's free list with non-zero bytes across small page
            // sizes so an uninitialized OrderedMap heap slot would hold a bogus pointer.
            for (int sz : new int[]{256, 512, 1024, 2048, 4096}) {
                final long[] bufs = new long[16];
                for (int i = 0; i < bufs.length; i++) {
                    bufs[i] = Unsafe.malloc(sz, MemoryTag.NATIVE_DEFAULT);
                    Vect.memset(bufs[i], sz, 0x55);
                }
                for (long buf : bufs) {
                    Unsafe.free(buf, sz, MemoryTag.NATIVE_DEFAULT);
                }
            }

            final String[] queries = sharded ? new String[]{
                    "SELECT k, k2, k3, approx_count_distinct(vk) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(vk % 10L), mode(vk % 10L) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, approx_count_distinct(vk) FROM t",
                    "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(vk % 10L), mode(vk % 10L) FROM t",
            } : new String[]{
                    "SELECT k, k2, k3, approx_count_distinct(vk) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(vk % 10L), mode(vk % 10L) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, count(), approx_count_distinct(lk), approx_count_distinct(vk), mode(lk) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(lk) FROM t WHERE lk IS NOT NULL LIMIT 39",
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                ctx.setJitMode(jitMode);
                for (String sql : queries) {
                    if (sharded) {
                        assertShardedImplicitCastFailure(eng, ctx, sql, 4);
                    } else {
                        for (int iter = 0; iter < 8; iter++) {
                            assertImplicitCastFailure(eng, ctx, sql);
                        }
                    }
                }
            }
            assertValidQueryWorks(eng, ctx, sharded);
        });
    }

    @FunctionalInterface
    private interface PoolTask {
        void run(CairoEngine engine, SqlExecutionContext ctx) throws Exception;
    }
}
