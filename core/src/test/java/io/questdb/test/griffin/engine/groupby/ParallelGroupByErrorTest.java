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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Regression tests for parallel GROUP BY error paths where an aggregate argument
 * throws mid-frame (e.g. an {@link ImplicitCastException} from converting a VARCHAR
 * column to LONG). Verifies that failing frames neither corrupt map entries for
 * subsequent frames nor leak slots or native memory.
 */
public class ParallelGroupByErrorTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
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
            for (int i = 0; i < 16; i++) {
                try (RecordCursorFactory factory = eng.select("SELECT k, vk FROM big_t ORDER BY vk LIMIT 1000", ctx)) {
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
                }
            }
        });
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
                final TextPlanSink sink = new TextPlanSink();
                sink.of(factory, ctx);
                Assert.assertTrue(
                        "expected plan containing '" + expectedPlanFragment + "', got:\n" + sink.getSink(),
                        sink.getSink().toString().contains(expectedPlanFragment)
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
            if (factory instanceof AsyncGroupByRecordCursorFactory asyncFactory) {
                Assert.assertEquals(0, asyncFactory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
            }
        }
    }

    private static void assertValidQueryWorks(CairoEngine eng, SqlExecutionContext ctx) throws Exception {
        try (
                RecordCursorFactory factory = eng.select(
                        "SELECT k, k2, k3, approx_count_distinct(lk), count_distinct(lk), mode(lk) FROM t WHERE lk IS NOT NULL ORDER BY k",
                        ctx
                );
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            int rows = 0;
            while (cursor.hasNext()) {
                rows++;
            }
            Assert.assertEquals(1, rows);
        }
    }

    private static void createMixedVarcharTable(CairoEngine eng, SqlExecutionContext ctx, boolean toParquet) throws Exception {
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
        // Early partitions start with invalid varchars ('s1') to throw in computeFirst(),
        // while later partitions start with valid numeric varchars ('5') so a frame
        // reusing the same worker slot hits computeNext() on the same key.
        eng.execute("""
                INSERT INTO t
                SELECT
                    timestamp_sequence('2024-01-01', 1_800_000_000L),
                    1::INT,
                    2::INT,
                    3::INT,
                    CASE WHEN x % 5 = 0 THEN x ELSE NULL END,
                    CASE
                        WHEN x <= 96 THEN 's1'
                        ELSE '5'
                    END
                FROM long_sequence(384)""", ctx);
        if (toParquet) {
            eng.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
        }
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
            createMixedVarcharTable(eng, ctx, toParquet);
            // Warm the native allocator with a valid parallel GROUP BY so freed OrderedMap
            // heaps carry non-zero bytes (including former HLL/set pointers) if reused uninitialized.
            assertValidQueryWorks(eng, ctx);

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

            final String[] queries = {
                    "SELECT k, k2, k3, approx_count_distinct(vk) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(vk % 10L), mode(vk % 10L) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, count(), approx_count_distinct(lk), approx_count_distinct(vk), mode(lk) FROM t WHERE lk IS NOT NULL",
                    "SELECT k, k2, k3, approx_count_distinct(vk), count_distinct(lk) FROM t WHERE lk IS NOT NULL LIMIT 39",
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                ctx.setJitMode(jitMode);
                for (String sql : queries) {
                    for (int iter = 0; iter < (sharded ? 4 : 8); iter++) {
                        assertImplicitCastFailure(eng, ctx, sql);
                    }
                }
            }
            assertValidQueryWorks(eng, ctx);
        });
    }

    @FunctionalInterface
    private interface PoolTask {
        void run(CairoEngine engine, SqlExecutionContext ctx) throws Exception;
    }
}
