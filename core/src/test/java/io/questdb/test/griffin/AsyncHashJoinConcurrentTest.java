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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.MPSequence;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The parallel hash join under concurrency, on thread workers and on fiber workers, over inputs of
 * Parquet and native partitions: queries on many threads that saturate the shared query workers and
 * their queues, and executions whose owner thread runs tasks of its own sequences while the workers
 * hold theirs. A latch holds the workers inside the probe reducer, or inside a round of a
 * parallel build, until the owner ran a task of the same execution itself, so the interleaving does
 * not depend on timing. Every result compares with the ordinary plan, in order.
 */
public class AsyncHashJoinConcurrentTest extends AbstractCairoTest {
    private static final Log LOG = LogFactory.getLog(AsyncHashJoinConcurrentTest.class);
    // A LEFT join whose ON residual reads d alone, which the build runs over d's rows: the stage hands
    // d's chains on, one tuple per probe row, so no frame continues past a cap of one tuple.
    private static final String PUSHED = "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND d.w % 3 = 0";
    private static final String ATOM = AsyncHashJoinAtom.class.getName();
    private static final String STAGE = HashJoinBuildStage.class.getName();
    private static final StackWalker STACK_WALKER = StackWalker.getInstance();
    private static final int WORKER_COUNT = 4;

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        super.setUp();
    }

    @After
    public void resetLatchedCounter() {
        TestLatchedCounterFunctionFactory.reset(null);
    }

    @Test
    public void testConcurrentQueriesSaturateFiberWorkers() throws Exception {
        assertConcurrentQueries(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testConcurrentQueriesSaturateThreadWorkers() throws Exception {
        assertConcurrentQueries(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testConcurrentSmallInterpretedFilterBuildsOnFiberWorkers() throws Exception {
        assertConcurrentSmallInterpretedFilterBuilds(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testConcurrentSmallInterpretedFilterBuildsOnThreadWorkers() throws Exception {
        assertConcurrentSmallInterpretedFilterBuilds(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testOwnerRunsProbeTasksWhileWorkersHoldTheirsOnFiberWorkers() throws Exception {
        assertOwnerRunsTasksWhileWorkersHoldTheirs(WorkerPoolMode.FIBER_HOST, false);
    }

    @Test
    public void testOwnerRunsProbeTasksWhileWorkersHoldTheirsOnThreadWorkers() throws Exception {
        assertOwnerRunsTasksWhileWorkersHoldTheirs(WorkerPoolMode.LEGACY, false);
    }

    @Test
    public void testOwnerRunsRoundTasksWhileWorkersHoldTheirsOnFiberWorkers() throws Exception {
        assertOwnerRunsTasksWhileWorkersHoldTheirs(WorkerPoolMode.FIBER_HOST, true);
    }

    @Test
    public void testOwnerRunsRoundTasksWhileWorkersHoldTheirsOnThreadWorkers() throws Exception {
        assertOwnerRunsTasksWhileWorkersHoldTheirs(WorkerPoolMode.LEGACY, true);
    }

    @Test
    public void testFourPausedHashJoinsLeaveFourShardsFreeOnFiberWorkers() throws Exception {
        assertFourPausedHashJoinsLeaveFourShardsFree(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testFourPausedHashJoinsLeaveFourShardsFreeOnThreadWorkers() throws Exception {
        assertFourPausedHashJoinsLeaveFourShardsFree(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testNestedCrossJoinOfHashJoinsLeavesShardFreeOnFiberWorkers() throws Exception {
        assertNestedCrossJoinOfHashJoinsLeavesShardFree(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testNestedCrossJoinOfHashJoinsLeavesShardFreeOnThreadWorkers() throws Exception {
        assertNestedCrossJoinOfHashJoinsLeavesShardFree(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testPausedHashJoinExecutionModesLeaveShardFree() throws Exception {
        // 0 workers gives exact local-reduce counts across execution modes: JIT on/off, native and
        // Parquet probes, ASC/DESC, swapped/unswapped, single/multi-stage star joins, capped-frame
        // continuation pending vs mid-stream ramped window, empty probe/build, and single-frame probe.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        AsyncHashJoinRecordCursorFactory.setFirstTaskRowsForTesting(5);
        try {
            assertMemoryLeak(() -> TestUtils.execute(null, (db, compiler, ignore) -> {
                Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
                Assert.assertEquals(16, db.getMessageBus().getPageFrameReduceQueue(0).getCycle());
                try (SqlExecutionContextImpl context = newContext(db)) {
                    context.setParallelGroupByEnabled(true);
                    context.setStreamGroupByEnabled(true);
                    db.execute("""
                            CREATE TABLE p_tab AS (
                                SELECT (x % 20)::INT k, (x % 10)::INT k2, x v,
                                    timestamp_sequence('2024-01-01', 432_000_000) ts
                                FROM long_sequence(2_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, context);
                    db.execute("ALTER TABLE p_tab CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
                    db.execute("CREATE TABLE b1 AS (SELECT (x % 20)::INT k, x w FROM long_sequence(100))", context);
                    db.execute("CREATE TABLE b2 AS (SELECT (x % 10)::INT k2, x z FROM long_sequence(50))", context);
                    db.execute("CREATE TABLE empty_tab (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                    db.execute("CREATE TABLE one_frame AS (SELECT (x % 5)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY", context);

                    final String probeSql = "SELECT ts, count() c, sum(v) s FROM p_tab SAMPLE BY 1h";
                    context.changePageFrameSizes(10, 10);
                    context.setStreamGroupByEnabled(false);
                    final String expectedProbe;
                    try (RecordCursorFactory f = compiler.compile(probeSql, context).getRecordCursorFactory()) {
                        expectedProbe = result(f, context);
                    }
                    context.setStreamGroupByEnabled(true);

                    final String[] holderQueries = {
                            // Native + Parquet probe, INNER, ASC (first frame capped at 5 rows -> continuation pending)
                            "SELECT p.ts, p.v, b1.w FROM p_tab p JOIN b1 ON p.k = b1.k",
                            // LEFT, DESC
                            "SELECT p.ts, p.v, b1.w FROM p_tab p LEFT JOIN b1 ON p.k = b1.k ORDER BY p.ts DESC",
                            // Swapped orientation (small left b1 joined with larger right p_tab)
                            "SELECT b1.w, p.v FROM b1 JOIN p_tab p ON b1.k = p.k",
                            // Multi-stage star join
                            "SELECT p.ts, p.v, b1.w, b2.z FROM p_tab p JOIN b1 ON p.k = b1.k JOIN b2 ON p.k2 = b2.k2",
                            // Filtered probe (JIT on/off)
                            "SELECT p.ts, p.v, b1.w FROM p_tab p JOIN b1 ON p.k = b1.k WHERE p.v > 0",
                            // Single-frame probe
                            "SELECT o.ts, o.v, b1.w FROM one_frame o JOIN b1 ON o.k = b1.k",
                            // Empty probe
                            "SELECT e.ts, e.v, b1.w FROM empty_tab e JOIN b1 ON e.k = b1.k",
                            // Empty INNER build
                            "SELECT p.ts, p.v, e.v FROM p_tab p JOIN empty_tab e ON p.k = e.k",
                    };

                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        context.setJitMode(jitMode);
                        for (String holderSql : holderQueries) {
                            final String expectedHolder = ordinary(holderSql, context);
                            for (int pauseRows : new int[]{1, 25}) {
                                try (
                                        RecordCursorFactory holderFactory = compiler.compile(holderSql, context).getRecordCursorFactory();
                                        RecordCursorFactory probeFactory = compiler.compile(probeSql, context).getRecordCursorFactory()
                                ) {
                                    final AsyncHashJoinRecordCursorFactory holderJoin = find(holderFactory);
                                    Assert.assertNotNull(holderSql, holderJoin);
                                    final AsyncStreamGroupByRecordCursorFactory stream = findStreamGroupBy(probeFactory);
                                    try (RecordCursor holderCursor = holderFactory.getCursor(context)) {
                                        int read = 0;
                                        while (read < pauseRows && holderCursor.hasNext()) {
                                            read++;
                                        }
                                        // Run 200-frame SAMPLE BY on the same shard while holderCursor is paused.
                                        Assert.assertEquals(expectedProbe, result(probeFactory, context));
                                        Assert.assertEquals(
                                                holderSql + " (jit=" + jitMode + ", pauseRows=" + pauseRows + ")",
                                                0,
                                                stream.getLocallyReducedFrameCount()
                                        );
                                    }
                                    Assert.assertEquals(0, holderJoin.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                    Assert.assertEquals(expectedHolder, result(holderFactory, context));
                                }
                            }
                        }
                    }
                    Assert.assertEquals(0, db.getBusyReaderCount());
                }
            }, configuration, LOG));
        } finally {
            AsyncHashJoinRecordCursorFactory.setFirstTaskRowsForTesting(AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS);
        }
    }

    @Test
    public void testPausedHashJoinLeavesShardFreeForConcurrentQueriesOnFiberWorkers() throws Exception {
        assertPausedHashJoinLeavesShardFreeForConcurrentQueries(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testPausedHashJoinLeavesShardFreeForConcurrentQueriesOnThreadWorkers() throws Exception {
        assertPausedHashJoinLeavesShardFreeForConcurrentQueries(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testWalkingJoinsShareOneShardOnFiberWorkers() throws Exception {
        assertWalkingJoinsShareOneShard(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testWalkingJoinsShareOneShardOnThreadWorkers() throws Exception {
        assertWalkingJoinsShareOneShard(WorkerPoolMode.LEGACY);
    }

    private static AsyncStreamGroupByRecordCursorFactory findStreamGroupBy(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncStreamGroupByRecordCursorFactory stream) {
                return stream;
            }
        }
        throw new AssertionError("expected AsyncStreamGroupByRecordCursorFactory in factory tree");
    }

    private static int getLocallyReducedFrameCount(ObjList<AsyncHashJoinRecordCursorFactory> joins) {
        int count = 0;
        for (int i = 0, n = joins.size(); i < n; i++) {
            count += joins.getQuick(i).getLocallyReducedFrameCount();
        }
        return count;
    }

    // The frames of a query run that the run did not publish to the shard since pubBefore, when no
    // other query publishes to the shard meanwhile: the owner reduced those itself.
    private static int getUnpublishedFrameCount(MPSequence pubSeq, long pubBefore, int frameCount) {
        return (int) Math.max(0, frameCount - (pubSeq.current() - pubBefore));
    }

    private static boolean isOnStack(String className, String methodName) {
        return STACK_WALKER.walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(className) && frame.getMethodName().equals(methodName)));
    }

    private static SqlExecutionContextImpl newContext(CairoEngine db) {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, WORKER_COUNT)
                .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
        context.setParallelHashJoinEnabled(true);
        return context;
    }

    private void assertConcurrentQueries(WorkerPoolMode mode) throws Exception {
        // Small queues, which the concurrent queries fill, so that their owners steal and reduce
        // locally, and builds in rounds of many partitions.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        setProperty(PropertyKey.CAIRO_UNORDERED_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 64);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (db, compiler, ignore) -> {
            final String[] queries = {
                    "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k",
                    "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.s = d.s AND d.w > t.v % 50",
                    "SELECT t.k, t.v, d.w FROM t JOIN d ON t.l = d.l WHERE t.ts IN '2024-01-01' AND d.w > t.v % 7",
                    "SELECT d.w, t.v FROM d JOIN t ON d.k = t.k",
                    "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k ORDER BY t.ts DESC LIMIT 300",
                    "SELECT t.k, t.v, d.w FROM (SELECT * FROM t WHERE v % 3 = 0) t LEFT JOIN (SELECT * FROM d WHERE w % 2 = 0) d ON t.k = d.k LIMIT -50",
                    PUSHED,
            };
            final ObjList<String> expected = new ObjList<>();
            try (SqlExecutionContextImpl context = newContext(db)) {
                createTables(db, context);
                for (String sql : queries) {
                    context.changePageFrameSizes(128, 128);
                    expected.add(ordinary(sql, context));
                }
            }
            final int threadCount = 6;
            final int iterations = 12;
            final CyclicBarrier start = new CyclicBarrier(threadCount);
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final AtomicInteger operatorRuns = new AtomicInteger();
            final ObjList<Thread> threads = new ObjList<>();
            for (int i = 0; i < threadCount; i++) {
                final int threadIndex = i;
                final Thread thread = new Thread(() -> {
                    try (SqlExecutionContextImpl context = newContext(db)) {
                        start.await(30, TimeUnit.SECONDS);
                        for (int n = 0; n < iterations; n++) {
                            final int q = (threadIndex + n) % queries.length;
                            context.changePageFrameSizes(128, 128);
                            try (RecordCursorFactory factory = db.select(queries[q], context)) {
                                final AsyncHashJoinRecordCursorFactory join = find(factory);
                                Assert.assertTrue(queries[q], plan(factory, context).contains("Hash Join workers:"));
                                Assert.assertEquals(queries[q], expected.getQuick(q), result(factory, context));
                                if (join != null) {
                                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                    Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                }
                                if (queries[q].equals(PUSHED)) {
                                    Assert.assertNotNull(join);
                                    Assert.assertEquals(PUSHED, 0, join.getAtom().getContinuationCount());
                                }
                                operatorRuns.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                    }
                });
                threads.add(thread);
                thread.start();
            }
            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }
            for (Throwable th : errors) {
                LOG.error().$("concurrent query failed: ").$(th).$();
            }
            Assert.assertTrue(errors.isEmpty() ? "" : errors.peek().toString(), errors.isEmpty());
            Assert.assertEquals(threadCount * iterations, operatorRuns.get());
        }, configuration, LOG));
    }

    // Queries on many threads whose builds hold fewer rows than the configured 300_000, over two day
    // partitions of d, one of them Parquet, with filters that the JIT does not compile: every build
    // runs in rounds, its frame tasks among the other queries' tasks on the shared workers.
    private void assertConcurrentSmallInterpretedFilterBuilds(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        setProperty(PropertyKey.CAIRO_UNORDERED_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (db, compiler, ignore) -> {
            final String[] queries = {
                    "SELECT t.k, t.v, d.w FROM t LEFT JOIN (SELECT * FROM d WHERE s::STRING LIKE 's1%') d ON t.k = d.k",
                    "SELECT t.k, t.v, d.w, d.s FROM t JOIN (SELECT * FROM d WHERE s::STRING ~ 's[2-4]') d ON t.l = d.l WHERE t.ts >= '2024'",
                    "SELECT t.k, t.v, d.w FROM t JOIN (SELECT * FROM d WHERE w::STRING LIKE '%7%') d ON t.s = d.s WHERE t.ts >= '2024'",
                    "SELECT t.k, t.v, d.w FROM t LEFT JOIN (SELECT * FROM d WHERE s::STRING LIKE '%3') d ON t.k = d.k ORDER BY t.ts DESC LIMIT 300",
            };
            final ObjList<String> expected = new ObjList<>();
            try (SqlExecutionContextImpl context = newContext(db)) {
                createTables(db, context);
                for (String sql : queries) {
                    expected.add(ordinary(sql, context));
                }
            }
            final int threadCount = 6;
            final int iterations = 8;
            final CyclicBarrier start = new CyclicBarrier(threadCount);
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final AtomicInteger roundBuilds = new AtomicInteger();
            final ObjList<Thread> threads = new ObjList<>();
            for (int i = 0; i < threadCount; i++) {
                final int threadIndex = i;
                final Thread thread = new Thread(() -> {
                    try (SqlExecutionContextImpl context = newContext(db)) {
                        start.await(30, TimeUnit.SECONDS);
                        for (int n = 0; n < iterations; n++) {
                            final int q = (threadIndex + n) % queries.length;
                            try (RecordCursorFactory factory = db.select(queries[q], context)) {
                                final AsyncHashJoinRecordCursorFactory join = find(factory);
                                Assert.assertNotNull(queries[q], join);
                                Assert.assertEquals(queries[q], expected.getQuick(q), result(factory, context));
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    Assert.assertTrue(queries[q], cursor.hasNext());
                                    Assert.assertTrue(queries[q], join.getAtom().getStage(0).isBuiltInRounds());
                                }
                                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                roundBuilds.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                    }
                });
                threads.add(thread);
                thread.start();
            }
            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }
            for (Throwable th : errors) {
                LOG.error().$("concurrent query failed: ").$(th).$();
            }
            Assert.assertTrue(errors.isEmpty() ? "" : errors.peek().toString(), errors.isEmpty());
            Assert.assertEquals(threadCount * iterations, roundBuilds.get());
        }, configuration, LOG));
    }

    private void assertOwnerRunsTasksWhileWorkersHoldTheirs(WorkerPoolMode mode, boolean isRound) throws Exception {
        // Room for more frames, and round tasks, in flight than there are workers, so that tasks wait
        // in the queue while the workers hold theirs.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 32);
        setProperty(PropertyKey.CAIRO_UNORDERED_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 32);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 32);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 64);
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, null, configuration, LOG, (db, context) -> {
            context.setParallelHashJoinEnabled(true);
            createTables(db, context);
            // The filter of the probe input runs in the probe reducer, the filter of the build
            // input in the build's first round. The probe's frames hold each other up, the owner's
            // and a worker's, so they have to go out together: a LIMIT of more rows than the join
            // returns sends the full window out at once, where the window's ramp would send the
            // first frame alone.
            final String sql = isRound
                    ? "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN (SELECT * FROM d WHERE test_latched_counter()) d ON t.k = d.k"
                    : "SELECT t.k, t.v, d.w, d.s FROM (SELECT * FROM t WHERE test_latched_counter()) t LEFT JOIN d ON t.k = d.k LIMIT 1_000_000";
            final String reducerClass = isRound ? STAGE : ATOM;
            final String reducer = isRound ? "partitionFrame" : "probeFrame";
            context.changePageFrameSizes(64, 64);
            final String expected = ordinary(sql, context);
            final Thread owner = Thread.currentThread();
            final AtomicBoolean isArmed = new AtomicBoolean();
            // One pair per execution: a worker counts the first down once it holds a task, and the
            // owner counts the second down once it runs a task while a worker holds one.
            final AtomicReference<CountDownLatch> workerHeldRef = new AtomicReference<>();
            final AtomicReference<CountDownLatch> ownerRanRef = new AtomicReference<>();
            final AtomicInteger heldWorkers = new AtomicInteger();
            final AtomicBoolean isTimedOut = new AtomicBoolean();
            final TestLatchedCounterFunctionFactory.Callback callback = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    final CountDownLatch workerHeld = workerHeldRef.get();
                    final CountDownLatch ownerRan = ownerRanRef.get();
                    if (isArmed.get() && ownerRan.getCount() > 0 && isOnStack(reducerClass, reducer)) {
                        try {
                            if (Thread.currentThread() == owner) {
                                // The owner runs a task of its own sequence while a worker holds one.
                                if (!workerHeld.await(30, TimeUnit.SECONDS)) {
                                    isTimedOut.set(true);
                                }
                                ownerRan.countDown();
                            } else {
                                // A worker holds its task, and its slot, until the owner ran one.
                                heldWorkers.incrementAndGet();
                                workerHeld.countDown();
                                if (!ownerRan.await(30, TimeUnit.SECONDS)) {
                                    isTimedOut.set(true);
                                }
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                    return true;
                }
            };
            TestLatchedCounterFunctionFactory.reset(callback);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int run = 0; run < 2; run++) {
                    final CountDownLatch ownerRan = new CountDownLatch(1);
                    workerHeldRef.set(new CountDownLatch(1));
                    ownerRanRef.set(ownerRan);
                    heldWorkers.set(0);
                    isArmed.set(true);
                    context.changePageFrameSizes(64, 64);
                    Assert.assertEquals(expected, result(factory, context));
                    isArmed.set(false);
                    Assert.assertFalse("the owner and a worker did not hold tasks at once", isTimedOut.get());
                    Assert.assertEquals(0, ownerRan.getCount());
                    // Only a task of the reducer counts the latches down, so the build ran in
                    // rounds when the reducer is the round's.
                    Assert.assertTrue(heldWorkers.get() > 0);
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                }
            }
        }));
    }

    private void assertFourPausedHashJoinsLeaveFourShardsFree(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 4);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (db, compiler, ignore) -> {
            Assert.assertEquals(4, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(16, db.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            try (SqlExecutionContextImpl setupCtx = newContext(db)) {
                setupCtx.setParallelGroupByEnabled(true);
                setupCtx.setStreamGroupByEnabled(true);
                db.execute("""
                        CREATE TABLE t4 AS (
                            SELECT (x % 50)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, setupCtx);
                db.execute("CREATE TABLE d4 AS (SELECT (x % 50)::INT k, x w FROM long_sequence(100))", setupCtx);
            }
            final String holderSql = "SELECT t4.ts, t4.v, d4.w FROM t4 LEFT JOIN d4 ON t4.k = d4.k";
            final String streamSql = "SELECT ts, count() c, sum(v) s FROM t4 SAMPLE BY 10s";
            final String filterSql = "SELECT ts, v FROM t4 WHERE v % 3 = 0";
            final String joinSql = "SELECT t4.ts, t4.v, d4.w FROM t4 JOIN d4 ON t4.k = d4.k";

            final String expectedHolder;
            final String expectedStream;
            final String expectedFilter;
            final String expectedJoin;
            try (SqlExecutionContextImpl ctx = newContext(db)) {
                ctx.changePageFrameSizes(10, 10);
                ctx.setStreamGroupByEnabled(false);
                expectedHolder = ordinary(holderSql, ctx);
                try (RecordCursorFactory f = compiler.compile(streamSql, ctx).getRecordCursorFactory()) {
                    expectedStream = result(f, ctx);
                }
                expectedFilter = ordinary(filterSql, ctx);
                expectedJoin = ordinary(joinSql, ctx);
            }

            final int holderCount = 4;
            final long[] shardSeeds = new long[holderCount];
            final Rnd probeRnd = new Rnd();
            for (int targetShard = 0; targetShard < holderCount; targetShard++) {
                long seed = 1;
                while (true) {
                    probeRnd.reset(seed, 17);
                    if (probeRnd.nextInt(holderCount) == targetShard) {
                        shardSeeds[targetShard] = seed;
                        break;
                    }
                    seed++;
                }
            }
            final CountDownLatch holdersPaused = new CountDownLatch(holderCount);
            final CountDownLatch concurrentDone = new CountDownLatch(1);
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final ObjList<Thread> holderThreads = new ObjList<>();
            for (int i = 0; i < holderCount; i++) {
                final long shardSeed = shardSeeds[i];
                final Thread thread = new Thread(() -> {
                    try (SqlExecutionContextImpl ctx = newContext(db)) {
                        ctx.changePageFrameSizes(10, 10);
                        // Assign each paused holder to its own distinct shard (0, 1, 2, 3).
                        ctx.getAsyncRandom().reset(shardSeed, 17);
                        try (RecordCursorFactory factory = db.select(holderSql, ctx)) {
                            final AsyncHashJoinRecordCursorFactory join = find(factory);
                            Assert.assertNotNull(join);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                // Read past first window to hold mid-stream.
                                for (int r = 0; r < 15; r++) {
                                    Assert.assertTrue(cursor.hasNext());
                                }
                                holdersPaused.countDown();
                                Assert.assertTrue("concurrent queries timed out", concurrentDone.await(60, TimeUnit.SECONDS));
                                // Drain the rest of the cursor cleanly.
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getLong(1);
                                }
                            }
                            Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            Assert.assertEquals(expectedHolder, result(factory, ctx));
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                        holdersPaused.countDown();
                    }
                });
                holderThreads.add(thread);
                thread.start();
            }

            Assert.assertTrue("holders did not pause", holdersPaused.await(60, TimeUnit.SECONDS));
            try {
                final int runnerCount = 4;
                final CyclicBarrier start = new CyclicBarrier(runnerCount);
                final ObjList<Thread> runners = new ObjList<>();
                for (int i = 0; i < runnerCount; i++) {
                    final int idx = i;
                    final long runnerSeed = shardSeeds[i];
                    final Thread runner = new Thread(() -> {
                        try (SqlExecutionContextImpl ctx = newContext(db)) {
                            ctx.changePageFrameSizes(10, 10);
                            ctx.setParallelGroupByEnabled(true);
                            ctx.setStreamGroupByEnabled(true);
                            start.await(30, TimeUnit.SECONDS);
                            // Each runner drives SAMPLE BY, WHERE, and JOIN onto shard idx, where
                            // paused holder idx sits, without racing another runner on that shard.
                            for (int iter = 0; iter < 3; iter++) {
                                final String label = "runner " + idx + " iter " + iter;
                                try (RecordCursorFactory f = db.select(streamSql, ctx)) {
                                    final AsyncStreamGroupByRecordCursorFactory s = findStreamGroupBy(f);
                                    assertShardFree(label + " SAMPLE BY", () -> {
                                        ctx.getAsyncRandom().reset(runnerSeed, 17);
                                        Assert.assertEquals(expectedStream, result(f, ctx));
                                        return s.getLocallyReducedFrameCount();
                                    });
                                }
                                ctx.getAsyncRandom().reset(runnerSeed, 17);
                                try (RecordCursorFactory f = db.select(filterSql, ctx)) {
                                    Assert.assertEquals(expectedFilter, result(f, ctx));
                                }
                                try (RecordCursorFactory f = db.select(joinSql, ctx)) {
                                    final AsyncHashJoinRecordCursorFactory j = find(f);
                                    Assert.assertNotNull(j);
                                    assertShardFree(label + " JOIN", () -> {
                                        ctx.getAsyncRandom().reset(runnerSeed, 17);
                                        Assert.assertEquals(expectedJoin, result(f, ctx));
                                        return j.getLocallyReducedFrameCount();
                                    });
                                }
                            }
                        } catch (Throwable th) {
                            errors.add(th);
                        }
                    });
                    runners.add(runner);
                    runner.start();
                }
                for (int i = 0; i < runnerCount; i++) {
                    runners.getQuick(i).join();
                }
            } finally {
                concurrentDone.countDown();
            }
            for (int i = 0; i < holderCount; i++) {
                holderThreads.getQuick(i).join();
            }
            for (Throwable th : errors) {
                LOG.error().$("four-shard paused join test failed: ").$(th).$();
            }
            Assert.assertTrue(errors.isEmpty() ? "" : errors.peek().toString(), errors.isEmpty());
            Assert.assertEquals(0, db.getBusyReaderCount());
        }, configuration, LOG));
    }

    private void assertNestedCrossJoinOfHashJoinsLeavesShardFree(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (db, compiler, ignore) -> {
            Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(16, db.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            try (SqlExecutionContextImpl context = newContext(db)) {
                db.execute("""
                        CREATE TABLE a AS (
                            SELECT (x % 5)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(50)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                db.execute("CREATE TABLE b AS (SELECT (x % 5)::INT k, x w FROM long_sequence(5))", context);
                db.execute("""
                        CREATE TABLE c AS (
                            SELECT (x % 5)::INT k, x u, timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(400)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                context.changePageFrameSizes(10, 10);
                // Outer AsyncHashJoin stays mid-stream (holding frame 0 of 5) while the inner
                // AsyncHashJoin scans 40 frames over the 16-slot shard.
                final String baseSql = """
                        SELECT l.v, l.w, r.u, r.w rw
                        FROM (SELECT a.v, b.w FROM a JOIN b ON a.k = b.k) l
                        CROSS JOIN (SELECT c.u, b.w FROM c JOIN b ON c.k = b.k) r
                        """;
                final String midStreamSql = "SELECT * FROM (" + baseSql + ") LIMIT 400";
                final String expectedMid = ordinary(midStreamSql, context);
                try (RecordCursorFactory factory = db.select(midStreamSql, context)) {
                    final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, context);
                    Assert.assertEquals(2, joins.size());
                    assertShardFree("nested mid-stream joins", () -> {
                        Assert.assertEquals(expectedMid, result(factory, context));
                        return getLocallyReducedFrameCount(joins);
                    });
                    for (int i = 0; i < joins.size(); i++) {
                        Assert.assertEquals(0, joins.getQuick(i).getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    }
                }
                final String expectedFull = ordinary(baseSql, context);
                try (RecordCursorFactory factory = db.select(baseSql, context)) {
                    final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, context);
                    Assert.assertEquals(2, joins.size());
                    assertShardFree("nested full joins", () -> {
                        Assert.assertEquals(expectedFull, result(factory, context));
                        return getLocallyReducedFrameCount(joins);
                    });
                    for (int i = 0; i < joins.size(); i++) {
                        Assert.assertEquals(0, joins.getQuick(i).getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    }
                }
                Assert.assertEquals(0, db.getBusyReaderCount());
            }
        }, configuration, LOG));
    }

    private void assertPausedHashJoinLeavesShardFreeForConcurrentQueries(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (db, compiler, ignore) -> {
            Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(16, db.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            try (SqlExecutionContextImpl context = newContext(db)) {
                context.setParallelGroupByEnabled(true);
                context.setStreamGroupByEnabled(true);
                context.setParallelWindowJoinEnabled(true);
                context.setParallelHorizonJoinEnabled(true);
                db.execute("""
                        CREATE TABLE t_shard AS (
                            SELECT (x % 20)::INT k, x v,
                                CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END::SYMBOL sym,
                                timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                db.execute("""
                        CREATE TABLE d_shard AS (
                            SELECT (x % 20)::INT k, x price,
                                CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END::SYMBOL sym,
                                timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                context.changePageFrameSizes(10, 10);

                final String holderSql = "SELECT t.ts, t.v, d.price FROM t_shard t LEFT JOIN d_shard d ON t.k = d.k";
                final String streamSql = "SELECT ts, count() c, sum(v) s FROM t_shard SAMPLE BY 10s";
                final String filterSql = "SELECT ts, v FROM t_shard WHERE v % 2 = 0";
                final String windowSql = "SELECT t.ts, sum(d.price) s FROM t_shard t WINDOW JOIN d_shard d ON (t.sym = d.sym) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING";
                final String horizonSql = "SELECT t.ts, h.offset, d.price FROM t_shard t HORIZON JOIN d_shard d ON (t.sym = d.sym) LIST (0s) AS h";
                final String otherJoinSql = "SELECT t.ts, t.v, d.price FROM t_shard t JOIN d_shard d ON t.k = d.k";

                context.setStreamGroupByEnabled(false);
                final String expectedStream;
                try (RecordCursorFactory f = compiler.compile(streamSql, context).getRecordCursorFactory()) {
                    expectedStream = result(f, context);
                }
                context.setStreamGroupByEnabled(true);
                final String expectedHolder = ordinary(holderSql, context);
                final String expectedFilter = ordinary(filterSql, context);
                final String expectedWindow = ordinary(windowSql, context);
                final String expectedHorizon = ordinary(horizonSql, context);
                final String expectedOtherJoin = ordinary(otherJoinSql, context);

                try (
                        RecordCursorFactory holderFactory = db.select(holderSql, context);
                        RecordCursorFactory streamFactory = db.select(streamSql, context);
                        RecordCursorFactory filterFactory = db.select(filterSql, context);
                        RecordCursorFactory windowFactory = db.select(windowSql, context);
                        RecordCursorFactory horizonFactory = db.select(horizonSql, context);
                        RecordCursorFactory otherJoinFactory = db.select(otherJoinSql, context)
                ) {
                    final AsyncHashJoinRecordCursorFactory holderJoin = find(holderFactory);
                    Assert.assertNotNull(holderJoin);
                    final AsyncStreamGroupByRecordCursorFactory stream = findStreamGroupBy(streamFactory);
                    TestUtils.assertFactoryInTree(filterFactory, AsyncFilteredRecordCursorFactory.class);
                    TestUtils.assertFactoryInTree(windowFactory, AsyncWindowJoinFastRecordCursorFactory.class);
                    TestUtils.assertFactoryInTree(horizonFactory, AsyncHorizonJoinProjectionRecordCursorFactory.class);
                    final AsyncHashJoinRecordCursorFactory otherJoin = find(otherJoinFactory);
                    Assert.assertNotNull(otherJoin);

                    final MPSequence pubSeq = db.getMessageBus().getPageFrameReducePubSeq(0);
                    try (RecordCursor holderCursor = holderFactory.getCursor(context)) {
                        // Pause the AsyncHashJoin mid-stream on shard 0.
                        Assert.assertTrue(holderCursor.hasNext());
                        final long pubBefore = pubSeq.current();

                        // 1) AsyncStreamGroupBy (200 frames over 16-slot shard)
                        assertShardFree("AsyncStreamGroupBy", () -> {
                            Assert.assertEquals(expectedStream, result(streamFactory, context));
                            return stream.getLocallyReducedFrameCount();
                        });

                        // 2) AsyncFiltered (200 frames). This factory and the next two do not count
                        // the frames that their owner reduces itself: those are the frames that a
                        // run does not publish to the shard.
                        assertShardFree("AsyncFiltered", () -> {
                            final long pubBeforeRun = pubSeq.current();
                            Assert.assertEquals(expectedFilter, result(filterFactory, context));
                            return getUnpublishedFrameCount(pubSeq, pubBeforeRun, 200);
                        });

                        // 3) AsyncWindowJoinFast (200 frames)
                        assertShardFree("AsyncWindowJoinFast", () -> {
                            final long pubBeforeRun = pubSeq.current();
                            Assert.assertEquals(expectedWindow, result(windowFactory, context));
                            return getUnpublishedFrameCount(pubSeq, pubBeforeRun, 200);
                        });

                        // 4) AsyncHorizonJoinProjection (200 frames)
                        assertShardFree("AsyncHorizonJoinProjection", () -> {
                            final long pubBeforeRun = pubSeq.current();
                            Assert.assertEquals(expectedHorizon, result(horizonFactory, context));
                            return getUnpublishedFrameCount(pubSeq, pubBeforeRun, 200);
                        });

                        // 5) Another AsyncHashJoin (200 frames)
                        assertShardFree("AsyncHashJoin", () -> {
                            Assert.assertEquals(expectedOtherJoin, result(otherJoinFactory, context));
                            return otherJoin.getLocallyReducedFrameCount();
                        });

                        Assert.assertTrue(pubSeq.current() - pubBefore >= 1_000);

                        // Drain the paused cursor and verify remaining rows complete cleanly.
                        long drained = 1;
                        while (holderCursor.hasNext()) {
                            drained++;
                        }
                        Assert.assertTrue(drained > 1);
                    }
                    Assert.assertEquals(0, holderJoin.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, otherJoin.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(expectedHolder, result(holderFactory, context));
                }
                Assert.assertEquals(0, db.getBusyReaderCount());
            }
        }, configuration, LOG));
    }

    // Walking joins on three threads at once, whose frames all go out through the one shard's reduce
    // queue of four slots: each consumer, once it takes a frame, dispatches the frames after it into
    // a queue that the other queries' frames fill, and races them for its slots.
    private void assertWalkingJoinsShareOneShard(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (db, compiler, ignore) -> {
            Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(4, db.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            final String[] queries = {
                    "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v % 50",
                    "SELECT t.k, t.v, d.w FROM t JOIN d ON t.l = d.l WHERE d.w + t.v > 0",
                    "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.s = d.s AND d.w % 7 <> t.v % 7",
            };
            final ObjList<String> expected = new ObjList<>();
            try (SqlExecutionContextImpl context = newContext(db)) {
                createTables(db, context);
                context.changePageFrameSizes(64, 64);
                for (String sql : queries) {
                    expected.add(ordinary(sql, context));
                }
            }
            final int iterations = 6;
            final CyclicBarrier start = new CyclicBarrier(queries.length);
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final AtomicInteger operatorRuns = new AtomicInteger();
            final ObjList<Thread> threads = new ObjList<>();
            for (int i = 0; i < queries.length; i++) {
                final int q = i;
                final Thread thread = new Thread(() -> {
                    try (SqlExecutionContextImpl context = newContext(db)) {
                        context.changePageFrameSizes(64, 64);
                        try (RecordCursorFactory factory = db.select(queries[q], context)) {
                            final AsyncHashJoinRecordCursorFactory join = find(factory);
                            Assert.assertNotNull(queries[q], join);
                            start.await(30, TimeUnit.SECONDS);
                            for (int n = 0; n < iterations; n++) {
                                Assert.assertEquals(queries[q], expected.getQuick(q), result(factory, context));
                                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                operatorRuns.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                    }
                });
                threads.add(thread);
                thread.start();
            }
            for (int i = 0; i < queries.length; i++) {
                threads.getQuick(i).join();
            }
            for (Throwable th : errors) {
                LOG.error().$("concurrent query failed: ").$(th).$();
            }
            Assert.assertTrue(errors.isEmpty() ? "" : errors.peek().toString(), errors.isEmpty());
            Assert.assertEquals(queries.length * iterations, operatorRuns.get());
        }, configuration, LOG));
    }

    // t spans three days and d two; the first day of each is Parquet, so both inputs mix Parquet
    // and native frames.
    private static void createTables(CairoEngine db, SqlExecutionContextImpl context) throws Exception {
        db.execute("""
                CREATE TABLE t AS (
                    SELECT (x % 400)::INT k, x v, (x % 300)::LONG l, ('s' || (x % 250))::SYMBOL s,
                        timestamp_sequence('2024-01-01', 40_000_000) ts
                    FROM long_sequence(6_000)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """, context);
        db.execute("""
                CREATE TABLE d AS (
                    SELECT (x % 350)::INT k, x w, (x % 300)::LONG l, ('s' || (x % 200))::SYMBOL s,
                        timestamp_sequence('2024-01-01', 60_000_000) dts
                    FROM long_sequence(2_000)
                ) TIMESTAMP(dts) PARTITION BY DAY
                """, context);
        db.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
        db.execute("ALTER TABLE d CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
    }
}
