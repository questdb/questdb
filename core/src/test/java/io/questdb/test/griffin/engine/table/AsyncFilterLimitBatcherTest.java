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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.function.IntSupplier;
import java.util.function.LongPredicate;

/**
 * Tests the dispatch of filtered LIMIT scans that AsyncFilterLimitBatcher sizes. The first batch holds the tasks
 * the LIMIT needs if every row matches. After each collected task, a scan that matched nothing dispatches up to the
 * dispatch limit; otherwise it dispatches the tasks the LIMIT needs at the selectivity of the collected tasks, and
 * at least twice as many tasks as the last batch added.
 * <p>
 * Most tests filter with test_latched_counter(), whose callback applies the match rule of the test to x. Table x
 * holds x = 1..300 in page frames of 10 rows, so a scan has 30 tasks. While the owner waits for a task, the test reads
 * how many tasks the scan has dispatched; the first such read for task k is window[k]. The expected windows follow
 * from the batcher's rules by hand: window[k] = min(tasks, max(window[k - 1], k + min(value, queue capacity))),
 * where value is what the batcher returns at task k. A scan of at most 32 tasks fits the 32-slot queue, so no task
 * waits for a queue slot and the windows are exact; for longer scans see windowLowerBound().
 */
public class AsyncFilterLimitBatcherTest extends AbstractCairoTest {
    private static final int DISPATCH_LIMIT = 16;
    private static final int[] DISPATCH_LIMITS = {1, 2, 3, 4, 8, 16, 32, Integer.MAX_VALUE};
    private static final WorkerPoolMode[] POOL_MODES = {WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY};
    private static final int QUEUE_CAPACITY = 32;
    private static final int RANDOM_SCAN_COUNT = 25;
    private static final String SELECT_X_LIMIT_5 = "SELECT x FROM x WHERE test_latched_counter() LIMIT 5";
    private static final int WORKER_COUNT = 4;
    private static volatile LongPredicate matchRule = x -> true;

    @Override
    @Before
    public void setUp() {
        // Set before super.setUp(), so that every engine a test builds reads them; Cairo clears them after each test.
        // A single shard puts every task of every query in one queue.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, QUEUE_CAPACITY);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, DISPATCH_LIMIT);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
        super.setUp();
        matchRule = x -> true;
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                return matchRule.test(rec.getLong(0));
            }
        });
    }

    @Override
    @After
    public void tearDown() throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        PageFrameSequence.setReducedCheckHookForTesting(null);
        PageFrameSequence.setPerFrameErrorHookForTesting(null);
        matchRule = x -> true;
        super.tearDown();
    }

    @Test
    public void testBatchFloorDoublesPreviousBatch() throws Exception {
        // Task 0 matches 4 rows, so the estimate for the last row is 3, then 5, then 8 rows. Those fit in one task,
        // and the floor makes the batches 2 tasks at task 1 and 4 tasks at task 3. Without the floor the windows
        // would be [1, 2, 3, 4].
        matchRule = x -> x <= 4 || (x > 30 && x % 10 == 1);
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                SELECT_X_LIMIT_5,
                rowsOf("x", 1, 2, 3, 4, 31),
                new ExpectedWindows().add(1, 3, 3, 7)
        ));
    }

    @Test
    public void testBindVariableLimitReexecution() throws Exception {
        runInPoolModes((engine, compiler, context) -> {
            try (RecordCursorFactory factory = compiler.compile(
                    "SELECT x FROM x WHERE test_latched_counter() LIMIT $1",
                    context
            ).getRecordCursorFactory()) {
                context.getBindVariableService().setLong(0, 5);
                matchRule = x -> x >= 21;
                assertScan(factory, context, rangeRows("x", 21, 25, 1), new ExpectedWindows().add(1, 17, 18));

                // The first batch covers 25 rows, and the matching rows keep the dispatched tasks covering the rest.
                context.getBindVariableService().setLong(0, 25);
                matchRule = x -> true;
                assertScan(factory, context, rangeRows("x", 1, 25, 1), new ExpectedWindows().add(3, 3, 3));

                // A NULL LIMIT means no LIMIT: the scan is not batched, only the queue bounds it.
                context.getBindVariableService().setLong(0, Numbers.LONG_NULL);
                matchRule = x -> x >= 291;
                assertScan(factory, context, rangeRows("x", 291, 300, 1), new ExpectedWindows().repeat(30, 30));
            }
        });
    }

    @Test
    public void testCancelDuringWideWindow() throws Exception {
        // Frame 0 matches nothing, so at task 1 the window widens to the dispatch limit and takes in frame 15, whose
        // filter cancels the query. The owner waits on task 1 until frame 15 has cancelled, so it dispatches the
        // tasks past the window afterwards, and the reducer of such a task sees the cancellation.
        final AtomicReference<AtomicBooleanCircuitBreaker> circuitBreaker = new AtomicReference<>();
        final AtomicBoolean isCancelling = new AtomicBoolean();
        final AtomicBoolean isCancelled = new AtomicBoolean();
        matchRule = x -> {
            if (x == 151 && isCancelling.get()) {
                circuitBreaker.get().cancel();
                isCancelled.set(true);
            }
            return x >= 291;
        };
        runInPoolModes((engine, compiler, context) -> {
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            circuitBreaker.set(breaker);
            ((SqlExecutionContextImpl) context).with(breaker);
            try (RecordCursorFactory factory = compiler.compile(SELECT_X_LIMIT_5, context).getRecordCursorFactory()) {
                final RecordCursorFactory asyncFilter = findAsyncFilter(factory, context);
                final WindowRecorder recorder = new WindowRecorder(asyncFilter);
                isCancelling.set(true);
                isCancelled.set(false);
                recorder.startPass();
                PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                    recorder.accept(taskIndex);
                    if (taskIndex == 1) {
                        awaitUntil(() -> isCancelled.get() || hasEveryDispatchedTaskEnded(asyncFilter), "frame 15 did not cancel");
                    }
                });
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.fail("expected the cancellation, got rows: " + actual);
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                } finally {
                    PageFrameSequence.setReducedCheckHookForTesting(null);
                    isCancelling.set(false);
                }
                Assert.assertTrue("frame 15 did not cancel the query", isCancelled.get());
                // How far the owner gets before it sees the cancellation depends on the reducers; the windows up to
                // task 1 do not.
                final IntList cancelledWindows = recorder.getWindows(0);
                Assert.assertTrue(render(cancelledWindows), cancelledWindows.size() >= 2);
                Assert.assertEquals(render(cancelledWindows), 1, cancelledWindows.getQuick(0));
                Assert.assertEquals(render(cancelledWindows), 17, cancelledWindows.getQuick(1));

                // The same factory runs again once the breaker is reset.
                breaker.reset();
                assertScan(
                        factory,
                        context,
                        recorder,
                        rangeRows("x", 291, 295, 1),
                        new ExpectedWindows().add(1).range(17, 29).repeat(30, 16)
                );
            }
        });
    }

    @Test
    public void testConcurrentSparseLimitQueries() throws Exception {
        // Four owners widen to 16 tasks in flight each, which overfills the 32-slot queue, so they take the
        // failed-publish, steal and local-reduce paths. Every run has to return its rows.
        final int threadCount = 4;
        final int runCount = 50;
        final String[] queries = {
                "SELECT x FROM x WHERE x >= 21 LIMIT 5",
                "SELECT x FROM x WHERE x % 10 = 1 LIMIT 5"
        };
        final String[] expectedRows = {
                rangeRows("x", 21, 25, 1),
                rangeRows("x", 1, 41, 10)
        };
        runInPoolModes((engine, compiler, context) -> {
            final RecordCursorFactory[] factories = new RecordCursorFactory[threadCount];
            try {
                for (int i = 0; i < threadCount; i++) {
                    factories[i] = compiler.compile(queries[i % 2], context).getRecordCursorFactory();
                    TestUtils.assertFactoryInTree(factories[i], AsyncFilteredRecordCursorFactory.class);
                }
                final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                final SOCountDownLatch doneLatch = new SOCountDownLatch(threadCount);
                final AtomicReference<Throwable> error = new AtomicReference<>();
                for (int i = 0; i < threadCount; i++) {
                    final int threadIndex = i;
                    new Thread(() -> {
                        final RecordCursorFactory factory = factories[threadIndex];
                        try (SqlExecutionContext threadContext = TestUtils.createSqlExecutionCtx(engine, WORKER_COUNT)) {
                            final StringSink actual = new StringSink();
                            TestUtils.await(barrier);
                            for (int run = 0; run < runCount; run++) {
                                try (RecordCursor cursor = factory.getCursor(threadContext)) {
                                    actual.clear();
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                }
                                TestUtils.assertEquals("thread " + threadIndex + " run " + run, expectedRows[threadIndex % 2], actual);
                            }
                        } catch (Throwable th) {
                            error.compareAndSet(null, th);
                        } finally {
                            Path.clearThreadLocals();
                            doneLatch.countDown();
                        }
                    }).start();
                }
                Assert.assertTrue("concurrent LIMIT queries did not finish", doneLatch.await(TimeUnit.MINUTES.toNanos(5)));
                if (error.get() != null) {
                    throw new AssertionError(error.get());
                }
            } finally {
                Misc.free(factories);
            }
        });
    }

    @Test
    public void testCountOverLimitZeroMatch() throws Exception {
        // count() over the LIMIT subquery takes calculateSize(), which counts the rows of each task.
        matchRule = x -> x >= 21;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT count() FROM (SELECT x FROM x WHERE test_latched_counter() LIMIT 5)",
                "count\n5\n",
                new ExpectedWindows().add(1, 17, 18)
        ));
    }

    @Test
    public void testDescendingScanZeroMatch() throws Exception {
        // ORDER BY ts DESC runs the forward cursor over the frames in backward order: task 0 is x = 291..300.
        matchRule = x -> x <= 280;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() ORDER BY ts DESC LIMIT 5",
                rowsOf("x", 280, 279, 278, 277, 276),
                new ExpectedWindows().add(1, 17, 18)
        ));
    }

    @Test
    public void testDispatchLimitMaxValue() throws Exception {
        // DefaultCairoConfiguration's dispatch limit: once task 0 matches nothing, the 32-slot queue bounds the
        // window, which slides with the collected tasks: window[k] = min(60, k + 32).
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, Integer.MAX_VALUE);
        matchRule = x -> x >= 501;
        runInPoolModes((engine, compiler, context) -> {
            engine.execute("CREATE TABLE x600 AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(600)) TIMESTAMP(ts)", context);
            try (RecordCursorFactory factory = compiler.compile(
                    "SELECT x FROM x600 WHERE test_latched_counter() LIMIT 5",
                    context
            ).getRecordCursorFactory()) {
                final WindowRecorder recorder = new WindowRecorder(findAsyncFilter(factory, context));
                assertRows(factory, context, recorder, rangeRows("x", 501, 505, 1));
                assertWindowsWithReusedQueueSlots(new ExpectedWindows().add(1).range(33, 59).repeat(60, 23), recorder.getWindows(0));
            }
        });
    }

    @Test
    public void testDispatchLimitOne() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        matchRule = x -> x >= 21;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                SELECT_X_LIMIT_5,
                rangeRows("x", 21, 25, 1),
                new ExpectedWindows().add(1, 2, 3)
        ));
    }

    @Test
    public void testEarlyLimitDispatchesSingleTask() throws Exception {
        // Task 0 holds the 5 rows the LIMIT needs, so the first batch is task 0 alone.
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                SELECT_X_LIMIT_5,
                rangeRows("x", 1, 5, 1),
                new ExpectedWindows().add(1)
        ));
    }

    @Test
    public void testEmptyAndSingleFrameTables() throws Exception {
        matchRule = x -> false;
        runInPoolModes((engine, compiler, context) -> {
            engine.execute("CREATE TABLE e (x LONG, ts TIMESTAMP) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE s AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts)", context);
            // An empty table has no task to wait for.
            assertScan(compiler, context, "SELECT x FROM e WHERE test_latched_counter() LIMIT 5", "x\n", new ExpectedWindows());
            assertScan(compiler, context, "SELECT x FROM s WHERE test_latched_counter() LIMIT 5", "x\n", new ExpectedWindows().add(1));
        });
    }

    @Test
    public void testEstimateExtendsInsideFirstBatch() throws Exception {
        // The first batch is 3 tasks for 25 rows. Task 0 matches 1 row in 10, so the 24 rows still needed take 240
        // rows, which is more than the dispatch limit covers: the window widens at task 1, inside the first batch.
        matchRule = x -> x % 10 == 1;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 25",
                rangeRows("x", 1, 241, 10),
                new ExpectedWindows().add(3).range(17, 29).repeat(30, 11)
        ));
    }

    @Test
    public void testEstimateRoundsUp() throws Exception {
        // The first batch covers 23 rows: 3 tasks. At task 1 the 15 rows still needed at 8 matches in 10 rows take
        // ceil(18.75) = 19 rows, which tasks 1 and 2 hold, so the scan holds them. At task 2 the 8 rows still needed
        // at 15 matches in 20 rows take ceil(10.67) = 11 rows, one more than task 2 holds, so a new batch adds the
        // floor of 6 tasks past the first batch. Rounding the estimate down to 10 rows would hold task 2 alone:
        // [3, 3, 3].
        matchRule = x -> x <= 8 || (x >= 11 && x <= 17) || x >= 21;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 23",
                rowsOf("x", 1, 2, 3, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 16, 17, 21, 22, 23, 24, 25, 26, 27, 28),
                new ExpectedWindows().add(3, 3, 9)
        ));
    }

    @Test
    public void testFirstBatchAtDispatchLimitSlides() throws Exception {
        // Every row matches, so the first batch covers the 160 rows of the LIMIT with 16 tasks, as many as the
        // dispatch limit: the window slides from task 0 on and takes in one more task at each collected one. A first
        // batch of the dispatch limit that held its tasks would keep the window at 16 until task 15.
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 160",
                rangeRows("x", 1, 160, 1),
                new ExpectedWindows().range(16, 30).add(30)
        ));
    }

    @Test
    public void testFirstBatchBeyondQueueCapacity() throws Exception {
        // In page frames of 1 row, the first batch of LIMIT 100 is 100 tasks, more than the 32-slot queue holds, so
        // the queue bounds the window: window[k] = min(100, k + 32).
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, Integer.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        runInPoolModes((engine, compiler, context) -> {
            try (RecordCursorFactory factory = compiler.compile(
                    "SELECT x FROM x WHERE test_latched_counter() LIMIT 100",
                    context
            ).getRecordCursorFactory()) {
                final WindowRecorder recorder = new WindowRecorder(findAsyncFilter(factory, context));
                assertRows(factory, context, recorder, rangeRows("x", 1, 100, 1));
                assertWindowsWithReusedQueueSlots(new ExpectedWindows().range(32, 99).repeat(100, 32), recorder.getWindows(0));
            }
        });
    }

    @Test
    public void testHalfSatisfiedLimitDoublesPastDispatchEnd() throws Exception {
        // Task 0 meets half the LIMIT, and the other half lies in task 29. The estimate never exceeds the tasks
        // scanned so far, so the floor sizes every batch: 2, 4, 8 tasks past the end of the last batch, then the
        // dispatch limit. Counting the floor from the collected task instead would give [1, 3, 6, 6, 12, ...].
        matchRule = x -> x <= 5 || x >= 291;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 10",
                rowsOf("x", 1, 2, 3, 4, 5, 291, 292, 293, 294, 295),
                new ExpectedWindows().add(1, 3, 7, 7).repeat(15, 4).range(24, 29).repeat(30, 16)
        ));
    }

    @Test
    public void testHoldWhileDispatchedTasksCoverEstimate() throws Exception {
        // Every row matches, so the rows still needed never exceed the tasks of the first batch, which the scan holds.
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 25",
                rangeRows("x", 1, 25, 1),
                new ExpectedWindows().add(3, 3, 3)
        ));
    }

    @Test
    public void testJitFilterZeroMatch() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        runInPoolModes((engine, compiler, context) -> {
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM x WHERE x >= 21 LIMIT 5", context).getRecordCursorFactory()) {
                final RecordCursorFactory asyncFilter = findAsyncFilter(factory, context);
                Assert.assertTrue(asyncFilter instanceof AsyncJitFilteredRecordCursorFactory);
                final WindowRecorder recorder = new WindowRecorder(asyncFilter);
                final int[] reducedAtTask1 = {-1};
                final IntConsumer hook = taskIndex -> {
                    recorder.accept(taskIndex);
                    if (taskIndex == 1 && reducedAtTask1[0] == -1) {
                        awaitUntil(() -> hasEveryDispatchedTaskEnded(asyncFilter), "the dispatched tasks did not end");
                        reducedAtTask1[0] = getReducedTaskCount(asyncFilter);
                    }
                };
                assertScan(factory, context, recorder, hook, rangeRows("x", 21, 25, 1), new ExpectedWindows().add(1, 17, 18));
                // While the owner waits on task 1, the 17 tasks dispatched by then all end.
                Assert.assertEquals(17, reducedAtTask1[0]);
            }
        });
    }

    @Test
    public void testLimitContextsZeroMatch() throws Exception {
        // A LIMIT subquery keeps the LIMIT on the Async Filter in each of these contexts. CROSS JOIN reruns its slave
        // through toTop() for every master row, and each rerun starts the batching over. The filter is the SQL form
        // of the match rule: some contexts read the columns of the scan in another order.
        final String filteredX = "(SELECT x FROM x WHERE x >= 21 LIMIT 5)";
        final String oneZeroMatchPass = new ExpectedWindows().add(1, 17, 18).toString();
        final StringSink leftJoinRows = new StringSink();
        leftJoinRows.put("a\tx\n");
        for (int a = 1; a <= 30; a++) {
            leftJoinRows.put(a).put('\t');
            if (a >= 21 && a <= 25) {
                leftJoinRows.put(a);
            } else {
                leftJoinRows.put("null");
            }
            leftJoinRows.put('\n');
        }
        final String[][] contexts = {
                {
                        filteredX + " UNION ALL (SELECT 1L x FROM long_sequence(1))",
                        rowsOf("x", 21, 22, 23, 24, 25, 1),
                        oneZeroMatchPass
                },
                {
                        "SELECT * FROM (SELECT x a FROM long_sequence(3)) CROSS JOIN " + filteredX,
                        """
                                a\tx
                                1\t21
                                1\t22
                                1\t23
                                1\t24
                                1\t25
                                2\t21
                                2\t22
                                2\t23
                                2\t24
                                2\t25
                                3\t21
                                3\t22
                                3\t23
                                3\t24
                                3\t25
                                """,
                        oneZeroMatchPass + " | " + oneZeroMatchPass + " | " + oneZeroMatchPass
                },
                {
                        "SELECT * FROM " + filteredX + " u CROSS JOIN long_sequence(2)",
                        """
                                x\tx1
                                21\t1
                                21\t2
                                22\t1
                                22\t2
                                23\t1
                                23\t2
                                24\t1
                                24\t2
                                25\t1
                                25\t2
                                """,
                        oneZeroMatchPass
                },
                {
                        "SELECT t.a, u.x FROM (SELECT x a FROM long_sequence(30)) t JOIN " + filteredX + " u ON t.a = u.x",
                        """
                                a\tx
                                21\t21
                                22\t22
                                23\t23
                                24\t24
                                25\t25
                                """,
                        oneZeroMatchPass
                },
                {
                        "SELECT t.a, u.x FROM (SELECT x a FROM long_sequence(30)) t LEFT JOIN " + filteredX + " u ON t.a = u.x",
                        leftJoinRows.toString(),
                        oneZeroMatchPass
                },
                {
                        "SELECT x % 2 k, count() FROM " + filteredX + " GROUP BY k ORDER BY k",
                        """
                                k\tcount
                                0\t2
                                1\t3
                                """,
                        oneZeroMatchPass
                },
                {
                        "SELECT ts, count() FROM (SELECT x, ts FROM x WHERE x >= 21 LIMIT 5) SAMPLE BY 2s",
                        """
                                ts\tcount
                                1970-01-01T00:00:20.000000Z\t2
                                1970-01-01T00:00:22.000000Z\t2
                                1970-01-01T00:00:24.000000Z\t1
                                """,
                        oneZeroMatchPass
                },
                {
                        "SELECT x, row_number() OVER () FROM " + filteredX,
                        """
                                x\trow_number
                                21\t1
                                22\t2
                                23\t3
                                24\t4
                                25\t5
                                """,
                        oneZeroMatchPass
                }
        };
        runInPoolModes((engine, compiler, context) -> {
            for (String[] limitContext : contexts) {
                try (RecordCursorFactory factory = compiler.compile(limitContext[0], context).getRecordCursorFactory()) {
                    final RecordCursorFactory asyncFilter = findAsyncFilter(factory, context);
                    final TextPlanSink plan = new TextPlanSink();
                    plan.of(asyncFilter, context);
                    TestUtils.assertContains(limitContext[0], plan.getSink(), "limit: 5");
                    final WindowRecorder recorder = new WindowRecorder(asyncFilter);
                    assertRows(factory, context, recorder, limitContext[1]);
                    Assert.assertEquals(limitContext[0], limitContext[2], recorder.toString());
                }
            }
        });
    }

    @Test
    public void testLimitedSortEstimateSaturates() throws Exception {
        // A limited light sort reaches the cursor through expectLimitedIteration(): the cursor only knows that its rows
        // are limited, so the rows it still needs are about Long.MAX_VALUE. The first batch is a single task, and once a
        // row has matched, the estimate saturates to the dispatch limit. The sort stops at x = 61, where the six
        // timestamp groups before it hold more rows than the LIMIT, so the owner waits on tasks 0..6.
        matchRule = x -> x % 10 == 1;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x, ts FROM x WHERE test_latched_counter() ORDER BY ts, x LIMIT 5",
                """
                        x\tts
                        1\t1970-01-01T00:00:00.000000Z
                        11\t1970-01-01T00:00:10.000000Z
                        21\t1970-01-01T00:00:20.000000Z
                        31\t1970-01-01T00:00:30.000000Z
                        41\t1970-01-01T00:00:40.000000Z
                        """,
                new ExpectedWindows().add(1).range(17, 22)
        ));
    }

    @Test
    public void testLimitedSortZeroMatch() throws Exception {
        // A limited light sort reaches the cursor through expectLimitedIteration(): the first batch is a single task,
        // and a task that matches nothing widens the window to the dispatch limit.
        final String sql = "SELECT x, ts FROM x WHERE test_latched_counter() ORDER BY ts, x LIMIT 5";
        matchRule = x -> x >= 21;
        runInPoolModes((engine, compiler, context) -> {
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                assertScan(
                        factory,
                        context,
                        new WindowRecorder(findAsyncFilterBelowLimit(factory, context, sql)),
                        """
                                x\tts
                                21\t1970-01-01T00:00:20.000000Z
                                22\t1970-01-01T00:00:21.000000Z
                                23\t1970-01-01T00:00:22.000000Z
                                24\t1970-01-01T00:00:23.000000Z
                                25\t1970-01-01T00:00:24.000000Z
                                """,
                        new ExpectedWindows().add(1, 17, 18)
                );
            }
        });
    }

    @Test
    public void testNegativeEarlyLimitDispatchesSingleTask() throws Exception {
        // LIMIT -5 scans backward: task 0 is x = 291..300. After it cancels the scan, the owner waits once more, on
        // task 1, which nothing dispatched.
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT -5",
                rangeRows("x", 296, 300, 1),
                new ExpectedWindows().add(1, 1)
        ));
    }

    @Test
    public void testNegativeLargeRareLimit() throws Exception {
        // The first batch covers 15 rows: tasks 0 and 1. Task 0 matches 1 row in 10, so the other 14 rows take 140
        // rows: 13 more tasks. The dispatched tasks then cover the estimate up to task 14, which meets the LIMIT.
        matchRule = x -> x % 10 == 0;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT -15",
                rangeRows("x", 160, 300, 10),
                new ExpectedWindows().add(2).repeat(15, 15)
        ));
    }

    @Test
    public void testNegativeRareMatchSizesBatchFromSelectivity() throws Exception {
        matchRule = x -> x % 10 == 0;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT -5",
                rangeRows("x", 260, 300, 10),
                new ExpectedWindows().add(1).repeat(5, 5)
        ));
    }

    @Test
    public void testNegativeReexecutionRestartsBatching() throws Exception {
        runInPoolModes((engine, compiler, context) -> {
            try (RecordCursorFactory factory = compiler.compile(
                    "SELECT x FROM x WHERE test_latched_counter() LIMIT -5",
                    context
            ).getRecordCursorFactory()) {
                final WindowRecorder recorder = new WindowRecorder(findAsyncFilter(factory, context));
                matchRule = x -> x <= 280;
                assertScan(factory, context, recorder, rangeRows("x", 276, 280, 1), new ExpectedWindows().add(1, 17).repeat(18, 17));
                // A new cursor starts with a single task again.
                matchRule = x -> true;
                assertScan(factory, context, recorder, rangeRows("x", 296, 300, 1), new ExpectedWindows().add(1, 1));
            }
        });
    }

    @Test
    public void testNegativeZeroMatchWidensToDispatchLimit() throws Exception {
        // Tasks 0 and 1 (x = 281..300) match nothing, so at task 1 the window widens to the dispatch limit. Task 2
        // meets the LIMIT and cancels the scan; the owner then collects the 15 tasks in flight and waits once more,
        // on task 18, which nothing dispatched.
        matchRule = x -> x <= 280;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT -5",
                rangeRows("x", 276, 280, 1),
                new ExpectedWindows().add(1, 17).repeat(18, 17)
        ));
    }

    @Test
    public void testOuterLimitDispatchesAsScanWithoutLimit() throws Exception {
        // LIMIT lo, hi and a LIMIT over a subquery or CTE stay in LimitRecordCursorFactory above the Async Filter. The
        // filter does not know the LIMIT, so it dispatches as a scan without LIMIT: only the 32-slot queue bounds the
        // window, window[k] = min(30, k + 32) = 30, and the LIMIT stops the scan when it closes the cursor.
        final String filteredX = "(SELECT x FROM x WHERE test_latched_counter())";
        final String limitedX = "(SELECT * FROM " + filteredX + " LIMIT 5)";
        final String threeTasks = new ExpectedWindows().repeat(30, 3).toString();
        final String[][] contexts = {
                {"SELECT * FROM " + filteredX + " LIMIT 5", rangeRows("x", 21, 25, 1), threeTasks},
                {"WITH c AS " + filteredX + " SELECT * FROM c LIMIT 5", rangeRows("x", 21, 25, 1), threeTasks},
                {"SELECT x FROM x WHERE test_latched_counter() LIMIT 2, 7", rangeRows("x", 23, 27, 1), threeTasks},
                // A LIMIT used as a row cap reads every task.
                {
                        "SELECT * FROM " + filteredX + " LIMIT 0, 1_000_000_000",
                        rangeRows("x", 21, 300, 1),
                        new ExpectedWindows().repeat(30, 30).toString()
                },
                // count() takes calculateSize(), which skips the rows of each task.
                {"SELECT count() FROM " + limitedX, "count\n5\n", threeTasks},
                {limitedX + " UNION ALL (SELECT 1L x FROM long_sequence(1))", rowsOf("x", 21, 22, 23, 24, 25, 1), threeTasks},
                {
                        "SELECT x % 2 k, count() FROM " + limitedX + " GROUP BY k ORDER BY k",
                        """
                                k\tcount
                                0\t2
                                1\t3
                                """,
                        threeTasks
                },
                {
                        "SELECT x, row_number() OVER () FROM " + limitedX,
                        """
                                x\trow_number
                                21\t1
                                22\t2
                                23\t3
                                24\t4
                                25\t5
                                """,
                        threeTasks
                },
                {
                        "SELECT t.a, u.x FROM (SELECT x a FROM long_sequence(30)) t JOIN " + limitedX + " u ON t.a = u.x",
                        """
                                a\tx
                                21\t21
                                22\t22
                                23\t23
                                24\t24
                                25\t25
                                """,
                        threeTasks
                }
        };
        runInPoolModes((engine, compiler, context) -> {
            matchRule = x -> x >= 21;
            for (String[] limitContext : contexts) {
                try (RecordCursorFactory factory = compiler.compile(limitContext[0], context).getRecordCursorFactory()) {
                    final WindowRecorder recorder = new WindowRecorder(findAsyncFilterBelowLimit(factory, context, limitContext[0]));
                    assertRows(factory, context, recorder, limitContext[1]);
                    Assert.assertEquals(limitContext[0], limitContext[2], recorder.toString());
                }
            }

            // Each execution reads the bind variables anew.
            final String bindVariableSql = "SELECT x FROM x WHERE test_latched_counter() LIMIT $1, $2";
            try (RecordCursorFactory factory = compiler.compile(bindVariableSql, context).getRecordCursorFactory()) {
                final WindowRecorder recorder = new WindowRecorder(findAsyncFilterBelowLimit(factory, context, bindVariableSql));
                context.getBindVariableService().setLong(0, 2);
                context.getBindVariableService().setLong(1, 7);
                assertScan(factory, context, recorder, rangeRows("x", 23, 27, 1), new ExpectedWindows().repeat(30, 3));
                context.getBindVariableService().setLong(0, 0);
                context.getBindVariableService().setLong(1, 5);
                assertScan(factory, context, recorder, rangeRows("x", 21, 25, 1), new ExpectedWindows().repeat(30, 3));
            }

            // Every task matches a row: LIMIT 3, 5 skips x = 1, 11, 21 and the window stays at the queue bound.
            matchRule = x -> x % 10 == 1;
            final String skipSql = "SELECT x FROM x WHERE test_latched_counter() LIMIT 3, 5";
            try (RecordCursorFactory factory = compiler.compile(skipSql, context).getRecordCursorFactory()) {
                final WindowRecorder recorder = new WindowRecorder(findAsyncFilterBelowLimit(factory, context, skipSql));
                assertScan(factory, context, recorder, rowsOf("x", 31, 41), new ExpectedWindows().repeat(30, 5));
            }

            if (JitUtil.isJitSupported()) {
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                final String jitSql = "SELECT * FROM (SELECT x FROM x WHERE x >= 21) LIMIT 5";
                try (RecordCursorFactory factory = compiler.compile(jitSql, context).getRecordCursorFactory()) {
                    final RecordCursorFactory asyncFilter = findAsyncFilterBelowLimit(factory, context, jitSql);
                    Assert.assertTrue(asyncFilter instanceof AsyncJitFilteredRecordCursorFactory);
                    assertScan(factory, context, new WindowRecorder(asyncFilter), rangeRows("x", 21, 25, 1), new ExpectedWindows().repeat(30, 3));
                }
            }
        });
    }

    @Test
    public void testOuterLimitOverViewDispatchesAsScanWithoutLimit() throws Exception {
        // A LIMIT over a view stays above the view's Async Filter, which dispatches as a scan without LIMIT, as in
        // testOuterLimitDispatchesAsScanWithoutLimit(). Only the engine that holds the table name registry can create a
        // view, so the workers join the test's engine here, whose reduce queue holds 32 tasks too. Its execution context
        // read the page frame sizes before setUp() set them.
        matchRule = x -> x >= 21;
        final String sql = "SELECT * FROM v LIMIT 5";
        for (WorkerPoolMode mode : POOL_MODES) {
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = new TestWorkerPool(WORKER_COUNT, mode);
                TestUtils.setupWorkerPool(pool, engine);
                pool.start();
                try {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    sqlExecutionContext.changePageFrameSizes(10, 10);
                    execute("CREATE TABLE x AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts)");
                    execute("CREATE VIEW v AS (SELECT x FROM x WHERE test_latched_counter())");
                    try (RecordCursorFactory factory = select(sql)) {
                        final WindowRecorder recorder = new WindowRecorder(findAsyncFilterBelowLimit(factory, sqlExecutionContext, sql));
                        assertScan(factory, sqlExecutionContext, recorder, rangeRows("x", 21, 25, 1), new ExpectedWindows().repeat(30, 3));
                    }
                    execute("DROP VIEW v");
                    execute("DROP TABLE x");
                } catch (Throwable th) {
                    throw new AssertionError(mode + ": " + th.getMessage(), th);
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                    pool.halt();
                }
            });
        }
    }

    @Test
    public void testParquetPartitionLimitDispatch() throws Exception {
        // Parquet row groups of 10 rows are the page frames of the converted partition.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
        runInPoolModes((engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE p AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute("INSERT INTO p VALUES (301, '2024-01-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
            assertParquetPartition(compiler, context);

            matchRule = x -> x >= 21;
            assertScan(
                    compiler,
                    context,
                    "SELECT x FROM p WHERE test_latched_counter() LIMIT 5",
                    rangeRows("x", 21, 25, 1),
                    new ExpectedWindows().add(1, 17, 18)
            );
            matchRule = x -> x % 10 == 1;
            assertScan(
                    compiler,
                    context,
                    "SELECT x FROM p WHERE test_latched_counter() LIMIT 5",
                    rangeRows("x", 1, 41, 10),
                    new ExpectedWindows().add(1, 5, 5, 5, 5)
            );
        });
    }

    @Test
    public void testPerFrameErrorInWideWindowDoesNotFailLimit() throws Exception {
        // Frame 0 matches nothing, so at task 1 the window widens to the dispatch limit and takes in frame 10, whose
        // filter fails. Frame 1 meets the LIMIT, so the error must not reach the query. The owner waits on task 1
        // until frame 10 has failed.
        final AtomicBoolean isFrame10Failing = new AtomicBoolean();
        final AtomicBoolean isFrame10Failed = new AtomicBoolean();
        matchRule = x -> {
            if (x == 101 && isFrame10Failing.get()) {
                throw CairoException.nonCritical().put("frame 10 failed");
            }
            return x >= 11;
        };
        PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
            if (taskIndex == 10) {
                isFrame10Failed.set(true);
            }
        });
        runInPoolModes((engine, compiler, context) -> {
            try (RecordCursorFactory factory = compiler.compile(SELECT_X_LIMIT_5, context).getRecordCursorFactory()) {
                final RecordCursorFactory asyncFilter = findAsyncFilter(factory, context);
                final WindowRecorder recorder = new WindowRecorder(asyncFilter);
                final IntConsumer holdOnTask1 = taskIndex -> {
                    recorder.accept(taskIndex);
                    if (taskIndex == 1) {
                        awaitUntil(() -> isFrame10Failed.get() || hasEveryDispatchedTaskEnded(asyncFilter), "frame 10 did not fail");
                    }
                };
                isFrame10Failing.set(true);
                isFrame10Failed.set(false);
                try {
                    assertScan(factory, context, recorder, holdOnTask1, rangeRows("x", 11, 15, 1), new ExpectedWindows().add(1, 17));
                } finally {
                    isFrame10Failing.set(false);
                }
                Assert.assertTrue("frame 10 did not fail while the owner waited on task 1", isFrame10Failed.get());

                // The same factory runs again without the failing frame.
                assertScan(factory, context, recorder, rangeRows("x", 11, 15, 1), new ExpectedWindows().add(1, 17));
            }
        });
    }

    @Test
    public void testRandomLimitScansMatchSerial() throws Exception {
        // Random tables, frame sizes, match rules, LIMITs of either sign and dispatch limits. The rows must equal those
        // of the serial filter, and the windows must keep the batcher's rules, see assertRandomScanWindows().
        final Rnd rnd = TestUtils.generateRandom(LOG);
        for (int queueCapacity : new int[]{4, QUEUE_CAPACITY}) {
            setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, queueCapacity);
            for (WorkerPoolMode mode : POOL_MODES) {
                assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (engine, compiler, context) -> {
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    for (int i = 0; i < RANDOM_SCAN_COUNT; i++) {
                        assertRandomScan(rnd, engine, compiler, context, queueCapacity, mode + ", queue " + queueCapacity + ", scan " + i);
                    }
                }, configuration, LOG));
            }
        }
    }

    @Test
    public void testRareMatchSizesBatchFromSelectivity() throws Exception {
        // Task 0 matches 1 row in 10, so the 4 rows still needed take 40 rows: tasks 1 to 4.
        matchRule = x -> x % 10 == 1;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                SELECT_X_LIMIT_5,
                rangeRows("x", 1, 41, 10),
                new ExpectedWindows().add(1, 5, 5, 5, 5)
        ));
    }

    @Test
    public void testSelectivityEstimateCappedAtDispatchLimit() throws Exception {
        // The first batch covers 20 rows: 2 tasks. Task 0 matches 1 row in 10, so the 19 rows still needed take 190
        // rows, more than the dispatch limit covers.
        matchRule = x -> x % 10 == 1;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 20",
                rangeRows("x", 1, 191, 10),
                new ExpectedWindows().add(2).range(17, 29).repeat(30, 6)
        ));
    }

    @Test
    public void testToTopRestartsBatching() throws Exception {
        runInPoolModes((engine, compiler, context) -> {
            try (RecordCursorFactory factory = compiler.compile(SELECT_X_LIMIT_5, context).getRecordCursorFactory()) {
                final WindowRecorder recorder = new WindowRecorder(findAsyncFilter(factory, context));
                PageFrameSequence.setReducedCheckHookForTesting(recorder);
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    matchRule = x -> x >= 21;
                    recorder.startPass();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    TestUtils.assertEquals(rangeRows("x", 21, 25, 1), actual);

                    // The second pass starts with a single task again.
                    matchRule = x -> true;
                    recorder.startPass();
                    cursor.toTop();
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    TestUtils.assertEquals(rangeRows("x", 1, 5, 1), actual);
                } finally {
                    PageFrameSequence.setReducedCheckHookForTesting(null);
                }
                Assert.assertEquals("[1, 17, 18] | [1]", recorder.toString());
            }
        });
    }

    @Test
    public void testUnevenFramesEstimateFromScannedRows() throws Exception {
        // Day 1 holds x = 1..5 and every later day 10 rows, so the tasks hold 5, 10, 10, ... rows; the first row of
        // each day matches. At task 1 the 8 rows still needed at 1 match in 5 rows take 40 rows: 4 tasks, and the
        // floor makes it 5. At task 2, 2 matches in 15 rows put the 7 rows still needed at ceil(52.5) = 53 rows: 6
        // tasks, and the floor makes it 8. Counting 10 rows for each collected task would give [2, 9, ...].
        matchRule = x -> x == 1 || (x >= 6 && (x - 6) % 10 == 0);
        runInPoolModes((engine, compiler, context) -> {
            engine.execute("CREATE TABLE u (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute(
                    """
                            INSERT INTO u SELECT x, CASE
                                WHEN x <= 5 THEN '2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2024-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 6) / 10 + 1) * 86_400_000_000 + x * 1_000_000
                            END
                            FROM long_sequence(295)
                            """,
                    context
            );
            assertScan(
                    compiler,
                    context,
                    "SELECT x FROM u WHERE test_latched_counter() LIMIT 9",
                    rowsOf("x", 1, 6, 16, 26, 36, 46, 56, 66, 76),
                    new ExpectedWindows().add(2, 6).repeat(14, 7)
            );
        });
    }

    @Test
    public void testZeroMatchWidensInsideFirstBatch() throws Exception {
        // The first batch is 3 tasks for 25 rows. Task 0 matches nothing, so the window widens at task 1, inside the
        // first batch, rather than once the batch drains.
        matchRule = x -> x >= 41;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                "SELECT x FROM x WHERE test_latched_counter() LIMIT 25",
                rangeRows("x", 41, 65, 1),
                new ExpectedWindows().add(3).range(17, 22)
        ));
    }

    @Test
    public void testZeroMatchWidensToDispatchLimit() throws Exception {
        // Task 0 matches nothing, so at task 1 the window widens to the dispatch limit and then slides with the
        // collected tasks; task 2 meets the LIMIT.
        matchRule = x -> x >= 21;
        runInPoolModes((engine, compiler, context) -> assertScan(
                compiler,
                context,
                SELECT_X_LIMIT_5,
                rangeRows("x", 21, 25, 1),
                new ExpectedWindows().add(1, 17, 18)
        ));
    }

    private static void assertParquetPartition(SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(
                "SELECT name, isParquet FROM table_partitions('p') ORDER BY name",
                context
        ).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
            TestUtils.assertEquals(
                    """
                            name\tisParquet
                            2024-01-01\ttrue
                            2024-01-02\tfalse
                            """,
                    actual
            );
        }
    }

    // Runs a random LIMIT scan and checks its rows against the serial filter and its windows against the
    // batcher's rules.
    private static void assertRandomScan(
            Rnd rnd,
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            int queueCapacity,
            String scanName
    ) throws Exception {
        final int frameRows = 1 + rnd.nextInt(20);
        final int rowCount = rnd.nextInt(401);
        final int dispatchLimit = DISPATCH_LIMITS[rnd.nextInt(DISPATCH_LIMITS.length)];
        final int limit = 1 + rnd.nextInt(rowCount + 10);
        final boolean isNegative = rnd.nextBoolean();
        final String ruleName;
        final LongPredicate rule;
        final boolean isAllMatch;
        switch (rnd.nextInt(4)) {
            case 0 -> {
                ruleName = "none";
                rule = x -> false;
                isAllMatch = false;
            }
            case 1 -> {
                ruleName = "all";
                rule = x -> true;
                isAllMatch = true;
            }
            case 2 -> {
                final int m = 2 + rnd.nextInt(59);
                final int c = rnd.nextInt(m);
                ruleName = "x % " + m + " = " + c;
                rule = x -> x % m == c;
                isAllMatch = false;
            }
            default -> {
                final int lo = 1 + rnd.nextInt(Math.max(1, rowCount));
                final int hi = lo + rnd.nextInt(Math.max(1, rowCount));
                ruleName = "x in [" + lo + ", " + hi + "]";
                rule = x -> x >= lo && x <= hi;
                isAllMatch = false;
            }
        }
        final String sql = "SELECT x FROM r WHERE test_latched_counter() LIMIT " + (isNegative ? -limit : limit);
        final String message = scanName + ": " + sql + " [rows=" + rowCount + ", frameRows=" + frameRows
                + ", rule=" + ruleName + ", dispatchLimit=" + dispatchLimit + "]";

        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, dispatchLimit);
        context.changePageFrameSizes(frameRows, frameRows);
        engine.execute("DROP TABLE IF EXISTS r", context);
        engine.execute("CREATE TABLE r AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts)", context);
        matchRule = rule;

        final StringSink expected = new StringSink();
        context.setParallelFilterEnabled(false);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
        } finally {
            context.setParallelFilterEnabled(true);
        }

        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final WindowRecorder recorder = new WindowRecorder(findAsyncFilter(factory, context));
            PageFrameSequence.setReducedCheckHookForTesting(recorder);
            final StringSink actual = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                recorder.startPass();
                CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                TestUtils.assertEquals(message, expected, actual);
                if (!isNegative) {
                    recorder.startPass();
                    cursor.toTop();
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    TestUtils.assertEquals(message + ", after toTop()", expected, actual);
                }
            } finally {
                PageFrameSequence.setReducedCheckHookForTesting(null);
            }

            final RandomScan scan = new RandomScan(rowCount, frameRows, isNegative, rule, limit, dispatchLimit, queueCapacity, isAllMatch);
            scan.assertWindows(message, recorder.getWindows(0));
            if (!isNegative) {
                if (scan.taskCount <= queueCapacity) {
                    // The windows follow from the matches of each task alone, so the second pass repeats them.
                    Assert.assertEquals(message + ", after toTop()", recorder.getPass(0), recorder.getPass(1));
                } else {
                    scan.assertWindows(message + ", after toTop()", recorder.getWindows(1));
                }
            }
        }
    }

    // Runs a new cursor of the factory with the recorder as the reduced-check hook and asserts its rows.
    private static void assertRows(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            WindowRecorder recorder,
            CharSequence expectedRows
    ) throws SqlException {
        assertRows(factory, context, recorder, recorder, expectedRows);
    }

    // Runs a new cursor of the factory with the hook installed, which feeds the recorder a new pass, and asserts its
    // rows.
    private static void assertRows(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            WindowRecorder recorder,
            IntConsumer hook,
            CharSequence expectedRows
    ) throws SqlException {
        final StringSink actual = new StringSink();
        recorder.startPass();
        PageFrameSequence.setReducedCheckHookForTesting(hook);
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
        } finally {
            PageFrameSequence.setReducedCheckHookForTesting(null);
        }
        TestUtils.assertEquals(expectedRows, actual);
    }

    // Runs the query once, then asserts its rows and the windows of its only pass.
    private static void assertScan(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expectedRows,
            ExpectedWindows expectedWindows
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            assertScan(factory, context, new WindowRecorder(findAsyncFilter(factory, context)), expectedRows, expectedWindows);
        }
    }

    private static void assertScan(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            CharSequence expectedRows,
            ExpectedWindows expectedWindows
    ) throws SqlException {
        assertScan(factory, context, new WindowRecorder(findAsyncFilter(factory, context)), expectedRows, expectedWindows);
    }

    private static void assertScan(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            WindowRecorder recorder,
            CharSequence expectedRows,
            ExpectedWindows expectedWindows
    ) throws SqlException {
        assertScan(factory, context, recorder, recorder, expectedRows, expectedWindows);
    }

    // Runs a new cursor of the factory with the hook installed, then asserts its rows and the windows of the pass
    // the hook feeds the recorder.
    private static void assertScan(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            WindowRecorder recorder,
            IntConsumer hook,
            CharSequence expectedRows,
            ExpectedWindows expectedWindows
    ) throws SqlException {
        assertRows(factory, context, recorder, hook, expectedRows);
        Assert.assertEquals(expectedWindows.toString(), recorder.getPass(recorder.getPassCount() - 1));
    }

    // For a scan of more tasks than the queue holds, see windowLowerBound().
    private static void assertWindowsWithReusedQueueSlots(ExpectedWindows expected, IntList actual) {
        Assert.assertEquals("window count: " + render(actual), expected.values.size(), actual.size());
        for (int k = 0, n = actual.size(); k < n; k++) {
            final int window = expected.values.getQuick(k);
            final int actualWindow = actual.getQuick(k);
            Assert.assertTrue(
                    "window " + k + " expected " + window + ": " + render(actual),
                    actualWindow >= windowLowerBound(k, window, QUEUE_CAPACITY) && actualWindow <= window
            );
        }
    }

    // Waits on the owner thread, inside the reduced-check hook, until the condition holds.
    private static void awaitUntil(BooleanSupplier condition, String timeoutMessage) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(timeoutMessage);
            }
            Os.pause();
        }
    }

    // Finds the only Async Filter in the factory tree through the plan, which names the children of every factory.
    private static RecordCursorFactory findAsyncFilter(RecordCursorFactory factory, SqlExecutionContext context) {
        final AsyncFilterFinder finder = new AsyncFilterFinder();
        finder.of(factory, context);
        Assert.assertEquals("Async Filter count in: " + finder.getSink(), 1, finder.asyncFilters.size());
        return finder.asyncFilters.getQuick(0);
    }

    // Finds the only Async Filter in the factory tree, whose plan must show that the LIMIT stays outside it.
    private static RecordCursorFactory findAsyncFilterBelowLimit(RecordCursorFactory factory, SqlExecutionContext context, String sql) {
        final RecordCursorFactory asyncFilter = findAsyncFilter(factory, context);
        final TextPlanSink plan = new TextPlanSink();
        plan.of(asyncFilter, context);
        Assert.assertFalse(sql + ": " + plan.getSink(), Chars.contains(plan.getSink(), "limit:"));
        return asyncFilter;
    }

    private static int getDispatchedTaskCount(RecordCursorFactory asyncFilter) {
        return asyncFilter instanceof AsyncFilteredRecordCursorFactory filter
                ? filter.getDispatchedTaskCount()
                : ((AsyncJitFilteredRecordCursorFactory) asyncFilter).getDispatchedTaskCount();
    }

    private static int getReducedTaskCount(RecordCursorFactory asyncFilter) {
        return asyncFilter instanceof AsyncFilteredRecordCursorFactory filter
                ? filter.getReducedTaskCount()
                : ((AsyncJitFilteredRecordCursorFactory) asyncFilter).getReducedTaskCount();
    }

    private static boolean hasEveryDispatchedTaskEnded(RecordCursorFactory asyncFilter) {
        return getReducedTaskCount(asyncFilter) >= getDispatchedTaskCount(asyncFilter);
    }

    private static String rangeRows(String column, long from, long to, long step) {
        final StringSink rows = new StringSink();
        rows.put(column).put('\n');
        for (long value = from; value <= to; value += step) {
            rows.put(value).put('\n');
        }
        return rows.toString();
    }

    private static String render(IntList windows) {
        final StringSink sink = new StringSink();
        sink.put('[');
        for (int i = 0, n = windows.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(windows.getQuick(i));
        }
        sink.put(']');
        return sink.toString();
    }

    private static String rowsOf(String column, long... values) {
        final StringSink rows = new StringSink();
        rows.put(column).put('\n');
        for (long value : values) {
            rows.put(value).put('\n');
        }
        return rows.toString();
    }

    // The fewest tasks a scan surely has dispatched when the owner first waits for task k, where the batcher allows
    // the expected window. The first queueCapacity tasks of a scan take queue slots that earlier scans have freed.
    // A later task takes the slot of the task queueCapacity before it, whose reducer frees the slot only after it marks
    // the task reduced, so the owner can collect that task and wait on task k before the slot is back. The expected
    // window is then an upper bound, and the window holds at least the first queueCapacity tasks and the collected
    // ones.
    private static int windowLowerBound(int k, int expectedWindow, int queueCapacity) {
        return Math.min(expectedWindow, Math.max(k, queueCapacity));
    }

    // Runs the test in each pool mode, against a fresh engine that holds table x.
    private void runInPoolModes(CustomisableRunnable test) throws Exception {
        for (WorkerPoolMode mode : POOL_MODES) {
            assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(WORKER_COUNT, mode), (engine, compiler, context) -> {
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                for (String table : new String[]{"x", "x600", "e", "s", "u", "p"}) {
                    engine.execute("DROP TABLE IF EXISTS " + table, context);
                }
                engine.execute("CREATE TABLE x AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts)", context);
                try {
                    test.run(engine, compiler, context);
                } catch (Throwable th) {
                    throw new AssertionError(mode + ": " + th.getMessage(), th);
                }
            }, configuration, LOG));
        }
    }

    // Keeps the Async Filter factories that the plan of a factory tree names. The root and the factories under it
    // that it plans as its own, such as the base of the compiled query's wrapper, are not passed to child(), so the
    // finder also walks the base factories of the root.
    private static final class AsyncFilterFinder extends TextPlanSink {
        private final ObjList<RecordCursorFactory> asyncFilters = new ObjList<>();

        @Override
        public PlanSink child(Plannable p) {
            keep(p);
            return super.child(p);
        }

        @Override
        public void of(RecordCursorFactory factory, SqlExecutionContext executionContext) {
            asyncFilters.clear();
            for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
                keep(f);
            }
            super.of(factory, executionContext);
        }

        private void keep(Plannable p) {
            if ((p instanceof AsyncFilteredRecordCursorFactory || p instanceof AsyncJitFilteredRecordCursorFactory)
                    && asyncFilters.indexOf(p) < 0) {
                asyncFilters.add((RecordCursorFactory) p);
            }
        }
    }

    private static final class ExpectedWindows {
        private final IntList values = new IntList();

        ExpectedWindows add(int... windows) {
            for (int window : windows) {
                values.add(window);
            }
            return this;
        }

        // Windows from, from + 1, ..., to.
        ExpectedWindows range(int from, int to) {
            for (int window = from; window <= to; window++) {
                values.add(window);
            }
            return this;
        }

        ExpectedWindows repeat(int window, int count) {
            for (int i = 0; i < count; i++) {
                values.add(window);
            }
            return this;
        }

        @Override
        public String toString() {
            return render(values);
        }
    }

    // The model of a random scan: tasks of frameRows rows in scan order, the last one smaller (a backward scan cuts
    // the frames from the end of the table, so its last task holds the remainder too).
    private static final class RandomScan {
        private final int dispatchLimit;
        // E: the tasks the scan may have in flight, min(dispatch limit, queue capacity).
        private final int inFlightLimit;
        private final boolean isAllMatch;
        private final boolean isLimitMet;
        private final boolean isNegative;
        // The task that meets the LIMIT, or the last task.
        private final int lastTaskIndex;
        private final int queueCapacity;
        private final int taskCount;
        private final int[] taskMatchCounts;
        // F(L): the fewest leading tasks that hold the LIMIT's rows, or every task.
        private final int tasksForLimit;

        RandomScan(
                int rowCount,
                int frameRows,
                boolean isNegative,
                LongPredicate rule,
                int limit,
                int dispatchLimit,
                int queueCapacity,
                boolean isAllMatch
        ) {
            this.isNegative = isNegative;
            this.dispatchLimit = dispatchLimit;
            this.queueCapacity = queueCapacity;
            this.inFlightLimit = Math.min(dispatchLimit, queueCapacity);
            this.isAllMatch = isAllMatch;
            this.taskCount = (rowCount + frameRows - 1) / frameRows;
            this.taskMatchCounts = new int[taskCount];
            int tasksForLimit = taskCount;
            int lastTaskIndex = taskCount - 1;
            boolean isLimitMet = false;
            long rowSum = 0;
            long matchSum = 0;
            for (int t = 0; t < taskCount; t++) {
                final long lo = isNegative ? Math.max(1, rowCount - (long) (t + 1) * frameRows + 1) : (long) t * frameRows + 1;
                final long hi = isNegative ? rowCount - (long) t * frameRows : Math.min(rowCount, (long) (t + 1) * frameRows);
                for (long x = lo; x <= hi; x++) {
                    if (rule.test(x)) {
                        taskMatchCounts[t]++;
                    }
                }
                rowSum += hi - lo + 1;
                if (rowSum >= limit && tasksForLimit == taskCount) {
                    tasksForLimit = t + 1;
                }
                matchSum += taskMatchCounts[t];
                if (matchSum >= limit && !isLimitMet) {
                    isLimitMet = true;
                    lastTaskIndex = t;
                }
            }
            this.tasksForLimit = tasksForLimit;
            this.lastTaskIndex = lastTaskIndex;
            this.isLimitMet = isLimitMet;
        }

        void assertWindows(String message, IntList windows) {
            final String trace = message + ", windows " + render(windows);
            if (taskCount == 0) {
                Assert.assertEquals(trace, 0, windows.size());
                return;
            }
            boolean hasMatched = false;
            for (int k = 0; k <= lastTaskIndex; k++) {
                Assert.assertTrue(trace + ": no window for task " + k, k < windows.size());
                final int window = windows.getQuick(k);
                // I1: the window holds task k, unless the task waits for a queue slot, see windowLowerBound(), and
                // never more than the in-flight limit past it.
                Assert.assertTrue(trace + ": window " + k + " below its task", window >= windowLowerBound(k, k + 1, queueCapacity));
                Assert.assertTrue(trace + ": window " + k + " above the in-flight limit", window <= Math.min(taskCount, k + inFlightLimit));
                if (k > 0) {
                    // I4: the scan never takes back a dispatched task.
                    Assert.assertTrue(trace + ": window " + k + " shrank", window >= windows.getQuick(k - 1));
                }
                if (k == 0) {
                    // I2: the first batch holds the tasks the LIMIT needs if every row matches, at least one.
                    assertWindow(trace, k, Math.min(taskCount, Math.min(inFlightLimit, Math.max(1, tasksForLimit))), window);
                } else if (!hasMatched) {
                    // I3: a scan that matched nothing dispatches up to the dispatch limit.
                    assertWindow(trace, k, Math.min(taskCount, k + inFlightLimit), window);
                }
                if (isAllMatch) {
                    // I5: with every row matching, the first batch covers the LIMIT, and the scan holds it.
                    final int expected = tasksForLimit < dispatchLimit
                            ? Math.min(taskCount, Math.min(tasksForLimit, k + queueCapacity))
                            : Math.min(taskCount, k + inFlightLimit);
                    assertWindow(trace, k, expected, window);
                }
                hasMatched |= taskMatchCounts[k] > 0;
            }
            int windowCount = lastTaskIndex + 1;
            if (isNegative && isLimitMet) {
                // Once the LIMIT is met, the negative cursor cancels the scan, collects the tasks in flight and waits
                // once more on the task past them, if there is one. Nothing is dispatched any more. While the owner
                // waited on the task that met the LIMIT, it may still have published tasks that waited for a queue
                // slot, see windowLowerBound(), but never past the in-flight limit.
                final int lastWindow = windows.getQuick(lastTaskIndex);
                final int dispatched = windows.size() > windowCount ? windows.getQuick(windowCount) : lastWindow;
                final int maxDispatched = Math.min(taskCount, lastTaskIndex + inFlightLimit);
                Assert.assertTrue(
                        trace + ": tasks dispatched after the LIMIT was met",
                        dispatched == lastWindow || (maxDispatched > queueCapacity && dispatched > lastWindow && dispatched <= maxDispatched)
                );
                windowCount = dispatched < taskCount ? dispatched + 1 : dispatched;
                for (int k = lastTaskIndex + 1; k < windowCount; k++) {
                    Assert.assertTrue(trace + ": no window for drained task " + k, k < windows.size());
                    Assert.assertEquals(trace + ": drained task " + k, dispatched, windows.getQuick(k));
                }
            }
            Assert.assertEquals(trace + ": window count", windowCount, windows.size());
        }

        // Exact within the first queueCapacity tasks, an upper bound past them, see windowLowerBound().
        private void assertWindow(String trace, int k, int expected, int actual) {
            final int lowerBound = windowLowerBound(k, expected, queueCapacity);
            if (lowerBound == expected) {
                Assert.assertEquals(trace + ": window " + k, expected, actual);
            } else {
                Assert.assertTrue(trace + ": window " + k + " expected " + expected, actual >= lowerBound && actual <= expected);
            }
        }
    }

    // Records, per pass over the table, the tasks the scan has dispatched when the owner first waits for each task.
    // The test starts a pass before each getCursor() and toTop() it drives; a task index lower than the last one
    // starts a pass too, which is how a join reruns its slave.
    private static final class WindowRecorder implements IntConsumer {
        private final IntSupplier dispatchedTaskCount;
        private final ObjList<IntList> passes = new ObjList<>();
        private int lastTaskIndex = -1;

        WindowRecorder(RecordCursorFactory asyncFilter) {
            this.dispatchedTaskCount = () -> getDispatchedTaskCount(asyncFilter);
        }

        @Override
        public void accept(int taskIndex) {
            if (taskIndex < lastTaskIndex) {
                startPass();
            }
            final IntList windows = passes.getLast();
            if (taskIndex == windows.size()) {
                windows.add(dispatchedTaskCount.getAsInt());
            } else if (taskIndex > windows.size()) {
                throw new AssertionError("the owner skipped tasks: waits for task " + taskIndex + " after " + render(windows));
            }
            lastTaskIndex = taskIndex;
        }

        @Override
        public String toString() {
            final StringSink sink = new StringSink();
            for (int i = 0, n = passes.size(); i < n; i++) {
                if (i > 0) {
                    sink.put(" | ");
                }
                sink.put(render(passes.getQuick(i)));
            }
            return sink.toString();
        }

        String getPass(int pass) {
            return render(passes.getQuick(pass));
        }

        int getPassCount() {
            return passes.size();
        }

        IntList getWindows(int pass) {
            return passes.getQuick(pass);
        }

        void startPass() {
            passes.add(new IntList());
            lastTaskIndex = -1;
        }
    }
}
