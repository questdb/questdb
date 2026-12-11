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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.QueryFutureUpdateListener;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.jit.JitUtil;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.SynchronizedJob;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static io.questdb.PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ANY;

public class AsyncFilteredRecordCursorFactoryTest extends AbstractCairoTest {
    private static final int QUEUE_CAPACITY = 4;
    private static final String SELECT_FILTERED_X = "SELECT x FROM x WHERE test_latched_counter()";

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // Having a single shard is important for many tests in this suite. See resetTaskCapacities
        // method for more detail.
        setProperty(CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        // We intentionally use a small capacity for the reduce queue to exhibit various edge cases.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, QUEUE_CAPACITY);

        AbstractCairoTest.setUpStatic();
    }

    @Override
    public void setUp() {
        // 0 means max timeout (Long.MAX_VALUE millis)
        node1.setProperty(PropertyKey.QUERY_TIMEOUT, 0);
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        node1.setProperty(
                PropertyKey.CAIRO_SQL_JIT_MODE,
                JitUtil.isJitSupported() ? SqlJitMode.toString(SqlJitMode.JIT_MODE_ENABLED) : SqlJitMode.toString(SqlJitMode.JIT_MODE_FORCE_SCALAR)
        );
        super.setUp();
    }

    @Test
    public void testCalculateSizeThrowsWhenReducerCancelsSingleFrame() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x FROM long_sequence(7))");
            execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE prices (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO trades VALUES ('a', 100.0, '2022-01-01T00:00:00.000000Z'), ('b', 200.0, '2022-01-01T00:01:00.000000Z')");
            execute("INSERT INTO prices VALUES ('a', 1.0, '2022-01-01T00:00:00.000000Z'), ('b', 2.0, '2022-01-01T00:01:00.000000Z')");
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final SqlExecutionCircuitBreaker circuitBreaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public int getStateOrYield(long millis, long fd) {
                    return SqlExecutionCircuitBreaker.STATE_CANCELLED;
                }
            };
            final SqlExecutionContext context = new DelegatingSqlExecutionContext() {
                @Override
                public @NotNull SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreaker;
                }

                @Override
                public int getSharedQueryWorkerCount() {
                    return 1;
                }

                @Override
                public boolean isParallelWindowJoinEnabled() {
                    return true;
                }
            };
            assertCalculateSizeCancelled(context, "SELECT * FROM x WHERE x > 0", AsyncFilteredRecordCursorFactory.class);
            assertCalculateSizeCancelled(
                    context,
                    """
                            SELECT t.ts, t.price, sum(p.px)
                            FROM (SELECT * FROM trades WHERE price > 10) t
                            WINDOW JOIN prices p ON (t.sym = p.sym)
                            RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING
                            """,
                    AsyncWindowJoinFastRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testCloseAfterFailingHalfCloseContinuesFactoryTeardown() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException worker0Failure = new RuntimeException("worker 0 close");
            final RuntimeException worker1Failure = new RuntimeException("worker 1 close");
            final RuntimeException baseFailure = new RuntimeException("base close");
            final RuntimeException ownerFailure = new RuntimeException("owner close");
            final TrackingBooleanFunction ownerFilter = new TrackingBooleanFunction(ownerFailure);
            final TrackingBooleanFunction worker0 = new TrackingBooleanFunction(worker0Failure);
            final TrackingBooleanFunction worker1 = new TrackingBooleanFunction(worker1Failure);
            final TrackingBooleanFunction worker2 = new TrackingBooleanFunction(null);
            final ObjList<io.questdb.cairo.sql.Function> workerFilters = new ObjList<>();
            workerFilters.add(worker0);
            workerFilters.add(worker1);
            workerFilters.add(worker2);
            final TrackingEmptyFactory base = new TrackingEmptyFactory(baseFailure);
            final AsyncFilteredRecordCursorFactory factory = new AsyncFilteredRecordCursorFactory(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    base,
                    ownerFilter,
                    new IntHashSet(),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    workerFilters,
                    ExpressionNode.FACTORY.newInstance(),
                    null,
                    0,
                    3,
                    false
            );

            try {
                factory.halfClose();
                Assert.fail();
            } catch (RuntimeException e) {
                Assert.assertSame(worker0Failure, e);
                Assert.assertArrayEquals(new Throwable[]{worker1Failure}, e.getSuppressed());
            }
            Assert.assertEquals(1, worker0.closeCount);
            Assert.assertEquals(1, worker1.closeCount);
            Assert.assertEquals(1, worker2.closeCount);
            Assert.assertEquals(0, base.closeCount);
            Assert.assertEquals(0, ownerFilter.closeCount);
            Assert.assertNull(workerFilters.getQuick(0));
            Assert.assertNull(workerFilters.getQuick(1));
            Assert.assertNull(workerFilters.getQuick(2));

            try {
                factory.close();
                Assert.fail();
            } catch (RuntimeException e) {
                Assert.assertSame(baseFailure, e);
                Assert.assertArrayEquals(new Throwable[]{ownerFailure}, e.getSuppressed());
            }
            factory.close();
            Assert.assertEquals(1, worker0.closeCount);
            Assert.assertEquals(1, worker1.closeCount);
            Assert.assertEquals(1, worker2.closeCount);
            Assert.assertEquals(1, base.closeCount);
            Assert.assertEquals(1, ownerFilter.closeCount);
        });
    }

    @Test
    public void testDeferredSymbolInFilter() throws Exception {
        withPool(
                (_, _, sqlExecutionContext) -> {
                    // JIT compiler doesn't support IN operator for symbols.
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    assertQuery("select * from x where s in ('C','D') limit 10")
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .ddl("create table x as (select rnd_symbol('A','B') s, timestamp_sequence(20000000, 100000) t from long_sequence(500000)) timestamp(t) partition by hour")
                            .timestamp("t")
                            .withBaseFactoryClass(AsyncFilteredRecordCursorFactory.class)
                            .mutateWith("insert into x select rnd_symbol('C','D') s, timestamp_sequence(100000000000, 100000) from long_sequence(100)")
                            .returns(
                                    "s\tt\n",
                                    """
                                            s\tt
                                            C\t1970-01-02T03:46:40.000000Z
                                            C\t1970-01-02T03:46:40.100000Z
                                            D\t1970-01-02T03:46:40.200000Z
                                            C\t1970-01-02T03:46:40.300000Z
                                            D\t1970-01-02T03:46:40.400000Z
                                            C\t1970-01-02T03:46:40.500000Z
                                            D\t1970-01-02T03:46:40.600000Z
                                            D\t1970-01-02T03:46:40.700000Z
                                            C\t1970-01-02T03:46:40.800000Z
                                            D\t1970-01-02T03:46:40.900000Z
                                            """
                            );
                    resetTaskCapacities();
                }, new AtomicBooleanCircuitBreaker(engine)
        );
    }

    @Test
    public void testDeferredSymbolInFilter2() throws Exception {
        withPool((_, _, sqlExecutionContext) -> testDeferredSymbolInFilter0(sqlExecutionContext));
    }

    @Test
    public void testDeferredSymbolInFilter2TwoPools() throws Exception {
        withDoublePool((_, _, sqlExecutionContext) -> testDeferredSymbolInFilter0(sqlExecutionContext));
    }

    @Test
    public void testEarlyCloseEmptyAndUnreadScans() throws Exception {
        // A scan that dispatched nothing, over an empty table or closed before its first read, has nothing for close()
        // to cancel or wait for. Each factory then runs again in full.
        setEarlyCloseProperties(QUEUE_CAPACITY);
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
        });
        try {
            assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, context) -> {
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                createEarlyCloseTable(engine, context, "x", 300);
                createEarlyCloseTable(engine, context, "s", 10);
                engine.execute("DROP TABLE IF EXISTS e", context);
                engine.execute("CREATE TABLE e (x LONG, ts TIMESTAMP) TIMESTAMP(ts)", context);

                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT * FROM (SELECT x FROM e WHERE test_latched_counter()) LIMIT 5",
                        context
                ).getRecordCursorFactory()) {
                    for (int run = 0; run < 2; run++) {
                        Assert.assertEquals(0, readAndClose(factory, context, -1, "x\n", 0));
                    }
                }

                try (RecordCursorFactory factory = compiler.compile(SELECT_FILTERED_X, context).getRecordCursorFactory()) {
                    // The cursor is closed before its first hasNext().
                    Assert.assertEquals(0, readAndClose(factory, context, 0, "x\n", 0));
                    Assert.assertEquals(300, readAndClose(factory, context, -1, rangeRows(1, 300), -1));
                }

                // A single frame of 10 rows meets the LIMIT.
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT * FROM (SELECT x FROM s WHERE test_latched_counter()) LIMIT 5",
                        context
                ).getRecordCursorFactory()) {
                    for (int run = 0; run < 2; run++) {
                        Assert.assertEquals(10, readAndClose(factory, context, -1, rangeRows(1, 5), 1));
                    }
                }
            }, configuration, LOG));
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    @Test
    public void testEarlyCloseKeepsOtherQueriesFrames() throws Exception {
        // Four owners share one shard. Two stop at LIMIT 5 in frame 2 and close their scans, while two read every
        // frame. A closing owner takes the tasks of the shard's queue in turn, those of the full scans too. Its cancel
        // stops only its own scan, so it must filter the full scans' frames, not skip them.
        setEarlyCloseProperties(32);
        final int threadCount = 4;
        final int runCount = 50;
        final String[] queries = {
                "SELECT * FROM (SELECT x FROM x WHERE x >= 21) LIMIT 5",
                "SELECT x FROM x WHERE x >= 1"
        };
        final String[] expectedRows = {rangeRows(21, 25), rangeRows(1, 300)};
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4, mode), (engine, compiler, context) -> {
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                createEarlyCloseTable(engine, context, "x", 300);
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
                            try (SqlExecutionContext threadContext = TestUtils.createSqlExecutionCtx(engine, 4)) {
                                final StringSink actual = new StringSink();
                                TestUtils.await(barrier);
                                for (int run = 0; run < runCount; run++) {
                                    try (RecordCursor cursor = factory.getCursor(threadContext)) {
                                        actual.clear();
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    }
                                    TestUtils.assertEquals(mode + ", thread " + threadIndex + ", run " + run, expectedRows[threadIndex % 2], actual);
                                }
                            } catch (Throwable th) {
                                error.compareAndSet(null, th);
                            } finally {
                                Path.clearThreadLocals();
                                doneLatch.countDown();
                            }
                        }).start();
                    }
                    Assert.assertTrue(mode + ": the queries did not finish", doneLatch.await(TimeUnit.MINUTES.toNanos(5)));
                    if (error.get() != null) {
                        throw new AssertionError(error.get());
                    }
                } finally {
                    Misc.free(factories);
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testEarlyCloseSkipsUnstartedFrames() throws Exception {
        // Owner-only: no worker runs, so the owner reduces each task it waits for and takes the queued tasks in order.
        // Frames hold 10 rows, and the scan dispatches frames 0..3 into the 4-slot queue. A reader that stops in frame
        // 0 leaves frames 1..3 queued, which close() must skip rather than filter.
        setEarlyCloseProperties(QUEUE_CAPACITY);
        // Parquet row groups of 10 rows are the page frames of the converted partition.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
        final AtomicBoolean isFrame2Failing = new AtomicBoolean();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                if (isFrame2Failing.get() && rec.getLong(0) == 21) {
                    throw CairoException.nonCritical().put("frame 2 failed");
                }
                return true;
            }
        });
        try {
            assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, context) -> {
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                createEarlyCloseTable(engine, context, "x", 300);
                try (RecordCursorFactory factory = compiler.compile(SELECT_FILTERED_X, context).getRecordCursorFactory()) {
                    Assert.assertEquals(10, readAndClose(factory, context, 5, rangeRows(1, 5), QUEUE_CAPACITY));
                    // Frame 2 fails on its first row, but the reader stops in frame 0: close() skips frame 2 and does
                    // not throw.
                    isFrame2Failing.set(true);
                    try {
                        Assert.assertEquals(10, readAndClose(factory, context, 5, rangeRows(1, 5), QUEUE_CAPACITY));
                    } finally {
                        isFrame2Failing.set(false);
                    }
                    // The next cursor reads every row.
                    Assert.assertEquals(300, readAndClose(factory, context, -1, rangeRows(1, 300), -1));
                }

                // LIMIT 5 and LIMIT 2, 7 stay above the filter, and frame 0 meets them.
                final String[][] limitShapes = {
                        {"SELECT * FROM (" + SELECT_FILTERED_X + ") LIMIT 5", rangeRows(1, 5)},
                        {SELECT_FILTERED_X + " LIMIT 2, 7", rangeRows(3, 7)},
                        // count() takes calculateSize(), which skips the rows of frame 0.
                        {"SELECT count() FROM (SELECT * FROM (" + SELECT_FILTERED_X + ") LIMIT 5)", "count\n5\n"}
                };
                for (String[] limitShape : limitShapes) {
                    try (RecordCursorFactory factory = compiler.compile(limitShape[0], context).getRecordCursorFactory()) {
                        Assert.assertEquals(limitShape[0], 10, readAndClose(factory, context, -1, limitShape[1], QUEUE_CAPACITY));
                    }
                }

                // LIMIT 0 returns no rows, yet it still reads frame 0 before it finds that out.
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT * FROM (" + SELECT_FILTERED_X + ") LIMIT 0",
                        context
                ).getRecordCursorFactory()) {
                    final int filterCallCount = readAndClose(factory, context, -1, "x\n", -1);
                    Assert.assertTrue("LIMIT 0 filtered " + filterCallCount + " rows", filterCallCount <= 10);
                }

                // The 2024-01-01 partition of p is Parquet: close() skips its queued row groups the same way.
                engine.execute("DROP TABLE IF EXISTS p", context);
                engine.execute(
                        "CREATE TABLE p AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("INSERT INTO p VALUES (301, '2024-01-02T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
                try (
                        RecordCursorFactory factory = compiler.compile(
                                "SELECT name, isParquet FROM table_partitions('p') ORDER BY name",
                                context
                        ).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    final StringSink partitions = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), partitions, true, false);
                    TestUtils.assertEquals(
                            """
                                    name\tisParquet
                                    2024-01-01\ttrue
                                    2024-01-02\tfalse
                                    """,
                            partitions
                    );
                }
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM p WHERE test_latched_counter()",
                        context
                ).getRecordCursorFactory()) {
                    Assert.assertEquals(10, readAndClose(factory, context, 5, rangeRows(1, 5), QUEUE_CAPACITY));
                }
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT * FROM (SELECT x FROM p WHERE test_latched_counter()) LIMIT 5",
                        context
                ).getRecordCursorFactory()) {
                    Assert.assertEquals(10, readAndClose(factory, context, -1, rangeRows(1, 5), QUEUE_CAPACITY));
                }
            }, configuration, LOG));
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    @Test
    public void testEarlyCloseWaitsForRunningFrames() throws Exception {
        // Forces an early close() while workers run some frames and the queue holds the rest. A worker holds on the
        // first row of each frame past frame 0 until the owner, inside close(), has ended every other task. The owner,
        // on its first wait for task 0, holds until 4 workers hold a frame: the workers take tasks 0..3 in order, and
        // the worker of task 0 then takes task 4. close() must skip the queued frames rather than filter them on the
        // owner thread, and it must wait for the 4 running frames to end.
        setEarlyCloseProperties(32);
        final int workerCount = 4;
        final AtomicReference<Thread> ownerThread = new AtomicReference<>();
        final AtomicReference<AsyncFilteredRecordCursorFactory> heldScan = new AtomicReference<>();
        final AtomicReference<AtomicBooleanCircuitBreaker> circuitBreaker = new AtomicReference<>();
        final AtomicBoolean isHolding = new AtomicBoolean();
        final AtomicBoolean isClosing = new AtomicBoolean();
        final AtomicBoolean isTripping = new AtomicBoolean();
        final AtomicBoolean isTripClaimed = new AtomicBoolean();
        final AtomicInteger heldWorkerCount = new AtomicInteger();
        final AtomicInteger ownerFilterCallCount = new AtomicInteger();
        final AtomicInteger workerFilterCallCount = new AtomicInteger();
        final AtomicInteger timeoutCount = new AtomicInteger();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                if (Thread.currentThread() == ownerThread.get()) {
                    ownerFilterCallCount.incrementAndGet();
                    return true;
                }
                workerFilterCallCount.incrementAndGet();
                final long x = rec.getLong(0);
                if (isHolding.get() && x > 10 && x % 10 == 1) {
                    heldWorkerCount.incrementAndGet();
                    final AsyncFilteredRecordCursorFactory scan = heldScan.get();
                    if (!awaitUntil(() -> isClosing.get() && scan.getReducedTaskCount() + heldWorkerCount.get() >= scan.getDispatchedTaskCount())) {
                        timeoutCount.incrementAndGet();
                    }
                    if (isTripping.get()) {
                        // The first worker to go trips the breaker while the others still hold their frames. Each held
                        // frame then fails, as a filter that checks the breaker, such as sleep(), does.
                        final AtomicBooleanCircuitBreaker breaker = circuitBreaker.get();
                        if (isTripClaimed.compareAndSet(false, true)) {
                            breaker.cancel();
                        }
                        if (!awaitUntil(breaker::checkIfTripped)) {
                            timeoutCount.incrementAndGet();
                        }
                        throw CairoException.queryCancelled();
                    }
                }
                return true;
            }
        });
        try {
            for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
                assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(workerCount, mode), (engine, compiler, context) -> {
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                    circuitBreaker.set(breaker);
                    ((SqlExecutionContextImpl) context).with(breaker);
                    createEarlyCloseTable(engine, context, "x", 300);
                    ownerThread.set(Thread.currentThread());
                    // The query, the rows to read (-1: all of them), whether a held worker trips the breaker inside
                    // close(), the rows the reader sees and the rows of a later full run.
                    final Object[][] scenarios = {
                            {SELECT_FILTERED_X, 5, false, rangeRows(1, 5), rangeRows(1, 300)},
                            {"SELECT * FROM (" + SELECT_FILTERED_X + ") LIMIT 5", -1, false, rangeRows(1, 5), rangeRows(1, 5)},
                            {SELECT_FILTERED_X, 5, true, rangeRows(1, 5), rangeRows(1, 300)}
                    };
                    for (Object[] scenario : scenarios) {
                        final String sql = (String) scenario[0];
                        final boolean isTrippingInClose = (boolean) scenario[2];
                        final String message = mode + ", " + sql + (isTrippingInClose ? ", breaker tripped in close()" : "");
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            heldScan.set(findAsyncFilter(factory));
                            isClosing.set(false);
                            isTripClaimed.set(false);
                            heldWorkerCount.set(0);
                            ownerFilterCallCount.set(0);
                            workerFilterCallCount.set(0);
                            timeoutCount.set(0);
                            final int filterCallCount = TestLatchedCounterFunctionFactory.getCount();
                            final AtomicInteger heldWorkersAtTask0 = new AtomicInteger(-1);
                            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                                if (taskIndex == 0 && heldWorkersAtTask0.get() == -1) {
                                    if (!awaitUntil(() -> heldWorkerCount.get() >= workerCount)) {
                                        timeoutCount.incrementAndGet();
                                    }
                                    heldWorkersAtTask0.set(heldWorkerCount.get());
                                }
                            });
                            isTripping.set(isTrippingInClose);
                            isHolding.set(true);
                            final StringSink actual = new StringSink();
                            final int ownerFilterCallsBeforeClose;
                            try {
                                final RecordCursor cursor = factory.getCursor(context);
                                try {
                                    printFirstColumn(cursor, factory.getMetadata(), (int) scenario[1], actual);
                                } finally {
                                    ownerFilterCallsBeforeClose = ownerFilterCallCount.get();
                                    isClosing.set(true);
                                    cursor.close();
                                }
                            } finally {
                                PageFrameSequence.setReducedCheckHookForTesting(null);
                                isHolding.set(false);
                                isTripping.set(false);
                            }
                            final int filterCallsAtClose = TestLatchedCounterFunctionFactory.getCount() - filterCallCount;
                            TestUtils.assertEquals(message, (String) scenario[3], actual);
                            Assert.assertEquals(message + ": timeouts", 0, timeoutCount.get());
                            Assert.assertEquals(message + ": workers held at task 0", workerCount, heldWorkersAtTask0.get());
                            Assert.assertEquals(message + ": workers held", workerCount, heldWorkerCount.get());
                            Assert.assertEquals(message + ": owner filter calls in close()", 0, ownerFilterCallCount.get() - ownerFilterCallsBeforeClose);
                            // Frame 0 and the 4 held frames, which run to their end or, with the breaker tripped, fail
                            // on their first row. The owner may have filtered one queued frame before it returned
                            // task 0: it reads whether task 0 is reduced before the hook, and steals once more.
                            final int workerFilterCalls = isTrippingInClose ? 10 + workerCount : 10 + 10 * workerCount;
                            Assert.assertEquals(message + ": worker filter calls", workerFilterCalls, workerFilterCallCount.get());
                            Assert.assertTrue(
                                    message + ": owner filter calls before close(): " + ownerFilterCallsBeforeClose,
                                    ownerFilterCallsBeforeClose == 0 || ownerFilterCallsBeforeClose == 10
                            );
                            Assert.assertEquals(message + ": filter calls", workerFilterCalls + ownerFilterCallsBeforeClose, filterCallsAtClose);

                            breaker.reset();
                            final StringSink fullRun = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), fullRun, true, false);
                            }
                            TestUtils.assertEquals(message + ": next run", (String) scenario[4], fullRun);
                        }
                    }
                }, configuration, LOG));
            }
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
            PageFrameSequence.setReducedCheckHookForTesting(null);
        }
    }

    @Test
    public void testFaultToleranceBrokenConnection() throws Exception {
        testFaultToleranceBrokenConnection("");
    }

    @Test
    public void testFaultToleranceImplicitCastException() throws Exception {
        withPool0(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (" +
                                    " select rnd_double() a, rnd_symbol('a', 'b', 'c') s, timestamp_sequence(20000000, 1000000) t" +
                                    " from long_sequence(4)" +
                                    ") timestamp(t) partition by hour",
                            sqlExecutionContext
                    );
                    final String sql = "select * from x where a > '2022-03-08T18:03:57.609765Z'";
                    try {
                        try (final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            try (final RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                } // drain cursor until exception
                                Assert.fail();
                            }
                        }
                    } catch (Throwable e) {
                        String stringType = ColumnType.nameOf(ColumnType.STRING);
                        TestUtils.assertContains(e.getMessage(), "inconvertible value: `2022-03-08T18:03:57.609765Z` [" + stringType + " -> DOUBLE]");
                    }
                }, 3, 3
        );
    }

    @Test
    public void testFaultToleranceNegativeLimitBrokenConnection() throws Exception {
        testFaultToleranceBrokenConnection(" LIMIT -1");
    }

    @Test
    public void testFaultToleranceNegativeLimitImplicitCastException() throws Exception {
        withPool0(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (" +
                                    " select rnd_double() a, rnd_symbol('a', 'b', 'c') s, timestamp_sequence(20000000, 1000000) t" +
                                    " from long_sequence(4)" +
                                    ") timestamp(t) partition by hour",
                            sqlExecutionContext
                    );
                    final String sql = "select * from x where a > '2022-03-08T18:03:57.609765Z' limit -1";
                    try {
                        try (final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            try (final RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                } // drain cursor until exception
                                Assert.fail();
                            }
                        }
                    } catch (Throwable e) {
                        String stringType = ColumnType.nameOf(ColumnType.STRING);
                        TestUtils.assertContains(e.getMessage(), "inconvertible value: `2022-03-08T18:03:57.609765Z` [" + stringType + " -> DOUBLE]");
                    }
                }, 4, 4
        );
    }

    @Test
    public void testFaultToleranceNegativeLimitNpe() throws Exception {
        withPool0(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (" +
                                    " select rnd_double() a, rnd_symbol('a', 'b', 'c') s, timestamp_sequence(20000000, 1000000) t" +
                                    " from long_sequence(4)" +
                                    ") timestamp(t) partition by hour", sqlExecutionContext
                    );
                    final String sql = "select * from x where npe() limit -1";
                    try {
                        try (final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            try (final RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                } // drain cursor until exception
                                Assert.fail();
                            }
                        }
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), "unexpected filter error");
                    }
                }, 4, 4
        );
    }

    @Test
    public void testFaultToleranceNpe() throws Exception {
        withPool0(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (" +
                                    " select rnd_double() a, rnd_symbol('a', 'b', 'c') s, timestamp_sequence(20000000, 1000000) t" +
                                    " from long_sequence(4)" +
                                    ") timestamp(t) partition by hour",
                            sqlExecutionContext
                    );
                    final String sql = "select * from x where npe()";
                    try {
                        try (final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            try (final RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                } // drain cursor until exception
                                Assert.fail();
                            }
                        }
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), "unexpected filter error");
                    }
                }, 4, 4
        );
    }

    @Test
    public void testFaultToleranceSampleByFilterNpe() throws Exception {
        withPool0(
                (_, compiler, sqlExecutionContext) -> {
                    execute(
                            compiler,
                            "create table x as (" +
                                    "select timestamp_sequence(0, 100000) timestamp," +
                                    " rnd_symbol('ETH_BTC','BTC_ETH') symbol," +
                                    " rnd_float() price," +
                                    " x row_id" +
                                    " from long_sequence(20000)" +
                                    ") timestamp (timestamp) partition by hour", sqlExecutionContext
                    );
                    final String sql = "select timestamp, count() as trades" +
                            " from x" +
                            " where symbol like '%_ETH' and (row_id != 100 or npe())" +
                            " sample by 1h";
                    try {
                        try (final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            try (final RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                } // drain cursor until exception
                                Assert.fail();
                            }
                        }
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), "unexpected reduce error");
                    }

                    assertQuery("select timestamp, count() as trades" +
                            " from x" +
                            " where symbol like '%_ETH' and (row_id != 100)" +
                            " sample by 1h")
                            .noLeakCheck()
                            .assertsPlan("""
                                    Async Stream Group By workers: 1
                                      keys: [timestamp]
                                      keyFunctions: [timestamp_floor_utc('1h',timestamp)]
                                      values: [count(*)]
                                      filter: (symbol ~ .*?.ETH [state-shared] and row_id!=100)
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                                    """);
                }, 4, 4
        );
    }

    @Test
    public void testFaultToleranceWrongSharedWorkerConfiguration() throws Exception {
        withPool0(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (select rnd_double() a, rnd_symbol('a', 'b', 'c') s, timestamp_sequence(20000000, 100000) t from long_sequence(20000)) timestamp(t) partition by hour",
                            sqlExecutionContext
                    );
                    final String sql = "select sum(a) from x where s='a'";
                    try {
                        // !!! test depends on thread scheduling
                        // should return the expected result or fail with a CairoException
                        assertQuery(sql)
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .noRandomAccess()
                                .expectSize()
                                .returns("sum\n3354.3807411307785\n");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "timeout, query aborted");
                    }
                }, 4, 1
        ); // sharedQueryWorkerCount < workerCount
    }

    @Test
    public void testFilterWithNonThreadSafeArgumentUsesAsyncFilter() throws Exception {
        withPool((_, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE tab (s STRING, x DOUBLE)", sqlExecutionContext);
            execute(
                    compiler,
                    "INSERT INTO tab VALUES ('alpha', 1.0), ('beta', -2.0), ('gamma', 3.5)",
                    sqlExecutionContext
            );

            final String sql = "SELECT * FROM tab WHERE atan2(x, length((s)::symbol)) > -10";
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertAsyncFilter(factory);
            }

            assertQuery(sql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .returns("""
                            s\tx
                            alpha\t1.0
                            beta\t-2.0
                            gamma\t3.5
                            """);
        });
    }

    @Test
    public void testFullQueueNegativeLimit() throws Exception {
        testFullQueue("x where a > 0.42 limit -3");
    }

    @Test
    public void testFullQueueNoLimit() throws Exception {
        testFullQueue("x where a > 0.42");
    }

    @Test
    public void testFullQueuePositiveLimit() throws Exception {
        testFullQueue("x where a > 0.42 limit 3");
    }

    @Test
    public void testJitFullFwdCursorBwdSwitch() throws Exception {
        assertQuery("x where b = 'BB' limit -2")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol('AA','BB','CC') b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns("""
                        a\tb\tk
                        67.00476391801053\tBB\t1970-01-19T12:26:40.000000Z
                        37.62501709498378\tBB\t1970-01-22T23:46:40.000000Z
                        """);
    }

    @Test
    public void testJitIntervalFwdCursorBwdSwitch() throws Exception {
        assertQuery("x where k > '1970-01-21T20:00:00' and b = 'BB' limit -2")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol('AA','BB','CC') b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns("""
                        a\tb\tk
                        37.62501709498378\tBB\t1970-01-22T23:46:40.000000Z
                        """);
    }

    @Test
    public void testLimitBinVariable() throws Exception {
        withPool(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (select rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(2000000)) timestamp(t) partition by hour",
                            sqlExecutionContext
                    );
                    final String sql = "x where a > 0.345747032 and a < 0.34575 limit $1";
                    try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                        Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                    }

                    sqlExecutionContext.getBindVariableService().setLong(0, 3);
                    assertQuery(sql)
                            .noLeakCheck()
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .timestamp("t")
                            .returns("""
                                    a\tt
                                    0.34574819315105954\t1970-01-01T15:03:20.500000Z
                                    0.34574734261660356\t1970-01-02T02:14:37.600000Z
                                    0.34574784156471083\t1970-01-02T08:17:06.600000Z
                                    """);

                    // greater
                    sqlExecutionContext.getBindVariableService().setLong(0, 5);
                    assertQuery(sql)
                            .noLeakCheck()
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .timestamp("t")
                            .returns("""
                                    a\tt
                                    0.34574819315105954\t1970-01-01T15:03:20.500000Z
                                    0.34574734261660356\t1970-01-02T02:14:37.600000Z
                                    0.34574784156471083\t1970-01-02T08:17:06.600000Z
                                    0.34574958643398823\t1970-01-02T20:31:57.900000Z
                                    """);

                    // lower
                    sqlExecutionContext.getBindVariableService().setLong(0, 2);
                    assertQuery(sql)
                            .noLeakCheck()
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .timestamp("t")
                            .returns("""
                                    a\tt
                                    0.34574819315105954\t1970-01-01T15:03:20.500000Z
                                    0.34574734261660356\t1970-01-02T02:14:37.600000Z
                                    """);

                    // negative
                    sqlExecutionContext.getBindVariableService().setLong(0, -2);
                    assertQuery(sql)
                            .noLeakCheck()
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .timestamp("t")
                            .expectSize() // cursor for negative limit accumulates row ids, so it supports size
                            .returns("""
                                    a\tt
                                    0.34574784156471083\t1970-01-02T08:17:06.600000Z
                                    0.34574958643398823\t1970-01-02T20:31:57.900000Z
                                    """);

                    resetTaskCapacities();
                }, new AtomicBooleanCircuitBreaker(engine)
        );
    }

    @Test
    public void testNegativeLimit() throws Exception {
        withPool(
                (_, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (select rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(2000000)) timestamp(t) partition by hour",
                            sqlExecutionContext
                    );
                    final String sql = "x where a > 0.345747032 and a < 0.34575 limit -5";
                    try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                        Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                    }

                    assertQuery(sql)
                            .noLeakCheck()
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .timestamp("t")
                            .expectSize()
                            .returns("""
                                    a\tt
                                    0.34574819315105954\t1970-01-01T15:03:20.500000Z
                                    0.34574734261660356\t1970-01-02T02:14:37.600000Z
                                    0.34574784156471083\t1970-01-02T08:17:06.600000Z
                                    0.34574958643398823\t1970-01-02T20:31:57.900000Z
                                    """);

                    resetTaskCapacities();
                }, new AtomicBooleanCircuitBreaker(engine)
        );
    }

    @Test
    public void testNoLimit() throws Exception {
        testNoLimit(true, SqlJitMode.JIT_MODE_DISABLED, AsyncFilteredRecordCursorFactory.class);
    }

    @Test
    public void testNoLimitDisabledParallelFilterJit() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());
        // JIT should be ignored since it's only supported for parallel filters.
        testNoLimit(false, SqlJitMode.JIT_MODE_ENABLED, FilteredRecordCursorFactory.class);
    }

    @Test
    public void testNoLimitDisabledParallelFilterNonJit() throws Exception {
        testNoLimit(false, SqlJitMode.JIT_MODE_DISABLED, FilteredRecordCursorFactory.class);
    }

    @Test
    public void testNoLimitJit() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());
        testNoLimit(true, SqlJitMode.JIT_MODE_ENABLED, AsyncJitFilteredRecordCursorFactory.class);
    }

    @Test
    public void testNonThreadSafeFilterFunctionUsesAsyncFilter() throws Exception {
        withPool((_, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE tab (s STRING, x DOUBLE)", sqlExecutionContext);
            execute(
                    compiler,
                    "INSERT INTO tab VALUES ('alpha', 1.0), ('', 2.0), (NULL, 3.0), ('beta', 4.0)",
                    sqlExecutionContext
            );

            final String sql = "SELECT * FROM tab WHERE length((s)::symbol) > 0";
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertAsyncFilter(factory);
            }

            assertQuery(sql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .returns("""
                            s\tx
                            alpha\t1.0
                            beta\t4.0
                            """);
        });
    }

    @Test
    public void testNonThreadSafePostJoinFilterUsesAsyncFilter() throws Exception {
        withPool((_, compiler, sqlExecutionContext) -> {
            execute(
                    compiler,
                    "CREATE TABLE t1 (s STRING, x DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    sqlExecutionContext
            );
            execute(
                    compiler,
                    "CREATE TABLE t2 (s STRING, y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    sqlExecutionContext
            );
            execute(
                    compiler,
                    """
                            INSERT INTO t1 VALUES
                                ('alpha', 1.0, '2024-01-01T00:00:00.000000Z'),
                                ('beta', 2.0, '2024-01-01T00:01:00.000000Z')
                            """,
                    sqlExecutionContext
            );
            execute(
                    compiler,
                    "INSERT INTO t2 VALUES ('other', 10.0, '2024-01-01T00:00:30.000000Z')",
                    sqlExecutionContext
            );

            final String ordinaryFilterSql = """
                    SELECT t1.s, t1.ts, sum(t2.y)
                    FROM t1
                    WINDOW JOIN t2 ON (0 = 1)
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    WHERE length(rnd_str('a', 'b')) > 0
                    """;
            final String runtimeConstantFilterSql = """
                    SELECT t1.s, t1.ts, sum(t2.y)
                    FROM t1
                    WINDOW JOIN t2 ON (0 = 1)
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    WHERE now() = now()
                    """;
            final String nonThreadSafeFilterSql = """
                    SELECT t1.s, t1.ts, sum(t2.y)
                    FROM t1
                    WINDOW JOIN t2 ON (0 = 1)
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    WHERE length((rnd_str('a', 'b'))::symbol) > 0
                    """;
            final String expected = """
                    s\tts\tsum
                    alpha\t2024-01-01T00:00:00.000000Z\tnull
                    beta\t2024-01-01T00:01:00.000000Z\tnull
                    """;

            try (RecordCursorFactory factory = compiler.compile(ordinaryFilterSql, sqlExecutionContext).getRecordCursorFactory()) {
                assertAsyncFilter(factory);
            }
            assertQuery(ordinaryFilterSql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .timestamp("ts")
                    .returns(expected);

            try (RecordCursorFactory factory = compiler.compile(runtimeConstantFilterSql, sqlExecutionContext).getRecordCursorFactory()) {
                Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                Assert.assertFalse(containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class));
            }
            assertQuery(runtimeConstantFilterSql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);

            try (RecordCursorFactory factory = compiler.compile(nonThreadSafeFilterSql, sqlExecutionContext).getRecordCursorFactory()) {
                assertAsyncFilter(factory);
            }
            assertQuery(nonThreadSafeFilterSql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .timestamp("ts")
                    .returns(expected);
        });
    }

    @Test
    public void testPageFrameSequenceJit() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());
        testPageFrameSequence(SqlJitMode.JIT_MODE_ENABLED, AsyncJitFilteredRecordCursorFactory.class);
    }

    @Test
    public void testPageFrameSequenceNonJit() throws Exception {
        testPageFrameSequence(SqlJitMode.JIT_MODE_DISABLED, AsyncFilteredRecordCursorFactory.class);
    }

    @Test
    public void testParallelFilterFunctionKeepsAsyncFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s STRING, x DOUBLE)");
            try (RecordCursorFactory factory = select("SELECT * FROM tab WHERE atan2(x, x) > -10")) {
                Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                Assert.assertTrue(
                        containsFactory(factory, AsyncFilteredRecordCursorFactory.class)
                                || containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class)
                );
            }
        });
    }

    @Test
    public void testBatchedLimitDispatch() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
        // Cases 2, 5 and 8 count the dispatched tasks against this queue. Cairo clears setUpStatic()'s properties
        // after the first test method, so set it again.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, QUEUE_CAPACITY);

        final AtomicLong minSeenX = new AtomicLong(Long.MAX_VALUE);
        final AtomicLong maxSeenX = new AtomicLong(Long.MIN_VALUE);
        final AtomicLong matchThresholdMin = new AtomicLong(1);
        final AtomicLong matchThresholdMax = new AtomicLong(Long.MAX_VALUE);

        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                final long x = rec.getLong(0);
                minSeenX.accumulateAndGet(x, Math::min);
                maxSeenX.accumulateAndGet(x, Math::max);
                return x >= matchThresholdMin.get() && x <= matchThresholdMax.get();
            }
        });

        try {
            assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                engine.execute("DROP TABLE IF EXISTS x", context);
                engine.execute(
                        "CREATE TABLE x AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts)",
                        context
                );

                final StringSink actual = new StringSink();

                // 1. LIMIT 5 satisfied in frame 0: batch 1 dispatches only frame 0 (rows 1..10),
                //    and toTop() resets batching so re-execution also dispatches only frame 0.
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 5",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                    for (int pass = 0; pass < 2; pass++) {
                        maxSeenX.set(Long.MIN_VALUE);
                        if (pass > 0) {
                            cursor.toTop();
                        }
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        Assert.assertEquals("x\n1\n2\n3\n4\n5\n", actual.toString());
                        Assert.assertTrue("pass " + pass + " dispatched past frame 0: maxX=" + maxSeenX.get(), maxSeenX.get() <= 10);
                    }
                }

                // 2. Frames 0 and 1 match 0 rows, frame 2 matches: frame 0 goes alone, and since it matches nothing,
                //    the window widens to the dispatch limit at task 1. The 4-slot queue bounds it to tasks 0..4 there
                //    and to tasks 0..5 at task 2; tasks 4 and 5 reuse the queue slots of tasks 0 and 1, see
                //    assertDispatchedTaskCount().
                matchThresholdMin.set(21);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 5",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n21\n22\n23\n24\n25\n", actual.toString());
                    assertDispatchedTaskCount(factory, 4, 6);
                }

                // 3. Frames 0..16 match 0 rows: after frame 0 the window widens to the dispatch limit and slides.
                matchThresholdMin.set(171);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 5",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n171\n172\n173\n174\n175\n", actual.toString());
                }

                // 4. Large LIMIT (50 rows = 5 frames): minTasksNeeded dispatches 5 frames immediately
                //    without dispatching frame 5+ (maxX <= 50).
                matchThresholdMin.set(1);
                maxSeenX.set(Long.MIN_VALUE);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 50",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                        Assert.assertEquals(count, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(50, count);
                    Assert.assertTrue("dispatched past frame 4: maxX=" + maxSeenX.get(), maxSeenX.get() <= 50);
                }

                // 4b. Very large LIMIT exceeding dispatchLimit (200 rows = 20 frames > 16) and exceeding table size (500 rows)
                //     on both the 30-frame table and a small 3-frame table (where taskCount < dispatchLimit).
                for (int limit : new int[]{200, 500}) {
                    final int expectedRows = Math.min(limit, 300);
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT x FROM x WHERE test_latched_counter() LIMIT " + limit,
                            context
                    ).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                            Assert.assertEquals(count, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(expectedRows, count);
                    }
                }
                engine.execute("DROP TABLE IF EXISTS x_small", context);
                engine.execute(
                        "CREATE TABLE x_small AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(25)) TIMESTAMP(ts)",
                        context
                );
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x_small WHERE test_latched_counter() LIMIT 500",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                        Assert.assertEquals(count, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(25, count);
                }

                // 5. LIMIT lo, hi stays above the filter (Limit left: 2 right: 7), so the filter dispatches as a scan
                //    without LIMIT: frames 0..3 take the 4 free queue slots. Frame 0 meets the LIMIT, so the owner never
                //    asks for another task, and no frame past them is filtered. Also check negative and Long.MAX_VALUE
                //    bounds.
                maxSeenX.set(Long.MIN_VALUE);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 2, 7",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n3\n4\n5\n6\n7\n", actual.toString());
                    assertDispatchedTaskCount(factory, QUEUE_CAPACITY, QUEUE_CAPACITY);
                }
                Assert.assertTrue("LIMIT 2, 7 filtered past frame 3: maxX=" + maxSeenX.get(), maxSeenX.get() <= 40);

                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT -5, -2",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n296\n297\n298\n", actual.toString());
                }

                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 297, -1",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n298\n299\n", actual.toString());
                }

                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT 298, 9223372036854775807",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n299\n300\n", actual.toString());
                }

                // 6. A LIMIT under a projection is pushed into the filter (VirtualRecord over Async Filter limit: 5):
                //    batch 1 dispatches only frame 0.
                maxSeenX.set(Long.MIN_VALUE);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x + 1 y FROM x WHERE test_latched_counter() LIMIT 5",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("y\n2\n3\n4\n5\n6\n", actual.toString());
                    Assert.assertTrue("LIMIT 5 under a projection dispatched past frame 0: maxX=" + maxSeenX.get(), maxSeenX.get() <= 10);
                }

                // 7. Negative LIMIT -5 (AsyncFilteredNegativeLimitRecordCursor): backward scan starts at last frame (291..300)
                //    and dispatches only 1 frame (minX >= 291).
                minSeenX.set(Long.MAX_VALUE);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT -5",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n296\n297\n298\n299\n300\n", actual.toString());
                    Assert.assertTrue("LIMIT -5 dispatched more than 1 frame: minX=" + minSeenX.get(), minSeenX.get() >= 291);
                }

                // 8. Negative LIMIT -5 where last 2 frames have 0 matches: the last frame goes alone, and since it
                //    matches nothing, the window widens to the dispatch limit, bounded by the 4-slot queue as in case 2.
                //    Frame 2 of the backward scan meets the LIMIT, and nothing is dispatched after it.
                matchThresholdMax.set(280);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT -5",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    actual.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    Assert.assertEquals("x\n276\n277\n278\n279\n280\n", actual.toString());
                    assertDispatchedTaskCount(factory, 4, 6);
                }

                // 9. Large negative LIMIT -200 (ramps past dispatchLimit=16 into steady state).
                matchThresholdMax.set(Long.MAX_VALUE);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x FROM x WHERE test_latched_counter() LIMIT -200",
                        context
                ).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        Assert.assertEquals(101 + count, cursor.getRecord().getLong(0));
                        count++;
                    }
                    Assert.assertEquals(200, count);
                }
            }, configuration, LOG));
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    @Test
    public void testPerFrameErrorPastLimitDoesNotFailQuery() throws Exception {
        // A per-frame non-critical error in a prefetched later frame (frame 2) must not fail an Async Filter LIMIT
        // satisfied by frame 0, even when frame 2 fails before the owner collects frame 0. When a larger LIMIT
        // reaches frame 1 (failing after frame 2), the query deterministically reports frame 1's error.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, Integer.MAX_VALUE);

        final String expectedLimit5 = """
                x
                11
                12
                13
                14
                15
                """;
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            final AtomicBoolean isFrame2Failing = new AtomicBoolean();
            final AtomicBoolean isFrame1Failing = new AtomicBoolean();
            final AtomicBoolean isFrame2Failed = new AtomicBoolean();
            final AtomicBoolean isFrame1Failed = new AtomicBoolean();
            final AtomicBoolean isSkipFrame0 = new AtomicBoolean();
            PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
                if (taskIndex == 2) {
                    isFrame2Failed.set(true);
                } else if (taskIndex == 1) {
                    isFrame1Failed.set(true);
                }
            });
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                // In query 1, frame 0 matches nothing, so at task 1 the window widens to the dispatch limit and
                // covers frame 2; wait on task 1 until prefetched frame 2 fails. In query 2 (LIMIT 25), batch 1
                // dispatches frames 0, 1, 2 together; wait on task 0 until both fail.
                if (isSkipFrame0.get() ? taskIndex == 1 : taskIndex == 0) {
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                    while (isFrame2Failing.get() && !isFrame2Failed.get()) {
                        if (System.nanoTime() > deadline) {
                            throw new AssertionError(mode + ": frame 2 did not fail");
                        }
                        Os.pause();
                    }
                    while (isFrame1Failing.get() && !isFrame1Failed.get()) {
                        if (System.nanoTime() > deadline) {
                            throw new AssertionError(mode + ": frame 1 did not fail");
                        }
                        Os.pause();
                    }
                }
            });
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    final long x = rec.getLong(0);
                    if (isSkipFrame0.get() && x <= 10) {
                        return false;
                    }
                    if (isFrame2Failing.get() && x == 21) {
                        throw CairoException.nonCritical().put("frame 2 failed");
                    }
                    if (isFrame1Failing.get() && x == 11) {
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                        while (!isFrame2Failed.get()) {
                            if (System.nanoTime() > deadline) {
                                throw new AssertionError(mode + ": frame 2 did not fail before frame 1");
                            }
                            Os.pause();
                        }
                        throw CairoException.nonCritical().put("frame 1 failed");
                    }
                    return true;
                }
            });
            try {
                assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4, mode), (engine, compiler, context) -> {
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute("DROP TABLE IF EXISTS x", context);
                    engine.execute("CREATE TABLE x AS (SELECT x FROM long_sequence(60))", context);

                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM x WHERE test_latched_counter() LIMIT 5",
                            context
                    ).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                        isSkipFrame0.set(true);
                        isFrame2Failing.set(true);
                        try {
                            for (int i = 0; i < 4; i++) {
                                isFrame2Failed.set(false);
                                if (i > 0) {
                                    cursor.toTop();
                                }
                                actual.clear();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                Assert.assertEquals(mode + " pass " + i, expectedLimit5, actual.toString());
                                Assert.assertTrue(mode + " pass " + i + ": frame 2 did not fail", isFrame2Failed.get());
                            }
                        } finally {
                            isFrame2Failing.set(false);
                            isSkipFrame0.set(false);
                        }
                    }

                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM x WHERE test_latched_counter() LIMIT 25",
                            context
                    ).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                        isFrame2Failed.set(false);
                        isFrame1Failed.set(false);
                        isFrame2Failing.set(true);
                        isFrame1Failing.set(true);
                        try {
                            actual.clear();
                            CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                            Assert.fail(mode + ": expected frame 1 error");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "frame 1 failed");
                        } finally {
                            isFrame2Failing.set(false);
                            isFrame1Failing.set(false);
                        }
                    }
                }, configuration, LOG));
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                PageFrameSequence.setReducedCheckHookForTesting(null);
                PageFrameSequence.setPerFrameErrorHookForTesting(null);
            }
        }
    }

    @Test
    public void testPositiveLimit() throws Exception {
        final SqlExecutionCircuitBreakerConfiguration configuration = engine.getConfiguration().getCircuitBreakerConfiguration();
        try (SqlExecutionCircuitBreakerWrapper wrapper = new SqlExecutionCircuitBreakerWrapper(engine, configuration)) {
            wrapper.init(new AtomicBooleanCircuitBreaker(engine));
            withPool(
                    (_, compiler, sqlExecutionContext) -> {
                        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                        execute(
                                compiler,
                                "create table x as (select rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(2000000)) timestamp(t) partition by hour",
                                sqlExecutionContext
                        );
                        final String sql = "x where a > 0.345747032 and a < 0.34575 limit 5";
                        try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                            Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                        }

                        assertQuery(sql)
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .timestamp("t")
                                .returns("""
                                        a\tt
                                        0.34574819315105954\t1970-01-01T15:03:20.500000Z
                                        0.34574734261660356\t1970-01-02T02:14:37.600000Z
                                        0.34574784156471083\t1970-01-02T08:17:06.600000Z
                                        0.34574958643398823\t1970-01-02T20:31:57.900000Z
                                        """);
                    }, wrapper
            );
        }
    }

    @Test
    public void testPositiveLimitGroupBy() throws Exception {
        final SqlExecutionCircuitBreakerConfiguration configuration = engine.getConfiguration().getCircuitBreakerConfiguration();
        try (SqlExecutionCircuitBreakerWrapper wrapper = new SqlExecutionCircuitBreakerWrapper(engine, configuration)) {
            wrapper.init(new NetworkSqlExecutionCircuitBreaker(engine, configuration));
            withPool(
                    (_, compiler, sqlExecutionContext) -> {
                        execute(
                                compiler,
                                "create table x as (select rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(2000000)) timestamp(t) partition by hour",
                                sqlExecutionContext
                        );
                        final String sql = "select sum(a) from (x where a > 0.345747032 and a < 0.34575 limit 5)";

                        assertQuery(sql)
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .noRandomAccess()
                                .expectSize()
                                .returns("""
                                        sum
                                        1.382992963766362
                                        """);
                    }, wrapper
            );
        }
    }

    @Test
    public void testPostJoinFactoryConstructorFailureClosesWorkerFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            TestThrowingFilterFunctionFactory.reset(-1);
            final RuntimeException sentinel = new RuntimeException("async filter constructor");
            try {
                AsyncFilteredRecordCursorFactory.setConstructorFailureHookForTesting(() -> {
                    throw sentinel;
                });
                try (
                        SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 4);
                        RecordCursorFactory ignored = engine.select(
                                """
                                        SELECT t1.x, t1.ts, sum(t2.y)
                                        FROM t1
                                        WINDOW JOIN t2 ON (0 = 1)
                                        RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                                        WHERE test_throwing_filter()
                                        """,
                                context
                        )
                ) {
                    Assert.fail("expected async filter constructor failure");
                } catch (RuntimeException e) {
                    Assert.assertSame(sentinel, e);
                }
                Assert.assertEquals(5, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                Assert.assertEquals(5, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            } finally {
                AsyncFilteredRecordCursorFactory.setConstructorFailureHookForTesting(null);
                TestThrowingFilterFunctionFactory.reset(-1);
            }
        });
    }

    @Test
    public void testPostJoinFilterCompileFailureClosesOwnerFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            TestThrowingFilterFunctionFactory.reset(3);
            try {
                try (
                        SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 4);
                        RecordCursorFactory ignored = engine.select(
                                """
                                        SELECT t1.x, t1.ts, sum(t2.y)
                                        FROM t1
                                        WINDOW JOIN t2 ON (0 = 1)
                                        RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                                        WHERE test_throwing_filter()
                                        """,
                                context
                        )
                ) {
                    Assert.fail("expected SqlException from test_throwing_filter");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "configured to throw on call 3");
                }
                Assert.assertEquals(3, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                Assert.assertEquals(2, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            } finally {
                TestThrowingFilterFunctionFactory.reset(-1);
            }
        });
    }

    @Test
    public void testPreTouchEnabled() throws Exception {
        withPool(
                (_, _, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

                    execute("create table x as (select rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(100000)) timestamp(t) partition by hour", sqlExecutionContext);
                    final String sql = "select /*+ ENABLE_PRE_TOUCH(x) */ 'foobar' as c1, t as c2, a as c3, sqrt(a) as c4 from x where a > 0.345747032 and a < 0.34585 limit 5";
                    assertQuery(sql)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("c2")
                            .returns("""
                                    c1\tc2\tc3\tc4
                                    foobar\t1970-01-01T00:29:28.300000Z\t0.3458428093770707\t0.5880840155769163
                                    foobar\t1970-01-01T00:34:42.600000Z\t0.3457731257014821\t0.5880247662313911
                                    foobar\t1970-01-01T00:42:39.700000Z\t0.3457641654104435\t0.5880171472078374
                                    foobar\t1970-01-01T00:52:14.800000Z\t0.345765350101064\t0.5880181545675813
                                    foobar\t1970-01-01T00:58:31.000000Z\t0.34580598176419974\t0.5880527032198728
                                    """);
                }, new NetworkSqlExecutionCircuitBreaker(engine, engine.getConfiguration().getCircuitBreakerConfiguration())
        );
    }

    @Test
    public void testSymbolEqualsBindVariableFilter() throws Exception {
        testSymbolEqualsBindVariableFilter(SqlJitMode.JIT_MODE_DISABLED, AsyncFilteredRecordCursorFactory.class);
    }

    @Test
    public void testSymbolEqualsBindVariableFilterJit() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());
        testSymbolEqualsBindVariableFilter(SqlJitMode.JIT_MODE_ENABLED, AsyncJitFilteredRecordCursorFactory.class);
    }

    @Test
    public void testSymbolRegexBindVariableFilter() throws Exception {
        withPool(
                (_, compiler, sqlExecutionContext) -> {
                    // JIT compiler doesn't support ~ operator for symbols.
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    execute(
                            compiler,
                            "create table x as (select rnd_symbol('A','B','C') s, timestamp_sequence(20000000, 100000) t from long_sequence(500000)) timestamp(t) partition by hour",
                            sqlExecutionContext
                    );

                    final String sql = "select * from x where s ~ $1 limit 10";
                    try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                        Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                    }

                    bindVariableService.clear();
                    bindVariableService.setStr(0, "C");

                    assertQuery(sql)
                            .noLeakCheck()
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .timestamp("t")
                            .returns("""
                                    s\tt
                                    C\t1970-01-01T00:00:20.300000Z
                                    C\t1970-01-01T00:00:20.400000Z
                                    C\t1970-01-01T00:00:20.500000Z
                                    C\t1970-01-01T00:00:20.600000Z
                                    C\t1970-01-01T00:00:21.100000Z
                                    C\t1970-01-01T00:00:22.300000Z
                                    C\t1970-01-01T00:00:22.600000Z
                                    C\t1970-01-01T00:00:23.000000Z
                                    C\t1970-01-01T00:00:23.200000Z
                                    C\t1970-01-01T00:00:23.300000Z
                                    """);

                    resetTaskCapacities();
                }, new NetworkSqlExecutionCircuitBreaker(engine, engine.getConfiguration().getCircuitBreakerConfiguration())
        );
    }

    private static void assertAsyncFilter(RecordCursorFactory factory) {
        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
        Assert.assertFalse(containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class));
    }

    private static void assertCalculateSizeCancelled(SqlExecutionContext context, String query, Class<?> factoryClass) throws Exception {
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertTrue(containsFactory(factory, factoryClass));
            try {
                cursor.calculateSize(context.getCircuitBreaker(), new RecordCursor.Counter());
                Assert.fail("a cancelled frame must not count as an empty one [query=" + query + ']');
            } catch (CairoException e) {
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
            }
        }
    }

    // Asserts the tasks that the Async Filter in the tree dispatched. The scan may dispatch up to max tasks, and it
    // surely dispatches the first QUEUE_CAPACITY ones, whose queue slots earlier scans have freed. A later task takes
    // the slot of the task QUEUE_CAPACITY before it, which its reducer frees only after it marks the task reduced, so
    // the owner can collect that task and move on before the slot is back.
    private static void assertDispatchedTaskCount(RecordCursorFactory factory, int min, int max) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncFilteredRecordCursorFactory asyncFilter) {
                final int dispatched = asyncFilter.getDispatchedTaskCount();
                Assert.assertTrue(
                        "dispatched " + dispatched + " tasks, expected " + min + ".." + max,
                        dispatched >= min && dispatched <= max
                );
                return;
            }
        }
        Assert.fail("no Async Filter in the factory tree");
    }

    // Waits until the condition holds, for up to 60 s. Returns false on a timeout, which a reducer or a hook records
    // for the test to assert rather than throw where it waits.
    private static boolean awaitUntil(BooleanSupplier condition) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Os.pause();
        }
        return true;
    }

    private static boolean containsFactory(RecordCursorFactory factory, Class<?> factoryClass) {
        while (factory != null) {
            if (factoryClass.isInstance(factory)) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    // Table x = 1..rowCount, one row a second, so that frames of 10 rows hold x = 10k + 1..10k + 10.
    private static void createEarlyCloseTable(CairoEngine engine, SqlExecutionContext context, String table, int rowCount) throws SqlException {
        engine.execute("DROP TABLE IF EXISTS " + table, context);
        engine.execute(
                "CREATE TABLE " + table + " AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts)",
                context
        );
    }

    private static AsyncFilteredRecordCursorFactory findAsyncFilter(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncFilteredRecordCursorFactory asyncFilter) {
                return asyncFilter;
            }
        }
        throw new AssertionError("no Async Filter in the factory tree");
    }

    private static Class<?> getClass(SqlExecutionCircuitBreaker circuitBreaker) {
        if (circuitBreaker instanceof SqlExecutionCircuitBreakerWrapper) {
            return getClass(((SqlExecutionCircuitBreakerWrapper) circuitBreaker).getDelegate());
        }
        return circuitBreaker.getClass();
    }

    // Prints the column name and up to rowsToRead values of the first column, a LONG, all of them when rowsToRead is
    // negative.
    private static void printFirstColumn(RecordCursor cursor, RecordMetadata metadata, int rowsToRead, StringSink sink) {
        sink.put(metadata.getColumnName(0)).put('\n');
        final Record record = cursor.getRecord();
        for (int i = 0; (rowsToRead < 0 || i < rowsToRead) && cursor.hasNext(); i++) {
            sink.put(record.getLong(0)).put('\n');
        }
    }

    private static String rangeRows(long from, long to) {
        final StringSink rows = new StringSink();
        rows.put("x\n");
        for (long x = from; x <= to; x++) {
            rows.put(x).put('\n');
        }
        return rows.toString();
    }

    // Opens a cursor of the factory, reads up to rowsToRead rows, all of them when rowsToRead is negative, and closes
    // it. Asserts the rows and, unless expectedDispatchedTaskCount is -1, the tasks that the scan dispatched before
    // close(). Returns the rows that the filter evaluated by the time close() returned.
    private static int readAndClose(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            int rowsToRead,
            String expectedRows,
            int expectedDispatchedTaskCount
    ) throws SqlException {
        final AsyncFilteredRecordCursorFactory asyncFilter = findAsyncFilter(factory);
        final int filterCallCount = TestLatchedCounterFunctionFactory.getCount();
        final StringSink actual = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            printFirstColumn(cursor, factory.getMetadata(), rowsToRead, actual);
            if (expectedDispatchedTaskCount > -1) {
                Assert.assertEquals("dispatched tasks", expectedDispatchedTaskCount, asyncFilter.getDispatchedTaskCount());
            }
        }
        TestUtils.assertEquals(expectedRows, actual);
        return TestLatchedCounterFunctionFactory.getCount() - filterCallCount;
    }

    // Frames of 10 rows over one shard of the reduce queue.
    private static void setEarlyCloseProperties(int queueCapacity) {
        setProperty(CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, queueCapacity);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
    }

    private void resetTaskCapacities() {
        // Tests that involve LIMIT clause may lead to only a fraction of the page frames being
        // reduced and/or collected before the factory gets closed. When that happens, row id and
        // column lists' capacities in the reduce queue's tasks don't get reset to initial values,
        // so the memory leak check fails. As a workaround, we clean up the memory manually.
        final long maxPageFrameRows = configuration.getPageFrameReduceRowIdListCapacity();
        final RingQueue<PageFrameReduceTask> tasks = engine.getMessageBus().getPageFrameReduceQueue(0);
        for (int i = 0; i < tasks.getCycle(); i++) {
            PageFrameReduceTask task = tasks.get(i);
            Assert.assertTrue("Row id list capacity exceeds max page frame rows", task.getFilteredRows().getCapacity() <= maxPageFrameRows);
            task.clear();
        }
    }

    private void testDeferredSymbolInFilter0(SqlExecutionContext sqlExecutionContext) throws Exception {
        // JIT compiler doesn't support IN operator for symbols.
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        // The same compiled factory is asserted before and after the insert: withBaseFactoryClass pins
        // the async execution path, mutateWith adds the deferred 'C'/'D' symbols, and returns(before,
        // after) verifies the factory's symbol tables refresh on re-execution.
        assertQuery("select * from x where s in ('C','D') limit 10")
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .ddl("create table x as (select rnd_symbol('A','B') s, timestamp_sequence(20000000, 100000) t from long_sequence(500000)) timestamp(t) partition by hour")
                .timestamp("t")
                .withBaseFactoryClass(AsyncFilteredRecordCursorFactory.class)
                .mutateWith("insert into x select rnd_symbol('C','D') s, timestamp_sequence(1000000000, 100000) from long_sequence(100)")
                .returns(
                        "s\tt\n",
                        """
                                s\tt
                                C\t1970-01-01T00:16:40.000000Z
                                C\t1970-01-01T00:16:40.100000Z
                                D\t1970-01-01T00:16:40.200000Z
                                C\t1970-01-01T00:16:40.300000Z
                                D\t1970-01-01T00:16:40.400000Z
                                C\t1970-01-01T00:16:40.500000Z
                                D\t1970-01-01T00:16:40.600000Z
                                D\t1970-01-01T00:16:40.700000Z
                                C\t1970-01-01T00:16:40.800000Z
                                D\t1970-01-01T00:16:40.900000Z
                                """
                );
        resetTaskCapacities();
    }

    private void testFaultToleranceBrokenConnection(String limitClause) throws Exception {
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                throw CairoException.queryDisconnected(-1);
            }
        });
        try {
            withPool0(
                    (_, compiler, sqlExecutionContext) -> {
                        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                        execute(
                                compiler,
                                "CREATE TABLE x AS (SELECT x FROM long_sequence(4))",
                                sqlExecutionContext
                        );
                        try (
                                RecordCursorFactory factory = compiler.compile(
                                        "SELECT * FROM x WHERE test_latched_counter()" + limitClause,
                                        sqlExecutionContext
                                ).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                            cursor.hasNext();
                            Assert.fail("expected a broken-connection interruption");
                        } catch (CairoException e) {
                            Assert.assertEquals(
                                    SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                                    e.getInterruptionReason()
                            );
                            TestUtils.assertContains(e.getFlyweightMessage(), "remote disconnected, query aborted");
                        }
                    },
                    4,
                    4
            );
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private void testFullQueue(String query) throws Exception {
        final int pageFrameRows = 100;
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, pageFrameRows);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, pageFrameRows);
        Assert.assertEquals(pageFrameRows, configuration.getSqlPageFrameMaxRows());
        Assert.assertEquals(Numbers.ceilPow2(pageFrameRows), configuration.getPageFrameReduceQueueCapacity());

        withPool((_, compiler, sqlExecutionContext) -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            execute(
                    compiler,
                    "create table x as (" +
                            "  select rnd_double() a," +
                            "  timestamp_sequence(0, 100000) t from long_sequence(" + (10 * pageFrameRows * QUEUE_CAPACITY) + ")" +
                            ") timestamp(t) partition by hour",
                    sqlExecutionContext
            );

            try (
                    RecordCursorFactory f1 = (compiler.compile(query, sqlExecutionContext).getRecordCursorFactory());
                    RecordCursorFactory f2 = (compiler.compile(query, sqlExecutionContext).getRecordCursorFactory())
            ) {
                Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f1.getBaseFactory().getClass());
                Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f2.getBaseFactory().getClass());

                try (
                        RecordCursor c1 = f1.getCursor(sqlExecutionContext);
                        RecordCursor c2 = f2.getCursor(sqlExecutionContext)
                ) {
                    StringSink sink1 = new StringSink();
                    StringSink sink2 = new StringSink();

                    Record r1 = c1.getRecord();
                    Record r2 = c2.getRecord();

                    // We expect both cursors to be able to make progress even though only one of them
                    // occupies the reduce queue most of the time. The second one should be using a local task.
                    while (c1.hasNext()) {
                        TestUtils.println(r1, f1.getMetadata(), sink1);
                        if (c2.hasNext()) {
                            TestUtils.println(r2, f2.getMetadata(), sink2);
                        }
                    }

                    Assert.assertFalse(c1.hasNext());
                    Assert.assertFalse(c2.hasNext());

                    TestUtils.assertEquals(sink1, sink2);
                }
            }

            resetTaskCapacities();
        });
    }

    private void testNoLimit(boolean parallelFilterEnabled, int jitMode, Class<?> expectedFactoryClass) throws Exception {
        sqlExecutionContext.setParallelFilterEnabled(parallelFilterEnabled);
        try {
            withPool(
                    (_, compiler, sqlExecutionContext) -> {
                        sqlExecutionContext.setJitMode(jitMode);
                        execute(
                                compiler,
                                "create table x as (select x, rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(2000000)) timestamp(t) partition by hour",
                                sqlExecutionContext
                        );
                        final String sql = "x where a > 0.345747032 and a < 0.34575";
                        try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                            Assert.assertEquals(expectedFactoryClass, f.getBaseFactory().getClass());
                        }

                        assertQuery(sql)
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .timestamp("t")
                                .returns("""
                                        x\ta\tt
                                        541806\t0.34574819315105954\t1970-01-01T15:03:20.500000Z
                                        944577\t0.34574734261660356\t1970-01-02T02:14:37.600000Z
                                        1162067\t0.34574784156471083\t1970-01-02T08:17:06.600000Z
                                        1602980\t0.34574958643398823\t1970-01-02T20:31:57.900000Z
                                        """);
                    }, new NetworkSqlExecutionCircuitBreaker(engine, engine.getConfiguration().getCircuitBreakerConfiguration())
            );
        } finally {
            sqlExecutionContext.setParallelFilterEnabled(true);
        }
    }

    private void testPageFrameSequence(int jitMode, Class<?> expectedFactoryClass) throws Exception {
        withPool((_, compiler, sqlExecutionContext) -> {
            sqlExecutionContext.setJitMode(jitMode);

            execute(
                    compiler,
                    "create table x as (select rnd_double() a, timestamp_sequence(20000000, 100000) t from long_sequence(2000000)) timestamp(t) partition by hour",
                    sqlExecutionContext
            );
            try (RecordCursorFactory f = (compiler.compile("x where a > 0.34", sqlExecutionContext).getRecordCursorFactory())) {

                Assert.assertEquals(expectedFactoryClass, f.getBaseFactory().getClass());
                SCSequence subSeq = new SCSequence();
                PageFrameSequence<?> frameSequence = f.execute(sqlExecutionContext, subSeq, ORDER_ANY);

                int frameCount = 0;
                while (frameCount < frameSequence.getFrameCount()) {
                    long cursor = frameSequence.next();
                    if (cursor < 0) {
                        continue;
                    }
                    PageFrameReduceTask task = frameSequence.getTask(cursor);
                    PageFrameSequence<?> taskSequence = task.getFrameSequence();
                    Assert.assertEquals(frameSequence, taskSequence);
                    frameCount++;
                    frameSequence.collect(cursor, false);
                }
                frameSequence.await();
                Misc.freeIfCloseable(frameSequence.getSymbolTableSource());
                frameSequence.reset();
            }
        });
    }

    private void testSymbolEqualsBindVariableFilter(int jitMode, Class<?> expectedFactoryClass) throws Exception {
        withPool((_, compiler, sqlExecutionContext) -> {
            sqlExecutionContext.setJitMode(jitMode);
            execute(
                    compiler,
                    "create table x as (select rnd_symbol('A','B','C') s, timestamp_sequence(20000000, 100000) t from long_sequence(500000)) timestamp(t) partition by hour",
                    sqlExecutionContext
            );

            final String sql = "select * from x where s = $1 limit 10";
            try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                Assert.assertEquals(expectedFactoryClass, f.getBaseFactory().getClass());
            }

            bindVariableService.clear();
            bindVariableService.setStr(0, "C");

            assertQuery(sql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .timestamp("t")
                    .returns("""
                            s\tt
                            C\t1970-01-01T00:00:20.300000Z
                            C\t1970-01-01T00:00:20.400000Z
                            C\t1970-01-01T00:00:20.500000Z
                            C\t1970-01-01T00:00:20.600000Z
                            C\t1970-01-01T00:00:21.100000Z
                            C\t1970-01-01T00:00:22.300000Z
                            C\t1970-01-01T00:00:22.600000Z
                            C\t1970-01-01T00:00:23.000000Z
                            C\t1970-01-01T00:00:23.200000Z
                            C\t1970-01-01T00:00:23.300000Z
                            """);

            resetTaskCapacities();
        });
    }

    private void withDoublePool(CustomisableRunnable runnable) throws Exception {
        final int sharedPoolWorkerCount = 1;
        final int stealingPoolWorkerCount = 4;
        final AtomicInteger errorCounter = new AtomicInteger();
        final Rnd rnd = new Rnd();

        assertMemoryLeak(() -> {
            final WorkerPool sharedPool = new TestWorkerPool("pool0", sharedPoolWorkerCount, Metrics.DISABLED, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.setupWorkerPool(sharedPool, engine);
            sharedPool.start();

            try (final WorkerPool stealingPool = new TestWorkerPool("pool1", stealingPoolWorkerCount, Metrics.DISABLED)) {

                SOCountDownLatch doneLatch = new SOCountDownLatch(1);

                stealingPool.assign(new SynchronizedJob() {
                    boolean run = true;

                    @Override
                    protected boolean runSerially() {
                        if (run) {
                            try {
                                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                                    runnable.run(
                                            engine, compiler, new DelegatingSqlExecutionContext() {
                                                @Override
                                                public Rnd getRandom() {
                                                    return rnd;
                                                }

                                                @Override
                                                public int getSharedQueryWorkerCount() {
                                                    return sharedPoolWorkerCount;
                                                }
                                            }
                                    );
                                }
                            } catch (Throwable e) {
                                e.printStackTrace(System.out);
                                errorCounter.incrementAndGet();
                            } finally {
                                doneLatch.countDown();
                                run = false;
                            }
                            return true;
                        }
                        return false;
                    }
                });

                stealingPool.start();

                try {
                    doneLatch.await();
                    Assert.assertEquals(0, errorCounter.get());
                } finally {
                    sharedPool.halt();
                }
            }
        });
    }

    private void withPool(CustomisableRunnable runnable) throws Exception {
        withPool(runnable, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    private void withPool(CustomisableRunnable runnable, SqlExecutionCircuitBreaker circuitBreaker) throws Exception {
        int workerCount = 4;
        withPool0(runnable, workerCount, workerCount, circuitBreaker);
    }

    private void withPool0(CustomisableRunnable runnable, int workerCount, int sharedQueryWorkerCount) throws Exception {
        withPool0(runnable, workerCount, sharedQueryWorkerCount, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    private void withPool0(CustomisableRunnable runnable, int workerCount, int sharedQueryWorkerCount, SqlExecutionCircuitBreaker circuitBreaker) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.setupWorkerPool(pool, engine);
            final ObjList<PageFrameReduceJob> pageFrameReduceJobs = pool.getPageFrameReduceJobs();
            pool.start();

            try {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    runnable.run(
                            engine, compiler, new DelegatingSqlExecutionContext() {
                                @Override
                                public @NotNull SqlExecutionCircuitBreaker getCircuitBreaker() {
                                    return circuitBreaker;
                                }

                                @Override
                                public int getSharedQueryWorkerCount() {
                                    return sharedQueryWorkerCount;
                                }
                            }
                    );
                }

                for (int i = 0, n = pageFrameReduceJobs.size(); i < n; i++) {
                    final PageFrameReduceJob job = pageFrameReduceJobs.getQuick(i);
                    // if the job was never used the circuit breaker is null,
                    // if the job was used the type of the circuit breaker has to match with the one from SqlExecutionContext
                    assert job.getCircuitBreaker() == null || getClass(job.getCircuitBreaker()) == getClass(circuitBreaker);
                }
            } catch (Throwable e) {
                e.printStackTrace(System.out);
                throw e;
            } finally {
                pool.halt();
            }
        });
    }

    private static abstract class DelegatingSqlExecutionContext implements SqlExecutionContext {

        @Override
        public boolean allowNonDeterministicFunctions() {
            return sqlExecutionContext.allowNonDeterministicFunctions();
        }

        @Override
        public void changePageFrameSizes(int minRows, int maxRows) {
            sqlExecutionContext.changePageFrameSizes(minRows, maxRows);
        }

        @Override
        public void clearWindowContext() {
            sqlExecutionContext.clearWindowContext();
        }

        @Override
        public void configureWindowContext(
                @Nullable VirtualRecord partitionByRecord,
                @Nullable RecordSink partitionBySink,
                @Nullable ColumnTypes keyTypes,
                boolean isOrdered,
                int orderByDirection,
                int orderByPos,
                boolean baseSupportsRandomAccess,
                int framingMode,
                long rowsLo,
                char rowsLoUnit,
                int rowsLoExprPos,
                int rowsLoKindPos,
                long rowsHi,
                char rowsHiUnit,
                int rowsHiExprPos,
                int rowsHiKindPos,
                int exclusionKind,
                int exclusionKindPos,
                int timestampIndex,
                int timestampType,
                boolean ignoreNulls,
                int nullsDescPos
        ) throws SqlException {
            sqlExecutionContext.configureWindowContext(
                    partitionByRecord,
                    partitionBySink,
                    keyTypes,
                    isOrdered,
                    orderByDirection,
                    orderByPos,
                    baseSupportsRandomAccess,
                    framingMode,
                    rowsLo,
                    rowsLoUnit,
                    rowsLoExprPos,
                    rowsLoKindPos,
                    rowsHi,
                    rowsHiUnit,
                    rowsHiExprPos,
                    rowsHiKindPos,
                    exclusionKind,
                    exclusionKindPos,
                    timestampIndex,
                    timestampType,
                    ignoreNulls,
                    nullsDescPos
            );
        }

        @Override
        public BindVariableService getBindVariableService() {
            return sqlExecutionContext.getBindVariableService();
        }

        @Override
        public @NotNull CairoEngine getCairoEngine() {
            return sqlExecutionContext.getCairoEngine();
        }

        @Override
        public @NotNull SqlExecutionCircuitBreaker getCircuitBreaker() {
            return sqlExecutionContext.getCircuitBreaker();
        }

        @Override
        public boolean getCloneSymbolTables() {
            return sqlExecutionContext.getCloneSymbolTables();
        }

        @Override
        public Decimal128 getDecimal128() {
            return sqlExecutionContext.getDecimal128();
        }

        @Override
        public Decimal256 getDecimal256() {
            return sqlExecutionContext.getDecimal256();
        }

        @Override
        public Decimal64 getDecimal64() {
            return sqlExecutionContext.getDecimal64();
        }

        @Override
        public int getIntervalFunctionType() {
            return sqlExecutionContext.getIntervalFunctionType();
        }

        @Override
        public int getJitMode() {
            return sqlExecutionContext.getJitMode();
        }

        @Override
        public @Nullable MemoryTracker getMemoryTracker() {
            return sqlExecutionContext.getMemoryTracker();
        }

        @Override
        public long getMicrosecondTimestamp() {
            return sqlExecutionContext.getMicrosecondTimestamp();
        }

        @Override
        public long getNanosecondTimestamp() {
            return sqlExecutionContext.getNanosecondTimestamp();
        }

        @Override
        public long getNow(int timestampType) {
            return sqlExecutionContext.getNow(timestampType);
        }

        @Override
        public int getNowTimestampType() {
            return sqlExecutionContext.getNowTimestampType();
        }

        @Override
        public int getPageFrameMaxRows() {
            return sqlExecutionContext.getPageFrameMaxRows();
        }

        @Override
        public int getPageFrameMinRows() {
            return sqlExecutionContext.getPageFrameMinRows();
        }

        @Override
        public QueryFutureUpdateListener getQueryFutureUpdateListener() {
            return sqlExecutionContext.getQueryFutureUpdateListener();
        }

        @Override
        public Rnd getRandom() {
            return sqlExecutionContext.getRandom();
        }

        @Override
        public long getRequestFd() {
            return sqlExecutionContext.getRequestFd();
        }

        @Override
        public @NotNull SecurityContext getSecurityContext() {
            return sqlExecutionContext.getSecurityContext();
        }

        @Override
        public @NotNull SqlExecutionCircuitBreaker getSimpleCircuitBreaker() {
            return sqlExecutionContext.getSimpleCircuitBreaker();
        }

        @Override
        public WindowContext getWindowContext() {
            return sqlExecutionContext.getWindowContext();
        }

        @Override
        public int hasInterval() {
            return sqlExecutionContext.hasInterval();
        }

        @Override
        public void initNow() {
            sqlExecutionContext.initNow();
        }

        @Override
        public boolean isCacheHit() {
            return sqlExecutionContext.isCacheHit();
        }

        @Override
        public boolean isExpiryReadFilterEnabled() {
            return sqlExecutionContext.isExpiryReadFilterEnabled();
        }

        @Override
        public boolean isParallelFilterEnabled() {
            return sqlExecutionContext.isParallelFilterEnabled();
        }

        @Override
        public boolean isParallelGroupByEnabled() {
            return sqlExecutionContext.isParallelGroupByEnabled();
        }

        @Override
        public boolean isParallelHashJoinGroupByEnabled() {
            return sqlExecutionContext.isParallelHashJoinGroupByEnabled();
        }

        @Override
        public boolean isParallelHorizonJoinEnabled() {
            return sqlExecutionContext.isParallelHorizonJoinEnabled();
        }

        @Override
        public boolean isParallelReadParquetEnabled() {
            return sqlExecutionContext.isParallelReadParquetEnabled();
        }

        @Override
        public boolean isParallelTopKEnabled() {
            return sqlExecutionContext.isParallelTopKEnabled();
        }

        @Override
        public boolean isParallelWindowJoinEnabled() {
            return sqlExecutionContext.isParallelWindowJoinEnabled();
        }

        @Override
        public boolean isParquetRowGroupPruningEnabled() {
            return sqlExecutionContext.isParquetRowGroupPruningEnabled();
        }

        @Override
        public boolean isStreamGroupByEnabled() {
            return sqlExecutionContext.isStreamGroupByEnabled();
        }

        @Override
        public boolean isTimestampRequired() {
            return sqlExecutionContext.isTimestampRequired();
        }

        @Override
        public boolean isValidationOnly() {
            return sqlExecutionContext.isValidationOnly();
        }

        @Override
        public boolean isWalApplication() {
            return sqlExecutionContext.isWalApplication();
        }

        @Override
        public RuntimeIntrinsicIntervalModel peekIntervalModel() {
            return sqlExecutionContext.peekIntervalModel();
        }

        public void popHasInterval() {
            sqlExecutionContext.popHasInterval();
        }

        public void popIntervalModel() {
            sqlExecutionContext.popIntervalModel();
        }

        @Override
        public void popTimestampRequiredFlag() {
            sqlExecutionContext.popTimestampRequiredFlag();
        }

        @Override
        public void popWindowContext() {
            sqlExecutionContext.popWindowContext();
        }

        public void pushHasInterval(int hasInterval) {
            sqlExecutionContext.pushHasInterval(hasInterval);
        }

        public void pushIntervalModel(RuntimeIntrinsicIntervalModel intervalModel) {
            sqlExecutionContext.pushIntervalModel(intervalModel);
        }

        @Override
        public void pushTimestampRequiredFlag(boolean flag) {
            sqlExecutionContext.pushTimestampRequiredFlag(flag);
        }

        @Override
        public void pushWindowContext() {
            sqlExecutionContext.pushWindowContext();
        }

        @Override
        public void reset() {
            sqlExecutionContext.reset();
        }

        @Override
        public void restoreToDefaultPageFrameSizes() {
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
        }

        @Override
        public void setAllowNonDeterministicFunction(boolean value) {
            sqlExecutionContext.setAllowNonDeterministicFunction(value);
        }

        @Override
        public void setCacheHit(boolean value) {
            sqlExecutionContext.setCacheHit(value);
        }

        @Override
        public void setCancelledFlag(AtomicBoolean cancelled) {
            sqlExecutionContext.setCancelledFlag(cancelled);
        }

        @Override
        public void setCloneSymbolTables(boolean cloneSymbolTables) {
            sqlExecutionContext.setCloneSymbolTables(cloneSymbolTables);
        }

        @Override
        public void setExpiryReadFilterEnabled(boolean enabled) {
            sqlExecutionContext.setExpiryReadFilterEnabled(enabled);
        }

        @Override
        public void setIntervalFunctionType(int intervalType) {
            sqlExecutionContext.setIntervalFunctionType(intervalType);
        }

        @Override
        public void setJitMode(int jitMode) {
            sqlExecutionContext.setJitMode(jitMode);
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            sqlExecutionContext.setMemoryTracker(tracker);
        }

        @Override
        public void setNowAndFixClock(long now, int nowTimestampType) {
            sqlExecutionContext.setNowAndFixClock(now, nowTimestampType);
        }

        @Override
        public void setParallelFilterEnabled(boolean parallelFilterEnabled) {
            sqlExecutionContext.setParallelFilterEnabled(parallelFilterEnabled);
        }

        @Override
        public void setParallelGroupByEnabled(boolean parallelGroupByEnabled) {
            sqlExecutionContext.setParallelGroupByEnabled(parallelGroupByEnabled);
        }

        @Override
        public void setParallelHashJoinGroupByEnabled(boolean isEnabled) {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(isEnabled);
        }

        @Override
        public void setParallelHorizonJoinEnabled(boolean parallelHorizonJoinEnabled) {
            sqlExecutionContext.setParallelHorizonJoinEnabled(parallelHorizonJoinEnabled);
        }

        @Override
        public void setParallelReadParquetEnabled(boolean parallelReadParquetEnabled) {
            sqlExecutionContext.setParallelReadParquetEnabled(parallelReadParquetEnabled);
        }

        @Override
        public void setParallelTopKEnabled(boolean parallelTopKEnabled) {
            sqlExecutionContext.setParallelTopKEnabled(parallelTopKEnabled);
        }

        @Override
        public void setParallelWindowJoinEnabled(boolean parallelWindowJoinEnabled) {
            sqlExecutionContext.setParallelWindowJoinEnabled(parallelWindowJoinEnabled);
        }

        @Override
        public void setParquetRowGroupPruningEnabled(boolean parquetRowGroupPruningEnabled) {
            sqlExecutionContext.setParquetRowGroupPruningEnabled(parquetRowGroupPruningEnabled);
        }

        @Override
        public void setRandom(Rnd rnd) {
            sqlExecutionContext.setRandom(rnd);
        }

        @Override
        public void setStreamGroupByEnabled(boolean isEnabled) {
            sqlExecutionContext.setStreamGroupByEnabled(isEnabled);
        }

        @Override
        public void setUseSimpleCircuitBreaker(boolean value) {
            sqlExecutionContext.setUseSimpleCircuitBreaker(value);
        }

        @Override
        public void storeTelemetry(short event, short origin) {
            sqlExecutionContext.storeTelemetry(event, origin);
        }

        @Override
        public void toSink(@NotNull CharSink<?> sink) {
            sqlExecutionContext.toSink(sink);
        }
    }

    private static class TrackingBooleanFunction extends BooleanFunction {
        private final RuntimeException failure;
        private int closeCount;

        private TrackingBooleanFunction(RuntimeException failure) {
            this.failure = failure;
        }

        @Override
        public void close() {
            closeCount++;
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }
    }

    private static class TrackingEmptyFactory extends EmptyTableRecordCursorFactory {
        private final RuntimeException failure;
        private int closeCount;

        private TrackingEmptyFactory(RuntimeException failure) {
            super(new GenericRecordMetadata());
            this.failure = failure;
        }

        @Override
        protected void _close() {
            closeCount++;
            if (failure != null) {
                throw failure;
            }
        }
    }
}
