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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryFutureUpdateListener;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.engine.join.ArrayUnnestSource;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.UnnestFanOut;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncFilterFanOut;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.RecordFanOut;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowContext;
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
import io.questdb.test.griffin.AsyncFilterConstructionFault;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static io.questdb.PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ANY;

public class AsyncFilteredRecordCursorFactoryTest extends AbstractCairoTest {
    private static final int QUEUE_CAPACITY = 4;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // Having a single shard is important for many tests in this suite. See resetTaskCapacities
        // method for more detail.
        setProperty(CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        // We intentionally use a small capacity for the reduce queue to exhibit various edge cases.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, QUEUE_CAPACITY);

        configurationFactory = AsyncFilterConstructionFault.CONFIGURATION_FACTORY;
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
    public void testFanOutDeferredErrorOverBackwardScan() throws Exception {
        // A descending scan with a negative LIMIT counts the rows of each frame from the first one on. Frame 0
        // (rows 1 to 4) yields 3 elements; frame 1 has row 5, whose 3 elements bring the count to 6, ahead of the
        // failing row 6; frame 2 has the failing row 7. LIMIT -5 ignores both errors, while LIMIT -7 reaches row 6
        // and fails.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ta VALUES
                    (1, ARRAY[]::DOUBLE[], '2024-01-05T01:00:00.000000Z'),
                    (2, NULL, '2024-01-05T02:00:00.000000Z'),
                    (3, ARRAY[3.0], '2024-01-05T03:00:00.000000Z'),
                    (4, ARRAY[4.0, 4.5], '2024-01-05T04:00:00.000000Z'),
                    (5, ARRAY[5.0, 5.5, 5.75], '2024-01-06T01:00:00.000000Z'),
                    (6, ARRAY[6.0], '2024-01-06T02:00:00.000000Z'),
                    (7, ARRAY[7.0], '2024-01-07T01:00:00.000000Z')
                    """);
            final RecordFanOut fanOut = record -> {
                final int id = record.getInt(0);
                if (id > 5) {
                    throw CairoException.nonCritical().put("row ").put(id).put(" fails");
                }
                return arrayLength(record);
            };
            for (int dispatchLimit : new int[]{1, 4}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, dispatchLimit);
                try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(-5, fanOut)) {
                    assertBackwardScanIds(factory, "5,4,3");
                }
                try (
                        AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(-7, fanOut);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    try {
                        cursor.hasNext();
                        Assert.fail("the LIMIT needs the elements of row 6");
                    } catch (CairoException e) {
                        TestUtils.assertEquals("row 6 fails", e.getFlyweightMessage());
                    }
                }
            }
        });
    }

    @Test
    public void testFanOutLimitConcurrentOomFallbackAndSlotWait() throws Exception {
        // Part A: the frame of row 4 alone does not complete the LIMIT, and the read goes on to the frames of rows 3,
        // 2 and 1. The frame of row 2 holds its counted pair [0, 3] before the frame of row 3 runs out of memory.
        // The owner counts the rows of the latter, takes the pairs of the former as they are, and goes on with the
        // frame of row 1.
        withPool0((_, _, context) -> {
            execute("CREATE TABLE tmix (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tmix VALUES
                    (1, ARRAY[1.0], '2024-01-01T00:00:00.000000Z'),
                    (2, ARRAY[2.0, 2.1, 2.2], '2024-01-02T00:00:00.000000Z'),
                    (3, ARRAY[3.0], '2024-01-03T00:00:00.000000Z'),
                    (4, ARRAY[4.0], '2024-01-04T00:00:00.000000Z')
                    """);
            final AtomicBoolean hasRow3Failed = new AtomicBoolean();
            final AtomicInteger row2Evaluations = new AtomicInteger();
            final CountDownLatch row2Counting = new CountDownLatch(1);
            final RecordFanOut fanOut = record -> {
                final int id = record.getInt(0);
                if (id == 2) {
                    row2Evaluations.incrementAndGet();
                    row2Counting.countDown();
                } else if (id == 3 && hasRow3Failed.compareAndSet(false, true)) {
                    await(row2Counting);
                    throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory on row 3");
                }
                return arrayLength(record);
            };
            try (AsyncFilteredRecordCursorFactory factory = newFilter(selectLegacy("SELECT * FROM tmix", context), BooleanConstant.TRUE, -6, fanOut, 2)) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        final StringBuilder ids = new StringBuilder();
                        while (cursor.hasNext()) {
                            ids.append(cursor.getRecord().getInt(0)).append(',');
                        }
                        Assert.assertEquals("1,2,3,4,", ids.toString());
                        cursor.toTop();
                    }
                }
                Assert.assertTrue(hasRow3Failed.get());
                Assert.assertEquals(1, row2Evaluations.get());
                Assert.assertEquals(0, factory.getAtom().getFanOut().getLocks().getAcquiredSlotCount());
            }
        }, 2, 2);

        // Part B: a worker waits for the only slot while the worker that holds it runs out of memory and releases the
        // counter of the slot. The waiting worker then leaves its frame uncounted.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tslot (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tslot VALUES
                    (1, ARRAY[1.0], '2024-01-01T00:00:00.000000Z'),
                    (2, ARRAY[2.0], '2024-01-02T00:00:00.000000Z')
                    """);
            final AtomicInteger calls = new AtomicInteger();
            final CountDownLatch slotHeld = new CountDownLatch(1);
            final CountDownLatch slotAwaited = new CountDownLatch(1);
            final RecordFanOut fanOut = _ -> {
                calls.incrementAndGet();
                slotHeld.countDown();
                await(slotAwaited);
                throw CairoException.nonCritical().setOutOfMemory(true).put("out of memory in the slot");
            };
            try (AsyncFilteredRecordCursorFactory factory = newFilter(selectLegacy("SELECT * FROM tslot"), BooleanConstant.TRUE, -2, fanOut, 1)) {
                final AsyncFilterFanOut counter = factory.getAtom().getFanOut();
                counter.setRowLimit(2);
                final PageFrameSequence<AsyncFilterAtom> sequence = factory.execute(sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_DESC);
                try {
                    sequence.prepareForDispatch();
                    try (
                            PageFrameReduceTask task0 = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
                            PageFrameReduceTask task1 = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
                            PageFrameMemoryRecord record0 = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                            PageFrameMemoryRecord record1 = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
                    ) {
                        task0.of(sequence, 0, false);
                        task0.populateFrameMemory();
                        task0.getFilteredRows().add(0);

                        task1.of(sequence, 1, false);
                        task1.populateFrameMemory();
                        task1.getFilteredRows().add(0);

                        final AtomicReference<Throwable> holderError = new AtomicReference<>();
                        final Thread holder = new Thread(() -> {
                            try {
                                counter.countRows(0, false, record0, task0, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                            } catch (Throwable th) {
                                holderError.set(th);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        final SqlExecutionCircuitBreaker signalOnSpinBreaker = new AtomicBooleanCircuitBreaker(engine) {
                            @Override
                            public void statefulThrowExceptionIfTrippedOrYield() {
                                slotAwaited.countDown();
                            }
                        };
                        holder.start();
                        try {
                            await(slotHeld);
                            counter.countRows(1, false, record1, task1, signalOnSpinBreaker);
                        } finally {
                            slotAwaited.countDown();
                            holder.join();
                        }
                        if (holderError.get() != null) {
                            throw new AssertionError(holderError.get());
                        }
                        Assert.assertEquals(1, calls.get());
                        Assert.assertFalse(task0.isFanOutCounted());
                        Assert.assertFalse(task1.isFanOutCounted());
                        Assert.assertEquals(1, task0.getFilteredRows().size());
                        Assert.assertEquals(1, task1.getFilteredRows().size());
                        Assert.assertEquals(0, counter.getLocks().getAcquiredSlotCount());
                    }
                } finally {
                    sequence.await();
                    sequence.reset();
                }
            }
        });
    }

    @Test
    public void testFanOutLimitMidFrameCancellationAndErrorClassification() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ta
                    SELECT x::INT, ARRAY[]::DOUBLE[], timestamp_sequence('2024-01-01', 1_000_000L)
                    FROM long_sequence(200)
                    """);

            // 1. A count that runs out of memory leaves the frame to the owner, which counts it again: the failing
            // call on row 1, then rows 1 and 2.
            final int[] calls = {0};
            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(-2, _ -> {
                if (calls[0]++ == 0) {
                    throw CairoException.nonCritical().setOutOfMemory(true).put("recoverable");
                }
                return 1;
            })) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, cursor.getRecord().getInt(0));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(3, calls[0]);
            }

            // 2. A critical error, an interruption and a cancellation fail the read at once; any other error waits for
            // the LIMIT to need its row and keeps its type.
            assertFanOutFailure(() -> CairoException.critical(0).setOutOfMemory(true).put("critical"), e -> {
                Assert.assertTrue(((CairoException) e).isCritical());
                Assert.assertTrue(((CairoException) e).isOutOfMemory());
                TestUtils.assertContains(((CairoException) e).getFlyweightMessage(), "critical");
            });
            assertFanOutFailure(
                    () -> CairoException.nonCritical().setInterruption(true).put("interruption"),
                    e -> Assert.assertTrue(((CairoException) e).isInterruption())
            );
            assertFanOutFailure(
                    () -> CairoException.nonCritical().setCancellation(true).put("cancellation"),
                    e -> Assert.assertTrue(((CairoException) e).isCancellation() || ((CairoException) e).isInterruption())
            );
            assertFanOutFailure(
                    () -> ImplicitCastException.instance().put("cast"),
                    e -> TestUtils.assertEquals("cast", ((ImplicitCastException) e).getFlyweightMessage())
            );

            // 3. The count of a frame of 200 rows stops within 64 rows of a cancellation, and counts no row when the
            // cancellation came first or the LIMIT needs no more rows.
            for (boolean isDescending : new boolean[]{true, false}) {
                final AtomicInteger counted = new AtomicInteger();
                final AtomicBoolean isCancelledByFilter = new AtomicBoolean();
                final AtomicReference<PageFrameSequence<?>> sequenceRef = new AtomicReference<>();
                final BooleanFunction filter = new BooleanFunction() {
                    @Override
                    public boolean getBool(Record rec) {
                        if (isCancelledByFilter.get()) {
                            sequenceRef.get().cancel(SqlExecutionCircuitBreaker.STATE_OK);
                        }
                        return true;
                    }
                };
                final RecordFanOut fanOut = _ -> {
                    if (counted.incrementAndGet() == 10) {
                        sequenceRef.get().cancel(SqlExecutionCircuitBreaker.STATE_OK);
                    }
                    return 0;
                };
                final RecordCursorFactory base = selectLegacy(isDescending ? "SELECT * FROM ta ORDER BY ts DESC" : "SELECT * FROM ta");
                try (AsyncFilteredRecordCursorFactory factory = newFilter(base, filter, -5, fanOut, 1)) {
                    final AsyncFilterFanOut counter = factory.getAtom().getFanOut();
                    final int order = isDescending ? PartitionFrameCursorFactory.ORDER_ASC : PartitionFrameCursorFactory.ORDER_DESC;
                    for (int step = 0; step < 3; step++) {
                        counted.set(0);
                        isCancelledByFilter.set(step == 1);
                        counter.setRowLimit(5);
                        final PageFrameSequence<AsyncFilterAtom> sequence = factory.execute(sqlExecutionContext, null, order);
                        sequenceRef.set(sequence);
                        try {
                            sequence.prepareForDispatch();
                            if (step == 2) {
                                counter.setRemainingRowLimit(0);
                            }
                            final long cursor = sequence.next(1, false);
                            Assert.assertTrue(cursor > -1);
                            Assert.assertEquals(0, sequence.getTask(cursor).getFilteredRows().size());
                            sequence.collect(cursor, false);
                            Assert.assertEquals(step == 0 ? 64 : 0, counted.get());
                        } finally {
                            sequence.await();
                            sequence.reset();
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFanOutLimitOverBackwardScan() throws Exception {
        // A scan in descending timestamp order collects the last rows of a negative LIMIT from its earliest
        // rows, in ascending order, and returns them in its own order. The thread that filters a frame counts the
        // elements of the array of each row with the sources of UNNEST, from the first row of the frame on: the scan
        // skips rows 1 and 2. For LIMIT -5 it keeps rows 3 and 4 for 3 elements and stops at row 5 of the next frame,
        // which brings them to 6; for LIMIT -2, the first frame completes the LIMIT at row 4. A plain LIMIT keeps the
        // last 3 rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ta VALUES
                    (1, ARRAY[]::DOUBLE[], '2024-01-05T01:00:00.000000Z'),
                    (2, NULL, '2024-01-05T02:00:00.000000Z'),
                    (3, ARRAY[3.0], '2024-01-05T03:00:00.000000Z'),
                    (4, ARRAY[4.0, 4.5], '2024-01-05T04:00:00.000000Z'),
                    (5, ARRAY[5.0, 5.5, 5.75], '2024-01-06T01:00:00.000000Z'),
                    (6, ARRAY[]::DOUBLE[], '2024-01-06T02:00:00.000000Z'),
                    (7, ARRAY[7.0], '2024-01-07T01:00:00.000000Z')
                    """);
            for (int limit : new int[]{5, 2}) {
                final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                functions.add(ArrayColumn.newInstance(1, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1)));
                final ObjList<UnnestSource> sources = new ObjList<>();
                sources.add(new ArrayUnnestSource(functions.getQuick(0)));
                try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(-limit, new UnnestFanOut(functions, sources))) {
                    assertBackwardScanIds(factory, limit == 5 ? "5,4,3" : "4,3");
                    final AsyncFilterFanOut counter = factory.getAtom().getFanOut();
                    // the query thread reads without workers here, and counts rows 1 to 5, or rows 1 to 4
                    Assert.assertEquals(limit == 5 ? 5 : 4, counter.getOwnerCountedRowCount());
                    Assert.assertEquals(0, counter.getWorkerCountedRowCount());
                }
            }
            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(-3, null)) {
                assertBackwardScanIds(factory, "3,2,1");
                Assert.assertEquals(configuration.getSqlParallelFilterDispatchLimit(), factory.getNegativeLimitDispatchLimit());
            }
        });
    }

    @Test
    public void testFanOutLimitThrowsWhenReducerCancels() throws Exception {
        // The filter under UNNEST scans for the last rows of the negative LIMIT, and the reducer of its first
        // frame finds the query cancelled. The scan reports the cancellation, and the table answers after it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (x LONG, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta SELECT x, ARRAY[x::DOUBLE], timestamp_sequence(0, 3_600_000_000) FROM long_sequence(7)");
            final String sql = "SELECT t.x, u.v FROM ta t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -2";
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
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                // Custom getStateOrYield-only circuit breaker targets LEGACY PageFrameReduceJob reducer cancellation.
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compileLegacy(compiler, sql, context);
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    try {
                        cursor.hasNext();
                        Assert.fail("a cancelled scan must not return rows");
                    } catch (CairoException e) {
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                    }
                }
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlanContaining("fan-out limit: 2")
                        .withBatchPlanContaining("Limit", "limit: -2", "Unnest", "filter: t.x > 0")
                        .returns("x\tv\n6\t6.0\n7\t7.0\n");
            }
        });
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
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                            // BATCH AsyncQueryErrorState rethrows non-flyweight RuntimeExceptions directly instead of wrapping them in CairoException.
                            Assert.assertTrue("expected NullPointerException, got: " + e, e instanceof NullPointerException);
                        } else {
                            TestUtils.assertContains(e.getMessage(), "unexpected filter error");
                        }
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
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                            // BATCH AsyncQueryErrorState rethrows non-flyweight RuntimeExceptions directly instead of wrapping them in CairoException.
                            Assert.assertTrue("expected NullPointerException, got: " + e, e instanceof NullPointerException);
                        } else {
                            TestUtils.assertContains(e.getMessage(), "unexpected filter error");
                        }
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
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                            // Serial / WorkerPoolMode.LEGACY rethrows NPE directly; parallel OrderedGather
                            // under WorkerPoolMode.FIBER_HOST wraps it in CairoException("unexpected filter error").
                            final boolean isExpected = e instanceof NullPointerException
                                    || (e instanceof CairoException && e.getMessage() != null && e.getMessage().contains("unexpected filter error"));
                            Assert.assertTrue("expected NullPointerException or unexpected filter error, got: " + e, isExpected);
                        } else {
                            TestUtils.assertContains(e.getMessage(), "unexpected reduce error");
                        }
                    }

                    assertQuery("select timestamp, count() as trades" +
                            " from x" +
                            " where symbol like '%_ETH' and (row_id != 100)" +
                            " sample by 1h")
                            .noLeakCheck()
                            .withBatchPlanContaining(
                                    "Stream Group By",
                                    "timestamp_floor_utc('1h', timestamp, null, '00:00', null) AS timestamp",
                                    "values: [count() AS trades]",
                                    "filter: symbol LIKE '%_ETH' AND row_id != 100",
                                    "output ordered by timestamp"
                            )
                            .assertsPlan("""
                                    Async JIT Stream Group By workers: 1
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
                assertAsyncFilter(factory, sqlExecutionContext);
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
                    // BATCH compiles to BatchRecordCursorFactory rather than LEGACY AsyncFilteredRecordCursorFactory.
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                            Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                        }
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
                    // BATCH compiles to BatchRecordCursorFactory rather than LEGACY AsyncFilteredRecordCursorFactory.
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                            Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                        }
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
    public void testNegativeLimitPastMaxNegativeLimitInitializesLimitOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 2);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x::INT i, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final InitCountingLimit limit = new InitCountingLimit(-3);
            try (
                    RecordCursorFactory factory = new AsyncFilteredRecordCursorFactory(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            selectLegacy("SELECT * FROM x"),
                            BooleanConstant.TRUE,
                            new IntHashSet(),
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                            null,
                            limit,
                            0,
                            1,
                            false,
                            null
                    );
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(1, limit.initCount);
                println(factory, cursor);
            }
            TestUtils.assertEquals(
                    """
                            i	ts
                            8	1970-01-01T00:00:07.000000Z
                            9	1970-01-01T00:00:08.000000Z
                            10	1970-01-01T00:00:09.000000Z
                            """,
                    sink
            );
        });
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
                assertAsyncFilter(factory, sqlExecutionContext);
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
                assertAsyncFilter(factory, sqlExecutionContext);
            }
            assertQuery(ordinaryFilterSql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .timestamp("ts")
                    .returns(expected);

            // RuntimeConstGateRecordCursorFactory and AsyncFilteredRecordCursorFactory are LEGACY factory classes.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                try (RecordCursorFactory factory = compiler.compile(runtimeConstantFilterSql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                    Assert.assertFalse(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                    Assert.assertFalse(containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class));
                }
            }
            assertQuery(runtimeConstantFilterSql)
                    .noLeakCheck()
                    .withCompiler(compiler)
                    .withContext(sqlExecutionContext)
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);

            try (RecordCursorFactory factory = compiler.compile(nonThreadSafeFilterSql, sqlExecutionContext).getRecordCursorFactory()) {
                assertAsyncFilter(factory, sqlExecutionContext);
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
            // FilteredRecordCursorFactory and AsyncFilteredRecordCursorFactory are LEGACY factory classes.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                try (RecordCursorFactory factory = select("SELECT * FROM tab WHERE atan2(x, x) > -10")) {
                    Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                    Assert.assertTrue(
                            containsFactory(factory, AsyncFilteredRecordCursorFactory.class)
                                    || containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class)
                    );
                }
            }
        });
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
                1
                2
                3
                4
                5
                """;
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            final AtomicBoolean isFrame2Failing = new AtomicBoolean();
            final AtomicBoolean isFrame1Failing = new AtomicBoolean();
            final AtomicBoolean isFrame2Failed = new AtomicBoolean();
            final AtomicBoolean isFrame1Failed = new AtomicBoolean();
            PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
                if (taskIndex == 2) {
                    isFrame2Failed.set(true);
                } else if (taskIndex == 1) {
                    isFrame1Failed.set(true);
                }
            });
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                if (taskIndex == 0) {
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
                    // Per-frame error ordering past LIMIT specifically exercises LEGACY AsyncFilteredRecordCursorFactory task pipelining.
                    context.setQueryEngine(QueryEngine.LEGACY);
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
                        }
                    }

                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM x WHERE test_latched_counter() LIMIT 15",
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
    public void testPerFrameErrorPastNegativeLimitDoesNotFailQuery() throws Exception {
        // A per-frame non-critical error in a prefetched older frame (task 2 in reverse scan) must not
        // fail an Async Filter negative LIMIT satisfied by the newest frame (task 0), even when task 2
        // fails before the owner collects task 0. When a larger negative LIMIT reaches task 1 (failing
        // after task 2), the query deterministically reports task 1's error.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, Integer.MAX_VALUE);

        final String expectedLimitNeg5 = """
                x
                56
                57
                58
                59
                60
                """;
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            final AtomicBoolean isFrame2Failing = new AtomicBoolean();
            final AtomicBoolean isFrame1Failing = new AtomicBoolean();
            final AtomicBoolean isFrame2Failed = new AtomicBoolean();
            final AtomicBoolean isFrame1Failed = new AtomicBoolean();
            PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
                if (taskIndex == 2) {
                    isFrame2Failed.set(true);
                } else if (taskIndex == 1) {
                    isFrame1Failed.set(true);
                }
            });
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                if (taskIndex == 0) {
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
                    // Reverse scan over 60 rows in 10-row frames:
                    // task 0 = 51..60, task 1 = 41..50, task 2 = 31..40.
                    if (isFrame2Failing.get() && x == 31) {
                        throw CairoException.nonCritical().put("frame 2 failed");
                    }
                    if (isFrame1Failing.get() && x == 41) {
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
                    // Per-frame error ordering past LIMIT specifically exercises LEGACY AsyncFilteredRecordCursorFactory task pipelining.
                    context.setQueryEngine(QueryEngine.LEGACY);
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute("DROP TABLE IF EXISTS x", context);
                    engine.execute("CREATE TABLE x AS (SELECT x FROM long_sequence(60))", context);

                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM x WHERE test_latched_counter() LIMIT -5",
                            context
                    ).getRecordCursorFactory()) {
                        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                        isFrame2Failing.set(true);
                        try {
                            for (int i = 0; i < 4; i++) {
                                isFrame2Failed.set(false);
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    actual.clear();
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    Assert.assertEquals(mode + " pass " + i, expectedLimitNeg5, actual.toString());
                                    Assert.assertTrue(mode + " pass " + i + ": frame 2 did not fail", isFrame2Failed.get());

                                    cursor.toTop();
                                    actual.clear();
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    Assert.assertEquals(mode + " rewind " + i, expectedLimitNeg5, actual.toString());
                                }
                            }
                        } finally {
                            isFrame2Failing.set(false);
                        }
                    }

                    engine.execute("DROP TABLE IF EXISTS empty_x", context);
                    engine.execute("CREATE TABLE empty_x (x LONG)", context);
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM empty_x WHERE test_latched_counter() LIMIT -5",
                            context
                    ).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        Assert.assertEquals(mode + " empty table", "x\n", actual.toString());
                    }

                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM x WHERE test_latched_counter() LIMIT -15",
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
    public void testCompletionTrackedDrainAndNextLocalErrorHandling() throws Exception {
        // Verifies two PageFrameSequence completion-tracked contracts:
        // 1. After cancel(STATE_OK), draining an already-dispatched task via next() does not throw a
        //    per-frame error recorded on that discarded task.
        // 2. nextLocal() passes deferred errors through to the collector while still throwing
        //    immediate per-frame errors.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tseq (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tseq VALUES
                    (1, '2024-01-01T01:00:00.000000Z'),
                    (2, '2024-01-02T01:00:00.000000Z'),
                    (3, '2024-01-03T01:00:00.000000Z')
                    """);

            // Part 1: nextLocal() allows deferred errors through and throws immediate errors.
            final PageFrameSequence<StatefulAtom> localSeq = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (workerId, rec, reduceTask, cb, stealing) -> {
                        if (reduceTask.getFrameIndex() == 0) {
                            reduceTask.getFilteredRows().add(0);
                            reduceTask.setFilteredRowCount(1);
                            reduceTask.setDeferredError(CairoException.nonCritical().put("deferred local error"));
                        } else {
                            throw CairoException.nonCritical().put("immediate local error");
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            try (RecordCursorFactory base = selectLegacy("tseq")) {
                localSeq.of(base, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                final long cursor0 = localSeq.nextLocal(false);
                Assert.assertEquals(0L, cursor0);
                final PageFrameReduceTask task0 = localSeq.getTask(cursor0);
                Assert.assertTrue(task0.hasDeferredFrameError());
                Assert.assertFalse(task0.hasImmediateError());
                Assert.assertEquals(1, task0.getFilteredRowCount());
                localSeq.collect(cursor0, false);

                try {
                    localSeq.nextLocal(false);
                    Assert.fail("expected nextLocal() to throw immediate per-frame error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "immediate local error");
                }
                localSeq.await();
                localSeq.reset();
            } finally {
                Misc.free(localSeq);
            }

            // Part 2: next() draining in-flight tasks after cancel(STATE_OK) does not throw a
            // per-frame error recorded on a discarded task.
            final AtomicBoolean isTask1Failed = new AtomicBoolean();
            PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
                if (taskIndex == 1) {
                    isTask1Failed.set(true);
                }
            });
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                if (taskIndex == 0) {
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                    while (!isTask1Failed.get()) {
                        if (System.nanoTime() > deadline) {
                            throw new AssertionError("task 1 did not fail before task 0 collection");
                        }
                        Os.pause();
                    }
                }
            });
            final TestWorkerPool pool = new TestWorkerPool(2);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            final PageFrameSequence<StatefulAtom> drainSeq = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (workerId, rec, reduceTask, cb, stealing) -> {
                        if (reduceTask.getFrameIndex() == 1) {
                            throw CairoException.nonCritical().put("discarded task 1 error");
                        }
                        reduceTask.getFilteredRows().add(0);
                        reduceTask.setFilteredRowCount(1);
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2,
                    PageFrameReduceTask.TYPE_FILTER
            );
            try (RecordCursorFactory base = selectLegacy("tseq")) {
                drainSeq.of(base, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                drainSeq.prepareForDispatch();

                long cursor0;
                while ((cursor0 = drainSeq.next(2, false)) == -1) {
                    Os.pause();
                }
                Assert.assertEquals(0L, cursor0);
                Assert.assertTrue(isTask1Failed.get());
                drainSeq.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                drainSeq.collect(cursor0, false);

                long cursor1;
                while ((cursor1 = drainSeq.next(2, false)) == -1) {
                    Os.pause();
                }
                Assert.assertEquals(1L, cursor1);
                Assert.assertTrue(drainSeq.getTask(cursor1).hasImmediateError());
                drainSeq.collect(cursor1, false);

                Assert.assertEquals(-2L, drainSeq.next(2, false));
                drainSeq.await();
                drainSeq.reset();
            } finally {
                PageFrameSequence.setReducedCheckHookForTesting(null);
                PageFrameSequence.setPerFrameErrorHookForTesting(null);
                drainSeq.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                drainSeq.await();
                Misc.free(drainSeq);
                pool.halt();
            }
        });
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
                        // BATCH compiles to BatchRecordCursorFactory rather than LEGACY AsyncFilteredRecordCursorFactory.
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                                Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                            }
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
                AsyncFilterConstructionFault.arm(sentinel);
                try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                    // AsyncFilterConstructionFault specifically instruments LEGACY AsyncFilteredRecordCursorFactory construction.
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory ignored = engine.select(
                            """
                                    SELECT t1.x, t1.ts, sum(t2.y)
                                    FROM t1
                                    WINDOW JOIN t2 ON (0 = 1)
                                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                                    WHERE test_throwing_filter()
                                    """,
                            context
                    )) {
                        Assert.fail("expected async filter constructor failure");
                    }
                } catch (RuntimeException e) {
                    Assert.assertSame(sentinel, e);
                }
                Assert.assertEquals(5, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                Assert.assertEquals(5, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            } finally {
                AsyncFilterConstructionFault.disarm();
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
                try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                    // Per-worker filter copy counts (3 constructs / 2 closes) target LEGACY post-join async filter compilation.
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory ignored = engine.select(
                            """
                                    SELECT t1.x, t1.ts, sum(t2.y)
                                    FROM t1
                                    WINDOW JOIN t2 ON (0 = 1)
                                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                                    WHERE test_throwing_filter()
                                    """,
                            context
                    )) {
                        Assert.fail("expected SqlException from test_throwing_filter");
                    }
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
    public void testRunReduceDeferredErrorIsolatesSubFrames() throws Exception {
        // A multi-sub-frame task (e.g. a split Parquet row-group run) stops reducing after a
        // sub-frame records a deferred error, keeps earlier sub-frames error-free, keeps the
        // failing sub-frame's valid prefix rows with hasDeferredFrameError() == true, and
        // presents skipped trailing sub-frames as empty without an error.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tsub (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tsub VALUES
                    (1, '2024-01-01T01:00:00.000000Z'),
                    (2, '2024-01-02T01:00:00.000000Z'),
                    (3, '2024-01-03T01:00:00.000000Z')
                    """);
            final AtomicInteger reducedSubFrames = new AtomicInteger();
            final SCSequence collectSubSeq = new SCSequence();
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (workerId, rec, reduceTask, cb, stealing) -> {
                        final int frameIdx = reduceTask.getFrameIndex();
                        reducedSubFrames.incrementAndGet();
                        if (frameIdx == 0) {
                            reduceTask.getFilteredRows().add(10);
                            reduceTask.getFilteredRows().add(2);
                            reduceTask.getFilteredRows().add(11);
                            reduceTask.getFilteredRows().add(2);
                            reduceTask.setFilteredRowCount(4);
                        } else if (frameIdx == 1) {
                            reduceTask.getFilteredRows().add(20);
                            reduceTask.getFilteredRows().add(1);
                            reduceTask.setFilteredRowCount(2);
                            reduceTask.setDeferredError(CairoException.nonCritical().put("sub-frame 1 bad row"));
                        } else {
                            Assert.fail("sub-frame past deferred error must not be reduced: " + frameIdx);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public int getTaskFirstFrame(int taskIndex) {
                    return 0;
                }

                @Override
                public int getTaskFrameCount(int taskIndex) {
                    return 3;
                }
            };
            try (RecordCursorFactory base = selectLegacy("tsub")) {
                frameSequence.of(base, sqlExecutionContext, collectSubSeq, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                task.of(frameSequence, 0, false);
                task.runReduce(-1, record, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, frameSequence);

                Assert.assertEquals(2, reducedSubFrames.get());
                Assert.assertTrue(frameSequence.isActive());

                task.positionAtSubFrame(0);
                Assert.assertEquals(0, task.getFrameIndex());
                Assert.assertFalse(task.hasImmediateError());
                Assert.assertFalse(task.hasDeferredFrameError());
                Assert.assertEquals(4, task.getFilteredRowCount());
                Assert.assertEquals(4, task.getFilteredRows().size());
                Assert.assertEquals(10, task.getFilteredRows().get(0));
                Assert.assertEquals(2, task.getFilteredRows().get(1));
                Assert.assertEquals(11, task.getFilteredRows().get(2));
                Assert.assertEquals(2, task.getFilteredRows().get(3));

                task.positionAtSubFrame(1);
                Assert.assertEquals(1, task.getFrameIndex());
                Assert.assertFalse(task.hasImmediateError());
                Assert.assertTrue(task.hasDeferredFrameError());
                Assert.assertEquals(2, task.getFilteredRowCount());
                Assert.assertEquals(2, task.getFilteredRows().size());
                Assert.assertEquals(20, task.getFilteredRows().get(0));
                Assert.assertEquals(1, task.getFilteredRows().get(1));
                TestUtils.assertContains(task.buildError().getMessage(), "sub-frame 1 bad row");

                task.positionAtSubFrame(2);
                Assert.assertEquals(2, task.getFrameIndex());
                Assert.assertFalse(task.hasImmediateError());
                Assert.assertFalse(task.hasDeferredFrameError());
                Assert.assertEquals(0, task.getFilteredRowCount());
                Assert.assertEquals(0, task.getFilteredRows().size());

                // Rebinding the task for another run clears deferred error state.
                task.of(frameSequence, 0, false);
                Assert.assertFalse(task.hasError());
                Assert.assertFalse(task.hasImmediateError());
                Assert.assertFalse(task.hasDeferredFrameError());
            } finally {
                Misc.free(task);
                Misc.free(record);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testStatefulFilterResetsPerWorkerClonesOnToTopAndNegativeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        withPool((engine, compiler, context) -> {
            context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final int savedMinRows = context.getPageFrameMinRows();
            final int savedMaxRows = context.getPageFrameMaxRows();
            context.changePageFrameSizes(100, 100);
            try {
                engine.execute(
                        "CREATE TABLE m AS (SELECT x::INT i, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("CREATE TABLE s_early AS (SELECT 1::INT k)", context);
                engine.execute("CREATE TABLE s_late AS (SELECT 5_000::INT k)", context);

                // Force a worker thread to park inside a per-worker filter clone while cursor.toTop() runs,
                // proving frameSequence.toTop() drains workers before AsyncFilterAtom.toTop() resets clones.
                final int workerCount = 2;
                final AtomicBoolean parkWorker = new AtomicBoolean(true);
                final AtomicBoolean toTopWhileInFlight = new AtomicBoolean(false);
                final AtomicInteger toTopCalls = new AtomicInteger(0);
                final CountDownLatch workerParked = new CountDownLatch(1);
                final CountDownLatch releaseWorker = new CountDownLatch(1);
                final CountDownLatch toTopStarted = new CountDownLatch(1);

                final LatchedStatefulFilter ownerFilter = new LatchedStatefulFilter(
                        false, parkWorker, toTopWhileInFlight, toTopCalls, workerParked, releaseWorker
                );
                final ObjList<Function> perWorkerFilters = new ObjList<>(workerCount);
                final ObjList<LatchedStatefulFilter> workerClones = new ObjList<>(workerCount);
                for (int i = 0; i < workerCount; i++) {
                    final LatchedStatefulFilter clone = new LatchedStatefulFilter(
                            true, parkWorker, toTopWhileInFlight, toTopCalls, workerParked, releaseWorker
                    );
                    perWorkerFilters.add(clone);
                    workerClones.add(clone);
                }

                final RecordCursorFactory base = compileLegacy(compiler, "SELECT i FROM m", context);
                try (
                        RecordCursorFactory factory = new AsyncFilteredRecordCursorFactory(
                                engine,
                                engine.getConfiguration(),
                                engine.getMessageBus(),
                                base,
                                ownerFilter,
                                new IntHashSet(),
                                () -> new PageFrameReduceTask(engine.getConfiguration(), MemoryTag.NATIVE_SQL_COMPILER),
                                perWorkerFilters,
                                null,
                                0,
                                workerCount,
                                false,
                                null
                        );
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    try {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue("timed out waiting for worker to enter filter", workerParked.await(30, TimeUnit.SECONDS));

                        final AtomicReference<Throwable> toTopError = new AtomicReference<>();
                        final Thread toTopThread = new Thread(() -> {
                            toTopStarted.countDown();
                            try {
                                cursor.toTop();
                            } catch (Throwable t) {
                                toTopError.set(t);
                            }
                        });
                        toTopThread.start();
                        Assert.assertTrue(toTopStarted.await(30, TimeUnit.SECONDS));

                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                        while (!isInPageFrameSequenceAwait(toTopThread)) {
                            if (System.nanoTime() > deadline) {
                                releaseWorker.countDown();
                                toTopThread.join(TimeUnit.SECONDS.toMillis(10));
                                Assert.fail("timed out waiting for cursor.toTop() to reach PageFrameSequence.await()");
                            }
                            Os.pause();
                        }

                        releaseWorker.countDown();
                        toTopThread.join(TimeUnit.SECONDS.toMillis(30));
                        Assert.assertFalse("cursor.toTop() thread did not finish", toTopThread.isAlive());
                        if (toTopError.get() != null) {
                            throw new AssertionError("cursor.toTop() failed", toTopError.get());
                        }

                        Assert.assertFalse("AsyncFilterAtom.toTop() ran while a worker was still inside the filter", toTopWhileInFlight.get());
                        Assert.assertEquals("every filter instance must be reset on toTop()", workerCount + 1, toTopCalls.get());
                        Assert.assertEquals(0, ownerFilter.calls);
                        for (int i = 0; i < workerCount; i++) {
                            Assert.assertEquals(0, workerClones.getQuick(i).calls);
                        }

                        long count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertTrue("pass after toTop() dropped rows due to unreset perWorkerFilters: count=" + count, count >= 50);
                    } finally {
                        releaseWorker.countDown();
                    }
                }

                // From each restart, a filter instance counts at most the 10_000 rows of m, whatever share of the frames
                // its worker filters, so its sequence stays below 10_000 and both rows pass. JoinTailWindowLimitTest
                // pins where the sequence restarts.
                final String earlySql = "SELECT m.i, s.k FROM (SELECT * FROM m WHERE timestamp_sequence(0, 1) < 10_000::TIMESTAMP) m JOIN s_early s ON m.i = s.k LIMIT -1";
                final String lateSql = "SELECT m.i, s.k FROM (SELECT * FROM m WHERE timestamp_sequence(0, 1) < 10_000::TIMESTAMP) m JOIN s_late s ON m.i = s.k LIMIT -1";
                assertQuery(earlySql)
                        .noLeakCheck()
                        .withCompiler(compiler)
                        .withContext(context)
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                i\tk
                                1\t1
                                """);
                assertQuery(lateSql)
                        .noLeakCheck()
                        .withCompiler(compiler)
                        .withContext(context)
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                i\tk
                                5000\t5000
                                """);
            } finally {
                context.changePageFrameSizes(savedMinRows, savedMaxRows);
            }
        });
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
                    // BATCH compiles to BatchRecordCursorFactory rather than LEGACY AsyncFilteredRecordCursorFactory.
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                            Assert.assertEquals(AsyncFilteredRecordCursorFactory.class, f.getBaseFactory().getClass());
                        }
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

    private static void assertAsyncFilter(RecordCursorFactory factory, SqlExecutionContext context) {
        // BATCH wraps pipelines in BatchRecordCursorFactory rather than LEGACY AsyncFilteredRecordCursorFactory.
        if (context.getQueryEngine() == QueryEngine.BATCH) {
            return;
        }
        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
        Assert.assertFalse(containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class));
    }

    private static void assertCalculateSizeCancelled(SqlExecutionContext context, String query, Class<?> factoryClass) throws Exception {
        // Custom getStateOrYield-only circuit breaker and factoryClass check target LEGACY Async* reducer cancellation.
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compileLegacy(compiler, query, context);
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

    // the rows UNNEST returns for a row of a table whose second column holds an array
    private static long arrayLength(Record record) {
        final ArrayView array = record.getArray(1, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
        return array.isNull() || array.isEmpty() ? 0 : array.getDimLen(0);
    }

    private static void assertBackwardScanIds(AsyncFilteredRecordCursorFactory factory, String expectedIds) throws Exception {
        Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, factory.getScanDirection());
        final int idIndex = factory.getMetadata().getColumnIndex("id");
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            for (int pass = 0; pass < 2; pass++) {
                final StringBuilder ids = new StringBuilder();
                while (cursor.hasNext()) {
                    if (ids.length() > 0) {
                        ids.append(',');
                    }
                    ids.append(cursor.getRecord().getInt(idIndex));
                }
                Assert.assertEquals(expectedIds, ids.toString());
                cursor.toTop();
            }
        }
    }

    private static void assertFanOutFailure(Supplier<RuntimeException> error, Consumer<Throwable> check) throws Exception {
        try (
                AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(-2, _ -> {
                    throw error.get();
                });
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            try {
                cursor.hasNext();
            } catch (CairoException | ImplicitCastException e) {
                check.accept(e);
                return;
            }
            Assert.fail("expected the count to fail");
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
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

    // the Java filter of the code generator, which passes every row, over a scan of ta in descending
    // timestamp order
    private static AsyncFilteredRecordCursorFactory newBackwardScanFilter(long limit, @Nullable RecordFanOut fanOut) throws Exception {
        return newFilter(selectLegacy("SELECT * FROM ta ORDER BY ts DESC"), BooleanConstant.TRUE, limit, fanOut, 1);
    }

    // a filter over base, which it takes, that counts its rows for the LIMIT with fanOut, on every thread
    private static AsyncFilteredRecordCursorFactory newFilter(
            RecordCursorFactory base,
            io.questdb.cairo.sql.Function filter,
            long limit,
            @Nullable RecordFanOut fanOut,
            int workerCount
    ) {
        AsyncFilterFanOut counter = null;
        if (fanOut != null) {
            final ObjList<RecordFanOut> workerFanOuts = new ObjList<>();
            for (int i = 0; i < workerCount; i++) {
                workerFanOuts.add(fanOut);
            }
            counter = new AsyncFilterFanOut(configuration, fanOut, workerFanOuts);
        }
        return new AsyncFilteredRecordCursorFactory(
                engine,
                configuration,
                engine.getMessageBus(),
                base,
                filter,
                new IntHashSet(),
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                null,
                LongConstant.newInstance(limit),
                0,
                workerCount,
                false,
                counter
        );
    }

    private static Class<?> getClass(SqlExecutionCircuitBreaker circuitBreaker) {
        if (circuitBreaker instanceof SqlExecutionCircuitBreakerWrapper) {
            return getClass(((SqlExecutionCircuitBreakerWrapper) circuitBreaker).getDelegate());
        }
        return circuitBreaker.getClass();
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
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        // Broken-connection fault injection with test_latched_counter specifically drives LEGACY AsyncFilteredRecordCursorFactory.
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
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
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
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

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            // Reduce-queue saturation specifically exercises LEGACY AsyncFilteredRecordCursorFactory local-task fallback.
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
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
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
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
                        // BATCH compiles to BatchRecordCursorFactory rather than LEGACY filter factory classes.
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                                Assert.assertEquals(expectedFactoryClass, f.getBaseFactory().getClass());
                            }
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
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            // Direct factory.execute() PageFrameSequence contract belongs to LEGACY async filter factories.
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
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
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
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
            // BATCH compiles to BatchRecordCursorFactory rather than LEGACY filter factory classes.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                try (RecordCursorFactory f = (compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory())) {
                    Assert.assertEquals(expectedFactoryClass, f.getBaseFactory().getClass());
                }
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
                boolean isPartitioned,
                @Nullable VirtualRecord partitionByRecord,
                @Nullable RecordSink partitionBySink,
                @Nullable ColumnTypes keyTypes,
                boolean isOrdered,
                int orderByDirection,
                int orderByPos,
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
                    isPartitioned,
                    partitionByRecord,
                    partitionBySink,
                    keyTypes,
                    isOrdered,
                    orderByDirection,
                    orderByPos,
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
        public QueryEngine getQueryEngine() {
            return sqlExecutionContext.getQueryEngine();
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
        public void setQueryEngine(QueryEngine queryEngine) {
            sqlExecutionContext.setQueryEngine(queryEngine);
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

    private static boolean isInPageFrameSequenceAwait(Thread thread) {
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().endsWith("PageFrameSequence") && "await".equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static class InitCountingLimit extends LongFunction {
        private final long value;
        private int initCount;

        private InitCountingLimit(long value) {
            this.value = value;
        }

        @Override
        public long getLong(Record rec) {
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            initCount++;
        }
    }

    private static class LatchedStatefulFilter extends BooleanFunction {
        private final AtomicBoolean inFlight = new AtomicBoolean();
        private final boolean isWorkerClone;
        private final AtomicBoolean parkWorker;
        private final CountDownLatch releaseWorker;
        private final AtomicInteger toTopCalls;
        private final AtomicBoolean toTopWhileInFlight;
        private final CountDownLatch workerParked;
        private int calls;

        private LatchedStatefulFilter(
                boolean isWorkerClone,
                AtomicBoolean parkWorker,
                AtomicBoolean toTopWhileInFlight,
                AtomicInteger toTopCalls,
                CountDownLatch workerParked,
                CountDownLatch releaseWorker
        ) {
            this.isWorkerClone = isWorkerClone;
            this.parkWorker = parkWorker;
            this.toTopWhileInFlight = toTopWhileInFlight;
            this.toTopCalls = toTopCalls;
            this.workerParked = workerParked;
            this.releaseWorker = releaseWorker;
        }

        @Override
        public boolean getBool(Record rec) {
            inFlight.set(true);
            try {
                if (rec.getInt(0) > 100) {
                    if (isWorkerClone) {
                        if (parkWorker.compareAndSet(true, false)) {
                            workerParked.countDown();
                            try {
                                if (!releaseWorker.await(30, TimeUnit.SECONDS)) {
                                    throw new AssertionError("timed out waiting for releaseWorker");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                        }
                    } else {
                        // When the owner thread steals a frame beyond frame 0 while a worker is
                        // still finishing frame 0, wait for a worker to claim one of the remaining
                        // queued frames (QUEUE_CAPACITY == 4) and park instead of stealing all of them.
                        try {
                            if (!workerParked.await(30, TimeUnit.SECONDS)) {
                                throw new AssertionError("timed out waiting for worker to park before owner steal");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
                // Always match row 1 so frame 0 (i in 1..100) never turns empty even if a worker
                // runs later frames before frame 0; the post-toTop() assertion requires >= 50 rows,
                // so calls must still be reset on toTop().
                final boolean matched = calls++ < 50;
                return matched || rec.getInt(0) == 1;
            } finally {
                inFlight.set(false);
            }
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toTop() {
            if (inFlight.get()) {
                toTopWhileInFlight.set(true);
            }
            toTopCalls.incrementAndGet();
            calls = 0;
        }
    }

    // Direct AsyncFilteredRecordCursorFactory / PageFrameSequence white-box tests require LEGACY page-frame factories.
    private static RecordCursorFactory compileLegacy(SqlCompiler compiler, String sql, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try {
            return compiler.compile(sql, context).getRecordCursorFactory();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static RecordCursorFactory selectLegacy(String sql) throws SqlException {
        return selectLegacy(sql, sqlExecutionContext);
    }

    private static RecordCursorFactory selectLegacy(String sql, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try {
            return select(sql, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }
}
