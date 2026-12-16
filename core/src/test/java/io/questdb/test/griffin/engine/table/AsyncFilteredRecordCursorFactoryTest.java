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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordFanOut;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.QueryFutureUpdateListener;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.engine.join.ArrayUnnestSource;
import io.questdb.griffin.engine.join.AsyncWindowJoinAtom;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.UnnestFanOut;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncFilterFanOut;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionAtom;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.jit.CompiledFilter;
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
import io.questdb.std.datetime.microtime.Micros;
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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
    public void testFanOutDeferredErrorOverBackwardScan() throws Exception {
        // Descending scan with a negative fan-out LIMIT counts rows from the start of each frame
        // (hasDescendingOrder = true). Frame 0 (rows 1..4) yields 3 elements; frame 1 has row 5
        // (3 elements -> brings cumulative count to 6 >= 5) followed by failing row 6; frame 2 has
        // failing row 7. LIMIT -5 must ignore both out-of-window errors (both partial-frame and
        // later-frame), while LIMIT -7 reaches row 6 and must throw.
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
            for (int dispatchLimit : new int[]{1, 4}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, dispatchLimit);
                try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                    final int idIndex = factory.getMetadata().getColumnIndex("id");
                    final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                    final int arrType = factory.getMetadata().getColumnType(arrIndex);
                    factory.setFanOutLimit(LongConstant.newInstance(-5));
                    final ArrayFunction failingArrayFunc = new ArrayFunction() {
                        private final ArrayColumn delegate = ArrayColumn.newInstance(arrIndex, arrType);

                        @Override
                        public ArrayView getArray(Record rec) {
                            final int id = rec.getInt(idIndex);
                            if (id == 6) {
                                throw CairoException.nonCritical().put("partial-frame row outside window");
                            }
                            if (id == 7) {
                                throw CairoException.nonCritical().put("later-frame row outside window");
                            }
                            return delegate.getArray(rec);
                        }

                        @Override
                        public int getType() {
                            return arrType;
                        }
                    };
                    final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                    functions.add(failingArrayFunc);
                    final ObjList<UnnestSource> sources = new ObjList<>();
                    sources.add(new ArrayUnnestSource(failingArrayFunc));
                    final RecordFanOut fanOut = record -> {
                        final ArrayView array = failingArrayFunc.getArray(record);
                        return array.isNull() || array.isEmpty() ? 0 : array.getDimLen(0);
                    };
                    final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, fanOut, 1);
                    workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                    factory.setFanOut(fanOut, workerFanOut);
                    assertBackwardScanIds(factory, "5,4,3");
                }
            }

            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                final int idIndex = factory.getMetadata().getColumnIndex("id");
                final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                final int arrType = factory.getMetadata().getColumnType(arrIndex);
                factory.setFanOutLimit(LongConstant.newInstance(-7));
                final ArrayFunction failingArrayFunc = new ArrayFunction() {
                    private final ArrayColumn delegate = ArrayColumn.newInstance(arrIndex, arrType);

                    @Override
                    public ArrayView getArray(Record rec) {
                        if (rec.getInt(idIndex) == 6) {
                            throw CairoException.nonCritical().put("partial-frame row inside window");
                        }
                        return delegate.getArray(rec);
                    }

                    @Override
                    public int getType() {
                        return arrType;
                    }
                };
                final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                functions.add(failingArrayFunc);
                final ObjList<UnnestSource> sources = new ObjList<>();
                sources.add(new ArrayUnnestSource(failingArrayFunc));
                final RecordFanOut fanOut = record -> {
                    final ArrayView array = failingArrayFunc.getArray(record);
                    return array.isNull() || array.isEmpty() ? 0 : array.getDimLen(0);
                };
                final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, fanOut, 1);
                workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                factory.setFanOut(fanOut, workerFanOut);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected in-window deferred error to throw");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "partial-frame row inside window");
                }
            }
        });
    }

    @Test
    public void testFanOutLimitOverBackwardScan() throws Exception {
        // A scan in descending timestamp order collects the last rows of a negative LIMIT from its earliest
        // rows, in ascending order, and returns them in its own order. The fan-out counts the elements of the
        // array of each row, so the scan skips rows 1 and 2, keeps rows 3 and 4 for 3 elements and stops at
        // row 5, which brings them to 6; a plain LIMIT keeps the last 3 rows. No SQL that the code generator
        // compiles takes a fan-out limit over a backward scan, so the test builds the factory itself.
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
            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                final int arrType = factory.getMetadata().getColumnType(arrIndex);
                factory.setFanOutLimit(LongConstant.newInstance(-5));
                factory.setFanOut(record -> {
                    final ArrayView array = record.getArray(arrIndex, arrType);
                    return array.isNull() || array.isEmpty() ? 0 : array.getDimLen(0);
                }, null);
                assertBackwardScanIds(factory, "5,4,3");
            }
            // The thread that filters a frame counts its rows from the first row of the frame, the end of a
            // descending scan, as the cursor collects them, with a copy of UNNEST that counts the elements of
            // the array, or the fan-out itself for the owner of the query. For LIMIT -5, every frame ends short
            // of the LIMIT: rows 1 to 4 return 3 rows, and the next frame starts at row 5. For LIMIT -2, the
            // first frame reaches it at row 4.
            for (int limit : new int[]{5, 2}) {
                try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                    final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                    final int arrType = factory.getMetadata().getColumnType(arrIndex);
                    factory.setFanOutLimit(LongConstant.newInstance(-limit));
                    final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                    functions.add(ArrayColumn.newInstance(arrIndex, arrType));
                    final ObjList<UnnestSource> sources = new ObjList<>();
                    sources.add(new ArrayUnnestSource(functions.getQuick(0)));
                    final RecordFanOut fanOut = record -> {
                        final ArrayView array = record.getArray(arrIndex, arrType);
                        return array.isNull() || array.isEmpty() ? 0 : array.getDimLen(0);
                    };
                    final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, fanOut, 1);
                    workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                    factory.setFanOut(fanOut, workerFanOut);
                    assertBackwardScanIds(factory, limit == 5 ? "5,4,3" : "4,3");
                    final AsyncFilterFanOut counter = factory.getAtom().getFanOut();
                    Assert.assertNotNull(counter);
                    // at least the rows that the read needed: rows 1 to 5, or rows 1 to 4
                    Assert.assertTrue(counter.getOwnerCountedRowCount() + counter.getWorkerCountedRowCount() >= (limit == 5 ? 5 : 4));
                }
            }
            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter(LongConstant.newInstance(-3))) {
                assertBackwardScanIds(factory, "3,2,1");
                Assert.assertEquals(configuration.getSqlParallelFilterDispatchLimit(), factory.getNegativeLimitDispatchLimit());
            }
        });
    }

    @Test
    public void testFanOutLimitMidFrameCancellationAndErrorClassification() throws Exception {
        // Exercises recoverable non-critical OOM fallback on a backward scan, immediate failure
        // rethrow for critical OOM, and mid-frame !frameSequence.isActive() exits every 64 rows
        // in both descending and ascending scan directions.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ta
                    SELECT x::INT, ARRAY[]::DOUBLE[], timestamp_sequence('2024-01-01', 1_000_000L)
                    FROM long_sequence(200)
                    """);

            // 1. Recoverable non-critical OOM on backward scan falls back to owner and succeeds.
            final int[] oomAttempts = {0};
            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                final int arrType = factory.getMetadata().getColumnType(arrIndex);
                factory.setFanOutLimit(LongConstant.newInstance(-2));
                final RecordFanOut ownerFanOut = record -> 1;
                final ArrayFunction oomOnceFunc = new ArrayFunction() {
                    @Override
                    public ArrayView getArray(Record rec) {
                        if (oomAttempts[0]++ == 0) {
                            throw CairoException.nonCritical().setOutOfMemory(true).put("synthetic recoverable oom");
                        }
                        return null;
                    }

                    @Override
                    public int getType() {
                        return arrType;
                    }
                };
                final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                functions.add(oomOnceFunc);
                final ObjList<UnnestSource> sources = new ObjList<>();
                sources.add(new ArrayUnnestSource(oomOnceFunc));
                final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, record -> {
                    if (oomAttempts[0]++ == 0) {
                        throw CairoException.nonCritical().setOutOfMemory(true).put("synthetic recoverable oom");
                    }
                    return 1;
                }, 1);
                workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                factory.setFanOut(ownerFanOut, workerFanOut);
                assertBackwardScanIds(factory, "2,1");
                Assert.assertTrue(oomAttempts[0] >= 1);
            }

            // 2. Immediate failures (critical OOM, interruption, cancellation) abort immediately instead
            // of falling back or deferring; non-CairoException errors defer and preserve their type.
            for (int f = 0; f < 3; f++) {
                final int idx = f;
                final Runnable throwFailure = () -> {
                    switch (idx) {
                        case 0 -> throw CairoException.critical(0).setOutOfMemory(true).put("synthetic critical oom");
                        case 1 ->
                                throw CairoException.nonCritical().setInterruption(true).put("synthetic interruption");
                        default ->
                                throw CairoException.nonCritical().setCancellation(true).put("synthetic cancellation");
                    }
                };
                try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                    final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                    final int arrType = factory.getMetadata().getColumnType(arrIndex);
                    factory.setFanOutLimit(LongConstant.newInstance(-2));
                    final ArrayFunction failingFunc = new ArrayFunction() {
                        @Override
                        public ArrayView getArray(Record rec) {
                            throwFailure.run();
                            return null;
                        }

                        @Override
                        public int getType() {
                            return arrType;
                        }
                    };
                    final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                    functions.add(failingFunc);
                    final ObjList<UnnestSource> sources = new ObjList<>();
                    sources.add(new ArrayUnnestSource(failingFunc));
                    final RecordFanOut throwingFanOut = record -> {
                        throwFailure.run();
                        return 0;
                    };
                    final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, throwingFanOut, 1);
                    workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                    factory.setFanOut(throwingFanOut, workerFanOut);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected immediate failure at case " + idx);
                    } catch (CairoException e) {
                        if (idx == 0) {
                            Assert.assertTrue(e.isCritical());
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "synthetic critical oom");
                        } else if (idx == 1) {
                            Assert.assertTrue(e.isInterruption());
                        } else {
                            Assert.assertTrue(e.isCancellation() || e.isInterruption());
                        }
                    }
                }
            }

            // Non-CairoException (ImplicitCastException) defers on the task and preserves its type.
            try (AsyncFilteredRecordCursorFactory factory = newBackwardScanFilter()) {
                final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                final int arrType = factory.getMetadata().getColumnType(arrIndex);
                factory.setFanOutLimit(LongConstant.newInstance(-2));
                final ArrayFunction castErrFunc = new ArrayFunction() {
                    @Override
                    public ArrayView getArray(Record rec) {
                        throw ImplicitCastException.instance().put("synthetic cast error");
                    }

                    @Override
                    public int getType() {
                        return arrType;
                    }
                };
                final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                functions.add(castErrFunc);
                final ObjList<UnnestSource> sources = new ObjList<>();
                sources.add(new ArrayUnnestSource(castErrFunc));
                final RecordFanOut throwingFanOut = record -> {
                    throw ImplicitCastException.instance().put("synthetic cast error");
                };
                final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, throwingFanOut, 1);
                workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                factory.setFanOut(throwingFanOut, workerFanOut);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "synthetic cast error");
                }
            }

            // 3. Mid-frame cancellation exits the 200-row loop at row 64 in both scan directions,
            // remaining limit of 0 skips countRows() with 0 rows counted, and a sequence cancelled
            // during filtering skips countRows() on entry with 0 rows counted.
            for (boolean descending : new boolean[]{true, false}) {
                final RecordCursorFactory base = select(descending ? "SELECT * FROM ta ORDER BY ts DESC" : "SELECT * FROM ta");
                final AtomicBoolean cancelDuringFilter = new AtomicBoolean();
                final AtomicReference<PageFrameSequence<?>> seqRef = new AtomicReference<>();
                final BooleanFunction filterFunc = new BooleanFunction() {
                    @Override
                    public boolean getBool(Record rec) {
                        if (cancelDuringFilter.get()) {
                            seqRef.get().cancel(SqlExecutionCircuitBreaker.STATE_OK);
                        }
                        return true;
                    }
                };
                final AsyncFilteredRecordCursorFactory factory;
                try {
                    factory = new AsyncFilteredRecordCursorFactory(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            base,
                            filterFunc,
                            new IntHashSet(),
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                            null,
                            ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "true", 0, 0),
                            null,
                            0,
                            1,
                            false
                    );
                } catch (Throwable th) {
                    Misc.free(base);
                    throw th;
                }
                try (factory) {
                    final AtomicInteger counted = new AtomicInteger();
                    final RecordFanOut cancelAtRow10 = record -> {
                        if (counted.incrementAndGet() == 10) {
                            seqRef.get().cancel(SqlExecutionCircuitBreaker.STATE_OK);
                        }
                        return 0;
                    };
                    final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                    final int arrType = factory.getMetadata().getColumnType(arrIndex);
                    final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                    functions.add(ArrayColumn.newInstance(arrIndex, arrType));
                    final ObjList<UnnestSource> sources = new ObjList<>();
                    sources.add(new ArrayUnnestSource(functions.getQuick(0)));
                    factory.setFanOutLimit(LongConstant.newInstance(-5));
                    final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, cancelAtRow10, 1);
                    workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                    factory.setFanOut(cancelAtRow10, workerFanOut);

                    factory.getAtom().setFanOutRowLimit(5);
                    final PageFrameSequence<AsyncFilterAtom> sequence = factory.execute(
                            sqlExecutionContext,
                            null,
                            descending ? PartitionFrameCursorFactory.ORDER_ASC : PartitionFrameCursorFactory.ORDER_DESC
                    );
                    seqRef.set(sequence);
                    try {
                        sequence.prepareForDispatch();
                        final long cursor = sequence.next(1, false);
                        Assert.assertTrue(cursor > -1);
                        sequence.collect(cursor, false);
                        // Cancelled at row 10: periodic check at countedRowCount == 64 stops before row 200.
                        Assert.assertEquals(64, counted.get());
                    } finally {
                        sequence.await();
                        sequence.reset();
                    }

                    // Remaining limit of 0 skips countRows() completely with 0 rows counted.
                    counted.set(0);
                    factory.getAtom().setFanOutRowLimit(5);
                    final PageFrameSequence<AsyncFilterAtom> sequence2 = factory.execute(
                            sqlExecutionContext,
                            null,
                            descending ? PartitionFrameCursorFactory.ORDER_ASC : PartitionFrameCursorFactory.ORDER_DESC
                    );
                    try {
                        sequence2.prepareForDispatch();
                        factory.getAtom().setFanOutRemainingRowLimit(0);
                        final long cursor = sequence2.next(1, false);
                        Assert.assertTrue(cursor > -1);
                        Assert.assertEquals(0, sequence2.getTask(cursor).getFilteredRows().size());
                        sequence2.collect(cursor, false);
                        Assert.assertEquals(0, counted.get());
                    } finally {
                        sequence2.await();
                        sequence2.reset();
                    }

                    // Cancelling the sequence during filtering makes countRows() see !isActive() on entry
                    // while remainingRowLimit > 0 and skip counting with 0 rows kept.
                    counted.set(0);
                    cancelDuringFilter.set(true);
                    factory.getAtom().setFanOutRowLimit(5);
                    final PageFrameSequence<AsyncFilterAtom> sequence3 = factory.execute(
                            sqlExecutionContext,
                            null,
                            descending ? PartitionFrameCursorFactory.ORDER_ASC : PartitionFrameCursorFactory.ORDER_DESC
                    );
                    seqRef.set(sequence3);
                    try {
                        sequence3.prepareForDispatch();
                        final long cursor = sequence3.next(1, false);
                        Assert.assertTrue(cursor > -1);
                        Assert.assertEquals(0, sequence3.getTask(cursor).getFilteredRows().size());
                        sequence3.collect(cursor, false);
                        Assert.assertEquals(0, counted.get());
                    } finally {
                        cancelDuringFilter.set(false);
                        sequence3.await();
                        sequence3.reset();
                    }
                }
            }
        });
    }

    @Test
    public void testFanOutLimitConcurrentOomFallbackAndSlotWait() throws Exception {
        // Part A: Wave 2 dispatches Frames 1, 2, 3 concurrently. Frame 2 finishes worker counting
        // (storing counted pair [0, 3] on a 1-row partition) before Frame 1 triggers recoverable
        // OOM fallback. The owner falls back on Frame 1, then consumes Frame 2's already-counted
        // pairs without re-counting or corrupting them, and counts Frame 3 on the owner.
        withPool0((_, _, context) -> {
            execute("CREATE TABLE tmix (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tmix VALUES
                    (1, ARRAY[1.0], '2024-01-01T00:00:00.000000Z'),
                    (2, ARRAY[2.0, 2.1, 2.2], '2024-01-02T00:00:00.000000Z'),
                    (3, ARRAY[3.0], '2024-01-03T00:00:00.000000Z'),
                    (4, ARRAY[4.0], '2024-01-04T00:00:00.000000Z')
                    """);
            final RecordCursorFactory base = select("SELECT * FROM tmix", context);
            final AsyncFilteredRecordCursorFactory factory;
            try {
                factory = new AsyncFilteredRecordCursorFactory(
                        engine,
                        configuration,
                        engine.getMessageBus(),
                        base,
                        BooleanConstant.TRUE,
                        new IntHashSet(),
                        () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                        null,
                        ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "true", 0, 0),
                        null,
                        0,
                        2,
                        false
                );
            } catch (Throwable th) {
                Misc.free(base);
                throw th;
            }
            try (factory) {
                final int idIndex = factory.getMetadata().getColumnIndex("id");
                final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                final int arrType = factory.getMetadata().getColumnType(arrIndex);
                final AtomicBoolean frame1FailedOnce = new AtomicBoolean();
                final AtomicInteger frame2Evaluations = new AtomicInteger();
                final CountDownLatch frame2InsideCountRow = new CountDownLatch(1);
                final ArrayColumn arrColumn = ArrayColumn.newInstance(arrIndex, arrType);

                final RecordFanOut sharedBehavior = record -> {
                    final int id = record.getInt(idIndex);
                    if (id == 2) {
                        frame2Evaluations.incrementAndGet();
                        frame2InsideCountRow.countDown();
                        return 3;
                    }
                    if (id == 3 && frame1FailedOnce.compareAndSet(false, true)) {
                        try {
                            Assert.assertTrue(frame2InsideCountRow.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        throw CairoException.nonCritical().setOutOfMemory(true).put("synthetic wave2 oom");
                    }
                    return 1;
                };

                factory.setFanOutLimit(LongConstant.newInstance(-6));
                final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, sharedBehavior, 2);
                for (int slot = 0; slot < 2; slot++) {
                    final ArrayFunction slotArrayFunc = new ArrayFunction() {
                        @Override
                        public ArrayView getArray(Record rec) {
                            final int id = rec.getInt(idIndex);
                            if (id == 2) {
                                frame2Evaluations.incrementAndGet();
                                frame2InsideCountRow.countDown();
                                return arrColumn.getArray(rec);
                            }
                            if (id == 3 && frame1FailedOnce.compareAndSet(false, true)) {
                                try {
                                    Assert.assertTrue(frame2InsideCountRow.await(30, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(e);
                                }
                                throw CairoException.nonCritical().setOutOfMemory(true).put("synthetic wave2 oom");
                            }
                            return arrColumn.getArray(rec);
                        }

                        @Override
                        public int getType() {
                            return arrType;
                        }
                    };
                    final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                    functions.add(slotArrayFunc);
                    final ObjList<UnnestSource> sources = new ObjList<>();
                    sources.add(new ArrayUnnestSource(slotArrayFunc));
                    workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                }
                factory.setFanOut(sharedBehavior, workerFanOut);

                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        final StringBuilder ids = new StringBuilder();
                        while (cursor.hasNext()) {
                            if (!ids.isEmpty()) {
                                ids.append(',');
                            }
                            ids.append(cursor.getRecord().getInt(idIndex));
                        }
                        Assert.assertEquals("1,2,3,4", ids.toString());
                        cursor.toTop();
                    }
                }
                Assert.assertTrue(frame1FailedOnce.get());
                Assert.assertEquals(1, frame2Evaluations.get());
                Assert.assertEquals(0, workerFanOut.getLocks().getAcquiredSlotCount());
            }
        }, 2, 2);

        // Part B: A second worker waiting in acquireSlot() when the first worker hits recoverable
        // OOM and clears its slot re-checks isWorkerOomFallback after acquiring the slot and skips
        // counting without invoking the cleared UnnestFanOut.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tslot (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tslot VALUES
                    (1, ARRAY[1.0], '2024-01-01T00:00:00.000000Z'),
                    (2, ARRAY[2.0], '2024-01-02T00:00:00.000000Z')
                    """);
            final RecordCursorFactory base = select("SELECT * FROM tslot");
            final AsyncFilteredRecordCursorFactory factory;
            try {
                factory = new AsyncFilteredRecordCursorFactory(
                        engine,
                        configuration,
                        engine.getMessageBus(),
                        base,
                        BooleanConstant.TRUE,
                        new IntHashSet(),
                        () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                        null,
                        ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "true", 0, 0),
                        null,
                        0,
                        1,
                        false
                );
            } catch (Throwable th) {
                Misc.free(base);
                throw th;
            }
            try (factory) {
                final int arrIndex = factory.getMetadata().getColumnIndex("arr");
                final int arrType = factory.getMetadata().getColumnType(arrIndex);
                final AtomicInteger slot0Calls = new AtomicInteger();
                final CountDownLatch slot0Held = new CountDownLatch(1);
                final CountDownLatch thread2Spinning = new CountDownLatch(1);
                final ArrayFunction slot0Func = new ArrayFunction() {
                    @Override
                    public ArrayView getArray(Record rec) {
                        slot0Calls.incrementAndGet();
                        slot0Held.countDown();
                        try {
                            Assert.assertTrue(thread2Spinning.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        throw CairoException.nonCritical().setOutOfMemory(true).put("synthetic slot wait oom");
                    }

                    @Override
                    public int getType() {
                        return arrType;
                    }
                };
                final ObjList<io.questdb.cairo.sql.Function> functions = new ObjList<>();
                functions.add(slot0Func);
                final ObjList<UnnestSource> sources = new ObjList<>();
                sources.add(new ArrayUnnestSource(slot0Func));
                final RecordFanOut ownerFanOut = record -> 1;
                factory.setFanOutLimit(LongConstant.newInstance(-2));
                final AsyncFilterFanOut workerFanOut = new AsyncFilterFanOut(configuration, ownerFanOut, 1);
                workerFanOut.addWorkerFanOut(new UnnestFanOut(functions, sources));
                factory.setFanOut(ownerFanOut, workerFanOut);
                factory.getAtom().setFanOutRowLimit(2);

                final PageFrameSequence<AsyncFilterAtom> sequence = factory.execute(
                        sqlExecutionContext,
                        null,
                        PartitionFrameCursorFactory.ORDER_DESC
                );
                try {
                    sequence.prepareForDispatch();
                    try (
                            PageFrameReduceTask task0 = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
                            PageFrameReduceTask task1 = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
                            PageFrameMemoryRecord rec0 = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                            PageFrameMemoryRecord rec1 = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
                    ) {
                        task0.of(sequence, 0, false);
                        task0.populateFrameMemory();
                        task0.getFilteredRows().add(0);

                        task1.of(sequence, 1, false);
                        task1.populateFrameMemory();
                        task1.getFilteredRows().add(0);

                        final AtomicReference<Throwable> thread1Error = new AtomicReference<>();
                        final Thread thread1 = new Thread(() -> {
                            try {
                                workerFanOut.countRows(0, false, rec0, task0, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                            } catch (Throwable th) {
                                thread1Error.set(th);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        final SqlExecutionCircuitBreaker signalOnSpinBreaker = new AtomicBooleanCircuitBreaker(engine) {
                            @Override
                            public void statefulThrowExceptionIfTrippedOrYield() {
                                thread2Spinning.countDown();
                            }
                        };
                        thread1.start();
                        try {
                            Assert.assertTrue(slot0Held.await(30, TimeUnit.SECONDS));
                            workerFanOut.countRows(1, false, rec1, task1, signalOnSpinBreaker);
                            thread1.join();
                        } finally {
                            thread2Spinning.countDown();
                            thread1.join();
                        }
                        if (thread1Error.get() != null) {
                            throw new AssertionError(thread1Error.get());
                        }
                        Assert.assertEquals(1, slot0Calls.get());
                        Assert.assertFalse(task0.isFanOutCounted());
                        Assert.assertFalse(task1.isFanOutCounted());
                        Assert.assertEquals(1, task0.getFilteredRows().size());
                        Assert.assertEquals(1, task1.getFilteredRows().size());
                        Assert.assertEquals(0, workerFanOut.getLocks().getAcquiredSlotCount());
                    }
                } finally {
                    sequence.await();
                    sequence.reset();
                }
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
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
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
                        .returns("x\tv\n6\t6.0\n7\t7.0\n");
            }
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
    public void testDelegatingContextCompileProbeWithPool() throws Exception {
        withPool((_, compiler, context) -> {
            final int savedJitMode = context.getJitMode();
            final long now0300 = Micros.toMicros(2024, 1, 2, 3, 0);
            final long now1200 = Micros.toMicros(2024, 1, 2, 12, 0);
            try {
                execute(
                        compiler,
                        """
                                CREATE TABLE t AS (
                                    SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 3_600_000_000L) ts,
                                           CASE WHEN x % 2 = 1 THEN 'a' ELSE 'b' END::SYMBOL s,
                                           x::INT v
                                    FROM long_sequence(24)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """,
                        context
                );
                execute(
                        compiler,
                        "CREATE TABLE t_wal (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL",
                        context
                );
                execute(
                        compiler,
                        """
                                INSERT INTO t_wal VALUES
                                    ('2024-01-01T10:00:00.000000Z', 1),
                                    ('2024-01-02T10:00:00.000000Z', 2),
                                    ('2024-01-03T10:00:00.000000Z', 3)
                                """,
                        context
                );
                drainWalQueue();

                // 1. JIT filter compile probe (SqlCodeGenerator)
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                setCurrentMicros(now0300);
                currentMicros = now1200;
                final String jitSql = "SELECT count() FROM t WHERE ts IN '$today + 570m..$now' AND s = 'a'";
                try (RecordCursorFactory factory = compiler.compile(jitSql, context).getRecordCursorFactory()) {
                    Assert.assertFalse(context.isCompileProbe());
                    context.initNow();
                    planSink.of(factory, context);
                    TestUtils.assertContains(planSink.getSink(), JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
                    assertFactory(factory)
                            .withContext(context)
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n2\n");
                    setCurrentMicros(now0300);
                    try (RecordCursor ignored = factory.getCursor(context)) {
                        Assert.fail("expected strict execution failure at 03:00 for: " + jitSql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date range: start is after end");
                    }
                }

                // 2. Multi-key ORDER BY ... LIMIT compile probe (SqlOptimiser)
                setCurrentMicros(now0300);
                currentMicros = now1200;
                final String limitSql = "SELECT ts, v FROM t ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 570m..$now' THEN 3 ELSE 1 END";
                try (RecordCursorFactory factory = compiler.compile(limitSql, context).getRecordCursorFactory()) {
                    Assert.assertFalse(context.isCompileProbe());
                    context.initNow();
                    assertFactory(factory)
                            .withContext(context)
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-02T23:00:00.000000Z\t24
                                    2024-01-02T22:00:00.000000Z\t23
                                    2024-01-02T21:00:00.000000Z\t22
                                    """);
                    setCurrentMicros(now0300);
                    try (RecordCursor ignored = factory.getCursor(context)) {
                        Assert.fail("expected strict execution failure at 03:00 for: " + limitSql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date range: start is after end");
                    }
                }

                // 3. WAL ALTER TABLE ... DROP PARTITION WHERE compile probe (SqlCompilerImpl)
                setCurrentMicros(now0300);
                execute(compiler, "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '$today + 570m..$now'", context);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
                Assert.assertFalse(context.isCompileProbe());
                execute(compiler, "ALTER TABLE t_wal DROP PARTITION WHERE ts NOT IN '$today + 570m..$now'", context);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
                Assert.assertFalse(context.isCompileProbe());
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t_wal")));
                assertQuery("SELECT count() FROM t_wal")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n3\n");

                // Direct delegation, nested probe preservation, and reset() propagation
                Assert.assertFalse(context.isCompileProbe());
                context.setCompileProbe(true);
                Assert.assertTrue(context.isCompileProbe());
                Assert.assertTrue(sqlExecutionContext.isCompileProbe());
                setCurrentMicros(now0300);
                currentMicros = now1200;
                try (RecordCursorFactory ignored = compiler.compile(limitSql, context).getRecordCursorFactory()) {
                    Assert.assertTrue(context.isCompileProbe());
                    Assert.assertTrue(sqlExecutionContext.isCompileProbe());
                }
                context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, context.getTickEvaluationMode());
                Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, sqlExecutionContext.getTickEvaluationMode());
                setCurrentMicros(now0300);
                compiler.compile("ALTER TABLE t_wal DROP PARTITION WHERE ts IN '$today + 570m..$now'", context);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, context.getTickEvaluationMode());
                Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, sqlExecutionContext.getTickEvaluationMode());
                context.reset();
                Assert.assertFalse(context.isCompileProbe());
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                context.setCompileProbe(true);
                context.setCompileProbe(false);
                Assert.assertFalse(context.isCompileProbe());
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER);
                context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
            } finally {
                context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                context.setCompileProbe(false);
                context.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDelegatingContextWorkerCloneDeferralWithPool() throws Exception {
        withPool((_, compiler, context) -> {
            final int savedJitMode = context.getJitMode();
            final long now = Micros.toMicros(2025, 1, 20, 12, 0);
            try {
                setCurrentMicros(now);
                execute(
                        compiler,
                        """
                                CREATE TABLE t AS (
                                    SELECT x,
                                           CASE WHEN x % 2 = 0 THEN 'aa' ELSE 'bb' END s,
                                           timestamp_sequence('2025-01-20T08:30:00.000000Z', 600_000_000L) ts2,
                                           timestamp_sequence('2025-01-20T08:30:00.000000Z', 600_000_000L) ts
                                    FROM long_sequence(20)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """,
                        context
                );
                final String[][] cases = {
                        {
                                "SELECT x FROM t WHERE s ~ 'a.*' AND ts2 IN '[$today-1000d..$today]T09:00;1h'",
                                "x\n4\n6\n8\n",
                                "false"
                        },
                        {
                                "SELECT sum(x) FROM t WHERE s ~ 'a.*' AND ts2 IN '[$today-1000d..$today]T09:00;1h'",
                                "sum\n18\n",
                                "true"
                        },
                        {
                                "SELECT x FROM t WHERE ts2 IN '[$today-1000d..$today]T09:00;1h'",
                                "x\n4\n5\n6\n7\n8\n9\n",
                                "false"
                        },
                        {
                                "SELECT x FROM t WHERE s ~ 'b.*' AND x = (SELECT max(x) FROM t WHERE ts IN '[$today-1000d..$today]T09:00;1h')",
                                "x\n9\n",
                                "false"
                        }
                };
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(mode);
                    for (String[] tc : cases) {
                        final String sql = tc[0];
                        final String expected = tc[1];
                        final boolean isAggregate = Boolean.parseBoolean(tc[2]);
                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            Assert.assertFalse(context.isCompilingWorkerClone());
                            Assert.assertEquals(
                                    "compile validate() count for " + sql + " [jitMode=" + mode + ']',
                                    1,
                                    CompiledTickExpression.getValidateCallCountForTesting() - valBefore
                            );
                            final long expectedOpenEvals = factory.usesCompiledFilter() ? 2 : 1;
                            final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            }
                            Assert.assertEquals(
                                    "cursor open evaluate() count for " + sql + " [jitMode=" + mode + ']',
                                    expectedOpenEvals,
                                    CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore
                            );
                            if (isAggregate) {
                                assertFactory(factory)
                                        .withContext(context)
                                        .noRandomAccess()
                                        .expectSize()
                                        .returns(expected);
                            } else {
                                assertFactory(factory)
                                        .withContext(context)
                                        .returns(expected);
                            }
                        }
                    }
                }

                // Direct delegation and reset() propagation
                Assert.assertFalse(context.isCompilingWorkerClone());
                context.setCompilingWorkerClone(true);
                Assert.assertTrue(context.isCompilingWorkerClone());
                Assert.assertTrue(sqlExecutionContext.isCompilingWorkerClone());
                context.reset();
                Assert.assertFalse(context.isCompilingWorkerClone());
                Assert.assertFalse(sqlExecutionContext.isCompilingWorkerClone());
                context.setCompilingWorkerClone(true);
                context.setCompilingWorkerClone(false);
                Assert.assertFalse(context.isCompilingWorkerClone());
                Assert.assertFalse(sqlExecutionContext.isCompilingWorkerClone());
            } finally {
                context.setCompilingWorkerClone(false);
                context.setJitMode(savedJitMode);
                setCurrentMicros(-1);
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
    public void testJitLeanFilterJoinsWithWorkers() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        // Reuses compiled parallel WINDOW JOIN (fast and standard) and HORIZON JOIN projection
        // factories across 72 hourly frames with 4 workers over Europe/London's fall-back day so
        // the owner thread refreshes the lean selector slot before workers reduce frames.
        withPool(
                (_, compiler, context) -> {
                    try {
                        execute(
                                compiler,
                                """
                                        CREATE TABLE x AS (
                                            SELECT
                                                x::INT k,
                                                CASE WHEN x % 2 = 1 THEN 'a' ELSE 'b' END::SYMBOL s,
                                                (x % 2)::INT grp,
                                                timestamp_sequence('2024-10-26'::TIMESTAMP, 30_000_000) tm,
                                                timestamp_sequence('2024-10-26'::TIMESTAMP, 30_000_000) ts
                                            FROM long_sequence(8_640)
                                        ) TIMESTAMP(ts) PARTITION BY HOUR
                                        """,
                                context
                        );
                        execute(
                                compiler,
                                "CREATE TABLE p (s SYMBOL, grp INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                                context
                        );
                        execute(
                                compiler,
                                """
                                        INSERT INTO p VALUES
                                        ('a', 1, 10.0, '2024-10-25T00:00:00.000000Z'),
                                        ('b', 0, 20.0, '2024-10-25T00:00:00.000000Z')
                                        """,
                                context
                        );

                        final String fastWindowJoinQuery = """
                                SELECT t.k, sum(p.v) sv
                                FROM x t
                                WINDOW JOIN p ON (t.s = p.s)
                                RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING INCLUDE PREVAILING
                                WHERE t.tm IN '$todayT01:30@Europe/London'
                                """;
                        final String standardWindowJoinQuery = """
                                SELECT t.k, sum(p.v) sv
                                FROM x t
                                WINDOW JOIN p ON (t.grp = p.grp)
                                RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING INCLUDE PREVAILING
                                WHERE t.tm IN '$todayT01:30@Europe/London'
                                """;
                        final String horizonProjectionQuery = """
                                SELECT t.k, h.offset, p.v
                                FROM x t
                                HORIZON JOIN p ON (t.s = p.s)
                                LIST (0s) AS h
                                WHERE t.tm IN '$todayT01:30@Europe/London'
                                """;

                        final long[] nows = {
                                Micros.toMicros(2024, 10, 26, 12, 0),
                                Micros.toMicros(2024, 10, 27, 12, 0),
                                Micros.toMicros(2024, 10, 28, 12, 0)
                        };
                        final boolean[] isLeanExpected = {true, false, true};
                        final String[] windowExpected = {
                                "k\tsv\n61\t10.0\n62\t20.0\n",
                                "k\tsv\n2941\t10.0\n2942\t20.0\n3061\t10.0\n3062\t20.0\n",
                                "k\tsv\n5941\t10.0\n5942\t20.0\n"
                        };
                        final String[] horizonExpected = {
                                "k\toffset\tv\n61\t0\t10.0\n62\t0\t20.0\n",
                                "k\toffset\tv\n2941\t0\t10.0\n2942\t0\t20.0\n3061\t0\t10.0\n3062\t0\t20.0\n",
                                "k\toffset\tv\n5941\t0\t10.0\n5942\t0\t20.0\n"
                        };

                        // Verify 4-worker parallel plans.
                        setCurrentMicros(nows[0]);
                        assertQuery(fastWindowJoinQuery)
                                .withContext(context)
                                .noLeakCheck()
                                .noRandomAccess()
                                .withPlanContaining("Async Window Fast Join workers: 4")
                                .returns(windowExpected[0]);
                        assertQuery(standardWindowJoinQuery)
                                .withContext(context)
                                .noLeakCheck()
                                .noRandomAccess()
                                .withPlanContaining("Async Window Join workers: 4")
                                .returns(windowExpected[0]);
                        assertQuery(horizonProjectionQuery)
                                .withContext(context)
                                .noLeakCheck()
                                .noRandomAccess()
                                .withPlanContaining("Async JIT Horizon Join Projection workers: 4")
                                .returns(horizonExpected[0]);

                        // Reuse each compiled factory across lean -> full -> lean and full -> lean -> full.
                        final int[][] schedules = {{0, 1, 2}, {1, 2, 1}};
                        for (int[] order : schedules) {
                            setCurrentMicros(nows[order[0]]);
                            try (
                                    RecordCursorFactory fastFactory = CairoEngine.select(compiler, fastWindowJoinQuery, context);
                                    RecordCursorFactory standardFactory = CairoEngine.select(compiler, standardWindowJoinQuery, context);
                                    RecordCursorFactory horizonFactory = CairoEngine.select(compiler, horizonProjectionQuery, context)
                            ) {
                                final AsyncWindowJoinFastRecordCursorFactory fastJoin =
                                        findFactory(fastFactory, AsyncWindowJoinFastRecordCursorFactory.class);
                                final AsyncWindowJoinRecordCursorFactory standardJoin =
                                        findFactory(standardFactory, AsyncWindowJoinRecordCursorFactory.class);
                                final AsyncHorizonJoinProjectionRecordCursorFactory horizonJoin =
                                        findFactory(horizonFactory, AsyncHorizonJoinProjectionRecordCursorFactory.class);
                                final AsyncWindowJoinAtom fastAtom = fastJoin.getAtom();
                                final AsyncWindowJoinAtom standardAtom = standardJoin.getAtom();
                                final AsyncHorizonJoinProjectionAtom horizonAtom = (AsyncHorizonJoinProjectionAtom) horizonJoin.getAtom();
                                Assert.assertNotNull(fastAtom.getCompiledMasterFilter());
                                Assert.assertNotNull(standardAtom.getCompiledMasterFilter());
                                Assert.assertTrue(horizonFactory.usesCompiledFilter());
                                Assert.assertNotNull(horizonAtom.getCompiledFilter());

                                for (int idx : order) {
                                    setCurrentMicros(nows[idx]);

                                    assertFactory(fastFactory)
                                            .withContext(context)
                                            .noRandomAccess()
                                            .returns(windowExpected[idx]);
                                    assertLeanSelected(
                                            fastAtom.getCompiledMasterFilter(),
                                            fastAtom.getBindVarMemory().getAddress(),
                                            fastAtom.getBindVarFunctions().size(),
                                            nows[idx],
                                            isLeanExpected[idx]
                                    );

                                    assertFactory(standardFactory)
                                            .withContext(context)
                                            .noRandomAccess()
                                            .returns(windowExpected[idx]);
                                    assertLeanSelected(
                                            standardAtom.getCompiledMasterFilter(),
                                            standardAtom.getBindVarMemory().getAddress(),
                                            standardAtom.getBindVarFunctions().size(),
                                            nows[idx],
                                            isLeanExpected[idx]
                                    );

                                    assertFactory(horizonFactory)
                                            .withContext(context)
                                            .noRandomAccess()
                                            .returns(horizonExpected[idx]);
                                    assertLeanSelected(
                                            horizonAtom.getCompiledFilter(),
                                            horizonAtom.getBindVarMemory().getAddress(),
                                            horizonAtom.getBindVarFunctions().size(),
                                            nows[idx],
                                            isLeanExpected[idx]
                                    );
                                }
                            }
                        }
                    } finally {
                        setCurrentMicros(-1);
                    }
                }
        );
    }

    @Test
    public void testJitLeanFilterOuterJoinScanFilterWithWorkers() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        // A RIGHT or FULL OUTER JOIN filters the scan of the side that it extends with nulls by a
        // WHERE conjunct that reads only that side, behind a guard, here with the JIT. The filter
        // checks the slot at 01:30 in London with the lean function on the days around
        // 2024-10-27, when London repeats 01:00 to 02:00, and with the full one on that day. One
        // row a minute from 2024-10-26, with k = 1 at midnight, makes one row of each occurrence
        // of the slot.
        withPool(
                (_, compiler, sqlExecutionContext) -> {
                    execute(
                            compiler,
                            """
                                    CREATE TABLE x AS (
                                        SELECT x k,
                                               CASE WHEN x % 2 = 1 THEN 'a' ELSE 'b' END::SYMBOL s,
                                               timestamp_sequence('2024-10-26'::TIMESTAMP, 60_000_000) tm,
                                               timestamp_sequence('2024-10-26'::TIMESTAMP, 60_000_000) ts
                                        FROM long_sequence(4_320)
                                    ) TIMESTAMP(ts) PARTITION BY HOUR
                                    """,
                            sqlExecutionContext
                    );
                    // A NULL bind variable keeps the guard from rejecting the rows that the join
                    // extends with nulls, and matches no symbol of x.
                    final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
                    bindVariableService.clear();
                    bindVariableService.setStr(0, null);
                    // 00:30Z on 2024-10-26, 00:30Z and 01:30Z on 2024-10-27, and 01:30Z on 2024-10-28
                    final long[] nows = {
                            Micros.toMicros(2024, 10, 26, 12, 0),
                            Micros.toMicros(2024, 10, 27, 12, 0),
                            Micros.toMicros(2024, 10, 28, 12, 0)
                    };
                    final String[] expected = {
                            "k\tk1\n31\t31\n",
                            "k\tk1\n1471\t1471\n1531\t1531\n",
                            "k\tk1\n2971\t2971\n"
                    };
                    try {
                        for (String join : new String[]{"RIGHT", "FULL OUTER"}) {
                            final String query = "SELECT a.k, b.k FROM x a " + join + " JOIN x b ON a.ts = b.ts"
                                    + " WHERE a.tm IN '$todayT01:30@Europe/London' OR a.s = $1 ORDER BY a.k";
                            setCurrentMicros(nows[0]);
                            assertQuery(query)
                                    .withContext(sqlExecutionContext)
                                    .noLeakCheck()
                                    .withPlanContaining("Conditional Filter", "Async JIT Filter workers: 4")
                                    .returns(expected[0]);

                            // Reuse the compiled factory across lean -> full -> lean clocks.
                            try (RecordCursorFactory factory = CairoEngine.select(compiler, query, sqlExecutionContext)) {
                                for (int i = 0; i < nows.length; i++) {
                                    setCurrentMicros(nows[i]);
                                    assertFactory(factory)
                                            .withContext(sqlExecutionContext)
                                            .returns(expected[i]);
                                }
                            }
                        }
                    } finally {
                        bindVariableService.clear();
                        setCurrentMicros(-1);
                    }
                }
        );
    }

    @Test
    public void testJitLeanFilterWithWorkers() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        // The cursor fills the last bind variable slot before it publishes the frames, and the
        // workers run the lean filter, with one range check, or the full one, with three, by it.
        // London repeats 01:00 to 02:00 on 2024-10-27, which splits the slot at 01:30 in two, so the
        // full filter runs on that day, and the lean one on the days around it. One row a second from
        // 2024-10-26, with k = 1 at midnight, makes 60 rows of each occurrence of the slot.
        withPool(
                (_, compiler, sqlExecutionContext) -> {
                    execute(
                            compiler,
                            "CREATE TABLE x AS (SELECT x k, timestamp_sequence('2024-10-26'::TIMESTAMP, 1_000_000) tm, " +
                                    "timestamp_sequence('2024-10-26'::TIMESTAMP, 1_000_000) ts FROM long_sequence(259_200)) " +
                                    "TIMESTAMP(ts) PARTITION BY HOUR",
                            sqlExecutionContext
                    );
                    final String filter = " FROM x WHERE tm IN '$todayT01:30@Europe/London'";
                    final String groupByQuery = "SELECT count(), sum(k)" + filter;
                    final String countQuery = "SELECT count()" + filter;
                    final String limitQuery = "SELECT k" + filter + " LIMIT 2";
                    // 00:30Z on 2024-10-26, 00:30Z and 01:30Z on 2024-10-27, and 01:30Z on 2024-10-28
                    final long[] nows = {
                            Micros.toMicros(2024, 10, 26, 12, 0),
                            Micros.toMicros(2024, 10, 27, 12, 0),
                            Micros.toMicros(2024, 10, 28, 12, 0)
                    };
                    final boolean[] isLeanExpected = {true, false, true};
                    final long[] counts = {60, 120, 60};
                    final long[] sums = {109_830, 10_803_660, 10_693_830};
                    final String[] firstRows = {
                            "k\n1801\n1802\n",
                            "k\n88201\n88202\n",
                            "k\n178201\n178202\n"
                    };
                    for (int i = 0; i < nows.length; i++) {
                        setCurrentMicros(nows[i]);
                        assertQuery(groupByQuery)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("Async JIT Group By workers: 4")
                                .returns("count\tsum\n" + counts[i] + "\t" + sums[i] + "\n");
                        assertQuery(countQuery)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("Count", "Async JIT Filter workers: 4")
                                .returns("count\n" + counts[i] + "\n");
                        assertQuery(limitQuery)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .withPlanContaining("Async JIT Filter workers: 4")
                                .returns(firstRows[i]);
                    }

                    // Reuse each compiled factory across lean -> full -> lean clocks with workers
                    // so the test checks that the cursor flips the lean selector slot before
                    // publishing frames.
                    setCurrentMicros(nows[0]);
                    try (
                            RecordCursorFactory groupByFactory = CairoEngine.select(compiler, groupByQuery, sqlExecutionContext);
                            RecordCursorFactory countFactory = CairoEngine.select(compiler, countQuery, sqlExecutionContext);
                            RecordCursorFactory limitFactory = CairoEngine.select(compiler, limitQuery, sqlExecutionContext)
                    ) {
                        Assert.assertTrue(groupByFactory.usesCompiledFilter());
                        final RecordCursorFactory countJitFactory = findCompiledFilterFactory(countFactory);
                        final RecordCursorFactory limitJitFactory = findCompiledFilterFactory(limitFactory);
                        Assert.assertTrue(containsFactory(countFactory, AsyncJitFilteredRecordCursorFactory.class));
                        Assert.assertTrue(containsFactory(limitFactory, AsyncJitFilteredRecordCursorFactory.class));

                        for (int i = 0; i < nows.length; i++) {
                            setCurrentMicros(nows[i]);
                            assertFactory(groupByFactory)
                                    .withContext(sqlExecutionContext)
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\tsum\n" + counts[i] + "\t" + sums[i] + "\n");

                            assertFactory(countFactory)
                                    .withContext(sqlExecutionContext)
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n" + counts[i] + "\n");
                            assertLeanSelected(countJitFactory, nows[i], isLeanExpected[i]);

                            assertFactory(limitFactory)
                                    .withContext(sqlExecutionContext)
                                    .returns(firstRows[i]);
                            assertLeanSelected(limitJitFactory, nows[i], isLeanExpected[i]);
                        }
                    }
                }
        );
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
            try (RecordCursorFactory base = select("tseq")) {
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
            try (RecordCursorFactory base = select("tseq")) {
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
            try (RecordCursorFactory base = select("tsub")) {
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

    private static void assertLeanSelected(
            CompiledFilter compiledFilter,
            long varsAddress,
            int varsSize,
            long micros,
            boolean isLeanExpected
    ) {
        Assert.assertEquals(
                "lean at " + Micros.toString(micros),
                isLeanExpected,
                compiledFilter.isLeanSelected(varsAddress, varsSize)
        );
    }

    private static void assertLeanSelected(RecordCursorFactory jitFactory, long micros, boolean isLeanExpected) {
        assertLeanSelected(
                jitFactory.getCompiledFilter(),
                jitFactory.getBindVarMemory().getAddress(),
                jitFactory.getBindVarFunctions().size(),
                micros,
                isLeanExpected
        );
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

    private static RecordCursorFactory findCompiledFilterFactory(RecordCursorFactory factory) {
        while (factory != null) {
            if (factory.getCompiledFilter() != null) {
                return factory;
            }
            factory = factory.getBaseFactory();
        }
        Assert.fail("expected a factory with a compiled JIT filter");
        return null;
    }

    private static <T extends RecordCursorFactory> T findFactory(RecordCursorFactory factory, Class<T> factoryClass) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (factoryClass.isInstance(f)) {
                return factoryClass.cast(f);
            }
        }
        Assert.fail("expected " + factoryClass.getSimpleName() + " in factory tree");
        return null;
    }

    private static AsyncFilteredRecordCursorFactory newBackwardScanFilter() throws Exception {
        return newBackwardScanFilter(null);
    }

    // the Java filter of the code generator, which passes every row, over a scan of ta in descending
    // timestamp order
    private static AsyncFilteredRecordCursorFactory newBackwardScanFilter(@Nullable io.questdb.cairo.sql.Function limitLoFunction) throws Exception {
        final RecordCursorFactory base = select("SELECT * FROM ta ORDER BY ts DESC");
        try {
            return new AsyncFilteredRecordCursorFactory(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    base,
                    BooleanConstant.TRUE,
                    new IntHashSet(),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                    null,
                    ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "true", 0, 0),
                    limitLoFunction,
                    0,
                    1,
                    false
            );
        } catch (Throwable th) {
            Misc.free(base);
            throw th;
        }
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
        public byte getTickEvaluationMode() {
            return sqlExecutionContext.getTickEvaluationMode();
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
        public boolean isCompileProbe() {
            return sqlExecutionContext.isCompileProbe();
        }

        @Override
        public boolean isCompilingWorkerClone() {
            return sqlExecutionContext.isCompilingWorkerClone();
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
        public void setCompileProbe(boolean value) {
            sqlExecutionContext.setCompileProbe(value);
        }

        @Override
        public void setCompilingWorkerClone(boolean value) {
            sqlExecutionContext.setCompilingWorkerClone(value);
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
        public void setTickEvaluationMode(byte mode) {
            sqlExecutionContext.setTickEvaluationMode(mode);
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
