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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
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
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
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
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.CharSink;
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

import java.util.Arrays;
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
            final ObjList<Function> workerFilters = new ObjList<>();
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
        TestLatchedCounterFunctionFactory.reset(null);
        try {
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
                        WHERE length(case when test_latched_counter() then 'a' else 'b' end) > 0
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
                        WHERE length((case when test_latched_counter() then 'a' else 'b' end)::symbol) > 0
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
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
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
    public void testSubQueryFilterContexts() throws Exception {
        // A sub-query filter stays parallel in every context that reads a filtered scan, and the parallel operators
        // above it take it over as they take over any parallel filter: GROUP BY, SAMPLE BY, GROUPING SETS, ORDER BY
        // ... LIMIT, WINDOW JOIN, HORIZON JOIN and the slave of a filtered ASOF JOIN. Each query returns the rows of
        // the same query with the sub-query's result written as a literal.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createSubQueryFilterTables(compiler, sqlExecutionContext);
            final String[][] filters = {
                    // the DISTINCT keeps the symbols of grp 1, A and B
                    {"f.sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)", "f.sym IN ('A', 'B')"},
                    // the highest price of dim is 3.0
                    {"f.price > (SELECT price FROM dim ORDER BY price DESC LIMIT 1)", "f.price > 3.0"},
            };
            // a query over the filter, then the fragments of its plan
            final String[][] contexts = {
                    {"SELECT f.ts, f.sym, f.price FROM fact f WHERE %s", "Async Filter workers: 4\n  filter: "},
                    {"SELECT ts, price FROM (SELECT f.ts, f.sym, f.price FROM fact f WHERE %s)", "Async Filter workers: 4"},
                    {"WITH w AS (SELECT f.ts, f.sym, f.price FROM fact f WHERE %s) SELECT * FROM w", "Async Filter workers: 4"},
                    {"SELECT f.ts, f.sym, f.price, d.ts dts FROM (SELECT * FROM fact f WHERE %s) f JOIN dim2 d ON f.sym = d.sym", "Async Filter workers: 4"},
                    {"SELECT d.sym, f.ts, f.price FROM dim2 d JOIN (SELECT * FROM fact f WHERE %s) f ON d.sym = f.sym", "Async Filter workers: 4"},
                    {"SELECT q.ts, q.sym, q.bid, f.price FROM quotes q ASOF JOIN (SELECT * FROM fact f WHERE %s) f ON (sym)", "Filtered AsOf Join Fast\n      filter: "},
                    {"SELECT f.sym, sum(f.price) s, count() c FROM fact f WHERE %s GROUP BY f.sym ORDER BY 1", "Async Group By workers: 4"},
                    {"SELECT ts, count() c, sum(price) s FROM fact f WHERE %s SAMPLE BY 1d", "Async Group By workers: 4"},
                    {"SELECT sym, count() c FROM fact f WHERE %s GROUP BY GROUPING SETS ((sym), ()) ORDER BY 1, 2", "Async Group By workers: 4"},
                    {"SELECT * FROM fact f WHERE %s LATEST ON ts PARTITION BY sym"},
                    {"SELECT f.ts, f.sym, row_number() OVER (PARTITION BY f.sym ORDER BY f.ts) rn FROM fact f WHERE %s", "Async Filter workers: 4"},
                    {"SELECT f.ts, f.sym, f.price FROM fact f WHERE %s ORDER BY f.price DESC, f.ts LIMIT 3", "Async Top K lo: 3 workers: 4"},
                    {"SELECT f.ts, f.sym, f.price FROM fact f WHERE %s LIMIT -3", "Async Filter workers: 4\n  limit: 3"},
                    {"SELECT f.sym, f.price FROM fact f WHERE %1$s UNION SELECT f.sym, f.price FROM fact f WHERE %1$s AND f.qty > 2", "Async Filter workers: 4"},
                    {"SELECT f.sym, f.price FROM fact f WHERE %1$s EXCEPT SELECT f.sym, f.price FROM fact f WHERE %1$s AND f.qty > 2", "Async Filter workers: 4"},
                    {"SELECT f.sym, f.price FROM fact f WHERE %1$s INTERSECT SELECT f.sym, f.price FROM fact f WHERE %1$s AND f.qty > 2", "Async Filter workers: 4"},
                    {
                            "SELECT f.ts, f.sym, f.price, sum(q.bid) sb FROM fact f WINDOW JOIN quotes q ON (sym) "
                                    + "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING WHERE %s",
                            "Async Window Fast Join workers: 4",
                            "master filter: "
                    },
                    {
                            "SELECT h.offset, f.sym, count() c, avg(q.bid) ab FROM fact f HORIZON JOIN quotes q ON (f.sym = q.sym) "
                                    + "LIST (0s, 1s) AS h WHERE %s ORDER BY 1, 2",
                            "Async Horizon Join workers: 4"
                    },
            };
            for (String[] filter : filters) {
                for (String[] context : contexts) {
                    assertSubQueryFilter(
                            compiler,
                            sqlExecutionContext,
                            context[0].formatted(filter[0]),
                            context[0].formatted(filter[1]),
                            Arrays.copyOfRange(context, 1, context.length)
                    );
                }
            }

            // bind variables inside the sub-query and beside it; grp > 0 keeps A and B, grp > -1 keeps A, B and C
            final String bound = "SELECT f.sym, count() c, sum(f.price) s FROM fact f "
                    + "WHERE f.sym IN (SELECT DISTINCT sym FROM dim WHERE grp > $1) AND f.price > $2 GROUP BY f.sym ORDER BY 1";
            final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            bindVariableService.setDouble(1, 1.0);
            assertSubQueryFilter(
                    compiler,
                    sqlExecutionContext,
                    bound,
                    "SELECT f.sym, count() c, sum(f.price) s FROM fact f WHERE f.sym IN ('A', 'B') AND f.price > 1.0 GROUP BY f.sym ORDER BY 1",
                    "Async Group By workers: 4"
            );
            bindVariableService.setInt(0, -1);
            bindVariableService.setDouble(1, 4.0);
            assertSubQueryFilter(
                    compiler,
                    sqlExecutionContext,
                    bound,
                    "SELECT f.sym, count() c, sum(f.price) s FROM fact f WHERE f.sym IN ('A', 'B', 'C') AND f.price > 4.0 GROUP BY f.sym ORDER BY 1",
                    "Async Group By workers: 4"
            );
            bindVariableService.clear();

            // EXPLAIN, with one shared worker, prints the plan the base of this change printed: a parallel filter over
            // the table, the plan of its sub-query under the filter. EXPLAIN opens the cursor, so the IN function has
            // handed its set to the worker's clone.
            assertQuery("SELECT f.ts, f.sym, f.price FROM fact f WHERE f.sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)")
                    .withContext(AbstractCairoTest.sqlExecutionContext)
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: sym in cursor\s
                                Async JIT Group By workers: 1
                                  keys: [sym]
                                  filter: 0<grp
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: dim [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: fact
                            """);
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterContextsStayUnstableWithinExecution() throws Exception {
        // A sub-query filter is stable within a cursor, so it runs parallel, but not within an execution, as the
        // factory of its sub-query proves nothing. A parallel operator that takes it over does not claim to be stable
        // within an execution, as the serial operator over the serial filter it replaced did not, and neither does
        // any factory above it, so the consumers of that claim, such as interval pruning by a scalar sub-query and the
        // stream GROUP BY, decide as they did when the filter ran serially. The table scans below the operator prove
        // their stability, so the walk down the factories stops at them.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createSubQueryFilterTables(compiler, sqlExecutionContext);
            final String[] filters = {
                    "f.sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)",
                    "f.price > (SELECT price FROM dim ORDER BY price DESC LIMIT 1)",
            };
            // a query whose parallel operator takes the filter over, then the fragment of its plan that shows it
            final String[][] contexts = {
                    {"SELECT q.ts, q.sym, q.bid, f.price FROM quotes q ASOF JOIN (SELECT * FROM fact f WHERE %s) f ON (sym)", "Filtered AsOf Join Fast\n      filter: "},
                    {"SELECT f.sym, sum(f.price) s, count() c FROM fact f WHERE %s GROUP BY f.sym ORDER BY 1", "Async Group By workers: 4"},
                    {"SELECT ts, count() c, sum(price) s FROM fact f WHERE %s SAMPLE BY 1d", "Async Group By workers: 4"},
                    {"SELECT f.ts, f.sym, f.price FROM fact f WHERE %s ORDER BY f.price DESC, f.ts LIMIT 3", "Async Top K lo: 3 workers: 4"},
                    {
                            "SELECT f.ts, f.sym, f.price, sum(q.bid) sb FROM fact f WINDOW JOIN quotes q ON (sym) "
                                    + "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING WHERE %s",
                            "Async Window Fast Join workers: 4"
                    },
                    {
                            "SELECT h.offset, f.sym, count() c, avg(q.bid) ab FROM fact f HORIZON JOIN quotes q ON (f.sym = q.sym) "
                                    + "LIST (0s, 1s) AS h WHERE %s ORDER BY 1, 2",
                            "Async Horizon Join workers: 4"
                    },
            };
            for (String filter : filters) {
                for (String[] context : contexts) {
                    final String query = context[0].formatted(filter);
                    assertQuery(query)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .assertsPlanContaining(context[1]);
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        for (RecordCursorFactory f = factory; f != null && !f.supportsPageFrameCursor(); f = f.getBaseFactory()) {
                            Assert.assertFalse(query + ": " + f.getClass().getSimpleName(), f.isStableWithinExecution());
                        }
                    }
                }
            }
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterDataShapes() throws Exception {
        // A sub-query filter runs parallel over an empty table, an interval without rows, a single row and a column
        // of NULLs. The query thread runs the sub-query once per execution even when no page frame reaches a worker,
        // which the counter in the sub-query shows, and every query returns the rows of the sub-query's result
        // written as a literal.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createSubQueryFilterTables(compiler, sqlExecutionContext);
            execute(compiler, "CREATE TABLE src (ts TIMESTAMP)", sqlExecutionContext);
            // test_timestamp_counter(ts)::LONG reads 3 from the row
            execute(compiler, "INSERT INTO src VALUES (3)", sqlExecutionContext);
            execute(compiler, "CREATE TABLE empty_fact (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
            execute(compiler, "CREATE TABLE one_fact AS (SELECT ts, sym, price FROM fact LIMIT 1) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
            execute(compiler, "CREATE TABLE null_fact AS (SELECT ts, NULL::SYMBOL sym, price FROM fact) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
            final String counted = "price::STRING::DOUBLE > (SELECT DISTINCT test_timestamp_counter(ts)::LONG FROM src)";
            final String[][] shapes = {
                    {"SELECT * FROM empty_fact WHERE " + counted, "SELECT * FROM empty_fact WHERE price > 3"},
                    {"SELECT * FROM fact WHERE ts IN '2030' AND " + counted, "SELECT * FROM fact WHERE ts IN '2030' AND price > 3"},
                    {"SELECT * FROM one_fact WHERE " + counted, "SELECT * FROM one_fact WHERE price > 3"},
                    {"SELECT * FROM fact WHERE " + counted, "SELECT * FROM fact WHERE price > 3"},
            };
            for (String[] shape : shapes) {
                final StringSink expected = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, shape[1], expected);
                try (RecordCursorFactory factory = compiler.compile(shape[0], sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(shape[0], containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                    TestTimestampCounterFactory.COUNTER.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                    }
                    Assert.assertEquals("the sub-query runs once per execution: " + shape[0], 1, TestTimestampCounterFactory.COUNTER.get());
                }
            }
            // an all-NULL symbol column matches no set of symbols and the complement of any
            assertSubQueryFilter(
                    compiler,
                    sqlExecutionContext,
                    "SELECT * FROM null_fact WHERE sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)",
                    "SELECT * FROM null_fact WHERE sym IN ('A', 'B')",
                    "Async Filter workers: 4\n  filter: "
            );
            assertSubQueryFilter(
                    compiler,
                    sqlExecutionContext,
                    "SELECT * FROM null_fact WHERE NOT (sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0))",
                    "SELECT * FROM null_fact WHERE sym NOT IN ('A', 'B')",
                    "Async Filter workers: 4\n  filter: "
            );
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterExecutionModes() throws Exception {
        // A sub-query filter runs parallel over native and Parquet partitions, over a table without partitions, with
        // four shared workers and with one, and serially once parallel filters are off. Every run returns the rows of
        // the sub-query's result written as a literal. Both page frame sizes split the table into many frames or
        // read one frame per partition.
        for (int pageFrameMaxRows : new int[]{100, 1_000_000}) {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, pageFrameMaxRows);
            withPool((_, compiler, sqlExecutionContext) -> {
                createSubQueryFilterTables(compiler, sqlExecutionContext);
                execute(compiler, "CREATE TABLE fact_np AS (SELECT * FROM fact)", sqlExecutionContext);
                execute(compiler, "CREATE TABLE fact_pq AS (SELECT * FROM fact) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                execute(compiler, "ALTER TABLE fact_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", sqlExecutionContext);
                final String[][] filters = {
                        {"sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)", "sym IN ('A', 'B')"},
                        {"price > (SELECT price FROM dim ORDER BY price DESC LIMIT 1)", "price > 3.0"},
                };
                for (String table : new String[]{"fact", "fact_np", "fact_pq"}) {
                    for (String[] filter : filters) {
                        final String scan = "SELECT * FROM " + table + " WHERE %s";
                        final String groupBy = "SELECT sym, count() c, sum(price) s FROM " + table + " WHERE %s GROUP BY sym ORDER BY sym";
                        assertSubQueryFilter(
                                compiler,
                                sqlExecutionContext,
                                scan.formatted(filter[0]),
                                scan.formatted(filter[1]),
                                "Async Filter workers: 4\n  filter: "
                        );
                        assertSubQueryFilter(
                                compiler,
                                sqlExecutionContext,
                                groupBy.formatted(filter[0]),
                                groupBy.formatted(filter[1]),
                                "Async Group By workers: 4"
                        );
                        // one shared worker
                        assertSubQueryFilter(
                                compiler,
                                AbstractCairoTest.sqlExecutionContext,
                                scan.formatted(filter[0]),
                                scan.formatted(filter[1]),
                                "Async Filter workers: 1\n  filter: "
                        );
                    }
                }
                sqlExecutionContext.setParallelFilterEnabled(false);
                for (String[] filter : filters) {
                    final String scan = "SELECT * FROM fact WHERE %s";
                    final StringSink expected = new StringSink();
                    TestUtils.printSql(compiler, sqlExecutionContext, scan.formatted(filter[1]), expected);
                    assertQuery(scan.formatted(filter[0]))
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Filter filter: ")
                            .withPlanNotContaining("Async Filter")
                            .returns(expected.toString());
                }
                sqlExecutionContext.setParallelFilterEnabled(true);
                for (String table : new String[]{"fact", "fact_np", "fact_pq", "dim", "dim2", "quotes"}) {
                    execute(compiler, "DROP TABLE " + table, sqlExecutionContext);
                }
                resetTaskCapacities();
            });
        }
    }

    @Test
    public void testSubQueryFilterFactoryReuse() throws Exception {
        // One compiled parallel filter, whose left operand is a cast that gives every worker a clone, runs its
        // sub-query again on every execution: after an INSERT into the sub-query's table, after a new bind value and
        // after a TRUNCATE, it returns the rows of the sub-query's new result written as a literal. A rewind
        // mid-stream repeats the rows of the execution. A DROP and an ADD COLUMN of the sub-query's table fail its
        // next execution as they fail the serial filter of the same query, and the query compiled again returns
        // the reference rows.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createSubQueryFilterTables(compiler, sqlExecutionContext);
            final String query = "SELECT * FROM fact WHERE sym::STRING::SYMBOL IN (SELECT DISTINCT sym FROM dim WHERE grp > $1)";
            final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                assertCursorRows(compiler, sqlExecutionContext, factory, "SELECT * FROM fact WHERE sym IN ('A', 'B')");

                execute(compiler, "INSERT INTO dim VALUES ('2024-01-01T00:00:01.700000Z', 'D', 'D', 1, 4.0)", sqlExecutionContext);
                assertCursorRows(compiler, sqlExecutionContext, factory, "SELECT * FROM fact WHERE sym IN ('A', 'B', 'D')");

                bindVariableService.setInt(0, -1);
                assertCursorRows(compiler, sqlExecutionContext, factory, "SELECT * FROM fact WHERE sym IN ('A', 'B', 'C', 'D')");
                bindVariableService.setInt(0, 0);

                // a rewind mid-stream repeats the rows of the execution
                final StringSink expected = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, "SELECT * FROM fact WHERE sym IN ('A', 'B', 'D')", expected);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 0; i < 10; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    cursor.toTop();
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }

                execute(compiler, "TRUNCATE TABLE dim", sqlExecutionContext);
                assertCursorRows(compiler, sqlExecutionContext, factory, "SELECT * FROM fact WHERE sym = 'none'");
            }

            execute(compiler, "INSERT INTO dim VALUES ('2024-01-01T00:00:00.000000Z', 'A', 'A', 1, 1.0)", sqlExecutionContext);
            for (String change : new String[]{"DROP TABLE dim", "ALTER TABLE dim ADD COLUMN extra INT"}) {
                sqlExecutionContext.setParallelFilterEnabled(false);
                try (RecordCursorFactory serial = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                    sqlExecutionContext.setParallelFilterEnabled(true);
                    try (RecordCursorFactory parallel = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertFalse(containsFactory(serial, AsyncFilteredRecordCursorFactory.class));
                        Assert.assertTrue(containsFactory(parallel, AsyncFilteredRecordCursorFactory.class));
                        execute(compiler, change, sqlExecutionContext);
                        final String serialOutcome = cursorOutcome(serial, sqlExecutionContext);
                        Assert.assertTrue(change + ": " + serialOutcome, serialOutcome.startsWith("error: "));
                        Assert.assertEquals(change, serialOutcome, cursorOutcome(parallel, sqlExecutionContext));
                    }
                }
                if (change.startsWith("DROP")) {
                    execute(
                            compiler,
                            "CREATE TABLE dim (ts TIMESTAMP, sym SYMBOL, vs VARCHAR, grp INT, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    execute(compiler, "INSERT INTO dim VALUES ('2024-01-01T00:00:00.000000Z', 'A', 'A', 1, 1.0)", sqlExecutionContext);
                }
                final StringSink expected = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, "SELECT * FROM fact WHERE sym IN ('A')", expected);
                assertQuery(query)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Async Filter workers: 4\n  filter: ")
                        .returns(expected.toString());
            }
            bindVariableService.clear();
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterFailures() throws Exception {
        // The sub-query of a parallel filter runs in init() of the filter of the query thread, before any page frame
        // goes to a worker. A scalar sub-query of two rows, and text that is not a timestamp, fail the query with the
        // message and position the serial filter reports, and the tables then serve a valid query.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createSubQueryFilterTables(compiler, sqlExecutionContext);
            final String[][] failures = {
                    {"SELECT * FROM fact WHERE price > (SELECT price FROM dim ORDER BY price DESC LIMIT 2)", "scalar sub-query returned more than one row"},
                    {"SELECT * FROM fact WHERE ts2 = (SELECT 'xy' FROM dim ORDER BY price DESC LIMIT 1)", "the cursor selected invalid timestamp value: xy"},
                    {"SELECT * FROM fact WHERE ts2 = (SELECT 'xy'::VARCHAR FROM dim ORDER BY price DESC LIMIT 1)", "the cursor selected invalid timestamp value: xy"},
            };
            for (String[] failure : failures) {
                final int position = failure[0].indexOf("(SELECT") + 1;
                // EXPLAIN opens the cursor, which runs the sub-query, so the factory tells the parallel filter apart
                try (RecordCursorFactory factory = compiler.compile(failure[0], sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(failure[0], containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                }
                assertQuery(failure[0])
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .fails(position, failure[1]);
                sqlExecutionContext.setParallelFilterEnabled(false);
                assertQuery(failure[0])
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .fails(position, failure[1]);
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
            assertSubQueryFilter(
                    compiler,
                    sqlExecutionContext,
                    "SELECT * FROM fact WHERE price > (SELECT price FROM dim ORDER BY price DESC LIMIT 1)",
                    "SELECT * FROM fact WHERE price > 3.0",
                    "Async Filter workers: 4\n  filter: "
            );
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterGates() throws Exception {
        // A sub-query filter reaches the parallel filter at each of its gates: the post-join filter over a WINDOW
        // JOIN ... ON false, the residual of a covering index, a symbol pattern over a covering index, and a symbol
        // pattern over a non-covering index, whose factory filters its scan route in parallel when the residual is
        // thread-safe and gives way to a parallel filter over the table when it is not. With parallel filters off
        // each one runs serially. Every query returns the rows of its sub-query's result written as a literal.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createGateTables(compiler, sqlExecutionContext);
            // the query, its reference, then the fragments of its plan; b.v runs from 2 to 1_000
            final String[][] gates = {
                    {
                            "SELECT a.id, avg(b.v) FROM a WINDOW JOIN b ON false RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING "
                                    + "WHERE 0 < (SELECT v FROM b ORDER BY v DESC LIMIT 1)",
                            "SELECT a.id, avg(b.v) FROM a WINDOW JOIN b ON false RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING",
                            "Async Filter workers: 4\n  filter: 0 [thread-safe] < cursor",
                            "ExtraNullColumnRecord"
                    },
                    {
                            "SELECT s FROM cov WHERE sym = 'alpha' AND length(s) > (SELECT v FROM b ORDER BY v LIMIT 1)",
                            "SELECT s FROM cov WHERE sym = 'alpha' AND length(s) > 2",
                            "Async Filter workers: 4\n      filter: length(s) > cursor",
                            "CoveringIndex on: sym with: s"
                    },
                    {
                            "SELECT s FROM cov WHERE sym ~ 'a.*' AND length(s) > (SELECT v FROM b ORDER BY v LIMIT 1)",
                            "SELECT s FROM cov WHERE sym ~ 'a.*' AND length(s) > 2",
                            "Async Filter workers: 4\n      filter: sym ~ a.* and length(s) > cursor",
                            "AdaptiveSymbolPattern"
                    },
                    {
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND id > (SELECT v FROM b ORDER BY v LIMIT 1)",
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND id > 2",
                            "indexRouteFilter: sym ~ a.* and id [thread-safe] > cursor",
                            "Async Filter workers: 4\n          filter: sym ~ a.* and id [thread-safe] > cursor"
                    },
                    {
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND id::STRING::LONG > (SELECT v FROM b ORDER BY v LIMIT 1)",
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND id > 2",
                            "Async Filter workers: 4\n      filter: (sym ~ a.* and id::string::long > cursor"
                    },
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String[] gate : gates) {
                    assertSubQueryFilter(compiler, sqlExecutionContext, gate[0], gate[1], Arrays.copyOfRange(gate, 2, gate.length));
                }
            }
            sqlExecutionContext.setParallelFilterEnabled(false);
            for (String[] gate : gates) {
                assertQuery(gate[0])
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .assertsPlanContaining("Filter filter: ");
                assertQuery(gate[0])
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Async Filter");
                TestUtils.assertSqlCursors(compiler, sqlExecutionContext, gate[1], gate[0], LOG);
            }
            sqlExecutionContext.setParallelFilterEnabled(true);
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterIsCancellable() throws Exception {
        // A parallel sub-query filter observes a cancellation while the query thread opens its cursor, which runs the
        // sub-query, and while the page frames reduce. Each reports the cancellation and frees what it held, and the
        // next execution of the same factory returns its rows. The context of the query reads its breaker from a
        // holder, so the breaker changes after the cursor opened.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final AtomicReference<SqlExecutionCircuitBreaker> circuitBreaker = new AtomicReference<>(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            final SqlExecutionContext context = new DelegatingSqlExecutionContext() {
                @Override
                public @NotNull SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreaker.get();
                }

                @Override
                public int getSharedQueryWorkerCount() {
                    return 4;
                }
            };
            // trips at every check that throws, as the GROUP BY of the sub-query makes before it reduces a frame
            final SqlExecutionCircuitBreaker openCancelled = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    throw CairoException.queryCancelled(-1);
                }
            };
            // reports the cancelled state the reduce of a page frame reads
            final SqlExecutionCircuitBreaker reduceCancelled = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public int getStateOrYield(long millis, long fd) {
                    return SqlExecutionCircuitBreaker.STATE_CANCELLED;
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                createSubQueryFilterTables(compiler, context);
                final String query = "SELECT * FROM fact WHERE sym::STRING::SYMBOL IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)";
                try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                    Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                    circuitBreaker.set(openCancelled);
                    try (RecordCursor ignore = factory.getCursor(context)) {
                        Assert.fail("opening the cursor must observe the cancellation");
                    } catch (CairoException e) {
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                    }

                    circuitBreaker.set(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        circuitBreaker.set(reduceCancelled);
                        cursor.calculateSize(reduceCancelled, new RecordCursor.Counter());
                        Assert.fail("the reduce of a page frame must observe the cancellation");
                    } catch (CairoException e) {
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                    }

                    circuitBreaker.set(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                    assertCursorRows(compiler, context, factory, "SELECT * FROM fact WHERE sym IN ('A', 'B')");
                }
            }
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterLargeInSet() throws Exception {
        // An IN sub-query of 100_000 distinct values. The query thread copies the set into the filter of every
        // worker, and the parallel filter keeps the rows whose key is even, the keys the sub-query lists.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        withPool((_, compiler, sqlExecutionContext) -> {
            execute(
                    compiler,
                    """
                            CREATE TABLE big AS (
                                SELECT x, ('k' || x)::SYMBOL sym, timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(200_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    sqlExecutionContext
            );
            execute(compiler, "CREATE TABLE keys AS (SELECT ('k' || (x * 2))::VARCHAR k FROM long_sequence(100_000))", sqlExecutionContext);
            assertSubQueryFilter(
                    compiler,
                    sqlExecutionContext,
                    "SELECT x FROM big WHERE sym::STRING::SYMBOL IN (SELECT DISTINCT k FROM keys)",
                    "SELECT x FROM big WHERE x % 2 = 0",
                    "SelectedRecord\n    Async Filter workers: 4\n      filter: "
            );
            assertQuery("SELECT count() c FROM big WHERE sym::STRING::SYMBOL IN (SELECT DISTINCT k FROM keys)")
                    .withContext(sqlExecutionContext)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n100000\n");
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFilterSymbolPatternClonesShareState() throws Exception {
        // A symbol pattern over a covering index, with a residual that is not thread-safe, gives every worker a
        // clone of the prepared filter. The query thread runs the residual's sub-query once and hands its result to
        // each clone, so the counter in the sub-query moves once per execution, not once per clone.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE src (ts TIMESTAMP)", sqlExecutionContext);
            // test_timestamp_counter(ts)::LONG reads 3 from the row
            execute(compiler, "INSERT INTO src VALUES (3)", sqlExecutionContext);
            execute(
                    compiler,
                    "CREATE TABLE cov (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (s), s STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    sqlExecutionContext
            );
            execute(
                    compiler,
                    """
                            INSERT INTO cov
                            SELECT timestamp_sequence('2020-01-01', 60_000_000L), rnd_symbol('alpha', 'beta', 'gamma'), rnd_str(1, 6, 0)
                            FROM long_sequence(1_000)
                            """,
                    sqlExecutionContext
            );
            final String query = "SELECT s FROM cov WHERE sym ~ 'a.*' AND length(s) > (SELECT DISTINCT test_timestamp_counter(ts)::LONG FROM src)";
            assertQuery(query)
                    .withContext(sqlExecutionContext)
                    .noLeakCheck()
                    .assertsPlanContaining("Async Filter workers: 4\n      filter: sym ~ a.* and length(s) > cursor", "AdaptiveSymbolPattern");
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, sqlExecutionContext, "SELECT s FROM cov WHERE sym ~ 'a.*' AND length(s) > 3", expected);
            try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 1; i < 3; i++) {
                    TestTimestampCounterFactory.COUNTER.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                    }
                    Assert.assertEquals("execution " + i + " runs the sub-query once", 1, TestTimestampCounterFactory.COUNTER.get());
                }
            }
            resetTaskCapacities();
        });
    }

    @Test
    public void testSubQueryFiltersUseAsyncFilter() throws Exception {
        // Every kind of sub-query predicate reaches the parallel filter, whatever the factory of its sub-query proves:
        // each runs its sub-query once per cursor on the query thread and hands the result to the filters of the
        // workers. These sub-queries are a DISTINCT, an ORDER BY ... LIMIT over a non-timestamp key and a filtered
        // count, none of which proves itself stable within an execution. Under the JIT and without it, each query
        // returns the rows of the same filter with the sub-query's result written as a literal.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        withPool((_, compiler, sqlExecutionContext) -> {
            createSubQueryFilterTables(compiler, sqlExecutionContext);
            final ObjList<String[]> filters = new ObjList<>();
            // IN over a SYMBOL, STRING and VARCHAR sub-query column, a symbol column, a symbol expression, a negation
            filters.add(new String[]{"sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)", "sym IN ('A', 'B')"});
            filters.add(new String[]{"sym IN (SELECT DISTINCT sym::STRING FROM dim WHERE grp > 0)", "sym IN ('A', 'B')"});
            filters.add(new String[]{"sym IN (SELECT DISTINCT vs FROM dim WHERE grp > 0)", "sym IN ('A', 'B', 'C')"});
            filters.add(new String[]{"substring(sym, 1, 1)::SYMBOL IN (SELECT DISTINCT sym FROM dim WHERE grp > 0)", "sym IN ('A', 'B')"});
            filters.add(new String[]{"NOT (sym IN (SELECT DISTINCT sym FROM dim WHERE grp > 0))", "sym NOT IN ('A', 'B')"});
            // =, < and > over a DOUBLE, an INT and a LONG left operand, each comparing at its own width, and a negation;
            // the highest price of dim is 3.0, in a row of grp 1, and three rows of dim have grp 1
            for (String op : new String[]{"=", "<", ">"}) {
                filters.add(new String[]{"price " + op + " (SELECT price FROM dim ORDER BY price DESC LIMIT 1)", "price " + op + " 3.0"});
                filters.add(new String[]{"q " + op + " (SELECT grp FROM dim ORDER BY price DESC LIMIT 1)", "q " + op + " 1"});
                filters.add(new String[]{"qty " + op + " (SELECT count() FROM dim WHERE grp > 0)", "qty " + op + " 3"});
            }
            filters.add(new String[]{"NOT (price > (SELECT price FROM dim ORDER BY price DESC LIMIT 1))", "price <= 3.0"});
            // TIMESTAMP and TIMESTAMP_NS left operands against TIMESTAMP, TIMESTAMP_NS, STRING and VARCHAR sub-query
            // columns; the row of the highest price has the timestamp 00:00:01
            for (String left : new String[]{"ts2", "ts2n"}) {
                for (String column : new String[]{"ts", "ts::TIMESTAMP_NS", "ts::STRING", "ts::VARCHAR"}) {
                    for (String op : new String[]{"=", "<", ">"}) {
                        filters.add(new String[]{
                                left + ' ' + op + " (SELECT " + column + " FROM dim ORDER BY price DESC LIMIT 1)",
                                left + ' ' + op + " '2024-01-01T00:00:01.000000Z'"
                        });
                    }
                }
            }
            // BETWEEN two sub-queries, whose bounds come reversed (the row of the lowest price is the latest), a
            // sub-query and a constant on either side, and a sub-query and a column on either side
            filters.add(new String[]{
                    "ts2 BETWEEN (SELECT ts FROM dim ORDER BY price LIMIT 1) AND (SELECT ts FROM dim ORDER BY price DESC LIMIT 1)",
                    "ts2 BETWEEN '2024-01-01T00:00:01.000000Z' AND '2024-01-01T00:00:01.500000Z'"
            });
            filters.add(new String[]{
                    "ts2 BETWEEN (SELECT ts FROM dim ORDER BY price DESC LIMIT 1) AND '2024-01-01T00:00:01.200000Z'",
                    "ts2 BETWEEN '2024-01-01T00:00:01.000000Z' AND '2024-01-01T00:00:01.200000Z'"
            });
            filters.add(new String[]{
                    "ts2 BETWEEN '2024-01-01T00:00:00.800000Z' AND (SELECT ts FROM dim ORDER BY price DESC LIMIT 1)",
                    "ts2 BETWEEN '2024-01-01T00:00:00.800000Z' AND '2024-01-01T00:00:01.000000Z'"
            });
            filters.add(new String[]{
                    "ts2 BETWEEN (SELECT ts FROM dim ORDER BY price DESC LIMIT 1) AND ts",
                    "ts2 BETWEEN '2024-01-01T00:00:01.000000Z' AND ts"
            });
            filters.add(new String[]{
                    "ts2 BETWEEN ts AND (SELECT ts FROM dim ORDER BY price DESC LIMIT 1)",
                    "ts2 BETWEEN ts AND '2024-01-01T00:00:01.000000Z'"
            });
            // a boolean sub-query beside a comparison: grp is 1 in the row of the highest price and 0 in the lowest
            filters.add(new String[]{"price > 0 AND (SELECT grp > 0 FROM dim ORDER BY price DESC LIMIT 1)", "price > 0"});
            filters.add(new String[]{"price > 0 AND (SELECT grp > 0 FROM dim ORDER BY price LIMIT 1)", "price < 0"});
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (int i = 0, n = filters.size(); i < n; i++) {
                    final String[] filter = filters.getQuick(i);
                    assertSubQueryFilter(
                            compiler,
                            sqlExecutionContext,
                            "SELECT * FROM fact WHERE " + filter[0],
                            "SELECT * FROM fact WHERE " + filter[1],
                            "Async Filter workers: 4\n  filter: "
                    );
                }
            }

            // the types no sub-query comparison takes keep their routing: an unstable UUID filter stays serial and an
            // IPv4 comparison with a constant runs parallel
            execute(compiler, "CREATE TABLE ids AS (SELECT x id, rnd_uuid4() u, rnd_ipv4() ip FROM long_sequence(100))", sqlExecutionContext);
            assertQuery("SELECT * FROM ids WHERE u = rnd_uuid4()")
                    .withContext(sqlExecutionContext)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Async Filter", "Async JIT Filter");
            // the Async Filter or the Async JIT Filter; a serial Filter prints no workers
            assertQuery("SELECT * FROM ids WHERE ip > '1.2.3.4'")
                    .withContext(sqlExecutionContext)
                    .noLeakCheck()
                    .assertsPlanContaining("Filter workers: ");
            resetTaskCapacities();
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

    @Test
    public void testPreparedSymbolPatternFilterDeterminismFlags() {
        final StubSymbolKeySetProvider detProvider = new StubSymbolKeySetProvider(false, false, true);
        final StubSymbolKeySetProvider nonDetStableProvider = new StubSymbolKeySetProvider(true, false, true);
        final StubSymbolKeySetProvider rndProvider = new StubSymbolKeySetProvider(true, true, false);
        final StubSymbolKeySetProvider detResidual = new StubSymbolKeySetProvider(false, false, true);
        final StubSymbolKeySetProvider nonDetStableResidual = new StubSymbolKeySetProvider(true, false, true);
        final StubSymbolKeySetProvider rndResidual = new StubSymbolKeySetProvider(true, true, false);

        // No residual
        final var detOnly = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(detProvider, null, false, 0);
        Assert.assertFalse(detOnly.isNonDeterministic());
        Assert.assertFalse(detOnly.isRandom());
        Assert.assertTrue(detOnly.isStableWithinExecution());

        final var nonDetProviderOnly = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(nonDetStableProvider, null, false, 0);
        Assert.assertTrue(nonDetProviderOnly.isNonDeterministic());
        Assert.assertFalse(nonDetProviderOnly.isRandom());
        Assert.assertTrue(nonDetProviderOnly.isStableWithinExecution());

        final var rndProviderOnly = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(rndProvider, null, false, 0);
        Assert.assertTrue(rndProviderOnly.isNonDeterministic());
        Assert.assertTrue(rndProviderOnly.isRandom());
        Assert.assertFalse(rndProviderOnly.isStableWithinExecution());

        // With residual
        final var bothDet = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(detProvider, detResidual, false, 0);
        Assert.assertFalse(bothDet.isNonDeterministic());
        Assert.assertFalse(bothDet.isRandom());
        Assert.assertTrue(bothDet.isStableWithinExecution());

        final var nonDetRes = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(detProvider, nonDetStableResidual, false, 0);
        Assert.assertTrue(nonDetRes.isNonDeterministic());
        Assert.assertFalse(nonDetRes.isRandom());
        Assert.assertTrue(nonDetRes.isStableWithinExecution());

        final var rndRes = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(detProvider, rndResidual, false, 0);
        Assert.assertTrue(rndRes.isNonDeterministic());
        Assert.assertTrue(rndRes.isRandom());
        Assert.assertFalse(rndRes.isStableWithinExecution());

        // Stability within a cursor, which the parallel filter gates read: a residual such as a sub-query predicate
        // may be stable within a cursor but not within an execution.
        final StubSymbolKeySetProvider cursorStableResidual = new StubSymbolKeySetProvider(false, false, false, true);
        final StubSymbolKeySetProvider cursorStableProvider = new StubSymbolKeySetProvider(false, false, false, true);
        Assert.assertTrue(detOnly.isStableWithinCursor());
        Assert.assertFalse(rndProviderOnly.isStableWithinCursor());
        Assert.assertTrue(bothDet.isStableWithinCursor());
        Assert.assertFalse(rndRes.isStableWithinCursor());

        final var cursorStableRes = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(detProvider, cursorStableResidual, false, 0);
        Assert.assertTrue(cursorStableRes.isStableWithinCursor());
        Assert.assertFalse(cursorStableRes.isStableWithinExecution());

        final var cursorStableProviderOnly = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(cursorStableProvider, null, false, 0);
        Assert.assertTrue(cursorStableProviderOnly.isStableWithinCursor());
        Assert.assertFalse(cursorStableProviderOnly.isStableWithinExecution());

        final var rndProviderCursorStableRes = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(rndProvider, cursorStableResidual, false, 0);
        Assert.assertFalse(rndProviderCursorStableRes.isStableWithinCursor());
        Assert.assertFalse(rndProviderCursorStableRes.isStableWithinExecution());
    }

    @Test
    public void testToTopDrainsFramesBeforeResettingOwnerAndWorkerFilters() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        // Case 1: workers=0 (no worker pool; owner drains dispatched frames locally in frameSequence.toTop()).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x AS id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(1000)) TIMESTAMP(ts)");
            final ToTopOrderTrackingFunction ownerFilter = new ToTopOrderTrackingFunction();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory base = compiler.compile("x", sqlExecutionContext).getRecordCursorFactory();
                    AsyncFilteredRecordCursorFactory factory = new AsyncFilteredRecordCursorFactory(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            base,
                            ownerFilter,
                            new IntHashSet(),
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                            null,
                            ExpressionNode.FACTORY.newInstance(),
                            null,
                            0,
                            0,
                            false
                    );
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                cursor.toTop();
                Assert.assertEquals(1, ownerFilter.toTopCount.get());
                Assert.assertEquals(0, ownerFilter.evalCountSinceToTop.get());

                int rowCount = 0;
                while (cursor.hasNext()) {
                    rowCount++;
                }
                Assert.assertEquals(1000, rowCount);
            }
            execute("DROP TABLE x");
            resetTaskCapacities();
        });

        // Case 2: workers=4 with perWorkerFilters (workers + owner drain frames before owner and worker toTop()).
        withPool((engine, compiler, sqlExecutionContext) -> {
            execute(
                    compiler,
                    "CREATE TABLE x AS (SELECT x AS id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(1000)) TIMESTAMP(ts)",
                    sqlExecutionContext
            );

            final ToTopOrderTrackingFunction ownerFilter = new ToTopOrderTrackingFunction();
            final ObjList<Function> workerFilters = new ObjList<>();
            final ObjList<ToTopOrderTrackingFunction> trackedWorkerFilters = new ObjList<>();
            for (int i = 0; i < 4; i++) {
                final ToTopOrderTrackingFunction wf = new ToTopOrderTrackingFunction();
                workerFilters.add(wf);
                trackedWorkerFilters.add(wf);
            }

            try (
                    RecordCursorFactory base = compiler.compile("x", sqlExecutionContext).getRecordCursorFactory();
                    AsyncFilteredRecordCursorFactory factory = new AsyncFilteredRecordCursorFactory(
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
                            4,
                            false
                    );
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                // Consume a single row so additional frames remain dispatched/in-flight.
                Assert.assertTrue(cursor.hasNext());
                cursor.toTop();

                // After toTop() returns, all pass-1 frames must already have drained BEFORE toTop() ran,
                // so neither the owner filter nor any worker filter has evaluated any row since toTop().
                Assert.assertEquals(1, ownerFilter.toTopCount.get());
                Assert.assertEquals(0, ownerFilter.evalCountSinceToTop.get());
                for (int i = 0; i < trackedWorkerFilters.size(); i++) {
                    final ToTopOrderTrackingFunction wf = trackedWorkerFilters.getQuick(i);
                    Assert.assertEquals("worker filter " + i + " must receive toTop()", 1, wf.toTopCount.get());
                    Assert.assertEquals("worker filter " + i + " must not run pass-1 rows after toTop()", 0, wf.evalCountSinceToTop.get());
                }

                // Pass 2 must return all 1000 rows cleanly.
                int rowCount = 0;
                while (cursor.hasNext()) {
                    rowCount++;
                }
                Assert.assertEquals(1000, rowCount);
            }
            execute("DROP TABLE x");
            resetTaskCapacities();
        });
    }

    @Test
    public void testUnstableFiltersFallBackToSerialFilter() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        withPool((_, compiler, sqlExecutionContext) -> {
            execute(
                    compiler,
                    """
                            CREATE TABLE a AS (
                                SELECT
                                    x AS id,
                                    rnd_symbol('alpha', 'beta', 'gamma', 'delta') AS sym,
                                    timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t,
                                    timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t2,
                                    cast(timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS DATE) AS d
                                FROM long_sequence(500)
                            ) TIMESTAMP(t) PARTITION BY DAY
                            """,
                    sqlExecutionContext
            );
            execute(compiler, "ALTER TABLE a ALTER COLUMN sym ADD INDEX", sqlExecutionContext);
            execute(
                    compiler,
                    """
                            CREATE TABLE b AS (
                                SELECT
                                    x AS id,
                                    x * 2 AS v,
                                    timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t
                                FROM long_sequence(500)
                            ) TIMESTAMP(t) PARTITION BY DAY
                            """,
                    sqlExecutionContext
            );
            execute(
                    compiler,
                    """
                            CREATE TABLE cov (
                                ts TIMESTAMP,
                                sym SYMBOL INDEX TYPE POSTING INCLUDE (s),
                                s STRING
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    sqlExecutionContext
            );
            execute(
                    compiler,
                    """
                            INSERT INTO cov VALUES
                                ('2020-01-01T00:00:00.000000Z', 'alpha', 'aa'),
                                ('2020-01-01T00:01:00.000000Z', 'beta', 'bbb'),
                                ('2020-01-01T00:02:00.000000Z', 'alpha', 'cccc')
                            """,
                    sqlExecutionContext
            );

            sqlExecutionContext.setParallelFilterEnabled(true);
            // the ids of a, 1 to 500, whose t, t2 and d run from 2020-01-01T00:00:00 to 00:08:19, one row a second
            final StringSink idsAfterFirst = new StringSink();
            for (int id = 2; id <= 500; id++) {
                idsAfterFirst.put(id).put('\n');
            }
            final String everyId = "id\n1\n" + idsAfterFirst;
            final String everyIdButFirst = "id\n" + idsAfterFirst;
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);

                // Unstable WHEREs must not use async filter. The WHEREs of this list draw random values, so their rows
                // are random too, and the serial cursor only has to read them to the end.
                final String[] randomRowQueries = {
                        // 1. Single-table WHERE with unstable functions.
                        "SELECT id FROM a WHERE t > rnd_timestamp('2020-01-01', '2020-01-02', 0)",
                        "SELECT id FROM a WHERE t > timestamp_shuffle('2020-01-01', '2020-01-02')",
                        "SELECT id FROM a WHERE t2 IN rnd_interval()",
                        "SELECT id FROM a WHERE rnd_boolean()",
                        // 2. Post-join WHERE with column reference + unstable filter.
                        "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.t > rnd_timestamp('2020-01-01', '2020-01-02', 0)",
                        // 3. Post-join WHERE with no column reference (routed to postJoinWhereClause),
                        //    including WINDOW JOIN ON false whose ExtraNullColumnCursorFactory supports page frames.
                        "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE rnd_boolean()",
                        "SELECT a.id, avg(b.v) FROM a WINDOW JOIN b ON false RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING WHERE rnd_boolean()",
                        // 4. Symbol pattern index with unstable residuals: the covering index, and the non-covering
                        //    one, which leaves a WHERE on timestamp_shuffle(), a function that is not thread-safe, to the
                        //    scan path.
                        "SELECT s FROM cov WHERE sym ~ 'a.*' AND rnd_boolean()",
                        "SELECT id FROM a WHERE sym ~ 'a.*' AND t > timestamp_shuffle('2020-01-01', '2020-01-02')",
                        // 5. Covering index with unstable residual.
                        "SELECT s FROM cov WHERE sym = 'alpha' AND rnd_boolean()",
                };
                for (String sql : randomRowQueries) {
                    assertQuery(sql)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .assertsPlanNotContaining("Async Filter", "Async JIT Filter");
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        while (cursor.hasNext()) {
                            // drain cleanly
                        }
                    }
                }

                // The unstable WHEREs below keep fixed rows, and their serial filters return them. The rows of a and
                // cov are from the first minutes of 2020, older than every reading of the clocks.
                for (String[] query : new String[][]{
                        // 1. Single-table WHERE with unstable functions: the clocks keep every row, and the sequence,
                        //    which starts at t of the first row and steps by a millisecond a row where t steps by a
                        //    second, keeps every row but the first.
                        {"SELECT id FROM a WHERE t < systimestamp()", everyId},
                        {"SELECT id FROM a WHERE d < sysdate()", everyId},
                        {"SELECT id FROM a WHERE t > timestamp_sequence('2020-01-01', 1000)", everyIdButFirst},
                }) {
                    assertQuery(query[0])
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withPlanNotContaining("Async Filter", "Async JIT Filter")
                            .returns(query[1]);
                }
                // 4. Non-covering symbol pattern index with unstable residuals: the clocks are thread-safe, so the
                //    pattern index keeps the WHERE, in a serial filter right above it. The regex finds an 'a' in every
                //    symbol of a, so the clocks keep every row.
                for (String[] query : new String[][]{
                        {"SELECT id FROM a WHERE sym ~ 'a.*' AND t < systimestamp()", "sym ~ a.* and t<systimestamp()"},
                        {"SELECT id FROM a WHERE sym ~ 'a.*' AND d < sysdate()", "sym ~ a.* and d<sysdate()"},
                }) {
                    assertQuery(query[0])
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withPlanContaining("    Filter filter: " + query[1] + "\n        AdaptiveSymbolPattern ")
                            .withPlanNotContaining("Async Filter", "Async JIT Filter")
                            .returns(everyId);
                }
                // 5. Covering index with unstable residual: both rows of alpha keep, and the covering scan offers no
                //    random access.
                assertQuery("SELECT s FROM cov WHERE sym = 'alpha' AND ts < systimestamp()")
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Async Filter", "Async JIT Filter")
                        .returns("s\naa\ncccc\n");
                // 6. today() with an unstable timezone expression must stay serial. No row of a is today, in any time
                //    zone.
                assertQuery("SELECT id FROM a WHERE t2 IN today(rnd_str(3, 3, 0))")
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .withPlanNotContaining("Async Filter", "Async JIT Filter")
                        .returns("id\n");

                // 7. Stable filters (including stable non-deterministic ones) must still use async filter
                //    across single-table, symbol-pattern (non-covering and covering), and covering-index paths.
                sqlExecutionContext.getBindVariableService().clear();
                sqlExecutionContext.getBindVariableService().setTimestamp(0, 0L);
                final String[] stableQueries = {
                        "SELECT id FROM a WHERE t2 > now()",
                        "SELECT id FROM a WHERE t2 > $1",
                        "SELECT id FROM a WHERE t2 IN today()",
                        "SELECT id FROM a WHERE t2 IN today('UTC')",
                        "SELECT id FROM a WHERE sym ~ 'a.*' AND id > 10",
                        "SELECT s FROM cov WHERE sym ~ 'a.*' AND length(s) > 0",
                        "SELECT s FROM cov WHERE sym = 'alpha' AND length(s) > 0",
                };
                for (String sql : stableQueries) {
                    // the Async Filter or the Async JIT Filter; a serial Filter prints no workers
                    assertQuery(sql)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .assertsPlanContaining("Filter workers: ");
                }
            }

            // 8. With parallel filter disabled, even stable queries stay serial.
            sqlExecutionContext.setParallelFilterEnabled(false);
            TestLatchedCounterFunctionFactory.reset(null);
            try {
                for (String sql : new String[]{
                        "SELECT id FROM a WHERE t2 > now()",
                        "SELECT a.id, avg(b.v) FROM a WINDOW JOIN b ON false RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING WHERE test_latched_counter()",
                        "SELECT id FROM a WHERE sym ~ 'a.*' AND id > 10",
                        "SELECT s FROM cov WHERE sym ~ 'a.*' AND length(s) > 0",
                        "SELECT s FROM cov WHERE sym = 'alpha' AND length(s) > 0",
                }) {
                    assertQuery(sql)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .assertsPlanNotContaining("Async Filter", "Async JIT Filter");
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            resetTaskCapacities();
        });
    }

    private static void assertAsyncFilter(RecordCursorFactory factory) {
        Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
        Assert.assertFalse(containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class));
    }

    // Asserts that a cursor of the factory returns the rows of the reference query.
    private static void assertCursorRows(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            RecordCursorFactory factory,
            String reference
    ) throws SqlException {
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, sqlExecutionContext, reference, expected);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
        }
    }

    // The tables of testSubQueryFilterGates: a, whose sym has a non-covering POSTING index, b, whose v runs from 2 to
    // 1_000, and cov, whose sym has a covering index.
    private static void createGateTables(SqlCompiler compiler, SqlExecutionContext sqlExecutionContext) throws SqlException {
        execute(
                compiler,
                """
                        CREATE TABLE a AS (
                            SELECT x AS id, rnd_symbol('alpha', 'beta', 'gamma', 'delta') AS sym,
                                   timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t
                            FROM long_sequence(500)
                        ) TIMESTAMP(t) PARTITION BY DAY
                        """,
                sqlExecutionContext
        );
        execute(compiler, "ALTER TABLE a ALTER COLUMN sym ADD INDEX TYPE POSTING", sqlExecutionContext);
        execute(
                compiler,
                """
                        CREATE TABLE b AS (
                            SELECT x AS id, x * 2 AS v, timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t
                            FROM long_sequence(500)
                        ) TIMESTAMP(t) PARTITION BY DAY
                        """,
                sqlExecutionContext
        );
        execute(
                compiler,
                "CREATE TABLE cov (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (s), s STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                sqlExecutionContext
        );
        execute(
                compiler,
                """
                        INSERT INTO cov VALUES
                            ('2020-01-01T00:00:00.000000Z', 'alpha', 'aa'),
                            ('2020-01-01T00:01:00.000000Z', 'beta', 'bbb'),
                            ('2020-01-01T00:02:00.000000Z', 'alpha', 'cccc')
                        """,
                sqlExecutionContext
        );
    }

    // The tables of the sub-query filter tests. fact spans three DAY partitions, and its ts2 and ts2n run 1ms apart
    // over the first two seconds of 2024, where the timestamps of dim fall. By price, dim holds (C, grp 0, 0.5,
    // 00:00:01.5), (A, grp 1, 1.0, 00:00:00), (A, grp 1, 2.0, 00:00:00.5) and (B, grp 1, 3.0, 00:00:01).
    private static void createSubQueryFilterTables(SqlCompiler compiler, SqlExecutionContext sqlExecutionContext) throws SqlException {
        execute(
                compiler,
                """
                        CREATE TABLE fact AS (
                            SELECT
                                timestamp_sequence('2024-01-01', 120_000_000L) ts,
                                (CASE x % 4 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' ELSE 'D' END)::SYMBOL sym,
                                (x % 7)::DOUBLE price,
                                x % 5 qty,
                                (x % 5)::INT q,
                                timestamp_sequence('2024-01-01', 1_000L) ts2,
                                timestamp_sequence('2024-01-01', 1_000L)::TIMESTAMP_NS ts2n
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                sqlExecutionContext
        );
        execute(
                compiler,
                "CREATE TABLE dim (ts TIMESTAMP, sym SYMBOL, vs VARCHAR, grp INT, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                sqlExecutionContext
        );
        execute(
                compiler,
                """
                        INSERT INTO dim VALUES
                            ('2024-01-01T00:00:00.000000Z', 'A', 'A', 1, 1.0),
                            ('2024-01-01T00:00:00.500000Z', 'A', 'B', 1, 2.0),
                            ('2024-01-01T00:00:01.000000Z', 'B', 'C', 1, 3.0),
                            ('2024-01-01T00:00:01.500000Z', 'C', 'A', 0, 0.5)
                        """,
                sqlExecutionContext
        );
        execute(compiler, "CREATE TABLE dim2 (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
        execute(compiler, "INSERT INTO dim2 VALUES ('2024-01-01T00:00:00.000000Z', 'A')", sqlExecutionContext);
        execute(
                compiler,
                """
                        CREATE TABLE quotes AS (
                            SELECT
                                timestamp_sequence('2024-01-01', 60_000_000L) ts,
                                (CASE x % 4 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' ELSE 'D' END)::SYMBOL sym,
                                x::DOUBLE bid
                            FROM long_sequence(4_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                sqlExecutionContext
        );
    }

    // Prints the rows of a cursor of the factory, or the error that opening or reading it raises.
    private static String cursorOutcome(RecordCursorFactory factory, SqlExecutionContext sqlExecutionContext) {
        final StringSink outcome = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), outcome, true, false);
        } catch (Throwable e) {
            outcome.clear();
            outcome.put("error: ").put(e.getClass().getSimpleName()).put(": ").put(e.getMessage());
        }
        return outcome.toString();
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

    private static boolean containsFactory(RecordCursorFactory factory, Class<?> factoryClass) {
        while (factory != null) {
            if (factoryClass.isInstance(factory)) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    private static Class<?> getClass(SqlExecutionCircuitBreaker circuitBreaker) {
        if (circuitBreaker instanceof SqlExecutionCircuitBreakerWrapper) {
            return getClass(((SqlExecutionCircuitBreakerWrapper) circuitBreaker).getDelegate());
        }
        return circuitBreaker.getClass();
    }

    // Asserts that the query's plan holds every fragment and that the query returns the rows of the reference, which
    // writes the result of each sub-query as a literal.
    private void assertSubQueryFilter(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            String reference,
            String... planFragments
    ) throws Exception {
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, sqlExecutionContext, reference, expected);
        assertQuery(query)
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .withPlanContaining(planFragments)
                .returns(expected.toString());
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

    private static final class ToTopOrderTrackingFunction extends BooleanFunction {
        private final AtomicInteger evalCountSinceToTop = new AtomicInteger();
        private final AtomicInteger toTopCount = new AtomicInteger();

        @Override
        public boolean getBool(Record rec) {
            evalCountSinceToTop.incrementAndGet();
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toTop() {
            toTopCount.incrementAndGet();
            evalCountSinceToTop.set(0);
        }
    }

    private static final class StubSymbolKeySetProvider extends BooleanFunction implements SymbolKeySetProvider {
        private final boolean isNonDeterministic;
        private final boolean isRandom;
        private final boolean isStable;
        private final boolean isStableWithinCursor;

        private StubSymbolKeySetProvider(boolean isNonDeterministic, boolean isRandom, boolean isStable) {
            this(isNonDeterministic, isRandom, isStable, isStable);
        }

        private StubSymbolKeySetProvider(boolean isNonDeterministic, boolean isRandom, boolean isStable, boolean isStableWithinCursor) {
            this.isNonDeterministic = isNonDeterministic;
            this.isRandom = isRandom;
            this.isStable = isStable;
            this.isStableWithinCursor = isStableWithinCursor;
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }

        @Override
        public IntList getMatchedSymbolKeys() {
            return new IntList();
        }

        @Override
        public boolean isNonDeterministic() {
            return isNonDeterministic;
        }

        @Override
        public boolean isRandom() {
            return isRandom;
        }

        @Override
        public boolean isStableWithinCursor() {
            return isStableWithinCursor;
        }

        @Override
        public boolean isStableWithinExecution() {
            return isStable;
        }
    }
}
