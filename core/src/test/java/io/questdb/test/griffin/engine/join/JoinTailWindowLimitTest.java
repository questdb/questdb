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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.TailWindowCursor;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.std.ConcurrentAssociativeCache;
import io.questdb.std.DefaultConcurrentCacheConfiguration;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.FuzzConfig;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Verifies two-phase tail-window execution for negative LIMIT clauses over
 * joins and post-join filters across all supported join operators, scan
 * anchors, exclusions, execution modes, OOM/cancellation paths, and early-stop
 * frame/task invariants.
 */
public class JoinTailWindowLimitTest extends AbstractCairoTest {
    private static final int FUZZ_QUERIES = Integer.getInteger(FuzzConfig.QUERIES_PROP, 200);

    @Override
    @Before
    public void setUp() {
        // Two-phase tail-windowing targets the serial join factories, which the parallel hash
        // join would replace.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "false");
        super.setUp();
    }

    @Test
    public void testAsOfAndLtJoinTailWindowAllForms() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // Plain ASOF and LT without post-join filter keep their O(1) size/skip path (no tail-window).
            assertQuery("SELECT t.id, q.v FROM t ASOF JOIN q LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("tail-window: true")
                    .returns("""
                            id\tv
                            9\t0
                            10\t0
                            """);
            assertQuery("SELECT t.id, q.v FROM t LT JOIN q LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("tail-window: true")
                    .returns("""
                            id\tv
                            9\t0
                            10\t0
                            """);

            // Unkeyed ASOF + post-join WHERE (filtered master and unfiltered master).
            assertTailWindowQuery(
                    "SELECT t.id, q.v FROM t ASOF JOIN q WHERE t.x > 1 AND q.v > 0 LIMIT -2",
                    """
                            id\tv
                            7\t6
                            8\t6
                            """
            );
            assertTailWindowQuery(
                    "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -3",
                    """
                            id\tv
                            6\t6
                            7\t6
                            8\t6
                            """
            );

            // Keyed ASOF (AsOfJoinFast) + post-join WHERE.
            execute("CREATE TABLE qk (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO qk VALUES"
                    + " (10, 'p', 100, '2024-01-05T03:00:00.000000Z'),"
                    + " (11, 'q', 200, '2024-01-05T03:00:00.000000Z'),"
                    + " (12, 'r', 300, '2024-01-05T03:00:00.000000Z'),"
                    + " (99, 'z', 0, '2024-01-05T03:00:00.000000Z')");
            assertTailWindowQuery(
                    "SELECT t.id, qk.v FROM t ASOF JOIN qk ON (k) WHERE t.x > 1 AND qk.v > 0 LIMIT -2",
                    """
                            id\tv
                            7\t100
                            8\t300
                            """
            );
            assertTailWindowQuery(
                    "SELECT t.id, qk.v FROM t ASOF JOIN qk ON (k) WHERE qk.v > 0 LIMIT -2",
                    """
                            id\tv
                            7\t100
                            8\t300
                            """
            );

            // FilteredAsOfJoinNoKeyFast & FilteredAsOfJoinFast (stolen slave filter + post-join WHERE).
            assertTailWindowQuery(
                    "SELECT t.id, q.v FROM t ASOF JOIN (SELECT * FROM q WHERE v >= 5) q WHERE t.x > 1 AND q.v = 6 LIMIT -2",
                    """
                            id\tv
                            9\t6
                            10\t6
                            """
            );
            assertTailWindowQuery(
                    "SELECT t.id, qk.v FROM t ASOF JOIN (SELECT * FROM qk WHERE v >= 100) qk ON (k) WHERE t.x > 1 AND qk.v > 100 LIMIT -2",
                    """
                            id\tv
                            6\t200
                            8\t300
                            """
            );

            // Indexed ASOF (AsOfJoinIndexed) + post-join WHERE.
            assertTailWindowQuery(
                    "SELECT /*+ asof_index(t qk) */ t.id, qk.v FROM t ASOF JOIN qk ON (sym) WHERE t.x > 1 AND qk.v > 0 LIMIT -2",
                    """
                            id\tv
                            7\t100
                            8\t300
                            """
            );

            // Unkeyed LT JOIN (LtJoinNoKeyFast) + post-join WHERE.
            assertTailWindowQuery(
                    "SELECT t.id, q.v FROM t LT JOIN q WHERE t.x > 1 AND q.v > 0 LIMIT -2",
                    """
                            id\tv
                            7\t6
                            8\t6
                            """
            );

            // Hint-only cross-row caching variants (dense, memoized) are excluded from tail-windowing
            // and still produce exact results.
            assertQuery("SELECT /*+ asof_dense(t qk) */ t.id, qk.v FROM t ASOF JOIN qk ON (k) WHERE t.x > 1 AND qk.v > 0 LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .withPlanContaining("AsOf Join Dense")
                    .withPlanNotContaining("tail-window: true")
                    .returns("""
                            id\tv
                            7\t100
                            8\t300
                            """);
            assertQuery("SELECT /*+ asof_memoized(t qk) */ t.id, qk.v FROM t ASOF JOIN qk ON (sym) WHERE t.x > 1 AND qk.v > 0 LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .withPlanContaining("AsOf Join Memoized")
                    .withPlanNotContaining("tail-window: true")
                    .returns("""
                            id\tv
                            7\t100
                            8\t300
                            """);

            // Serial filter below ASOF (parallelFilterEnabled=false) uses PageFrame tail-windowing.
            final boolean callerParallel = sqlExecutionContext.isParallelFilterEnabled();
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertTailWindowQuery(
                        "SELECT t.id, q.v FROM t ASOF JOIN q WHERE t.x > 1 AND q.v > 0 LIMIT -2",
                        """
                                id\tv
                                7\t6
                                8\t6
                                """
                );
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(callerParallel);
            }
        });
    }

    @Test
    public void testAsyncTailWindowPropagatesErrorsAndOutOfDateExceptions() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 5);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 5);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 5);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5 + 1)::INT k, x::INT v,"
                    + " timestamp_sequence(0, 10_000_000_000L) ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w AS (SELECT x::INT k FROM long_sequence(5))");

            final String sql = "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.v > 0 LIMIT -2";
            final String expectedRows = """
                    id\tk
                    49\t5
                    50\t1
                    """;

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                    continue;
                }
                sqlExecutionContext.setJitMode(jitMode);
                try (RecordCursorFactory factory = select(sql)) {
                    final RecordCursorFactory anchor = jitMode == SqlJitMode.JIT_MODE_ENABLED
                            ? findFactory(factory, AsyncJitFilteredRecordCursorFactory.class)
                            : findFactory(factory, AsyncFilteredRecordCursorFactory.class);
                    Assert.assertNotNull("expected async anchor for jitMode=" + jitMode, anchor);

                    // Owner-thread JVM Errors (including null-message errors) must propagate untouched.
                    final OutOfMemoryError nullMsgOom = new OutOfMemoryError();
                    Assert.assertSame(nullMsgOom, runWithOwnerReducedCheckHook(factory, () -> nullMsgOom));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final OutOfMemoryError heapOom = new OutOfMemoryError("Java heap space");
                    Assert.assertSame(heapOom, runWithOwnerReducedCheckHook(factory, () -> heapOom));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final AssertionError assertionError = new AssertionError();
                    Assert.assertSame(assertionError, runWithOwnerReducedCheckHook(factory, () -> assertionError));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final CairoError cairoError = new CairoError("fatal cairo error");
                    Assert.assertSame(cairoError, runWithOwnerReducedCheckHook(factory, () -> cairoError));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Owner-thread null-message RuntimeException must not collapse into CairoException("[-1] ").
                    final NullPointerException npe = new NullPointerException();
                    Assert.assertSame(npe, runWithOwnerReducedCheckHook(factory, () -> npe));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // TableReferenceOutOfDateException must propagate so cached plans can recompile.
                    final TableReferenceOutOfDateException outOfDate = TableReferenceOutOfDateException.of("t");
                    Assert.assertSame(outOfDate, runWithOwnerReducedCheckHook(factory, () -> outOfDate));
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Owner-thread cancellation/disconnect before frameSequence.cancel() must keep its reason and message.
                    final Throwable cancelled = runWithOwnerReducedCheckHook(factory, CairoException::queryCancelled);
                    Assert.assertTrue(cancelled instanceof CairoException);
                    final CairoException cancelledCe = (CairoException) cancelled;
                    Assert.assertTrue(cancelledCe.isCancellation());
                    Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, cancelledCe.getInterruptionReason());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final Throwable disconnected = runWithOwnerReducedCheckHook(factory, () -> CairoException.queryDisconnected(42));
                    Assert.assertTrue(disconnected instanceof CairoException);
                    final CairoException disconnectedCe = (CairoException) disconnected;
                    Assert.assertTrue(disconnectedCe.isInterruption());
                    Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION, disconnectedCe.getInterruptionReason());
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    final Throwable customInterrupt = runWithOwnerReducedCheckHook(
                            factory,
                            () -> CairoException.nonCritical().put("query aborted, server is closing").setInterruption(true)
                    );
                    Assert.assertTrue(customInterrupt instanceof CairoException);
                    TestUtils.assertContains(((CairoException) customInterrupt).getFlyweightMessage(), "query aborted, server is closing");
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Controls: native OOM, critical CairoException, ImplicitCastException, and NumericException stay intact.
                    final Throwable nativeOom = runWithOwnerReducedCheckHook(
                            factory,
                            () -> CairoException.nonCritical().setOutOfMemory(true).put("native oom")
                    );
                    Assert.assertTrue(nativeOom instanceof CairoException);
                    Assert.assertTrue(((CairoException) nativeOom).isOutOfMemory());
                    TestUtils.assertContains(((CairoException) nativeOom).getFlyweightMessage(), "native oom");

                    final Throwable criticalCe = runWithOwnerReducedCheckHook(
                            factory,
                            () -> CairoException.critical(5).put("io failure")
                    );
                    Assert.assertTrue(criticalCe instanceof CairoException);
                    Assert.assertTrue(((CairoException) criticalCe).isCritical());
                    Assert.assertEquals(5, ((CairoException) criticalCe).getErrno());

                    final Throwable castEx = runWithOwnerReducedCheckHook(
                            factory,
                            () -> ImplicitCastException.instance().put("bad cast")
                    );
                    Assert.assertTrue(castEx instanceof ImplicitCastException);

                    final Throwable numEx = runWithOwnerReducedCheckHook(
                            factory,
                            () -> NumericException.instance().put("bad number")
                    );
                    Assert.assertTrue(numEx instanceof NumericException);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }

                // After repeated injected failures, the query still executes cleanly and returns exact results.
                assertTailWindowQuery(sql, expectedRows);
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

            // Reducer-side TableReferenceOutOfDateException preserved by PageFrameSequence.nextReduced()
            // must propagate through AsyncTailWindowRecordCursor without turning into CairoException.
            final TableReferenceOutOfDateException reducerOutOfDate = TableReferenceOutOfDateException.of("t");
            Assert.assertSame(reducerOutOfDate, runTailWindowWithReducerThrowable(() -> reducerOutOfDate));
            Assert.assertEquals(0, engine.getBusyReaderCount());

            // Reducer-side unexpected RuntimeException keeps PageFrameSequence's "unexpected filter error" contract.
            final Throwable reducerNpe = runTailWindowWithReducerThrowable(NullPointerException::new);
            Assert.assertTrue(reducerNpe instanceof CairoException);
            Assert.assertFalse(((CairoException) reducerNpe).isCritical());
            TestUtils.assertContains(((CairoException) reducerNpe).getFlyweightMessage(), "unexpected filter error");
            Assert.assertEquals(0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testBindVariableLimitCyclingOnOneFactory() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String sql = "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT $1, $2";
            try (RecordCursorFactory factory = select(sql)) {
                // Cycle positive, negative, swapped negative, empty, negative-to-zero, large negative,
                // positive-to-negative, NULL, and illegal negative-to-positive on the SAME factory.
                assertBindRange(factory, 0, 2, "id\tk\n4\t10\n6\t11\n", false);
                assertBindRange(factory, -2, 0, "id\tk\n7\t10\n8\t12\n", true);
                assertBindRange(factory, -3, -1, "id\tk\n6\t11\n7\t10\n", true);
                assertBindRange(factory, -1, -3, "id\tk\n6\t11\n7\t10\n", true);
                assertBindRange(factory, -2, -2, "id\tk\n", false);
                assertBindRange(factory, 1, -1, "id\tk\n6\t11\n7\t10\n", false);
                assertBindRange(factory, -1_000_000, 0, "id\tk\n4\t10\n6\t11\n7\t10\n8\t12\n", false);
                assertBindRange(factory, Numbers.LONG_NULL, -1, "id\tk\n4\t10\n6\t11\n7\t10\n", false);
                assertBindRange(factory, -2, Numbers.LONG_NULL, "id\tk\n4\t10\n6\t11\n", false);
                assertBindRange(factory, -10, 0, "id\tk\n4\t10\n6\t11\n7\t10\n8\t12\n", true);

                // Illegal LIMIT <negative>, <positive> throws cleanly and leaves factory reusable.
                bindVariableService.clear();
                bindVariableService.setLong(0, -2);
                bindVariableService.setLong(1, 2);
                try {
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("Expected SqlException for LIMIT -2, 2");
                    }
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "LIMIT <negative>, <positive> is not allowed");
                }
                assertBindRange(factory, -1, 0, "id\tk\n8\t12\n", true);
            }

            // Single bind variable form LIMIT $1 with NULL, 0, +2, -2, -1_000_000.
            final String singleSql = "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT $1";
            try (RecordCursorFactory factory = select(singleSql)) {
                assertBindSingle(factory, -2, "id\tk\n7\t10\n8\t12\n", true);
                assertBindSingle(factory, 2, "id\tk\n4\t10\n6\t11\n", false);
                assertBindSingle(factory, 0, "id\tk\n", false);
                assertBindSingle(factory, Numbers.LONG_NULL, "id\tk\n4\t10\n6\t11\n7\t10\n8\t12\n", false);
                assertBindSingle(factory, -1_000_000, "id\tk\n4\t10\n6\t11\n7\t10\n8\t12\n", false);
                assertBindSingle(factory, -1, "id\tk\n8\t12\n", true);
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testCircuitBreakerCancellationAndRuntimeFilterError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 5);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 5);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 5);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        assertMemoryLeak(() -> {
            // 10_000_000_000L us = 10_000 s per row -> 100 rows span 12 DAY partitions so row 10 is in an early partition.
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 10)::INT k, (x % 3)::INT g, 1.0 a,"
                    + " CASE WHEN x = 10 THEN 'bad' ELSE '0.5' END s,"
                    + " timestamp_sequence(0, 10_000_000_000L) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w AS (SELECT x::INT k FROM long_sequence(5))");

            // Runtime implicit-cast error in an early partition BEFORE the tail window does NOT trigger
            // because tail-windowing stops after collecting the tail rows.
            final String sql = "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.a > t.s LIMIT -2";
            assertTailWindowQuery(sql, """
                    id\tk
                    94\t4
                    95\t5
                    """);

            // Runtime implicit-cast error in the tail partition throws ImplicitCastException cleanly without leaking.
            execute("CREATE TABLE tbad AS (SELECT x::INT id, (x % 5 + 1)::INT k, 1.0 a,"
                    + " CASE WHEN x = 99 THEN 'bad' ELSE '0.5' END s,"
                    + " timestamp_sequence(0, 10_000_000_000L) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            try {
                assertQuery("SELECT tbad.id, w.k FROM tbad JOIN w ON tbad.k = w.k WHERE tbad.a > tbad.s LIMIT -2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("");
                Assert.fail("Expected ImplicitCastException");
            } catch (ImplicitCastException expected) {
                // expected
            }

            // Circuit breaker cancellation mid-Phase-1 on both AsyncTailWindow and PageFrameTailWindow.
            for (String query : new String[]{
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.g >= 0 LIMIT -15",
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k LIMIT -15"
            }) {
                final AtomicInteger checks = new AtomicInteger();
                final SqlExecutionCircuitBreaker cancellingBreaker = new SqlExecutionCircuitBreaker() {
                    @Override
                    public void cancel() {
                    }

                    @Override
                    public boolean checkIfTripped() {
                        return checks.incrementAndGet() > 3;
                    }

                    @Override
                    public void clearCancelledFlag(AtomicBoolean expected) {
                    }

                    @Override
                    public AtomicBoolean getCancelledFlag() {
                        return null;
                    }

                    @Override
                    public long getFd() {
                        return -1;
                    }

                    @Override
                    public int getState() {
                        return checkIfTripped() ? STATE_CANCELLED : STATE_OK;
                    }

                    @Override
                    public int getState(long millis, long fd) {
                        return getState();
                    }

                    @Override
                    public long getTimeout() {
                        return -1;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }

                    @Override
                    public boolean isTimerSet() {
                        return false;
                    }

                    @Override
                    public void resetTimer() {
                    }

                    @Override
                    public void setCancelledFlag(AtomicBoolean cancelledFlag) {
                    }

                    @Override
                    public void statefulThrowExceptionIfTripped() {
                        if (checkIfTripped()) {
                            throw CairoException.queryCancelled();
                        }
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        statefulThrowExceptionIfTripped();
                    }

                    @Override
                    public void unsetTimer() {
                    }
                };
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, cancellingBreaker);
                    try (RecordCursorFactory factory = engine.select(query, ctx)) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                // consume until cancelled
                            }
                            Assert.fail("Expected query cancellation for: " + query);
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation() || e.isInterruption());
                    }
                }
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testCursorLifecycleMethodsAndRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // Exercise calculateSize() -> toTop() -> skipRows() -> hasNext() -> toTop() -> hasNext()
            // as well as symbol table access, preComputedStateSize(), and EXPLAIN (closed factory).
            for (String sql : new String[]{
                    "SELECT t.id, t.sym, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -3",
                    "SELECT t.id, t.sym, w.k FROM t JOIN w ON t.k = w.k LIMIT -3"
            }) {
                // EXPLAIN runs toPlan() on an unopened factory.
                assertQuery("EXPLAIN " + sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(
                                sql.contains("WHERE")
                                        ? """
                                        QUERY PLAN
                                        Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                          tail-window: true
                                            SelectedRecord
                                                Hash Join Light
                                                  condition: w.k=t.k
                                                    Async JIT Filter workers: 1
                                                      filter: 1<x
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: w
                                        """
                                        : """
                                        QUERY PLAN
                                        Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                          tail-window: true
                                            SelectedRecord
                                                Hash Join Light
                                                  condition: w.k=t.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: w
                                        """
                        );

                try (RecordCursorFactory factory = select(sql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(-1, cursor.size());
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(3, counter.get());
                    Assert.assertEquals(3, cursor.size());
                    Assert.assertFalse(cursor.hasNext());

                    cursor.toTop();
                    final SymbolTable symTab = cursor.getSymbolTable(1);
                    Assert.assertNotNull(symTab);
                    final SymbolTable newSymTab = cursor.newSymbolTable(1);
                    Assert.assertNotNull(newSymTab);
                    Assert.assertTrue(cursor.preComputedStateSize() >= 0);

                    // Skip 1 row and read remaining 2 rows.
                    counter.set(1);
                    cursor.skipRows(counter, 2);
                    Assert.assertEquals(0, counter.get());
                    final List<Integer> ids = new ArrayList<>();
                    while (cursor.hasNext()) {
                        ids.add(cursor.getRecord().getInt(0));
                    }
                    Assert.assertEquals(List.of(7, 8), ids);

                    // Second toTop() replays all 3 rows cleanly.
                    cursor.toTop();
                    ids.clear();
                    while (cursor.hasNext()) {
                        ids.add(cursor.getRecord().getInt(0));
                    }
                    Assert.assertEquals(List.of(6, 7, 8), ids);
                }
            }
        });
    }

    @Test
    public void testEarlyStopFrameAndTaskCounts() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 500);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 500);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS ("
                    + "SELECT x::INT id, (x % 10)::INT k, (x % 4)::INT g, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dim AS (SELECT x::INT k FROM long_sequence(5))");
            execute("CREATE TABLE empty_dim (k INT)");

            // 1. Parallel JIT filter anchor stops after very few tasks out of ~100 frames.
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService);
                ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                try (RecordCursorFactory factory = engine.select(
                        "SELECT b.id, d.k FROM big b JOIN dim d ON b.k = d.k WHERE b.g > 0 LIMIT -5",
                        ctx
                )) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(5, count);
                        final AsyncJitFilteredRecordCursorFactory anchor = findFactory(factory, AsyncJitFilteredRecordCursorFactory.class);
                        Assert.assertNotNull(anchor);
                        Assert.assertTrue("expected >= 80 frames, got " + anchor.getFrameCount(), anchor.getFrameCount() >= 80);
                        Assert.assertTrue(
                                "expected early stop (< 10 dispatched tasks of " + anchor.getFrameCount() + "), got " + anchor.getDispatchedTaskCount(),
                                anchor.getDispatchedTaskCount() < 10
                        );
                    }
                }

                // 2. Parallel Java filter anchor stops after very few tasks.
                ctx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                try (RecordCursorFactory factory = engine.select(
                        "SELECT b.id, d.k FROM big b JOIN dim d ON b.k = d.k WHERE b.g > 0 LIMIT -5",
                        ctx
                )) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(5, count);
                        final AsyncFilteredRecordCursorFactory anchor = findFactory(factory, AsyncFilteredRecordCursorFactory.class);
                        Assert.assertNotNull(anchor);
                        Assert.assertTrue(anchor.getFrameCount() >= 80);
                        Assert.assertTrue(
                                "expected early stop (< 10 dispatched tasks), got " + anchor.getDispatchedTaskCount(),
                                anchor.getDispatchedTaskCount() < 10
                        );
                    }
                }

                // 3. Unfiltered PageFrame anchor reads at most 3 ramp-up frames instead of ~100 frames.
                try (RecordCursorFactory factory = engine.select(
                        "SELECT b.id, d.k FROM big b JOIN dim d ON b.k = d.k LIMIT -5",
                        ctx
                )) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(5, count);
                        final PageFrameRecordCursorFactory anchor = findFactory(factory, PageFrameRecordCursorFactory.class);
                        Assert.assertNotNull(anchor);
                        Assert.assertTrue(
                                "expected <= 3 frames read, got " + anchor.getTailWindowFrameCount(),
                                anchor.getTailWindowFrameCount() <= 3
                        );
                    }
                }

                // 4. Empty regular slave table short-circuits after frame 0 via !wasCurrentFrameRead().
                try (RecordCursorFactory factory = engine.select(
                        "SELECT b.id, d.k FROM big b JOIN empty_dim d ON b.k = d.k LIMIT -5",
                        ctx
                )) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertFalse(cursor.hasNext());
                        final PageFrameRecordCursorFactory anchor = findFactory(factory, PageFrameRecordCursorFactory.class);
                        Assert.assertNotNull(anchor);
                        Assert.assertEquals(1, anchor.getTailWindowFrameCount());
                    }
                }
            }
        });
    }

    @Test
    public void testExclusionsAndSafetyGates() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();

            // RIGHT, FULL, SPLICE joins must not use tail-windowing.
            assertQuery("SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, w.k FROM t FULL JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n9\tnull\n10\tnull\n");
            assertQuery("SELECT t.id, q.v FROM t SPLICE JOIN q WHERE q.v > 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tv\n7\t6\n8\t6\n");

            // SharedPrimary self-join CTE must not use tail-windowing.
            final String sharedCte = "WITH c AS (SELECT k, count() cnt FROM t WHERE x > 1 GROUP BY k) SELECT a.k, b.cnt FROM c a JOIN c b ON a.k = b.k";
            final List<String> sharedAll = queryRows(sharedCte);
            assertQuery(sharedCte + " LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("k\tcnt\n" + String.join("\n", sharedAll.subList(sharedAll.size() - 2, sharedAll.size())) + "\n");

            // Non-deterministic post-join WHERE, join ON filters, and slave subqueries are excluded.
            assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 AND rnd_int(0, 1, 0) >= 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k AND rnd_int(0, 1, 0) >= 0 WHERE w.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k < w.k AND rnd_int(0, 1, 0) >= 0 WHERE w.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t13\n8\t13\n");
            assertQuery("SELECT t.id, s.k, s.r * 0 z FROM t CROSS JOIN (SELECT k, rnd_int(0, 1, 0) r FROM w) s WHERE s.k < t.k AND s.k = 11 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("Cross Join")
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\tz\n9\t11\t0\n10\t11\t0\n");

            // Non-deterministic VirtualRecord BELOW a join/filter is excluded,
            // whereas a non-deterministic projection ABOVE all joins/filters is allowed.
            assertQuery("SELECT sub.id, w.k FROM (SELECT id, k, rnd_int(0, 1, 0) r FROM t) sub JOIN w ON sub.k = w.k WHERE sub.r >= 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, rnd_int(0, 1, 0) * 0 + 1 r FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanContaining("tail-window: true")
                    .returns("id\tr\n7\t1\n8\t1\n");

            // rnd_interval() is random and non-deterministic and must be excluded by every tail-window stability gate.
            assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 AND interval_start(rnd_interval()) >= 0::TIMESTAMP LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k AND interval_start(rnd_interval()) >= 0::TIMESTAMP WHERE w.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k < w.k AND interval_start(rnd_interval()) >= 0::TIMESTAMP WHERE w.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t13\n8\t13\n");
            assertQuery("SELECT t.id, u.v FROM t, UNNEST(CASE WHEN interval_start(rnd_interval()) >= 0::TIMESTAMP THEN ARRAY[t.id::DOUBLE] ELSE ARRAY[]::DOUBLE[] END) u(v) LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tv\n9\t9.0\n10\t10.0\n");
            assertQuery("SELECT sub.id, w.k FROM (SELECT id, k, interval_start(rnd_interval()) r FROM t) sub JOIN w ON sub.k = w.k WHERE sub.r >= 0::TIMESTAMP LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");

            // AdaptiveSymbolPattern and multi-key CoveringIndex are excluded, while single-key CoveringIndex works.
            execute("CREATE TABLE tc (id INT, k INT, x INT, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tc SELECT id, k, x, sym, ts FROM t");
            assertQuery("SELECT tc.id, w.k FROM tc JOIN w ON tc.k = w.k WHERE tc.sym LIKE 'p%' AND tc.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n4\t10\n7\t10\n");

            execute("CREATE TABLE tcov (id INT, k INT, x INT, sym SYMBOL INDEX INCLUDE(id, k, x), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tcov SELECT id, k, x, sym, ts FROM t");
            assertTailWindowQuery(
                    "SELECT tcov.id, w.k FROM tcov JOIN w ON tcov.k = w.k WHERE tcov.sym = 'p' AND tcov.x > 1 LIMIT -1",
                    "id\tk\n7\t10\n"
            );
            assertQuery("SELECT tcov.id, w.k FROM tcov JOIN w ON tcov.k = w.k WHERE tcov.sym IN ('p', 'q') AND tcov.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n6\t11\n7\t10\n");

            // read_parquet() does not support reverse page frames and is excluded cleanly.
            inputRoot = root;
            execute("CREATE TABLE tp AS (SELECT id, k, x, ts FROM t)");
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("tp")
            ) {
                path.of(root).concat("tail_window_src.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
            }
            assertQuery("SELECT p.id, w.k FROM read_parquet('tail_window_src.parquet') p JOIN w ON p.k = w.k WHERE p.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");

            // Beyond cairo.sql.max.negative.limit falls back to full scan without throwing.
            final int limit = configuration.getSqlMaxNegativeLimit() + 1;
            assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -" + limit)
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary().withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n4\t10\n6\t11\n7\t10\n8\t12\n");
        });
    }

    @Test
    public void testFanOutDuplicateKeysAndSurplusTrimming() throws Exception {
        // Test both multi-row frames and 1-row frames so ring eviction and surplus trimming
        // cross both in-frame and cross-frame boundaries.
        for (int frameMax : new int[]{3, 1}) {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, frameMax);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, frameMax);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, frameMax);
            assertMemoryLeak(() -> {
                execute("DROP TABLE IF EXISTS fm");
                execute("DROP TABLE IF EXISTS fs");
                execute("CREATE TABLE fm (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE fs (k INT, tag INT)");
                // 12 rows in fm (> 10 rows in fs) so HashJoinLight keeps fm as probe side and uses tail-windowing.
                execute("INSERT INTO fm VALUES"
                        + " (1, 1, 5, '2024-01-01T01:00:00.000000Z'),"
                        + " (2, 2, 5, '2024-01-01T02:00:00.000000Z'),"
                        + " (3, 9, 5, '2024-01-01T03:00:00.000000Z'),"
                        + " (4, 3, 5, '2024-01-02T01:00:00.000000Z'),"
                        + " (5, 2, 0, '2024-01-02T02:00:00.000000Z'),"
                        + " (6, 4, 5, '2024-01-02T03:00:00.000000Z'),"
                        + " (7, 1, 5, '2024-01-03T01:00:00.000000Z'),"
                        + " (8, 9, 5, '2024-01-03T02:00:00.000000Z'),"
                        + " (9, 9, 5, '2024-01-03T03:00:00.000000Z'),"
                        + " (10, 9, 5, '2024-01-03T04:00:00.000000Z'),"
                        + " (11, 9, 5, '2024-01-03T05:00:00.000000Z'),"
                        + " (12, 9, 5, '2024-01-03T06:00:00.000000Z')");
                // k=1 -> 3 matches, k=2 -> 2 matches, k=3 -> 4 matches, k=4 -> 1 match, k=9 -> 0 matches.
                execute("INSERT INTO fs VALUES (1, 10), (1, 11), (1, 12), (2, 20), (2, 21), (3, 30), (3, 31), (3, 32), (3, 33), (4, 40)");

                final StringSink expectedSink = new StringSink();
                for (String baseSql : new String[]{
                        "SELECT fm.id, fs.tag FROM fm JOIN fs ON fm.k = fs.k WHERE fm.x > 1",
                        "SELECT fm.id, fs.tag FROM fm JOIN fs ON fm.k = fs.k",
                        "SELECT fm.id, fs.tag FROM fm LEFT JOIN fs ON fm.k = fs.k WHERE fm.x > 1 AND fs.tag IS NOT NULL",
                        "SELECT fm.id, fs.tag FROM fm LEFT JOIN fs ON fm.k = fs.k"
                }) {
                    final List<String> allRows = queryRows(baseSql);
                    Assert.assertTrue(allRows.size() >= 10);
                    for (int n = 1; n <= allRows.size() + 2; n++) {
                        final int start = Math.max(0, allRows.size() - n);
                        assertTailWindowQuery(baseSql + " LIMIT -" + n, formatExpected(expectedSink, "id\ttag", allRows, start, allRows.size()));
                    }
                    // Negative range bounds: LIMIT -lo, -hi and swapped LIMIT -hi, -lo.
                    for (int[] range : new int[][]{{-7, -2}, {-2, -7}, {-5, -4}, {-12, -1}, {-3, -1}, {-20, -15}}) {
                        final int lo = Math.min(range[0], range[1]);
                        final int hi = Math.max(range[0], range[1]);
                        final int start = Math.max(0, allRows.size() + lo);
                        final int end = Math.max(start, Math.min(allRows.size(), allRows.size() + hi));
                        assertTailWindowQuery(baseSql + " LIMIT " + range[0] + ", " + range[1], formatExpected(expectedSink, "id\ttag", allRows, start, end));
                    }
                }
            });
        }
    }

    @Test
    public void testHashJoinLightSwapCancelsTailWindow() throws Exception {
        assertMemoryLeak(() -> {
            // small (4 rows) < big (12 rows): HashJoinLight swaps sides to hash small and probe big.
            // Tail-windowing must cancel cleanly so small is read in full and row order matches non-LIMIT.
            execute("CREATE TABLE small_m (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE big_s (k INT, tag INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO small_m VALUES"
                    + " (1, 1, '2024-01-01T01:00:00.000000Z'),"
                    + " (2, 2, '2024-01-01T02:00:00.000000Z'),"
                    + " (3, 1, '2024-01-02T01:00:00.000000Z'),"
                    + " (4, 3, '2024-01-02T02:00:00.000000Z')");
            execute("INSERT INTO big_s SELECT (x % 3 + 1)::INT, x::INT, timestamp_sequence(0, 1_000_000) FROM long_sequence(12)");

            final StringSink expectedSink = new StringSink();
            for (String baseSql : new String[]{
                    "SELECT s.id, b.tag FROM small_m s JOIN big_s b ON s.k = b.k",
                    "SELECT sub.id, b.tag FROM (SELECT id, k FROM small_m) sub JOIN big_s b ON sub.k = b.k",
                    "SELECT sub.id, b.tag FROM (SELECT id, k, id + 1 z FROM small_m) sub JOIN big_s b ON sub.k = b.k"
            }) {
                final List<String> allRows = queryRows(baseSql);
                Assert.assertTrue(allRows.size() >= 6);
                for (String lim : new String[]{" LIMIT -1", " LIMIT -2", " LIMIT -3", " LIMIT -5, -2"}) {
                    final int start;
                    final int end;
                    if (lim.equals(" LIMIT -1")) {
                        start = allRows.size() - 1;
                        end = allRows.size();
                    } else if (lim.equals(" LIMIT -2")) {
                        start = allRows.size() - 2;
                        end = allRows.size();
                    } else if (lim.equals(" LIMIT -3")) {
                        start = allRows.size() - 3;
                        end = allRows.size();
                    } else {
                        start = allRows.size() - 5;
                        end = allRows.size() - 2;
                    }
                    // Open plan reports no tail-window because HashJoinLight swapped sides.
                    assertQuery(baseSql + lim)
                            .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                            .withPlanNotContaining("tail-window: true")
                            .returns(formatExpected(expectedSink, "id\ttag", allRows, start, end));
                }
            }
        });
    }

    @Test
    public void testFuzzNegativeLimitsAndNegativeRanges() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 1);
        assertMemoryLeak(() -> {
            for (int t = 0; t < 4; t++) {
                execute("CREATE TABLE f" + t + " (id INT, k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO f" + t + " SELECT x::INT, "
                        + "CASE WHEN (x + " + t + ") % 5 = 0 THEN NULL ELSE ((x * " + (t + 2) + ") % 4) END, "
                        + "CASE WHEN (x + " + t + ") % 4 = 0 THEN NULL ELSE ((x * 3 + " + t + ") % 6) END, "
                        + "timestamp_sequence('2024-01-01T20:00:00.000000Z'::TIMESTAMP + " + (t * 500_000L) + ", 2_000_000_000L) "
                        + "FROM long_sequence(" + (6 + t * 2) + ")");
            }

            final int callerJit = sqlExecutionContext.getJitMode();
            final boolean callerParallel = sqlExecutionContext.isParallelFilterEnabled();
            final StringSink expectedSink = new StringSink();
            try {
                for (int i = 0; i < FUZZ_QUERIES; i++) {
                    final int t0 = rnd.nextInt(4);
                    int t1 = rnd.nextInt(4);
                    if (t1 == t0) {
                        t1 = (t0 + 1) % 4;
                    }
                    final StringBuilder sql = new StringBuilder("SELECT f").append(t0).append(".id, f").append(t1).append(".v FROM f").append(t0);
                    final int joinKind = rnd.nextInt(5);
                    switch (joinKind) {
                        case 0 ->
                                sql.append(" JOIN f").append(t1).append(" ON f").append(t0).append(".k = f").append(t1).append(".k");
                        case 1 ->
                                sql.append(" LEFT JOIN f").append(t1).append(" ON f").append(t0).append(".k = f").append(t1).append(".k");
                        case 2 -> sql.append(" ASOF JOIN f").append(t1);
                        case 3 -> sql.append(" LT JOIN f").append(t1);
                        default -> sql.append(" CROSS JOIN f").append(t1);
                    }
                    final boolean hasMasterFilter = rnd.nextBoolean();
                    final boolean hasPostFilter = rnd.nextBoolean();
                    if (hasMasterFilter || hasPostFilter) {
                        sql.append(" WHERE ");
                        if (hasMasterFilter) {
                            sql.append("f").append(t0).append(".v > ").append(rnd.nextInt(4));
                        }
                        if (hasMasterFilter && hasPostFilter) {
                            sql.append(" AND ");
                        }
                        if (hasPostFilter) {
                            sql.append("f").append(t1).append(".v > ").append(rnd.nextInt(4));
                        }
                    }
                    if (joinKind <= 1 && rnd.nextInt(4) == 0) {
                        sql.append(" ORDER BY f").append(t0).append(".ts DESC");
                    }

                    final boolean isRange = rnd.nextBoolean();
                    final int lo = -(1 + rnd.nextInt(10));
                    final int hi = isRange ? -(rnd.nextInt(10)) : 0;
                    final String limitClause = isRange ? " LIMIT " + lo + ", " + hi : " LIMIT " + lo;

                    sqlExecutionContext.setJitMode(rnd.nextBoolean() ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                    sqlExecutionContext.setParallelFilterEnabled(rnd.nextBoolean());

                    final List<String> allRows = queryRows(sql.toString());
                    final int normLo = isRange ? Math.min(lo, hi) : lo;
                    final int normHi = isRange ? Math.max(lo, hi) : 0;
                    final int start = Math.max(0, allRows.size() + normLo);
                    final int end = Math.max(start, Math.min(allRows.size(), allRows.size() + normHi));
                    final CharSequence expected = formatExpected(expectedSink, "id\tv", allRows, start, end);
                    final String limitedSql = sql + limitClause;
                    try (RecordCursorFactory factory = select(limitedSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    } catch (AssertionError e) {
                        throw new AssertionError("query=" + limitedSql + ": " + e.getMessage(), e);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJit);
                sqlExecutionContext.setParallelFilterEnabled(callerParallel);
            }
        });
    }

    @Test
    public void testInnerJoinTailWindowAllForms() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final int callerJit = sqlExecutionContext.getJitMode();
            final boolean callerParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    for (boolean parallel : new boolean[]{true, false}) {
                        sqlExecutionContext.setJitMode(jit);
                        sqlExecutionContext.setParallelFilterEnabled(parallel);
                        // Hash Join Light (filtered master)
                        assertTailWindowQuery(
                                "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2",
                                "id\tk\n7\t10\n8\t12\n"
                        );
                        // Hash Join Light (unfiltered master -> PageFrame anchor)
                        assertTailWindowQuery(
                                "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k LIMIT -2",
                                "id\tk\n7\t10\n8\t12\n"
                        );
                        // Symbol-key Hash Join Light
                        assertTailWindowQuery(
                                "SELECT t.id, w.sym FROM t JOIN w ON t.sym = w.sym WHERE t.x > 1 LIMIT -2",
                                "id\tsym\n7\tp\n8\tr\n"
                        );
                        // Full-fat Hash Join (slave doesn't support random access)
                        assertTailWindowQuery(
                                "SELECT t.id, s.k FROM t JOIN (SELECT DISTINCT k FROM w) s ON t.k = s.k WHERE t.x > 1 LIMIT -2",
                                "id\tk\n7\t10\n8\t12\n"
                        );
                        // Non-equi INNER join (Cross Join + Filter)
                        assertTailWindowQuery(
                                "SELECT t.id, w.k FROM t JOIN w ON t.k < w.k WHERE t.x > 1 AND w.k = 13 LIMIT -2",
                                "id\tk\n7\t13\n8\t13\n"
                        );
                        // Comma join
                        assertTailWindowQuery(
                                "SELECT t.id, w.k FROM t, w WHERE t.k = w.k AND t.x > 1 LIMIT -2",
                                "id\tk\n7\t10\n8\t12\n"
                        );
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJit);
                sqlExecutionContext.setParallelFilterEnabled(callerParallel);
            }
        });
    }

    @Test
    public void testLeftJoinTailWindowAllForms() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // Filtered master + LEFT JOIN without post-join filter keeps scan-limit pushdown.
            assertQuery("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("limit: 2")
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n9\tnull\n10\tnull\n");

            // Unfiltered LEFT JOIN uses PageFrame tail-windowing.
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k LIMIT -2",
                    "id\tk\n9\tnull\n10\tnull\n"
            );
            // LEFT JOIN with NULL-rejecting right WHERE.
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k WHERE t.x > 1 AND w.k IS NOT NULL LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            // LEFT JOIN with non-NULL-rejecting right WHERE.
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k WHERE t.x > 1 AND (w.k IS NULL OR w.k = 10) LIMIT -3",
                    "id\tk\n7\t10\n9\tnull\n10\tnull\n"
            );
            // HashOuterJoinFilteredLight (LEFT JOIN with non-equality ON filter).
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k AND t.id > 5 WHERE w.k IS NOT NULL LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            // Full-fat HashOuterJoin and HashOuterJoinFiltered (slave lacks random access).
            assertTailWindowQuery(
                    "SELECT t.id, s.k FROM t LEFT JOIN (SELECT DISTINCT k FROM w) s ON t.k = s.k WHERE t.x > 1 AND s.k IS NOT NULL LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            assertTailWindowQuery(
                    "SELECT t.id, s.k FROM t LEFT JOIN (SELECT DISTINCT k FROM w) s ON t.k = s.k AND t.id > 5 WHERE s.k IS NOT NULL LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            // NestedLoopLeftJoin (non-equi LEFT JOIN): unfiltered uses PageFrame tail-windowing,
            // and filtered master + post-join WHERE uses Async tail-windowing.
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k > w.k AND w.k = 12 LIMIT -3",
                    "id\tk\n8\tnull\n9\t12\n10\t12\n"
            );
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k > w.k AND w.k = 12 WHERE t.x > 1 AND w.k IS NOT NULL LIMIT -2",
                    "id\tk\n9\t12\n10\t12\n"
            );
        });
    }

    @Test
    public void testMidScanTailWindowDoesNotOverDispatchRampedFrames() throws Exception {
        // High worker count (W=32) with ramped frames on a mid-scan INNER JOIN ... LIMIT -5:
        // 1) MAX_RAMP_WORKER_DIVISOR (16) bounds total ramped frames instead of dividing by W=32.
        // 2) Row-weighted effectiveFrameCount prevents tiny trailing empty ramped frames from
        //    inflating AdaptiveDispatchLimit and dispatching the entire table ahead of the hit.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mid_t AS ("
                    + "SELECT x::INT id, (x % 5)::INT k, x::INT x, timestamp_sequence('2024-01-01'::TIMESTAMP, 100_000L) ts "
                    + "FROM long_sequence(600_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE mid_w (k INT)");
            execute("INSERT INTO mid_w VALUES (1), (2)");

            final String sql = "SELECT t.id, w.k FROM mid_t t JOIN mid_w w ON t.k = w.k WHERE t.x <= 560_000 LIMIT -5";
            final int[] expectedIds = {559_987, 559_991, 559_992, 559_996, 559_997};
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 32)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService);
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    ctx.setJitMode(jitMode);
                    try (RecordCursorFactory factory = engine.select(sql, ctx);
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(expectedIds[count], cursor.getRecord().getInt(0));
                            count++;
                        }
                        Assert.assertEquals(expectedIds.length, count);

                        final int frameCount;
                        final int dispatched;
                        long dispatchedRows = 0;
                        if (jitMode == SqlJitMode.JIT_MODE_ENABLED) {
                            final AsyncJitFilteredRecordCursorFactory anchor = findFactory(factory, AsyncJitFilteredRecordCursorFactory.class);
                            Assert.assertNotNull(anchor);
                            frameCount = anchor.getFrameCount();
                            dispatched = anchor.getDispatchedTaskCount();
                            for (int i = 0; i < dispatched; i++) {
                                dispatchedRows += anchor.getFrameRowCount(i);
                            }
                        } else {
                            final AsyncFilteredRecordCursorFactory anchor = findFactory(factory, AsyncFilteredRecordCursorFactory.class);
                            Assert.assertNotNull(anchor);
                            frameCount = anchor.getFrameCount();
                            dispatched = anchor.getDispatchedTaskCount();
                            for (int i = 0; i < dispatched; i++) {
                                dispatchedRows += anchor.getFrameRowCount(i);
                            }
                        }

                        // Capped divisor (16) keeps total frames well below uncapped W=32 (~210 frames).
                        Assert.assertTrue("expected bounded frameCount (<= 150), got " + frameCount, frameCount <= 150);
                        // Row-weighted effectiveFrameCount prevents dispatching the entire table on the empty trailing prefix.
                        Assert.assertTrue(
                                "expected bounded dispatchedTaskCount (< frameCount - 30), got " + dispatched + " of " + frameCount,
                                dispatched < frameCount - 30
                        );
                        Assert.assertTrue(
                                "expected dispatchedRows < 300_000 (50% of table), got " + dispatchedRows,
                                dispatchedRows < 300_000
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testMultiJoinChainsAndOrderByDesc() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // ASOF -> INNER JOIN chain.
            assertTailWindowQuery(
                    "SELECT t.id, q.v, w.k FROM t ASOF JOIN q JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2",
                    "id\tv\tk\n7\t6\t10\n8\t6\t12\n"
            );
            // LEFT -> INNER JOIN chain.
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t LEFT JOIN u ON t.k = u.k JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            // ORDER BY ts DESC LIMIT -N (both filtered and unfiltered).
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 ORDER BY t.ts DESC LIMIT -2",
                    "id\tk\n6\t11\n4\t10\n"
            );
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k ORDER BY t.ts DESC LIMIT -2",
                    "id\tk\n5\t11\n4\t10\n"
            );
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 ORDER BY t.ts DESC LIMIT -3, -1",
                    "id\tk\n7\t10\n6\t11\n"
            );
        });
    }

    @Test
    public void testOomDuringPrepareBuffersAndCursorOpen() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            createBaseTables();
            TableToken token = engine.verifyTableName("t");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            final String sql = "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -1000";
            final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 2)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService);
                try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                    final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();

                    // 1. Global RSS OOM during cursor open before discoverTail() allocates buffers.
                    final long rssBeforeOpen = Unsafe.getRssMemUsed();
                    Unsafe.setRssMemLimit(rssBeforeOpen + 12 * 1024L);
                    try {
                        try (RecordCursor ignore = factory.getCursor(ctx)) {
                            Assert.fail("Expected global RSS OOM during cursor open");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // 2. Global RSS OOM during lazy TailWindowDriver.prepareBuffers() inside discoverTail().
                    // Cursor open allocates 0 B in TailWindowDriver; imposing +12 KiB headroom before
                    // hasNext() forces OOM mid-discovery while async filter workers and readers are open.
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                        final long rssBeforeDiscover = Unsafe.getRssMemUsed();
                        Unsafe.setRssMemLimit(rssBeforeDiscover + 12 * 1024L);
                        try {
                            cursor.hasNext();
                            Assert.fail("Expected global RSS OOM during discoverTail prepareBuffers");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                        } finally {
                            Unsafe.setRssMemLimit(0);
                        }
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Factory remains reusable after restoring memory limits and retains buffers <= retain cap.
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                        assertCursor("id\tk\n4\t10\n6\t11\n7\t10\n8\t12\n", cursor, factory.getMetadata(), true);
                    }
                    Assert.assertEquals(24_016L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                }
                Assert.assertEquals(offloadBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));

                // 3. Deterministic partial-buffer RSS OOM on oversized LIMIT -10_000 (keptRowIds = 80_000 B
                // succeeds under +100 KiB headroom; frameRing = 160_016 B throws OOM). Partial keptRowIds
                // must be released immediately on catch, leaving 0 B retained and factory reusable.
                final String asofSql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10_000";
                try (RecordCursorFactory factory = engine.select(asofSql, ctx)) {
                    final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                        final long rssBeforeDiscover = Unsafe.getRssMemUsed();
                        Unsafe.setRssMemLimit(rssBeforeDiscover + 100 * 1024L);
                        try {
                            cursor.hasNext();
                            Assert.fail("Expected global RSS OOM on frameRing allocation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                        } finally {
                            Unsafe.setRssMemLimit(0);
                        }
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursor("id\tv\n4\t5\n5\t5\n6\t6\n7\t6\n8\t6\n", cursor, factory.getMetadata(), true);
                    }
                    // Oversized buffers (> retain cap) are freed in reset(), pinning 0 B.
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
                }
                Assert.assertEquals(offloadBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
            }
        });
    }

    @Test
    public void testTailWindowDoesNotChargePerQueryMemoryTrackerAndStaysMonotonic() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String expectedAsofUnfiltered = """
                    id\tv
                    4\t5
                    5\t5
                    6\t6
                    7\t6
                    8\t6
                    """;
            final String expectedAsofFiltered = """
                    id\tv
                    4\t5
                    6\t6
                    7\t6
                    8\t6
                    """;
            final String expectedInner = """
                    id\tk
                    4\t10
                    5\t11
                    6\t11
                    7\t10
                    8\t12
                    """;
            final String expectedInnerFiltered = """
                    id\tk
                    4\t10
                    6\t11
                    7\t10
                    8\t12
                    """;

            final int callerJitMode = sqlExecutionContext.getJitMode();
            final int[] jitModes = JitUtil.isJitSupported()
                    ? new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}
                    : new int[]{SqlJitMode.JIT_MODE_DISABLED};

            // 200 KiB (204_800 B) is strictly below the 240_016 B TailWindowDriver buffers at LIMIT -10_000.
            // Because TailWindowDriver is structurally bounded by maxNegativeLimit and stays on the global
            // counter, LIMIT -10_000 (tail-window) and LIMIT -10_001 (non-tail-window) must both succeed.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 200 * 1024L);
            try {
                // Unfiltered ASOF JOIN + post-join WHERE: PageFrame anchor.
                assertQuery("SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10_000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlan("""
                                Limit value: -10000 skip-rows: baseRows-10000 take-rows-max: 10000
                                  tail-window: true
                                    SelectedRecord
                                        Filter filter: 0<q.v
                                            AsOf Join Fast
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: q
                                """)
                        .returns(expectedAsofUnfiltered);
                assertQuery("SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10_001")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlan("""
                                Limit value: -10001 skip-rows: baseRows-10001 take-rows-max: 10001
                                    SelectedRecord
                                        Filter filter: 0<q.v
                                            AsOf Join Fast
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: q
                                """)
                        .returns(expectedAsofUnfiltered);

                // Unfiltered INNER JOIN: PageFrame anchor.
                assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k LIMIT -10_000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlan("""
                                Limit value: -10000 skip-rows: baseRows-10000 take-rows-max: 10000
                                  tail-window: true
                                    SelectedRecord
                                        Hash Join Light
                                          condition: w.k=t.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: w
                                """)
                        .returns(expectedInner);
                assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k LIMIT -10_001")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlan("""
                                Limit value: -10001 skip-rows: baseRows-10001 take-rows-max: 10001
                                    SelectedRecord
                                        Hash Join Light
                                          condition: w.k=t.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: w
                                """)
                        .returns(expectedInner);

                // Filtered ASOF JOIN and INNER JOIN across Java and JIT async filters.
                for (int jitMode : jitModes) {
                    sqlExecutionContext.setJitMode(jitMode);
                    final String filterNode = jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter";

                    assertQuery("SELECT t.id, q.v FROM t ASOF JOIN q WHERE t.x > 1 AND q.v > 0 LIMIT -10_000")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .sizeMayVary()
                            .withPlan(String.format("""
                                    Limit value: -10000 skip-rows: baseRows-10000 take-rows-max: 10000
                                      tail-window: true
                                        SelectedRecord
                                            Filter filter: 0<q.v
                                                AsOf Join Fast
                                                    %s workers: 1
                                                      filter: 1<x
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: q
                                    """, filterNode))
                            .returns(expectedAsofFiltered);
                    assertQuery("SELECT t.id, q.v FROM t ASOF JOIN q WHERE t.x > 1 AND q.v > 0 LIMIT -10_001")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .sizeMayVary()
                            .withPlan(String.format("""
                                    Limit value: -10001 skip-rows: baseRows-10001 take-rows-max: 10001
                                        SelectedRecord
                                            Filter filter: 0<q.v
                                                AsOf Join Fast
                                                    %s workers: 1
                                                      filter: 1<x
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: q
                                    """, filterNode))
                            .returns(expectedAsofFiltered);

                    assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -10_000")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .sizeMayVary()
                            .withPlan(String.format("""
                                    Limit value: -10000 skip-rows: baseRows-10000 take-rows-max: 10000
                                      tail-window: true
                                        SelectedRecord
                                            Hash Join Light
                                              condition: w.k=t.k
                                                %s workers: 1
                                                  filter: 1<x
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: w
                                    """, filterNode))
                            .returns(expectedInnerFiltered);
                    assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -10_001")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .sizeMayVary()
                            .withPlan(String.format("""
                                    Limit value: -10001 skip-rows: baseRows-10001 take-rows-max: 10001
                                        SelectedRecord
                                            Hash Join Light
                                              condition: w.k=t.k
                                                %s workers: 1
                                                  filter: 1<x
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: w
                                    """, filterNode))
                            .returns(expectedInnerFiltered);
                }

                // Even under a 1 KiB per-query limit, unfiltered ASOF tail-window at LIMIT -10_000 succeeds
                // because neither TailWindowDriver nor the PageFrame ASOF join charges MemoryTracker.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024L);
                assertTailWindowQuery("SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10_000", expectedAsofUnfiltered);
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    @Test
    public void testTailWindowReusesNativeBuffersAcrossExecutionsAndBindCycling() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String expectedAll = "id\tv\n4\t5\n5\t5\n6\t6\n7\t6\n8\t6\n";
            final long offloadBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);

            // 1. Constant LIMIT -10 allocates 10 * 8 + 22 * 8 = 256 B on first open, retains it across
            // repeated getCursor()/close() cycles with zero extra realloc/free pairs vs non-tail-window,
            // and releases it only on factory close.
            final String twSql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10";
            final String controlSql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10_001";
            final long twReallocs;
            final long twFrees;
            try (RecordCursorFactory factory = select(twSql)) {
                Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(expectedAll, cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(256L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                final int iters = 20;
                final long reallocBefore = Unsafe.getReallocCount();
                final long freeBefore = Unsafe.getFreeCount();
                for (int i = 0; i < iters; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor(expectedAll, cursor, factory.getMetadata(), true);
                    }
                    Assert.assertEquals(256L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                }
                twReallocs = Unsafe.getReallocCount() - reallocBefore;
                twFrees = Unsafe.getFreeCount() - freeBefore;
            }
            Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));

            final long ctrlReallocs;
            final long ctrlFrees;
            try (RecordCursorFactory controlFactory = select(controlSql)) {
                try (RecordCursor cursor = controlFactory.getCursor(sqlExecutionContext)) {
                    assertCursor(expectedAll, cursor, controlFactory.getMetadata(), true);
                }
                final int iters = 20;
                final long reallocBefore = Unsafe.getReallocCount();
                final long freeBefore = Unsafe.getFreeCount();
                for (int i = 0; i < iters; i++) {
                    try (RecordCursor cursor = controlFactory.getCursor(sqlExecutionContext)) {
                        assertCursor(expectedAll, cursor, controlFactory.getMetadata(), true);
                    }
                }
                ctrlReallocs = Unsafe.getReallocCount() - reallocBefore;
                ctrlFrees = Unsafe.getFreeCount() - freeBefore;
            }
            Assert.assertEquals(ctrlReallocs, twReallocs);
            Assert.assertEquals(ctrlFrees, twFrees);

            // 2. Bind-variable factory allocates nothing on positive LIMIT, grows to high-water mark
            // lazily, never shrinks/churns on smaller or non-tail-window runs, and frees on factory close.
            final String bindSql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT $1";
            try (RecordCursorFactory factory = select(bindSql)) {
                Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                assertBindSingle(factory, 2, "id\tv\n4\t5\n5\t5\n", false);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -2, "id\tv\n7\t6\n8\t6\n", true);
                Assert.assertEquals(64L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -100, expectedAll, true);
                Assert.assertEquals(2_416L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -3, "id\tv\n6\t6\n7\t6\n8\t6\n", true);
                Assert.assertEquals(2_416L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, 3, "id\tv\n4\t5\n5\t5\n6\t6\n", false);
                Assert.assertEquals(2_416L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -10_001, expectedAll, false);
                Assert.assertEquals(2_416L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -100, expectedAll, true);
                Assert.assertEquals(2_416L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -1, "id\tv\n8\t6\n", true);
                Assert.assertEquals(2_416L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }
            Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));

            // 3. False RuntimeConstGate calls reset() without freeing buffers, and subsequent true runs reuse them.
            final String gateSql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE $1 = 1 AND q.v > 0 LIMIT -5";
            try (RecordCursorFactory factory = select(gateSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(expectedAll, cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(136L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                bindVariableService.setInt(0, 0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("id\tv\n", cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(136L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                bindVariableService.setInt(0, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(expectedAll, cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(136L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }
            bindVariableService.clear();
            Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
        });
    }

    @Test
    public void testTailWindowReleasesOversizedBuffersAtHighCap() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 1_000_000);
        assertMemoryLeak(() -> {
            createBaseTables();
            execute("CREATE TABLE empty_t (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE small_m (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO small_m VALUES"
                    + " (1, 1, '2024-01-01T01:00:00.000000Z'),"
                    + " (2, 2, '2024-01-01T02:00:00.000000Z')");
            execute("CREATE TABLE big_s (k INT, tag INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO big_s SELECT (x % 2 + 1)::INT, x::INT, timestamp_sequence(0, 1_000_000) FROM long_sequence(10)");

            final long offloadBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);

            // Empty table, false gate, cancelled HashJoinLight swap, and EXPLAIN must allocate 0 B even at 1M cap.
            for (String zeroAllocSql : new String[]{
                    "SELECT e.id, w.k FROM empty_t e JOIN w ON e.k = w.k LIMIT -1_000_000",
                    "SELECT s.id, b.tag FROM small_m s JOIN big_s b ON s.k = b.k LIMIT -1_000_000",
                    "EXPLAIN SELECT t.id, w.k FROM t JOIN w ON t.k = w.k LIMIT -1_000_000"
            }) {
                try (RecordCursorFactory factory = select(zeroAllocSql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                }
            }

            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            try (RecordCursorFactory factory = select("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE $1 = 1 LIMIT -1_000_000")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }
            bindVariableService.clear();

            // Non-empty 1M negative LIMIT frees 16 MiB frameRing before replay streaming and frees
            // the remaining 8 MiB keptRowIds on cursor close.
            try (RecordCursorFactory factory = select("SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -1_000_000")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(8_000_000L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    while (cursor.hasNext()) {
                        // drain
                    }
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }
            Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
        });
    }

    @Test
    public void testTailWindowSkipsUnusedAllocationsAndReleasesOversizedBuffers() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            execute("CREATE TABLE empty_t (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE empty_w (k INT)");
            execute("CREATE TABLE small_m (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO small_m VALUES"
                    + " (1, 1, '2024-01-01T01:00:00.000000Z'),"
                    + " (2, 2, '2024-01-01T02:00:00.000000Z'),"
                    + " (3, 1, '2024-01-02T01:00:00.000000Z'),"
                    + " (4, 3, '2024-01-02T02:00:00.000000Z')");
            execute("CREATE TABLE big_s (k INT, tag INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO big_s SELECT (x % 3 + 1)::INT, x::INT, timestamp_sequence(0, 1_000_000) FROM long_sequence(12)");

            final String expectedAll = "id\tv\n4\t5\n5\t5\n6\t6\n7\t6\n8\t6\n";
            final long offloadBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);

            // 1. Empty tables, zero-match filters/joins, cancelled HashJoinLight side-swaps, and EXPLAIN
            // must allocate 0 B in TailWindowDriver (both during execution and while cached).
            for (String sql : new String[]{
                    "SELECT e.id, w.k FROM empty_t e JOIN w ON e.k = w.k LIMIT -10_000",
                    "SELECT t.id, e.k FROM t JOIN empty_w e ON t.k = e.k LIMIT -10_000",
                    "SELECT e.id, q.v FROM empty_t e ASOF JOIN q WHERE q.v > 0 LIMIT -10_000",
                    "SELECT e.id, w.k FROM empty_t e JOIN w ON e.k = w.k WHERE e.x > 1 LIMIT -10_000",
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 999 LIMIT -10_000",
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE w.k = 999 LIMIT -10_000",
                    "SELECT s.id, b.tag FROM small_m s JOIN big_s b ON s.k = b.k LIMIT -10_000",
                    "EXPLAIN SELECT t.id, w.k FROM t JOIN w ON t.k = w.k LIMIT -10_000"
            }) {
                try (RecordCursorFactory factory = select(sql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(sql, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.assertEquals(sql, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    }
                    Assert.assertEquals(sql, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                }
            }

            // False RuntimeConstGate above anchor and below AsyncFiltered both allocate 0 B.
            for (String gateSql : new String[]{
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE $1 = 1 LIMIT -10_000",
                    "SELECT s.id, w.k FROM (SELECT id, k, x FROM t WHERE $1 = 1) s JOIN w ON s.k = w.k WHERE s.x > 1 LIMIT -10_000"
            }) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                try (RecordCursorFactory factory = select(gateSql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(gateSql, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(gateSql, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    }
                    Assert.assertEquals(gateSql, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                }
            }
            bindVariableService.clear();

            // Cursor opened and closed without reading rows allocates 0 B.
            try (RecordCursorFactory factory = select("SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT -10_000")) {
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                // 2. Oversized non-empty run releases 160_016 B frameRing before replay streaming,
                // supports repeated toTop() over keptRowIds (80_000 B), and releases keptRowIds on close().
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(80_000L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
                    cursor.toTop();
                    assertCursor(expectedAll, cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }

            // 3. Parameterized LIMIT $1 releases oversized buffers (> 1_024 rows) on reset() and only
            // retains buffers <= retain cap across subsequent small/positive executions.
            final String bindSql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 LIMIT $1";
            try (RecordCursorFactory factory = select(bindSql)) {
                assertBindSingle(factory, -10_000, expectedAll, true);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -1, "id\tv\n8\t6\n", true);
                Assert.assertEquals(40L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, 5, expectedAll, false);
                Assert.assertEquals(40L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -1_024, expectedAll, true);
                Assert.assertEquals(24_592L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);

                assertBindSingle(factory, -1_025, expectedAll, true);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }

            // 4. 16 cached factories in SelectCache after peak -10_000 -> -1 -> 5 retain 16 * 40 B = 640 B
            // (instead of 16 * 240_016 B = 3.84 MB).
            try (ConcurrentAssociativeCache<RecordCursorFactory> cache =
                         new ConcurrentAssociativeCache<>(new DefaultConcurrentCacheConfiguration() {
                             @Override
                             public int getBlocks() {
                                 return 32;
                             }

                             @Override
                             public int getRows() {
                                 return 4;
                             }
                         })) {
                for (int i = 0; i < 16; i++) {
                    final String sql = "SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > " + (-i) + " LIMIT $1";
                    bindVariableService.clear();
                    bindVariableService.setLong(0, -10_000);
                    final RecordCursorFactory f = select(sql);
                    try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        while (c.hasNext()) {
                            // drain
                        }
                    }
                    bindVariableService.setLong(0, -1);
                    try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        while (c.hasNext()) {
                            // drain
                        }
                    }
                    bindVariableService.setLong(0, 5);
                    try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        while (c.hasNext()) {
                            // drain
                        }
                    }
                    cache.put(sql, f);
                }
                Assert.assertEquals(16L * 40L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBaseline);
            }
            bindVariableService.clear();
            Assert.assertEquals(offloadBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
        });
    }

    @Test
    public void testSparseTailEmptyAndRuntimeConstGate() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 1);
        assertMemoryLeak(() -> {
            createBaseTables();
            execute("CREATE TABLE empty_t (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE empty_w (k INT)");

            // Empty master table.
            assertTailWindowQuery("SELECT e.id, w.k FROM empty_t e JOIN w ON e.k = w.k WHERE e.x > 1 LIMIT -2", "id\tk\n");
            assertTailWindowQuery("SELECT e.id, w.k FROM empty_t e JOIN w ON e.k = w.k LIMIT -2", "id\tk\n");

            // Empty slave table.
            assertTailWindowQuery("SELECT t.id, e.k FROM t JOIN empty_w e ON t.k = e.k WHERE t.x > 1 LIMIT -2", "id\tk\n");
            assertTailWindowQuery("SELECT t.id, e.k FROM t JOIN empty_w e ON t.k = e.k LIMIT -2", "id\tk\n");

            // Filter matches 0 rows; join matches 0 rows.
            assertTailWindowQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 999 LIMIT -2", "id\tk\n");
            assertTailWindowQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 AND w.k = 999 LIMIT -2", "id\tk\n");

            // Match only in the very first frame (scans all frames backwards to find row 1).
            execute("CREATE TABLE first_only (k INT)");
            execute("INSERT INTO first_only VALUES (1)");
            assertTailWindowQuery("SELECT t.id, f.k FROM t JOIN first_only f ON t.k = f.k WHERE t.x > 1 LIMIT -2", "id\tk\n1\t1\n");

            // RuntimeConstGate ABOVE and BELOW the anchor, toggling false -> true -> false on one factory.
            for (String gateSql : new String[]{
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE $1 = 1 AND t.x > 1 LIMIT -2",
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE $1 = 1 LIMIT -2"
            }) {
                try (RecordCursorFactory factory = select(gateSql)) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("id\tk\n", cursor, factory.getMetadata(), true);
                    }
                    bindVariableService.setInt(0, 1);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor(
                                gateSql.contains("t.x > 1")
                                        ? "id\tk\n7\t10\n8\t12\n"
                                        : "id\tk\n7\t10\n8\t12\n",
                                cursor,
                                factory.getMetadata(),
                                true
                        );
                    }
                    bindVariableService.setInt(0, 0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("id\tk\n", cursor, factory.getMetadata(), true);
                    }
                }
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testUnnestAndCrossJoinTailWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (id INT, x INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta VALUES"
                    + " (1, 5, ARRAY[1.0, 2.0], '2024-01-01T01:00:00.000000Z'),"
                    + " (2, 0, ARRAY[9.0], '2024-01-01T02:00:00.000000Z'),"
                    + " (3, 5, ARRAY[0.5, 3.0, 4.0], '2024-01-02T01:00:00.000000Z'),"
                    + " (4, 5, ARRAY[]::DOUBLE[], '2024-01-02T02:00:00.000000Z'),"
                    + " (5, 5, ARRAY[0.1], '2024-01-03T01:00:00.000000Z')");

            // Filtered UNNEST without post-join WHERE keeps fan-out limit (no tail-window).
            assertQuery("SELECT t.id, u.val FROM ta t CROSS JOIN UNNEST(t.arr) u(val) WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("fan-out limit: 2")
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tval\n3\t4.0\n5\t0.1\n");

            // Filtered UNNEST WITH post-join WHERE uses tail-windowing.
            assertTailWindowQuery(
                    "SELECT t.id, u.val FROM ta t CROSS JOIN UNNEST(t.arr) u(val) WHERE t.x > 1 AND u.val >= 2.0 LIMIT -2",
                    "id\tval\n3\t3.0\n3\t4.0\n"
            );
            // Unfiltered UNNEST uses PageFrame tail-windowing.
            assertTailWindowQuery(
                    "SELECT t.id, u.val FROM ta t CROSS JOIN UNNEST(t.arr) u(val) LIMIT -3",
                    "id\tval\n3\t3.0\n3\t4.0\n5\t0.1\n"
            );

            // Plain unfiltered CROSS JOIN keeps O(1) size/skip (no tail-window),
            // whereas CROSS JOIN with post-join WHERE uses tail-windowing.
            createBaseTables();
            assertQuery("SELECT t.id, w.k FROM t CROSS JOIN w LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n10\t12\n10\t13\n");
            assertTailWindowQuery(
                    "SELECT t.id, w.k FROM t CROSS JOIN w WHERE t.k = w.k LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
        });
    }

    @Test
    public void testNonLightHashJoinsSlaveFiltersAndWrappers() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();

            // Non-Light HashJoin, HashOuterJoin, and HashOuterJoinFiltered via non-random-access slave.
            final String nonRaSlave = "(SELECT k FROM w WHERE k > 9 UNION ALL SELECT k FROM w WHERE k > 99)";
            assertQuery("SELECT t.id, s.k FROM t JOIN " + nonRaSlave + " s ON t.k = s.k WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("Hash Join")
                    .withPlanNotContaining("Hash Join Light")
                    .withPlanContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, s.k FROM t LEFT JOIN " + nonRaSlave + " s ON t.k = s.k WHERE s.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("Hash Outer Join")
                    .withPlanNotContaining("Hash Outer Join Light")
                    .withPlanContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, s.k FROM t LEFT JOIN " + nonRaSlave + " s ON t.k = s.k AND s.k > 10 WHERE s.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("Hash Outer Join")
                    .withPlanNotContaining("Hash Outer Join Light")
                    .withPlanContaining("tail-window: true")
                    .returns("id\tk\n6\t11\n8\t12\n");
            // Non-deterministic ON filter or RIGHT/FULL non-Light hash joins are excluded.
            assertQuery("SELECT t.id, s.k FROM t LEFT JOIN " + nonRaSlave + " s ON t.k = s.k AND rnd_int(0, 1, 0) >= 0 WHERE s.k IS NOT NULL LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, s.k FROM t RIGHT JOIN " + nonRaSlave + " s ON t.k = s.k WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, s.k FROM t FULL JOIN " + nonRaSlave + " s ON t.k = s.k AND s.k > 10 WHERE t.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n9\tnull\n10\tnull\n");

            // HashJoinLight with slaveFilter (deterministic enabled, non-deterministic excluded).
            assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.id < w.k LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");
            assertQuery("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.id < w.k AND rnd_int(0, 1, 0) >= 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n7\t10\n8\t12\n");

            // FilteredAsOfJoin (keyed and no-key) with non-deterministic slave filter is excluded.
            execute("CREATE TABLE qs (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO qs VALUES ('p', 5, '2024-01-05T03:00:00.000000Z'), ('q', 6, '2024-01-06T00:00:00.000000Z')");
            assertQuery("SELECT t.id, qs.v FROM t ASOF JOIN qs ON (sym) WHERE qs.v > 0 AND rnd_int(0, 1, 0) >= 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tv\n6\t6\n7\t5\n");
            assertQuery("SELECT t.id, q.v FROM t ASOF JOIN q WHERE q.v > 0 AND rnd_int(0, 1, 0) >= 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tv\n7\t6\n8\t6\n");

            // ExtraNullColumnCursorFactory (constant-false WINDOW JOIN as master): non-swap tail-window
            // and runtime-swap cancellation through ExtraNullColumnRecordCursor & SelectedRecordCursor.
            final String extraNullSub = "(SELECT t.id, t.k, sum(q.v) sv FROM t WINDOW JOIN q ON 1 = 0 RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING)";
            assertTailWindowQuery(
                    "SELECT m.id, w.k FROM " + extraNullSub + " m JOIN w ON m.k = w.k LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            execute("CREATE TABLE bigw (k INT, tag INT)");
            execute("INSERT INTO bigw SELECT (x % 15)::INT, x::INT FROM long_sequence(50)");
            final String swapExtraNull = "SELECT m.id, bigw.tag FROM " + extraNullSub + " m JOIN bigw ON m.k = bigw.k";
            final List<String> swapExtraAll = queryRows(swapExtraNull);
            assertQuery(swapExtraNull + " LIMIT -3")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\ttag\n" + String.join("\n", swapExtraAll.subList(swapExtraAll.size() - 3, swapExtraAll.size())) + "\n");
            final String swapSelected = "SELECT m.id, bigw.tag FROM (SELECT id, k FROM t) m JOIN bigw ON m.k = bigw.k";
            final List<String> swapSelAll = queryRows(swapSelected);
            assertQuery(swapSelected + " LIMIT -3")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\ttag\n" + String.join("\n", swapSelAll.subList(swapSelAll.size() - 3, swapSelAll.size())) + "\n");

            // DeferredSingleSymbolFilterPageFrameRecordCursorFactory (indexed SYMBOL = $1) is excluded.
            execute("CREATE TABLE tsym (id INT, k INT, x INT, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tsym SELECT id, k, x, sym, ts FROM t");
            bindVariableService.clear();
            bindVariableService.setStr(0, "p");
            assertQuery("SELECT tsym.id, w.k FROM tsym JOIN w ON tsym.k = w.k WHERE tsym.sym = $1 AND tsym.x > 1 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tk\n4\t10\n7\t10\n");

            // RuntimeConstGate and SelectedRecordCursorFactory below AsyncFiltered preserve reverse frames.
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertTailWindowQuery(
                    "SELECT s.id, w.k FROM (SELECT id, k, x FROM t WHERE $1 = 1) s JOIN w ON s.k = w.k WHERE s.x > 1 LIMIT -2",
                    "id\tk\n7\t10\n8\t12\n"
            );
            bindVariableService.clear();

            // CROSS JOIN and NestedLoopLeftJoin with a stream GROUP BY (isRewindRecomputing) slave are excluded.
            assertQuery("SELECT t.id, g.cnt FROM t CROSS JOIN (SELECT ts, count() cnt FROM w GROUP BY ts) g WHERE g.cnt > 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tcnt\n10\t1\n10\t1\n");
            assertQuery("SELECT t.id, g.cnt FROM t LEFT JOIN (SELECT ts, count() cnt FROM w GROUP BY ts) g ON t.ts >= g.ts WHERE g.cnt > 0 LIMIT -2")
                    .noLeakCheck().noRandomAccess().expectSize().sizeMayVary()
                    .withPlanNotContaining("tail-window: true")
                    .returns("id\tcnt\n10\t1\n10\t1\n");
        });
    }

    @Test
    public void testOuterSortHalfCloseRampDisabledAndFilterErrors() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 0);
        assertMemoryLeak(() -> {
            createBaseTables();

            // Outer ORDER BY over tail-windowed LIMIT -N exercises cursor replay, symbol tables, and sorting.
            for (String innerSql : new String[]{
                    "SELECT t.id, t.sym, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -3",
                    "SELECT t.id, t.sym, w.k FROM t JOIN w ON t.k = w.k LIMIT -3"
            }) {
                assertQuery("SELECT id, sym, k FROM (" + innerSql + ") ORDER BY k DESC, id ASC")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("tail-window: true")
                        .returns("""
                                id\tsym\tk
                                8\tr\t12
                                6\tq\t11
                                7\tp\t10
                                """);
            }

            // halfClose() on both AsyncJitFiltered and AsyncFiltered after opening tailWindowCursor
            // frees records cleanly without leaking on subsequent close().
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                    continue;
                }
                sqlExecutionContext.setJitMode(jitMode);
                try (RecordCursorFactory factory = select("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 1 LIMIT -2")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("id\tk\n7\t10\n8\t12\n", cursor, factory.getMetadata(), true);
                    }
                    final RecordCursorFactory anchor = jitMode == SqlJitMode.JIT_MODE_ENABLED
                            ? findFactory(factory, AsyncJitFilteredRecordCursorFactory.class)
                            : findFactory(factory, AsyncFilteredRecordCursorFactory.class);
                    Assert.assertNotNull(anchor);
                    anchor.halfClose();
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

            // Runtime CairoException in async filter propagates cleanly without leaking.
            execute("CREATE TABLE treg (id INT, k INT, len INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO treg VALUES (1, 10, -1, '2024-01-05T01:00:00.000000Z'), (2, 10, 1, '2024-01-05T02:00:00.000000Z')");
            try {
                assertQuery("SELECT treg.id, w.k FROM treg JOIN w ON treg.k = w.k WHERE substring('abc', 1, treg.len) = 'a' LIMIT -2")
                        .noLeakCheck().noRandomAccess().returns("");
                Assert.fail("Expected CairoException for negative substring length");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "negative substring length");
            }
        });
    }

    @Test
    public void testWalAndParquetMixedPartitions() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wt (id INT, k INT, x INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wd (k INT, tag INT)");
            execute("CREATE TABLE wq (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            execute("INSERT INTO wt SELECT x::INT, (x % 20)::INT, (x % 5)::INT, ('S' || (x % 10))::SYMBOL,"
                    + " timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000L) FROM long_sequence(5_000)");
            execute("INSERT INTO wd VALUES (1, 100), (2, 200), (2, 201), (3, 300)");
            execute("INSERT INTO wq SELECT (x % 3)::INT,"
                    + " timestamp_sequence('2024-01-01T00:00:00.000000Z', 120_000_000L) FROM long_sequence(2_500)");
            drainWalQueue();

            // Convert first 2 partitions to Parquet so the table has mixed Parquet + native partitions.
            execute("ALTER TABLE wt CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03T00:00:00.000000Z'");
            drainWalQueue();

            assertMixedModeQueries(engine, sqlExecutionContext);
        });
    }

    @Test
    public void testMultiWorkerParquetMixedPartitions() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 2);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            try {
                TestUtils.execute(pool, (e, _, ctx) -> {
                    e.execute("CREATE TABLE wt (id INT, k INT, x INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    e.execute("CREATE TABLE wd (k INT, tag INT)", ctx);
                    e.execute("CREATE TABLE wq (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);

                    e.execute("INSERT INTO wt SELECT x::INT, (x % 20)::INT, (x % 5)::INT, ('S' || (x % 10))::SYMBOL,"
                            + " timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000L) FROM long_sequence(5_000)", ctx);
                    e.execute("INSERT INTO wd VALUES (1, 100), (2, 200), (2, 201), (3, 300)", ctx);
                    e.execute("INSERT INTO wq SELECT (x % 3)::INT,"
                            + " timestamp_sequence('2024-01-01T00:00:00.000000Z', 120_000_000L) FROM long_sequence(2_500)", ctx);
                    e.execute("ALTER TABLE wt CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03T00:00:00.000000Z'", ctx);

                    assertMixedModeQueries(e, ctx);
                }, configuration, LOG);
            } finally {
                pool.halt();
            }
        });
    }

    private static <T extends RecordCursorFactory> T findFactory(RecordCursorFactory root, Class<T> targetClass) {
        RecordCursorFactory current = root;
        while (current != null) {
            if (targetClass.isInstance(current)) {
                return targetClass.cast(current);
            }
            RecordCursorFactory next = current.getTailWindowBase();
            if (next == null) {
                next = current.getBaseFactory();
            }
            current = next;
        }
        return null;
    }

    private static CharSequence formatExpected(StringSink sink, String header, List<String> rows, int start, int end) {
        sink.clear();
        sink.put(header).put('\n');
        for (int i = start; i < end; i++) {
            sink.put(rows.get(i)).put('\n');
        }
        return sink;
    }

    private static List<String> queryRows(CairoEngine engine, SqlExecutionContext ctx, String sql) throws SqlException {
        final StringSink sink = new StringSink();
        TestUtils.printSql(engine, ctx, sql, sink);
        final String[] lines = sink.toString().split("\n");
        return new ArrayList<>(Arrays.asList(lines).subList(Math.min(1, lines.length), lines.length));
    }

    private static <T extends Throwable> void sneakyThrow(Throwable th) throws T {
        //noinspection unchecked
        throw (T) th;
    }

    private void assertBindRange(
            RecordCursorFactory factory,
            long lo,
            long hi,
            String expected,
            boolean expectTailWindow
    ) throws Exception {
        bindVariableService.clear();
        bindVariableService.setLong(0, lo);
        bindVariableService.setLong(1, hi);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            planSink.of(factory, sqlExecutionContext);
            final String plan = planSink.getSink().toString();
            Assert.assertEquals("plan for LIMIT " + lo + ", " + hi + ":\n" + plan, expectTailWindow, plan.contains("tail-window: true"));
            assertCursorTwoPass(expected, cursor, factory.getMetadata());
        }
    }

    private void assertBindSingle(
            RecordCursorFactory factory,
            long val,
            String expected,
            boolean expectTailWindow
    ) throws Exception {
        bindVariableService.clear();
        bindVariableService.setLong(0, val);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            planSink.of(factory, sqlExecutionContext);
            final String plan = planSink.getSink().toString();
            Assert.assertEquals("plan for LIMIT " + val + ":\n" + plan, expectTailWindow, plan.contains("tail-window: true"));
            assertCursorTwoPass(expected, cursor, factory.getMetadata());
        }
    }

    private void assertMixedModeQueries(CairoEngine e, SqlExecutionContext ctx) throws Exception {
        final String[][] queries = {
                {"SELECT wt.id, wd.tag FROM wt JOIN wd ON wt.k = wd.k WHERE wt.x > 1", "id\ttag"},
                {"SELECT wt.id, wd.tag FROM wt JOIN wd ON wt.k = wd.k", "id\ttag"},
                {"SELECT wt.id, wd.tag FROM wt LEFT JOIN wd ON wt.k = wd.k WHERE wt.x > 1 AND wd.tag > 100", "id\ttag"},
                {"SELECT wt.id, wq.v FROM wt ASOF JOIN wq WHERE wt.x > 1 AND wq.v = 2", "id\tv"},
                {"SELECT wt.id, wd.tag FROM wt JOIN wd ON wt.k = wd.k WHERE wt.x > 1 ORDER BY wt.ts DESC", "id\ttag"}
        };
        final StringSink expectedSink = new StringSink();
        for (String[] entry : queries) {
            final String q = entry[0];
            final String header = entry[1];
            final List<String> all = queryRows(e, ctx, q);
            Assert.assertTrue("expected non-empty result for " + q, all.size() > 20);
            for (String lim : new String[]{" LIMIT -1", " LIMIT -7", " LIMIT -12, -3"}) {
                final int start;
                final int end;
                if (lim.equals(" LIMIT -1")) {
                    start = all.size() - 1;
                    end = all.size();
                } else if (lim.equals(" LIMIT -7")) {
                    start = all.size() - 7;
                    end = all.size();
                } else {
                    start = all.size() - 12;
                    end = all.size() - 3;
                }
                assertQuery(q + lim)
                        .withEngine(e)
                        .withContext(ctx)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .returns(formatExpected(expectedSink, header, all, start, end));
            }
        }
    }

    private void assertTailWindowQuery(String sql, CharSequence expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .sizeMayVary()
                .withPlanContaining("tail-window: true")
                .returns(expected);
    }

    private void createBaseTables() throws SqlException {
        execute("CREATE TABLE t (id INT, k INT, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE w (k INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE q (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE u (k INT)");
        execute("INSERT INTO t VALUES"
                + " (1, 1, 'a', 5, '2024-01-05T01:00:00.000000Z'),"
                + " (2, 2, 'b', 6, '2024-01-05T02:00:00.000000Z'),"
                + " (3, 3, 'c', 7, '2024-01-05T03:00:00.000000Z'),"
                + " (4, 10, 'p', 8, '2024-01-05T04:00:00.000000Z'),"
                + " (5, 11, 'q', 0, '2024-01-05T05:00:00.000000Z'),"
                + " (6, 11, 'q', 9, '2024-01-06T01:00:00.000000Z'),"
                + " (7, 10, 'p', 10, '2024-01-06T02:00:00.000000Z'),"
                + " (8, 12, 'r', 11, '2024-01-06T03:00:00.000000Z'),"
                + " (9, 99, 'z', 12, '2024-01-07T01:00:00.000000Z'),"
                + " (10, 99, 'z', 13, '2024-01-07T02:00:00.000000Z')");
        execute("INSERT INTO w VALUES"
                + " (10, 'p', '2024-01-01T00:00:00.000000Z'),"
                + " (11, 'q', '2024-01-01T00:00:01.000000Z'),"
                + " (12, 'r', '2024-01-01T00:00:02.000000Z'),"
                + " (13, 's', '2024-01-01T00:00:03.000000Z')");
        execute("INSERT INTO q VALUES"
                + " (0, '2024-01-01T00:00:00.000000Z'),"
                + " (5, '2024-01-05T03:30:00.000000Z'),"
                + " (6, '2024-01-06T00:30:00.000000Z'),"
                + " (0, '2024-01-06T03:30:00.000000Z')");
        execute("INSERT INTO u VALUES (1), (2), (3), (10), (11), (12), (99)");
    }

    private List<String> queryRows(String sql) throws SqlException {
        final StringSink sink = new StringSink();
        printSql(sql, sink);
        final String[] lines = sink.toString().split("\n");
        return new ArrayList<>(Arrays.asList(lines).subList(Math.min(1, lines.length), lines.length));
    }

    private Throwable runTailWindowWithReducerThrowable(Supplier<Throwable> failureSupplier) throws Exception {
        final RecordCursorFactory base = select("SELECT * FROM t");
        final BooleanFunction throwingFilter = new BooleanFunction() {
            @Override
            public boolean getBool(Record rec) {
                sneakyThrow(failureSupplier.get());
                return false;
            }
        };
        final AsyncFilteredRecordCursorFactory asyncFactory;
        try {
            asyncFactory = new AsyncFilteredRecordCursorFactory(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    base,
                    throwingFilter,
                    new IntHashSet(),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER),
                    null,
                    ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "throwing_filter", 0, 0),
                    null,
                    0,
                    1,
                    false
            );
        } catch (Throwable th) {
            Misc.free(base);
            throw th;
        }
        try (asyncFactory) {
            asyncFactory.armTailWindow(2);
            try (RecordCursor cursor = asyncFactory.getCursor(sqlExecutionContext)) {
                ((TailWindowCursor) cursor).advanceBackwardFrame();
                Assert.fail("Expected throwable from reducer");
                return null;
            } catch (Throwable th) {
                return th;
            } finally {
                asyncFactory.disarmTailWindow();
            }
        }
    }

    private Throwable runWithOwnerReducedCheckHook(RecordCursorFactory factory, Supplier<Throwable> failureSupplier) throws Exception {
        PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> sneakyThrow(failureSupplier.get()));
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            cursor.hasNext();
            Assert.fail("Expected throwable from reduced-check hook");
            return null;
        } catch (Throwable th) {
            return th;
        } finally {
            PageFrameSequence.setReducedCheckHookForTesting(null);
        }
    }
}
