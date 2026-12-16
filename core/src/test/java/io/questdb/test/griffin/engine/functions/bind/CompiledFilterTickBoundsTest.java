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

package io.questdb.test.griffin.engine.functions.bind;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.bind.CompiledFilterLeanSelector;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBoundBindVariable;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBounds;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;

public class CompiledFilterTickBoundsTest extends AbstractCairoTest {
    // 2024-01-05 is a Friday and 2024-01-06 a Saturday.
    private static final long FRI = Micros.toMicros(2024, 1, 5, 10, 0);
    private static final long FRI_END = Micros.toMicros(2024, 1, 6, 0, 0) - 1;
    private static final long FRI_START = Micros.toMicros(2024, 1, 5, 0, 0);
    private static final long SAT = Micros.toMicros(2024, 1, 6, 10, 0);

    @Test
    public void testBoundAboveMaxIntervalCountFailsQuery() throws Exception {
        // getMaxIntervalCount() proves the bound the JIT filter relies on. Were it wrong, dropping the
        // intervals past the bound would drop rows, so the query fails instead.
        final CompiledFilterTickBounds bounds = newBounds("[$yesterday, $tomorrow]", ColumnType.TIMESTAMP, 1, false);
        for (int i = 0; i < 2; i++) {
            setCurrentMicros(FRI);
            try {
                bounds.init(sqlExecutionContext);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "tick expression yields more intervals than the JIT filter checks [expression=[$yesterday, $tomorrow], intervals=2, max=1]"
                );
            }
        }
    }

    @Test
    public void testBoundsFollowTheClock() throws Exception {
        final CompiledFilterTickBounds bounds = newBounds("$today#workday", ColumnType.TIMESTAMP, 2, false);
        final CompiledFilterTickBoundBindVariable lo0 = new CompiledFilterTickBoundBindVariable(bounds, 0);
        final CompiledFilterTickBoundBindVariable hi1 = new CompiledFilterTickBoundBindVariable(bounds, 3);

        setCurrentMicros(FRI);
        lo0.init(null, sqlExecutionContext);
        hi1.init(null, sqlExecutionContext);
        assertBounds(bounds, FRI_START, FRI_END, Long.MAX_VALUE, Long.MIN_VALUE);
        Assert.assertEquals(FRI_START, lo0.getLong(null));
        Assert.assertEquals(Long.MIN_VALUE, hi1.getLong(null));

        // No interval at a weekend: both checks get the padding, which matches no row.
        setCurrentMicros(SAT);
        lo0.init(null, sqlExecutionContext);
        assertBounds(bounds, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE);
        Assert.assertEquals(Long.MAX_VALUE, lo0.getLong(null));

        // The clock at 0, which no "now" sentinel could tell from an unset one: 1970-01-01 is a
        // Thursday.
        setCurrentMicros(0);
        hi1.init(null, sqlExecutionContext);
        assertBounds(bounds, 0, Micros.DAY_MICROS - 1, Long.MAX_VALUE, Long.MIN_VALUE);
    }

    @Test
    public void testDateBoundsBeforeEpochInMilliseconds() throws Exception {
        // Before 1970, a bound in micros is negative, and truncation rounds it toward zero rather
        // than inward. 1969-12-31 is [-86_400_000_000, -1] in micros and holds the DATE values
        // [-86_400_000, -1]. Truncating the hi would give 0, which is 1970-01-01T00:00:00.000.
        setCurrentMicros(-Micros.DAY_MICROS + 10 * Micros.HOUR_MICROS);
        CompiledFilterTickBounds bounds = newBounds("$today", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, -86_400_000, -1);

        // [23:59:58.999500, 23:59:59.000499] holds 23:59:59.000 only, which is -1000 ms. Flooring
        // the lo would give -1001 ms, and truncating the hi -999 ms.
        setCurrentMicros(-Micros.SECOND_MICROS);
        bounds = newBounds("$now - 500u;1T", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, -1000, -1000);
    }

    @Test
    public void testDateBoundsInMilliseconds() throws Exception {
        // The JIT compares a DATE key in milliseconds, and a micro interval holds the DATE values
        // whose micros it holds. The padding keeps its values.
        setCurrentMicros(FRI);
        CompiledFilterTickBounds bounds = newBounds("$yesterday", ColumnType.TIMESTAMP, 2, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, FRI_START / 1000 - 86_400_000, FRI_START / 1000 - 1, Long.MAX_VALUE, Long.MIN_VALUE);

        // [09:59:59.999999, 09:59:59.999999] holds no whole millisecond.
        bounds = newBounds("$now - 1u", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, FRI / 1000, FRI / 1000 - 1);

        // [10:00:00.000500, 10:00:00.001499] holds 10:00:00.001.
        bounds = newBounds("$now + 500u;1T", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, FRI / 1000 + 1, FRI / 1000 + 1);
    }

    @Test
    public void testLeanSelectorFollowsTheClock() throws Exception {
        // The selector holds 1 while each of its expressions yields at most its lean limit, so that
        // the padding fills every check after each IN's lean limit. London repeats 01:00 to 02:00
        // on 2024-10-27, which splits the slot at 01:30 in two, and $today merges with 2024-10-28
        // on that day and on the next.
        final CompiledFilterTickBounds slot = newBounds("$todayT01:30@Europe/London", ColumnType.TIMESTAMP, 2, false);
        final CompiledFilterTickBounds days = newBounds("[$today, 2024-10-28]", ColumnType.TIMESTAMP, 2, false);
        final ObjList<CompiledFilterTickBounds> bounds = new ObjList<>();
        final IntList limits = new IntList();
        bounds.add(slot);
        limits.add(1);
        bounds.add(days);
        limits.add(1);
        final CompiledFilterLeanSelector selector = new CompiledFilterLeanSelector(bounds, limits);
        // the selector keeps its own copies of bounds and limits
        bounds.clear();
        limits.clear();

        // The selector evaluates the expressions itself, whatever order the factory initializes the
        // bind variables in.
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 26, 12, 0), 0, slot, 1, days, 2);
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 27, 12, 0), 0, slot, 2, days, 1);
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 28, 12, 0), 1, slot, 1, days, 1);
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 29, 12, 0), 1, slot, 1, days, 1);
        // the same "now" again
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 29, 12, 0), 1, slot, 1, days, 1);

        // Multi-slot lean limit (4) alongside a 1-slot limit: returns 1 when 4 <= 4 and 1 <= 1, and
        // 0 when 2024-10-27 splits the four slots into 8 > 4.
        final CompiledFilterTickBounds fourSlots = newBounds("[$today]T[01:10,01:20,01:30,01:40]@Europe/London", ColumnType.TIMESTAMP, 8, false);
        bounds.add(fourSlots);
        limits.add(4);
        bounds.add(slot);
        limits.add(1);
        final CompiledFilterLeanSelector multiSelector = new CompiledFilterLeanSelector(bounds, limits);
        bounds.clear();
        limits.clear();
        assertLeanSelector(multiSelector, Micros.toMicros(2024, 10, 26, 12, 0), 1, fourSlots, 4, slot, 1);
        assertLeanSelector(multiSelector, Micros.toMicros(2024, 10, 27, 12, 0), 0, fourSlots, 8, slot, 2);

        // An expression without an interval leaves the lean filter its padding too: 2024-10-27 is a
        // Sunday.
        final CompiledFilterTickBounds weekdays = newBounds("[$yesterday, $today]#workday", ColumnType.TIMESTAMP, 2, false);
        bounds.add(weekdays);
        limits.add(1);
        assertLeanSelector(new CompiledFilterLeanSelector(bounds, limits), Micros.toMicros(2024, 10, 27, 12, 0), 1, weekdays, 0);

        // It resolves before the execution starts, and does not change while it runs.
        Assert.assertEquals(ColumnType.LONG, selector.getType());
        Assert.assertTrue(selector.isNonDeterministic());
        Assert.assertTrue(selector.isRuntimeConstant());
        Assert.assertTrue(selector.isStableWithinExecution());
        final TextPlanSink planSink = new TextPlanSink();
        selector.toPlan(planSink);
        TestUtils.assertEquals("lean filter selector", planSink.getSink());
    }

    @Test
    public void testBoundsAndWrappersReleaseCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(FRI);
            // Normal evaluation must release the closed circuit breaker immediately after init().
            final CompiledFilterTickBounds normalBounds = newBounds("$today", ColumnType.TIMESTAMP, 1, false);
            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> normalQueue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> normalRef = initBoundsWithFreshBreaker(normalBounds, normalQueue, null);
            assertCollected("CompiledFilterTickBounds.init() retained closed circuit breaker", normalRef, normalQueue);
            assertBounds(normalBounds, FRI_START, FRI_END);
            Reference.reachabilityFence(normalBounds);

            // Exceeding maxIntervalCount throws after evaluate(); init() must still release the breaker.
            final CompiledFilterTickBounds overMaxBounds = newBounds("[$yesterday, $tomorrow]", ColumnType.TIMESTAMP, 1, false);
            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> overMaxQueue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> overMaxRef = initBoundsWithFreshBreaker(
                    overMaxBounds,
                    overMaxQueue,
                    "tick expression yields more intervals than the JIT filter checks"
            );
            assertCollected("CompiledFilterTickBounds.init() retained breaker after maxIntervalCount failure", overMaxRef, overMaxQueue);
            Reference.reachabilityFence(overMaxBounds);

            // Reversed range throws inside evaluate(); finally must still clear the breaker.
            final CompiledFilterTickBounds reversedBounds = newBounds("[$tomorrow..$yesterday]", ColumnType.TIMESTAMP, 1, false);
            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> reversedQueue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> reversedRef = initBoundsWithFreshBreaker(
                    reversedBounds,
                    reversedQueue,
                    "Invalid date range: start is after end"
            );
            assertCollected("CompiledFilterTickBounds.init() retained breaker after evaluate() failure", reversedRef, reversedQueue);
            Reference.reachabilityFence(reversedBounds);

            // Wrapper close() forwarding: bind a breaker directly via compiledExpr.init() so close()
            // itself is what releases it, and verify repeated close() on shared bounds is idempotent.
            final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
            final CompiledTickExpression expr = IntervalUtils.compileTickExpr(
                    driver,
                    configuration,
                    "$todayT01:30@Europe/London",
                    0,
                    "$todayT01:30@Europe/London".length(),
                    0
            );
            final CompiledFilterTickBounds sharedBounds = new CompiledFilterTickBounds(expr, ColumnType.TIMESTAMP, 2, false);
            final CompiledFilterTickBoundBindVariable bv0 = new CompiledFilterTickBoundBindVariable(sharedBounds, 0);
            final CompiledFilterTickBoundBindVariable bv1 = new CompiledFilterTickBoundBindVariable(sharedBounds, 1);
            final ObjList<CompiledFilterTickBounds> leanBounds = new ObjList<>();
            leanBounds.add(sharedBounds);
            final IntList leanLimits = new IntList();
            leanLimits.add(1);
            final CompiledFilterLeanSelector selector = new CompiledFilterLeanSelector(leanBounds, leanLimits);

            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> bvQueue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> bvRef = initExprWithFreshBreaker(expr, bvQueue);
            bv0.close();
            bv1.close();
            assertCollected("CompiledFilterTickBoundBindVariable.close() must close owned CompiledTickExpression", bvRef, bvQueue);

            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> selectorQueue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> selectorRef = initExprWithFreshBreaker(expr, selectorQueue);
            selector.close();
            selector.close();
            assertCollected("CompiledFilterLeanSelector.close() must close owned CompiledFilterTickBounds", selectorRef, selectorQueue);
            Reference.reachabilityFence(bv0);
            Reference.reachabilityFence(bv1);
            Reference.reachabilityFence(selector);
        });
    }

    @Test
    public void testCachedAsyncTickFiltersReleaseCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(FRI);
            execute("CREATE TABLE t_tick_cb (ts TIMESTAMP, k TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_tick_cb VALUES
                    ('2024-01-04T12:00:00.000000Z', '2024-01-04T12:00:00.000000Z', 1),
                    ('2024-01-05T01:30:00.000000Z', '2024-01-05T01:30:00.000000Z', 20),
                    ('2024-01-05T12:00:00.000000Z', '2024-01-05T12:00:00.000000Z', 2),
                    ('2024-01-06T12:00:00.000000Z', '2024-01-06T12:00:00.000000Z', 3)
                    """);

            // Async Java filter (EqTimestampCompiledTickExprFunction)
            assertCachedFilterReleasesBreaker(
                    "SELECT * FROM t_tick_cb WHERE k IN '$today'",
                    SqlJitMode.JIT_MODE_DISABLED,
                    22L,
                    3L
            );
            // Async JIT filter (CompiledFilterTickBounds + CompiledFilterTickBoundBindVariable + Java fallback)
            assertCachedFilterReleasesBreaker(
                    "SELECT * FROM t_tick_cb WHERE k IN '$today'",
                    SqlJitMode.JIT_MODE_ENABLED,
                    22L,
                    3L
            );
            // Async JIT filter with lean selector (CompiledFilterLeanSelector)
            assertCachedFilterReleasesBreaker(
                    "SELECT * FROM t_tick_cb WHERE k IN '$todayT01:30@Europe/London'",
                    SqlJitMode.JIT_MODE_ENABLED,
                    20L,
                    0L
            );

            // Init-time reversed-range throw must also release the breaker on a cached factory.
            assertCachedFilterThrowReleasesBreaker(
                    "SELECT * FROM t_tick_cb WHERE k IN '[$tomorrow..$yesterday]'",
                    SqlJitMode.JIT_MODE_DISABLED,
                    false,
                    "Invalid date range: start is after end"
            );
            // Init-time cancellation must also release the breaker on a cached factory.
            assertCachedFilterThrowReleasesBreaker(
                    "SELECT * FROM t_tick_cb WHERE k IN '[$today..$today + 10000d]'",
                    SqlJitMode.JIT_MODE_DISABLED,
                    true,
                    "cancelled"
            );

            // Worker-clone EqTimestampCompiledTickExprFunction with deferred compiledExpr == null
            // must close cleanly without throwing.
            final InTimestampTimestampFunctionFactory factory = new InTimestampTimestampFunctionFactory();
            final ObjList<Function> args = new ObjList<>();
            args.add(TimestampConstant.newInstance(FRI, ColumnType.TIMESTAMP));
            args.add(StrConstant.newInstance("$today"));
            final IntList positions = new IntList();
            positions.add(0);
            positions.add(10);
            try (SqlExecutionContextImpl cloneCtx = new SqlExecutionContextImpl(engine, 1)) {
                cloneCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                cloneCtx.setCompilingWorkerClone(true);
                final Function cloneFn = factory.newInstance(0, args, positions, configuration, cloneCtx);
                try {
                    cloneFn.close();
                } finally {
                    Misc.free(cloneFn);
                }
            }
        });
    }

    @Test
    public void testNanosBounds() throws Exception {
        final CompiledFilterTickBounds bounds = newBounds("$now - 1h..$now", ColumnType.TIMESTAMP_NANO, 1, false);
        setCurrentMicros(FRI);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, (FRI - Micros.HOUR_MICROS) * 1000, FRI * 1000);
    }

    // Initializes the selector at the clock, and checks it and the interval counts of its bounds,
    // given as pairs of the bounds and their count.
    private static void assertLeanSelector(CompiledFilterLeanSelector selector, long micros, long expected, Object... boundsAndCounts) {
        setCurrentMicros(micros);
        selector.init(null, sqlExecutionContext);
        for (int i = 0; i < boundsAndCounts.length; i += 2) {
            Assert.assertEquals("bounds " + i / 2, (int) (Integer) boundsAndCounts[i + 1], ((CompiledFilterTickBounds) boundsAndCounts[i]).getIntervalCount());
        }
        Assert.assertEquals(expected, selector.getLong(null));
    }

    private static void assertBounds(CompiledFilterTickBounds bounds, long... expected) {
        Assert.assertEquals(expected.length, 2 * bounds.getMaxIntervalCount());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals("bound " + i, expected[i], bounds.getBound(i));
        }
    }

    private static void assertCollected(
            String message,
            WeakReference<NetworkSqlExecutionCircuitBreaker> ref,
            ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue
    ) throws InterruptedException {
        for (int i = 0; i < 40 && ref.get() != null; i++) {
            System.gc();
            if (queue.remove(50) != null) {
                break;
            }
        }
        Assert.assertNull(message, ref.get());
    }

    private static CompiledFilterTickBounds newBounds(
            String expression,
            int timestampType,
            int maxIntervalCount,
            boolean isDate
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final CompiledTickExpression compiledExpr = IntervalUtils.compileTickExpr(
                driver,
                configuration,
                expression,
                0,
                expression.length(),
                0
        );
        return new CompiledFilterTickBounds(compiledExpr, driver.getTimestampType(), maxIntervalCount, isDate);
    }

    private static long sumV(RecordCursorFactory factory, SqlExecutionContextImpl ctx) throws SqlException {
        long sum = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                sum += rec.getInt(2);
            }
        }
        return sum;
    }

    private void assertCachedFilterReleasesBreaker(
            String sql,
            int jitMode,
            long expectedFriSum,
            long expectedSatSum
    ) throws Exception {
        try (RecordCursorFactory factory = compileCacheable(sql, jitMode)) {
            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> cbRef = executeAndCloseCancelledBreaker(
                    factory,
                    jitMode,
                    FRI,
                    expectedFriSum,
                    queue
            );
            assertCollected(sql + " (jit=" + jitMode + ") retained closed circuit breaker while cached", cbRef, queue);

            // Reusing the cached factory at the same "now" and on the next day must return exact
            // results with no stale-breaker misfires.
            try (
                    NetworkSqlExecutionCircuitBreaker cb2 = new NetworkSqlExecutionCircuitBreaker(
                            engine,
                            new DefaultSqlExecutionCircuitBreakerConfiguration()
                    );
                    SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(engine, 1)
            ) {
                ctx2.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb2);
                ctx2.setJitMode(jitMode);
                setCurrentMicros(FRI);
                ctx2.initNow();
                Assert.assertEquals(expectedFriSum, sumV(factory, ctx2));

                setCurrentMicros(SAT);
                ctx2.initNow();
                Assert.assertEquals(expectedSatSum, sumV(factory, ctx2));
            }
        }
    }

    private void assertCachedFilterThrowReleasesBreaker(
            String sql,
            int jitMode,
            boolean cancelBefore,
            String expectedMessageSubstring
    ) throws Exception {
        try (RecordCursorFactory factory = compileCacheable(sql, jitMode)) {
            final ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue = new ReferenceQueue<>();
            final WeakReference<NetworkSqlExecutionCircuitBreaker> cbRef = executeExpectThrowAndCloseBreaker(
                    factory,
                    jitMode,
                    cancelBefore,
                    expectedMessageSubstring,
                    queue
            );
            assertCollected(sql + " retained closed circuit breaker after init() failure", cbRef, queue);
            Reference.reachabilityFence(factory);
        }
    }

    private RecordCursorFactory compileCacheable(String sql, int jitMode) throws SqlException {
        try (
                SqlExecutionContextImpl compileCtx = new SqlExecutionContextImpl(engine, 1);
                SqlCompiler compiler = engine.getSqlCompiler()
        ) {
            compileCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
            compileCtx.setJitMode(jitMode);
            setCurrentMicros(FRI);
            compileCtx.initNow();
            final CompiledQuery cq = compiler.compile(sql, compileCtx);
            Assert.assertTrue(sql, cq.isCacheable());
            return cq.getRecordCursorFactory();
        }
    }

    private WeakReference<NetworkSqlExecutionCircuitBreaker> executeAndCloseCancelledBreaker(
            RecordCursorFactory factory,
            int jitMode,
            long now,
            long expectedSum,
            ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue
    ) throws SqlException {
        final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(
                engine,
                new DefaultSqlExecutionCircuitBreakerConfiguration()
        );
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
            ctx.setJitMode(jitMode);
            setCurrentMicros(now);
            ctx.initNow();
            Assert.assertEquals(expectedSum, sumV(factory, ctx));
            cb.cancel();
            cb.close();
            ctx.with(DenyAllSecurityContext.INSTANCE, null, null, -1, null);
        }
        return new WeakReference<>(cb, queue);
    }

    private WeakReference<NetworkSqlExecutionCircuitBreaker> executeExpectThrowAndCloseBreaker(
            RecordCursorFactory factory,
            int jitMode,
            boolean cancelBefore,
            String expectedMessageSubstring,
            ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue
    ) throws SqlException {
        final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(
                engine,
                new DefaultSqlExecutionCircuitBreakerConfiguration()
        );
        if (cancelBefore) {
            cb.cancel();
        }
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
            ctx.setJitMode(jitMode);
            setCurrentMicros(FRI);
            ctx.initNow();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                while (cursor.hasNext()) {
                    Assert.fail("Expected CairoException");
                }
                Assert.fail("Expected CairoException");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), expectedMessageSubstring);
            } finally {
                cb.close();
                ctx.with(DenyAllSecurityContext.INSTANCE, null, null, -1, null);
            }
        }
        return new WeakReference<>(cb, queue);
    }

    private WeakReference<NetworkSqlExecutionCircuitBreaker> initBoundsWithFreshBreaker(
            CompiledFilterTickBounds bounds,
            ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue,
            String expectedErrorSubstring
    ) {
        final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(
                engine,
                new DefaultSqlExecutionCircuitBreakerConfiguration()
        );
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
            ctx.initNow();
            if (expectedErrorSubstring == null) {
                bounds.init(ctx);
            } else {
                try {
                    bounds.init(ctx);
                    Assert.fail("Expected CairoException containing: " + expectedErrorSubstring);
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), expectedErrorSubstring);
                }
            }
            cb.close();
            ctx.with(DenyAllSecurityContext.INSTANCE, null, null, -1, null);
        }
        return new WeakReference<>(cb, queue);
    }

    private WeakReference<NetworkSqlExecutionCircuitBreaker> initExprWithFreshBreaker(
            CompiledTickExpression expr,
            ReferenceQueue<NetworkSqlExecutionCircuitBreaker> queue
    ) {
        final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(
                engine,
                new DefaultSqlExecutionCircuitBreakerConfiguration()
        );
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
            ctx.initNow();
            expr.init(null, ctx);
            cb.close();
            ctx.with(DenyAllSecurityContext.INSTANCE, null, null, -1, null);
        }
        return new WeakReference<>(cb, queue);
    }
}
