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

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.ExpiryPolicyFunction;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.griffin.model.TickExprEngineJobTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies that non-exact monotonic TICK predicates share a single {@link CompiledTickExpression}
 * and single per-open raw interval evaluation between {@link TimestampMonotonicInverter} and the
 * primary residual {@code in()} filter, and that JIT compilation skips opening a symbol-table probe
 * cursor when the residual filter references no {@code SYMBOL} column.
 */
public class MonotonicTickSharedEvaluationTest extends AbstractCairoTest {
    private static final long DAY1_MICROS = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
    private static final long DAY2_MICROS = MicrosFormatUtils.parseTimestamp("2025-02-03T12:00:00.000000Z");
    private static final StringSink sinkA = new StringSink();
    private static final StringSink sinkB = new StringSink();

    @Test
    public void testAdaptiveSymbolPatternBailOutAndCoveringRoutes() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            execute("""
                    CREATE TABLE t_idx (
                        id INT,
                        sym SYMBOL INDEX,
                        s STRING,
                        ts TIMESTAMP,
                        ts2 TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                    """);
            execute("""
                    CREATE TABLE t_cov (
                        id INT,
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (s, ts),
                        s STRING,
                        ts TIMESTAMP,
                        ts2 TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                    """);
            final String rows = """
                    (1, 'alpha', 'beta1', '2024-12-27T06:00:00.000000Z', '2024-12-27T06:00:00.000000Z'),
                    (2, 'alpha', 'other', '2024-12-27T09:00:00.000000Z', '2024-12-27T09:00:00.000000Z'),
                    (3, 'gamma', 'beta2', '2024-12-27T11:00:00.000000Z', '2024-12-27T11:00:00.000000Z'),
                    (4, 'apricot', 'beta3', '2025-01-03T08:00:00.000000Z', '2025-01-03T08:00:00.000000Z'),
                    (5, 'alpha', 'beta4', '2025-01-10T08:00:00.000000Z', '2025-01-10T08:00:00.000000Z')
                    """;
            execute("INSERT INTO t_idx VALUES " + rows);
            execute("INSERT INTO t_cov VALUES " + rows);

            final boolean prevParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                sqlExecutionContext.setParallelFilterEnabled(true);

                // Non-covering index + non-thread-safe s ~ '^beta' forces tryGenerateAdaptiveSymbolPatternScan
                // to free patternFilter (releasing the inverter claim) and bail out to the ordinary scan.
                final String bailOutSql = "SELECT id FROM t_idx WHERE sym ~ '^a.*' AND s ~ '^beta' AND dateadd('M', 1, ts) IN '$today'";
                final String bailOutOracle = "SELECT id FROM t_idx WHERE sym ~ '^a.*' AND s ~ '^beta' AND dateadd('M', 1, ts2) IN '$today'";
                assertSingleCompileAndEval(bailOutSql, bailOutOracle, false);

                // Thread-safe adaptive route (no bail-out): compiles and validates once, matches oracle.
                final String adaptiveSql = "SELECT id FROM t_idx WHERE sym ~ '^a.*' AND dateadd('M', 1, ts) IN '$today'";
                final String adaptiveOracle = "SELECT id FROM t_idx WHERE sym ~ '^a.*' AND dateadd('M', 1, ts2) IN '$today'";
                assertCompileCountsAndRows(adaptiveSql, adaptiveOracle, 1, 1);

                // Covering posting-index route with non-thread-safe sibling residual.
                final String coveringSql = "SELECT sym, ts FROM t_cov WHERE sym ~ '^a.*' AND s ~ '^beta' AND dateadd('M', 1, ts) IN '$today'";
                final String coveringOracle = "SELECT sym, ts FROM t_cov WHERE sym ~ '^a.*' AND s ~ '^beta' AND dateadd('M', 1, ts2) IN '$today'";
                assertCompileCountsAndRows(coveringSql, coveringOracle, 1, 1);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(prevParallel);
            }
        });
    }

    @Test
    public void testExpireRowsPolicySharesInverterAndForwardsFlag() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            execute("""
                    CREATE TABLE base_exp (
                        id INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO base_exp VALUES
                        (1, '2025-01-25T10:00:00.000000Z'),
                        (2, '2025-01-27T08:00:00.000000Z'),
                        (3, '2025-01-27T23:30:00.000000Z')
                    """);
            drainWalQueue();

            // EXPIRE ROWS WHEN NOT (...) expands to NOT (NOT (dateadd('h', 1, ts) IN '$today')),
            // keeping rows whose shifted timestamp falls in $today and preserving single compile/eval.
            execute("CREATE MATERIALIZED VIEW mv_exp AS (SELECT id, ts FROM base_exp) EXPIRE ROWS WHEN NOT (dateadd('h', 1, ts) IN '$today')");
            drainWalAndMatViewQueues();

            final long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
            final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
            final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
            try (RecordCursorFactory factory = select("SELECT id FROM mv_exp ORDER BY id")) {
                Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
                Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                final long openEvalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(factory, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - openEvalBefore);
                TestUtils.assertEquals("id\n2\n", sinkA);
            }

            execute("CREATE MATERIALIZED VIEW mv_exp_rev AS (SELECT id, ts FROM base_exp) EXPIRE ROWS WHEN NOT (dateadd('M', 1, ts) IN '$today+18h..$now')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT id FROM mv_exp_rev").noLeakCheck().returns("id\n");
        });
    }

    @Test
    public void testFailurePathsReuseAndModeSwitch() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_fail", false);

            // Date-variable TICK that compiles into IR once and fails validate() on non-exact wrapper.
            final String overflowTick = "'$today-8000d..$today#mon'";
            long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
            long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
            assertExceptionNoLeakCheck(
                    "SELECT id FROM t_fail WHERE dateadd('M', 1, ts) IN " + overflowTick,
                    51,
                    "Date range expansion produces too many intervals (max 1024)"
            );
            Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
            Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);

            // Same TICK failing validate() inside isTickInversionExact() (dateadd('h', 1, ts)):
            // still compiles only once because the residual filter reuses the shared inverter.
            compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
            assertExceptionNoLeakCheck(
                    "SELECT id FROM t_fail WHERE dateadd('h', 1, ts) IN " + overflowTick,
                    51,
                    "Date range expansion produces too many intervals (max 1024)"
            );
            Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);

            // Same TICK failing validate() on non-designated ts2 (isSharing == false) frees its own compiled expression.
            compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
            assertExceptionNoLeakCheck(
                    "SELECT id FROM t_fail WHERE dateadd('M', 1, ts2) IN " + overflowTick,
                    52,
                    "Date range expansion produces too many intervals (max 1024)"
            );
            Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);

            // Multi-argument discrete IN list (isIntervalSearch returns false).
            assertQuery("SELECT id FROM t_fail WHERE ts2 IN ('2024-12-27T06:00:00.000000Z', '2025-01-03T08:00:00.000000Z') ORDER BY id")
                    .noLeakCheck()
                    .returns("id\n1\n4\n");

            // Table stays usable after validation failures.
            assertQuery("SELECT count() FROM t_fail").noLeakCheck().noRandomAccess().expectSize().returns("count\n6\n");

            // Disallowed non-deterministic materialized view compile.
            createMicrosTable("t_fail_wal", true);
            assertExceptionNoLeakCheck(
                    "CREATE MATERIALIZED VIEW mv_bad AS (SELECT ts, count() cnt FROM t_fail_wal WHERE dateadd('M', 1, ts) IN '$today' SAMPLE BY 1h)",
                    104,
                    "non-deterministic function cannot be used in materialized view: $today"
            );

            // Same-now switch from TICK_EVAL_DEFER_RANGE_ORDER to TICK_EVAL_STRICT on a reversed range.
            final String revSql = "SELECT id FROM t_fail WHERE dateadd('M', 1, ts) IN '$today+18h..$now'";
            try (RecordCursorFactory factory = select(revSql)) {
                sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER);
                try {
                    long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                    drainCursor(factory, sqlExecutionContext, sinkA);
                    Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                    TestUtils.assertEquals("id\n", sinkA);
                } finally {
                    sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                }

                sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                try {
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected reversed-range error under TICK_EVAL_STRICT");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date range: start is after end");
                    }
                } finally {
                    sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                }
            }

            // Reusing a compiled query after INSERT and TRUNCATE, and recompiling after ALTER TABLE.
            try (RecordCursorFactory factory = select("SELECT id FROM t_fail WHERE dateadd('M', 1, ts) IN '$today' ORDER BY id")) {
                assertFactory(factory).withContext(sqlExecutionContext).returns("id\n1\n2\n");

                execute("INSERT INTO t_fail VALUES (99, 'a', 'z', '2024-12-27T20:00:00.000000Z', '2024-12-27T20:00:00.000000Z')");
                assertFactory(factory).withContext(sqlExecutionContext).returns("id\n1\n2\n99\n");

                execute("TRUNCATE TABLE t_fail");
                assertFactory(factory).withContext(sqlExecutionContext).returns("id\n");

                execute("INSERT INTO t_fail VALUES (7, 'a', 'z', '2024-12-27T20:00:00.000000Z', '2024-12-27T20:00:00.000000Z')");
                execute("ALTER TABLE t_fail ADD COLUMN extra INT");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected TableReferenceOutOfDateException after ALTER TABLE");
                } catch (TableReferenceOutOfDateException expected) {
                    // Schema version changed; caller recompiles cleanly.
                }
            }
            assertSingleCompileAndEval(
                    "SELECT id FROM t_fail WHERE dateadd('M', 1, ts) IN '$today' ORDER BY id",
                    "SELECT id FROM t_fail WHERE dateadd('M', 1, ts2) IN '$today' ORDER BY id",
                    true
            );
        });
    }

    @Test
    public void testFoldInvertProbeNoneSkipsRedundantCompile() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_none", false);

            // (ts + null::LONG) has LONG_NULL constant offset, so foldInvertProbe returns NONE
            // before compileTickExpr runs inside WhereClauseParser.
            final String sql = "SELECT id FROM t_none WHERE (ts + null::LONG) IN '[$today-7d..$today]'";
            long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
            long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
                Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                assertFactory(factory).withContext(sqlExecutionContext).returns("id\n");
            }

            // Runtime-constant offset ($1) also returns NONE from foldInvertProbe without constant-folding away.
            bindVariableService.clear();
            bindVariableService.setLong(0, 0L);
            final String bindSql = "SELECT id FROM t_none WHERE (ts + $1) IN '$today' ORDER BY id";
            compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
            valBefore = CompiledTickExpression.getValidateCallCountForTesting();
            try (RecordCursorFactory factory = select(bindSql)) {
                Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
                Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                assertFactory(factory).withContext(sqlExecutionContext).returns("id\n5\n");
            }
        });
    }

    @Test
    public void testJitSymbolProbeSkipAndCompoundSymbolFilter() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_jit", false);

            final int prevJit = sqlExecutionContext.getJitMode();
            final boolean prevParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                sqlExecutionContext.setParallelFilterEnabled(true);

                // Non-symbol residual filter skips JIT symbol-table probe cursor: evalCompile == 1 (validate only).
                assertSingleCompileAndEval(
                        "SELECT id FROM t_jit WHERE id > 0 AND dateadd('M', 1, ts) IN '$today' ORDER BY id",
                        "SELECT id FROM t_jit WHERE id > 0 AND dateadd('M', 1, ts2) IN '$today' ORDER BY id",
                        true
                );

                // Compound unindexed SYMBOL filter still supplies a real SymbolTableSource (no NPE),
                // compiles and validates once, and evaluates once per execution open.
                assertSingleCompileAndEval(
                        "SELECT id FROM t_jit WHERE sym = 'a' AND dateadd('M', 1, ts) IN '$today' ORDER BY id",
                        "SELECT id FROM t_jit WHERE sym = 'a' AND dateadd('M', 1, ts2) IN '$today' ORDER BY id",
                        false
                );

                // Reversed range under compound unindexed SYMBOL filter: the lenient JIT compile probe
                // must NOT publish empty raw intervals that mask the strict error at the exact same now.
                try (RecordCursorFactory factory = select(
                        "SELECT id FROM t_jit WHERE sym = 'a' AND dateadd('M', 1, ts) IN '$today+18h..$now'"
                )) {
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected reversed-range error after lenient JIT compile probe");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date range: start is after end");
                    }
                }

                // Plain JIT-compiled controls (including date-variable TICK via CompiledFilterTickBounds).
                setCurrentMicros(DAY1_MICROS);
                assertQuery("SELECT id FROM t_jit WHERE sym = 'a' AND ts2 IN '$today' ORDER BY id")
                        .noLeakCheck()
                        .returns("id\n5\n");
                assertQuery("SELECT id FROM t_jit WHERE id > 1 AND ts2 IN '$today' ORDER BY id")
                        .noLeakCheck()
                        .returns("id\n5\n");

                // Exact monotonic TICK (no residual filter: residualIntervals == null during inverter.evaluate).
                assertQuery("SELECT id FROM t_jit WHERE dateadd('h', 1, ts) IN '$today' ORDER BY id")
                        .noLeakCheck()
                        .returns("id\n5\n");

                // Static interval scan (RuntimeIntervalModel.isStatic() == true).
                assertQuery("SELECT id FROM t_jit WHERE ts IN '2024-12-27' ORDER BY id")
                        .noLeakCheck()
                        .returns("id\n1\n2\n");
            } finally {
                sqlExecutionContext.setJitMode(prevJit);
                sqlExecutionContext.setParallelFilterEnabled(prevParallel);
            }
        });
    }

    @Test
    public void testNearMaxNanosTickSharesValidationAndExpression() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            execute("""
                    CREATE TABLE t_ns (
                        id INT,
                        ts TIMESTAMP_NS,
                        ts2 TIMESTAMP_NS
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_ns VALUES
                        (1, '2025-01-27T06:00:00.000000000Z', '2025-01-27T06:00:00.000000000Z'),
                        (2, '2025-01-28T00:30:00.000000000Z', '2025-01-28T00:30:00.000000000Z'),
                        (3, '2261-12-31T23:00:00.000000000Z', '2261-12-31T23:00:00.000000000Z')
                    """);

            // isTickInversionExact() calls tickExpr.validate() before probeTickInversionExact()
            // returns false near the TIMESTAMP_NS ceiling. The residual filter must reuse both the
            // compiled expression and the completed validation.
            final String sql = "SELECT id FROM t_ns WHERE dateadd('h', -1, ts) IN '[$today,2262-04-11T23:30:00]' ORDER BY id";
            final String oracle = "SELECT id FROM t_ns WHERE dateadd('h', -1, ts2) IN '[$today,2262-04-11T23:30:00]' ORDER BY id";
            assertSingleCompileAndEval(sql, oracle, true);
        });
    }

    @Test
    public void testNoIrAndParseFirstCalendarListCompileAndEvaluateOnce() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicLong clockMicros = new AtomicLong(DAY1_MICROS);
            final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> TestTickCalendarService.INSTANCE;
                }
            };
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public @NotNull FactoryProvider getFactoryProvider() {
                    return factoryProvider;
                }

                @Override
                public @NotNull MicrosecondClock getMicrosecondClock() {
                    return clockMicros::get;
                }

                @Override
                public @NotNull NanosecondClock getNanosecondClock() {
                    return () -> clockMicros.get() * 1_000L;
                }

                @Override
                public int getSqlIntervalMaxIntervalsAfterMerge() {
                    return 2048;
                }
            };
            try (
                    CairoEngine calEngine = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(calEngine, 1)
            ) {
                ctx.with(AllowAllSecurityContext.INSTANCE);
                ctx.initNow();
                calEngine.execute("""
                        CREATE TABLE t_cal (
                            id INT,
                            ts TIMESTAMP,
                            ts2 TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                        """, ctx);
                calEngine.execute("""
                        INSERT INTO t_cal VALUES
                            (1, '2024-12-27T14:30:00.000000Z', '2024-12-27T14:30:00.000000Z'),
                            (2, '2024-12-24T10:00:00.000000Z', '2024-12-24T10:00:00.000000Z'),
                            (3, '2025-01-24T09:00:00.000000Z', '2025-01-24T09:00:00.000000Z'),
                            (4, '2025-01-27T14:00:00.000000Z', '2025-01-27T14:00:00.000000Z'),
                            (5, '2025-01-03T15:00:00.000000Z', '2025-01-03T15:00:00.000000Z')
                        """, ctx);

                final String[] predicates = {
                        // Pure-OSS COMPILE_NONE forms on both non-exact and exact-for-finite wrappers.
                        "dateadd('M', 1, {ts}) IN '[$today@UTC, 2025-01-24]'",
                        "dateadd('h', 1, {ts}) IN '[$today@UTC, 2025-01-24]'",
                        "dateadd('M', 1, {ts}) IN '[$today@UTC,2025-01-24T[00..23]:[00,30]:00]'",
                        "dateadd('h', 1, {ts}) IN '[$today@UTC,2025-01-24T[00..23]:[00,30]:00]'",
                        // Overflowing HDR_PARSE_FIRST_BIT calendar list (#XNYS, 1440 leaves merged across open session).
                        "dateadd('M', 1, {ts}) IN '[$today,2025-01-27T[00..23]:[00..59]:00]#XNYS;1m'"
                };

                try (SqlCompiler compiler = calEngine.getSqlCompiler()) {
                    for (String pred : predicates) {
                        clockMicros.set(DAY1_MICROS);
                        ctx.initNow();
                        final String sql = "SELECT id FROM t_cal WHERE " + pred.replace("{ts}", "ts") + " ORDER BY id";
                        final String oracleSql = "SELECT id FROM t_cal WHERE " + pred.replace("{ts}", "ts2") + " ORDER BY id";

                        final long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                        final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                        final CompiledQuery compiled = compiler.compile(sql, ctx);
                        try (RecordCursorFactory factory = compiled.getRecordCursorFactory()) {
                            Assert.assertEquals("compile count: " + sql, 1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
                            Assert.assertEquals("validate count: " + sql, 1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                            Assert.assertEquals("compile eval count: " + sql, 1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                            for (int pass = 0; pass < 3; pass++) {
                                if (pass == 2) {
                                    clockMicros.set(DAY2_MICROS);
                                }
                                ctx.initNow();
                                final long openEvalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                drainCursor(factory, ctx, sinkA);
                                Assert.assertEquals("open#" + pass + " eval count: " + sql, 1L, CompiledTickExpression.getEvaluateCallCountForTesting() - openEvalBefore);

                                try (RecordCursorFactory oracle = compiler.compile(oracleSql, ctx).getRecordCursorFactory()) {
                                    drainCursor(oracle, ctx, sinkB);
                                }
                                TestUtils.assertEquals("pass#" + pass + " " + sql, sinkB, sinkA);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testNonExactMonotonicTickCompilesAndEvaluatesOnce() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_micro", false);
            createMicrosTable("t_wal", true);
            // Include out-of-order insert on non-WAL table.
            execute("INSERT INTO t_micro VALUES (7, 'a', 'ooo', '2024-12-27T01:00:00.000000Z', '2024-12-27T01:00:00.000000Z')");
            execute("""
                    CREATE TABLE t_nano (
                        id INT,
                        ts TIMESTAMP_NS,
                        ts2 TIMESTAMP_NS
                    ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_nano VALUES
                        (1, '2024-12-27T06:00:00.000000000Z', '2024-12-27T06:00:00.000000000Z'),
                        (2, '2024-01-27T06:00:00.000000000Z', '2024-01-27T06:00:00.000000000Z'),
                        (3, '2025-01-03T10:00:00.000000000Z', '2025-01-03T10:00:00.000000000Z'),
                        (4, '2025-01-27T14:30:00.000000000Z', '2025-01-27T14:30:00.000000000Z')
                    """);
            execute("""
                    CREATE TABLE t_empty (
                        id INT,
                        ts TIMESTAMP,
                        ts2 TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            final String[] predicates = {
                    "dateadd('M', 1, {ts}) IN '$today'",
                    "dateadd('M', 1, {ts}) IN ('$today')",
                    "dateadd('y', 1, {ts}) IN '$today'",
                    "dateadd('M', 1, {ts}, 'America/New_York') IN '$today'",
                    "timestamp_floor_utc('1h', {ts}, null, '00:00', 'America/New_York') IN '$today'"
            };
            final int[] jitModes = {SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED};
            final boolean[] parallelModes = {true, false};
            final int prevJit = sqlExecutionContext.getJitMode();
            final boolean prevParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                for (int jitMode : jitModes) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (boolean parallel : parallelModes) {
                        sqlExecutionContext.setParallelFilterEnabled(parallel);
                        for (String pred : predicates) {
                            assertSingleCompileAndEval(
                                    "SELECT id FROM t_micro WHERE " + pred.replace("{ts}", "ts") + " ORDER BY id",
                                    "SELECT id FROM t_micro WHERE " + pred.replace("{ts}", "ts2") + " ORDER BY id",
                                    true
                            );
                        }
                    }
                }
                assertSingleCompileAndEval(
                        "SELECT id FROM t_wal WHERE dateadd('M', 1, ts) IN '$today' ORDER BY id",
                        "SELECT id FROM t_wal WHERE dateadd('M', 1, ts2) IN '$today' ORDER BY id",
                        true
                );
                assertSingleCompileAndEval(
                        "SELECT id FROM t_nano WHERE dateadd('M', 1, ts) IN '$today' ORDER BY id",
                        "SELECT id FROM t_nano WHERE dateadd('M', 1, ts2) IN '$today' ORDER BY id",
                        true
                );
                assertSingleCompileAndEval(
                        "SELECT id FROM t_nano WHERE timestamp_floor_utc('1h', ts, null, '00:00', 'America/New_York') IN '$today' ORDER BY id",
                        "SELECT id FROM t_nano WHERE timestamp_floor_utc('1h', ts2, null, '00:00', 'America/New_York') IN '$today' ORDER BY id",
                        true
                );
                assertSingleCompileAndEval(
                        "SELECT id FROM t_empty WHERE dateadd('M', 1, ts) IN '$today'",
                        "SELECT id FROM t_empty WHERE dateadd('M', 1, ts2) IN '$today'",
                        true
                );
            } finally {
                sqlExecutionContext.setJitMode(prevJit);
                sqlExecutionContext.setParallelFilterEnabled(prevParallel);
            }
        });
    }

    @Test
    public void testPlanSinkDoesNotPublishRawIntervals() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_plan", false);

            final String sql = "SELECT id FROM t_plan WHERE ts = $1 AND dateadd('M', 1, ts) IN '$today'";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, DAY1_MICROS);
            try (RecordCursorFactory factory = select(sql)) {
                // Rendering the plan twice before any cursor open must NOT populate residual intervals.
                for (int i = 0; i < 2; i++) {
                    planSink.of(factory, sqlExecutionContext);
                    TestUtils.assertContains(planSink.getSink(), "in []");
                }

                // Subsequent open with ts = NULL skips inverter.evaluate(); residual must still evaluate fresh.
                bindVariableService.setTimestamp(0, Long.MIN_VALUE);
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(factory, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                TestUtils.assertEquals("id\n", sinkA);
            }

            // EXPLAIN SELECT evaluates the shared TICK expression once on open.
            final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
            try (RecordCursorFactory explainFactory = select(
                    "EXPLAIN SELECT id FROM t_plan WHERE dateadd('M', 1, ts) IN '$today'"
            )) {
                final long openEvalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(explainFactory, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - openEvalBefore);
                TestUtils.assertContains(sinkA, "Interval forward scan on: t_plan");
            }
            Assert.assertTrue(CompiledTickExpression.getEvaluateCallCountForTesting() > evalBefore);
        });
    }

    @Test
    public void testRuntimeIntervalModelEarlyReturnDisarmsRemainingInverters() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_early", false);

            // 1. ts = $1 with $1 = NULL (both conjunct orders, plus a trailing non-inverter dynamic bound).
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Long.MIN_VALUE);
            bindVariableService.setTimestamp(1, DAY1_MICROS);
            try (RecordCursorFactory f1 = select("SELECT id FROM t_early WHERE ts = $1 AND ts = $2 AND dateadd('M', 1, ts) IN '$today'")) {
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(f1, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                TestUtils.assertEquals("id\n", sinkA);
            }
            try (RecordCursorFactory f2 = select("SELECT id FROM t_early WHERE dateadd('M', 1, ts) IN '$today' AND ts = $1")) {
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(f2, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                TestUtils.assertEquals("id\n", sinkA);
            }

            // 2. ts > $1 with $1 = Long.MAX_VALUE.
            bindVariableService.setTimestamp(0, Long.MAX_VALUE);
            try (RecordCursorFactory f3 = select("SELECT id FROM t_early WHERE ts > $1 AND dateadd('M', 1, ts) IN '$today'")) {
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(f3, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                TestUtils.assertEquals("id\n", sinkA);
            }

            // 3. ts IN $1 with $1 = null.
            bindVariableService.clear();
            bindVariableService.setStr(0, null);
            try (RecordCursorFactory f4 = select("SELECT id FROM t_early WHERE ts IN $1 AND dateadd('M', 1, ts) IN '$today'")) {
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(f4, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                TestUtils.assertEquals("id\n", sinkA);
            }

            // Reversed range must still throw when ts = $1 short-circuits interval calculation.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Long.MIN_VALUE);
            try (RecordCursorFactory fRev = select("SELECT id FROM t_early WHERE ts = $1 AND dateadd('M', 1, ts) IN '$today+18h..$now'")) {
                try (RecordCursor ignored = fRev.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected reversed-range error despite ts = NULL early return");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date range: start is after end");
                }
            }

            // Non-inverter dynamic bound following an early-returning NULL bound.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Long.MIN_VALUE);
            bindVariableService.setTimestamp(1, DAY1_MICROS);
            try (RecordCursorFactory fNonInv = select("SELECT id FROM t_early WHERE ts = $1 AND ts = $2")) {
                drainCursor(fNonInv, sqlExecutionContext, sinkA);
                TestUtils.assertEquals("id\n", sinkA);
            }

            // Aborted open #1 (ts = valid -> inverter publishes -> trailing ts IN $2 throws before
            // filter.init()) followed by same-now open #2 where ts = NULL returns early: the disarm
            // loop must clear the stale publication so open #2's residual filter evaluates fresh.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-12-27T06:00:00.000000Z"));
            bindVariableService.setStr(1, "not-a-timestamp");
            try (RecordCursorFactory fAbort = select(
                    "SELECT id FROM t_early WHERE ts IN $2 AND dateadd('M', 1, ts) IN '$today' AND ts = $1"
            )) {
                final long abortEvalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                try (RecordCursor ignored = fAbort.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected invalid date error on $2");
                } catch (SqlException | CairoException expected) {
                    // Open #1 aborted mid-calculateIntervals after inverter published.
                }
                Assert.assertEquals(
                        "expected inverter to evaluate and publish before $2 threw",
                        1L,
                        CompiledTickExpression.getEvaluateCallCountForTesting() - abortEvalBefore
                );

                bindVariableService.setTimestamp(0, Long.MIN_VALUE);
                bindVariableService.setStr(1, "2024-12-27");
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(fAbort, sqlExecutionContext, sinkA);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                TestUtils.assertEquals("id\n", sinkA);
            }
        });
    }

    @Test
    public void testSqlContextsAndRetries() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            createMicrosTable("t_ctx", false);
            execute("""
                    CREATE TABLE t_rhs (
                        k INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_rhs VALUES
                        (10, '2024-12-27T05:00:00.000000Z'),
                        (20, '2025-01-03T05:00:00.000000Z')
                    """);

            final String[][] pairs = {
                    {
                            "SELECT count() FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today'",
                            "SELECT count() FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today'"
                    },
                    {
                            "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' ORDER BY ts DESC LIMIT 1",
                            "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' ORDER BY ts2 DESC LIMIT 1"
                    },
                    {
                            "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' LIMIT -1",
                            "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' LIMIT -1"
                    },
                    {
                            "SELECT id, sym FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' LATEST ON ts PARTITION BY sym",
                            "SELECT id, sym FROM (SELECT id, sym, ts FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today') LATEST ON ts PARTITION BY sym"
                    },
                    {
                            "SELECT DISTINCT sym FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' ORDER BY sym",
                            "SELECT DISTINCT sym FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' ORDER BY sym"
                    },
                    {
                            "SELECT hour(ts) h, count() FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' GROUP BY h ORDER BY h",
                            "SELECT hour(ts2) h, count() FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' GROUP BY h ORDER BY h"
                    },
                    {
                            "SELECT a.id, b.k FROM t_ctx a ASOF JOIN t_rhs b WHERE dateadd('M', 1, a.ts) IN '$today' ORDER BY a.id",
                            "SELECT a.id, b.k FROM t_ctx a ASOF JOIN t_rhs b WHERE dateadd('M', 1, a.ts2) IN '$today' ORDER BY a.id"
                    },
                    {
                            "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' AND dateadd('M', 1, ts) IN '$today' ORDER BY id",
                            "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' AND dateadd('M', 1, ts2) IN '$today' ORDER BY id"
                    },
                    {
                            "WITH c AS (SELECT id, ts FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today') SELECT c1.id FROM c c1 JOIN c c2 ON c1.id = c2.id ORDER BY c1.id",
                            "WITH c AS (SELECT id, ts2 FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today') SELECT c1.id FROM c c1 JOIN c c2 ON c1.id = c2.id ORDER BY c1.id"
                    },
                    {
                            "SELECT id FROM (SELECT id FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today') ORDER BY id",
                            "SELECT id FROM (SELECT id FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today') ORDER BY id"
                    }
            };
            for (String[] pair : pairs) {
                setCurrentMicros(DAY1_MICROS);
                assertSqlCursors(pair[1], pair[0]);
                setCurrentMicros(DAY2_MICROS);
                assertSqlCursors(pair[1], pair[0]);
            }

            // Single-compile check on representative contexts: duplicate conjuncts compile 1 per conjunct (2 total).
            setCurrentMicros(DAY1_MICROS);
            assertCompileCountsAndRows(
                    "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' AND dateadd('M', 1, ts) IN '$today' ORDER BY id",
                    "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' AND dateadd('M', 1, ts2) IN '$today' ORDER BY id",
                    2,
                    2
            );
            assertSingleCompileAndEval(
                    "SELECT count() FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today'",
                    "SELECT count() FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today'",
                    true
            );
            assertSingleCompileAndEval(
                    "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts) IN '$today' ORDER BY ts DESC LIMIT 1",
                    "SELECT id FROM t_ctx WHERE dateadd('M', 1, ts2) IN '$today' ORDER BY ts2 DESC LIMIT 1",
                    true
            );
        });
    }

    @Test
    public void testTimestampMonotonicInverterSharingContracts() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(DAY1_MICROS);
            final String expr = "$today";
            final CompiledTickExpression tick = IntervalUtils.compileTickExpr(
                    MicrosTimestampDriver.INSTANCE,
                    configuration,
                    expr,
                    0,
                    expr.length(),
                    0
            );
            final LongList out = new LongList();
            final LongList residual = new LongList();
            final LongList other = new LongList();

            // Point-bound inverter (tickExpr == null) cannot be claimed.
            try (TimestampMonotonicInverter pointInv = new TimestampMonotonicInverter(
                    null, null, (short) 0, Long.MIN_VALUE, null, (short) 0, Long.MAX_VALUE, false, MicrosTimestampDriver.INSTANCE
            )) {
                Assert.assertFalse(pointInv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));
                Assert.assertNull(pointInv.getTickExpr());
            }

            // Exact inverter cannot be claimed.
            final CompiledTickExpression exactTick = IntervalUtils.compileTickExpr(
                    NanosTimestampDriver.INSTANCE,
                    configuration,
                    expr,
                    0,
                    expr.length(),
                    0
            );
            try (TimestampMonotonicInverter exactInv = new TimestampMonotonicInverter(
                    null, exactTick, NanosTimestampDriver.INSTANCE, true, 0
            )) {
                Assert.assertFalse(exactInv.canClaimForResidual(ColumnType.TIMESTAMP_NANO, expr));
            }

            final TimestampMonotonicInverter inv = new TimestampMonotonicInverter(
                    null, tick, MicrosTimestampDriver.INSTANCE, false, 0
            );
            try {
                // Type and expression mismatch checks.
                Assert.assertFalse(inv.canClaimForResidual(ColumnType.TIMESTAMP_NANO, expr));
                Assert.assertFalse(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, "$yesterday"));
                Assert.assertTrue(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));
                Assert.assertFalse(inv.isTickValidated());

                // Claim, verify double-claim blocked, non-matching release leaves claim intact.
                inv.claimResidual(residual);
                Assert.assertFalse(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));
                inv.releaseResidual(other);
                Assert.assertFalse(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));

                // Publish via 2-arg evaluate(), then verify single-use hit consumes and second call re-evaluates.
                long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                inv.evaluate(out, sqlExecutionContext);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                Assert.assertEquals(2, residual.size());

                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                inv.ensureRawTickIntervals(residual, sqlExecutionContext);
                Assert.assertEquals(0L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                inv.ensureRawTickIntervals(residual, sqlExecutionContext);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                // now mismatch causes re-evaluation.
                out.clear();
                inv.evaluate(out, sqlExecutionContext, true);
                setCurrentMicros(DAY2_MICROS);
                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                inv.ensureRawTickIntervals(residual, sqlExecutionContext);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                // evalFlags mismatch causes re-evaluation.
                out.clear();
                inv.evaluate(out, sqlExecutionContext, true);
                sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER);
                try {
                    evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                    inv.ensureRawTickIntervals(residual, sqlExecutionContext);
                    Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                } finally {
                    sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                }

                // 1-arg evaluate(out) disarms prior publication.
                out.clear();
                inv.evaluate(out, sqlExecutionContext, true);
                out.clear();
                inv.evaluate(out);
                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                inv.ensureRawTickIntervals(residual, sqlExecutionContext);
                Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                // Release allows re-claim via factory; test disallowing non-deterministic functions
                // does not close the borrowed tickExpr, and background job skips validate().
                inv.releaseResidual(residual);
                Assert.assertTrue(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));

                final InTimestampTimestampFunctionFactory factory = new InTimestampTimestampFunctionFactory();
                final ObjList<Function> args = new ObjList<>();
                final IntList argPositions = new IntList();
                args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_MICRO));
                args.add(StrConstant.newInstance(expr));
                argPositions.add(0);
                argPositions.add(10);
                sqlExecutionContext.setAllowNonDeterministicFunction(false);
                try {
                    factory.newInstanceWithSharedTick(args, argPositions, configuration, sqlExecutionContext, inv);
                    Assert.fail("expected non-deterministic rejection");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "non-deterministic function cannot be used in materialized view: $today");
                } finally {
                    sqlExecutionContext.setAllowNonDeterministicFunction(true);
                    Misc.freeObjList(args);
                }
                // Validation succeeded before the non-deterministic rejection, and claim was never taken.
                Assert.assertTrue(inv.isTickValidated());
                Assert.assertTrue(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));

                // Passing an unvalidated inverter under a background job skips validate().
                final CompiledTickExpression bgTick = IntervalUtils.compileTickExpr(
                        MicrosTimestampDriver.INSTANCE, configuration, expr, 0, expr.length(), 0);
                try (
                        TimestampMonotonicInverter bgInv = new TimestampMonotonicInverter(null, bgTick, MicrosTimestampDriver.INSTANCE, false, 0);
                        SqlExecutionContextImpl bgCtx = TickExprEngineJobTest.newEngineJobContext()
                ) {
                    args.clear();
                    args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_MICRO));
                    args.add(StrConstant.newInstance(expr));
                    final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                    try (Function fn = factory.newInstanceWithSharedTick(args, argPositions, configuration, bgCtx, bgInv)) {
                        Assert.assertEquals(0L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                        Assert.assertFalse(bgInv.isTickValidated());
                        Assert.assertFalse(bgInv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));

                        // Verify tickEvalFlags differentiates lenient background jobs from strict/deferred contexts.
                        Assert.assertEquals((byte) 1, IntervalUtils.tickEvalFlags(bgCtx));
                        Assert.assertEquals((byte) 2, IntervalUtils.tickEvalFlags(sqlExecutionContext));

                        // A second primary call while bgInv is already claimed falls back to compiling its own expression.
                        final ObjList<Function> args2 = new ObjList<>();
                        args2.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_MICRO));
                        args2.add(StrConstant.newInstance(expr));
                        final long fallbackCompileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
                        try (Function fallback = factory.newInstanceWithSharedTick(args2, argPositions, configuration, sqlExecutionContext, bgInv)) {
                            Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - fallbackCompileBefore);
                            Assert.assertNotNull(fallback);
                        }
                    }
                    Assert.assertTrue(bgInv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));
                }

                // setExpiryPolicy(true) on a deferred worker clone (compiledExpr == null, sharedInverter == null).
                args.clear();
                args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_MICRO));
                args.add(StrConstant.newInstance("$today+18h..$now"));
                sqlExecutionContext.setCompilingWorkerClone(true);
                final Function deferredWorker;
                try {
                    deferredWorker = factory.newInstanceWithSharedTick(args, argPositions, configuration, sqlExecutionContext, inv);
                } finally {
                    sqlExecutionContext.setCompilingWorkerClone(false);
                }
                try (Function fn = deferredWorker) {
                    ((ExpiryPolicyFunction) fn).setExpiryPolicy(true);
                    setCurrentMicros(DAY1_MICROS);
                    fn.init(null, sqlExecutionContext);
                }

                // setExpiryPolicy(true) on a shared EqTimestampCompiledTickExprFunction forwards to
                // the inverter's CompiledTickExpression so reversed ranges evaluate without error.
                final String revExpr = "$today+18h..$now";
                final CompiledTickExpression revTick = IntervalUtils.compileTickExpr(
                        MicrosTimestampDriver.INSTANCE, configuration, revExpr, 0, revExpr.length(), 0);
                try (TimestampMonotonicInverter revInv = new TimestampMonotonicInverter(null, revTick, MicrosTimestampDriver.INSTANCE, false, 0)) {
                    args.clear();
                    args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_MICRO));
                    args.add(StrConstant.newInstance(revExpr));
                    try (Function fn = factory.newInstanceWithSharedTick(args, argPositions, configuration, sqlExecutionContext, revInv)) {
                        ((ExpiryPolicyFunction) fn).setExpiryPolicy(true);
                        out.clear();
                        setCurrentMicros(DAY1_MICROS);
                        revInv.evaluate(out, sqlExecutionContext, true);
                        Assert.assertEquals(0, out.size());
                    }
                }
            } finally {
                inv.close();
            }
            // Closed inverter rejects further claims.
            Assert.assertFalse(inv.canClaimForResidual(ColumnType.TIMESTAMP_MICRO, expr));
        });
    }

    @Test
    public void testWorkerClonesWithNonThreadSafeSiblingSharePrimaryIntervals() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
            setCurrentMicros(DAY1_MICROS);
            execute("""
                    CREATE TABLE t_par (
                        id INT,
                        s STRING,
                        ts TIMESTAMP,
                        ts2 TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_par
                    SELECT
                        x::INT,
                        CASE WHEN x % 3 = 0 THEN 'alpha_' || x ELSE 'beta_' || x END,
                        dateadd('m', x::INT, '2024-12-26T20:00:00.000000Z'::TIMESTAMP),
                        dateadd('m', x::INT, '2024-12-26T20:00:00.000000Z'::TIMESTAMP)
                    FROM long_sequence(2000)
                    """);

            final WorkerPool pool = new WorkerPool(() -> 4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl wCtx = new SqlExecutionContextImpl(engine, 4)
            ) {
                wCtx.with(AllowAllSecurityContext.INSTANCE);
                wCtx.setParallelFilterEnabled(true);
                wCtx.setNowAndFixClock(DAY1_MICROS, ColumnType.TIMESTAMP_MICRO);

                final String sql = "SELECT count() FROM t_par WHERE s ~ '^alpha_' AND dateadd('M', 1, ts) IN '$today'";
                final String oracleSql = "SELECT count() FROM t_par WHERE s ~ '^alpha_' AND dateadd('M', 1, ts2) IN '$today'";

                final long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
                final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                try (RecordCursorFactory factory = compiler.compile(sql, wCtx).getRecordCursorFactory()) {
                    Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
                    Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                    Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                    planSink.of(factory, wCtx);
                    TestUtils.assertContains(planSink.getSink(), "Async Filter");
                    TestUtils.assertContains(planSink.getSink(), "workers: 4");

                    for (int pass = 0; pass < 3; pass++) {
                        if (pass == 2) {
                            wCtx.setNowAndFixClock(
                                    MicrosFormatUtils.parseTimestamp("2025-01-28T12:00:00.000000Z"),
                                    ColumnType.TIMESTAMP_MICRO
                            );
                        }
                        final long openEvalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                        drainCursor(factory, wCtx, sinkA);
                        Assert.assertEquals("pass#" + pass, 1L, CompiledTickExpression.getEvaluateCallCountForTesting() - openEvalBefore);

                        try (RecordCursorFactory oracle = compiler.compile(oracleSql, wCtx).getRecordCursorFactory()) {
                            drainCursor(oracle, wCtx, sinkB);
                        }
                        TestUtils.assertEquals("pass#" + pass, sinkB, sinkA);
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    private static void drainCursor(RecordCursorFactory factory, SqlExecutionContext ctx, StringSink out) throws SqlException {
        out.clear();
        final RecordMetadata metadata = factory.getMetadata();
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(metadata, out);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.println(record, metadata, out);
            }
        }
    }

    private void assertCompileCountsAndRows(
            String sql,
            String oracleSql,
            long expectedCompiles,
            long expectedValidates
    ) throws Exception {
        setCurrentMicros(DAY1_MICROS);
        final long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals("compile count: " + sql, expectedCompiles, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
            Assert.assertEquals("validate count: " + sql, expectedValidates, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);

            try (RecordCursorFactory oracle = select(oracleSql)) {
                drainCursor(oracle, sqlExecutionContext, sinkB);
            }
            assertFactory(factory).withContext(sqlExecutionContext).returns(sinkB.toString());
        }
    }

    private void assertSingleCompileAndEval(
            String sql,
            String oracleSql,
            boolean expectNoJitProbeEval
    ) throws Exception {
        setCurrentMicros(DAY1_MICROS);
        final long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
        final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals("compile count: " + sql, 1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
            Assert.assertEquals("validate count: " + sql, 1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
            if (expectNoJitProbeEval) {
                Assert.assertEquals("compile eval count: " + sql, 1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
            }

            planSink.of(factory, sqlExecutionContext);
            Assert.assertTrue("expected residual filter [sql=" + sql + "]\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));

            // Open #1 (day 1), open #2 (same clock: proves single-use consume still evaluates fresh),
            // and open #3 (day 2: proves updated clock propagates cleanly).
            for (int pass = 0; pass < 3; pass++) {
                if (pass == 2) {
                    setCurrentMicros(DAY2_MICROS);
                }
                final long openEvalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                drainCursor(factory, sqlExecutionContext, sinkA);
                Assert.assertEquals("open#" + pass + " eval count: " + sql, 1L, CompiledTickExpression.getEvaluateCallCountForTesting() - openEvalBefore);

                try (RecordCursorFactory oracle = select(oracleSql)) {
                    drainCursor(oracle, sqlExecutionContext, sinkB);
                }
                TestUtils.assertEquals("pass#" + pass + " " + sql, sinkB, sinkA);
            }
        }
    }

    private void createMicrosTable(String name, boolean wal) throws SqlException {
        execute("CREATE TABLE " + name + " (" +
                "id INT, " +
                "sym SYMBOL, " +
                "s STRING, " +
                "ts TIMESTAMP, " +
                "ts2 TIMESTAMP" +
                ") TIMESTAMP(ts) PARTITION BY MONTH" + (wal ? " WAL" : " BYPASS WAL"));
        execute("INSERT INTO " + name + " VALUES " +
                "(1, 'a', 's1', '2024-12-27T06:00:00.000000Z', '2024-12-27T06:00:00.000000Z'), " +
                "(2, 'b', 's2', '2024-12-27T18:00:00.000000Z', '2024-12-27T18:00:00.000000Z'), " +
                "(3, 'a', 's3', '2024-01-27T10:00:00.000000Z', '2024-01-27T10:00:00.000000Z'), " +
                "(4, 'c', 's4', '2025-01-03T08:00:00.000000Z', '2025-01-03T08:00:00.000000Z'), " +
                "(5, 'a', 's5', '2025-01-27T14:30:00.000000Z', '2025-01-27T14:30:00.000000Z'), " +
                "(6, 'b', 's6', '2025-02-03T16:15:00.000000Z', '2025-02-03T16:15:00.000000Z')");
        if (wal) {
            drainWalQueue();
        }
    }
}
