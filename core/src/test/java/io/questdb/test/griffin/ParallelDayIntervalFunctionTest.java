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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinAtom;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByAtom;
import io.questdb.griffin.engine.table.AsyncStreamGroupByAtom;
import io.questdb.griffin.engine.table.AsyncTopKAtom;
import io.questdb.griffin.engine.table.BaseAsyncHorizonJoinAtom;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Interval;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Parallel queries over today(), yesterday() and tomorrow() with a time zone that changes from
 * row to row. Such a call computes each row's interval into a field of its own, so the engine
 * must give every worker its own copy of it: workers that share one copy read the intervals
 * other workers computed for other rows. With a constant or runtime-constant time zone the call
 * computes its interval once per execution, and the workers share it.
 * <p>
 * The clock stands at 2024-01-15T12:00:00Z. The UTC day is then [2024-01-15T00:00Z,
 * 2024-01-15T23:59:59.999999Z], while Pacific/Auckland, on NZDT (UTC+13) in January, is on
 * 2024-01-16 already, and its day is [2024-01-15T11:00Z, 2024-01-16T10:59:59.999999Z]. The days
 * before and after differ by the same 11 hours, so for each of the three functions the UTC day
 * equals the day of the call without a time zone and the Auckland day never does.
 * <p>
 * Table t holds x = 1..200_000, 200 ms apart from 2024-01-15T00:00Z: 18_000 rows an hour up to
 * 11:06:39.8, in hourly partitions read in page frames of 5_000 rows. sym is A, B, C or D for
 * x % 4 = 0, 1, 2 or 3, bid is x % 120, and s is 'alpha' for the multiples of 3 and 'beta' for
 * the other rows.
 */
public class ParallelDayIntervalFunctionTest extends BaseFunctionFactoryTest {
    private static final String ASYNC_FILTER = "Async Filter workers: 4";
    private static final String ASYNC_GROUP_BY = "Async Group By workers: 4";
    private static final String ASYNC_HASH_JOIN_GROUP_BY = "Async Hash Join Group By workers: 4";
    private static final String ASYNC_STREAM_GROUP_BY = "Async Stream Group By workers: 4";
    private static final String ASYNC_TOP_K = "Async Top K lo: 5 workers: 4";
    private static final String[] DAY_FUNCTIONS = {"today", "yesterday", "tomorrow"};
    private static final SlotFunction FILTER = (atom, slot) -> ((AsyncFilterAtom) atom).getFilter(slot);
    private static final SlotFunction GROUP_BY_AGGREGATE = (atom, slot) -> ((AsyncGroupByAtom) atom).getGroupByFunctions(slot).getQuick(0);
    private static final SlotFunction GROUP_BY_FILTER = (atom, slot) -> ((AsyncGroupByAtom) atom).getFilterContext().getFilter(slot);
    private static final SlotFunction HASH_JOIN_GROUP_BY_FILTER = (atom, slot) -> ((AsyncHashJoinGroupByAtom) atom).getFunctions().getFilter(slot);
    private static final SlotFunction HASH_JOIN_GROUP_BY_KEY = (atom, slot) -> ((AsyncHashJoinGroupByAtom) atom).getFunctions().getKeyFunctions(slot).getQuick(0);
    private static final SlotFunction HORIZON_JOIN_FILTER = (atom, slot) -> ((BaseAsyncHorizonJoinAtom) atom).getFilterContext().getFilter(slot);
    private static final SlotFunction NOT_KEYED_GROUP_BY_AGGREGATE = (atom, slot) -> ((AsyncGroupByNotKeyedAtom) atom).getGroupByFunctions(slot).getQuick(0);
    private static final SlotFunction STREAM_GROUP_BY_AGGREGATE = (atom, slot) -> ((AsyncStreamGroupByAtom) atom).getFunctions(slot).getQuick(0);
    private static final SlotFunction STREAM_GROUP_BY_FILTER = (atom, slot) -> ((AsyncStreamGroupByAtom) atom).getFilterContext().getFilter(slot);
    private static final SlotFunction TOP_K_FILTER = (atom, slot) -> ((AsyncTopKAtom) atom).getFilterContext().getFilter(slot);
    private static final SlotFunction WINDOW_JOIN_MASTER_FILTER = (atom, slot) -> ((AsyncWindowJoinAtom) atom).getMasterFilter(slot);
    private static final int WORKER_COUNT = 4;

    @Test
    public void testAsyncFilter() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            final String even = evenPredicate("today", "x");
            final String cte = "WITH f AS (SELECT x FROM t WHERE " + even + ") SELECT count() FROM f";
            final String unionAll = "SELECT count() FROM (SELECT x FROM t WHERE " + even
                    + " UNION ALL SELECT x FROM t WHERE " + evenPredicate("tomorrow", "x") + ")";
            final String lastRows = "SELECT x FROM t WHERE " + even + " LIMIT -3";
            final String topK = "SELECT x FROM t WHERE " + even + " ORDER BY x DESC LIMIT 5";
            assertCopiedPerSlot(compiler, ctx, cte, FILTER);
            assertCopiedPerSlot(compiler, ctx, lastRows, FILTER);
            assertCopiedPerSlot(compiler, ctx, topK, TOP_K_FILTER);
            final int defaultJitMode = ctx.getJitMode();
            for (boolean isParallel : new boolean[]{true, false}) {
                setParallelExecution(ctx, isParallel);
                for (String fn : DAY_FUNCTIONS) {
                    final String query = "SELECT x FROM t WHERE " + evenPredicate(fn, "x");
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        ctx.setJitMode(jitMode);
                        if (isParallel) {
                            assertCopiedPerSlot(compiler, ctx, query, FILTER);
                            assertQuery(query)
                                    .withEngine(engine)
                                    .withContext(ctx)
                                    .noLeakCheck()
                                    .assertsPlanContaining(ASYNC_FILTER);
                        } else {
                            assertQuery(query)
                                    .withEngine(engine)
                                    .withContext(ctx)
                                    .noLeakCheck()
                                    .assertsPlanNotContaining("Async");
                        }
                        TestUtils.assertSqlCursors(compiler, ctx, "SELECT x FROM t WHERE x % 2 = 0", query, LOG);
                    }
                }
                ctx.setJitMode(defaultJitMode);
                assertRows(engine, ctx, cte, isParallel, ASYNC_FILTER)
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n100000\n");
                // each branch keeps the even rows
                assertRows(engine, ctx, unionAll, isParallel, ASYNC_FILTER)
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n200000\n");
                assertRows(engine, ctx, lastRows, isParallel, ASYNC_FILTER)
                        .expectSize()
                        .returns("""
                                x
                                199996
                                199998
                                200000
                                """);
                assertRows(engine, ctx, topK, isParallel, ASYNC_TOP_K)
                        .expectSize()
                        .returns("""
                                x
                                200000
                                199998
                                199996
                                199994
                                199992
                                """);
            }
        });
    }

    @Test
    public void testBindVariableBranchesOnReexecution() throws Exception {
        runWithPool((_, compiler, ctx) -> {
            final BindVariableService binds = ctx.getBindVariableService();
            binds.clear();
            binds.setStr("a", "UTC");
            binds.setStr("b", "Pacific/Auckland");
            final String query = "SELECT x FROM t WHERE today(CASE WHEN x % 2 = 0 THEN :a ELSE :b END) = today()";
            // :a, :b, then the rows whose time zone has the UTC day
            final String[][] executions = {
                    {"UTC", "Pacific/Auckland", "SELECT x FROM t WHERE x % 2 = 0"},
                    {"Pacific/Auckland", "UTC", "SELECT x FROM t WHERE x % 2 = 1"},
                    // NULL takes UTC
                    {null, "UTC", "SELECT x FROM t"},
                    // +05:30 and America/New_York (EST, UTC-5) start their days at other hours
                    {"+05:30", "America/New_York", "SELECT x FROM t WHERE x < 0"},
            };
            try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                assertCopiedPerSlot(factory, query, FILTER);
                for (String[] execution : executions) {
                    try (RecordCursorFactory reference = compiler.compile(execution[2], ctx).getRecordCursorFactory()) {
                        binds.setStr("a", execution[0]);
                        binds.setStr("b", execution[1]);
                        assertSameRows(reference, factory, ctx);
                    }
                }
            }
        });
    }

    @Test
    public void testCompiledQueryAfterClockMoves() throws Exception {
        runWithPool((_, compiler, ctx) -> {
            final String tz = "CASE WHEN x % 2 = 0 THEN 'UTC' ELSE 'Pacific/Auckland' END";
            final String query = "SELECT interval_start(today(" + tz + ")) k, max(interval_end(today(" + tz + "))) e, count() c FROM t GROUP BY k ORDER BY k";
            try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                assertCopiedPerSlot(factory, query, GROUP_BY_AGGREGATE);
                assertCursor(factory, ctx, """
                        k\te\tc
                        2024-01-15T00:00:00.000000Z\t2024-01-15T23:59:59.999999Z\t100000
                        2024-01-15T11:00:00.000000Z\t2024-01-16T10:59:59.999999Z\t100000
                        """);
                // every copy reads the clock of the new execution
                setCurrentMicros(MicrosTimestampDriver.floor("2024-01-16T12:00:00.000000Z"));
                ctx.initNow();
                assertCursor(factory, ctx, """
                        k\te\tc
                        2024-01-16T00:00:00.000000Z\t2024-01-16T23:59:59.999999Z\t100000
                        2024-01-16T11:00:00.000000Z\t2024-01-17T10:59:59.999999Z\t100000
                        """);
            }
        });
    }

    @Test
    public void testEmptyAndSingleRowTables() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            engine.execute("CREATE TABLE t_empty (ts TIMESTAMP, x LONG, sym SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR", ctx);
            engine.execute("CREATE TABLE t_one (ts TIMESTAMP, x LONG, sym SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR", ctx);
            engine.execute("INSERT INTO t_one VALUES ('2024-01-15T00:00:00.200000Z', 2, 'C')", ctx);
            final String even = evenPredicate("today", "x");
            // table, then the rows of the filter, of the GROUP BY and of the SAMPLE BY
            final String[][] tables = {
                    {"t_empty", "x\n", "sym\tc\n", "ts\tc\n"},
                    {"t_one", "x\n2\n", "sym\tc\nC\t1\n", "ts\tc\n2024-01-15T00:00:00.000000Z\t1\n"},
            };
            for (String[] table : tables) {
                final String filter = "SELECT x FROM " + table[0] + " WHERE " + even;
                final String groupBy = "SELECT sym, count() c FROM " + table[0] + " WHERE " + even + " GROUP BY sym";
                final String sampleBy = "SELECT ts, count() c FROM " + table[0] + " WHERE ts IN today() AND " + even + " SAMPLE BY 1h";
                assertCopiedPerSlot(compiler, ctx, filter, FILTER);
                assertCopiedPerSlot(compiler, ctx, groupBy, GROUP_BY_FILTER);
                assertCopiedPerSlot(compiler, ctx, sampleBy, STREAM_GROUP_BY_FILTER);
                assertRows(engine, ctx, filter, true, ASYNC_FILTER).returns(table[1]);
                assertRows(engine, ctx, groupBy, true, ASYNC_GROUP_BY).expectSize().returns(table[2]);
                assertRows(engine, ctx, sampleBy, true, ASYNC_STREAM_GROUP_BY).timestamp("ts").noRandomAccess().returns(table[3]);
            }
        });
    }

    @Test
    public void testGroupBy() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            final String even = evenPredicate("today", "x");
            final String filtered = "SELECT sym, count() c FROM t WHERE " + even + " GROUP BY sym ORDER BY sym";
            final String booleanKey = "SELECT " + even + " k, count() c FROM t GROUP BY k ORDER BY k";
            final String intervalKey = "SELECT interval_start(k) s, c FROM ("
                    + "SELECT today(CASE WHEN x % 2 = 0 THEN 'UTC' ELSE 'Pacific/Auckland' END) k, count() c FROM t GROUP BY k"
                    + ") ORDER BY s";
            final String keyedAggregate = "SELECT sym, sum(CASE WHEN " + even + " THEN 1 ELSE 0 END) s FROM t GROUP BY sym ORDER BY sym";
            final String aggregate = "SELECT sum(CASE WHEN " + even + " THEN 1 ELSE 0 END) s FROM t";
            assertCopiedPerSlot(compiler, ctx, filtered, GROUP_BY_FILTER);
            assertCopiedPerSlot(compiler, ctx, keyedAggregate, GROUP_BY_AGGREGATE);
            assertCopiedPerSlot(compiler, ctx, aggregate, NOT_KEYED_GROUP_BY_AGGREGATE);
            for (boolean isParallel : new boolean[]{true, false}) {
                setParallelExecution(ctx, isParallel);
                // the even rows are those of A and C
                assertRows(engine, ctx, filtered, isParallel, ASYNC_GROUP_BY)
                        .expectSize()
                        .returns("""
                                sym\tc
                                A\t50000
                                C\t50000
                                """);
                assertRows(engine, ctx, booleanKey, isParallel, ASYNC_GROUP_BY)
                        .expectSize()
                        .returns("""
                                k\tc
                                false\t100000
                                true\t100000
                                """);
                assertRows(engine, ctx, intervalKey, isParallel, ASYNC_GROUP_BY)
                        .timestamp("s")
                        .expectSize()
                        .returns("""
                                s\tc
                                2024-01-15T00:00:00.000000Z\t100000
                                2024-01-15T11:00:00.000000Z\t100000
                                """);
                assertRows(engine, ctx, keyedAggregate, isParallel, ASYNC_GROUP_BY)
                        .expectSize()
                        .returns("""
                                sym\ts
                                A\t50000
                                B\t0
                                C\t50000
                                D\t0
                                """);
                assertRows(engine, ctx, aggregate, isParallel, ASYNC_GROUP_BY)
                        .noRandomAccess()
                        .expectSize()
                        .returns("s\n100000\n");
            }
        });
    }

    @Test
    public void testHashJoinGroupBy() throws Exception {
        // a build of 20_000 rows runs on the workers, a build of 100 rows on the query's own thread
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 10_000);
        runWithPool((engine, compiler, ctx) -> {
            engine.execute("CREATE TABLE build AS (SELECT x - 1 id, (x - 1) % 2 grp FROM long_sequence(100))", ctx);
            engine.execute("CREATE TABLE build_large AS (SELECT x - 1 id, (x - 1) % 2 grp FROM long_sequence(20_000))", ctx);
            final String grpTz = "CASE WHEN b.grp = 0 THEN 'UTC' ELSE 'Pacific/Auckland' END";
            // bid = x % 120 has the parity of x and finds a build row when it is below 100: 50 even
            // and 50 odd rows in each of the 1_666 full cycles of 120 rows, 40 and 40 in the last 80
            final String postJoinFilter = "SELECT b.grp, count() c FROM t p LEFT JOIN build b ON p.bid = b.id WHERE today(" + grpTz + ") = today() ORDER BY b.grp";
            final String key = "SELECT today(" + grpTz + ") = today() k, count() c FROM t p JOIN build b ON p.bid = b.id ORDER BY k";
            final String probeFilter = "SELECT b.grp, count() c FROM t p JOIN build b ON p.bid = b.id WHERE " + evenPredicate("today", "p.x") + " ORDER BY b.grp";
            // the build keeps its even ids, which every even x finds
            final String parallelBuild = "SELECT b.grp, count() c FROM t p JOIN build_large b ON p.bid = b.id WHERE today(" + grpTz + ") = today() ORDER BY b.grp";
            assertCopiedPerSlot(compiler, ctx, postJoinFilter, HASH_JOIN_GROUP_BY_FILTER);
            assertCopiedPerSlot(compiler, ctx, key, HASH_JOIN_GROUP_BY_KEY);
            try (RecordCursorFactory factory = compiler.compile(parallelBuild, ctx).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    TestUtils.assertCursor("grp\tc\n0\t100000\n", cursor, factory.getMetadata(), true, new StringSink());
                    Assert.assertTrue(((AsyncHashJoinGroupByAtom) TestUtils.findAtom(factory, parallelBuild)).isBuiltInRounds());
                }
            }
            for (boolean isParallel : new boolean[]{true, false}) {
                setParallelExecution(ctx, isParallel);
                assertRows(engine, ctx, postJoinFilter, isParallel, ASYNC_HASH_JOIN_GROUP_BY, "postJoinFilter: today(S)=today()")
                        .expectSize()
                        .returns("grp\tc\n0\t83340\n");
                assertRows(engine, ctx, key, isParallel, ASYNC_HASH_JOIN_GROUP_BY, "keyFunctions: [today(S)=today()]")
                        .expectSize()
                        .returns("""
                                k\tc
                                false\t83340
                                true\t83340
                                """);
                assertRows(engine, ctx, probeFilter, isParallel, ASYNC_HASH_JOIN_GROUP_BY, "probeFilter: today(S)=today()")
                        .expectSize()
                        .returns("grp\tc\n0\t83340\n");
                assertRows(engine, ctx, parallelBuild, isParallel, ASYNC_HASH_JOIN_GROUP_BY, "buildFilter: today(S)=today()")
                        .expectSize()
                        .returns("grp\tc\n0\t100000\n");
            }
        });
    }

    @Test
    public void testJoinMasterFilters() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT
                            timestamp_sequence('2024-01-15', 1_000_000L) ts,
                            CASE WHEN x % 4 = 0 THEN 'A' WHEN x % 4 = 1 THEN 'B' WHEN x % 4 = 2 THEN 'C' ELSE 'D' END::SYMBOL sym,
                            x::DOUBLE v
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, ctx);
            final String even = evenPredicate("today", "p.x");
            final String windowJoin = "SELECT p.ts, p.x, sum(q.v) sv FROM t p WINDOW JOIN q ON (sym) "
                    + "RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING WHERE ";
            assertCopiedPerSlot(compiler, ctx, windowJoin + even, WINDOW_JOIN_MASTER_FILTER);
            assertQuery(windowJoin + even)
                    .withEngine(engine)
                    .withContext(ctx)
                    .noLeakCheck()
                    .assertsPlanContaining("Async Window Fast Join workers: 4", "master filter: today(S)=today()");
            TestUtils.assertSqlCursors(compiler, ctx, windowJoin + "p.x % 2 = 0", windowJoin + even, LOG);
            final String horizonJoin = "SELECT h.offset, count() c FROM t p HORIZON JOIN q ON (p.sym = q.sym) LIST (0s, 1s) AS h WHERE ";
            assertCopiedPerSlot(compiler, ctx, horizonJoin + even + " ORDER BY 1", HORIZON_JOIN_FILTER);
            TestUtils.assertSqlCursors(compiler, ctx, horizonJoin + "p.x % 2 = 0 ORDER BY 1", horizonJoin + even + " ORDER BY 1", LOG);
            // each even row of t joins once at each offset, given in microseconds
            assertRows(engine, ctx, horizonJoin + even + " ORDER BY 1", true, "Async Horizon Join workers: 4")
                    .expectSize()
                    .returns("""
                            offset\tc
                            0\t100000
                            1000000\t100000
                            """);
        });
    }

    @Test
    public void testRuntimeConstantTimeZoneStaysShared() throws Exception {
        // a constant or bound time zone fixes the interval for the execution: the workers share the filter
        runWithPool((engine, compiler, ctx) -> {
            final BindVariableService binds = ctx.getBindVariableService();
            binds.clear();
            binds.setStr("tz", "Pacific/Auckland");
            final String[] filters = {
                    "SELECT x FROM t WHERE today('Pacific/Auckland') != today() AND x % 2 = 0",
                    "SELECT x FROM t WHERE (today(:tz) != today()) = (x % 2 = 0)",
            };
            for (String filter : filters) {
                assertSharedBySlots(compiler, ctx, filter, FILTER);
                assertQuery(filter)
                        .withEngine(engine)
                        .withContext(ctx)
                        .noLeakCheck()
                        .assertsPlanContaining(ASYNC_FILTER);
                TestUtils.assertSqlCursors(compiler, ctx, "SELECT x FROM t WHERE x % 2 = 0", filter, LOG);
            }
            final String topK = "SELECT x FROM t WHERE (today('Pacific/Auckland') != today()) = (x % 2 = 0) ORDER BY x DESC LIMIT 5";
            assertSharedBySlots(compiler, ctx, topK, TOP_K_FILTER);
            assertRows(engine, ctx, topK, true, ASYNC_TOP_K)
                    .expectSize()
                    .returns("""
                            x
                            200000
                            199998
                            199996
                            199994
                            199992
                            """);
        });
    }

    @Test
    public void testSampleBy() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            final String even = evenPredicate("today", "x");
            final String fillLinear = "SELECT ts, sum(CASE WHEN " + even + " THEN 1 ELSE 0 END) s FROM t WHERE ts IN today() SAMPLE BY 1h FILL(LINEAR)";
            final String filtered = "SELECT ts, count() s FROM t WHERE ts IN today() AND " + even + " SAMPLE BY 1h";
            assertCopiedPerSlot(compiler, ctx, fillLinear, STREAM_GROUP_BY_AGGREGATE);
            assertCopiedPerSlot(compiler, ctx, filtered, STREAM_GROUP_BY_FILTER);
            // 18_000 rows an hour, half of them even, and 2_000 rows in the last hour
            final String expected = """
                    ts\ts
                    2024-01-15T00:00:00.000000Z\t9000
                    2024-01-15T01:00:00.000000Z\t9000
                    2024-01-15T02:00:00.000000Z\t9000
                    2024-01-15T03:00:00.000000Z\t9000
                    2024-01-15T04:00:00.000000Z\t9000
                    2024-01-15T05:00:00.000000Z\t9000
                    2024-01-15T06:00:00.000000Z\t9000
                    2024-01-15T07:00:00.000000Z\t9000
                    2024-01-15T08:00:00.000000Z\t9000
                    2024-01-15T09:00:00.000000Z\t9000
                    2024-01-15T10:00:00.000000Z\t9000
                    2024-01-15T11:00:00.000000Z\t1000
                    """;
            for (boolean isParallel : new boolean[]{true, false}) {
                setParallelExecution(ctx, isParallel);
                assertRows(engine, ctx, fillLinear, isParallel, ASYNC_STREAM_GROUP_BY)
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
                assertRows(engine, ctx, filtered, isParallel, ASYNC_STREAM_GROUP_BY)
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testSharedRuntimeConstantsUnderConcurrentReads() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2024-01-15T12:00:00.000000Z"));
            bindVariableService.clear();
            bindVariableService.setStr("tz", "Pacific/Auckland");
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            // expression, then the interval it holds for the execution
            final String[][] cases = {
                    {"today('Pacific/Auckland')", "2024-01-15T11:00:00.000000Z", "2024-01-16T10:59:59.999999Z"},
                    {"yesterday('+05:30')", "2024-01-13T18:30:00.000000Z", "2024-01-14T18:29:59.999999Z"},
                    {"tomorrow(NULL)", "2024-01-16T00:00:00.000000Z", "2024-01-16T23:59:59.999999Z"},
                    {"today()", "2024-01-15T00:00:00.000000Z", "2024-01-15T23:59:59.999999Z"},
                    {"today(:tz)", "2024-01-15T11:00:00.000000Z", "2024-01-16T10:59:59.999999Z"},
            };
            final int threadCount = 4;
            final int readCount = 100_000;
            for (String[] c : cases) {
                final long lo = MicrosTimestampDriver.floor(c[1]);
                final long hi = MicrosTimestampDriver.floor(c[2]);
                try (Function function = parseFunction(c[0], metadata, functionParser)) {
                    Assert.assertTrue(c[0], function.isRuntimeConstant());
                    Assert.assertTrue(c[0], function.isThreadSafe());
                    function.init(null, sqlExecutionContext);
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final AtomicLong mismatchCount = new AtomicLong();
                    final AtomicReference<Throwable> failure = new AtomicReference<>();
                    final ObjList<Thread> threads = new ObjList<>();
                    for (int i = 0; i < threadCount; i++) {
                        final Thread thread = new Thread(() -> {
                            try {
                                barrier.await();
                                for (int read = 0; read < readCount; read++) {
                                    final Interval interval = function.getInterval(null);
                                    if (interval.getLo() != lo || interval.getHi() != hi) {
                                        mismatchCount.incrementAndGet();
                                    }
                                }
                            } catch (Throwable th) {
                                failure.set(th);
                            }
                        });
                        threads.add(thread);
                        thread.start();
                    }
                    for (int i = 0; i < threadCount; i++) {
                        threads.getQuick(i).join();
                    }
                    Assert.assertNull(c[0], failure.get());
                    Assert.assertEquals(c[0], 0, mismatchCount.get());
                }
            }
        });
    }

    @Test
    public void testSubQueryTimeZoneRunsOncePerExecution() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            engine.execute("CREATE TABLE src (ts TIMESTAMP)", ctx);
            engine.execute("INSERT INTO src VALUES (100_000)", ctx);
            // the sub-query returns 100_000: the rows above it take UTC, which has the day of today()
            final String query = "SELECT x FROM t WHERE today(CASE WHEN x > (SELECT DISTINCT test_timestamp_counter(ts)::LONG FROM src) "
                    + "THEN 'UTC' ELSE 'Pacific/Auckland' END) = today()";
            try (
                    RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory();
                    RecordCursorFactory reference = compiler.compile("SELECT x FROM t WHERE x > 100_000", ctx).getRecordCursorFactory()
            ) {
                assertCopiedPerSlot(factory, query, FILTER);
                for (int execution = 0; execution < 2; execution++) {
                    TestTimestampCounterFactory.COUNTER.set(0);
                    assertSameRows(reference, factory, ctx);
                    // the query's own thread runs the sub-query, and the workers' copies take its result
                    Assert.assertEquals(1, TestTimestampCounterFactory.COUNTER.get());
                }
            }
        });
    }

    @Test
    public void testSymbolPatternResidual() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            // The index on s covers no column. A residual that the workers cannot share takes the
            // scan path that gives every worker its own filter, and the pattern index route goes.
            final String query = "SELECT x FROM t WHERE s ~ '^al' AND " + evenPredicate("today", "x");
            assertQuery(query)
                    .withEngine(engine)
                    .withContext(ctx)
                    .noLeakCheck()
                    .assertsPlanNotContaining("AdaptiveSymbolPattern");
            assertQuery(query)
                    .withEngine(engine)
                    .withContext(ctx)
                    .noLeakCheck()
                    .assertsPlanContaining(ASYNC_FILTER);
            assertCopiedPerSlot(compiler, ctx, query, FILTER);
            TestUtils.assertSqlCursors(compiler, ctx, "SELECT x FROM t WHERE s = 'alpha' AND x % 2 = 0", query, LOG);
        });
    }

    @Test
    public void testSymbolPatternResidualOverCoveringIndex() throws Exception {
        runWithPool((engine, compiler, ctx) -> {
            engine.execute("CREATE TABLE t_cov (s SYMBOL INDEX TYPE POSTING INCLUDE (x), x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", ctx);
            engine.execute("""
                    INSERT INTO t_cov
                    SELECT CASE WHEN x % 3 = 0 THEN 'alpha' ELSE 'beta' END, x, timestamp_sequence('2024-01-15', 200_000L)
                    FROM long_sequence(200_000)
                    """, ctx);
            // the covering index keeps the pattern scan, whose filter gives every worker a copy of the residual
            final String query = "SELECT x FROM t_cov WHERE s ~ '^al' AND " + evenPredicate("today", "x");
            assertQuery(query)
                    .withEngine(engine)
                    .withContext(ctx)
                    .noLeakCheck()
                    .assertsPlanContaining(ASYNC_FILTER, "AdaptiveSymbolPattern");
            assertCopiedPerSlot(compiler, ctx, query, FILTER);
            TestUtils.assertSqlCursors(compiler, ctx, "SELECT x FROM t WHERE s = 'alpha' AND x % 2 = 0", query, LOG);
        });
    }

    @Test
    public void testThreadSafetyOfDayIntervalFunctions() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("tz", ColumnType.STRING));
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            bindVariableService.clear();
            bindVariableService.setStr("tz", "Pacific/Auckland");
            final String rowTz = "CASE WHEN x > 0 THEN 'UTC' ELSE 'Pacific/Auckland' END";
            // expression, thread safe, stable within an execution, stable within a cursor, runtime constant
            final Object[][] cases = {
                    // the time zone changes from row to row: each row's interval goes into the function
                    {"today(" + rowTz + ")", false, true, true, false},
                    {"yesterday(" + rowTz + ")", false, true, true, false},
                    {"tomorrow(" + rowTz + ")", false, true, true, false},
                    {"today(CASE x WHEN 1 THEN 'UTC' ELSE '+05:30' END)", false, true, true, false},
                    {"today((x > 0)::STRING)", false, true, true, false},
                    {"today(tz)", false, true, true, false},
                    {"today(" + rowTz + ") = today()", false, true, true, false},
                    {"interval_start(today(" + rowTz + "))", false, true, true, false},
                    {"today(rnd_str('UTC', 'EST'))", false, false, false, false},
                    // the time zone is fixed for the execution: init() computes the interval once
                    {"today()", true, true, true, true},
                    {"yesterday()", true, true, true, true},
                    {"tomorrow()", true, true, true, true},
                    {"today('UTC')", true, true, true, true},
                    {"today(NULL)", true, true, true, true},
                    {"today(:tz)", true, true, true, true},
                    {"tomorrow('+05:30')", true, true, true, true},
                    {"yesterday('Pacific/Auckland')", true, true, true, true},
            };
            for (Object[] c : cases) {
                final String expression = (String) c[0];
                try (Function function = parseFunction(expression, metadata, functionParser)) {
                    Assert.assertEquals(expression + " thread safe", c[1], function.isThreadSafe());
                    Assert.assertEquals(expression + " stable within an execution", c[2], function.isStableWithinExecution());
                    Assert.assertEquals(expression + " stable within a cursor", c[3], function.isStableWithinCursor());
                    Assert.assertEquals(expression + " runtime constant", c[4], function.isRuntimeConstant());
                }
            }
        });
    }

    @Test
    public void testTimeZoneValueClasses() throws Exception {
        // NULL takes UTC, +05:30 is a numeric offset, Pacific/Auckland is on NZDT (UTC+13) and
        // America/New_York on EST (UTC-5) in January; each takes 50_000 rows
        final String tz = "CASE WHEN x % 4 = 0 THEN NULL WHEN x % 4 = 1 THEN '+05:30' "
                + "WHEN x % 4 = 2 THEN 'Pacific/Auckland' ELSE 'America/New_York' END";
        // function, then its days for x % 4 = 1, 0, 3 and 2, which is the order of their starts
        final String[][] days = {
                {
                        "today", """
                        k\te\tr\tc
                        2024-01-14T18:30:00.000000Z\t2024-01-15T18:29:59.999999Z\t1\t50000
                        2024-01-15T00:00:00.000000Z\t2024-01-15T23:59:59.999999Z\t0\t50000
                        2024-01-15T05:00:00.000000Z\t2024-01-16T04:59:59.999999Z\t3\t50000
                        2024-01-15T11:00:00.000000Z\t2024-01-16T10:59:59.999999Z\t2\t50000
                        """
                },
                {
                        "yesterday", """
                        k\te\tr\tc
                        2024-01-13T18:30:00.000000Z\t2024-01-14T18:29:59.999999Z\t1\t50000
                        2024-01-14T00:00:00.000000Z\t2024-01-14T23:59:59.999999Z\t0\t50000
                        2024-01-14T05:00:00.000000Z\t2024-01-15T04:59:59.999999Z\t3\t50000
                        2024-01-14T11:00:00.000000Z\t2024-01-15T10:59:59.999999Z\t2\t50000
                        """
                },
                {
                        "tomorrow", """
                        k\te\tr\tc
                        2024-01-15T18:30:00.000000Z\t2024-01-16T18:29:59.999999Z\t1\t50000
                        2024-01-16T00:00:00.000000Z\t2024-01-16T23:59:59.999999Z\t0\t50000
                        2024-01-16T05:00:00.000000Z\t2024-01-17T04:59:59.999999Z\t3\t50000
                        2024-01-16T11:00:00.000000Z\t2024-01-17T10:59:59.999999Z\t2\t50000
                        """
                },
        };
        runWithPool((engine, compiler, ctx) -> {
            for (String[] day : days) {
                final String fn = day[0];
                final String query = "SELECT interval_start(" + fn + "(" + tz + ")) k, max(interval_end(" + fn + "(" + tz + "))) e, "
                        + "min(x % 4) r, count() c FROM t GROUP BY k ORDER BY k";
                assertCopiedPerSlot(compiler, ctx, query, GROUP_BY_AGGREGATE);
                assertRows(engine, ctx, query, true, ASYNC_GROUP_BY)
                        .timestamp("k")
                        .expectSize()
                        .returns(day[1]);
            }
        });
    }

    private static void assertCopiedPerSlot(SqlCompiler compiler, SqlExecutionContext ctx, String query, SlotFunction slotFunction) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
            assertCopiedPerSlot(factory, query, slotFunction);
        }
    }

    // The query's own thread reads slot -1 and worker i reads slot i: each needs a function of its own.
    private static void assertCopiedPerSlot(RecordCursorFactory factory, String query, SlotFunction slotFunction) {
        final StatefulAtom atom = TestUtils.findAtom(factory, query);
        for (int slot = -1; slot < WORKER_COUNT; slot++) {
            final Function function = slotFunction.get(atom, slot);
            Assert.assertNotNull(query + ", slot " + slot, function);
            for (int otherSlot = -1; otherSlot < slot; otherSlot++) {
                Assert.assertNotSame(query + ", slots " + otherSlot + " and " + slot, slotFunction.get(atom, otherSlot), function);
            }
        }
    }

    private static void assertCursor(RecordCursorFactory factory, SqlExecutionContext ctx, String expected) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        }
    }

    private static void assertSameRows(RecordCursorFactory reference, RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        try (
                RecordCursor expectedCursor = reference.getCursor(ctx);
                RecordCursor actualCursor = factory.getCursor(ctx)
        ) {
            TestUtils.assertEquals(expectedCursor, reference.getMetadata(), actualCursor, factory.getMetadata(), false);
        }
    }

    private static void assertSharedBySlots(SqlCompiler compiler, SqlExecutionContext ctx, String query, SlotFunction slotFunction) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
            final StatefulAtom atom = TestUtils.findAtom(factory, query);
            final Function ownerFunction = slotFunction.get(atom, -1);
            Assert.assertNotNull(query, ownerFunction);
            for (int slot = 0; slot < WORKER_COUNT; slot++) {
                Assert.assertSame(query + ", slot " + slot, ownerFunction, slotFunction.get(atom, slot));
            }
        }
    }

    // True exactly for the even values of the column, see the class comment.
    private static String evenPredicate(String fn, String column) {
        return fn + "(CASE WHEN " + column + " % 2 = 0 THEN 'UTC' ELSE 'Pacific/Auckland' END) = " + fn + "()";
    }

    private static void setParallelExecution(SqlExecutionContext ctx, boolean isEnabled) {
        ctx.setParallelFilterEnabled(isEnabled);
        ctx.setParallelGroupByEnabled(isEnabled);
        ctx.setParallelHashJoinGroupByEnabled(isEnabled);
        ctx.setParallelTopKEnabled(isEnabled);
    }

    private QueryAssertion assertRows(CairoEngine engine, SqlExecutionContext ctx, String query, boolean isParallel, String... parallelPlan) {
        final QueryAssertion assertion = assertQuery(query).withEngine(engine).withContext(ctx).noLeakCheck();
        return isParallel ? assertion.withPlanContaining(parallelPlan) : assertion.withPlanNotContaining("Async");
    }

    private void runWithPool(CustomisableRunnable runnable) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 5_000);
        // test_timestamp_counter() counts its calls in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2024-01-15T12:00:00.000000Z"));
            try (WorkerPool pool = new TestWorkerPool(WORKER_COUNT, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(
                        pool,
                        (engine, compiler, ctx) -> {
                            // the clock reading of the execution, which the context does not take by itself
                            ctx.initNow();
                            engine.execute("""
                                    CREATE TABLE t AS (
                                        SELECT
                                            timestamp_sequence('2024-01-15', 200_000L) ts,
                                            x,
                                            x % 120 bid,
                                            CASE WHEN x % 4 = 0 THEN 'A' WHEN x % 4 = 1 THEN 'B' WHEN x % 4 = 2 THEN 'C' ELSE 'D' END::SYMBOL sym,
                                            CASE WHEN x % 3 = 0 THEN 'alpha' ELSE 'beta' END::SYMBOL s
                                        FROM long_sequence(200_000)
                                    ) TIMESTAMP(ts) PARTITION BY HOUR
                                    """, ctx);
                            engine.execute("ALTER TABLE t ALTER COLUMN s ADD INDEX", ctx);
                            runnable.run(engine, compiler, ctx);
                        },
                        configuration,
                        LOG
                );
            }
        });
    }

    @FunctionalInterface
    private interface SlotFunction {
        Function get(StatefulAtom atom, int slot);
    }
}
