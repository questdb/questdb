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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.json.JsonExtractFunction;
import io.questdb.griffin.engine.functions.test.TestCloseCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.model.QueryModel;
import io.questdb.mp.WorkerPool;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class NestedScalarSubQueryParallelCompileTest extends AbstractCairoTest {

    @Before
    @Override
    public void setUp() {
        TestCloseCounterFunctionFactory.reset();
        TestThrowingFilterFunctionFactory.reset(-1);
        super.setUp();
    }

    @Test
    public void testAdaptiveSymbolPatternBorrowsSubQuery() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            engine.execute(
                    """
                            CREATE TABLE tcov (
                                id INT,
                                sym SYMBOL INDEX INCLUDE(id, s),
                                s STRING,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    ctx
            );
            engine.execute(
                    """
                            INSERT INTO tcov
                            SELECT
                                x::int AS id,
                                ('k' || (x % 3))::symbol AS sym,
                                'a' || x AS s,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(100)
                            """,
                    ctx
            );

            TestCloseCounterFunctionFactory.reset();
            final String sql = """
                    SELECT id, sym
                    FROM tcov
                    WHERE sym ~ 'k[01]'
                      AND s ~ 'a'
                      AND id < (
                          SELECT max(id + length(test_close_counter('ad0')) - 3)
                          FROM tcov
                          WHERE s ~ 'a'
                            AND id < (
                                SELECT max(id + length(test_close_counter('ad1')) - 3)
                                FROM tcov
                                WHERE s ~ 'a'
                                  AND id <= 30
                            )
                      )
                    """;
            // Innermost max(id) <= 30 is 30 -> middle max(id) < 30 is 29 -> outer id < 29 => id in 1..28.
            // sym = 'k' || (x % 3), so sym ~ 'k[01]' matches x % 3 in {0, 1}.
            final StringBuilder expectedAdaptive = new StringBuilder("id\tsym\n");
            for (int x = 1; x <= 28; x++) {
                if (x % 3 == 0 || x % 3 == 1) {
                    expectedAdaptive.append(x).append("\tk").append(x % 3).append('\n');
                }
            }
            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                TestUtils.assertContains(planToString(factory, ctx), "AdaptiveSymbolPattern");
                assertFactory(factory)
                        .withContext(ctx)
                        .returns(expectedAdaptive.toString());
            }
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("ad0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("ad1"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("ad0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("ad1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // AdaptiveSymbolPattern with non-thread-safe residual and no scalar sub-query (borrowed == null branch)
            final String noSubQuerySql = "SELECT id, sym FROM tcov WHERE sym ~ 'k[01]' AND s ~ 'a'";
            final StringBuilder expectedNoSub = new StringBuilder("id\tsym\n");
            for (int x = 1; x <= 100; x++) {
                if (x % 3 == 0 || x % 3 == 1) {
                    expectedNoSub.append(x).append("\tk").append(x % 3).append('\n');
                }
            }
            assertParallelQuery(engine, compiler, ctx, noSubQuerySql)
                    .returns(expectedNoSub.toString());
            assertParallelQuery(engine, compiler, ctx, noSubQuerySql)
                    .assertsPlanContaining("AdaptiveSymbolPattern");
        });
    }

    @Test
    public void testAllCursorConsumerFamiliesBorrowOnWorkers() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 50);

            // 1. Numeric scalar cursors: INT (<, >, =, !=, <=, >=), LONG, DOUBLE, and NULL = (...)
            final String[] numericCases = {
                    "SELECT count() FROM t WHERE s ~ 'a' AND id < (SELECT max(id) FROM t WHERE test_close_counter('i_lt') = 'i_lt' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND id > (SELECT max(id) FROM t WHERE test_close_counter('i_gt') = 'i_gt' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND id = (SELECT max(id) FROM t WHERE test_close_counter('i_eq') = 'i_eq' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND id != (SELECT max(id) FROM t WHERE test_close_counter('i_ne') = 'i_ne' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND id <= (SELECT max(id) FROM t WHERE test_close_counter('i_le') = 'i_le' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND id >= (SELECT max(id) FROM t WHERE test_close_counter('i_ge') = 'i_ge' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND l < (SELECT max(l) FROM t WHERE test_close_counter('l_lt') = 'l_lt' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND d < (SELECT max(d) FROM t WHERE test_close_counter('d_lt') = 'd_lt' AND id <= 20)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND null = (SELECT max(id) FROM t WHERE test_close_counter('n_eq') = 'n_eq' AND id < 0)",
                    "SELECT count() FROM t WHERE length(lower(s)) < (SELECT max(id) FROM t WHERE test_close_counter('nts_lhs') = 'nts_lhs' AND id <= 20)"
            };
            final String[] numericTags = {"i_lt", "i_gt", "i_eq", "i_ne", "i_le", "i_ge", "l_lt", "d_lt", "n_eq", "nts_lhs"};
            final long[] numericExpected = {19, 30, 1, 49, 20, 31, 19, 19, 50, 50};
            for (int i = 0; i < numericCases.length; i++) {
                TestCloseCounterFunctionFactory.reset();
                assertParallelQuery(engine, compiler, ctx, numericCases[i])
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + numericExpected[i] + "\n");
                Assert.assertEquals("tag=" + numericTags[i], 1, TestCloseCounterFunctionFactory.created(numericTags[i]));
                Assert.assertEquals("tag=" + numericTags[i], 1, TestCloseCounterFunctionFactory.closeCalls(numericTags[i]));
                Assert.assertEquals("tag=" + numericTags[i], 0, TestCloseCounterFunctionFactory.multiClosed());
            }

            // 2. Timestamp cursor comparisons on a non-designated timestamp column (ts2) so WhereClauseParser
            // does not extract interval intrinsics: exercises TimestampCursorFunc, LeftConvertTimestampCursorFunc,
            // StrCursorFunc, and VarcharCursorFunc across <, >, =.
            final String[] tsCases = {
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 < (SELECT max(ts2) FROM t WHERE test_close_counter('ts_lt') = 'ts_lt' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 > (SELECT max(ts2) FROM t WHERE test_close_counter('ts_gt') = 'ts_gt' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 = (SELECT max(ts2) FROM t WHERE test_close_counter('ts_eq') = 'ts_eq' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 < (SELECT max(ts2)::timestamp_ns FROM t WHERE test_close_counter('ts_lt_ns') = 'ts_lt_ns' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 > (SELECT max(ts2)::timestamp_ns FROM t WHERE test_close_counter('ts_gt_ns') = 'ts_gt_ns' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 = (SELECT max(ts2)::timestamp_ns FROM t WHERE test_close_counter('ts_eq_ns') = 'ts_eq_ns' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 < (SELECT max(ts2)::string FROM t WHERE test_close_counter('ts_lt_str') = 'ts_lt_str' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 > (SELECT max(ts2)::string FROM t WHERE test_close_counter('ts_gt_str') = 'ts_gt_str' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 = (SELECT max(ts2)::string FROM t WHERE test_close_counter('ts_eq_str') = 'ts_eq_str' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 < (SELECT max(ts2)::varchar FROM t WHERE test_close_counter('ts_lt_vc') = 'ts_lt_vc' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 > (SELECT max(ts2)::varchar FROM t WHERE test_close_counter('ts_gt_vc') = 'ts_gt_vc' AND id <= 10)",
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 = (SELECT max(ts2)::varchar FROM t WHERE test_close_counter('ts_eq_vc') = 'ts_eq_vc' AND id <= 10)"
            };
            final String[] tsTags = {
                    "ts_lt", "ts_gt", "ts_eq",
                    "ts_lt_ns", "ts_gt_ns", "ts_eq_ns",
                    "ts_lt_str", "ts_gt_str", "ts_eq_str",
                    "ts_lt_vc", "ts_gt_vc", "ts_eq_vc"
            };
            final long[] tsExpected = {9, 40, 1, 9, 40, 1, 9, 40, 1, 9, 40, 1};
            for (int i = 0; i < tsCases.length; i++) {
                TestCloseCounterFunctionFactory.reset();
                assertParallelQuery(engine, compiler, ctx, tsCases[i])
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + tsExpected[i] + "\n");
                Assert.assertEquals("tag=" + tsTags[i], 1, TestCloseCounterFunctionFactory.created(tsTags[i]));
                Assert.assertEquals("tag=" + tsTags[i], 1, TestCloseCounterFunctionFactory.closeCalls(tsTags[i]));
                Assert.assertEquals("tag=" + tsTags[i], 0, TestCloseCounterFunctionFactory.multiClosed());
            }

            // 3. BETWEEN timestamp cursor variants on non-designated ts2: CursorScalarFunc (cursorIsHi true/false),
            // CursorHiFunc, CursorLoFunc, and DualCursorFunc.
            final String[] betweenCases = {
                    // CursorScalarFunc (hi cursor, const timestamp lo)
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 BETWEEN '2024-01-01T00:00:00.000000Z'::timestamp AND (SELECT max(ts2) FROM t WHERE test_close_counter('btw_hi_c') = 'btw_hi_c' AND id <= 10)",
                    // CursorScalarFunc (lo cursor, const timestamp hi)
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 BETWEEN (SELECT min(ts2) FROM t WHERE test_close_counter('btw_lo_c') = 'btw_lo_c' AND id >= 41) AND '2024-01-02T00:00:00.000000Z'::timestamp",
                    // CursorHiFunc (hi cursor, row-dependent lo)
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 BETWEEN dateadd('s', -1, ts2) AND (SELECT max(ts2) FROM t WHERE test_close_counter('btw_hi_r') = 'btw_hi_r' AND id <= 10)",
                    // CursorLoFunc (lo cursor, row-dependent hi)
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 BETWEEN (SELECT min(ts2) FROM t WHERE test_close_counter('btw_lo_r') = 'btw_lo_r' AND id >= 41) AND dateadd('s', 1, ts2)",
                    // DualCursorFunc (both cursors)
                    "SELECT count() FROM t WHERE s ~ 'a' AND ts2 BETWEEN (SELECT min(ts2) FROM t WHERE test_close_counter('btw_dual_lo') = 'btw_dual_lo' AND id >= 11) AND (SELECT max(ts2) FROM t WHERE test_close_counter('btw_dual_hi') = 'btw_dual_hi' AND id <= 20)"
            };
            final long[] betweenExpected = {10, 10, 10, 10, 10};
            final String[][] betweenTags = {
                    {"btw_hi_c"},
                    {"btw_lo_c"},
                    {"btw_hi_r"},
                    {"btw_lo_r"},
                    {"btw_dual_lo", "btw_dual_hi"}
            };
            for (int i = 0; i < betweenCases.length; i++) {
                TestCloseCounterFunctionFactory.reset();
                assertParallelQuery(engine, compiler, ctx, betweenCases[i])
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + betweenExpected[i] + "\n");
                for (String tag : betweenTags[i]) {
                    Assert.assertEquals("tag=" + tag, 1, TestCloseCounterFunctionFactory.created(tag));
                    Assert.assertEquals("tag=" + tag, 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                }
                Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            }

            // 4. BooleanSubQueryFunction paired with regex (both state-shared and compiled once)
            TestCloseCounterFunctionFactory.reset();
            final String boolSubQuerySql = "SELECT count() FROM t WHERE s ~ 'a' AND (SELECT max(id) = 50 FROM t WHERE test_close_counter('bool_sq') = 'bool_sq')";
            assertParallelQuery(engine, compiler, ctx, boolSubQuerySql).noRandomAccess().expectSize().returns("count\n50\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("bool_sq"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("bool_sq"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 5. InSymbolCursorFunctionFactory: static symbol (SymbolInCursorFunc) and dynamic symbol (StrInCursorFunc)
            TestCloseCounterFunctionFactory.reset();
            final String staticSymInSql = "SELECT count() FROM t WHERE s ~ 'a' AND sym IN (SELECT sym FROM t WHERE test_close_counter('sym_in') = 'sym_in' AND id <= 2)";
            assertParallelQuery(engine, compiler, ctx, staticSymInSql).noRandomAccess().expectSize().returns("count\n50\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("sym_in"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("sym_in"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            TestCloseCounterFunctionFactory.reset();
            final String dynSymInSql = "SELECT count() FROM t WHERE s ~ 'a' AND s::symbol IN (SELECT s FROM t WHERE test_close_counter('str_in') = 'str_in' AND id <= 5)";
            assertParallelQuery(engine, compiler, ctx, dynSymInSql).noRandomAccess().expectSize().returns("count\n5\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("str_in"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("str_in"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // Table function CursorFunction (queryModel == null) is not borrowed (isShareableWithWorkers() == false)
            assertParallelQuery(engine, compiler, ctx, "SELECT count() FROM t WHERE s ~ 'a' AND id <= long_sequence(1)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
        });
    }

    @Test
    public void testBooleanSubQueryAndTouchAreThreadSafeWithoutRegex() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 40);

            // Standalone BooleanSubQueryFunction without any non-thread-safe sibling: thread-safe, compiled once.
            TestCloseCounterFunctionFactory.reset();
            final String boolOnlySql = """
                    SELECT count()
                    FROM t
                    WHERE id > 0
                      AND (
                          SELECT max(id) > 10
                          FROM t
                          WHERE test_close_counter('b_ts0') = 'b_ts0'
                            AND (
                                SELECT max(id) > 5
                                FROM t
                                WHERE test_close_counter('b_ts1') = 'b_ts1'
                            )
                      )
                    """;
            assertParallelQuery(engine, compiler, ctx, boolOnlySql).noRandomAccess().expectSize().returns("count\n40\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("b_ts0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("b_ts1"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("b_ts0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("b_ts1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // Standalone TouchTableFunc without regex: borrows subquery factory across worker clones,
            // materializes touch() once on the owner thread via offerStateTo(), and refreshes on re-execution.
            final String initialTouch = querySingleStr(compiler, ctx, "SELECT touch(SELECT * FROM t)");
            TestCloseCounterFunctionFactory.reset();
            final String touchOnlySql = "SELECT count() FROM t WHERE id > 0 AND touch(SELECT * FROM t WHERE ts >= '2024-01-01T00:00:00.000000Z') = '" + initialTouch + "'";
            // Re-execute after adding a new partition: touch() re-runs and sees updated page count.
            assertParallelQuery(engine, ctx, touchOnlySql)
                    .noRandomAccess()
                    .expectSize()
                    .mutateWith("INSERT INTO t VALUES (41, 41L, 41.0, 'a41', 'k1', '{\"a\":41}', 1.0, '2024-01-03T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z')")
                    .returns("count\n40\n", "count\n0\n");
            final String updatedTouch = querySingleStr(compiler, ctx, "SELECT touch(SELECT * FROM t)");
            Assert.assertNotEquals(initialTouch, updatedTouch);

            // Exercise TouchTableFunc.getStrB() via equality between two touch() calls and unshared toPlan().
            assertParallelQuery(engine, ctx, "SELECT touch(SELECT * FROM t) = touch(SELECT * FROM t)")
                    .expectSize()
                    .withPlanContaining("touch(")
                    .withPlanNotContaining("[state-shared]")
                    .returns("column\ntrue\n");

            // TouchTableFunc paired with regex: worker clones borrow the subquery factory and share touch() state.
            final String currentTouch = querySingleStr(compiler, ctx, "SELECT touch(SELECT * FROM t WHERE ts IN '2024-01-01')");
            TestCloseCounterFunctionFactory.reset();
            final String touchWithRegexSql = "SELECT count() FROM t WHERE s ~ 'a' AND touch(SELECT * FROM t WHERE ts < (SELECT max(ts) FROM t WHERE test_close_counter('touch_sq') = 'touch_sq' AND ts IN '2024-01-01')) = '" + currentTouch + "'";
            try (RecordCursorFactory factory = compiler.compile(touchWithRegexSql, ctx).getRecordCursorFactory()) {
                assertFactory(factory).withContext(ctx).noRandomAccess().expectSize().returns("count\n41\n");
                TestUtils.assertContains(planToString(factory, ctx), "[state-shared]");
            }
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("touch_sq"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("touch_sq"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
        });
    }

    @Test
    public void testCancelledCircuitBreakerAbortsDeepSubQueryCompile() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 10);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            breaker.cancel();
            final SqlExecutionContext cancelledCtx = new SqlExecutionContextImpl(engine, 4)
                    .with(AllowAllSecurityContext.INSTANCE)
                    .with(breaker);
            final String deepSql = buildNestedGroupByQuery(10, false);
            try {
                compiler.compile(deepSql, cancelledCtx);
                Assert.fail("expected circuit breaker interruption during deep sub-query compile");
            } catch (CairoException e) {
                Assert.assertTrue("expected interruption flag: " + e, e.isInterruption());
            } finally {
                breaker.unsetTimer();
            }
            // Compiler stays usable after cancellation.
            assertParallelQuery(engine, compiler, ctx, "SELECT count() FROM t").noRandomAccess().expectSize().returns("count\n10\n");
        });
    }

    @Test
    public void testCompositeNonArityFunctionsBorrowSubQueries() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 20);
            engine.execute(
                    """
                            CREATE TABLE wal_t (
                                id INT,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                            """,
                    ctx
            );
            engine.execute("INSERT INTO wal_t VALUES (1, '2024-01-01T00:00:00.000000Z')", ctx);
            drainWalQueue(engine);

            // 1. JsonExtractFunction wrapping a scalar sub-query in its json argument
            TestCloseCounterFunctionFactory.reset();
            final String jsonSql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND json_extract(
                              CASE WHEN id <= (SELECT max(id) FROM t WHERE test_close_counter('json_sq') = 'json_sq' AND id <= 10)
                                   THEN j ELSE '{"a":999}'::varchar END,
                              '$.a'
                          )::int <= 5
                    """;
            assertParallelQuery(engine, compiler, ctx, jsonSql).noRandomAccess().expectSize().returns("count\n5\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("json_sq"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("json_sq"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 2. GeoDistanceMetersFunctionFactory: ConstPoint1GeoDistanceFunction and GeoDistanceFunction
            TestCloseCounterFunctionFactory.reset();
            final String geoConstSql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND geo_distance_meters(0.0, 0.0, CASE WHEN id <= (SELECT max(id) FROM t WHERE test_close_counter('geo_c') = 'geo_c' AND id <= 10) THEN 0.0 ELSE 1.0 END, 0.0) = 0.0
                    """;
            assertParallelQuery(engine, compiler, ctx, geoConstSql).noRandomAccess().expectSize().returns("count\n10\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("geo_c"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("geo_c"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            TestCloseCounterFunctionFactory.reset();
            final String geoGenSql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND geo_distance_meters(lat, 0.0, CASE WHEN id <= (SELECT max(id) FROM t WHERE test_close_counter('geo_g') = 'geo_g' AND id <= 10) THEN lat ELSE lat + 1.0 END, 0.0) = 0.0
                    """;
            assertParallelQuery(engine, compiler, ctx, geoGenSql).noRandomAccess().expectSize().returns("count\n10\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("geo_g"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("geo_g"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 3. CancelQueryFunctionFactory wrapping a scalar sub-query (negative query id returns false without side effect)
            TestCloseCounterFunctionFactory.reset();
            final String cancelSql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND NOT cancel_query(CASE WHEN id <= (SELECT max(id) FROM t WHERE test_close_counter('cancel_sq') = 'cancel_sq' AND id <= 10) THEN -1L ELSE -1L END)
                    """;
            assertParallelQuery(engine, compiler, ctx, cancelSql).noRandomAccess().expectSize().returns("count\n20\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("cancel_sq"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("cancel_sq"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 4. WaitWalFunction.WithSeqTxn wrapping a runtime-constant expression containing a scalar sub-query
            TestCloseCounterFunctionFactory.reset();
            final String waitWalSql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND wait_wal_table('wal_t', CASE WHEN NOT (SELECT max(id) <= 0 FROM t WHERE test_close_counter('wal_sq') = 'wal_sq') THEN 0L ELSE 0L END)
                    """;
            assertParallelQuery(engine, compiler, ctx, waitWalSql).noRandomAccess().expectSize().returns("count\n20\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("wal_sq"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("wal_sq"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 5. TimestampSequenceFunction (UnaryFunction) and TimestampSequenceVariableFunction (BinaryFunction).
            TestCloseCounterFunctionFactory.reset();
            final String tsSeqConstStartSql = """
                    SELECT count()
                    FROM t
                    WHERE ts2 >= timestamp_sequence(
                        0::timestamp,
                        CASE WHEN NOT (SELECT max(id) <= 0 FROM t WHERE test_close_counter('ts_seq_u') = 'ts_seq_u') THEN 1L ELSE 1L END
                    )
                    """;
            assertParallelQuery(engine, compiler, ctx, tsSeqConstStartSql).noRandomAccess().expectSize().returns("count\n20\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("ts_seq_u"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("ts_seq_u"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            TestCloseCounterFunctionFactory.reset();
            final String tsSeqVarStartSql = """
                    SELECT count()
                    FROM t
                    WHERE ts2 >= timestamp_sequence(
                        CASE WHEN NOT (SELECT max(id) <= 0 FROM t WHERE test_close_counter('ts_seq_b1') = 'ts_seq_b1') THEN 0::timestamp ELSE 0::timestamp END,
                        CASE WHEN NOT (SELECT max(id) <= 0 FROM t WHERE test_close_counter('ts_seq_b2') = 'ts_seq_b2') THEN 1L ELSE 1L END
                    )
                    """;
            assertParallelQuery(engine, compiler, ctx, tsSeqVarStartSql).noRandomAccess().expectSize().returns("count\n20\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("ts_seq_b1"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("ts_seq_b1"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("ts_seq_b2"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("ts_seq_b2"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 6. Verify isConstant(), isEquivalentTo(), and toPlan() overrides on the updated composite functions:
            // JsonExtractFunction with constant json+path must NOT constant-fold before init() runs.
            assertParallelQuery(engine, compiler, ctx, "SELECT json_extract('{\"a\":7}'::varchar, '$.a')::int")
                    .expectSize()
                    .returns("json_extract\n7\n");
            // JsonExtractFunction.toPlan() keeps json_extract() format.
            assertParallelQuery(engine, compiler, ctx, "SELECT json_extract(j, '$.a')::int FROM t")
                    .assertsPlanContaining("json_extract()");
            // JsonExtractFunction.isEquivalentTo(): same args & type, different targetType (int vs long),
            // different path, different json, and non-JsonExtractFunction sibling in GROUP BY CSE.
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    """
                            SELECT
                                sum(json_extract(j, '$.a')::int),
                                min(json_extract(j, '$.a')::int),
                                sum(json_extract(j, '$.a')::long),
                                sum(json_extract(j, '$.b')::int),
                                sum(json_extract('{"a":2}'::varchar, '$.a')::int),
                                sum(id)
                            FROM t
                            """
            )
                    .noRandomAccess()
                    .expectSize()
                    .returns("sum\tmin\tsum1\tsum2\tsum3\tsum4\n210\t1\t210\tnull\t40\t210\n");
            // CancelQueryFunctionFactory and WaitWalFunction.WithSeqTxn: isConstant() == false & isEquivalentTo().
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT cancel_query(999999999L), cancel_query(999999999L), wait_wal_table('wal_t', 0L), wait_wal_table('wal_t', 0L), count() FROM t"
            )
                    .expectSize()
                    .returns("cancel_query\tcancel_query1\twait_wal_table\twait_wal_table1\tcount\nfalse\tfalse\ttrue\ttrue\t20\n");

            // Direct equivalence checks via public constructors and FunctionParser (no reflection).
            final VarcharConstant jsonA = new VarcharConstant("{\"a\":1}");
            final VarcharConstant jsonB = new VarcharConstant("{\"a\":2}");
            final VarcharConstant pathA = new VarcharConstant("$.a");
            final VarcharConstant pathB = new VarcharConstant("$.b");
            final JsonExtractFunction jfBase = new JsonExtractFunction(ColumnType.INT, jsonA, pathA, 128);
            final JsonExtractFunction jfSame = new JsonExtractFunction(ColumnType.INT, jsonA, pathA, 128);
            final JsonExtractFunction jfDiffType = new JsonExtractFunction(ColumnType.LONG, jsonA, pathA, 128);
            final JsonExtractFunction jfDiffMax = new JsonExtractFunction(ColumnType.INT, jsonA, pathA, 256);
            final JsonExtractFunction jfDiffJson = new JsonExtractFunction(ColumnType.INT, jsonB, pathA, 128);
            final JsonExtractFunction jfDiffPath = new JsonExtractFunction(ColumnType.INT, jsonA, pathB, 128);
            try {
                Assert.assertTrue(jfBase.isEquivalentTo(jfBase));
                Assert.assertTrue(jfBase.isEquivalentTo(jfSame));
                Assert.assertFalse(jfBase.isEquivalentTo(jfDiffType));
                Assert.assertFalse(jfBase.isEquivalentTo(jfDiffMax));
                Assert.assertFalse(jfBase.isEquivalentTo(jfDiffJson));
                Assert.assertFalse(jfBase.isEquivalentTo(jfDiffPath));
                Assert.assertFalse(jfBase.isEquivalentTo(null));
                Assert.assertFalse(jfBase.isEquivalentTo(IntConstant.ZERO));
            } finally {
                Misc.free(jfBase);
                Misc.free(jfSame);
                Misc.free(jfDiffType);
                Misc.free(jfDiffMax);
                Misc.free(jfDiffJson);
                Misc.free(jfDiffPath);
            }

            final FunctionParser fp = new FunctionParser(engine.getConfiguration(), engine.getFunctionFactoryCache());
            final QueryModel dummyModel = QueryModel.FACTORY.newInstance();
            Function cancel1 = null;
            Function cancel2 = null;
            Function wait1 = null;
            Function wait2 = null;
            Function tsSeqU1 = null;
            Function tsSeqU2 = null;
            Function tsSeqB1 = null;
            Function tsSeqB2 = null;
            final GenericRecordMetadata emptyMetadata = new GenericRecordMetadata();
            try (SqlCompilerImpl exprCompiler = new SqlCompilerImpl(engine)) {
                cancel1 = fp.parseFunction(exprCompiler.testParseExpression("cancel_query(999999999L)", dummyModel), emptyMetadata, ctx);
                cancel2 = fp.parseFunction(exprCompiler.testParseExpression("cancel_query(999999999L)", dummyModel), emptyMetadata, ctx);
                Assert.assertTrue(cancel1.isEquivalentTo(cancel1));
                Assert.assertFalse(cancel1.isEquivalentTo(cancel2));
                Assert.assertFalse(cancel1.isStableWithinExecution());

                wait1 = fp.parseFunction(exprCompiler.testParseExpression("wait_wal_table('wal_t', 0L)", dummyModel), emptyMetadata, ctx);
                wait2 = fp.parseFunction(exprCompiler.testParseExpression("wait_wal_table('wal_t', 0L)", dummyModel), emptyMetadata, ctx);
                Assert.assertTrue(wait1.isEquivalentTo(wait1));
                Assert.assertFalse(wait1.isEquivalentTo(wait2));
                Assert.assertFalse(wait1.isStableWithinExecution());

                tsSeqU1 = fp.parseFunction(exprCompiler.testParseExpression("timestamp_sequence(0::timestamp, 1L)", dummyModel), emptyMetadata, ctx);
                tsSeqU2 = fp.parseFunction(exprCompiler.testParseExpression("timestamp_sequence(0::timestamp, 1L)", dummyModel), emptyMetadata, ctx);
                Assert.assertTrue(tsSeqU1.isEquivalentTo(tsSeqU1));
                Assert.assertFalse(tsSeqU1.isEquivalentTo(tsSeqU2));
                Assert.assertFalse(tsSeqU1.isConstant());
                Assert.assertFalse(tsSeqU1.isRuntimeConstant());
                Assert.assertFalse(tsSeqU1.isStableWithinExecution());
                Assert.assertFalse(tsSeqU1.isThreadSafe());
                tsSeqU1.toTop();

                tsSeqB1 = fp.parseFunction(exprCompiler.testParseExpression("timestamp_sequence(now(), 1L)", dummyModel), emptyMetadata, ctx);
                tsSeqB2 = fp.parseFunction(exprCompiler.testParseExpression("timestamp_sequence(now(), 1L)", dummyModel), emptyMetadata, ctx);
                Assert.assertTrue(tsSeqB1.isEquivalentTo(tsSeqB1));
                Assert.assertFalse(tsSeqB1.isEquivalentTo(tsSeqB2));
                Assert.assertFalse(tsSeqB1.isConstant());
                Assert.assertFalse(tsSeqB1.isRuntimeConstant());
                Assert.assertFalse(tsSeqB1.isStableWithinExecution());
                Assert.assertFalse(tsSeqB1.isThreadSafe());
                tsSeqB1.toTop();
            } finally {
                Misc.free(cancel1);
                Misc.free(cancel2);
                Misc.free(wait1);
                Misc.free(wait2);
                Misc.free(tsSeqU1);
                Misc.free(tsSeqU2);
                Misc.free(tsSeqB1);
                Misc.free(tsSeqB2);
            }
        });
    }

    @Test
    public void testDeadBranchSubQueryHitsCompileBudgetWithoutLeak() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 20);
            try (SqlCompilerImpl compilerImpl = new SqlCompilerImpl(engine)) {
                compilerImpl.setMaxSubQueryCompilesForTesting(12);
                // Constant-folded dead branch: owner drops the subquery so workers must recompile it,
                // exercising the unborrowed-miss path and verifying the compile budget aborts cleanly.
                final StringBuilder sql = new StringBuilder();
                final int depth = 5;
                for (int i = 0; i < depth; i++) {
                    sql.append("SELECT max(id) FROM t WHERE s ~ 'a' OR (false AND id < (");
                }
                sql.append("SELECT max(id) FROM t WHERE alloc(64) = 42");
                for (int i = 0; i < depth; i++) {
                    sql.append("))");
                }
                try {
                    compilerImpl.compile(sql, ctx);
                    Assert.fail("expected sub-query compilation limit exceeded");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "sub-query compilation limit exceeded [limit=12]");
                }
                compilerImpl.setMaxSubQueryCompilesForTesting(4_096);
                // Compiler stays clean and functional after budget error.
                assertParallelQuery(engine, compilerImpl, ctx, "SELECT count() FROM t")
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n20\n");
            }
        });
    }

    @Test
    public void testDeclareSharedScalarSubQueryAcrossFilterAndAggregates() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 30);

            TestCloseCounterFunctionFactory.reset();
            final String declareFilterSql = """
                    DECLARE @m := (SELECT max(id + length(test_close_counter('decl_f')) - 6) FROM t WHERE s ~ 'a' AND id <= 15)
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a' AND id <= @m AND id >= @m
                    """;
            assertParallelQuery(engine, compiler, ctx, declareFilterSql).noRandomAccess().expectSize().returns("count\n1\n");
            // Two owner occurrences compile once each, and neither is recompiled for workers.
            Assert.assertEquals(2, TestCloseCounterFunctionFactory.created("decl_f"));
            Assert.assertEquals(2, TestCloseCounterFunctionFactory.closeCalls("decl_f"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            TestCloseCounterFunctionFactory.reset();
            final String declareAggSql = """
                    DECLARE @m := (SELECT max(id + length(test_close_counter('decl_a')) - 6) FROM t WHERE s ~ 'a' AND id <= 10)
                    SELECT
                        sum(CASE WHEN s ~ 'a' AND id <= @m THEN id ELSE 0 END),
                        sum(CASE WHEN s ~ 'a' AND id < @m THEN id ELSE 0 END)
                    FROM t
                    """;
            assertParallelQuery(engine, compiler, ctx, declareAggSql).noRandomAccess().expectSize().returns("sum\tsum1\n55\t45\n");
            // Two owner occurrences compile once each, and neither is recompiled for workers.
            Assert.assertEquals(2, TestCloseCounterFunctionFactory.created("decl_a"));
            Assert.assertEquals(2, TestCloseCounterFunctionFactory.closeCalls("decl_a"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
        });
    }

    @Test
    public void testDeepNestedScalarSubQueriesCompileLinearly() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 50);

            // Depth 12 with 4 workers would require (2*4 + 1)^12 = 282 billion compiles without worker borrowing.
            final int depth = 12;
            TestCloseCounterFunctionFactory.reset();
            final String sql = buildNestedGroupByQuery(depth, true);
            // Each level computes max(id) with id < inner_max, starting from inner <= 30:
            // level 0 (innermost): 30, level 1: 29, ..., level 12: 30 - 12 = 18.
            assertParallelQuery(engine, compiler, ctx, sql).noRandomAccess().expectSize().returns("max\n" + (30 - depth) + "\n");
            for (int i = 0; i <= depth; i++) {
                Assert.assertEquals("depth " + i + " compiled more than once", 1, TestCloseCounterFunctionFactory.created("d" + i));
                Assert.assertEquals("depth " + i + " close count mismatch", 1, TestCloseCounterFunctionFactory.closeCalls("d" + i));
            }
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
        });
    }

    @Test
    public void testDeepNestedWhereSubQueriesAllocateLinearExpressionNodes() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 50);
            final SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 0)
                    .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);

            final String[] shapes = {"in_sym", "eq_scalar_limit1", "eq_scalar_max", "eq_scalar_max_nts"};
            try (SqlCompilerImpl compilerImpl = new SqlCompilerImpl(engine)) {
                for (String shape : shapes) {
                    for (int mode = 0; mode < 2; mode++) {
                        final SqlExecutionContext runCtx = mode == 0 ? serialCtx : ctx;
                        final String sql20 = buildWideNestedWhereQuery(shape, 20, 20);
                        final int pos20;
                        try (RecordCursorFactory ignored = compilerImpl.compile(sql20, runCtx).getRecordCursorFactory()) {
                            pos20 = compilerImpl.getSqlNodePoolPosForTesting();
                        }

                        final String sql60 = buildWideNestedWhereQuery(shape, 60, 20);
                        final int pos60;
                        final int cap60;
                        try (RecordCursorFactory ignored = compilerImpl.compile(sql60, runCtx).getRecordCursorFactory()) {
                            pos60 = compilerImpl.getSqlNodePoolPosForTesting();
                            cap60 = compilerImpl.getSqlNodePoolCapacityForTesting();
                        }

                        // Tripling nesting depth (20 -> 60) must grow sqlNodePool linearly (~3x),
                        // never quadratically (~9x).
                        Assert.assertTrue(
                                "quadratic expression node growth for " + shape + " mode=" + mode
                                        + " [pos20=" + pos20 + ", pos60=" + pos60 + ']',
                                pos60 <= pos20 * 4
                        );
                        Assert.assertTrue(
                                "oversized sqlNodePool capacity for " + shape + " mode=" + mode + " [cap60=" + cap60 + ']',
                                cap60 <= 65_536
                        );
                    }
                }
            }

            // Verify exact results for parallel operators whose dead restoreWhereClause calls were removed:
            // AsyncGroupByNotKeyed, AsyncGroupBy with HAVING, AsyncGroupingSets, and AsyncTopK over stolen filter.
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM (" + buildWideNestedWhereQuery("eq_scalar_max", 8, 5) + ")"
            ).noRandomAccess().expectSize().returns("count\n1\n");
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM (" + buildWideNestedWhereQuery("eq_scalar_max_nts", 8, 5) + ")"
            ).noRandomAccess().expectSize().returns("count\n1\n");
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    """
                            SELECT count(), max(id)
                            FROM (
                                SELECT sym, count() c, max(id) id
                                FROM t
                                WHERE s ~ 'a' AND id <= (SELECT max(id) FROM t WHERE s ~ 'a' AND id <= 20)
                                GROUP BY sym
                            )
                            WHERE c >= 10
                            """
            ).noRandomAccess().expectSize().returns("count\tmax\n2\t20\n");
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    """
                            SELECT count(), sum(c)
                            FROM (
                                SELECT sym, count() c
                                FROM t
                                WHERE s ~ 'a' AND id <= (SELECT max(id) FROM t WHERE s ~ 'a' AND id <= 20)
                                GROUP BY GROUPING SETS ((sym), ())
                            )
                            """
            ).noRandomAccess().expectSize().returns("count\tsum\n3\t40\n");
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    """
                            SELECT id
                            FROM t
                            WHERE s ~ 'a' AND id <= (SELECT max(id) FROM t WHERE s ~ 'a' AND id <= 20)
                            ORDER BY id DESC
                            LIMIT 1
                            """
            ).expectSize().returns("id\n20\n");
        });
    }

    @Test
    public void testGenerateSelectGroupByPostStealFailureDoesNotLeak() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 30);

            // 1. Not-keyed AsyncGroupBy: owner filter succeeds (call 1), worker 0 filter clone throws (call 2).
            TestThrowingFilterFunctionFactory.reset(2);
            try {
                compiler.compile("SELECT sum(id) FROM t WHERE test_throwing_filter() AND id > 0", ctx);
                Assert.fail("expected test_throwing_filter to throw on worker clone");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "configured to throw on call 2");
            }
            Assert.assertEquals(1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());

            // 2. Keyed AsyncGroupBy: worker 0 filter clone throws after stealing setup.
            TestThrowingFilterFunctionFactory.reset(2);
            try {
                compiler.compile("SELECT sym, sum(id) FROM t WHERE test_throwing_filter() AND id > 0", ctx);
                Assert.fail("expected test_throwing_filter to throw on worker clone");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "configured to throw on call 2");
            }
            Assert.assertEquals(1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());

            // 3. Stream AsyncGroupBy: worker 0 filter clone throws.
            TestThrowingFilterFunctionFactory.reset(2);
            try {
                compiler.compile("SELECT timestamp_floor('1h', ts), sum(id) FROM t WHERE test_throwing_filter() AND id > 0", ctx);
                Assert.fail("expected test_throwing_filter to throw on worker clone");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "configured to throw on call 2");
            }
            Assert.assertEquals(1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());

            // 4. Failure in per-worker inner projection compilation while filterFactory is still intact.
            TestThrowingFilterFunctionFactory.reset(2);
            try {
                compiler.compile("SELECT sum(CASE WHEN test_throwing_filter() THEN id ELSE 0 END) FROM t WHERE s ~ 'a'", ctx);
                Assert.fail("expected test_throwing_filter to throw on worker projection clone");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "configured to throw on call 2");
            }
            Assert.assertEquals(1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());

            // 5. Keyed projection failure while filterFactory is still intact.
            TestThrowingFilterFunctionFactory.reset(2);
            try {
                compiler.compile("SELECT sym, sum(CASE WHEN test_throwing_filter() THEN id ELSE 0 END) FROM t WHERE s ~ 'a'", ctx);
                Assert.fail("expected test_throwing_filter to throw on worker projection clone");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "configured to throw on call 2");
            }
            Assert.assertEquals(1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());

            // Table and compiler still work normally.
            TestThrowingFilterFunctionFactory.reset(-1);
            assertParallelQuery(engine, compiler, ctx, "SELECT sum(id) FROM t WHERE id > 0").noRandomAccess().expectSize().returns("sum\n465\n");
        });
    }

    @Test
    public void testInSymbolNullCursorFreesSubQueryWithoutLeak() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 20);
            // InSymbolCursorFunctionFactory drops the cursor when its zero column is NULL; it must close it.
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM t WHERE s ~ 'a' AND sym IN (SELECT null FROM t WHERE alloc(64) = 42)"
            ).noRandomAccess().expectSize().returns("count\n0\n");
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM t WHERE s ~ 'a' AND s::symbol IN (SELECT null FROM t WHERE alloc(64) = 42)"
            ).noRandomAccess().expectSize().returns("count\n0\n");
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM t WHERE s ~ 'a' AND null::symbol IN (SELECT null FROM t WHERE alloc(64) = 42)"
            ).noRandomAccess().expectSize().returns("count\n20\n");
        });
    }

    @Test
    public void testMarkShareableWithWorkers() {
        // Default no-op on non-cursor functions
        final Function scalar = IntConstant.ZERO;
        scalar.markShareableWithWorkers();
        Assert.assertEquals(0, scalar.getInt(null));

        // CursorFunction without a query model (e.g. table function) is never shareable
        final CursorFunction withoutModel = new CursorFunction(null);
        Assert.assertFalse(withoutModel.isShareableWithWorkers());
        withoutModel.markShareableWithWorkers();
        Assert.assertFalse(withoutModel.isShareableWithWorkers());

        // CursorFunction with a query model becomes shareable once marked
        final CursorFunction withModel = new CursorFunction(null, QueryModel.FACTORY.newInstance());
        Assert.assertFalse(withModel.isShareableWithWorkers());
        withModel.markShareableWithWorkers();
        Assert.assertTrue(withModel.isShareableWithWorkers());
    }

    @Test
    public void testNestedLatestByCompilesLinearlyInWorkerCopies() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 10);
            Assert.assertTrue(ctx.isParallelLatestByEnabled());
            // A worker copy of a thread-unsafe filter or projection recompiles the dead branch that the owner folds
            // away. Every level of the chain is a LATEST ON with such a filter, so if the copies compiled those
            // levels in parallel, each level would multiply the compiles by the worker count. dead_leaf compiles
            // once for the owner and once per worker copy per level.
            final int depth = 4;
            final String filterDeadBranch = "(s ~ 'a' AND id <= (" + liveSubQuery(0) + ")) OR (false AND id < ("
                    + buildDeadBranchLatestByChain(depth - 1) + "))";

            TestCloseCounterFunctionFactory.reset();
            final String latestBySql = "SELECT id FROM t WHERE " + filterDeadBranch + " LATEST ON ts PARTITION BY l";
            try (RecordCursorFactory factory = compiler.compile(latestBySql, ctx).getRecordCursorFactory()) {
                TestUtils.assertContains(planToString(factory, ctx), "Async Latest By");
                assertFactory(factory)
                        .withContext(ctx)
                        .expectSize()
                        .returns("id\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n");
            }
            Assert.assertEquals(1 + 4 * depth, TestCloseCounterFunctionFactory.created("dead_leaf"));
            Assert.assertEquals(1 + 4 * depth, TestCloseCounterFunctionFactory.closeCalls("dead_leaf"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            Assert.assertTrue(ctx.isParallelLatestByEnabled());

            TestCloseCounterFunctionFactory.reset();
            final String groupBySql = "SELECT sum(CASE WHEN " + filterDeadBranch + " THEN id ELSE 0 END) FROM t";
            try (RecordCursorFactory factory = compiler.compile(groupBySql, ctx).getRecordCursorFactory()) {
                TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                assertFactory(factory)
                        .withContext(ctx)
                        .noRandomAccess()
                        .expectSize()
                        .returns("sum\n55\n");
            }
            Assert.assertEquals(1 + 4 * depth, TestCloseCounterFunctionFactory.created("dead_leaf"));
            Assert.assertEquals(1 + 4 * depth, TestCloseCounterFunctionFactory.closeCalls("dead_leaf"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            Assert.assertTrue(ctx.isParallelLatestByEnabled());

            // The first worker copy of the filter fails to compile after the owner's copy compiled: the flag comes
            // back and the owner's copy is freed.
            TestThrowingFilterFunctionFactory.reset(2);
            try {
                compiler.compile("SELECT id FROM t WHERE test_throwing_filter() LATEST ON ts PARTITION BY l", ctx);
                Assert.fail("expected the worker filter copy to fail");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "test_throwing_filter: configured to throw on call 2");
            }
            Assert.assertEquals(1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            Assert.assertTrue(ctx.isParallelLatestByEnabled());
        });
    }

    @Test
    public void testNestedSubQueriesAcrossParallelOperatorsAndDataShapes() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 40);

            // 1. Plain AsyncFilter at depth 4: preserves innermost WHERE id <= 15 -> outer id < 13 -> 12 rows (1..12)
            TestCloseCounterFunctionFactory.reset();
            final String plainFilterSql = """
                    SELECT id
                    FROM t
                    WHERE s ~ 'a'
                      AND id < (
                          SELECT max(id + length(test_close_counter('pf0')) - 3) FROM t WHERE s ~ 'a'
                            AND id < (
                                SELECT max(id + length(test_close_counter('pf1')) - 3) FROM t WHERE s ~ 'a'
                                  AND id < (
                                      SELECT max(id + length(test_close_counter('pf2')) - 3) FROM t WHERE s ~ 'a'
                                        AND id <= 15
                                  )
                            )
                      )
                    ORDER BY id
                    """;
            assertParallelQuery(engine, compiler, ctx, plainFilterSql)
                    .returns("id\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n11\n12\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pf0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pf1"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pf2"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 2. Keyed AsyncGroupBy
            TestCloseCounterFunctionFactory.reset();
            final String keyedGroupBySql = """
                    SELECT sym, count()
                    FROM t
                    WHERE s ~ 'a'
                      AND id <= (
                          SELECT max(id + length(test_close_counter('kg0')) - 3) FROM t WHERE s ~ 'a'
                            AND id < (
                                SELECT max(id + length(test_close_counter('kg1')) - 3) FROM t WHERE s ~ 'a'
                                  AND id <= 11
                            )
                      )
                    ORDER BY sym
                    """;
            assertParallelQuery(engine, compiler, ctx, keyedGroupBySql).expectSize().returns("sym\tcount\nk0\t5\nk1\t5\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("kg0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("kg1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 3. AsyncTopK
            TestCloseCounterFunctionFactory.reset();
            final String topKSql = """
                    SELECT id
                    FROM t
                    WHERE s ~ 'a'
                      AND id <= (
                          SELECT max(id + length(test_close_counter('tk0')) - 3) FROM t WHERE s ~ 'a'
                            AND id < (
                                SELECT max(id + length(test_close_counter('tk1')) - 3) FROM t WHERE s ~ 'a'
                                  AND id <= 21
                            )
                      )
                    ORDER BY id DESC
                    LIMIT 3
                    """;
            assertParallelQuery(engine, compiler, ctx, topKSql).expectSize().returns("id\n20\n19\n18\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("tk0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("tk1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 4. AsyncSampleBy / AsyncStreamGroupBy
            TestCloseCounterFunctionFactory.reset();
            final String sampleBySql = """
                    SELECT ts, count()
                    FROM t
                    WHERE s ~ 'a'
                      AND id <= (
                          SELECT max(id + length(test_close_counter('sb0')) - 3) FROM t WHERE s ~ 'a'
                            AND id < (
                                SELECT max(id + length(test_close_counter('sb1')) - 3) FROM t WHERE s ~ 'a'
                                  AND id <= 11
                            )
                      )
                    SAMPLE BY 1d
                    """;
            assertParallelQuery(engine, compiler, ctx, sampleBySql)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("ts\tcount\n2024-01-01T00:00:00.000000Z\t10\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("sb0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("sb1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 5. Per-worker inner projection functions (both not-keyed with mixed thread-safe/unsafe columns and keyed)
            TestCloseCounterFunctionFactory.reset();
            final String projNotKeyedSql = """
                    SELECT
                        count(),
                        sum(CASE WHEN s ~ 'a' AND id <= (
                            SELECT max(id + length(test_close_counter('pn0')) - 3) FROM t WHERE s ~ 'a'
                              AND id < (
                                  SELECT max(id + length(test_close_counter('pn1')) - 3) FROM t WHERE s ~ 'a'
                                    AND id <= 6
                              )
                        ) THEN id ELSE 0 END)
                    FROM t
                    """;
            assertParallelQuery(engine, compiler, ctx, projNotKeyedSql).noRandomAccess().expectSize().returns("count\tsum\n40\t15\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pn0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pn1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 5b. Descending AsyncStreamGroupBy with stolen filter (covers streamKey != null && isDescending == true)
            final String descStreamGroupBySql = """
                    SELECT timestamp_floor('1h', ts) bucket, sum(id)
                    FROM t
                    WHERE s ~ 'a'
                      AND id <= (SELECT max(id) FROM t WHERE s ~ 'a' AND id <= 5)
                    ORDER BY bucket DESC
                    """;
            assertParallelQuery(engine, compiler, ctx, descStreamGroupBySql)
                    .timestampDesc("bucket")
                    .noRandomAccess()
                    .returns("bucket\tsum\n2024-01-01T00:00:00.000000Z\t15\n");

            // 5c. Wide MultiArg filter (> 16 non-trivial children) to expand and reset functionWalkStack capacity
            final StringBuilder wideCoalesceSql = new StringBuilder("SELECT count() FROM t WHERE s ~ 'a' AND coalesce(");
            for (int i = 1; i <= 25; i++) {
                wideCoalesceSql.append("nullif(id, ").append(i).append("), ");
            }
            wideCoalesceSql.append("id) <= (SELECT max(id) FROM t WHERE s ~ 'a' AND id <= 10)");
            assertParallelQuery(engine, compiler, ctx, wideCoalesceSql).noRandomAccess().expectSize().returns("count\n10\n");

            TestCloseCounterFunctionFactory.reset();
            final String projKeyedSql = """
                    SELECT
                        CASE WHEN s ~ 'a' AND id <= (
                            SELECT max(id + length(test_close_counter('pk0')) - 3) FROM t WHERE s ~ 'a' AND id <= 10
                        ) THEN 'lo' ELSE 'hi' END AS grp,
                        sum(CASE WHEN s ~ 'a' AND id <= (
                            SELECT max(id + length(test_close_counter('pk1')) - 3) FROM t WHERE s ~ 'a' AND id <= 10
                        ) THEN id ELSE 0 END)
                    FROM t
                    ORDER BY grp
                    """;
            assertParallelQuery(engine, compiler, ctx, projKeyedSql).expectSize().returns("grp\tsum\nhi\t0\nlo\t55\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pk0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("pk1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 6. AsyncWindowJoin (compileWorkerFunctionsConditionally on dynamic range + borrowed subqueries in filter/projection)
            TestCloseCounterFunctionFactory.reset();
            final String windowJoinSql = """
                    SELECT sum(CASE WHEN a.s ~ 'a' AND a.id <= (
                        SELECT max(id + length(test_close_counter('wj1')) - 3) FROM t WHERE s ~ 'a' AND id <= 5
                    ) THEN 1L ELSE 0L END)
                    FROM (
                        SELECT * FROM t
                        WHERE s ~ 'a' AND id <= (
                            SELECT max(id + length(test_close_counter('wj0')) - 3) FROM t WHERE s ~ 'a' AND id <= 10
                        )
                    ) a
                    WINDOW JOIN t b ON a.sym = b.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND length(lower(a.s)) SECONDS FOLLOWING
                    """;
            assertParallelQuery(engine, compiler, ctx, windowJoinSql)
                    .noRandomAccess()
                    .returns("sum\n2\n2\n2\n2\n2\n0\n0\n0\n0\n0\n");
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("wj0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("wj1"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("wj0"));
            Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("wj1"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

            // 7. Parquet partition conversion
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
            TestCloseCounterFunctionFactory.reset();
            assertParallelQuery(engine, compiler, ctx, buildNestedGroupByQuery(4, true))
                    .noRandomAccess()
                    .expectSize()
                    .returns("max\n26\n");
            for (int i = 0; i <= 4; i++) {
                Assert.assertEquals(1, TestCloseCounterFunctionFactory.created("d" + i));
                Assert.assertEquals(1, TestCloseCounterFunctionFactory.closeCalls("d" + i));
            }
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
        });
    }

    @Test
    public void testReExecutionAfterMutationBindVarChangeAndEmptyNullTables() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 10);

            // 1. Re-execute same compiled factory after INSERT into subquery table
            final String sql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND id <= (
                          SELECT max(id) FROM t WHERE s ~ 'a'
                            AND id < (SELECT max(id) FROM t WHERE s ~ 'a')
                      )
                    """;
            assertParallelQuery(engine, ctx, sql)
                    .noRandomAccess()
                    .expectSize()
                    .mutateWith("INSERT INTO t VALUES (11, 11L, 11.0, 'a11', 'k1', '{\"a\":11}', 1.0, '2024-01-01T00:01:00.000000Z', '2024-01-01T00:01:00.000000Z')")
                    .returns("count\n9\n", "count\n10\n");

            // 2. Re-execute same compiled factory with changing bind variables
            final String bindSql = """
                    SELECT count()
                    FROM t
                    WHERE s ~ 'a'
                      AND id <= (
                          SELECT max(id) FROM t WHERE s ~ 'a' AND id <= $1
                      )
                    """;
            final ObjList<BindVarTuple> bindCases = new ObjList<>(2);
            bindCases.add(BindVarTuple.ok("4", "count\n4\n", s -> s.setInt(0, 4)));
            bindCases.add(BindVarTuple.ok("8", "count\n8\n", s -> s.setInt(0, 8)));
            assertParallelQuery(engine, ctx, bindSql)
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(bindCases);

            // 3. Empty table, single-row table, and all-NULL column
            engine.execute("CREATE TABLE empty_t (id INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM empty_t WHERE s ~ 'a' AND id < (SELECT max(id) FROM empty_t WHERE s ~ 'a')"
            ).noRandomAccess().expectSize().returns("count\n0\n");
            engine.execute("CREATE TABLE one_t (id INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            engine.execute("INSERT INTO one_t VALUES (7, 'a7', '2024-01-01T00:00:00.000000Z')", ctx);
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM one_t WHERE s ~ 'a' AND id = (SELECT max(id) FROM one_t WHERE s ~ 'a')"
            ).noRandomAccess().expectSize().returns("count\n1\n");
            engine.execute("CREATE TABLE null_t (id INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            engine.execute("INSERT INTO null_t VALUES (null, 'a1', '2024-01-01T00:00:00.000000Z')", ctx);
            assertParallelQuery(
                    engine,
                    compiler,
                    ctx,
                    "SELECT count() FROM null_t WHERE s ~ 'a' AND id < (SELECT max(id) FROM null_t WHERE s ~ 'a')"
            ).noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testSqlNodePoolCapacityResetsAfterLargeCompile() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                execute("CREATE TABLE pool_t (id INT)");
                // Build a flat IN list that expands sqlNodePool past the 16_384 retained threshold without deep AST recursion.
                final StringBuilder wideSql = new StringBuilder("SELECT id FROM pool_t WHERE id IN (0");
                for (int i = 1; i <= 17_000; i++) {
                    wideSql.append(',').append(i);
                }
                wideSql.append(')');
                try (RecordCursorFactory ignored = compiler.compile(wideSql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(
                            "expected sqlNodePool to expand past 16384, was " + compiler.getSqlNodePoolCapacityForTesting(),
                            compiler.getSqlNodePoolCapacityForTesting() > 16_384
                    );
                }
                // Next compilation triggers clearExceptSqlText() and resets the oversized pool.
                try (RecordCursorFactory ignored = compiler.compile("SELECT 1", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(
                            "expected sqlNodePool capacity to reset, was " + compiler.getSqlNodePoolCapacityForTesting(),
                            compiler.getSqlNodePoolCapacityForTesting() <= 16_384
                    );
                }
            }
        });
    }

    @Test
    public void testSqlNodePoolCapacityResetsImmediatelyOnCompileFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pool_fail_t (id INT, s STRING)");
            final StringBuilder widePrefix = new StringBuilder("SELECT id FROM pool_fail_t WHERE id IN (0");
            for (int i = 1; i <= 17_000; i++) {
                widePrefix.append(',').append(i);
            }
            widePrefix.append(')');

            final String wideOptimiseFail = widePrefix + " AND missing_col = 1";
            final String wideCodegenFail = widePrefix + " AND s ~ '['";
            final String wideTrailingTokenFail = widePrefix + "; trailing_junk";

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Small failing query does not exceed maxRetainedExpressionNodes.
                try {
                    compiler.compile("SELECT missing_col FROM pool_fail_t", sqlExecutionContext);
                    Assert.fail("expected invalid column");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column");
                }
                Assert.assertTrue(compiler.getSqlNodePoolCapacityForTesting() <= 16_384);

                // compile() failure in optimiser, codegen, and trailing-token check must reset immediately.
                for (String sql : new String[]{wideOptimiseFail, wideCodegenFail, wideTrailingTokenFail}) {
                    try {
                        compiler.compile(sql, sqlExecutionContext);
                        Assert.fail("expected compile failure for: " + sql.substring(sql.length() - 32));
                    } catch (SqlException expected) {
                        Assert.assertTrue(
                                "expected sqlNodePool capacity to reset immediately after compile() failure, was "
                                        + compiler.getSqlNodePoolCapacityForTesting(),
                                compiler.getSqlNodePoolCapacityForTesting() <= 16_384
                        );
                    }
                }

                // compileBatch() failure resets immediately; valid batch still succeeds.
                try {
                    compiler.compileBatch(wideOptimiseFail, sqlExecutionContext, null);
                    Assert.fail("expected compileBatch failure");
                } catch (SqlException expected) {
                    Assert.assertTrue(compiler.getSqlNodePoolCapacityForTesting() <= 16_384);
                }
                compiler.compileBatch("SELECT 1", sqlExecutionContext, new BatchCallback() {
                    @Override
                    public void postCompile(SqlCompiler c, CompiledQuery cq, CharSequence queryText) {
                        Misc.free(cq.getRecordCursorFactory());
                    }

                    @Override
                    public boolean preCompile(SqlCompiler c, CharSequence queryText) {
                        return true;
                    }
                });

                // generateExecutionModel() failure resets immediately; valid model still succeeds.
                try {
                    compiler.generateExecutionModel(wideOptimiseFail, sqlExecutionContext);
                    Assert.fail("expected generateExecutionModel failure");
                } catch (SqlException expected) {
                    Assert.assertTrue(compiler.getSqlNodePoolCapacityForTesting() <= 16_384);
                }
                Assert.assertNotNull(compiler.generateExecutionModel("SELECT 1", sqlExecutionContext));

                // generateViewExecutionModel() failure resets immediately; valid view model still succeeds.
                final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> deps = new LowerCaseCharSequenceObjHashMap<>();
                try {
                    compiler.generateViewExecutionModel(wideOptimiseFail, sqlExecutionContext, deps);
                    Assert.fail("expected generateViewExecutionModel failure");
                } catch (SqlException expected) {
                    Assert.assertTrue(compiler.getSqlNodePoolCapacityForTesting() <= 16_384);
                }
                Assert.assertNotNull(compiler.generateViewExecutionModel("SELECT 1", sqlExecutionContext, deps));

                // Compiler remains fully usable after failure resets.
                assertQuery("SELECT 42")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("42\n42\n");
            }
        });
    }

    @Test
    public void testSubQueryCompileLimitEnforcedCleanly() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 20);
            try (SqlCompilerImpl compilerImpl = new SqlCompilerImpl(engine)) {
                compilerImpl.setMaxSubQueryCompilesForTesting(3);
                try {
                    compilerImpl.compile(buildNestedGroupByQuery(4, false), ctx);
                    Assert.fail("expected sub-query compilation limit exceeded");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "sub-query compilation limit exceeded [limit=3]");
                }
                // Depth 3 fits right at the limit (3 nested subqueries); table has 20 rows so 20 - 3 = 17.
                assertParallelQuery(engine, compilerImpl, ctx, buildNestedGroupByQuery(3, false))
                        .noRandomAccess()
                        .expectSize()
                        .returns("max\n17\n");
            }
        });
    }

    @Test
    public void testNestedExactPercentileFunctionsBorrowSubQueriesLinearly() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            // 16 workers: depth-3 nested percentile previously needed 17 + 289 + 4,913 = 5,219 compiles
            // and hit the 4,096 sub-query compilation limit. With BinaryFunction on all 5 exact percentile
            // classes, each level borrows the owner's CursorFunction factory and compiles once.
            final WorkerPool pool16 = new TestWorkerPool(16, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool16, (engine, compiler, ctx) -> {
                createStandardTables(engine, ctx, 20);

                // All 5 exact percentile classes plus quantile_* aliases at D=3, W=16.
                final String[][] scalarCases = {
                        {"percentile_disc", "d", "percentile_disc\n20.0\n"},
                        {"percentile_cont", "d", "percentile_cont\n20.0\n"},
                        {"percentile_disc", "l", "percentile_disc\n20\n"},
                        {"quantile_disc", "d", "quantile_disc\n20.0\n"},
                        {"quantile_cont", "d", "quantile_cont\n20.0\n"},
                        {"quantile_disc", "l", "quantile_disc\n20\n"},
                };
                for (String[] c : scalarCases) {
                    TestCloseCounterFunctionFactory.reset();
                    final String sql = buildNestedPercentileCastSql(c[0], c[1], 3, true);
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                        assertFactory(factory)
                                .withContext(ctx)
                                .noRandomAccess()
                                .expectSize()
                                .returns(c[2]);
                    }
                    for (int lvl = 1; lvl <= 3; lvl++) {
                        final String tag = "p" + lvl;
                        Assert.assertEquals(c[0] + "(" + c[1] + ") " + tag + " created", 1, TestCloseCounterFunctionFactory.created(tag));
                        Assert.assertEquals(c[0] + "(" + c[1] + ") " + tag + " closed", 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                    }
                    Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
                }

                // MultiPercentileDiscDoubleGroupByFunction and MultiPercentileContDoubleGroupByFunction
                // (both percentile_* and quantile_* aliases) at D=3, W=16.
                final String[][] arrayCases = {
                        {"percentile_disc", "percentile_disc\n[20.0]\n"},
                        {"percentile_cont", "percentile_cont\n[20.0]\n"},
                        {"quantile_disc", "quantile_disc\n[20.0]\n"},
                        {"quantile_cont", "quantile_cont\n[20.0]\n"},
                };
                for (String[] c : arrayCases) {
                    TestCloseCounterFunctionFactory.reset();
                    final String sql = buildNestedMultiPercentileCastSql(c[0], 3, true);
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                        assertFactory(factory)
                                .withContext(ctx)
                                .noRandomAccess()
                                .expectSize()
                                .returns(c[1]);
                    }
                    for (int lvl = 1; lvl <= 3; lvl++) {
                        final String tag = "p" + lvl;
                        Assert.assertEquals("multi " + c[0] + " " + tag + " created", 1, TestCloseCounterFunctionFactory.created(tag));
                        Assert.assertEquals("multi " + c[0] + " " + tag + " closed", 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                    }
                    Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
                }

                // Two distinct depth-2 percentile columns in one query: previously 2 * (17 + 289) = 612
                // (and 8,064 > 4,096 at W=62); now each subquery compiles once (4 total).
                TestCloseCounterFunctionFactory.reset();
                final String twoColSql = """
                        SELECT
                            percentile_disc(d, (SELECT percentile_disc(d, (SELECT count() + length(test_close_counter('c1_2')) > 0 FROM t)::double) + length(test_close_counter('c1_1')) > 0 FROM t)::double) AS p1,
                            percentile_cont(d, (SELECT percentile_cont(d, (SELECT count() + length(test_close_counter('c2_2')) > 0 FROM t)::double) + length(test_close_counter('c2_1')) > 0 FROM t)::double) AS p2
                        FROM t
                        """;
                try (RecordCursorFactory factory = compiler.compile(twoColSql, ctx).getRecordCursorFactory()) {
                    TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                    assertFactory(factory)
                            .withContext(ctx)
                            .noRandomAccess()
                            .expectSize()
                            .returns("p1\tp2\n20.0\t20.0\n");
                }
                for (String tag : new String[]{"c1_1", "c1_2", "c2_1", "c2_2"}) {
                    Assert.assertEquals(tag + " created", 1, TestCloseCounterFunctionFactory.created(tag));
                    Assert.assertEquals(tag + " closed", 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                }
                Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());

                // Keyed parallel GROUP BY + constant value arg with runtime-constant subquery percentile:
                // verifies isRuntimeConstant() == false and correct re-execution across table mutations.
                TestCloseCounterFunctionFactory.reset();
                final String keyedAndConstSql = """
                        SELECT
                            sym,
                            percentile_disc(1.0, (SELECT count() + length(test_close_counter('kc1')) > 0 FROM t)::double) AS pc_d,
                            percentile_cont(1.0, (SELECT count() + length(test_close_counter('kc2')) > 0 FROM t)::double) AS pcc_d,
                            percentile_disc(1L, (SELECT count() + length(test_close_counter('kc3')) > 0 FROM t)::double) AS pc_l,
                            percentile_disc(1.0, ARRAY[(SELECT count() + length(test_close_counter('kc4')) > 0 FROM t)::double]) AS pc_arr,
                            percentile_disc(d, CASE WHEN NOT (SELECT count() + length(test_close_counter('kc5')) > 0 FROM t) THEN 0.5 ELSE 0.9 END) AS pd
                        FROM t
                        GROUP BY sym
                        ORDER BY sym
                        """;
                try (RecordCursorFactory factory = compiler.compile(keyedAndConstSql, ctx).getRecordCursorFactory()) {
                    TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                    // k0 has even d in {2,4,...,20} (10 values -> 0.9 index = 8 -> 18.0);
                    // k1 has odd d in {1,3,...,19} (10 values -> 0.9 index = 8 -> 17.0).
                    assertFactory(factory)
                            .withContext(ctx)
                            .expectSize()
                            .returns(
                                    """
                                            sym\tpc_d\tpcc_d\tpc_l\tpc_arr\tpd
                                            k0\t1.0\t1.0\t1\t[1.0]\t18.0
                                            k1\t1.0\t1.0\t1\t[1.0]\t17.0
                                            """
                            );

                    // Empty table: re-execution must not return stale cached values.
                    engine.execute("TRUNCATE TABLE t", ctx);
                    assertFactory(factory)
                            .withContext(ctx)
                            .expectSize()
                            .returns("sym\tpc_d\tpcc_d\tpc_l\tpc_arr\tpd\n");

                    // Re-populate with 2 rows: k0={100.0}, k1={50.0}.
                    engine.execute(
                            """
                                    INSERT INTO t VALUES
                                        (1, 100, 100.0, 'a1', 'k0', '{"a":1}', 0.0, '2024-01-01T00:00:01Z', '2024-01-01T00:00:01Z'),
                                        (2, 50, 50.0, 'a2', 'k1', '{"a":2}', 1.0, '2024-01-01T00:00:02Z', '2024-01-01T00:00:02Z')
                                    """,
                            ctx
                    );
                    assertFactory(factory)
                            .withContext(ctx)
                            .expectSize()
                            .returns(
                                    """
                                            sym\tpc_d\tpcc_d\tpc_l\tpc_arr\tpd
                                            k0\t1.0\t1.0\t1\t[1.0]\t100.0
                                            k1\t1.0\t1.0\t1\t[1.0]\t50.0
                                            """
                            );
                }
                for (int i = 1; i <= 5; i++) {
                    final String tag = "kc" + i;
                    Assert.assertEquals(tag + " created", 1, TestCloseCounterFunctionFactory.created(tag));
                    Assert.assertEquals(tag + " closed", 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                }
                Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            });
        });

        assertMemoryLeak(() -> {
            // W=4, D=6 CASE WHEN NOT (...) previously needed 19,530 compiles (> 4,096); now compiles once per level.
            final WorkerPool pool4 = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool4, (engine, compiler, ctx) -> {
                engine.execute("DROP TABLE IF EXISTS t", ctx);
                createStandardTables(engine, ctx, 20);
                TestCloseCounterFunctionFactory.reset();
                final String sql = buildNestedPercentileCaseNotSql(6, true);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                    assertFactory(factory)
                            .withContext(ctx)
                            .noRandomAccess()
                            .expectSize()
                            .returns("percentile_disc\n18.0\n");
                }
                for (int lvl = 1; lvl <= 6; lvl++) {
                    final String tag = "cn" + lvl;
                    Assert.assertEquals(tag + " created", 1, TestCloseCounterFunctionFactory.created(tag));
                    Assert.assertEquals(tag + " closed", 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                }
                Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            });
        });

        assertMemoryLeak(() -> {
            // W=8, D=4 CASE WHEN NOT (...) previously needed 7,380 compiles (> 4,096); now compiles once per level.
            final WorkerPool pool8 = new TestWorkerPool(8, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool8, (engine, compiler, ctx) -> {
                engine.execute("DROP TABLE IF EXISTS t", ctx);
                createStandardTables(engine, ctx, 20);
                TestCloseCounterFunctionFactory.reset();
                final String sql = buildNestedPercentileCaseNotSql(4, true);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                    assertFactory(factory)
                            .withContext(ctx)
                            .noRandomAccess()
                            .expectSize()
                            .returns("percentile_disc\n18.0\n");
                }
                for (int lvl = 1; lvl <= 4; lvl++) {
                    final String tag = "cn" + lvl;
                    Assert.assertEquals(tag + " created", 1, TestCloseCounterFunctionFactory.created(tag));
                    Assert.assertEquals(tag + " closed", 1, TestCloseCounterFunctionFactory.closeCalls(tag));
                }
                Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            });
        });
    }

    @Test
    public void testUnborrowedDeadBranchProjectionDisablesNestedParallelism() throws Exception {
        withParallelPool((engine, compiler, ctx) -> {
            createStandardTables(engine, ctx, 10);
            // With 4 workers, 9 nested levels of (borrowed subquery + constant-folded dead-branch
            // unborrowed subquery) in a GROUP BY projection would take 5^9 = 1,953,125 compiles if
            // worker projection cloning kept nested parallel flags enabled. Disabling nested
            // parallel flags in compilePerWorkerInnerProjectionFunctions() bounds the dead branch
            // to O(W * D^2) serial worker compiles while keeping the outer owner plan parallel.
            TestCloseCounterFunctionFactory.reset();
            final StringBuilder sql = new StringBuilder();
            final int depth = 9;
            for (int i = 0; i < depth; i++) {
                sql.append("SELECT sum(CASE WHEN (s ~ 'a' AND id <= (SELECT max(id + length(test_close_counter('live")
                        .append(i)
                        .append("')) - ")
                        .append(("live" + i).length())
                        .append(") FROM t WHERE id <= 10)) OR (false AND id < (");
            }
            sql.append("SELECT max(id + length(test_close_counter('dead_leaf')) - 9) FROM t WHERE id <= 5");
            for (int i = 0; i < depth; i++) {
                sql.append(")) THEN id ELSE 0 END) FROM t");
            }
            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                TestUtils.assertContains(planToString(factory, ctx), "Async Group By");
                assertFactory(factory)
                        .withContext(ctx)
                        .noRandomAccess()
                        .expectSize()
                        .returns("sum\n55\n");
            }
            // Each level's live branch is borrowed by its workers and only recompiled when an
            // ancestor's worker walks the dead branch serially: at most 1 + W * (depth - i) times.
            // Owner chain compiles dead_leaf once (before constant folding discards the dead RHS),
            // and each level's W workers descend the dead branch serially once: 1 + W * depth = 37 (not 5^9).
            Assert.assertEquals(1 + 4 * depth, TestCloseCounterFunctionFactory.created("dead_leaf"));
            Assert.assertEquals(1 + 4 * depth, TestCloseCounterFunctionFactory.closeCalls("dead_leaf"));
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
            // All six parallel flags must be restored after worker projection cloning.
            Assert.assertTrue(ctx.isParallelFilterEnabled());
            Assert.assertTrue(ctx.isParallelGroupByEnabled());
            Assert.assertTrue(ctx.isParallelTopKEnabled());
            Assert.assertTrue(ctx.isParallelHorizonJoinEnabled());
            Assert.assertTrue(ctx.isParallelWindowJoinEnabled());
            Assert.assertTrue(ctx.isParallelLatestByEnabled());

            // Mid-worker compile failure inside compilePerWorkerInnerProjectionFunctions() must
            // also restore all six parallel flags and leave no borrow state active.
            try (SqlCompilerImpl compilerImpl = new SqlCompilerImpl(engine)) {
                compilerImpl.setMaxSubQueryCompilesForTesting(12);
                try {
                    compilerImpl.compile(sql, ctx);
                    Assert.fail("expected sub-query compilation limit exceeded");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "sub-query compilation limit exceeded [limit=12]");
                }
                Assert.assertTrue(ctx.isParallelFilterEnabled());
                Assert.assertTrue(ctx.isParallelGroupByEnabled());
                Assert.assertTrue(ctx.isParallelTopKEnabled());
                Assert.assertTrue(ctx.isParallelHorizonJoinEnabled());
                Assert.assertTrue(ctx.isParallelWindowJoinEnabled());
                Assert.assertTrue(ctx.isParallelLatestByEnabled());

                compilerImpl.setMaxSubQueryCompilesForTesting(4_096);
                assertParallelQuery(engine, compilerImpl, ctx, "SELECT id FROM t WHERE id = 1").returns("id\n1\n");
            }
        });
    }

    // Nests `depth` LATEST ON levels over the LONG key l, each in the dead branch of the filter of the level above,
    // with dead_leaf at the bottom. Every live branch passes all ten rows, so each level returns 10.
    private static String buildDeadBranchLatestByChain(int depth) {
        final StringBuilder sql = new StringBuilder();
        for (int i = 1; i <= depth; i++) {
            sql.append("SELECT max(id) FROM (SELECT id FROM t WHERE (s ~ 'a' AND id <= (")
                    .append(liveSubQuery(i))
                    .append(")) OR (false AND id < (");
        }
        sql.append("SELECT max(id + length(test_close_counter('dead_leaf')) - 9) FROM t WHERE id <= 5");
        sql.append(")) LATEST ON ts PARTITION BY l)".repeat(depth));
        return sql.toString();
    }

    private static String buildNestedGroupByQuery(int depth, boolean withCloseCounter) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < depth; i++) {
            final String tag = "d" + i;
            if (withCloseCounter) {
                sb.append("SELECT max(id + length(test_close_counter('").append(tag).append("')) - ").append(tag.length()).append(") FROM t WHERE s ~ 'a' AND id < (");
            } else {
                sb.append("SELECT max(id) FROM t WHERE s ~ 'a' AND id < (");
            }
        }
        final String innerTag = "d" + depth;
        if (withCloseCounter) {
            sb.append("SELECT max(id + length(test_close_counter('").append(innerTag).append("')) - ").append(innerTag.length()).append(") FROM t WHERE s ~ 'a' AND id <= 30");
        } else {
            sb.append("SELECT max(id) FROM t WHERE s ~ 'a' AND id <= 30");
        }
        for (int i = 0; i < depth; i++) {
            sb.append(')');
        }
        return sb.toString();
    }

    private static String buildNestedMultiPercentileCastSql(String funcName, int depth, boolean withCloseCounter) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < depth; i++) {
            sb.append("SELECT ").append(funcName).append("(d, ARRAY[(");
        }
        if (withCloseCounter) {
            sb.append("SELECT count() + length(test_close_counter('p").append(depth).append("')) > 0 FROM t");
        } else {
            sb.append("SELECT count() > 0 FROM t");
        }
        for (int i = depth - 1; i >= 0; i--) {
            if (i == 0) {
                sb.append(")::double]) FROM t");
            } else if (withCloseCounter) {
                sb.append(")::double])[1] + length(test_close_counter('p").append(i).append("')) > 0 FROM t");
            } else {
                sb.append(")::double])[1] > 0 FROM t");
            }
        }
        return sb.toString();
    }

    private static String buildNestedPercentileCaseNotSql(int depth, boolean withCloseCounter) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < depth; i++) {
            sb.append("SELECT percentile_disc(d, CASE WHEN NOT (");
        }
        if (withCloseCounter) {
            sb.append("SELECT count() + length(test_close_counter('cn").append(depth).append("')) > 0 FROM t");
        } else {
            sb.append("SELECT count() > 0 FROM t");
        }
        for (int i = depth - 1; i >= 0; i--) {
            if (i == 0) {
                sb.append(") THEN 0.5 ELSE 0.9 END) FROM t");
            } else if (withCloseCounter) {
                sb.append(") THEN 0.5 ELSE 0.9 END) + length(test_close_counter('cn").append(i).append("')) > 0 FROM t");
            } else {
                sb.append(") THEN 0.5 ELSE 0.9 END) > 0 FROM t");
            }
        }
        return sb.toString();
    }

    private static String buildNestedPercentileCastSql(String funcName, String col, int depth, boolean withCloseCounter) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < depth; i++) {
            sb.append("SELECT ").append(funcName).append('(').append(col).append(", (");
        }
        if (withCloseCounter) {
            sb.append("SELECT count() + length(test_close_counter('p").append(depth).append("')) > 0 FROM t");
        } else {
            sb.append("SELECT count() > 0 FROM t");
        }
        for (int i = depth - 1; i >= 0; i--) {
            if (i == 0) {
                sb.append(")::double) FROM t");
            } else if (withCloseCounter) {
                sb.append(")::double) + length(test_close_counter('p").append(i).append("')) > 0 FROM t");
            } else {
                sb.append(")::double) > 0 FROM t");
            }
        }
        return sb.toString();
    }

    private static String buildWideNestedWhereQuery(String shape, int depth, int width) {
        final StringBuilder sb = new StringBuilder(depth * (width * 24 + 64));
        final boolean isNts = "eq_scalar_max_nts".equals(shape);
        for (int i = 0; i < depth; i++) {
            switch (shape) {
                case "in_sym" -> sb.append("SELECT sym FROM t WHERE ");
                case "eq_scalar_limit1" -> sb.append("SELECT id FROM t WHERE ");
                case "eq_scalar_max", "eq_scalar_max_nts" ->
                        sb.append(i == 0 ? "SELECT id FROM t WHERE " : "SELECT max(id) FROM t WHERE ");
                default -> throw new IllegalArgumentException(shape);
            }
            for (int j = 0; j < width; j++) {
                if (j > 0) {
                    sb.append(" AND ");
                }
                if (isNts && j == 0) {
                    sb.append("s ~ 'a'");
                } else {
                    sb.append("id + ").append(j + 1).append(" != ").append(100_000 + i * 100 + j);
                }
            }
            if (i < depth - 1) {
                if ("in_sym".equals(shape)) {
                    sb.append(" AND sym IN (");
                } else {
                    sb.append(" AND id = (");
                }
            }
        }
        for (int i = 0; i < depth - 1; i++) {
            sb.append("eq_scalar_limit1".equals(shape) ? " LIMIT 1)" : ")");
        }
        return sb.toString();
    }

    private static void createStandardTables(CairoEngine engine, SqlExecutionContext ctx, int rows) throws Exception {
        engine.execute(
                """
                        CREATE TABLE t (
                            id INT,
                            l LONG,
                            d DOUBLE,
                            s STRING,
                            sym SYMBOL,
                            j VARCHAR,
                            lat DOUBLE,
                            ts2 TIMESTAMP,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                ctx
        );
        engine.execute(
                "INSERT INTO t " +
                        "SELECT " +
                        "  x::int AS id, " +
                        "  x AS l, " +
                        "  x::double AS d, " +
                        "  'a' || x AS s, " +
                        "  ('k' || (x % 2))::symbol AS sym, " +
                        "  ('{\"a\":' || x || '}')::varchar AS j, " +
                        "  (x % 5)::double AS lat, " +
                        "  timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts2, " +
                        "  timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts " +
                        "FROM long_sequence(" + rows + ")",
                ctx
        );
    }

    private static String liveSubQuery(int level) {
        final String tag = "live" + level;
        return "SELECT max(id + length(test_close_counter('" + tag + "')) - " + tag.length() + ") FROM t WHERE id <= 10";
    }

    private static String planToString(RecordCursorFactory factory, SqlExecutionContext ctx) {
        final TextPlanSink planSink = new TextPlanSink();
        planSink.of(factory, ctx);
        final StringSink sb = new StringSink();
        for (int i = 1, n = planSink.getLineCount(); i <= n; i++) {
            sb.put(planSink.getLine(i)).put('\n');
        }
        return sb.toString();
    }

    private static String querySingleStr(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getStrA(0).toString();
        }
    }

    private QueryAssertion assertParallelQuery(CairoEngine engine, SqlExecutionContext ctx, CharSequence sql) {
        return assertQuery(sql)
                .withEngine(engine)
                .withContext(ctx)
                .noLeakCheck();
    }

    private QueryAssertion assertParallelQuery(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext ctx, CharSequence sql) {
        return assertQuery(sql)
                .withEngine(engine)
                .withCompiler(compiler)
                .withContext(ctx)
                .noLeakCheck();
    }

    private void withParallelPool(CustomisableRunnable runnable) throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            executeWithPool(pool, runnable);
        });
    }
}
