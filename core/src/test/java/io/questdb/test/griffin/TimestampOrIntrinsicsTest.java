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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.InstantiatedIntervalBounds;
import io.questdb.griffin.IntervalBoundSource;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestTimestampDriftFactory;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * End-to-end, regression, and fuzz tests for general recursive {@code AND}/{@code OR}
 * designated-timestamp intrinsics and composable {@code IntervalExpr} runtime evaluation.
 */
public class TimestampOrIntrinsicsTest extends AbstractCairoTest {
    private static final long DRIFT_STEP_MICROS = Micros.HOUR_MICROS;
    // Non-constant false predicate with no timestamp reference: OrFunctionFactory.bindCall folds
    // literal `OR false` away, whereas `now() < now()` stays a runtime-constant OR branch and
    // forces IntervalExtractor to fall back to a full scan.
    private static final String FULL_SCAN_ORACLE_DISJUNCT = "now() < now()";

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        super.setUp();
        TestTimestampDriftFactory.OPENS.set(0);
        TestTimestampDriftFactory.STEP.set(DRIFT_STEP_MICROS);
    }

    @Test
    public void testAndOffsetMonthInsideOrMatchesTopLevelAndDateadd() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH");
            execute("""
                    INSERT INTO t VALUES
                        (1, '2023-10-31T13:00:00.000000Z'),
                        (2, '2023-11-05T12:59:59.999999Z'),
                        (3, '2023-11-05T13:00:00.000000Z'),
                        (4, '2023-11-05T13:00:00.000001Z'),
                        (5, '2023-11-30T13:00:00.000000Z'),
                        (6, '2023-12-05T13:00:00.000001Z'),
                        (7, '2024-01-28T13:00:00.000000Z'),
                        (8, '2024-01-31T13:00:00.000000Z')
                    """);

            final String dateaddGtOracle = "SELECT v, dateadd('M', 1, ts) x FROM t WHERE dateadd('M', 1, ts) > '2023-12-05T13:00:00' OR " + FULL_SCAN_ORACLE_DISJUNCT;
            assertMatchesOracle(
                    "SELECT v, dateadd('M', 1, ts) x FROM t WHERE dateadd('M', 1, ts) > '2023-12-05T13:00:00'",
                    dateaddGtOracle
            );
            assertMatchesOracle(
                    "SELECT v, x FROM (SELECT v, dateadd('M', 1, ts) x FROM t) WHERE x > '2023-12-05T13:00:00'",
                    dateaddGtOracle
            );
            final String dateaddOrOracle = "SELECT v, dateadd('M', 1, ts) x FROM t WHERE (dateadd('M', 1, ts) > '2023-12-05T13:00:00' OR dateadd('M', 1, ts) < '2023-12-01') OR " + FULL_SCAN_ORACLE_DISJUNCT;
            assertMatchesOracle(
                    "SELECT v, dateadd('M', 1, ts) x FROM t WHERE dateadd('M', 1, ts) > '2023-12-05T13:00:00' OR dateadd('M', 1, ts) < '2023-12-01'",
                    dateaddOrOracle
            );
            assertMatchesOracle(
                    "SELECT v, x FROM (SELECT v, dateadd('M', 1, ts) x FROM t) WHERE x > '2023-12-05T13:00:00' OR x < '2023-12-01'",
                    dateaddOrOracle
            );
            final String andOffsetGtOracle = "SELECT v, ts FROM t WHERE dateadd('M', -1, ts) > '2023-12-05T13:00:00' OR " + FULL_SCAN_ORACLE_DISJUNCT;
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('M', -1, ts) > '2023-12-05T13:00:00'",
                    andOffsetGtOracle
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE and_offset(ts > '2023-12-05T13:00:00', 'M', 1)",
                    andOffsetGtOracle
            );
            final String andOffsetOrOracle = "SELECT v, ts FROM t WHERE (dateadd('M', -1, ts) > '2023-12-05T13:00:00' OR ts < '2023-11-01') OR " + FULL_SCAN_ORACLE_DISJUNCT;
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('M', -1, ts) > '2023-12-05T13:00:00' OR ts < '2023-11-01'",
                    andOffsetOrOracle
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE and_offset(ts > '2023-12-05T13:00:00', 'M', 1) OR ts < '2023-11-01'",
                    andOffsetOrOracle
            );
            assertQuery("SELECT v, ts FROM t WHERE and_offset(ts > '2023-12-05T13:00:00', 'M', 1) OR ts < '2023-11-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t", "filter:")
                    .returns("""
                            v\tts
                            1\t2023-10-31T13:00:00.000000Z
                            7\t2024-01-28T13:00:00.000000Z
                            8\t2024-01-31T13:00:00.000000Z
                            """);
            // Hand-written negative offset parses '-1' as unary minus and is rejected consistently
            // both at top level and inside OR (and_offset is an internal pseudo-function).
            assertException(
                    "SELECT v, ts FROM t WHERE and_offset(ts > '2023-12-05T13:00:00', 'M', -1)",
                    26,
                    "unknown function name: and_offset(BOOLEAN,CHAR,INT)"
            );
            assertException(
                    "SELECT v, ts FROM t WHERE and_offset(ts > '2023-12-05T13:00:00', 'M', -1) OR ts < '2023-11-01'",
                    26,
                    "unknown function name: and_offset(BOOLEAN,CHAR,INT)"
            );
        });
    }

    @Test
    public void testAndOffsetOverOrSubtree() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");
            // Fixed-unit injective dateadd pushed down via and_offset over OR -> exact interval scan, no filter
            assertQuery("""
                    SELECT shifted, sym, v
                    FROM (SELECT dateadd('h', 2, ts) AS shifted, sym, v FROM t)
                    WHERE shifted IN '2024-01-01' OR shifted IN '2024-01-05'
                    """)
                    .noLeakCheck()
                    .timestamp("shifted")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            shifted\tsym\tv
                            2024-01-01T02:00:00.000000Z\tA\t1
                            2024-01-01T14:00:00.000000Z\tB\t2
                            2024-01-05T02:00:00.000000Z\tA\t9
                            2024-01-05T14:00:00.000000Z\tB\t10
                            """);

            // Calendar non-injective 'M' dateadd over OR -> widened pruning + rebuilt residual matches oracle
            assertMatchesOracle(
                    "SELECT shifted, sym, v FROM (SELECT dateadd('M', 1, ts) AS shifted, sym, v FROM t) WHERE shifted IN '2024-02-01' OR shifted IN '2024-02-05'",
                    "SELECT shifted, sym, v FROM (SELECT dateadd('M', 1, ts) AS shifted, sym, v FROM t) WHERE (shifted IN '2024-02-01' OR shifted IN '2024-02-05') OR " + FULL_SCAN_ORACLE_DISJUNCT
            );

            // Range + BETWEEN inside and_offset over OR
            assertMatchesOracle(
                    "SELECT shifted, v FROM (SELECT dateadd('h', -1, ts) AS shifted, v FROM t) WHERE (shifted >= '2024-01-01T10:00:00Z' AND shifted <= '2024-01-02T23:00:00Z') OR shifted BETWEEN '2024-01-05T00:00:00Z' AND '2024-01-06T23:00:00Z'",
                    "SELECT shifted, v FROM (SELECT dateadd('h', -1, ts) AS shifted, v FROM t) WHERE ((shifted >= '2024-01-01T10:00:00Z' AND shifted <= '2024-01-02T23:00:00Z') OR shifted BETWEEN '2024-01-05T00:00:00Z' AND '2024-01-06T23:00:00Z') OR " + FULL_SCAN_ORACLE_DISJUNCT
            );
        });
    }

    @Test
    public void testAndShortCircuitNestedOrAndSharedScalarSubqueryBound() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE bounds (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO bounds VALUES ('2024-01-03T00:00:00.000000Z')");

            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t4 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");

            // Outer AndExpr short-circuits when $1 is NULL (empty), triggering
            // initSharedBoundHolders() through OrExpr -> nested AndExpr -> shared scalar subquery.
            final long[][] combos = new long[][]{
                    {Numbers.LONG_NULL, t1, t2},
                    {t3, t2, t4},
                    {t3, t4, t4},
                    {t4, t1, t4},
                    {t1, t1, t4},
                    {Numbers.LONG_NULL, t2, t3}
            };
            final String lhsFirstSql = """
                    SELECT v, ts FROM t
                    WHERE ts = $1
                      AND ((ts >= $2 AND ts = (SELECT max(ts) FROM bounds) AND sym = 'A')
                           OR (ts = $3 AND sym = 'B'))
                    """;
            final String lhsFirstOracle = """
                    SELECT v, ts FROM t
                    WHERE nts = $1
                      AND ((nts >= $2 AND nts = (SELECT max(ts) FROM bounds) AND sym = 'A')
                           OR (nts = $3 AND sym = 'B'))
                    """;
            final String rhsFirstSql = """
                    SELECT v, ts FROM t
                    WHERE ((ts >= $2 AND ts = (SELECT max(ts) FROM bounds) AND sym = 'A')
                           OR (ts = $3 AND sym = 'B'))
                      AND ts = $1
                    """;
            final String rhsFirstOracle = """
                    SELECT v, ts FROM t
                    WHERE ((nts >= $2 AND nts = (SELECT max(ts) FROM bounds) AND sym = 'A')
                           OR (nts = $3 AND sym = 'B'))
                      AND nts = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
            bindVariableService.setTimestamp(1, t1);
            bindVariableService.setTimestamp(2, t2);
            assertQuery(lhsFirstSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");
            assertQuery(rhsFirstSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");
            assertFactoryMatchesNonDesignatedOracle(lhsFirstSql, lhsFirstOracle, combos);
            assertFactoryMatchesNonDesignatedOracle(rhsFirstSql, rhsFirstOracle, combos);
        });
    }

    @Test
    public void testBoundaryExtremesAndPre1970() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE extreme_ts (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO extreme_ts VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:00.000001Z'),
                        (3, '2024-01-01T00:00:00.000000Z')
                    """);

            assertMatchesOracleOn("extreme_ts", "ts < '1970-01-01' OR ts >= '2024-01-01'");
            assertMatchesOracleOn("extreme_ts", "ts = '1960-01-01T00:00:00.000000Z' OR ts = '1970-01-01T00:00:00.000000Z'");
            assertMatchesOracleOn("extreme_ts", "ts > 9_223_372_036_854_775_807 OR ts = '1970-01-01T00:00:00.000000Z'");
            assertMatchesOracleOn("extreme_ts", "ts <= 9_223_372_036_854_775_807 OR ts = '2024-01-01T00:00:00.000000Z'");
            assertMatchesOracleOn("extreme_ts", "ts = 0 OR ts < 0");
        });
    }

    @Test
    public void testCachedPlanReuseAcrossBindChangesLimitCancellationAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");
            execute("CREATE TABLE two_rows (ts TIMESTAMP)");
            execute("INSERT INTO two_rows VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-02T00:00:00.000000Z')");

            final String sql = "SELECT v, ts FROM t WHERE (ts >= $1 AND ts <= $2) OR (ts >= $3 AND ts <= $4)";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-01T23:59:59.999999Z"));
            bindVariableService.setTimestamp(2, MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
            bindVariableService.setTimestamp(3, MicrosFormatUtils.parseTimestamp("2024-01-05T23:59:59.999999Z"));

            try (RecordCursorFactory factory = select(sql)) {
                // Execution 1: full read
                assertCursorCount(factory, 4);

                // Execution 2: early close (simulating LIMIT 1)
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                }

                // Execution 3: tripped circuit breaker during OrExpr evaluation
                // Override statefulThrowExceptionIfTrippedNoThrottle because QueryProgress.getCursor
                // replaces the circuit breaker's cancelledFlag with a fresh AtomicBoolean on register.
                final AtomicBooleanCircuitBreaker trippingCb = new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        throw CairoException.queryCancelled(-1);
                    }
                };
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1);
                cancelCtx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, trippingCb);
                try {
                    try (RecordCursor ignored = factory.getCursor(cancelCtx)) {
                        Assert.fail("expected cancellation");
                    }
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }

                // Execution 4: reuse after cancellation with different bind values (NULL on first branch)
                bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-01T23:59:59.999999Z"));
                bindVariableService.setTimestamp(2, MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                bindVariableService.setTimestamp(3, MicrosFormatUtils.parseTimestamp("2024-01-04T23:59:59.999999Z"));
                assertCursorRows(factory, """
                        v\tts
                        5\t2024-01-03T00:00:00.000000Z
                        6\t2024-01-03T12:00:00.000000Z
                        7\t2024-01-04T00:00:00.000000Z
                        8\t2024-01-04T12:00:00.000000Z
                        """);
            }

            // Cached plan reuse with changing now() across executions
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            try (RecordCursorFactory factory = select("SELECT v, ts FROM t WHERE ts = now() OR ts IN '$today'")) {
                assertCursorRows(factory, """
                        v\tts
                        3\t2024-01-02T00:00:00.000000Z
                        4\t2024-01-02T12:00:00.000000Z
                        """);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
                assertCursorRows(factory, """
                        v\tts
                        9\t2024-01-05T00:00:00.000000Z
                        10\t2024-01-05T12:00:00.000000Z
                        """);
            }

            // Cached plan reuse after multi-row scalar subquery error
            execute("CREATE TABLE sub_b (b TIMESTAMP)");
            execute("INSERT INTO sub_b VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-02T00:00:00.000000Z')");
            try (RecordCursorFactory factory = select("SELECT v, ts FROM t WHERE ts = (SELECT b FROM sub_b) OR ts IN '2024-01-05'")) {
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected multi-row subquery error");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "more than one row");
                }
                execute("TRUNCATE TABLE sub_b");
                execute("INSERT INTO sub_b VALUES ('2024-01-01T00:00:00.000000Z')");
                assertCursorCount(factory, 3);
            }
        });
    }

    @Test
    public void testCompoundSubqueryBoundsInOrMatchOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL INDEX, v INT, d DOUBLE, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('A', 1, 1.0, 1_000, 1_000),
                        ('B', 2, 2.0, '1999-01-01T00:00:00.000000Z', '1999-01-01T00:00:00.000000Z'),
                        ('A', 3, 3.0, '2020-01-01T00:00:00.000000Z', '2020-01-01T00:00:00.000000Z'),
                        ('B', 4, 4.0, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        ('A', 5, 5.0, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z'),
                        ('B', 6, 6.0, '2024-01-03T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE t2 (sym SYMBOL, v INT, b BOOLEAN, d DOUBLE, t TIMESTAMP)");
            execute("""
                    INSERT INTO t2 VALUES
                        ('X', 1, false, 1000000000000.0, '2024-01-05T00:00:00.000000Z'),
                        ('Y', 2, true,  1000.0,          '2024-01-01T12:00:00.000000Z'),
                        ('Z', 3, false, 2000.0,          '2024-01-02T00:00:00.000000Z')
                    """);

            // Invalid CURSOR-in-operator/function expressions fail identically to the non-designated oracle
            final String[] invalidQueries = {
                    "SELECT v, ts FROM t WHERE %s > (SELECT max(d) FROM t2 WHERE v > 1) * 1000 OR %s < '2000-01-01'",
                    "SELECT v, ts FROM t WHERE %s = (SELECT d FROM t2 WHERE v > 1 ORDER BY d DESC LIMIT 1) * 2 OR %s = '2020-01-01'",
                    "SELECT v, ts FROM t WHERE %s > dateadd('h', 1, (SELECT max(t) FROM t2 WHERE v > 1)) OR sym = 'A'"
            };
            for (String q : invalidQueries) {
                assertSameCompileFailure(q.replace("%s", "ts"), q.replace("%s", "nts"));
            }

            // Valid compound expressions wrapping scalar sub-queries with WHERE and/or ORDER BY ... LIMIT 1:
            // WhereClauseParser must not speculatively compile them and consume their QueryModels.
            final String[] validQueries = {
                    // Non-castable DOUBLE expression wrapping scalar subquery with WHERE
                    "SELECT v, ts FROM t WHERE %s > CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN 9999999999999999.0 ELSE 1.5 END OR %s < '2000-01-01'",
                    // Non-castable DOUBLE expression wrapping ORDER BY ... LIMIT 1 subquery with WHERE
                    "SELECT v, ts FROM t WHERE %s = CASE WHEN 10000.0 < (SELECT d FROM t2 WHERE v > 1 ORDER BY d DESC LIMIT 1) THEN 9999999999999999.0 ELSE 1000.0 END OR %s = '2020-01-01'",
                    // Non-castable DOUBLE wrapping boolean scalar subquery (WHERE + LIMIT 1)
                    "SELECT v, ts FROM t WHERE %s > CASE WHEN ((SELECT b FROM t2 WHERE v = 2 LIMIT 1) AND true) THEN 1.5 ELSE 9999999999999999.0 END OR %s < '2000-01-01'",
                    // Castable TIMESTAMP expression wrapping subquery inside rolled-back OR
                    "SELECT v, ts FROM t WHERE %s > CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END OR %s = d * 2",
                    // Castable TIMESTAMP expression wrapping ORDER BY ... LIMIT 1 inside rolled-back OR
                    "SELECT v, ts FROM t WHERE %s > CASE WHEN 10000.0 < (SELECT d FROM t2 WHERE v > 1 ORDER BY d DESC LIMIT 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END OR %s = d * 2",
                    // Castable TIMESTAMP expression wrapping subquery inside BRANCH_SUPERSET OR
                    "SELECT v, ts FROM t WHERE (%s > CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END AND sym = 'A') OR %s = '2020-01-01'",
                    // Castable TIMESTAMP expression wrapping subquery with non-ts OR branch
                    "SELECT v, ts FROM t WHERE %s > CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END OR sym = 'A'",
                    // Top-level plain WHERE (non-OR) with compound subquery bound across comparison and IN forms
                    "SELECT v, ts FROM t WHERE %s > CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END",
                    "SELECT v, ts FROM t WHERE %s < CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END",
                    "SELECT v, ts FROM t WHERE %s != CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-03T00:00:00.000000Z'::timestamp ELSE '2024-01-01T00:00:00.000000Z'::timestamp END",
                    "SELECT v, ts FROM t WHERE %s IN (CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-03T00:00:00.000000Z'::timestamp ELSE '2024-01-01T00:00:00.000000Z'::timestamp END)",
                    "SELECT v, ts FROM t WHERE %s IN (CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-03T00:00:00.000000Z'::timestamp ELSE '2024-01-01T00:00:00.000000Z'::timestamp END, '2020-01-01'::timestamp)",
                    // dateadd wrapping compound subquery inside rolled-back OR
                    "SELECT v, ts FROM t WHERE %s > dateadd('h', 1, CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END) OR %s = d * 2",
                    // NOT IN multi-arg with compound subquery
                    "SELECT v, ts FROM t WHERE %s NOT IN (CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-03T00:00:00.000000Z'::timestamp ELSE '2024-01-01T00:00:00.000000Z'::timestamp END, '2020-01-01'::timestamp)",
                    // BETWEEN with compound subquery
                    "SELECT v, ts FROM t WHERE %s BETWEEN CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T00:00:00.000000Z'::timestamp END AND '2024-01-03T00:00:00.000000Z'::timestamp",
                    // Monotonic operand wrapping compound subquery and monotonic comparisons/IN with compound subquery bounds
                    "SELECT v, ts FROM t WHERE dateadd('h', CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN 48 ELSE 0 END, %s) > '2024-01-02'",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, %s) IN (CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-03T00:00:00.000000Z'::timestamp ELSE '2024-01-01T00:00:00.000000Z'::timestamp END, '2020-01-01'::timestamp)",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, %s) > CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN '2024-01-05T00:00:00.000000Z'::timestamp ELSE '2024-01-01T12:00:00.000000Z'::timestamp END"
            };
            for (String q : validQueries) {
                assertMatchesOracle(q.replace("%s", "ts"), q.replace("%s", "nts"));
            }

            // Indexed symbol key predicate with compound subquery must also preserve inner WHERE
            assertQuery("SELECT v, ts FROM t WHERE sym = CASE WHEN 10000.0 < (SELECT max(d) FROM t2 WHERE v > 1) THEN 'A' ELSE 'B' END")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            2\t1999-01-01T00:00:00.000000Z
                            4\t2024-01-01T00:00:00.000000Z
                            6\t2024-01-03T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testConjunctBeforeDynamicOrMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));

            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            final long t4 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-04T12:00:00.000000Z");

            // ts BETWEEN $3 AND $4 AND (ts = $1 OR ts = $2)
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts BETWEEN $3 AND $4 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE nts BETWEEN $3 AND $4 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {t1, t2, t4, t5},
                            {t1, t3, t1, t3},
                            {t1, t2, Numbers.LONG_NULL, t5},
                            {Numbers.LONG_NULL, t2, t4, t5}
                    }
            );

            // ts != $3 AND (ts = $1 OR ts = $2)
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts != $3 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE nts != $3 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {t1, t2, t2},
                            {t1, t2, t3},
                            {t1, t2, Numbers.LONG_NULL},
                            {Numbers.LONG_NULL, t2, t2}
                    }
            );

            // ts NOT IN '$today' AND (ts = $1 OR ts >= $2)
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts NOT IN '$today' AND (ts = $1 OR ts >= $2)",
                    "SELECT v, ts FROM t WHERE nts NOT IN '$today' AND (nts = $1 OR nts >= $2)",
                    new long[][]{
                            {t1, t2},
                            {t2, t5},
                            {Numbers.LONG_NULL, t2}
                    }
            );

            // ts IN '$today' AND (ts = $1 OR ts >= $2)
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts IN '$today' AND (ts = $1 OR ts >= $2)",
                    "SELECT v, ts FROM t WHERE nts IN '$today' AND (nts = $1 OR nts >= $2)",
                    new long[][]{
                            {t1, t2},
                            {t2, t5},
                            {Numbers.LONG_NULL, t2}
                    }
            );

            // Single-function comparisons preceding a dynamic OR (tree-mode intersectWithOwnedLeaf)
            final long t4Mid = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
            final long t2Mid = MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z");
            final String[] ops = {">", ">=", "<", "<=", "=", "!="};
            for (String op : ops) {
                final String sql = "SELECT v, ts FROM t WHERE ts " + op + " $1 AND (ts IN '$today' OR ts IN '$yesterday')";
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t4);
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Interval forward scan on: t");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Filter", "filter:");
                assertFactoryMatchesNonDesignatedOracle(
                        sql,
                        "SELECT v, ts FROM t WHERE nts " + op + " $1 AND (nts IN '$today' OR nts IN '$yesterday')",
                        new long[][]{
                                {t4},
                                {t4Mid},
                                {t2},
                                {t2Mid},
                                {Numbers.LONG_NULL}
                        }
                );
            }

            // Tree-mode raw CursorFunction scalar sub-query comparisons (WhereClauseParser absorbs <, <=, >, >=, =
            // into RuntimeIntervalModelBuilder.intersectWithOwnedLeaf; != (SELECT ...) stays a residual filter and
            // OR ts = (SELECT ...) wraps a ScalarSubQueryTimestampFunction via appendOrBranch, so
            // RuntimeIntervalModelBuilderTest directly exercises the subtractEquals and unionRuntimeTimestamp cursor paths).
            execute("CREATE TABLE sub (ts TIMESTAMP)");
            execute("INSERT INTO sub VALUES ('2024-01-02T12:00:00.000000Z')");
            final String[] cursorOps = {"<", "<=", ">", ">=", "="};
            for (String op : cursorOps) {
                final String sql = "SELECT v, ts FROM t WHERE ts " + op + " (SELECT ts FROM sub) AND (ts = $1 OR ts = $2)";
                final String oracleSql = "SELECT v, ts FROM t WHERE nts " + op + " (SELECT ts FROM sub) AND (nts = $1 OR nts = $2)";
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t4);
                bindVariableService.setTimestamp(1, t2);
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Interval forward scan on: t");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Filter", "filter:");
                assertFactoryMatchesNonDesignatedOracle(
                        sql,
                        oracleSql,
                        new long[][]{
                                {t4, t2},
                                {t4Mid, t2},
                                {t1, t5},
                                {Numbers.LONG_NULL, t4Mid}
                        }
                );
            }
            execute("INSERT INTO sub VALUES ('2024-01-03T00:00:00.000000Z')");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t4);
            bindVariableService.setTimestamp(1, t2);
            for (String op : cursorOps) {
                final String sql = "SELECT v, ts FROM t WHERE ts " + op + " (SELECT ts FROM sub) AND (ts = $1 OR ts = $2)";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(sql.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
            }
        });
    }

    @Test
    public void testDeepChainsAndAlternatingDepthCap() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // >150-term flat OR chain (iterative flattening uses recursion depth 1)
            final StringSink orWhere = new StringSink();
            for (int i = 0; i < 160; i++) {
                if (i > 0) {
                    orWhere.put(" OR ");
                }
                if (i == 0) {
                    orWhere.put("ts = '2024-01-01T00:00:00.000000Z'");
                } else if (i == 159) {
                    orWhere.put("ts = '2024-01-06T12:00:00.000000Z'");
                } else {
                    long micros = MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z") + i * 1_000_000L;
                    orWhere.put("ts = ").put(micros);
                }
            }
            assertQuery("SELECT v, ts FROM t WHERE " + orWhere)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            12\t2024-01-06T12:00:00.000000Z
                            """);

            // >150-term flat AND chain inside an OR branch
            final StringSink andBranch = new StringSink();
            for (int i = 0; i < 160; i++) {
                if (i > 0) {
                    andBranch.put(" AND ");
                }
                andBranch.put("ts >= '2024-01-01T00:00:00.000000Z'");
            }
            andBranch.put(" AND ts <= '2024-01-01T23:59:59.999999Z'");
            assertMatchesOracleOn("t", "(" + andBranch + ") OR ts IN '2024-01-05'");

            // Deep alternating AND/OR nesting exceeding MAX_OR_TREE_DEPTH (64) falls back cleanly without StackOverflow
            final StringSink deepAlt = new StringSink();
            final int depth = 70;
            for (int i = 0; i < depth; i++) {
                deepAlt.put('(');
            }
            deepAlt.put("ts = '2024-01-01T00:00:00.000000Z'");
            for (int i = 0; i < depth; i++) {
                if ((i & 1) == 0) {
                    deepAlt.put(" OR ts = '2024-01-02T00:00:00.000000Z')");
                } else {
                    deepAlt.put(" AND ts >= '2024-01-01T00:00:00.000000Z')");
                }
            }
            assertMatchesOracleOn("t", deepAlt.toString());
        });
    }

    @Test
    public void testDynamicBoundsAndComposableExpressions() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            bindVariableService.setTimestamp(2, MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
            bindVariableService.setTimestamp(3, MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z"));

            // (ts >= $1 AND ts <= $2) OR (ts >= $3 AND ts <= $4)
            assertQuery("SELECT v, ts FROM t WHERE (ts >= $1 AND ts <= $2) OR (ts >= $3 AND ts <= $4)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T12:00:00.000000Z
                            3\t2024-01-02T00:00:00.000000Z
                            9\t2024-01-05T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            11\t2024-01-06T00:00:00.000000Z
                            """);

            // Outer dynamic AND + dynamic OR: ts >= $1 AND (ts <= $2 OR ts >= $3)
            assertMatchesOracleOn("t", "ts >= $1 AND (ts <= $2 OR ts >= $3)");

            // Dynamic BETWEEN OR BETWEEN
            assertMatchesOracleOn("t", "ts BETWEEN $1 AND $2 OR ts BETWEEN $3 AND $4");

            // Dynamic runtime monotonic bound inside OR
            assertQuery("SELECT v, ts FROM t WHERE to_timezone(ts, '+02:00') >= $3 OR ts IN '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T12:00:00.000000Z
                            9\t2024-01-05T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            11\t2024-01-06T00:00:00.000000Z
                            12\t2024-01-06T12:00:00.000000Z
                            """);

            // Multi-value ts IN (v1, v2) combined with outer dynamic AND
            assertMatchesOracleOn("t", "ts >= $1 AND ts IN ($2, '2024-01-05T00:00:00.000000Z')");
        });
    }

    @Test
    public void testDynamicBranchWithStaticAndPromotionInOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");

            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            final long t6 = MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z");

            // 2 dynamic bounds + 1 static bound inside an OR branch promotes through
            // IntervalExpr.andAppendPreserveDynamic with andExpr.staticIntervals == null.
            final String oneStaticSql = "SELECT v, ts FROM t WHERE (ts >= $1 AND ts <= $2 AND ts <= '2024-01-04T00:00:00.000000Z') OR ts = '2024-01-06T00:00:00.000000Z'";
            final String oneStaticOracle = "SELECT v, ts FROM t WHERE (nts >= $1 AND nts <= $2 AND nts <= '2024-01-04T00:00:00.000000Z') OR nts = '2024-01-06T00:00:00.000000Z'";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t5);
            assertQuery(oneStaticSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            4\t2024-01-02T12:00:00.000000Z
                            5\t2024-01-03T00:00:00.000000Z
                            6\t2024-01-03T12:00:00.000000Z
                            7\t2024-01-04T00:00:00.000000Z
                            11\t2024-01-06T00:00:00.000000Z
                            """);
            assertFactoryMatchesNonDesignatedOracle(
                    oneStaticSql,
                    oneStaticOracle,
                    new long[][]{
                            {t2, t5},
                            {t5, t6},
                            {t1, t2},
                            {t3, t2},
                            {Numbers.LONG_NULL, t3},
                            {t2, Numbers.LONG_NULL}
                    }
            );

            // 2 dynamic bounds + 2 static bounds inside an OR branch exercises both the null and
            // non-null staticIntervals branches of IntervalExpr.andAppendPreserveDynamic.
            final String twoStaticSql = "SELECT v, ts FROM t WHERE (ts >= $1 AND ts <= $2 AND ts <= '2024-01-04T00:00:00.000000Z' AND ts >= '2024-01-02T12:00:00.000000Z') OR ts = '2024-01-06T00:00:00.000000Z'";
            final String twoStaticOracle = "SELECT v, ts FROM t WHERE (nts >= $1 AND nts <= $2 AND nts <= '2024-01-04T00:00:00.000000Z' AND nts >= '2024-01-02T12:00:00.000000Z') OR nts = '2024-01-06T00:00:00.000000Z'";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t1);
            bindVariableService.setTimestamp(1, t5);
            assertQuery(twoStaticSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            4\t2024-01-02T12:00:00.000000Z
                            5\t2024-01-03T00:00:00.000000Z
                            6\t2024-01-03T12:00:00.000000Z
                            7\t2024-01-04T00:00:00.000000Z
                            11\t2024-01-06T00:00:00.000000Z
                            """);
            assertFactoryMatchesNonDesignatedOracle(
                    twoStaticSql,
                    twoStaticOracle,
                    new long[][]{
                            {t1, t5},
                            {t3, t5},
                            {t5, t6},
                            {Numbers.LONG_NULL, t5}
                    }
            );
        });
    }

    @Test
    public void testEmptyBranchesAndIssue8115() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // Empty first branch (#8115)
            assertQuery("SELECT v, ts FROM t WHERE (ts > '2024-01-05' AND ts < '2024-01-04') OR ts IN '2024-01-02'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            4\t2024-01-02T12:00:00.000000Z
                            """);

            // Empty middle branch
            assertMatchesOracleOn("t", "ts IN '2024-01-01' OR (ts > '2024-01-05' AND ts < '2024-01-04') OR ts IN '2024-01-06'");

            // Empty last branch
            assertMatchesOracleOn("t", "ts IN '2024-01-03' OR (ts > '2024-01-05' AND ts < '2024-01-04')");

            // All branches empty
            assertQuery("SELECT v, ts FROM t WHERE (ts > '2024-01-05' AND ts < '2024-01-04') OR (ts > '2024-01-09' AND ts < '2024-01-08')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            // Empty branch containing an invalid column must still fail with Invalid column
            assertExceptionNoLeakCheck(
                    "SELECT v, ts FROM t WHERE (ts > '2024-01-05' AND ts < '2024-01-04' AND nonexistent_col = 1) OR ts IN '2024-01-02'",
                    71,
                    "Invalid column: nonexistent_col",
                    sqlExecutionContext
            );
            assertExceptionNoLeakCheck(
                    "SELECT v, ts FROM t WHERE (ts > '2024-01-05' AND ts < '2024-01-04' AND nonexistent_col = 1) OR (ts > '2024-01-09' AND ts < '2024-01-08')",
                    71,
                    "Invalid column: nonexistent_col",
                    sqlExecutionContext
            );
        });
    }

    @Test
    public void testExplainTextAndJsonPlans() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // Exact OR drops filter completely
            assertQuery("SELECT v, ts FROM t WHERE ts BETWEEN '2024-01-01' AND '2024-01-02' OR ts BETWEEN '2024-01-05' AND '2024-01-06'")
                    .noLeakCheck()
                    .assertsPlan("""
                            PageFrame
                                Row forward scan
                                Interval forward scan on: t
                                  intervals: [("2024-01-01T00:00:00.000000Z","2024-01-02T00:00:00.000000Z"),("2024-01-05T00:00:00.000000Z","2024-01-06T00:00:00.000000Z")]
                            """);

            // Mixed OR prunes with interval scan AND keeps full OR as residual filter
            assertQuery("SELECT v, ts FROM t WHERE (ts IN '2024-01-01' AND sym = 'A') OR (ts IN '2024-01-05' AND sym = 'B')")
                    .noLeakCheck()
                    .assertsPlanContaining(
                            "Interval forward scan on: t",
                            "filter:"
                    );

            // EXPLAIN (FORMAT JSON) renders cleanly for exact OR
            assertQuery("EXPLAIN (FORMAT JSON) SELECT v, ts FROM t WHERE ts < '2024-01-02' OR ts > '2024-01-05'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            QUERY PLAN
                            [
                              {
                                "Plan": {
                                    "Node Type": "PageFrame",
                                    "Plans": [
                                    {
                                        "Node Type": "Row forward scan"
                                    },
                                    {
                                        "Node Type": "Interval forward scan",
                                        "on": "t",
                                        "intervals": "[("MIN","2024-01-01T23:59:59.999999Z"),("2024-01-05T00:00:00.000001Z","MAX")]"
                                    } ]
                                }
                              }
                            ]
                            """);

            // Full-domain exact tautology drops filter and uses Frame forward scan (not Interval forward scan)
            assertQuery("SELECT v, ts FROM t WHERE ts < '2024-01-03' OR ts >= '2024-01-03'")
                    .noLeakCheck()
                    .assertsPlan("""
                            PageFrame
                                Row forward scan
                                Frame forward scan on: t
                            """);

            // Full-domain pruning-only OR keeps residual and uses Frame forward scan
            assertQuery("SELECT v, ts FROM t WHERE (ts < '2024-01-03' AND sym = 'A') OR ts >= '2024-01-03'")
                    .noLeakCheck()
                    .assertsPlanContaining(
                            "Frame forward scan on: t",
                            "filter:"
                    );
        });
    }

    @Test
    public void testFlatEarlyEmptyScalarSubQueryHolderInit() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE b (ts TIMESTAMP)");
            execute("INSERT INTO b VALUES ('2024-01-02T00:00:00.000000Z'), ('2024-01-04T00:00:00.000000Z')");

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
            final String actualSql = "SELECT v, ts FROM t WHERE (ts >= $1 AND ts >= (SELECT max(ts) FROM b) AND sym = 'A') OR (ts > '2024-01-05' AND ts < '2024-01-04')";
            final String oracleSql = "SELECT v, ts FROM t WHERE (nts >= $1 AND nts >= (SELECT max(ts) FROM b) AND sym = 'A') OR (nts > '2024-01-05' AND nts < '2024-01-04')";

            assertFactoryMatchesNonDesignatedOracle(
                    actualSql,
                    oracleSql,
                    new long[][]{
                            {Numbers.LONG_NULL},
                            {MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z")},
                            {MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z")}
                    }
            );
        });
    }

    @Test
    public void testFuzzRandomAndOrTreesAgainstFullScanOracle() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");
            final long seed = 0x2026_0001L;
            final Rnd rnd = new Rnd(seed, seed ^ 0x9E37_79B9_7F4A_7C15L);
            final String[] dates = {
                    "2024-01-01T00:00:00.000000Z",
                    "2024-01-01T12:00:00.000000Z",
                    "2024-01-02T00:00:00.000000Z",
                    "2024-01-03T00:00:00.000000Z",
                    "2024-01-04T12:00:00.000000Z",
                    "2024-01-05T00:00:00.000000Z",
                    "2024-01-06T12:00:00.000000Z"
            };
            final String[] days = {
                    "2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-06"
            };

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp(dates[1]));
            bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp(dates[4]));
            bindVariableService.setTimestamp(2, Numbers.LONG_NULL);

            for (int iter = 0; iter < 150; iter++) {
                final String expr = generateRandomExpr(rnd, dates, days, 0);
                try {
                    assertMatchesOracleOn("t", expr);
                } catch (Throwable th) {
                    throw new AssertionError("Fuzz mismatch at seed=" + seed + " iter=" + iter + " expr=" + expr, th);
                }
            }
        });
    }

    @Test
    public void testInSubqueryRejectedConsistentlyWithNonDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE sub_empty (x TIMESTAMP)");
            execute("CREATE TABLE sub_one (x TIMESTAMP)");
            execute("INSERT INTO sub_one VALUES ('2024-01-03T00:00:00.000000Z')");
            execute("CREATE TABLE sub_null (x TIMESTAMP)");
            execute("INSERT INTO sub_null VALUES (NULL)");
            execute("CREATE TABLE sub_multi (x TIMESTAMP)");
            execute("""
                    INSERT INTO sub_multi VALUES
                        ('2024-01-01T00:00:00.000000Z'),
                        ('2024-01-03T00:00:00.000000Z'),
                        ('2024-01-05T00:00:00.000000Z')
                    """);

            final String[] subTables = {"sub_empty", "sub_one", "sub_null", "sub_multi"};
            for (String sub : subTables) {
                final String[] templates = {
                        "SELECT v FROM t WHERE %s IN (SELECT x FROM " + sub + ")",
                        "SELECT v FROM t WHERE %s NOT IN (SELECT x FROM " + sub + ")",
                        "SELECT v FROM t WHERE %s IN ('2024-01-01T00:00:00.000000Z', (SELECT x FROM " + sub + "))",
                        "SELECT v FROM t WHERE %s IN ((SELECT x FROM " + sub + "), (SELECT x FROM sub_one))",
                        "SELECT v FROM t WHERE %s NOT IN ('2024-01-01T00:00:00.000000Z', (SELECT x FROM " + sub + "))",
                        "SELECT v FROM t WHERE %s >= '2024-01-01' AND %s IN (SELECT x FROM " + sub + ")",
                        "SELECT v FROM t WHERE %s IN (SELECT x FROM " + sub + ") OR %s IN '2024-01-05'",
                        "SELECT v FROM t WHERE (%s IN ('2024-01-01T00:00:00.000000Z', (SELECT x FROM " + sub + ")) AND v > 0) OR %s IN '2024-01-05'"
                };
                for (String template : templates) {
                    final String dtsSql = template.replace("%s", "ts");
                    final String ntsSql = template.replace("%s", "nts");
                    final int ntsPos = ntsSql.indexOf("SELECT", ntsSql.indexOf("WHERE"));
                    final int dtsPos = dtsSql.indexOf("SELECT", dtsSql.indexOf("WHERE"));
                    assertQuery(ntsSql).noLeakCheck().fails(ntsPos, "cannot compare TIMESTAMP with type CURSOR");
                    assertQuery(dtsSql).noLeakCheck().fails(dtsPos, "cannot compare TIMESTAMP with type CURSOR");
                }
            }

            // Runtime-constant multi-value IN lists with outer ranges and inside OR still extract and match oracle.
            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t1);
            bindVariableService.setTimestamp(1, t5);
            assertQuery("SELECT v, ts FROM t WHERE ts >= '2024-01-02' AND ts IN ($1, $2)")
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts >= '2024-01-02' AND ts IN ($1, $2)",
                    "SELECT v, ts FROM t WHERE nts >= '2024-01-02' AND nts IN ($1, $2)",
                    new long[][]{{t1, t5}, {Numbers.LONG_NULL, t5}, {t3, Numbers.LONG_NULL}, {Numbers.LONG_NULL, Numbers.LONG_NULL}}
            );
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts IN ($1, $2) OR ts = '2024-01-06T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE nts IN ($1, $2) OR nts = '2024-01-06T00:00:00.000000Z'",
                    new long[][]{{t1, t3}, {Numbers.LONG_NULL, t5}, {Numbers.LONG_NULL, Numbers.LONG_NULL}}
            );
        });
    }

    @Test
    public void testIndexedSymbolAndCoveringIndexAndWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE idx_t (sym SYMBOL CAPACITY 16 INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO idx_t VALUES
                        ('A', 1, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2, '2024-01-01T12:00:00.000000Z'),
                        ('A', 3, '2024-01-02T00:00:00.000000Z'),
                        ('B', 4, '2024-01-03T00:00:00.000000Z'),
                        ('A', 5, '2024-01-05T00:00:00.000000Z'),
                        ('B', 6, '2024-01-05T12:00:00.000000Z')
                    """);

            // Outer indexed symbol AND (OR timestamp) combines symbol index with OR interval scan
            assertQuery("SELECT sym, v, ts FROM idx_t WHERE sym = 'A' AND (ts IN '2024-01-01' OR ts IN '2024-01-05')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: idx_t")
                    .returns("""
                            sym\tv\tts
                            A\t1\t2024-01-01T00:00:00.000000Z
                            A\t5\t2024-01-05T00:00:00.000000Z
                            """);

            // Covering index (count on indexed symbol + OR timestamp)
            assertMatchesOracle(
                    "SELECT count() FROM idx_t WHERE sym = 'A' AND (ts IN '2024-01-01' OR ts IN '2024-01-05')",
                    "SELECT count() FROM idx_t WHERE (sym = 'A' AND (ts IN '2024-01-01' OR ts IN '2024-01-05')) OR " + FULL_SCAN_ORACLE_DISJUNCT
            );

            // Indexed symbol INSIDE OR must NOT be hoisted to top-level keyColumn
            assertQuery("SELECT sym, v, ts FROM idx_t WHERE (ts IN '2024-01-01' AND sym = 'A') OR (ts IN '2024-01-05' AND sym = 'B')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: idx_t")
                    .returns("""
                            sym\tv\tts
                            A\t1\t2024-01-01T00:00:00.000000Z
                            B\t6\t2024-01-05T12:00:00.000000Z
                            """);

            // WINDOW JOIN master -> slave pushdown with static OR intervals on master
            execute("CREATE TABLE slave_t (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO slave_t VALUES
                        ('A', 10.0, '2024-01-01T00:00:00.000000Z'),
                        ('A', 20.0, '2024-01-02T00:00:00.000000Z'),
                        ('A', 50.0, '2024-01-05T00:00:00.000000Z')
                    """);
            assertMatchesOracle(
                    """
                            SELECT m.v, sum(s.px) total
                            FROM (SELECT sym, v, ts FROM idx_t WHERE ts IN '2024-01-01' OR ts IN '2024-01-05') m
                            WINDOW JOIN slave_t s
                                ON m.sym = s.sym
                                RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING
                            """,
                    """
                            SELECT m.v, sum(s.px) total
                            FROM (SELECT sym, v, ts FROM idx_t WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR %s) m
                            WINDOW JOIN slave_t s
                                ON m.sym = s.sym
                                RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING
                            """.formatted(FULL_SCAN_ORACLE_DISJUNCT)
            );
        });
    }

    @Test
    public void testInvalidStringBindVarInAndNotInConsistentAcrossOrAndAnd() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");

            for (String bad : new String[]{"garbage", "2024-01-0[3-4]"}) {
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t2);
                bindVariableService.setTimestamp(1, t5);
                bindVariableService.setStr(4, bad);

                final String[] badInQueries = {
                        "SELECT v, ts FROM t WHERE ts IN $5",
                        "SELECT v, ts FROM t WHERE ts IN $5 AND (ts < $1 OR ts > $2)",
                        "SELECT v, ts FROM t WHERE ts NOT IN $5 AND (ts < $1 OR ts > $2)",
                };
                for (String sql : badInQueries) {
                    assertExceptionNoLeakCheck(sql, sql.indexOf("$5"), "Invalid date");
                }
                final String badEqSql = "SELECT v, ts FROM t WHERE ts = $5 AND (ts < $1 OR ts > $2)";
                assertExceptionNoLeakCheck(badEqSql, badEqSql.indexOf("$5"), "inconvertible value");
            }

            // NULL and valid empty-range interval strings stay consistent across IN / NOT IN / OR / AND
            for (String emptyStr : new String[]{null, "2024-01-06#workday"}) {
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t2);
                bindVariableService.setTimestamp(1, t5);
                bindVariableService.setStr(4, emptyStr);

                assertQuery("SELECT v, ts FROM t WHERE ts IN $5")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("v\tts\n");

                assertQuery("SELECT v, ts FROM t WHERE ts IN $5 AND (ts < $1 OR ts > $2)")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("v\tts\n");

                assertQuery("SELECT v, ts FROM t WHERE ts NOT IN $5 AND (ts < $1 OR ts > $2)")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("""
                                v\tts
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-01T12:00:00.000000Z
                                10\t2024-01-05T12:00:00.000000Z
                                11\t2024-01-06T00:00:00.000000Z
                                12\t2024-01-06T12:00:00.000000Z
                                """);
                assertMatchesOracleOn("t", "ts NOT IN $5 AND (ts < $1 OR ts > $2)");
            }
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t5);
            bindVariableService.setStr(4, null);
            assertQuery("SELECT v, ts FROM t WHERE ts = $5 AND (ts < $1 OR ts > $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");
        });
    }

    @Test
    public void testLargeDynamicInWithOuterAnd() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            final int count = 2_000;
            final StringBuilder sb = new StringBuilder("SELECT v, ts FROM t WHERE ts IN (");
            bindVariableService.clear();
            final long base = MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z");
            for (int i = 0; i < count; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append('$').append(i + 1);
                bindVariableService.setTimestamp(i, base + i * 1_000_000L);
            }
            // Point two bind variables into the table, one before and one after the outer cutoff
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            bindVariableService.setTimestamp(count - 1, MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
            sb.append(") AND ts > '2024-01-02T00:00:00Z'");

            assertQuery(sb.toString())
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            9\t2024-01-05T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testLargeExplicitOrExceeding1024StillUsesIntervalScan() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            final int count = 1_050;
            final long base = MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z");
            final StringBuilder staticSql = new StringBuilder("SELECT v, ts FROM t WHERE ts = '2024-01-02T00:00:00Z'");
            final StringBuilder dynSql = new StringBuilder("SELECT v, ts FROM t WHERE ts = $1");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            for (int i = 1; i < count; i++) {
                final long ts = base + i * 1_000_000L;
                staticSql.append(" OR ts = ").append(ts);
                dynSql.append(" OR ts = $").append(i + 1);
                bindVariableService.setTimestamp(i, ts);
            }
            staticSql.append(" OR ts = '2024-01-06T00:00:00Z'");
            dynSql.append(" OR ts = $").append(count + 1);
            bindVariableService.setTimestamp(count, MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z"));

            final String expected = """
                    v\tts
                    3\t2024-01-02T00:00:00.000000Z
                    11\t2024-01-06T00:00:00.000000Z
                    """;

            assertQuery(staticSql.toString())
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns(expected);

            assertQuery(dynSql.toString())
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns(expected);
        });
    }

    @Test
    public void testLargeNotInCombinedWithDynamicOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            final int count = 2_000;
            final long base = MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z");
            final StringBuilder sb = new StringBuilder("SELECT v, ts FROM t WHERE ts NOT IN ('2024-01-01T00:00:00Z','2024-01-06T00:00:00Z'");
            for (int i = 0; i < count; i++) {
                sb.append(',').append(base + i * 1_000_000L);
            }
            sb.append(") AND (ts < $1 OR ts > $2)");

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-05T12:00:00.000000Z"));

            assertQuery(sb.toString())
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            2\t2024-01-01T12:00:00.000000Z
                            12\t2024-01-06T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testLargeStaticInOrSingleBindVar() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            final int count = 4_000;
            final long base = MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z");
            final StringBuilder sb = new StringBuilder("SELECT v, ts FROM t WHERE ts IN ('2024-01-03T00:00:00Z'");
            for (int i = 0; i < count; i++) {
                sb.append(',').append(base + i * 1_000_000L);
            }
            sb.append(") OR ts = $1");

            final String sql = sb.toString();
            // Bind var before static list
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            5\t2024-01-03T00:00:00.000000Z
                            """);

            // Bind var overlapping an existing static entry
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            5\t2024-01-03T00:00:00.000000Z
                            """);

            // Bind var after all static entries
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z"));
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            5\t2024-01-03T00:00:00.000000Z
                            11\t2024-01-06T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testLiveViewWithOrIntervals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_base (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO lv_base VALUES
                        ('A', 1, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2, '2024-01-02T00:00:00.000000Z'),
                        ('A', 3, '2024-01-05T00:00:00.000000Z'),
                        ('B', 4, '2024-01-06T00:00:00.000000Z')
                    """);
            drainWalQueue();

            execute("""
                    CREATE LIVE VIEW lv_view FLUSH EVERY 100ms START FROM BEGINNING AS
                    SELECT ts, sym, v, sum(v) OVER w s FROM lv_base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """);
            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                while (refreshJob.run()) {
                    // drain initial refresh
                }
                // Insert additional rows so both disk and in-memory tiers are exercised
                execute("""
                        INSERT INTO lv_base VALUES
                            ('A', 5, '2024-01-07T00:00:00.000000Z'),
                            ('B', 6, '2024-01-08T00:00:00.000000Z')
                        """);
                drainWalQueue();
                while (refreshJob.run()) {
                    // drain incremental refresh
                }
            }

            assertMatchesOracleOn("lv_view", "ts IN '2024-01-01' OR ts IN '2024-01-07'");
            assertMatchesOracleOn("lv_view", "(ts >= '2024-01-01' AND ts <= '2024-01-02') OR (ts >= '2024-01-07' AND sym = 'A')");
        });
    }

    @Test
    public void testMaterializedViewFullAndIncrementalRefreshWithOr() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('A', 10, '2024-01-01T00:10:00.000000Z'),
                        ('A', 20, '2024-01-01T00:20:00.000000Z'),
                        ('B', 30, '2024-01-02T00:10:00.000000Z'),
                        ('A', 40, '2024-01-03T00:10:00.000000Z')
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv_or REFRESH MANUAL AS (
                        SELECT ts, sum(v) AS total
                        FROM base
                        WHERE ts IN '2024-01-01' OR ts IN '2024-01-03'
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            execute("REFRESH MATERIALIZED VIEW mv_or FULL");
            drainWalAndMatViewQueues();

            assertQuery("SELECT ts, total FROM mv_or ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ttotal
                            2024-01-01T00:00:00.000000Z\t30
                            2024-01-03T00:00:00.000000Z\t40
                            """);

            // Insert new rows into both matching and non-matching days, then run INCREMENTAL refresh
            execute("""
                    INSERT INTO base VALUES
                        ('B', 50, '2024-01-02T01:00:00.000000Z'),
                        ('A', 60, '2024-01-03T01:05:00.000000Z'),
                        ('A', 70, '2024-01-04T00:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_or INCREMENTAL");
            drainWalAndMatViewQueues();

            assertQuery("SELECT ts, total FROM mv_or ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ttotal
                            2024-01-01T00:00:00.000000Z\t30
                            2024-01-03T00:00:00.000000Z\t40
                            2024-01-03T01:00:00.000000Z\t60
                            """);
        });
    }

    @Test
    public void testMaxIntervalsAfterMergeAppliesToTickExpansionNotExplicitOr() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 2);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 3);
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // Explicit static OR branches are not capped by max.intervals.after.merge (which bounds tick expansion)
            assertQuery("SELECT v, ts FROM t WHERE ts = '2024-01-01T00:00:00Z' OR ts = '2024-01-02T00:00:00Z' OR ts = '2024-01-03T00:00:00Z' OR ts = '2024-01-04T00:00:00Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            3\t2024-01-02T00:00:00.000000Z
                            5\t2024-01-03T00:00:00.000000Z
                            7\t2024-01-04T00:00:00.000000Z
                            """);

            // Explicit dynamic OR branches are likewise not capped by max.intervals.after.merge
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            bindVariableService.setTimestamp(2, MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
            bindVariableService.setTimestamp(3, MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z"));
            assertQuery("SELECT v, ts FROM t WHERE ts = $1 OR ts = $2 OR ts = $3 OR ts = $4")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            3\t2024-01-02T00:00:00.000000Z
                            5\t2024-01-03T00:00:00.000000Z
                            7\t2024-01-04T00:00:00.000000Z
                            """);

            // Tick expression expansion inside OR still enforces max.intervals.after.merge
            assertException(
                    "SELECT v, ts FROM t WHERE ts IN '2024-01-[01,03,05,07]' OR ts = '2024-01-09T00:00:00Z'",
                    32,
                    "Bracket expansion produces too many intervals (max 3)"
            );
        });
    }

    @Test
    public void testMonotonicInListNumericAndInvalidDateLiterals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        (1, 120_249, 120_249),
                        (2, 2_000_000, 2_000_000),
                        (3, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        (4, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z')
                    """);

            // Unquoted 6-digit epoch literal 120249 must NOT be stripped to "2024" (2024-01-01)
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (120249, 2000000)",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN (120249, 2000000)"
            );
            assertQuery("SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (120249, 2000000)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            1\t1970-01-01T00:00:00.120249Z
                            2\t1970-01-01T00:00:02.000000Z
                            """);
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (120249, 2000000) OR ts = '2024-01-02'",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN (120249, 2000000) OR nts = '2024-01-02'"
            );

            // Date formats accepted by ComparedInstant.ofText match oracle
            for (String validInList : new String[]{
                    "('2024-01-02 00:00:00.000EST', '2024-01-01')",
                    "('24-01-02 00:00:00.000Z', '2024-01-01')"
            }) {
                assertMatchesOracle(
                        "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN " + validInList,
                        "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN " + validInList
                );
                assertMatchesOracle(
                        "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN " + validInList + " OR ts = '2024-01-02'",
                        "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN " + validInList + " OR nts = '2024-01-02'"
                );
            }

            // Invalid date formats rejected by runtime InTimestampTimestampFunctionFactory
            // must also be rejected when the designated timestamp is inside a monotonic wrapper
            final String[] invalidInLists = {
                    "('2024-01-02T00:00:00EST', '2024-01-01')",
                    "('not-a-timestamp', '2024-01-01')",
                    "('2024-13-01T00:00:00Z', '2024-01-01')"
            };
            for (String inList : invalidInLists) {
                assertSameCompileFailure(
                        "SELECT v FROM t WHERE dateadd('s', 0, ts) IN " + inList,
                        "SELECT v FROM t WHERE dateadd('s', 0, nts) IN " + inList
                );
                assertSameCompileFailure(
                        "SELECT v FROM t WHERE dateadd('s', 0, ts) IN " + inList + " OR ts = '2024-01-01'",
                        "SELECT v FROM t WHERE dateadd('s', 0, nts) IN " + inList + " OR nts = '2024-01-01'"
                );
            }
            // LONG_NULL via constant functions (cast(null as timestamp), MIN_VALUE arithmetic) in monotonic IN list
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (cast(null as timestamp), 120249)",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN (cast(null as timestamp), 120249)"
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (cast(null as timestamp), 120249) OR ts = '2024-01-02'",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN (cast(null as timestamp), 120249) OR nts = '2024-01-02'"
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (-9_223_372_036_854_775_807L - 1L, 120249)",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN (-9_223_372_036_854_775_807L - 1L, 120249)"
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, ts) IN (cast(null as timestamp), cast(null as long))",
                    "SELECT v, ts FROM t WHERE dateadd('s', 0, nts) IN (cast(null as timestamp), cast(null as long))"
            );
        });
    }

    @Test
    public void testMonotonicInListSupersetRetainsResidualFilter() throws Exception {
        assertMemoryLeak(() -> {
            // Calendar dateadd ('M'/'y') returns SUPERSET; decoys inside the widened window
            // must be rejected by the retained residual filter while far-outside partitions prune.
            execute("CREATE TABLE t_cal (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH");
            execute("""
                    INSERT INTO t_cal VALUES
                        (1,  '2023-06-01T00:00:00.000000Z', '2023-06-01T00:00:00.000000Z'),
                        (2,  '2024-01-15T00:00:00.000000Z', '2024-01-15T00:00:00.000000Z'),
                        (3,  '2024-01-28T00:00:00.000000Z', '2024-01-28T00:00:00.000000Z'),
                        (4,  '2024-01-29T00:00:00.000000Z', '2024-01-29T00:00:00.000000Z'),
                        (5,  '2024-01-30T00:00:00.000000Z', '2024-01-30T00:00:00.000000Z'),
                        (6,  '2024-01-31T00:00:00.000000Z', '2024-01-31T00:00:00.000000Z'),
                        (7,  '2024-02-01T00:00:00.000000Z', '2024-02-01T00:00:00.000000Z'),
                        (8,  '2024-02-27T00:00:00.000000Z', '2024-02-27T00:00:00.000000Z'),
                        (9,  '2024-02-28T00:00:00.000000Z', '2024-02-28T00:00:00.000000Z'),
                        (10, '2024-02-29T00:00:00.000000Z', '2024-02-29T00:00:00.000000Z'),
                        (11, '2024-03-01T00:00:00.000000Z', '2024-03-01T00:00:00.000000Z'),
                        (12, '2024-03-29T00:00:00.000000Z', '2024-03-29T00:00:00.000000Z'),
                        (13, '2024-03-30T00:00:00.000000Z', '2024-03-30T00:00:00.000000Z'),
                        (14, '2024-03-31T00:00:00.000000Z', '2024-03-31T00:00:00.000000Z'),
                        (15, '2024-04-01T00:00:00.000000Z', '2024-04-01T00:00:00.000000Z'),
                        (16, '2024-06-01T00:00:00.000000Z', '2024-06-01T00:00:00.000000Z'),
                        (17, '2024-12-01T00:00:00.000000Z', '2024-12-01T00:00:00.000000Z')
                    """);

            assertQuery("SELECT v, ts FROM t_cal WHERE dateadd('M', 1, ts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_cal", "filter:")
                    .returns("""
                            v\tts
                            4\t2024-01-29T00:00:00.000000Z
                            5\t2024-01-30T00:00:00.000000Z
                            6\t2024-01-31T00:00:00.000000Z
                            13\t2024-03-30T00:00:00.000000Z
                            14\t2024-03-31T00:00:00.000000Z
                            """);
            assertMatchesOracle(
                    "SELECT v, ts FROM t_cal WHERE dateadd('M', 1, ts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z')",
                    "SELECT v, ts FROM t_cal WHERE dateadd('M', 1, nts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z')"
            );

            assertQuery("SELECT v, ts FROM t_cal WHERE dateadd('y', 1, ts) IN ('2025-02-28T00:00:00.000000Z', '2025-06-01T00:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_cal", "filter:")
                    .returns("""
                            v\tts
                            9\t2024-02-28T00:00:00.000000Z
                            10\t2024-02-29T00:00:00.000000Z
                            16\t2024-06-01T00:00:00.000000Z
                            """);
            assertMatchesOracle(
                    "SELECT v, ts FROM t_cal WHERE dateadd('y', 1, ts) IN ('2025-02-28T00:00:00.000000Z', '2025-06-01T00:00:00.000000Z')",
                    "SELECT v, ts FROM t_cal WHERE dateadd('y', 1, nts) IN ('2025-02-28T00:00:00.000000Z', '2025-06-01T00:00:00.000000Z')"
            );

            // NULL literal and constant function element inside a SUPERSET monotonic IN list
            assertQuery("SELECT v, ts FROM t_cal WHERE dateadd('M', 1, ts) IN (NULL, dateadd('M', 0, '2024-02-29T00:00:00.000000Z'::timestamp), '2024-04-30T00:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_cal", "filter:")
                    .returns("""
                            v\tts
                            4\t2024-01-29T00:00:00.000000Z
                            5\t2024-01-30T00:00:00.000000Z
                            6\t2024-01-31T00:00:00.000000Z
                            13\t2024-03-30T00:00:00.000000Z
                            14\t2024-03-31T00:00:00.000000Z
                            """);

            // SUPERSET monotonic IN inside OR and combined with outer AND
            assertQuery("SELECT v, ts FROM t_cal WHERE dateadd('M', 1, ts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z') OR ts = '2024-12-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_cal", "filter:")
                    .returns("""
                            v\tts
                            4\t2024-01-29T00:00:00.000000Z
                            5\t2024-01-30T00:00:00.000000Z
                            6\t2024-01-31T00:00:00.000000Z
                            13\t2024-03-30T00:00:00.000000Z
                            14\t2024-03-31T00:00:00.000000Z
                            17\t2024-12-01T00:00:00.000000Z
                            """);
            assertMatchesOracle(
                    "SELECT v, ts FROM t_cal WHERE dateadd('M', 1, ts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z') OR ts = '2024-12-01T00:00:00.000000Z'",
                    "SELECT v, ts FROM t_cal WHERE dateadd('M', 1, nts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z') OR nts = '2024-12-01T00:00:00.000000Z'"
            );
            assertQuery("SELECT v, ts FROM t_cal WHERE ts >= '2024-01-30T00:00:00.000000Z' AND dateadd('M', 1, ts) IN ('2024-02-29T00:00:00.000000Z', '2024-04-30T00:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_cal", "filter:")
                    .returns("""
                            v\tts
                            5\t2024-01-30T00:00:00.000000Z
                            6\t2024-01-31T00:00:00.000000Z
                            13\t2024-03-30T00:00:00.000000Z
                            14\t2024-03-31T00:00:00.000000Z
                            """);

            // Named timezone IN mixing an EXACT item (away from DST) and a SUPERSET item (on DST
            // fall-back) in both list orders, plus timestamp_floor_utc (always SUPERSET).
            execute("CREATE TABLE t_tz (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_tz VALUES
                        (1,  '2024-01-15T16:00:00.000000Z', '2024-01-15T16:00:00.000000Z'),
                        (2,  '2024-01-15T17:00:00.000000Z', '2024-01-15T17:00:00.000000Z'),
                        (3,  '2024-01-15T17:30:00.000000Z', '2024-01-15T17:30:00.000000Z'),
                        (4,  '2024-01-15T18:00:00.000000Z', '2024-01-15T18:00:00.000000Z'),
                        (5,  '2024-01-16T17:00:00.000000Z', '2024-01-16T17:00:00.000000Z'),
                        (6,  '2024-06-01T12:00:00.000000Z', '2024-06-01T12:00:00.000000Z'),
                        (7,  '2024-11-03T04:30:00.000000Z', '2024-11-03T04:30:00.000000Z'),
                        (8,  '2024-11-03T05:30:00.000000Z', '2024-11-03T05:30:00.000000Z'),
                        (9,  '2024-11-03T06:30:00.000000Z', '2024-11-03T06:30:00.000000Z'),
                        (10, '2024-11-03T07:30:00.000000Z', '2024-11-03T07:30:00.000000Z')
                    """);

            final String expectedDstRows = """
                    v\tts
                    2\t2024-01-15T17:00:00.000000Z
                    8\t2024-11-03T05:30:00.000000Z
                    9\t2024-11-03T06:30:00.000000Z
                    """;
            // EXACT item first, SUPERSET (DST boundary) item second
            assertQuery("SELECT v, ts FROM t_tz WHERE to_timezone(ts, 'America/New_York') IN ('2024-01-15T12:00:00.000000Z', '2024-11-03T01:30:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_tz", "filter:")
                    .returns(expectedDstRows);
            // SUPERSET item first, EXACT item second (later EXACT item must not clear allExact=false)
            assertQuery("SELECT v, ts FROM t_tz WHERE to_timezone(ts, 'America/New_York') IN ('2024-11-03T01:30:00.000000Z', '2024-01-15T12:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_tz", "filter:")
                    .returns(expectedDstRows);
            assertMatchesOracle(
                    "SELECT v, ts FROM t_tz WHERE to_timezone(ts, 'America/New_York') IN ('2024-11-03T01:30:00.000000Z', '2024-01-15T12:00:00.000000Z')",
                    "SELECT v, ts FROM t_tz WHERE to_timezone(nts, 'America/New_York') IN ('2024-11-03T01:30:00.000000Z', '2024-01-15T12:00:00.000000Z')"
            );
            // Contrast: when every item is away from DST, inversion is EXACT and the filter collapses
            assertQuery("SELECT v, ts FROM t_tz WHERE to_timezone(ts, 'America/New_York') IN ('2024-01-15T12:00:00.000000Z', '2024-01-16T12:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_tz")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            v\tts
                            2\t2024-01-15T17:00:00.000000Z
                            5\t2024-01-16T17:00:00.000000Z
                            """);

            assertQuery("SELECT v, ts FROM t_tz WHERE timestamp_floor_utc('1h', ts, null, '00:00', 'America/New_York') IN ('2024-01-15T17:00:00.000000Z', '2024-11-03T05:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_tz", "filter:")
                    .returns("""
                            v\tts
                            2\t2024-01-15T17:00:00.000000Z
                            3\t2024-01-15T17:30:00.000000Z
                            8\t2024-11-03T05:30:00.000000Z
                            """);
            assertMatchesOracle(
                    "SELECT v, ts FROM t_tz WHERE timestamp_floor_utc('1h', ts, null, '00:00', 'America/New_York') IN ('2024-01-15T17:00:00.000000Z', '2024-11-03T05:00:00.000000Z')",
                    "SELECT v, ts FROM t_tz WHERE timestamp_floor_utc('1h', nts, null, '00:00', 'America/New_York') IN ('2024-01-15T17:00:00.000000Z', '2024-11-03T05:00:00.000000Z')"
            );

            // Narrowing TIMESTAMP_NS -> TIMESTAMP cast returns SUPERSET (+/-1us widening);
            // adjacent +/-1us decoys must be rejected by the retained residual filter.
            execute("CREATE TABLE t_ns (v INT, ts TIMESTAMP_NS, nts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_ns VALUES
                        (1, '2023-12-31T23:59:59.999999000Z', '2023-12-31T23:59:59.999999000Z'),
                        (2, '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000000000Z'),
                        (3, '2024-01-01T00:00:00.000000500Z', '2024-01-01T00:00:00.000000500Z'),
                        (4, '2024-01-01T00:00:00.000001000Z', '2024-01-01T00:00:00.000001000Z'),
                        (5, '2024-01-01T00:00:00.999999000Z', '2024-01-01T00:00:00.999999000Z'),
                        (6, '2024-01-01T00:00:01.000000000Z', '2024-01-01T00:00:01.000000000Z'),
                        (7, '2024-01-01T00:00:01.000000999Z', '2024-01-01T00:00:01.000000999Z'),
                        (8, '2024-01-01T00:00:01.000001000Z', '2024-01-01T00:00:01.000001000Z'),
                        (9, '2024-01-05T00:00:00.000000000Z', '2024-01-05T00:00:00.000000000Z')
                    """);

            assertQuery("SELECT v, ts FROM t_ns WHERE ts::timestamp IN ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:01.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns", "filter:")
                    .returns("""
                            v\tts
                            2\t2024-01-01T00:00:00.000000000Z
                            3\t2024-01-01T00:00:00.000000500Z
                            6\t2024-01-01T00:00:01.000000000Z
                            7\t2024-01-01T00:00:01.000000999Z
                            """);
            assertMatchesOracle(
                    "SELECT v, ts FROM t_ns WHERE ts::timestamp IN ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:01.000000Z')",
                    "SELECT v, ts FROM t_ns WHERE nts::timestamp IN ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:01.000000Z')"
            );
        });
    }

    @Test
    public void testMonotonicWrappersInsideOrAndMonotonicMultiIn() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // Exact monotonic wrappers inside OR
            assertQuery("SELECT v, ts FROM t WHERE date_trunc('day', ts) = '2024-01-01' OR date_trunc('day', ts) = '2024-01-05'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T12:00:00.000000Z
                            9\t2024-01-05T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            """);

            assertMatchesOracleOn("t", "to_timezone(ts, '+02:00') >= '2024-01-05T12:00:00Z' OR to_timezone(ts, '+02:00') < '2024-01-01T14:00:00Z'");
            assertMatchesOracleOn("t", "to_utc(ts, '+02:00') IN '2024-01-01' OR to_utc(ts, '+02:00') IN '2024-01-05'");
            assertMatchesOracleOn("t", "to_timezone(ts, 'America/New_York') IN '2024-01-01' OR to_timezone(ts, 'America/New_York') IN '2024-01-05'");
            assertMatchesOracleOn("t", "dateadd('h', 3, ts) IN '2024-01-01' OR dateadd('M', 1, ts) IN '2024-02-05'");
            assertMatchesOracleOn("t", "(ts + 3_600_000_000L) < '2024-01-02' OR (ts - 3_600_000_000L) > '2024-01-05'");
            assertMatchesOracleOn("t", "timestamp_floor('d', ts) = '2024-01-02' OR timestamp_ceil('d', ts) = '2024-01-06'");
            assertMatchesOracleOn("t", "year(ts) = 2023 OR ts IN '2024-01-06'");
            assertMatchesOracleOn("t", "ts::timestamp_ns < '2024-01-02T00:00:00.000000000Z' OR ts::timestamp_ns >= '2024-01-06T00:00:00.000000000Z'");

            // Multi-interval static tick string on monotonic IN
            assertQuery("SELECT v, ts FROM t WHERE to_timezone(ts, '+02:00') IN '2024-01-01;1d;2d;3'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T12:00:00.000000Z
                            5\t2024-01-03T00:00:00.000000Z
                            6\t2024-01-03T12:00:00.000000Z
                            9\t2024-01-05T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            """);

            // Multi-value constant list on monotonic IN
            assertQuery("SELECT v, ts FROM t WHERE date_trunc('day', ts) IN ('2024-01-01', '2024-01-05')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T12:00:00.000000Z
                            9\t2024-01-05T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            """);

            assertMatchesOracleOn("t", "year(ts) IN (2023, 2024)");
            assertMatchesOracleOn("t", "to_timezone(ts, '+02:00') IN ('2024-01-01T02:00:00.000000Z', '2024-01-05T02:00:00.000000Z')");

            // Date-variable tick string on wrapped monotonic function MUST decline (#8640)
            // so cached plan does not freeze $today at compile time!
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            try (RecordCursorFactory factory = select("SELECT v, ts FROM t WHERE to_timezone(ts, '+02:00') IN '$today'")) {
                assertCursorCount(factory, 2);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
                assertCursorCount(factory, 2);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-20T00:00:00.000000Z"));
                assertCursorCount(factory, 0);
            }

            // Negated monotonic predicates stay residual (never unsoundly inverted)
            assertQuery("SELECT v, ts FROM t WHERE to_timezone(ts, '+02:00') != '2024-01-01T02:00:00.000000Z' OR ts IN '2024-01-05'")
                    .noLeakCheck()
                    .assertsPlanContaining("Frame forward scan on: t");
            assertMatchesOracleOn("t", "to_timezone(ts, '+02:00') != '2024-01-01T02:00:00.000000Z' OR ts IN '2024-01-05'");
        });
    }

    @Test
    public void testNegatedRuntimeBoundsAndRuntimeIntervalsInsideOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");

            final long t0 = MicrosFormatUtils.parseTimestamp("2023-12-31T00:00:00.000000Z");
            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t4 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            final long t6 = MicrosFormatUtils.parseTimestamp("2024-01-06T12:00:00.000000Z");
            final long tNull = Numbers.LONG_NULL;

            // 1. ts != $1 OR ts > $2 across many reused bind combinations (including NULLs and Long.MAX_VALUE)
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t3);
            bindVariableService.setTimestamp(1, t4);
            assertQuery("SELECT v, ts FROM t WHERE ts != $1 OR ts > $2")
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts != $1 OR ts > $2",
                    "SELECT v, ts FROM t WHERE nts != $1 OR nts > $2",
                    new long[][]{
                            {t3, t4},
                            {t4, t2},
                            {t3, t3},
                            {t1, t6},
                            {tNull, t3},
                            {t3, tNull},
                            {tNull, tNull},
                            {t3, Long.MAX_VALUE},
                            {Long.MAX_VALUE, tNull},
                            {t0, t0}
                    }
            );

            // 2. (ts != $1 OR ts != $2) AND ts <= $3
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t2);
            bindVariableService.setTimestamp(2, t4);
            assertQuery("SELECT v, ts FROM t WHERE (ts != $1 OR ts != $2) AND ts <= $3")
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE (ts != $1 OR ts != $2) AND ts <= $3",
                    "SELECT v, ts FROM t WHERE (nts != $1 OR nts != $2) AND nts <= $3",
                    new long[][]{
                            {t2, t2, t4},
                            {t2, t3, t4},
                            {t5, t5, t3},
                            {tNull, t2, t4},
                            {t2, tNull, t4},
                            {tNull, tNull, t4},
                            {t2, t2, tNull},
                            {tNull, tNull, tNull},
                            {t1, t1, t1}
                    }
            );

            // 3. NOT BETWEEN $1 AND $2 inside OR (normal, reversed $1 > $2, equal, NULLs)
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t4);
            bindVariableService.setTimestamp(2, t3);
            assertQuery("SELECT v, ts FROM t WHERE ts NOT BETWEEN $1 AND $2 OR ts = $3")
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts NOT BETWEEN $1 AND $2 OR ts = $3",
                    "SELECT v, ts FROM t WHERE nts NOT BETWEEN $1 AND $2 OR nts = $3",
                    new long[][]{
                            {t2, t4, t3},
                            {t4, t2, t3},
                            {t3, t3, t3},
                            {t1, t6, tNull},
                            {tNull, t4, t2},
                            {t2, tNull, t2},
                            {tNull, tNull, tNull},
                            {tNull, tNull, t5}
                    }
            );

            // 4. Semi-dynamic NOT BETWEEN + mixed non-timestamp branch + != inside nested AND/OR
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t5);
            assertQuery("SELECT v, ts FROM t WHERE (ts NOT BETWEEN $1 AND '2024-01-04T00:00:00.000000Z' AND v > 2) OR ts != $2")
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE (ts NOT BETWEEN $1 AND '2024-01-04T00:00:00.000000Z' AND v > 2) OR ts != $2",
                    "SELECT v, ts FROM t WHERE (nts NOT BETWEEN $1 AND '2024-01-04T00:00:00.000000Z' AND v > 2) OR nts != $2",
                    new long[][]{
                            {t2, t5},
                            {t6, t2},
                            {tNull, t5},
                            {t2, tNull},
                            {tNull, tNull}
                    }
            );

            // 5. Single-arg NOT IN ($1) with TIMESTAMP bind variable inside OR
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t3);
            bindVariableService.setTimestamp(1, t3);
            assertQuery("SELECT v, ts FROM t WHERE ts NOT IN ($1) OR ts = $2")
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts NOT IN ($1) OR ts = $2",
                    "SELECT v, ts FROM t WHERE nts NOT IN ($1) OR nts = $2",
                    new long[][]{{t3, t3}, {t3, t4}, {tNull, t2}, {t3, tNull}, {tNull, tNull}}
            );

            // 6. != and NOT BETWEEN with now() inside OR across changing current time
            final String notEqNowSql = "SELECT v, ts FROM t WHERE ts != now() OR ts > $1";
            final String notEqNowOracle = "SELECT v, ts FROM t WHERE nts != now() OR nts > $1";
            final String notBetweenNowSql = "SELECT v, ts FROM t WHERE ts NOT BETWEEN now() AND $1 OR ts = $2";
            final String notBetweenNowOracle = "SELECT v, ts FROM t WHERE nts NOT BETWEEN now() AND $1 OR nts = $2";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t4);
            bindVariableService.setTimestamp(1, t3);
            setCurrentMicros(t2);
            assertQuery(notEqNowSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            assertQuery(notBetweenNowSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            try (
                    RecordCursorFactory f1 = select(notEqNowSql);
                    RecordCursorFactory o1 = select(notEqNowOracle);
                    RecordCursorFactory f2 = select(notBetweenNowSql);
                    RecordCursorFactory o2 = select(notBetweenNowOracle)
            ) {
                assertOracleHasNoIntervalScan(o1, notEqNowOracle);
                assertOracleHasNoIntervalScan(o2, notBetweenNowOracle);
                final long[] nows = {t1, t3, t5};
                final long[][] binds = {{t4, t3}, {t2, t3}, {tNull, t3}, {t4, tNull}, {tNull, tNull}};
                for (long nowTs : nows) {
                    setCurrentMicros(nowTs);
                    for (long[] pair : binds) {
                        bindVariableService.setTimestamp(0, pair[0]);
                        bindVariableService.setTimestamp(1, pair[1]);
                        assertCompiledFactoriesEqual(o1, f1);
                        assertCompiledFactoriesEqual(o2, f2);
                    }
                }
            }

            // 7. IN and NOT IN with runtime STRING interval bind variable inside OR (IntervalExpr lines 388-408)
            final String inStrSql = "SELECT v, ts FROM t WHERE ts IN $1 OR ts = $2";
            final String inStrOracle = "SELECT v, ts FROM t WHERE nts IN $1 OR nts = $2";
            final String notInStrSql = "SELECT v, ts FROM t WHERE ts NOT IN $1 OR ts = $2";
            final String notInStrOracle = "SELECT v, ts FROM t WHERE nts NOT IN $1 OR nts = $2";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-02");
            bindVariableService.setTimestamp(1, t5);
            assertQuery(inStrSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            assertQuery(notInStrSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            try (
                    RecordCursorFactory fIn = select(inStrSql);
                    RecordCursorFactory oIn = select(inStrOracle);
                    RecordCursorFactory fNotIn = select(notInStrSql);
                    RecordCursorFactory oNotIn = select(notInStrOracle)
            ) {
                assertOracleHasNoIntervalScan(oIn, inStrOracle);
                assertOracleHasNoIntervalScan(oNotIn, notInStrOracle);
                final String[] strIntervals = {"2024-01-02", "2024-01-01;2d", "2024-01-01#Tue", "2024-01-06#workday", null};
                final long[] rhsValues = {t5, t2, tNull};
                for (String s : strIntervals) {
                    for (long rhs : rhsValues) {
                        bindVariableService.setStr(0, s);
                        bindVariableService.setTimestamp(1, rhs);
                        assertCompiledFactoriesEqual(oIn, fIn);
                        assertCompiledFactoriesEqual(oNotIn, fNotIn);
                    }
                }
                // Invalid interval string in IntervalSearch.parseIntervals throws Invalid date consistently
                bindVariableService.setStr(0, "not-a-date");
                for (long rhs : new long[]{t5, tNull}) {
                    bindVariableService.setTimestamp(1, rhs);
                    for (RecordCursorFactory factory : new RecordCursorFactory[]{fIn, oIn, fNotIn, oNotIn}) {
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("Expected SqlException for invalid interval string");
                        } catch (SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date");
                        }
                    }
                }
            }

            // 8. IN and NOT IN with runtime INTERVAL function inside OR (IntervalExpr lines 390-396)
            final String inIvSql = "SELECT v, ts FROM t WHERE ts IN interval($1, $2) OR ts = $3";
            final String inIvOracle = "SELECT v, ts FROM t WHERE nts IN interval($1, $2) OR nts = $3";
            final String notInIvSql = "SELECT v, ts FROM t WHERE ts NOT IN interval($1, $2) OR ts = $3";
            final String notInIvOracle = "SELECT v, ts FROM t WHERE nts NOT IN interval($1, $2) OR nts = $3";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t4);
            bindVariableService.setTimestamp(2, t6);
            assertQuery(inIvSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            assertQuery(notInIvSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            assertFactoryMatchesNonDesignatedOracle(
                    inIvSql,
                    inIvOracle,
                    new long[][]{{t2, t4, t6}, {t3, t3, tNull}, {tNull, tNull, t1}, {tNull, tNull, tNull}}
            );
            assertFactoryMatchesNonDesignatedOracle(
                    notInIvSql,
                    notInIvOracle,
                    new long[][]{{t2, t4, t6}, {t3, t3, t3}, {t1, t6, tNull}, {tNull, tNull, t1}, {tNull, tNull, tNull}}
            );

            // 9. CompiledTickExpression IN / NOT IN ('$today') inside OR across changing current time
            setCurrentMicros(t2);
            final String notInTodaySql = "SELECT v, ts FROM t WHERE ts NOT IN '$today' OR ts = '2024-01-02T00:00:00.000000Z'";
            final String notInTodayOracle = "SELECT v, ts FROM t WHERE nts NOT IN '$today' OR nts = '2024-01-02T00:00:00.000000Z'";
            assertQuery(notInTodaySql).noLeakCheck().assertsPlanContaining("Interval forward scan on: t");
            try (
                    RecordCursorFactory f = select(notInTodaySql);
                    RecordCursorFactory o = select(notInTodayOracle)
            ) {
                assertOracleHasNoIntervalScan(o, notInTodayOracle);
                for (long nowTs : new long[]{t1, t2, t5}) {
                    setCurrentMicros(nowTs);
                    assertCompiledFactoriesEqual(o, f);
                }
            }
        });
    }

    @Test
    public void testNullLiteralConsistencyInsideOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // Comparisons with NULL inside OR are empty (exact) -> other branch still prunes!
            assertQuery("SELECT v, ts FROM t WHERE ts = NULL OR ts IN '2024-01-02'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            4\t2024-01-02T12:00:00.000000Z
                            """);

            assertMatchesOracleOn("t", "ts < NULL OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts <= NULL OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts > NULL OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts >= NULL OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts BETWEEN NULL AND '2024-01-05' OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts BETWEEN '2024-01-01' AND NULL OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts IN (NULL) OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts IN ('2024-01-02T00:00:00.000000Z', NULL) OR ts IN '2024-01-05'");
            assertMatchesOracleOn("t", "to_timezone(ts, '+02:00') = NULL OR ts IN '2024-01-02'");

            // != NULL, NOT BETWEEN NULL (and cast(NULL as timestamp)), NOT IN (..., NULL) match all non-null timestamps -> decline safely
            assertMatchesOracleOn("t", "ts != NULL OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts NOT BETWEEN NULL AND '2024-01-05' OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts NOT BETWEEN cast(NULL as timestamp) AND '2024-01-05' OR ts IN '2024-01-02'");
            assertMatchesOracleOn("t", "ts NOT IN ('2024-01-02T00:00:00.000000Z', NULL) OR ts IN '2024-01-05'");
        });
    }

    @Test
    public void testNotBetweenNullAndDynamicOrSubqueryInsideOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE one_row (ts TIMESTAMP)");
            execute("INSERT INTO one_row VALUES ('2024-01-03T00:00:00.000000Z')");
            execute("CREATE TABLE two_rows (ts TIMESTAMP)");
            execute("INSERT INTO two_rows VALUES ('2024-01-02T00:00:00.000000Z'), ('2024-01-04T00:00:00.000000Z')");

            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");

            // NOT BETWEEN with constant NULL and a runtime bind variable inside OR must decline as
            // unconstrained (Frame forward scan + residual filter) and match the non-designated oracle.
            final String[] bindTemplates = {
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN NULL AND $1 OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN $1 AND NULL OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN NULL::TIMESTAMP AND $1 OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN $1 AND NULL::TIMESTAMP OR %s = '2024-01-02T00:00:00.000000Z'"
            };
            for (String template : bindTemplates) {
                final String sql = template.replace("%s", "ts");
                final String oracle = template.replace("%s", "nts");
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t3);
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Frame forward scan on: t", "filter:");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Interval forward scan");
                assertFactoryMatchesNonDesignatedOracle(sql, oracle, new long[][]{{t3}, {Numbers.LONG_NULL}});
            }

            // Single-row scalar subquery paired with constant NULL inside NOT BETWEEN ... OR
            final String[] oneRowTemplates = {
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN NULL AND (SELECT ts FROM one_row) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN (SELECT ts FROM one_row) AND NULL OR %s = '2024-01-02T00:00:00.000000Z'"
            };
            for (String template : oneRowTemplates) {
                final String sql = template.replace("%s", "ts");
                final String oracle = template.replace("%s", "nts");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Frame forward scan on: t", "filter:");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Interval forward scan");
                assertMatchesOracle(sql, oracle);
            }

            // Multi-row scalar subquery paired with constant NULL inside NOT BETWEEN ... OR must
            // still execute and report the multi-row error (never silently dropped as an exact tautology).
            final String[] multiRowTemplates = {
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN NULL AND (SELECT ts FROM two_rows) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN (SELECT ts FROM two_rows) AND NULL OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT BETWEEN NULL::TIMESTAMP AND (SELECT ts FROM two_rows) OR %s = '2024-01-02T00:00:00.000000Z'"
            };
            for (String template : multiRowTemplates) {
                final String sql = template.replace("%s", "ts");
                final String oracle = template.replace("%s", "nts");
                assertExceptionNoLeakCheck(oracle, oracle.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
                assertExceptionNoLeakCheck(sql, sql.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
            }
        });
    }

    @Test
    public void testNotInNullAndSingleTypedConstantInsideOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");

            // Single-element NOT IN (NULL) inside OR declines as unconstrained (Frame forward scan +
            // residual filter) rather than producing a [LONG_NULL+1, MAX] interval scan.
            final String[] notInNullTemplates = {
                    "SELECT v, ts FROM t WHERE %s NOT IN (NULL) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT IN (NULL::TIMESTAMP) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE %s NOT IN (NULL::LONG) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "SELECT v, ts FROM t WHERE (%s NOT IN (NULL) AND sym = 'A') OR %s = '2024-01-02T00:00:00.000000Z'"
            };
            for (String template : notInNullTemplates) {
                final String sql = template.replace("%s", "ts");
                final String oracle = template.replace("%s", "nts");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Frame forward scan on: t", "filter:");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Interval forward scan");
                assertMatchesOracle(sql, oracle);
            }

            // Single non-NULL typed constant NOT IN inside OR still extracts cleanly.
            final String notInPointSql = "SELECT v, ts FROM t WHERE ts NOT IN ('2024-01-02T00:00:00.000000Z'::TIMESTAMP) OR ts = '2024-01-05T00:00:00.000000Z'";
            final String notInPointOracle = "SELECT v, ts FROM t WHERE nts NOT IN ('2024-01-02T00:00:00.000000Z'::TIMESTAMP) OR nts = '2024-01-05T00:00:00.000000Z'";
            assertQuery(notInPointSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(notInPointSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertMatchesOracle(notInPointSql, notInPointOracle);

            // Complementary point restores the full domain -> Frame forward scan with no filter.
            final String notInFullDomainSql = "SELECT v, ts FROM t WHERE ts NOT IN ('2024-01-02T00:00:00.000000Z'::TIMESTAMP) OR ts = '2024-01-02T00:00:00.000000Z'";
            final String notInFullDomainOracle = "SELECT v, ts FROM t WHERE nts NOT IN ('2024-01-02T00:00:00.000000Z'::TIMESTAMP) OR nts = '2024-01-02T00:00:00.000000Z'";
            assertQuery(notInFullDomainSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Frame forward scan on: t");
            assertQuery(notInFullDomainSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Interval forward scan", "Filter", "filter:");
            assertMatchesOracle(notInFullDomainSql, notInFullDomainOracle);
        });
    }

    @Test
    public void testOrWithNonTimestampFunctionBoundsMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        v INT,
                        d DOUBLE,
                        f FLOAT,
                        s SHORT,
                        b BYTE,
                        flag BOOLEAN,
                        dec DECIMAL(10, 2),
                        ts TIMESTAMP,
                        nts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                        (1, 0.0, 0.0f, 0, 0, true, 0.00m, 0, 0),
                        (2, 500.0, 50.0f, 10, 5, false, 100.00m, 1000, 1000),
                        (3, 1000.0, 100.0f, 20, 10, true, 200.00m, '2020-01-01T00:00:00.000000Z', '2020-01-01T00:00:00.000000Z'),
                        (4, 2000.0, 200.0f, 30, 15, false, 300.00m, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z')
                    """);

            final String[] validPredicates = {
                    "ts = d * 2 OR ts = '2020-01-01'",
                    "ts > d * 1000 OR ts < '2000-01-01'",
                    "(ts > d * 1000 AND v > 0) OR ts < '2000-01-01'",
                    "ts < d * 1000 OR ts = '2020-01-01'",
                    "ts <= 1.5 OR ts = '2020-01-01'",
                    "ts < 1.5 OR ts = '2020-01-01'",
                    "ts < dateadd('h', 1, ts) OR ts = '2020-01-01'",
                    "ts != d * 2 OR ts = '2020-01-01'",
                    "ts != 1.5 OR ts = '2020-01-01'",
                    "ts = 2.0 * 1000.0 OR ts = '2020-01-01'",
                    "ts = 1.5 OR ts = '2020-01-01'",
                    "ts > 1.5 OR ts < '2000-01-01'",
                    "ts > f * 100.0f OR ts = '2020-01-01'",
                    "ts = cast(s as short) OR ts = '2020-01-01'",
                    "ts > cast(b as byte) OR ts = '2020-01-01'",
                    "ts BETWEEN 0 AND v + 1000 OR ts = '2020-01-01'",
                    "dateadd('s', 1, ts) > d * 1000 OR ts = '2020-01-01'",
                    "dateadd('s', 1, ts) > 1.5 OR ts = '2024-01-01'"
            };
            for (String pred : validPredicates) {
                final String oraclePred = pred.replace("ts", "nts");
                assertMatchesOracle(
                        "SELECT v, ts FROM t WHERE " + pred,
                        "SELECT v, ts FROM t WHERE " + oraclePred
                );
            }

            // Non-castable DOUBLE bind variable inside OR declines cleanly and matches oracle
            bindVariableService.clear();
            bindVariableService.setDouble(0, 1000.0);
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE ts = $1 OR ts = '2020-01-01'",
                    "SELECT v, ts FROM t WHERE nts = $1 OR nts = '2020-01-01'"
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE ts < $1 OR ts = '2020-01-01'",
                    "SELECT v, ts FROM t WHERE nts < $1 OR nts = '2020-01-01'"
            );

            // Types/operators rejected by FunctionParser (BOOLEAN, DECIMAL, BETWEEN/IN with DOUBLE/SHORT/BYTE)
            // and invalid quoted timestamp literals must produce the exact same compile error as nts.
            final String[] invalidPredicates = {
                    "ts = (v > 0) OR ts = '2020-01-01'",
                    "ts = true OR ts = '2020-01-01'",
                    "ts = cast(dec as decimal(10, 2)) OR ts = '2020-01-01'",
                    "ts = 1.5m OR ts = '2020-01-01'",
                    "ts IN (1.5) OR ts = '2024-01-01'",
                    "ts NOT IN (1.5) OR ts = '2024-01-01'",
                    "ts IN (d * 2) OR ts = '2024-01-01'",
                    "ts IN (1.5, '2024-01-01') OR ts = '2024-01-02'",
                    "ts NOT IN (1.5, '2024-01-01') OR ts = '2024-01-02'",
                    "ts BETWEEN 0 AND cast(s as short) OR ts = '2020-01-01'",
                    "ts BETWEEN 0 AND cast(b as byte) OR ts = '2020-01-01'",
                    "ts BETWEEN 0 AND d + 1000 OR ts = '2020-01-01'",
                    "ts BETWEEN 0 AND 1.5 OR ts = '2020-01-01'",
                    "ts = 'not-a-date'::varchar OR ts = '2020-01-01'"
            };
            for (String pred : invalidPredicates) {
                final String oraclePred = pred.replace("ts", "nts");
                assertSameCompileFailure(
                        "SELECT v, ts FROM t WHERE " + pred,
                        "SELECT v, ts FROM t WHERE " + oraclePred
                );
            }

            // Invalid quoted literal still throws at compile time (same message as top-level ts = 'not-a-date')
            assertException(
                    "SELECT v, ts FROM t WHERE ts = 'not-a-date' OR ts = '2020-01-01'",
                    31,
                    "invalid timestamp"
            );
        });
    }

    @Test
    public void testOrWithTautologyBranchExactAndInexact() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE bounds (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO bounds VALUES ('2024-01-03T00:00:00.000000Z')");

            final String tautologyBranch = "((ts < '2024-01-03' OR ts >= '2024-01-02') AND (ts < '2024-01-04' OR ts >= '2024-01-01'))";

            // 1. Tautology branch before exact branch drops the whole OR without adding [MIN, MAX]
            final String exactAfterTautology = "SELECT v, ts FROM t WHERE " + tautologyBranch + " OR ts = '2024-01-05T00:00:00.000000Z'";
            assertMatchesOracleOn("t", tautologyBranch + " OR ts = '2024-01-05T00:00:00.000000Z'");
            assertQuery(exactAfterTautology)
                    .noLeakCheck()
                    .assertsPlanContaining("Frame forward scan on: t");
            assertQuery(exactAfterTautology)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Interval forward scan", "Filter", "filter:");

            // 2. Tautology branch before dynamic bind and scalar subquery exact branches frees branch state cleanly
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE " + tautologyBranch + " OR ts = $1",
                    "SELECT v, ts FROM t WHERE ((nts < '2024-01-03' OR nts >= '2024-01-02') AND (nts < '2024-01-04' OR nts >= '2024-01-01')) OR nts = $1"
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE " + tautologyBranch + " OR ts = (SELECT max(ts) FROM bounds)",
                    "SELECT v, ts FROM t WHERE ((nts < '2024-01-03' OR nts >= '2024-01-02') AND (nts < '2024-01-04' OR nts >= '2024-01-01')) OR nts = (SELECT max(ts) FROM bounds)"
            );

            // 3. Tautology branch before superset branch keeps residual for non-timestamp validation
            assertMatchesOracleOn("t", tautologyBranch + " OR (ts = '2024-01-05T00:00:00.000000Z' AND sym = 'A')");
            assertSameCompileFailure(
                    "SELECT v, ts FROM t WHERE " + tautologyBranch + " OR (ts = '2024-01-05T00:00:00.000000Z' AND no_such_col = 1)",
                    "SELECT v, ts FROM t WHERE " + tautologyBranch.replace("ts", "nts") + " OR (nts = '2024-01-05T00:00:00.000000Z' AND no_such_col = 1)"
            );

            // 4. Exact and superset branches before tautology branch
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE ts = $1 OR " + tautologyBranch,
                    "SELECT v, ts FROM t WHERE nts = $1 OR ((nts < '2024-01-03' OR nts >= '2024-01-02') AND (nts < '2024-01-04' OR nts >= '2024-01-01'))"
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE (ts = $1 AND sym = 'A') OR " + tautologyBranch,
                    "SELECT v, ts FROM t WHERE (nts = $1 AND sym = 'A') OR ((nts < '2024-01-03' OR nts >= '2024-01-02') AND (nts < '2024-01-04' OR nts >= '2024-01-01'))"
            );
            assertSameCompileFailure(
                    "SELECT v, ts FROM t WHERE (ts = '2024-01-05T00:00:00.000000Z' AND no_such_col = 1) OR " + tautologyBranch,
                    "SELECT v, ts FROM t WHERE (nts = '2024-01-05T00:00:00.000000Z' AND no_such_col = 1) OR " + tautologyBranch.replace("ts", "nts")
            );
        });
    }

    @Test
    public void testRuntimeMonotonicPrecedingDynamicOr() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            createStandardTable("t_ns", "DAY", "TIMESTAMP_NS");
            execute("CREATE TABLE sub (x TIMESTAMP)");
            execute("INSERT INTO sub VALUES ('2024-01-02T01:00:00.000000Z'), ('2024-01-04T01:00:00.000000Z')");

            final long jan1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long jan2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long jan3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long jan4 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");
            final long jan5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            final long jan6 = MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z");

            // 1. LHS runtime monotonic (<=, <, >=, >, =) preceding RHS dynamic OR:
            //    WhereClauseParser extracts the RHS OR first (entering tree mode with intervalExpr != null)
            //    and calls RuntimeIntervalModelBuilder.intersectMonotonicTimestamp() in tree mode; at
            //    execution time RuntimeIntervalModel.calculateIntervals() invokes
            //    TimestampMonotonicInverter.cursorClosed() on loBound/hiBound.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan2);
            bindVariableService.setTimestamp(1, jan5);
            bindVariableService.setTimestamp(2, jan3);
            final String leBeforeOr = "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) <= $3 AND (ts = $1 OR ts = $2)";
            final String leAfterOr = "SELECT v, ts FROM t WHERE (ts = $1 OR ts = $2) AND dateadd('h', 1, ts) <= $3";
            assertQuery(leBeforeOr)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            """);
            assertQuery(leAfterOr)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            """);

            // Re-execute compiled factory across bind combinations (both match, one pruned, NULL OR, NULL bound)
            assertFactoryMatchesNonDesignatedOracle(
                    leBeforeOr,
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) <= $3 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {jan2, jan5, jan3},
                            {jan2, jan5, jan6},
                            {jan2, jan5, jan1},
                            {Numbers.LONG_NULL, jan5, jan6},
                            {Numbers.LONG_NULL, Numbers.LONG_NULL, jan6},
                            {jan2, jan5, Numbers.LONG_NULL}
                    }
            );

            // Strict <, >=, >, =, and strict > Long.MAX_VALUE
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) < $3 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) < $3 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {jan2, jan5, MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z")},
                            {jan2, jan5, MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000001Z")},
                            {jan2, jan5, Numbers.LONG_NULL}
                    }
            );
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) >= $3 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) >= $3 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {jan2, jan5, MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z")},
                            {jan2, jan5, MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000001Z")},
                            {jan2, jan5, Numbers.LONG_NULL}
                    }
            );
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) > $3 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) > $3 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {jan2, jan5, jan3},
                            {jan2, jan5, Long.MAX_VALUE},
                            {jan2, jan5, Numbers.LONG_NULL}
                    }
            );
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) = $3 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) = $3 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {jan2, jan5, MicrosFormatUtils.parseTimestamp("2024-01-05T01:00:00.000000Z")},
                            {jan2, jan5, jan3},
                            {jan2, jan5, Numbers.LONG_NULL}
                    }
            );

            // 2. Runtime monotonic BETWEEN (distinct loBound and hiBound, normal and reversed, plus NULLs)
            //    preceding dynamic OR, asserting pruned intervals as well as oracle equality.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan1);
            bindVariableService.setTimestamp(1, jan4);
            bindVariableService.setTimestamp(2, jan5);
            bindVariableService.setTimestamp(3, jan3);
            final String betweenBeforeOr = "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) BETWEEN $3 AND $4 AND (ts = $1 OR ts = $2)";
            assertQuery(betweenBeforeOr)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-04T00:00:00.000000Z\",\"2024-01-04T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            7\t2024-01-04T00:00:00.000000Z
                            """);
            assertFactoryMatchesNonDesignatedOracle(
                    betweenBeforeOr,
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) BETWEEN $3 AND $4 AND (nts = $1 OR nts = $2)",
                    new long[][]{
                            {jan1, jan4, jan3, jan5},
                            {jan1, jan4, jan5, jan3},
                            {jan1, jan4, jan1, jan6},
                            {jan1, jan4, Numbers.LONG_NULL, jan5},
                            {jan1, jan4, jan3, Numbers.LONG_NULL},
                            {Numbers.LONG_NULL, Numbers.LONG_NULL, jan1, jan6}
                    }
            );

            // 3. Chained monotonic filters + static range preceding dynamic OR (AndExpr in tree mode)
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan1);
            bindVariableService.setTimestamp(1, jan4);
            bindVariableService.setTimestamp(2, jan3);
            bindVariableService.setTimestamp(3, jan5);
            assertQuery("SELECT v, ts FROM t WHERE dateadd('h', 1, ts) >= $3 AND dateadd('h', 1, ts) <= $4 AND ts >= '2024-01-01' AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-04T00:00:00.000000Z\",\"2024-01-04T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            7\t2024-01-04T00:00:00.000000Z
                            """);

            // 4. Runtime now() monotonic filter preceding dynamic OR
            setCurrentMicros(jan3);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan2);
            bindVariableService.setTimestamp(1, jan5);
            assertQuery("SELECT v, ts FROM t WHERE dateadd('h', 1, ts) <= now() AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            """);
            assertMatchesOracleOn("t", "dateadd('h', 1, ts) <= now() AND (ts = $1 OR ts = $2)");

            // 5. SUPERSET (month dateadd), NONE wrap-guard fallback, timezone, integer output (year), and TIMESTAMP_NS
            final long nov1 = MicrosFormatUtils.parseTimestamp("2023-11-01T00:00:00.000000Z");
            final long mar1 = MicrosFormatUtils.parseTimestamp("2024-03-01T00:00:00.000000Z");
            final long feb3 = MicrosFormatUtils.parseTimestamp("2024-02-03T00:00:00.000000Z");
            final long feb4 = MicrosFormatUtils.parseTimestamp("2024-02-04T00:00:00.000000Z");
            final long dec3 = MicrosFormatUtils.parseTimestamp("2023-12-03T00:00:00.000000Z");

            // Positive calendar shift with lower bound returns SUPERSET (widened lower bound 2023-12-03):
            // prunes nov1, keeps jan2 in the widened interval for the residual filter to reject, and returns jan5.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, nov1);
            bindVariableService.setTimestamp(1, jan2);
            bindVariableService.setTimestamp(2, jan5);
            bindVariableService.setTimestamp(3, feb3);
            final String monthGeBeforeOr = "SELECT v, ts FROM t WHERE dateadd('M', 1, ts) >= $4 AND (ts = $1 OR ts = $2 OR ts = $3)";
            assertQuery(monthGeBeforeOr)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "filter: dateadd('M',1,ts)>=$3::timestamp",
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\"),(\"2024-01-05T00:00:00.000000Z\",\"2024-01-05T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            9\t2024-01-05T00:00:00.000000Z
                            """);
            assertMatchesOracleOn("t", "dateadd('M', 1, ts) >= $4 AND (ts = $1 OR ts = $2 OR ts = $3)");

            // Negative calendar shift with upper bound returns SUPERSET (widened upper bound 2024-02-03):
            // prunes mar1, keeps jan5 in the widened interval for the residual filter to reject, and returns jan2.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan2);
            bindVariableService.setTimestamp(1, jan5);
            bindVariableService.setTimestamp(2, mar1);
            bindVariableService.setTimestamp(3, dec3);
            assertQuery("SELECT v, ts FROM t WHERE dateadd('M', -1, ts) <= $4 AND (ts = $1 OR ts = $2 OR ts = $3)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "filter: $3::timestamp>=dateadd('M',-1,ts)",
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\"),(\"2024-01-05T00:00:00.000000Z\",\"2024-01-05T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            """);
            assertMatchesOracleOn("t", "dateadd('M', -1, ts) <= $4 AND (ts = $1 OR ts = $2 OR ts = $3)");

            // Bounded calendar BETWEEN returns SUPERSET widening both ends ([2023-12-03, 2024-02-04]):
            // prunes both nov1 and mar1, keeping only jan4.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, nov1);
            bindVariableService.setTimestamp(1, jan4);
            bindVariableService.setTimestamp(2, mar1);
            bindVariableService.setTimestamp(3, feb3);
            bindVariableService.setTimestamp(4, feb4);
            final String monthBetweenBeforeOr = "SELECT v, ts FROM t WHERE dateadd('M', 1, ts) BETWEEN $4 AND $5 AND (ts = $1 OR ts = $2 OR ts = $3)";
            assertQuery(monthBetweenBeforeOr)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "filter: dateadd('M',1,ts) between $3::timestamp and $4::timestamp",
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-04T00:00:00.000000Z\",\"2024-01-04T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            7\t2024-01-04T00:00:00.000000Z
                            """);
            assertFactoryMatchesNonDesignatedOracle(
                    monthBetweenBeforeOr,
                    "SELECT v, ts FROM t WHERE dateadd('M', 1, nts) BETWEEN $4 AND $5 AND (nts = $1 OR nts = $2 OR nts = $3)",
                    new long[][]{
                            {nov1, jan4, mar1, feb3, feb4},
                            {nov1, jan4, mar1, feb4, feb3},
                            {nov1, jan2, jan4, feb3, feb4},
                            {nov1, jan4, mar1, Numbers.LONG_NULL, feb4},
                            {nov1, jan4, mar1, feb3, Numbers.LONG_NULL}
                    }
            );

            // Open-lower positive calendar shift hits calendarShiftWrapsIntoRange -> NONE fallback:
            // keeps both OR intervals and relies on the residual filter.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan2);
            bindVariableService.setTimestamp(1, jan5);
            bindVariableService.setTimestamp(2, feb3);
            assertQuery("SELECT v, ts FROM t WHERE dateadd('M', 1, ts) <= $3 AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "filter: $2::timestamp>=dateadd('M',1,ts)",
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\"),(\"2024-01-05T00:00:00.000000Z\",\"2024-01-05T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            """);
            assertMatchesOracleOn("t", "dateadd('M', 1, ts) <= $3 AND (ts = $1 OR ts = $2)");

            bindVariableService.setTimestamp(2, MicrosFormatUtils.parseTimestamp("2024-01-03T02:00:00.000000Z"));
            assertQuery("SELECT v, ts FROM t WHERE to_timezone(ts, '+02:00') <= $3 AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            """);
            assertMatchesOracleOn("t", "to_timezone(ts, '+02:00') <= $3 AND (ts = $1 OR ts = $2)");

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan2);
            bindVariableService.setTimestamp(1, jan5);
            bindVariableService.setInt(2, 2024);
            assertQuery("SELECT v, ts FROM t WHERE year(ts) <= $3 AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T00:00:00.000000Z\"),(\"2024-01-05T00:00:00.000000Z\",\"2024-01-05T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000Z
                            9\t2024-01-05T00:00:00.000000Z
                            """);
            assertMatchesOracleOn("t", "year(ts) <= $3 AND (ts = $1 OR ts = $2)");
            bindVariableService.setInt(2, 2023);
            assertQuery("SELECT v, ts FROM t WHERE year(ts) <= $3 AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: []"
                    )
                    .returns("""
                            v\tts
                            """);
            assertMatchesOracleOn("t", "year(ts) <= $3 AND (ts = $1 OR ts = $2)");

            // On uncapped TIMESTAMP_NS, an open-lower forward shift (dateadd('h', 1, ts) <= $3) can
            // wrap near Long.MAX_VALUE, so inversion falls back to full-domain (NONE) and keeps both
            // OR intervals while the residual filters accurately; a bounded BETWEEN inverts and prunes.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan2);
            bindVariableService.setTimestamp(1, jan5);
            bindVariableService.setTimestamp(2, jan3);
            assertQuery("SELECT v, ts FROM t_ns WHERE dateadd('h', 1, ts) <= $3 AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t_ns",
                            "intervals: [(\"2024-01-02T00:00:00.000000000Z\",\"2024-01-02T00:00:00.000000000Z\"),(\"2024-01-05T00:00:00.000000000Z\",\"2024-01-05T00:00:00.000000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000000Z
                            """);
            bindVariableService.setTimestamp(2, jan1);
            bindVariableService.setTimestamp(3, jan3);
            assertQuery("SELECT v, ts FROM t_ns WHERE dateadd('h', 1, ts) BETWEEN $3 AND $4 AND (ts = $1 OR ts = $2)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t_ns",
                            "intervals: [(\"2024-01-02T00:00:00.000000000Z\",\"2024-01-02T00:00:00.000000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:00:00.000000000Z
                            """);

            // 6. Shared scalar subquery bounds in tree-mode (hiBound only, loBound only, BETWEEN)
            //    and flat-mode short-circuiting, plus factory reuse across sub mutations and NULL ORs.
            final String[] subqueryMonotonicQueries = {
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) <= (SELECT max(x) FROM sub) AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) >= (SELECT min(x) FROM sub) AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) BETWEEN (SELECT min(x) FROM sub) AND (SELECT max(x) FROM sub) AND (ts = $1 OR ts = $2)"
            };
            final String[] subqueryOracleQueries = {
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) <= (SELECT max(x) FROM sub) AND (nts = $1 OR nts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) >= (SELECT min(x) FROM sub) AND (nts = $1 OR nts = $2)",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) BETWEEN (SELECT min(x) FROM sub) AND (SELECT max(x) FROM sub) AND (nts = $1 OR nts = $2)"
            };
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan1);
            bindVariableService.setTimestamp(1, jan4);
            assertQuery(subqueryMonotonicQueries[2])
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-04T00:00:00.000000Z\",\"2024-01-04T00:00:00.000000Z\")]"
                    )
                    .returns("""
                            v\tts
                            7\t2024-01-04T00:00:00.000000Z
                            """);

            for (int q = 0; q < subqueryMonotonicQueries.length; q++) {
                // Bind NULL OR values before select() so neither compile-time JIT probing nor a
                // prior run pre-publishes the shared ScalarTimestampBoundHolder; the very first
                // open must short-circuit AndExpr and still publish the monotonic leaf's holder(s).
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                bindVariableService.setTimestamp(1, Numbers.LONG_NULL);
                try (
                        RecordCursorFactory actual = select(subqueryMonotonicQueries[q]);
                        RecordCursorFactory oracle = select(subqueryOracleQueries[q])
                ) {
                    assertOracleHasNoIntervalScan(oracle, subqueryOracleQueries[q]);
                    // First open with both OR binds NULL -> AndExpr short-circuits
                    assertCompiledFactoriesEqual(oracle, actual);

                    // Non-NULL execution on the same compiled factory
                    bindVariableService.setTimestamp(0, jan1);
                    bindVariableService.setTimestamp(1, jan5);
                    assertCompiledFactoriesEqual(oracle, actual);

                    // Mutate sub and re-execute with active binds to confirm no stale holder or leaked cursor
                    execute("TRUNCATE TABLE sub");
                    execute("INSERT INTO sub VALUES ('2024-01-03T01:00:00.000000Z'), ('2024-01-05T01:00:00.000000Z')");
                    bindVariableService.setTimestamp(0, jan2);
                    bindVariableService.setTimestamp(1, jan5);
                    assertCompiledFactoriesEqual(oracle, actual);

                    // Return to NULL OR binds on the reused factory
                    bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                    bindVariableService.setTimestamp(1, Numbers.LONG_NULL);
                    assertCompiledFactoriesEqual(oracle, actual);

                    // Restore sub for next query
                    execute("TRUNCATE TABLE sub");
                    execute("INSERT INTO sub VALUES ('2024-01-02T01:00:00.000000Z'), ('2024-01-04T01:00:00.000000Z')");
                }
            }

            // Flat-mode early-empty short-circuit with monotonic inverter shared subquery bounds
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, ts) BETWEEN (SELECT min(x) FROM sub) AND (SELECT max(x) FROM sub) AND ts = $1",
                    "SELECT v, ts FROM t WHERE dateadd('h', 1, nts) BETWEEN (SELECT min(x) FROM sub) AND (SELECT max(x) FROM sub) AND nts = $1",
                    new long[][]{
                            {Numbers.LONG_NULL},
                            {jan1},
                            {jan3},
                            {jan5}
                    }
            );
        });
    }

    @Test
    public void testScalarSubqueriesSharingRollbackDriftAndJoinCopy() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");
            execute("CREATE TABLE b (ts TIMESTAMP)");
            execute("INSERT INTO b VALUES ('2024-01-05T00:00:00.000000Z')");
            execute("CREATE TABLE empty_b (ts TIMESTAMP)");
            execute("CREATE TABLE non_ts_b (s STRING)");
            execute("INSERT INTO non_ts_b VALUES ('hello')");

            // 1. Stable scalar subquery in pruning-only mixed OR: shared ScalarTimestampBoundHolder
            // ensures single evaluation even under simulated concurrent commit drift!
            final String driftMixedSql = """
                    SELECT v, ts FROM t
                    WHERE (ts >= (SELECT test_timestamp_drift(max(ts)) FROM b) AND sym = 'A')
                       OR (ts IN '2024-01-01' AND sym = 'B')
                    """;
            final String driftOracleSql = """
                    SELECT v, ts FROM t
                    WHERE ((ts >= '2024-01-05T00:00:00.000000Z' AND sym = 'A')
                       OR (ts IN '2024-01-01' AND sym = 'B'))
                       OR %s
                    """.formatted(FULL_SCAN_ORACLE_DISJUNCT);
            assertQuery(driftMixedSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");

            // Verify exact result matches frozen first-evaluation full-scan oracle AND opens subquery exactly once
            try (
                    RecordCursorFactory oracle = select(driftOracleSql);
                    RecordCursorFactory factory = select(driftMixedSql)
            ) {
                assertOracleHasNoIntervalScan(oracle, driftOracleSql);
                TestTimestampDriftFactory.OPENS.set(0);
                assertCompiledFactoriesEqual(oracle, factory);
                Assert.assertEquals("subquery must be opened exactly once per execution", 1, TestTimestampDriftFactory.OPENS.get());
            }

            // 2. Non-deterministic scalar subquery (rnd_timestamp) in pruning-only OR safely prunes via shared bound
            assertQuery("""
                    SELECT v, ts FROM t
                    WHERE (ts >= (SELECT rnd_timestamp(to_timestamp('2024-01-01', 'yyyy-MM-dd'), to_timestamp('2024-01-06', 'yyyy-MM-dd'), 0) FROM long_sequence(1)) AND sym = 'A')
                       OR (ts IN '2024-01-01' AND sym = 'B')
                    """)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");

            // 3. Empty scalar subquery in exact OR is empty-set identity under union
            assertQuery("SELECT v, ts FROM t WHERE ts = (SELECT ts FROM empty_b) OR ts IN '2024-01-05'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            9\t2024-01-05T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            """);

            // 4. Rollback on failed OR clears attached ScalarTimestampBoundHolder so residual runs cleanly
            assertQuery("""
                    SELECT v, ts FROM t
                    WHERE (ts >= (SELECT max(ts) FROM b) AND sym = 'A')
                       OR (ts = ts + v)
                    """)
                    .noLeakCheck()
                    .assertsPlanContaining("Frame forward scan on: t");
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE (ts >= (SELECT max(ts) FROM b) AND sym = 'A') OR (ts = ts + v)",
                    "SELECT v, ts FROM t WHERE ((ts >= (SELECT max(ts) FROM b) AND sym = 'A') OR (ts = ts + v)) OR " + FULL_SCAN_ORACLE_DISJUNCT
            );

            // 5. Empty branch after shared subquery inside AND branch rolls back holder cleanly
            assertMatchesOracle(
                    "SELECT v, ts FROM t WHERE (ts >= (SELECT max(ts) FROM b) AND ts > '2024-01-09' AND ts < '2024-01-08' AND sym = 'A') OR (ts IN '2024-01-01' AND sym = 'B')",
                    "SELECT v, ts FROM t WHERE ((ts >= (SELECT max(ts) FROM b) AND ts > '2024-01-09' AND ts < '2024-01-08' AND sym = 'A') OR (ts IN '2024-01-01' AND sym = 'B')) OR " + FULL_SCAN_ORACLE_DISJUNCT
            );

            // 6. Copied join filter (isScanFilterCopy): scalar subquery inside OR in join filter stays safe
            execute("CREATE TABLE j_rhs (sym SYMBOL, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO j_rhs VALUES ('A', 100, '2024-01-01T00:00:00.000000Z'), ('A', 200, '2024-01-05T00:00:00.000000Z')");
            assertMatchesOracle(
                    """
                            SELECT l.v, r.k
                            FROM t l
                            JOIN j_rhs r ON l.sym = r.sym AND l.ts = r.ts
                            WHERE l.ts = (SELECT max(ts) FROM b) OR l.ts IN '2024-01-01'
                            """,
                    """
                            SELECT l.v, r.k
                            FROM t l
                            JOIN j_rhs r ON l.sym = r.sym AND l.ts = r.ts
                            WHERE (l.ts = (SELECT max(ts) FROM b) OR l.ts IN '2024-01-01') OR %s
                            """.formatted(FULL_SCAN_ORACLE_DISJUNCT)
            );

            // 7. Deep nested speculative subqueries (> MAX_SPECULATIVE_SCALAR_BOUND_DEPTH = 4) stay bounded and exact
            final String deepSub = """
                    SELECT v, ts FROM t WHERE ts >= (
                        SELECT max(ts) FROM t WHERE ts >= (
                            SELECT max(ts) FROM t WHERE ts >= (
                                SELECT max(ts) FROM t WHERE ts >= (
                                    SELECT max(ts) FROM t WHERE ts >= (
                                        SELECT max(ts) FROM b
                                    ) OR ts IN '2024-01-06'
                                ) OR ts IN '2024-01-06'
                            ) OR ts IN '2024-01-06'
                        ) OR ts IN '2024-01-06'
                    ) OR ts IN '2024-01-01'
                    """;
            assertMatchesOracle(
                    deepSub,
                    "SELECT v, ts FROM t WHERE (ts IN '2024-01-01' OR ts = '2024-01-06T12:00:00.000000Z') OR " + FULL_SCAN_ORACLE_DISJUNCT
            );
        });
    }

    @Test
    public void testSelfComparisonsAndNegationsInsideOrAndTopLevel() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");

            // 1. Contradictory self-comparisons inside OR collapse that branch to empty so the
            //    surviving branch extracts an exact interval scan with no residual filter.
            final String[] emptyBranchPredicates = {
                    "%s < %s OR %s = '2024-01-02T00:00:00.000000Z'",
                    "%s > %s OR %s = '2024-01-02T00:00:00.000000Z'",
                    "NOT (%s <= %s) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "NOT (%s >= %s) OR %s = '2024-01-02T00:00:00.000000Z'"
            };
            for (String template : emptyBranchPredicates) {
                final String sql = "SELECT v, ts FROM t WHERE " + template.replace("%s", "ts");
                final String oracle = "SELECT v, ts FROM t WHERE " + template.replace("%s", "nts");
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                3\t2024-01-02T00:00:00.000000Z
                                """);
                assertMatchesOracle(sql, oracle);
            }

            // All-contradictory self-comparison OR collapses to Empty table
            final String[] allEmptyPredicates = {
                    "%s < %s OR %s > %s",
                    "NOT (%s <= %s) OR NOT (%s >= %s)"
            };
            for (String template : allEmptyPredicates) {
                final String sql = "SELECT v, ts FROM t WHERE " + template.replace("%s", "ts");
                final String oracle = "SELECT v, ts FROM t WHERE " + template.replace("%s", "nts");
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("Empty table\n")
                        .returns("v\tts\n");
                assertMatchesOracle(sql, oracle);
            }

            // 2. Tautological self-comparisons inside OR collapse the OR to an unfiltered Frame forward scan.
            final String[] tautologyBranchPredicates = {
                    "%s <= %s OR %s = '2024-01-02T00:00:00.000000Z'",
                    "%s >= %s OR %s = '2024-01-02T00:00:00.000000Z'",
                    "NOT (%s < %s) OR %s = '2024-01-02T00:00:00.000000Z'",
                    "NOT (%s > %s) OR %s = '2024-01-02T00:00:00.000000Z'"
            };
            for (String template : tautologyBranchPredicates) {
                final String sql = "SELECT v, ts FROM t WHERE " + template.replace("%s", "ts");
                final String oracle = "SELECT v, ts FROM t WHERE " + template.replace("%s", "nts");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Frame forward scan on: t");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Interval forward scan", "Filter", "filter:");
                assertMatchesOracle(sql, oracle);
            }

            // 3. Self-comparisons inside AND inside OR (both conjunct orders)
            final String[] andInOrPredicates = {
                    "(NOT (%s < %s) AND %s = '2024-01-02T00:00:00.000000Z') OR %s = '2024-01-05T00:00:00.000000Z'",
                    "(%s = '2024-01-02T00:00:00.000000Z' AND %s <= %s) OR %s = '2024-01-05T00:00:00.000000Z'",
                    "(%s = '2024-01-02T00:00:00.000000Z' AND NOT (%s <= %s)) OR %s = '2024-01-05T00:00:00.000000Z'"
            };
            for (String template : andInOrPredicates) {
                final String sql = "SELECT v, ts FROM t WHERE " + template.replace("%s", "ts");
                final String oracle = "SELECT v, ts FROM t WHERE " + template.replace("%s", "nts");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("Interval forward scan on: t");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Filter", "filter:");
                assertMatchesOracle(sql, oracle);
            }

            // 4. Top-level self-comparisons (not inside OR) stay consistent with the full-scan oracle.
            final String[] topLevelFalsePredicates = {
                    "ts < ts",
                    "ts > ts",
                    "NOT (ts <= ts)",
                    "NOT (ts >= ts)"
            };
            for (String pred : topLevelFalsePredicates) {
                assertMatchesOracleOn("t", pred);
                assertQuery("SELECT v, ts FROM t WHERE " + pred)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("v\tts\n");
            }
            final String[] topLevelTruePredicates = {
                    "ts <= ts",
                    "ts >= ts",
                    "NOT (ts < ts)",
                    "NOT (ts > ts)"
            };
            for (String pred : topLevelTruePredicates) {
                assertMatchesOracleOn("t", pred);
                assertMatchesOracle(
                        "SELECT v, ts FROM t WHERE " + pred,
                        "SELECT v, ts FROM t WHERE " + pred.replace("ts", "nts")
                );
            }
        });
    }

    @Test
    public void testSharedScalarBoundSurvivesCollapseAndExplainAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE sub (x TIMESTAMP)");
            execute("INSERT INTO sub VALUES ('2024-01-03T00:00:00.000000Z')");

            // 1. Contradictory static range with kept OR sharing a scalar-subquery bound: all conjunct permutations, EXPLAIN, and cached reuse
            final String[] collapsedQueries = {
                    """
                    SELECT v FROM t
                    WHERE ts >= '2024-01-05'
                      AND (ts <= (SELECT x FROM sub) OR (v > 9 AND ts = (SELECT x FROM sub)))
                      AND ts < '2024-01-02'
                    """,
                    """
                    SELECT v FROM t
                    WHERE ts < '2024-01-02'
                      AND (ts <= (SELECT x FROM sub) OR (v > 9 AND ts = (SELECT x FROM sub)))
                      AND ts >= '2024-01-05'
                    """,
                    """
                    SELECT v FROM t
                    WHERE (ts <= (SELECT x FROM sub) OR (v > 9 AND ts = (SELECT x FROM sub)))
                      AND ts >= '2024-01-05'
                      AND ts < '2024-01-02'
                    """,
                    // 2. Two kept ORs where the second OR yields BRANCH_EMPTY_INEXACT (intersectEmptyIntervalsOnly)
                    """
                    SELECT v FROM t
                    WHERE (ts <= (SELECT x FROM sub) OR (v > 9 AND ts = (SELECT x FROM sub)))
                      AND ((ts >= '2024-01-05' AND ts < '2024-01-02' AND v > 0)
                           OR (ts >= '2024-01-06' AND ts < '2024-01-01' AND v < 0))
                    """,
                    """
                    SELECT v FROM t
                    WHERE ((ts >= '2024-01-05' AND ts < '2024-01-02' AND v > 0)
                           OR (ts >= '2024-01-06' AND ts < '2024-01-01' AND v < 0))
                      AND (ts <= (SELECT x FROM sub) OR (v > 9 AND ts = (SELECT x FROM sub)))
                    """,
                    // 3. Kept OR with shared bound followed by a non-exact OR whose union is disjoint from an outer range
                    """
                    SELECT v FROM t
                    WHERE ts >= '2024-01-05'
                      AND (ts <= (SELECT x FROM sub) OR (v > 9 AND ts = (SELECT x FROM sub)))
                      AND ((ts < '2024-01-02' AND v > 0) OR (ts < '2024-01-03' AND v < 0))
                    """,
                    // 4. Top-level monotonic predicate with shared scalar subquery bound + contradictory static range
                    """
                    SELECT v FROM t
                    WHERE ts >= '2024-01-05'
                      AND dateadd('h', 1, ts) >= (SELECT x FROM sub)
                      AND ts < '2024-01-02'
                    """,
                    """
                    SELECT v FROM t
                    WHERE dateadd('h', 1, ts) >= (SELECT x FROM sub)
                      AND ts >= '2024-01-05'
                      AND ts < '2024-01-02'
                    """,
                    // 5. and_offset with already-empty model and inner shared scalar subquery bound
                    """
                    SELECT shifted, v FROM (SELECT dateadd('h', 1, ts) AS shifted, v FROM t)
                    WHERE shifted >= '2024-01-05'
                      AND shifted < '2024-01-02'
                      AND (shifted <= (SELECT x FROM sub) OR (v > 9 AND shifted = (SELECT x FROM sub)))
                    """
            };

            for (int q = 0; q < collapsedQueries.length; q++) {
                final String sql = collapsedQueries[q];
                final boolean hasShifted = sql.contains("SELECT shifted, v");
                final String expectedHeader = hasShifted ? "shifted\tv\n" : "v\n";
                if (hasShifted) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("shifted")
                            .withPlanContaining("Empty table")
                            .returns(expectedHeader);
                } else if (q == 7) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withPlanContaining("Empty table")
                            .returns(expectedHeader);
                } else if (q == 6) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withPlanContaining("Interval forward scan on: t", "scalar_subquery_bound")
                            .returns(expectedHeader);
                } else {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withPlanContaining("Interval forward scan on: t", "Frame forward scan on: sub")
                            .withPlanNotContaining("scalar_subquery_bound")
                            .returns(expectedHeader);
                }
                // Re-execute the same compiled factory twice (including after mutating sub)
                try (RecordCursorFactory factory = select(sql)) {
                    assertCursorCount(factory, 0);
                    execute("TRUNCATE TABLE sub");
                    execute("INSERT INTO sub VALUES ('2024-01-04T00:00:00.000000Z')");
                    assertCursorCount(factory, 0);
                }
            }

            // 6. Full-domain OR collapse with a shared scalar subquery bound: execution, EXPLAIN, and reuse
            final String fullDomainOrSql = """
                    SELECT v, ts FROM t
                    WHERE (ts <= (SELECT x FROM sub) AND v > 9)
                       OR ts >= '1970-01-01'
                       OR ts < '1970-01-01'
                    """;
            final String fullDomainOrOracle = """
                    SELECT v, ts FROM t
                    WHERE (nts <= (SELECT x FROM sub) AND v > 9)
                       OR nts >= '1970-01-01'
                       OR nts < '1970-01-01'
                    """;
            assertMatchesOracle(fullDomainOrSql, fullDomainOrOracle);
            assertQuery(fullDomainOrSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Frame forward scan on: t");
            try (
                    RecordCursorFactory actual = select(fullDomainOrSql);
                    RecordCursorFactory oracle = select(fullDomainOrOracle)
            ) {
                assertOracleHasNoIntervalScan(oracle, fullDomainOrOracle);
                assertCompiledFactoriesEqual(oracle, actual);
                execute("TRUNCATE TABLE sub");
                execute("INSERT INTO sub VALUES ('2024-01-06T00:00:00.000000Z')");
                assertCompiledFactoriesEqual(oracle, actual);
            }

            // Full-domain OR collapse combined with an outer timestamp constraint
            final String fullDomainOuterSql = """
                    SELECT v, ts FROM t
                    WHERE ((ts <= (SELECT x FROM sub) AND v > 9)
                           OR ts >= '1970-01-01'
                           OR ts < '1970-01-01')
                      AND ts >= '2024-01-04'
                    """;
            final String fullDomainOuterOracle = """
                    SELECT v, ts FROM t
                    WHERE ((nts <= (SELECT x FROM sub) AND v > 9)
                           OR nts >= '1970-01-01'
                           OR nts < '1970-01-01')
                      AND nts >= '2024-01-04'
                    """;
            assertMatchesOracle(fullDomainOuterSql, fullDomainOuterOracle);
            assertQuery(fullDomainOuterSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");

            // 7. Scalar subquery inside OR whose own WHERE contains an OR and an indexed SYMBOL filter
            execute("CREATE TABLE idx_sub (sym SYMBOL CAPACITY 16 INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO idx_sub VALUES
                        ('X', '2024-01-02T00:00:00.000000Z'),
                        ('Y', '2024-01-03T00:00:00.000000Z'),
                        ('X', '2024-01-04T00:00:00.000000Z'),
                        ('Y', '2024-01-05T00:00:00.000000Z')
                    """);
            final String nestedSubSql = """
                    SELECT v, ts FROM t
                    WHERE (ts >= (SELECT max(ts) FROM idx_sub WHERE sym = 'X' AND (ts IN '2024-01-02' OR ts IN '2024-01-04')) AND sym = 'A')
                       OR (ts IN '2024-01-01' AND sym = 'B')
                    """;
            final String nestedSubOracle = """
                    SELECT v, ts FROM t
                    WHERE (nts >= (SELECT max(ts) FROM idx_sub WHERE (sym = 'X' AND (ts IN '2024-01-02' OR ts IN '2024-01-04')) OR %s) AND sym = 'A')
                       OR (nts IN '2024-01-01' AND sym = 'B')
                    """.formatted(FULL_SCAN_ORACLE_DISJUNCT);
            assertMatchesOracle(nestedSubSql, nestedSubOracle);
            assertQuery(nestedSubSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");

            // 8. Short-circuiting AndExpr over nested AndExpr carrying a shared scalar-subquery bound
            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final String shortCircuitNestedAndSql = """
                    SELECT v, ts FROM t
                    WHERE ts >= $1
                      AND ((ts <= (SELECT max(x) FROM sub) AND ts >= $2)
                           OR (v > 9 AND ts = (SELECT max(x) FROM sub)))
                    """;
            final String shortCircuitNestedAndOracle = """
                    SELECT v, ts FROM t
                    WHERE nts >= $1
                      AND ((nts <= (SELECT max(x) FROM sub) AND nts >= $2)
                           OR (v > 9 AND nts = (SELECT max(x) FROM sub)))
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
            bindVariableService.setTimestamp(1, t2);
            assertQuery(shortCircuitNestedAndSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");
            assertFactoryMatchesNonDesignatedOracle(
                    shortCircuitNestedAndSql,
                    shortCircuitNestedAndOracle,
                    new long[][]{{Numbers.LONG_NULL, t2}, {t1, t2}, {Numbers.LONG_NULL, Numbers.LONG_NULL}, {t2, t1}}
            );

            // 9. BETWEEN with scalar subquery bounds inside kept OR (both endpoints shared, plus declined second endpoint)
            final String betweenSubOrSql = """
                    SELECT v, ts FROM t
                    WHERE (ts BETWEEN (SELECT min(x) FROM sub) AND (SELECT max(x) FROM sub) AND sym = 'A')
                       OR (ts IN '2024-01-01' AND sym = 'B')
                    """;
            final String betweenSubOrOracle = """
                    SELECT v, ts FROM t
                    WHERE (nts BETWEEN (SELECT min(x) FROM sub) AND (SELECT max(x) FROM sub) AND sym = 'A')
                       OR (nts IN '2024-01-01' AND sym = 'B')
                    """;
            assertMatchesOracle(betweenSubOrSql, betweenSubOrOracle);
            assertQuery(betweenSubOrSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t", "scalar_subquery_bound");

            final String betweenDeclinedSecondSql = """
                    SELECT v, ts FROM t
                    WHERE (ts BETWEEN (SELECT min(x) FROM sub) AND ts + 1 AND sym = 'A')
                       OR (ts IN '2024-01-01' AND sym = 'B')
                    """;
            final String betweenDeclinedSecondOracle = """
                    SELECT v, ts FROM t
                    WHERE (nts BETWEEN (SELECT min(x) FROM sub) AND nts + 1 AND sym = 'A')
                       OR (nts IN '2024-01-01' AND sym = 'B')
                    """;
            assertMatchesOracle(betweenDeclinedSecondSql, betweenDeclinedSecondOracle);
        });
    }

    @Test
    public void testSplitCompositeAndParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Composite partition (O3 merge-append enabled)
            execute("CREATE TABLE comp_t (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO comp_t SELECT CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END, x::INT, to_timestamp('2024-01-01T00:00:00Z', 'yyyy-MM-ddTHH:mm:ssZ') + x * 60_000_000L FROM long_sequence(10)");
            execute("INSERT INTO comp_t SELECT CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END, (100 + x)::INT, to_timestamp('2024-01-02T00:00:00Z', 'yyyy-MM-ddTHH:mm:ssZ') + x * 60_000_000L FROM long_sequence(600)");
            execute("INSERT INTO comp_t VALUES ('A', 301, '2024-01-05T00:00:00.000000Z')");
            drainWalQueue();
            execute("INSERT INTO comp_t SELECT 'A', (9000 + x)::INT, to_timestamp('2024-01-02T05:00:00Z', 'yyyy-MM-ddTHH:mm:ssZ') + x * 1_000_000L FROM long_sequence(50)");
            drainWalQueue();
            assertMatchesOracleOn("comp_t", "ts IN '2024-01-01' OR (ts >= '2024-01-02T04:55:00Z' AND ts <= '2024-01-02T05:10:00Z') OR ts IN '2024-01-05'");
            assertMatchesOracle(
                    "SELECT v, ts FROM comp_t WHERE ts IN '2024-01-02' OR ts IN '2024-01-05' ORDER BY ts DESC",
                    "SELECT v, ts FROM comp_t WHERE (ts IN '2024-01-02' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " ORDER BY ts DESC"
            );

            // 2. Split partitions + Parquet partitions
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            node1.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
            execute("CREATE TABLE stor_t (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO stor_t SELECT CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END, x::INT, to_timestamp('2024-01-01T00:00:00Z', 'yyyy-MM-ddTHH:mm:ssZ') + x * 60_000_000L FROM long_sequence(10)");
            execute("INSERT INTO stor_t SELECT CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END, (100 + x)::INT, to_timestamp('2024-01-02T00:00:00Z', 'yyyy-MM-ddTHH:mm:ssZ') + x * 60_000_000L FROM long_sequence(600)");
            execute("INSERT INTO stor_t VALUES ('A', 301, '2024-01-05T00:00:00.000000Z'), ('B', 302, '2024-01-06T12:00:00.000000Z')");
            drainWalQueue();
            // O3 insert into day 2 near the tail (prefix > 2 * (suffix + o3)) forces a real partition split
            execute("INSERT INTO stor_t SELECT 'A', (9000 + x)::INT, to_timestamp('2024-01-02T09:00:00Z', 'yyyy-MM-ddTHH:mm:ssZ') + x * 1_000_000L FROM long_sequence(10)");
            drainWalQueue();
            try (TableReader reader = getReader("stor_t")) {
                Assert.assertTrue("expected split partition", reader.getPartitionCount() > 4);
            }
            execute("ALTER TABLE stor_t CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01' AND ts < '2024-01-04'");
            drainWalQueue();

            assertMatchesOracleOn("stor_t", "ts IN '2024-01-01' OR ts IN '2024-01-02' OR ts IN '2024-01-05'");
            assertMatchesOracleOn("stor_t", "(ts >= '2024-01-02T08:55:00Z' AND ts <= '2024-01-02T09:10:00Z') OR (ts IN '2024-01-06' AND sym = 'B')");
            assertMatchesOracle(
                    "SELECT count() FROM stor_t WHERE ts IN '2024-01-02' OR ts IN '2024-01-05'",
                    "SELECT count() FROM stor_t WHERE (ts IN '2024-01-02' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT
            );
            assertMatchesOracle(
                    "SELECT v, ts FROM stor_t WHERE ts IN '2024-01-02' OR ts IN '2024-01-05' ORDER BY ts DESC",
                    "SELECT v, ts FROM stor_t WHERE (ts IN '2024-01-02' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " ORDER BY ts DESC"
            );
        });
    }

    @Test
    public void testSqlShapesAndNotRewriteAndOuterAndCombinations() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTable("t", "DAY", "TIMESTAMP");

            // Ranges: <, <=, >, >=, BETWEEN, NOT BETWEEN
            assertMatchesOracleOn("t", "ts < '2024-01-02' OR ts > '2024-01-05'");
            assertMatchesOracleOn("t", "ts <= '2024-01-01T12:00:00Z' OR ts >= '2024-01-06T00:00:00Z'");
            assertMatchesOracleOn("t", "ts BETWEEN '2024-01-01' AND '2024-01-02' OR ts BETWEEN '2024-01-05' AND '2024-01-06'");
            assertMatchesOracleOn("t", "ts NOT BETWEEN '2024-01-02' AND '2024-01-05' OR ts = '2024-01-03T12:00:00Z'");

            // =, !=, IN, NOT IN
            assertMatchesOracleOn("t", "ts != '2024-01-03T00:00:00Z' OR ts = '2024-01-03T00:00:00Z'");
            assertMatchesOracleOn("t", "ts NOT IN ('2024-01-02T00:00:00Z', '2024-01-05T00:00:00Z') OR ts = '2024-01-02T00:00:00Z'");
            assertMatchesOracleOn("t", "ts IN ('2024-01-01T00:00:00Z', '2024-01-03T00:00:00Z') OR ts IN ('2024-01-05T00:00:00Z', '2024-01-06T12:00:00Z')");

            // Nested (A AND (B OR C)) OR (D AND E)
            assertMatchesOracleOn("t", "(ts >= '2024-01-01' AND (ts <= '2024-01-01T12:00:00Z' OR ts = '2024-01-03T00:00:00Z')) OR (ts >= '2024-01-05T12:00:00Z' AND ts <= '2024-01-06T00:00:00Z')");

            // NOT (ts >= a AND ts <= b) pushed inward by SqlOptimiser into ts < a OR ts > b -> exact interval scan
            assertQuery("SELECT v, ts FROM t WHERE NOT (ts >= '2024-01-02T00:00:00Z' AND ts <= '2024-01-05T12:00:00Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T12:00:00.000000Z
                            11\t2024-01-06T00:00:00.000000Z
                            12\t2024-01-06T12:00:00.000000Z
                            """);

            // Mixed non-timestamp branches -> interval pruning + residual filter
            assertMatchesOracleOn("t", "(ts IN '2024-01-01' AND sym = 'A') OR (ts IN '2024-01-05' AND sym = 'B')");

            // Partially unconstrained OR bails out cleanly
            assertQuery("SELECT v, ts FROM t WHERE ts IN '2024-01-01' OR sym = 'B'")
                    .noLeakCheck()
                    .assertsPlanContaining("Frame forward scan on: t");
            assertMatchesOracleOn("t", "ts IN '2024-01-01' OR sym = 'B'");

            // Outer AND before OR, after OR, and multiple AND-ed ORs
            assertMatchesOracleOn("t", "ts >= '2024-01-02' AND (ts IN '2024-01-01' OR ts IN '2024-01-03' OR ts IN '2024-01-05')");
            assertMatchesOracleOn("t", "(ts IN '2024-01-01' OR ts IN '2024-01-03' OR ts IN '2024-01-05') AND ts <= '2024-01-03T00:00:00Z'");
            assertMatchesOracleOn("t", "(ts IN '2024-01-01' OR ts IN '2024-01-03' OR ts IN '2024-01-05') AND (ts >= '2024-01-02' OR ts = '2024-01-01T12:00:00Z')");

            // Multi-value ts IN (a, b) combined with outer timestamp filter
            assertQuery("SELECT v, ts FROM t WHERE ts >= '2024-01-02' AND ts IN ('2024-01-01T00:00:00Z', '2024-01-03T00:00:00Z', '2024-01-05T12:00:00Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            5\t2024-01-03T00:00:00.000000Z
                            10\t2024-01-05T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testStaticConjunctionWithDynamicOrKeepsWindowJoinPruningAndSinglePartitionOrder() throws Exception {
        assertMemoryLeak(() -> {
            // WINDOW JOIN slave retains Interval forward scan when master has static AND + dynamic OR
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                        ('A', '2024-01-14T10:00:00.000000Z'),
                        ('A', '2024-01-15T10:00:00.000000Z'),
                        ('A', '2024-01-15T14:00:00.000000Z'),
                        ('A', '2024-01-16T10:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                        ('A', 10.0, '2024-01-14T10:00:00.000000Z'),
                        ('A', 20.0, '2024-01-15T09:59:00.000000Z'),
                        ('A', 30.0, '2024-01-15T10:01:00.000000Z'),
                        ('A', 40.0, '2024-01-15T14:00:00.000000Z'),
                        ('A', 50.0, '2024-01-16T10:00:00.000000Z')
                    """);

            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-15T12:00:00.000000Z"));
            final String windowJoinSql = """
                    SELECT t.sym, t.ts, avg(p.price)
                    FROM trades t
                    WINDOW JOIN prices p ON (t.sym = p.sym)
                    RANGE BETWEEN 2 minute PRECEDING AND 2 minute FOLLOWING EXCLUDE PREVAILING
                    WHERE t.ts IN '2024-01-15' AND (t.ts < now() OR t.ts > dateadd('y', 10, now()))
                    """;
            assertQuery(windowJoinSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: prices")
                    .returns("""
                            sym\tts\tavg
                            A\t2024-01-15T10:00:00.000000Z\t25.0
                            """);

            // Pure OR (static OR dynamic) must NOT prune prices using only the static branch
            final String windowJoinOrSql = """
                    SELECT t.sym, t.ts, avg(p.price)
                    FROM trades t
                    WINDOW JOIN prices p ON (t.sym = p.sym)
                    RANGE BETWEEN 2 minute PRECEDING AND 2 minute FOLLOWING EXCLUDE PREVAILING
                    WHERE t.ts IN '2024-01-15' OR t.ts < now()
                    """;
            assertMatchesOracle(
                    windowJoinOrSql,
                    """
                            SELECT t.sym, t.ts, avg(p.price)
                            FROM trades t
                            WINDOW JOIN prices p ON (t.sym = p.sym)
                            RANGE BETWEEN 2 minute PRECEDING AND 2 minute FOLLOWING EXCLUDE PREVAILING
                            WHERE (t.ts IN '2024-01-15' OR t.ts < now()) OR %s
                            """.formatted(FULL_SCAN_ORACLE_DISJUNCT)
            );

            // Indexed SYMBOL single-partition ORDER BY sym avoids Encode sort light
            execute("CREATE TABLE t_idx (sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_idx VALUES
                        ('A', 1, '2024-01-14T10:00:00.000000Z'),
                        ('B', 2, '2024-01-14T11:00:00.000000Z'),
                        ('A', 3, '2024-01-15T10:00:00.000000Z'),
                        ('B', 4, '2024-01-15T10:30:00.000000Z'),
                        ('A', 5, '2024-01-15T11:00:00.000000Z'),
                        ('A', 6, '2024-01-15T14:00:00.000000Z'),
                        ('B', 7, '2024-01-16T10:00:00.000000Z')
                    """);

            final String orderBySymSql = """
                    SELECT sym, v, ts
                    FROM t_idx
                    WHERE sym = 'A' AND ts IN '2024-01-15' AND (ts < now() OR ts > dateadd('y', 10, now()))
                    ORDER BY sym
                    """;
            assertQuery(orderBySymSql)
                    .noLeakCheck()
                    .withPlanContaining("Interval forward scan on: t_idx")
                    .withPlanNotContaining("Sort", "Encode sort")
                    .returns("""
                            sym\tv\tts
                            A\t3\t2024-01-15T10:00:00.000000Z
                            A\t5\t2024-01-15T11:00:00.000000Z
                            """);

            // Pure OR across partitions still returns sorted results matching oracle (single-key and multi-key)
            assertMatchesOracle(
                    "SELECT sym, v, ts FROM t_idx WHERE sym = 'A' AND (ts IN '2024-01-15' OR ts < now()) ORDER BY sym, ts",
                    "SELECT sym, v, ts FROM t_idx WHERE (sym = 'A' AND (ts IN '2024-01-15' OR ts < now())) OR " + FULL_SCAN_ORACLE_DISJUNCT + " ORDER BY sym, ts"
            );
            assertQuery("SELECT sym, v, ts FROM t_idx WHERE sym IN ('A', 'B') AND (ts IN '2024-01-15' OR ts < now()) ORDER BY sym, ts")
                    .noLeakCheck()
                    .returns("""
                            sym\tv\tts
                            A\t1\t2024-01-14T10:00:00.000000Z
                            A\t3\t2024-01-15T10:00:00.000000Z
                            A\t5\t2024-01-15T11:00:00.000000Z
                            A\t6\t2024-01-15T14:00:00.000000Z
                            B\t2\t2024-01-14T11:00:00.000000Z
                            B\t4\t2024-01-15T10:30:00.000000Z
                            """);
            assertMatchesOracle(
                    "SELECT sym, v, ts FROM t_idx WHERE sym IN ('A', 'B') AND (ts IN '2024-01-15' OR ts < now()) ORDER BY sym, ts",
                    "SELECT sym, v, ts FROM t_idx WHERE (sym IN ('A', 'B') AND (ts IN '2024-01-15' OR ts < now())) OR " + FULL_SCAN_ORACLE_DISJUNCT + " ORDER BY sym, ts"
            );
        });
    }

    @Test
    public void testStorageFormatsPartitionModesPrecisionsAndOperators() throws Exception {
        assertMemoryLeak(() -> {
            // Partition modes: NONE, HOUR, DAY, MONTH and both TIMESTAMP (micros) and TIMESTAMP_NS (nanos)
            final String[] partModes = {"NONE", "HOUR", "DAY", "MONTH"};
            final String[] tsTypes = {"TIMESTAMP", "TIMESTAMP_NS"};
            for (String part : partModes) {
                for (String tsType : tsTypes) {
                    final String tbl = "tbl_" + part + "_" + tsType;
                    createStandardTable(tbl, part, tsType);
                    assertMatchesOracleOn(tbl, "(ts >= '2024-01-01T12:00:00Z' AND ts <= '2024-01-02T12:00:00Z') OR ts IN '2024-01-05'");
                    // Forward, backward (ORDER BY ts DESC), LIMIT, negative LIMIT, count(*), LATEST ON, SAMPLE BY
                    assertMatchesOracle(
                            "SELECT v, ts FROM " + tbl + " WHERE ts IN '2024-01-01' OR ts IN '2024-01-05' ORDER BY ts DESC",
                            "SELECT v, ts FROM " + tbl + " WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " ORDER BY ts DESC"
                    );
                    assertMatchesOracle(
                            "SELECT v, ts FROM " + tbl + " WHERE ts IN '2024-01-01' OR ts IN '2024-01-05' LIMIT 2",
                            "SELECT v, ts FROM " + tbl + " WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " LIMIT 2"
                    );
                    assertMatchesOracle(
                            "SELECT v, ts FROM " + tbl + " WHERE ts IN '2024-01-01' OR ts IN '2024-01-05' LIMIT -2",
                            "SELECT v, ts FROM " + tbl + " WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " LIMIT -2"
                    );
                    assertMatchesOracle(
                            "SELECT count() FROM " + tbl + " WHERE ts IN '2024-01-01' OR ts IN '2024-01-05'",
                            "SELECT count() FROM " + tbl + " WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT
                    );
                    assertMatchesOracle(
                            "SELECT sym, v, ts FROM " + tbl + " WHERE ts IN '2024-01-01' OR ts IN '2024-01-05' LATEST ON ts PARTITION BY sym",
                            "SELECT sym, v, ts FROM " + tbl + " WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " LATEST ON ts PARTITION BY sym"
                    );
                    assertMatchesOracle(
                            "SELECT ts, sum(v) FROM " + tbl + " WHERE ts IN '2024-01-01' OR ts IN '2024-01-05' SAMPLE BY 1d",
                            "SELECT ts, sum(v) FROM " + tbl + " WHERE (ts IN '2024-01-01' OR ts IN '2024-01-05') OR " + FULL_SCAN_ORACLE_DISJUNCT + " SAMPLE BY 1d"
                    );
                }
            }
        });
    }

    @Test
    public void testTreeModeDeterminismWithSubqueryAndNowBounds() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");
            execute("CREATE TABLE ref_lo (ts TIMESTAMP)");
            execute("INSERT INTO ref_lo VALUES ('2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE ref_hi (ts TIMESTAMP)");
            execute("INSERT INTO ref_hi VALUES ('2024-01-04T00:00:00.000000Z')");

            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            setCurrentMicros(t3);

            // 1. BETWEEN now() AND (SELECT ts FROM ref_lo) inside OR:
            //    (SELECT ts FROM ref_lo) is a deterministic full table scan (func1.isNonDeterministic() == false),
            //    while now() sits in func2 (func2.isNonDeterministic() == true), so DynamicLeafExpr.isNonDeterministic()
            //    must inspect func2 without short-circuiting on func1 and return true.
            final String nowFirstSql = "SELECT v, ts FROM t WHERE (ts BETWEEN now() AND (SELECT ts FROM ref_lo)) OR ts = '2024-01-06T00:00:00.000000Z'";
            final String nowFirstOracle = "SELECT v, ts FROM t WHERE (nts BETWEEN now() AND (SELECT ts FROM ref_lo)) OR nts = '2024-01-06T00:00:00.000000Z'";
            try (
                    RecordCursorFactory actual = select(nowFirstSql);
                    RecordCursorFactory oracle = select(nowFirstOracle)
            ) {
                Assert.assertTrue(actual.getBaseFactory().isNonDeterministic());
                assertOracleHasNoIntervalScan(oracle, nowFirstOracle);
                for (long nowTs : new long[]{t1, t3, t5}) {
                    setCurrentMicros(nowTs);
                    assertCompiledFactoriesEqual(oracle, actual);
                }
            }
            assertQuery(nowFirstSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(nowFirstSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");

            // 2. Reversed order: BETWEEN (SELECT ts FROM ref_lo) AND now() inside OR
            final String nowSecondSql = "SELECT v, ts FROM t WHERE (ts BETWEEN (SELECT ts FROM ref_lo) AND now()) OR ts = '2024-01-06T00:00:00.000000Z'";
            final String nowSecondOracle = "SELECT v, ts FROM t WHERE (nts BETWEEN (SELECT ts FROM ref_lo) AND now()) OR nts = '2024-01-06T00:00:00.000000Z'";
            try (
                    RecordCursorFactory actual = select(nowSecondSql);
                    RecordCursorFactory oracle = select(nowSecondOracle)
            ) {
                Assert.assertTrue(actual.getBaseFactory().isNonDeterministic());
                assertOracleHasNoIntervalScan(oracle, nowSecondOracle);
                for (long nowTs : new long[]{t1, t3, t5}) {
                    setCurrentMicros(nowTs);
                    assertCompiledFactoriesEqual(oracle, actual);
                }
            }

            // 3. All-deterministic OrExpr with 2-function BETWEEN scalar subqueries -> isNonDeterministic() == false
            final String detOrSql = "SELECT v, ts FROM t WHERE (ts BETWEEN (SELECT ts FROM ref_lo) AND (SELECT ts FROM ref_hi)) OR ts = '2024-01-06T00:00:00.000000Z'";
            final String detOrOracle = "SELECT v, ts FROM t WHERE (nts BETWEEN (SELECT ts FROM ref_lo) AND (SELECT ts FROM ref_hi)) OR nts = '2024-01-06T00:00:00.000000Z'";
            try (
                    RecordCursorFactory actual = select(detOrSql);
                    RecordCursorFactory oracle = select(detOrOracle)
            ) {
                Assert.assertFalse(actual.getBaseFactory().isNonDeterministic());
                assertOracleHasNoIntervalScan(oracle, detOrOracle);
                assertCompiledFactoriesEqual(oracle, actual);
            }
            assertQuery(detOrSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(detOrSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");

            // 4. All-deterministic AndExpr wrapping a dynamic OR -> isNonDeterministic() == false
            final String detAndSql = "SELECT v, ts FROM t WHERE ts >= (SELECT ts FROM ref_lo) AND (ts <= (SELECT ts FROM ref_hi) OR ts = '2024-01-06T00:00:00.000000Z')";
            final String detAndOracle = "SELECT v, ts FROM t WHERE nts >= (SELECT ts FROM ref_lo) AND (nts <= (SELECT ts FROM ref_hi) OR nts = '2024-01-06T00:00:00.000000Z')";
            try (
                    RecordCursorFactory actual = select(detAndSql);
                    RecordCursorFactory oracle = select(detAndOracle)
            ) {
                Assert.assertFalse(actual.getBaseFactory().isNonDeterministic());
                assertOracleHasNoIntervalScan(oracle, detAndOracle);
                assertCompiledFactoriesEqual(oracle, actual);
            }
            assertQuery(detAndSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(detAndSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
        });
    }

    @Test
    public void testTreeModeSqlBetweenSubtractTickAndDateadd() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t");

            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long t4 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");

            // 1. Semi-dynamic BETWEEN and NOT BETWEEN combined with dynamic OR (both conjunct orders)
            final long[][] betweenCombos = new long[][]{
                    {t1, t3, t4},
                    {t2, t5, t1},
                    {t1, t4, Numbers.LONG_NULL},
                    {t2, t3, t2}
            };
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE (ts = $1 OR ts = $2) AND ts BETWEEN '2024-01-02T00:00:00.000000Z' AND $3",
                    "SELECT v, ts FROM t WHERE (nts = $1 OR nts = $2) AND nts BETWEEN '2024-01-02T00:00:00.000000Z' AND $3",
                    betweenCombos
            );
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE ts BETWEEN '2024-01-02T00:00:00.000000Z' AND $3 AND (ts = $1 OR ts = $2)",
                    "SELECT v, ts FROM t WHERE nts BETWEEN '2024-01-02T00:00:00.000000Z' AND $3 AND (nts = $1 OR nts = $2)",
                    betweenCombos
            );
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE (ts = $1 OR ts = $2) AND ts NOT BETWEEN '2024-01-02T00:00:00.000000Z' AND $3",
                    "SELECT v, ts FROM t WHERE (nts = $1 OR nts = $2) AND nts NOT BETWEEN '2024-01-02T00:00:00.000000Z' AND $3",
                    betweenCombos
            );
            final String treeModeNotBetweenSql =
                    "SELECT v, ts FROM t WHERE ts NOT BETWEEN '2024-01-02T00:00:00.000000Z' AND $3 AND (ts = $1 OR ts = $2)";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t1);
            bindVariableService.setTimestamp(1, t3);
            bindVariableService.setTimestamp(2, t4);
            assertQuery(treeModeNotBetweenSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(treeModeNotBetweenSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertFactoryMatchesNonDesignatedOracle(
                    treeModeNotBetweenSql,
                    "SELECT v, ts FROM t WHERE nts NOT BETWEEN '2024-01-02T00:00:00.000000Z' AND $3 AND (nts = $1 OR nts = $2)",
                    betweenCombos
            );

            // 2. Static tick NOT IN combined with dynamic OR (both conjunct orders)
            final long[][] tickCombos = new long[][]{
                    {t1, t4},
                    {t2, t3},
                    {t4, t1},
                    {Numbers.LONG_NULL, t3}
            };
            assertFactoryMatchesNonDesignatedOracle(
                    "SELECT v, ts FROM t WHERE (ts >= $1 OR ts <= $2) AND ts NOT IN '2024-01-02'",
                    "SELECT v, ts FROM t WHERE (nts >= $1 OR nts <= $2) AND nts NOT IN '2024-01-02'",
                    tickCombos
            );
            final String treeModeNotInSql =
                    "SELECT v, ts FROM t WHERE ts NOT IN '2024-01-02' AND (ts >= $1 OR ts <= $2)";
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t1);
            bindVariableService.setTimestamp(1, t4);
            assertQuery(treeModeNotInSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(treeModeNotInSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertFactoryMatchesNonDesignatedOracle(
                    treeModeNotInSql,
                    "SELECT v, ts FROM t WHERE nts NOT IN '2024-01-02' AND (nts >= $1 OR nts <= $2)",
                    tickCombos
            );

            // 3. dateadd offset pushdown into dynamic OR (both flat-first and tree-mode mergeWithAddMethod)
            final long[][] offsetCombos = new long[][]{
                    {t2, t4},
                    {t1, t5},
                    {t2, t3},
                    {Numbers.LONG_NULL, t2}
            };
            final String innerOrOffsetSql = """
                    SELECT v, shifted
                    FROM (SELECT v, dateadd('d', 1, ts) AS shifted FROM t WHERE ts = $1 OR ts = $2)
                    WHERE shifted IN '2024-01-03'
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t4);
            assertQuery(innerOrOffsetSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(innerOrOffsetSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertFactoryMatchesNonDesignatedOracle(
                    innerOrOffsetSql,
                    """
                            SELECT v, shifted
                            FROM (SELECT v, dateadd('d', 1, nts) AS shifted FROM t WHERE nts = $1 OR nts = $2)
                            WHERE shifted IN '2024-01-03'
                            """,
                    offsetCombos
            );

            // Pushed projected offset combined with dynamic OR (and tree-mode OR) in the inner filter,
            // exercising mergeWithAddMethod alongside tree-mode OR and projected offset inside OR.
            final String treeModeOffsetInSql = """
                    SELECT v, shifted
                    FROM (SELECT v, dateadd('d', 1, ts) AS shifted FROM t WHERE ts = $1 OR ts = $2)
                    WHERE shifted IN '2024-01-03'
                    """;
            final String treeModeOffsetBetweenSql = """
                    SELECT v, shifted
                    FROM (SELECT v, dateadd('d', 1, ts) AS shifted FROM t WHERE ts >= $1 OR ts <= $2)
                    WHERE shifted BETWEEN '2024-01-03T00:00:00.000000Z' AND '2024-01-04T00:00:00.000000Z'
                    """;
            final String reverseOrderOffsetInSql = """
                    SELECT v, shifted
                    FROM (SELECT v, dateadd('d', 1, ts) AS shifted FROM t WHERE (ts >= $1 OR ts <= $2) AND (ts = $1 OR ts = $2))
                    WHERE shifted IN '2024-01-03'
                    """;
            final String orProjectedOffsetSql = """
                    SELECT v, shifted
                    FROM (SELECT v, dateadd('d', 1, ts) AS shifted FROM t)
                    WHERE shifted IN '2024-01-03' OR shifted IN '2024-01-05'
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            bindVariableService.setTimestamp(1, t4);
            assertQuery(treeModeOffsetInSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(treeModeOffsetInSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertQuery(treeModeOffsetBetweenSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(treeModeOffsetBetweenSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertQuery(reverseOrderOffsetInSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(reverseOrderOffsetInSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertQuery(orProjectedOffsetSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Interval forward scan on: t");
            assertQuery(orProjectedOffsetSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter", "filter:");
            assertFactoryMatchesNonDesignatedOracle(
                    treeModeOffsetInSql,
                    """
                            SELECT v, shifted
                            FROM (SELECT v, dateadd('d', 1, nts) AS shifted FROM t WHERE nts = $1 OR nts = $2)
                            WHERE shifted IN '2024-01-03'
                            """,
                    offsetCombos
            );
            assertFactoryMatchesNonDesignatedOracle(
                    treeModeOffsetBetweenSql,
                    """
                            SELECT v, shifted
                            FROM (SELECT v, dateadd('d', 1, nts) AS shifted FROM t WHERE nts >= $1 OR nts <= $2)
                            WHERE shifted BETWEEN '2024-01-03T00:00:00.000000Z' AND '2024-01-04T00:00:00.000000Z'
                            """,
                    offsetCombos
            );
            assertFactoryMatchesNonDesignatedOracle(
                    reverseOrderOffsetInSql,
                    """
                            SELECT v, shifted
                            FROM (SELECT v, dateadd('d', 1, nts) AS shifted FROM t WHERE (nts >= $1 OR nts <= $2) AND (nts = $1 OR nts = $2))
                            WHERE shifted IN '2024-01-03'
                            """,
                    offsetCombos
            );
            assertMatchesOracle(
                    orProjectedOffsetSql,
                    """
                            SELECT v, shifted
                            FROM (SELECT v, dateadd('d', 1, nts) AS shifted FROM t)
                            WHERE shifted IN '2024-01-03' OR shifted IN '2024-01-05'
                            """
            );
        });
    }

    @Test
    public void testUnquotedSixDigitIntegerLiteralsMatchOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        (1, 100_000, 100_000),
                        (2, 120_249, 120_249),
                        (3, 2_000_000, 2_000_000),
                        (4, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        (5, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z'),
                        (6, '2024-06-15T00:00:00.000000Z', '2024-06-15T00:00:00.000000Z')
                    """);

            // Unquoted 6-digit epoch 120249 must parse as integer 120249, never stripped to year "2024"
            final String[] predicates = {
                    "ts > 120249 OR ts < 2000000",
                    "ts > 120249",
                    "ts >= 120249",
                    "ts < 120249",
                    "ts <= 120249",
                    "ts = 120249",
                    "ts = 120249 OR ts = 2000000",
                    "ts != 120249",
                    "ts != 120249 OR ts = '2024-01-02'",
                    "ts IN (120249)",
                    "ts NOT IN (120249)",
                    "ts IN (120249, 2000000)",
                    "ts NOT IN (120249, 2000000)",
                    "ts IN (120249, 2000000) OR ts = '2024-01-02'",
                    "ts BETWEEN 120249 AND 2000000",
                    "ts BETWEEN 120249 AND 2000000 OR ts = '2024-01-02'",
                    "dateadd('s', 0, ts) > 120249",
                    "dateadd('s', 0, ts) >= 120249 OR ts = '2024-01-02'"
            };
            for (String pred : predicates) {
                assertMatchesOracle(
                        "SELECT v, ts FROM t WHERE " + pred,
                        "SELECT v, ts FROM t WHERE " + pred.replace("ts", "nts")
                );
            }

            // Explicit row check confirming 120249 matches epoch 120_249, not 2024-01-01, via interval scan
            assertQuery("SELECT v, ts FROM t WHERE ts = 120249 OR ts = 2000000")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            2\t1970-01-01T00:00:00.120249Z
                            3\t1970-01-01T00:00:02.000000Z
                            """);

            // Quoted '2024' still parses as year 2024 interval/timestamp
            assertQuery("SELECT v, ts FROM t WHERE ts IN '2024'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts
                            4\t2024-01-01T00:00:00.000000Z
                            5\t2024-01-02T00:00:00.000000Z
                            6\t2024-06-15T00:00:00.000000Z
                            """);

            // Same unquoted 6-digit integer literal coverage on TIMESTAMP_NS against non-designated TIMESTAMP_NS oracle
            execute("CREATE TABLE t_ns (v INT, ts TIMESTAMP_NS, nts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_ns VALUES
                        (1, 100_000, 100_000),
                        (2, 120_249, 120_249),
                        (3, 2_000_000, 2_000_000),
                        (4, '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000000000Z'),
                        (5, '2024-01-02T00:00:00.000000000Z', '2024-01-02T00:00:00.000000000Z'),
                        (6, '2024-06-15T00:00:00.000000000Z', '2024-06-15T00:00:00.000000000Z')
                    """);
            for (String pred : predicates) {
                assertMatchesOracle(
                        "SELECT v, ts FROM t_ns WHERE " + pred,
                        "SELECT v, ts FROM t_ns WHERE " + pred.replace("ts", "nts")
                );
            }
            assertQuery("SELECT v, ts FROM t_ns WHERE ts = 120249 OR ts = 2000000")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns")
                    .returns("""
                            v\tts
                            2\t1970-01-01T00:00:00.000120249Z
                            3\t1970-01-01T00:00:00.002000000Z
                            """);
        });
    }

    @Test
    public void testWalUpdateWhereOr() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_wal VALUES
                        ('A', 1, '2024-01-01T00:00:00.000000Z'),
                        ('B', 2, '2024-01-02T00:00:00.000000Z'),
                        ('A', 3, '2024-01-03T00:00:00.000000Z'),
                        ('B', 4, '2024-01-04T00:00:00.000000Z')
                    """);
            drainWalQueue();

            execute("UPDATE t_wal SET v = v + 100 WHERE ts IN '2024-01-01' OR ts IN '2024-01-03'");
            drainWalQueue();

            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z"));
            execute("UPDATE t_wal SET v = v + 1_000 WHERE ts = '2024-01-01T00:00:00.000000Z' OR ts = now()");
            drainWalQueue();

            assertQuery("SELECT sym, v, ts FROM t_wal ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            sym\tv\tts
                            A\t1101\t2024-01-01T00:00:00.000000Z
                            B\t2\t2024-01-02T00:00:00.000000Z
                            A\t103\t2024-01-03T00:00:00.000000Z
                            B\t1004\t2024-01-04T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testWindowJoinSlaveWithOrTimestampSubquerySucceeds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                        ('A', 100.0, '2023-01-01T09:03:00.000000Z'),
                        ('A', 101.0, '2023-01-01T09:07:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                        ('A', 10.0, '2023-01-01T09:03:00.000000Z'),
                        ('A', 20.0, '2023-01-01T09:07:00.000000Z'),
                        ('A', 30.0, '2023-01-01T09:08:00.000000Z')
                    """);

            // OR extraction turns the right-side subquery into an interval scan supporting time frames,
            // so the WINDOW JOIN now succeeds with exact results under both EXCLUDE and INCLUDE PREVAILING.
            assertQuery("""
                    SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                    FROM (trades LIMIT 5) t
                    WINDOW JOIN (
                        SELECT * FROM prices
                        WHERE ts IN '2023-01-01T09:03:00.000000Z'
                           OR ts = '2023-01-01T09:07:00.000000Z' AND ts = '2023-01-01T09:08:00.000000Z'
                    ) p
                    ON (t.sym = p.sym)
                    RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING EXCLUDE PREVAILING
                    ORDER BY t.ts, t.sym
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: prices")
                    .returns("""
                            sym\tprice\tts\twindow_price
                            A\t100.0\t2023-01-01T09:03:00.000000Z\t10.0
                            A\t101.0\t2023-01-01T09:07:00.000000Z\tnull
                            """);

            assertQuery("""
                    SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price
                    FROM (trades LIMIT 5) t
                    WINDOW JOIN (
                        SELECT * FROM prices
                        WHERE ts IN '2023-01-01T09:03:00.000000Z'
                           OR ts = '2023-01-01T09:07:00.000000Z' AND ts = '2023-01-01T09:08:00.000000Z'
                    ) p
                    ON (t.sym = p.sym)
                    RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING INCLUDE PREVAILING
                    ORDER BY t.ts, t.sym
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: prices")
                    .returns("""
                            sym\tprice\tts\twindow_price
                            A\t100.0\t2023-01-01T09:03:00.000000Z\t10.0
                            A\t101.0\t2023-01-01T09:07:00.000000Z\t10.0
                            """);
        });
    }

    @Test
    public void testDeepExpressionsInOrAndOffsetSubtrees() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        (0, '2024-01-01T00:00:00.000000Z'),
                        (1, '2024-01-02T00:00:00.000000Z'),
                        (0, '2024-01-03T00:00:00.000000Z')
                    """);

            node1.setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2_500);
            try {
                final int depth = 2_000;

                // Deep non-timestamp expression inside an OR branch exercises iterative referencesTimestamp()
                // returning false without overflowing the stack; the OR stays a full scan.
                final StringBuilder deepNonTs = new StringBuilder();
                for (int i = 0; i < depth; i++) {
                    deepNonTs.append("(v + ");
                }
                deepNonTs.append('v');
                for (int i = 0; i < depth; i++) {
                    deepNonTs.append(')');
                }
                assertQuery("SELECT v, ts FROM t WHERE " + deepNonTs + " > 0 OR ts = '2024-01-01T00:00:00.000000Z' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tts
                                0\t2024-01-01T00:00:00.000000Z
                                1\t2024-01-02T00:00:00.000000Z
                                """);

                // Deep non-timestamp conjunct paired with a timestamp constraint in an OR branch:
                // referencesTimestamp() must walk the entire 2,000-deep left operand before finding ts
                // on the right and enabling an interval scan (stubbing referencesTimestamp to false fails).
                assertQuery("SELECT v, ts FROM t WHERE (" + deepNonTs
                        + " >= 0 AND ts = '2024-01-03T00:00:00.000000Z') OR ts = '2024-01-01T00:00:00.000000Z' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("""
                                v\tts
                                0\t2024-01-01T00:00:00.000000Z
                                0\t2024-01-03T00:00:00.000000Z
                                """);

                // Deep expression referencing ts at the leaf exercises iterative referencesTimestamp()
                // returning true after descending the entire chain.
                final StringBuilder deepWithTsLeaf = new StringBuilder();
                for (int i = 0; i < depth; i++) {
                    deepWithTsLeaf.append("(v + ");
                }
                deepWithTsLeaf.append("CASE WHEN ts = '2024-01-03T00:00:00.000000Z' THEN 1 ELSE 0 END");
                for (int i = 0; i < depth; i++) {
                    deepWithTsLeaf.append(')');
                }
                assertQuery("SELECT v, ts FROM t WHERE " + deepWithTsLeaf + " > 0 OR ts = '2024-01-01T00:00:00.000000Z' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tts
                                0\t2024-01-01T00:00:00.000000Z
                                1\t2024-01-02T00:00:00.000000Z
                                0\t2024-01-03T00:00:00.000000Z
                                """);

                // Projected offset with `!=` (which monotonic inversion does not handle) requires
                // findProjectedOffset() to extract an interval scan (stubbing findProjectedOffset to null fails).
                assertQuery("""
                        SELECT v, shifted_ts
                        FROM (SELECT v, dateadd('h', 1, ts) AS shifted_ts FROM t)
                        WHERE shifted_ts != '2024-01-02T01:00:00.000000Z'
                        ORDER BY shifted_ts
                        """)
                        .noLeakCheck()
                        .timestamp("shifted_ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanNotContaining("filter:")
                        .returns("""
                                v\tshifted_ts
                                0\t2024-01-01T01:00:00.000000Z
                                0\t2024-01-03T01:00:00.000000Z
                                """);

                // Deep expression containing a projected timestamp offset exercises iterative
                // findProjectedOffset() and hasMixedProjectedOffsets() without overflowing the stack.
                final StringBuilder deepWithOffset = new StringBuilder();
                for (int i = 0; i < depth; i++) {
                    deepWithOffset.append("(v + ");
                }
                deepWithOffset.append("CASE WHEN shifted_ts = '2024-01-03T01:00:00.000000Z' THEN 1 ELSE 0 END");
                for (int i = 0; i < depth; i++) {
                    deepWithOffset.append(')');
                }
                assertQuery("SELECT v, shifted_ts FROM (SELECT v, dateadd('h', 1, ts) AS shifted_ts FROM t) WHERE "
                        + deepWithOffset + " > 0 ORDER BY shifted_ts")
                        .noLeakCheck()
                        .timestamp("shifted_ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tshifted_ts
                                1\t2024-01-02T01:00:00.000000Z
                                0\t2024-01-03T01:00:00.000000Z
                                """);

                // Deep expression mixing two different projected offsets exercises iterative
                // hasMixedProjectedOffsets() rejection at depth 2,000.
                assertQuery("SELECT v, s1, s2 FROM (SELECT v, dateadd('h', 1, ts) AS s1, dateadd('h', 2, ts) AS s2 FROM t) WHERE s1 = CASE WHEN "
                        + deepNonTs + " >= 0 THEN s2 ELSE s2 END")
                        .noLeakCheck()
                        .timestamp("s1")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("v\ts1\ts2\n");

                // Left-leaning deep expression pushes > MAX_RETAINED_SCRATCH_CAPACITY frames onto
                // flattenStack and traverseArgIndices, exercising stack growth and clear() trimming.
                final int leftDepth = 1_200;
                final StringBuilder leftDeep = new StringBuilder();
                leftDeep.append("(".repeat(leftDepth));
                leftDeep.append('v');
                for (int i = 0; i < leftDepth; i++) {
                    leftDeep.append(" + 0)");
                }
                assertQuery("SELECT v, ts FROM t WHERE " + leftDeep + " > 0 OR ts = '2024-01-01T00:00:00.000000Z' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tts
                                0\t2024-01-01T00:00:00.000000Z
                                1\t2024-01-02T00:00:00.000000Z
                                """);
                assertQuery("SELECT v, shifted_ts FROM (SELECT v, dateadd('h', 1, ts) AS shifted_ts FROM t) WHERE "
                        + leftDeep + " > CASE WHEN shifted_ts = '2024-01-03T01:00:00.000000Z' THEN -1 ELSE 10 END ORDER BY shifted_ts")
                        .noLeakCheck()
                        .timestamp("shifted_ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tshifted_ts
                                0\t2024-01-03T01:00:00.000000Z
                                """);

                // Wide variadic call (> 1,024 args) exercises O(depth) traversal without expanding
                // flattenStack proportionally to argument width.
                final StringBuilder wideCoalesce = new StringBuilder("COALESCE(");
                for (int i = 0; i < 1_200; i++) {
                    wideCoalesce.append("NULL::INT, ");
                }
                wideCoalesce.append("v)");
                assertQuery("SELECT v, ts FROM t WHERE " + wideCoalesce + " > 0 OR ts = '2024-01-01T00:00:00.000000Z' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tts
                                0\t2024-01-01T00:00:00.000000Z
                                1\t2024-01-02T00:00:00.000000Z
                                """);
                assertQuery("SELECT v, shifted_ts FROM (SELECT v, dateadd('h', 1, ts) AS shifted_ts FROM t) WHERE "
                        + wideCoalesce + " > CASE WHEN shifted_ts = '2024-01-03T01:00:00.000000Z' THEN -1 ELSE 10 END ORDER BY shifted_ts")
                        .noLeakCheck()
                        .timestamp("shifted_ts")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("""
                                v\tshifted_ts
                                0\t2024-01-03T01:00:00.000000Z
                                """);
            } finally {
                node1.setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 1_000);
            }
        });
    }

    @Test
    public void testLateralProjectedOffsetWithNonProjectedInnerCall() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("INSERT INTO a VALUES (0), (1)");
            execute("CREATE TABLE b (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO b VALUES
                        (1, '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-02T00:00:00.000000Z'),
                        (3, '2024-01-03T00:00:00.000000Z')
                    """);

            // Correlated JOIN LATERAL pushes the outer filter below the inner computing projection,
            // marking only the outer dateadd() as a projected offset while its inner dateadd() stays
            // unmarked; IntervalExtractor.isSameOffset() must reject the unmarked inner call cleanly.
            assertQuery("""
                    SELECT a.k AS ak, j.k AS bk, j.shifted
                    FROM a
                    JOIN LATERAL (
                        SELECT k, shifted
                        FROM (
                            SELECT b.k, dateadd('h', 1, dateadd('m', 30, b.ts)) AS shifted
                            FROM b
                            WHERE b.k > a.k
                        )
                        WHERE shifted = '2024-01-02T01:30:00.000000Z'
                    ) j ON true
                    ORDER BY ak, bk
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ak\tbk\tshifted
                            0\t2\t2024-01-02T01:30:00.000000Z
                            1\t2\t2024-01-02T01:30:00.000000Z
                            """);

            // Same correlated JOIN LATERAL shape with a non-offset inner call (timestamp_floor).
            assertQuery("""
                    SELECT a.k AS ak, j.k AS bk, j.shifted
                    FROM a
                    JOIN LATERAL (
                        SELECT k, shifted
                        FROM (
                            SELECT b.k, dateadd('h', 1, timestamp_floor('d', b.ts)) AS shifted
                            FROM b
                            WHERE b.k > a.k
                        )
                        WHERE shifted = '2024-01-02T01:00:00.000000Z'
                    ) j ON true
                    ORDER BY ak, bk
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ak\tbk\tshifted
                            0\t2\t2024-01-02T01:00:00.000000Z
                            1\t2\t2024-01-02T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testMixedProjectedOffsetsNotStripped() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, b BOOLEAN, ts2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        (0, false, '2024-01-05T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        (1, true, '2024-01-06T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z'),
                        (2, false, '2024-01-07T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z')
                    """);

            // Different strides with the same unit must not be stripped to ts = ts.
            assertQuery("""
                    SELECT v, s1, s2
                    FROM (SELECT v, dateadd('h', 1, ts) AS s1, dateadd('h', 2, ts) AS s2 FROM t)
                    WHERE s1 = s2
                    """)
                    .noLeakCheck()
                    .timestamp("s1")
                    .returns("v\ts1\ts2\n");

            // Different units with the same stride must not be stripped to ts = ts.
            assertQuery("""
                    SELECT v, s1, s2
                    FROM (SELECT v, dateadd('h', 1, ts) AS s1, dateadd('m', 1, ts) AS s2 FROM t)
                    WHERE s1 = s2
                    """)
                    .noLeakCheck()
                    .timestamp("s1")
                    .returns("v\ts1\ts2\n");

            // Same outer offset ('m', -30) with different nesting depths must not match in isSameOffset() (both orders).
            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE and_offset(ts::timestamp, 'm', 30) = and_offset(and_offset(ts::timestamp, 'm', 30), 'h', 1)
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE and_offset(and_offset(ts::timestamp, 'm', 30), 'h', 1) = and_offset(ts::timestamp, 'm', 30)
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            // Same unit and stride over different timestamp columns must not match in isSameOffset():
            // using a SHORT-typed range RHS fails with SqlException: Invalid date if isSameOffset()
            // erroneously accepts s1 and s2 as the same offset and unwraps s1 to ts.
            assertQuery("""
                    SELECT v, s1, s2
                    FROM (SELECT v, dateadd('h', 1, ts) AS s1, dateadd('h', 1, ts2) AS s2 FROM t)
                    WHERE s1 < s2::long::short
                    ORDER BY s1
                    """)
                    .noLeakCheck()
                    .timestamp("s1")
                    .returns("v\ts1\ts2\n");

            // Same outer offset ('m', 30) with different nesting depths over different columns (both orders):
            // fails with SqlException: Invalid date if isSameOffset() skips the ColumnExpression check.
            assertQuery("""
                    SELECT v, s1, s2
                    FROM (
                        SELECT v, s1, dateadd('m', 30, inner_s) AS s2
                        FROM (SELECT v, dateadd('m', 30, ts2) AS s1, dateadd('h', 1, ts) AS inner_s FROM t)
                    )
                    WHERE s2 < s1::long::short
                    ORDER BY s2
                    """)
                    .noLeakCheck()
                    .timestamp("s2")
                    .returns("v\ts1\ts2\n");

            assertQuery("""
                    SELECT v, s1, s2
                    FROM (
                        SELECT v, s1, dateadd('m', 30, inner_s) AS s2
                        FROM (SELECT v, dateadd('m', 30, ts2) AS s1, dateadd('h', 1, ts) AS inner_s FROM t)
                    )
                    WHERE s1::long::short > s2
                    ORDER BY s2
                    """)
                    .noLeakCheck()
                    .timestamp("s2")
                    .returns("v\ts1\ts2\n");

            // Projected offset via and_offset() mixed directly with raw ts (both argument orders)
            // must be rejected by hasMixedProjectedOffsets() instead of unwrapping to ts = ts.
            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE and_offset(ts::timestamp, 'h', 1) = ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE ts = and_offset(ts::timestamp, 'h', 1)
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            // Projected offset mixed with a non-projected function wrapping raw ts or a different projected offset:
            // hasMixedProjectedOffsets() must descend into non-projected FunctionExpression children, or
            // unwrapping and_offset(ts::timestamp, 'h', 1) to ts fails validateRangeBound() with SqlException: Invalid date.
            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE and_offset(ts::timestamp, 'h', 1) < ts::long::short
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE and_offset(ts::timestamp, 'h', 1) < and_offset(ts::timestamp, 'h', 2)::long::short
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("v\tts\n");

            // Non-function OR branch (boolean column) exercises referencesTimestamp() early exit.
            assertQuery("""
                    SELECT v, ts
                    FROM t
                    WHERE b OR ts = '2024-01-01T00:00:00.000000Z'
                    ORDER BY ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanNotContaining("Interval forward scan on: t")
                    .returns("""
                            v\tts
                            0\t2024-01-01T00:00:00.000000Z
                            1\t2024-01-02T00:00:00.000000Z
                            """);

            // Positive control: identical nested projected offsets match in isSameOffset() and drop s2 = s2.
            assertQuery("""
                    SELECT v, s2
                    FROM (
                        SELECT v, dateadd('m', 30, s1) AS s2
                        FROM (SELECT v, dateadd('h', 1, ts) AS s1 FROM t)
                    )
                    WHERE s2 = s2 AND s2 = '2024-01-02T01:30:00.000000Z'
                    ORDER BY s2
                    """)
                    .noLeakCheck()
                    .timestamp("s2")
                    .withPlanContaining("Interval forward scan on: t")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            v\ts2
                            1\t2024-01-02T01:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testMultiElementInWithOuterFilterAllUnmatchableReturnsEmpty() throws Exception {
        assertMemoryLeak(() -> {
            createStandardTableWithNonDesignatedColumn("t_in_empty_us");
            execute("CREATE VIEW v_in_nulls AS (SELECT v, ts, nts FROM t_in_empty_us WHERE ts IN (NULL, NULL))");
            execute("CREATE VIEW v_in_nulls_oracle AS (SELECT v, ts, nts FROM t_in_empty_us WHERE nts IN (NULL, NULL))");

            final long t1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long t4 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");

            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    execute("ALTER TABLE t_in_empty_us CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
                }

                // All-NULL multi-element IN with a static outer timestamp filter: IntervalExtractor.intersectIn
                // evaluates ts >= '2024-01-01' first, enters the static path (intervals.isStatic()),
                // skips all NULL elements so inIntervals stays empty, and calls intersectEmpty()
                // instead of treating IN as a no-op.
                final String[] emptyNullQueries = {
                        "SELECT v, ts FROM t_in_empty_us WHERE %s IN (NULL, NULL) AND %s >= '2024-01-01'",
                        "SELECT v, ts FROM t_in_empty_us WHERE %s IN (NULL::timestamp, NULL::long, NULL::date) AND %s >= '2024-01-01'"
                };
                for (String template : emptyNullQueries) {
                    final String sql = template.replace("%s", "ts");
                    final String oracleSql = template.replace("%s", "nts");
                    assertMatchesOracle(sql, oracleSql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlan("Empty table\n")
                            .returns("v\tts\n");
                }

                // Empty day-filtered tick literal with NULL and a static outer filter:
                // collectStaticInIntervals appends the empty elementIntervals list and skips NULL,
                // leaving inIntervals empty so the static path calls intersectEmpty().
                final String emptyTickWithNullSql = "SELECT v, ts FROM t_in_empty_us WHERE ts IN ('2024-01-02#Mon', NULL) AND ts >= '2024-01-01'";
                final String emptyTickWithNullOracle = "SELECT v, ts FROM t_in_empty_us WHERE nts IN ('2024-01-02#Mon', NULL) AND nts >= '2024-01-01'";
                assertMatchesOracle(emptyTickWithNullSql, emptyTickWithNullOracle);
                assertQuery(emptyTickWithNullSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("Empty table\n")
                        .returns("v\tts\n");

                // All-empty day-filtered tick literals: TemporalLiteralBinder folds the IN predicate to false
                // at bind time before IntervalExtractor runs.
                assertQuery("SELECT v, ts FROM t_in_empty_us WHERE ts IN ('2024-01-02#Mon', '2024-01-03#Mon') AND ts >= '2024-01-01'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("Empty table\n")
                        .returns("v\tts\n");

                // View carrying an all-NULL multi-element IN queried with an outer time-range filter
                final String viewSql = "SELECT v, ts FROM v_in_nulls WHERE ts >= '2024-01-01'";
                final String viewOracle = "SELECT v, ts FROM v_in_nulls_oracle WHERE nts >= '2024-01-01'";
                assertMatchesOracle(viewSql, viewOracle);
                assertQuery(viewSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("Empty table\n")
                        .returns("v\tts\n");

                // All-NULL multi-element IN combined with a dynamic outer filter across bind values
                assertFactoryMatchesNonDesignatedOracle(
                        "SELECT v, ts FROM t_in_empty_us WHERE ts IN (NULL, NULL) AND ts >= $1",
                        "SELECT v, ts FROM t_in_empty_us WHERE nts IN (NULL, NULL) AND nts >= $1",
                        new long[][]{{t1}, {t4}, {Numbers.LONG_NULL}}
                );
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t1);
                assertQuery("SELECT v, ts FROM t_in_empty_us WHERE ts IN (NULL, NULL) AND ts >= $1")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("Empty table\n")
                        .returns("v\tts\n");

                // All-NULL multi-element IN inside an OR branch after an outer range conjunct
                // collapses that branch to empty rather than leaking rows matching ts >= '2024-01-01'.
                final String orSql = "SELECT v, ts FROM t_in_empty_us WHERE (ts >= '2024-01-01' AND ts IN (NULL, NULL)) OR ts = '2024-01-05T00:00:00.000000Z'";
                final String orOracle = "SELECT v, ts FROM t_in_empty_us WHERE (nts >= '2024-01-01' AND nts IN (NULL, NULL)) OR nts = '2024-01-05T00:00:00.000000Z'";
                assertMatchesOracle(orSql, orOracle);
                assertQuery(orSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_empty_us")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                9\t2024-01-05T00:00:00.000000Z
                                """);
            }

            // FilterPushdown pushes the sub-microsecond IN + range predicate into both UNION ALL branches:
            // BranchPrecisionRewrite and TemporalLiteralBinder fold the TIMESTAMP branch (t_in_empty_us) to
            // Empty table before IntervalExtractor, while IntervalExtractor plans an interval scan on the
            // TIMESTAMP_NS branch (t_in_empty_ns) with no residual filter.
            execute("CREATE TABLE t_in_empty_ns (v INT, ts TIMESTAMP_NS, nts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_in_empty_ns VALUES
                        (20, '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000000000Z'),
                        (21, '2024-01-01T00:00:00.000000100Z', '2024-01-01T00:00:00.000000100Z'),
                        (22, '2024-01-02T00:00:00.000000200Z', '2024-01-02T00:00:00.000000200Z'),
                        (23, '2024-01-03T00:00:00.000000000Z', '2024-01-03T00:00:00.000000000Z')
                    """);
            final String unionSql = """
                    SELECT v, ts FROM (
                        SELECT v, ts FROM t_in_empty_us
                        UNION ALL
                        SELECT v, ts FROM t_in_empty_ns
                    ) WHERE ts IN ('2024-01-01T00:00:00.0000001Z', '2024-01-02T00:00:00.0000002Z') AND ts >= '2024-01-01'
                    ORDER BY v
                    """;
            final String unionOracle = """
                    SELECT v, ts FROM (
                        SELECT v, ts, nts FROM t_in_empty_us
                        UNION ALL
                        SELECT v, ts, nts FROM t_in_empty_ns
                    ) WHERE nts IN ('2024-01-01T00:00:00.0000001Z', '2024-01-02T00:00:00.0000002Z') AND nts >= '2024-01-01'
                    ORDER BY v
                    """;
            assertMatchesOracle(unionSql, unionOracle);
            assertQuery(unionSql)
                    .noLeakCheck()
                    .withPlanContaining("Empty table", "Interval forward scan on: t_in_empty_ns")
                    .withPlanNotContaining("t_in_empty_us", "Filter", "filter:")
                    .returns("""
                            v\tts
                            21\t2024-01-01T00:00:00.000000100Z
                            22\t2024-01-02T00:00:00.000000200Z
                            """);

            // TIMESTAMP_NS table with all-NULL multi-element IN and outer filter
            final String nsNullSql = "SELECT v, ts FROM t_in_empty_ns WHERE ts IN (NULL, NULL) AND ts >= '2024-01-01'";
            final String nsNullOracle = "SELECT v, ts FROM t_in_empty_ns WHERE nts IN (NULL, NULL) AND nts >= '2024-01-01'";
            assertMatchesOracle(nsNullSql, nsNullOracle);
            assertQuery(nsNullSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlan("Empty table\n")
                    .returns("v\tts\n");
        });
    }

    @Test
    public void testMultiElementInWithOuterFilterTickIntervalsAndRuntimeBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_in_tick (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_in_tick VALUES
                        (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-01T12:00:00.000000Z', '2024-01-01T12:00:00.000000Z'),
                        (3, '2024-01-02T00:15:00.000000Z', '2024-01-02T00:15:00.000000Z'),
                        (4, '2024-01-02T00:45:00.000000Z', '2024-01-02T00:45:00.000000Z'),
                        (5, '2024-01-02T02:00:00.000000Z', '2024-01-02T02:00:00.000000Z'),
                        (6, '2024-01-03T12:00:00.000000Z', '2024-01-03T12:00:00.000000Z'),
                        (7, '2024-01-04T00:30:00.000000Z', '2024-01-04T00:30:00.000000Z'),
                        (8, '2024-01-05T00:00:00.000000Z', '2024-01-05T00:00:00.000000Z')
                    """);
            execute("CREATE VIEW v_in_tick AS (SELECT v, ts, nts FROM t_in_tick WHERE ts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h'))");
            execute("CREATE VIEW v_in_tick_oracle AS (SELECT v, ts, nts FROM t_in_tick WHERE nts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h'))");

            final long t1Mid = MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z");
            final long t2Cut = MicrosFormatUtils.parseTimestamp("2024-01-02T00:30:00.000000Z");
            final long t2Late = MicrosFormatUtils.parseTimestamp("2024-01-02T02:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");

            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    execute("ALTER TABLE t_in_tick CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
                }

                // Point before tick interval with outer filter: intersectIn batches both into
                // inIntervals before intersecting with the static outer range.
                final String pointThenTick = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h') AND ts >= '2024-01-01'";
                final String pointThenTickOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h') AND nts >= '2024-01-01'";
                assertMatchesOracle(pointThenTick, pointThenTickOracle);
                assertQuery(pointThenTick)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                2\t2024-01-01T12:00:00.000000Z
                                3\t2024-01-02T00:15:00.000000Z
                                4\t2024-01-02T00:45:00.000000Z
                                """);

                // Outer filter cuts across the tick interval, excluding v=2 and v=3 while keeping v=4.
                final String splitTick = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h') AND ts >= '2024-01-02T00:30:00.000000Z'";
                final String splitTickOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h') AND nts >= '2024-01-02T00:30:00.000000Z'";
                assertMatchesOracle(splitTick, splitTickOracle);
                assertQuery(splitTick)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                """);

                // Tick interval before point with and without an outer filter.
                final String tickThenPoint = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-02;1h', '2024-01-03T12:00:00.000000Z') AND ts >= '2024-01-02'";
                final String tickThenPointOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-02;1h', '2024-01-03T12:00:00.000000Z') AND nts >= '2024-01-02'";
                assertMatchesOracle(tickThenPoint, tickThenPointOracle);
                assertQuery(tickThenPoint)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                3\t2024-01-02T00:15:00.000000Z
                                4\t2024-01-02T00:45:00.000000Z
                                6\t2024-01-03T12:00:00.000000Z
                                """);

                final String fastPathTickThenPoint = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-02;1h', '2024-01-03T12:00:00.000000Z')";
                final String fastPathTickThenPointOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-02;1h', '2024-01-03T12:00:00.000000Z')";
                assertMatchesOracle(fastPathTickThenPoint, fastPathTickThenPointOracle);
                assertQuery(fastPathTickThenPoint)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                3\t2024-01-02T00:15:00.000000Z
                                4\t2024-01-02T00:45:00.000000Z
                                6\t2024-01-03T12:00:00.000000Z
                                """);

                // Multiple tick intervals interleaved with a point and outer range
                final String multiTick = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-02;1h', '2024-01-03T12:00:00.000000Z', '2024-01-04;1h') AND ts >= '2024-01-02T00:30:00.000000Z'";
                final String multiTickOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-02;1h', '2024-01-03T12:00:00.000000Z', '2024-01-04;1h') AND nts >= '2024-01-02T00:30:00.000000Z'";
                assertMatchesOracle(multiTick, multiTickOracle);
                assertQuery(multiTick)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                6\t2024-01-03T12:00:00.000000Z
                                7\t2024-01-04T00:30:00.000000Z
                                """);

                // Sub-microsecond constant beside a tick interval with outer filter: TemporalLiteralBinder
                // retains the sub-microsecond constant (to avoid leaving a single STRING member), and
                // IntervalExtractor.intersectIn skips it via isExactTimestampElement() == false rather
                // than truncating to 2024-01-01T00:00:00.000000Z (v=1).
                final String subMicroTick = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-01T00:00:00.0000001Z', '2024-01-02;1h') AND ts >= '2024-01-01'";
                final String subMicroTickOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-01T00:00:00.0000001Z', '2024-01-02;1h') AND nts >= '2024-01-01'";
                assertMatchesOracle(subMicroTick, subMicroTickOracle);
                assertQuery(subMicroTick)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                3\t2024-01-02T00:15:00.000000Z
                                4\t2024-01-02T00:45:00.000000Z
                                """);

                // NULL constant beside a tick interval and a point with outer filter
                final String nullTick = "SELECT v, ts FROM t_in_tick WHERE ts IN (NULL, '2024-01-02;1h', '2024-01-03T12:00:00.000000Z') AND ts >= '2024-01-02T00:30:00.000000Z'";
                final String nullTickOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN (NULL, '2024-01-02;1h', '2024-01-03T12:00:00.000000Z') AND nts >= '2024-01-02T00:30:00.000000Z'";
                assertMatchesOracle(nullTick, nullTickOracle);
                assertQuery(nullTick)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                6\t2024-01-03T12:00:00.000000Z
                                """);

                // View carrying point + tick interval IN queried with an outer time-range filter
                final String viewSql = "SELECT v, ts FROM v_in_tick WHERE ts >= '2024-01-02T00:30:00.000000Z'";
                final String viewOracle = "SELECT v, ts FROM v_in_tick_oracle WHERE nts >= '2024-01-02T00:30:00.000000Z'";
                assertMatchesOracle(viewSql, viewOracle);
                assertQuery(viewSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                """);

                // Inside an OR branch after a range conjunct (AND inside OR evaluates left-to-right)
                final String orSql = "SELECT v, ts FROM t_in_tick WHERE (ts >= '2024-01-02T00:30:00.000000Z' AND ts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h')) OR ts = '2024-01-05T00:00:00.000000Z'";
                final String orOracle = "SELECT v, ts FROM t_in_tick WHERE (nts >= '2024-01-02T00:30:00.000000Z' AND nts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h')) OR nts = '2024-01-05T00:00:00.000000Z'";
                assertMatchesOracle(orSql, orOracle);
                assertQuery(orSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                8\t2024-01-05T00:00:00.000000Z
                                """);

                // Mixed constant point, tick interval, and runtime bind variable with static and dynamic outer filters
                final String mixedStaticOuter = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h', $1) AND ts >= '2024-01-02T00:30:00.000000Z'";
                final String mixedStaticOuterOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h', $1) AND nts >= '2024-01-02T00:30:00.000000Z'";
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t5);
                assertQuery(mixedStaticOuter)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                8\t2024-01-05T00:00:00.000000Z
                                """);
                assertFactoryMatchesNonDesignatedOracle(
                        mixedStaticOuter,
                        mixedStaticOuterOracle,
                        new long[][]{{t5}, {t1Mid}, {t2Late}, {Numbers.LONG_NULL}}
                );

                final String mixedDynamicOuter = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h', $1) AND ts >= $2";
                final String mixedDynamicOuterOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-01T12:00:00.000000Z', '2024-01-02;1h', $1) AND nts >= $2";
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t5);
                bindVariableService.setTimestamp(1, t2Cut);
                assertQuery(mixedDynamicOuter)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                4\t2024-01-02T00:45:00.000000Z
                                8\t2024-01-05T00:00:00.000000Z
                                """);
                assertFactoryMatchesNonDesignatedOracle(
                        mixedDynamicOuter,
                        mixedDynamicOuterOracle,
                        new long[][]{
                                {t5, t2Cut},
                                {t2Late, t1Mid},
                                {Numbers.LONG_NULL, t2Cut},
                                {t5, Numbers.LONG_NULL}
                        }
                );

                // Empty day-filtered tick literal alongside a runtime bind variable and outer filter
                final String emptyTickDynamic = "SELECT v, ts FROM t_in_tick WHERE ts IN ('2024-01-02#Mon', $1) AND ts >= '2024-01-01'";
                final String emptyTickDynamicOracle = "SELECT v, ts FROM t_in_tick WHERE nts IN ('2024-01-02#Mon', $1) AND nts >= '2024-01-01'";
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t5);
                assertQuery(emptyTickDynamic)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_tick")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                8\t2024-01-05T00:00:00.000000Z
                                """);
                assertFactoryMatchesNonDesignatedOracle(
                        emptyTickDynamic,
                        emptyTickDynamicOracle,
                        new long[][]{{t5}, {Numbers.LONG_NULL}, {t2Late}}
                );
            }

            // TIMESTAMP_NS table with point + tick interval + outer time-range filter
            execute("CREATE TABLE t_in_tick_ns (v INT, ts TIMESTAMP_NS, nts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_in_tick_ns VALUES
                        (0, '2024-01-01T12:00:00.000000000Z', '2024-01-01T12:00:00.000000000Z'),
                        (1, '2024-01-01T12:00:00.000000100Z', '2024-01-01T12:00:00.000000100Z'),
                        (2, '2024-01-02T00:15:00.000000000Z', '2024-01-02T00:15:00.000000000Z'),
                        (3, '2024-01-02T00:45:00.000000500Z', '2024-01-02T00:45:00.000000500Z'),
                        (4, '2024-01-02T02:00:00.000000000Z', '2024-01-02T02:00:00.000000000Z')
                    """);
            // Outer range keeps both the nanosecond point (v=1, excluding v=0) and the tick-interval rows (v=2, v=3).
            final String nsPointAndTickSql = "SELECT v, ts FROM t_in_tick_ns WHERE ts IN ('2024-01-01T12:00:00.000000100Z', '2024-01-02;1h') AND ts >= '2024-01-01T00:00:00.000000000Z'";
            final String nsPointAndTickOracle = "SELECT v, ts FROM t_in_tick_ns WHERE nts IN ('2024-01-01T12:00:00.000000100Z', '2024-01-02;1h') AND nts >= '2024-01-01T00:00:00.000000000Z'";
            assertMatchesOracle(nsPointAndTickSql, nsPointAndTickOracle);
            assertQuery(nsPointAndTickSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_in_tick_ns")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            1\t2024-01-01T12:00:00.000000100Z
                            2\t2024-01-02T00:15:00.000000000Z
                            3\t2024-01-02T00:45:00.000000500Z
                            """);

            // Outer cutoff cuts across the tick interval, excluding v=1 and v=2 while keeping v=3.
            final String nsSplitTickSql = "SELECT v, ts FROM t_in_tick_ns WHERE ts IN ('2024-01-01T12:00:00.000000100Z', '2024-01-02;1h') AND ts >= '2024-01-02T00:30:00.000000000Z'";
            final String nsSplitTickOracle = "SELECT v, ts FROM t_in_tick_ns WHERE nts IN ('2024-01-01T12:00:00.000000100Z', '2024-01-02;1h') AND nts >= '2024-01-02T00:30:00.000000000Z'";
            assertMatchesOracle(nsSplitTickSql, nsSplitTickOracle);
            assertQuery(nsSplitTickSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_in_tick_ns")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            3\t2024-01-02T00:45:00.000000500Z
                            """);
        });
    }

    @Test
    public void testLargeDescendingAndInterleavedTickInLists() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_large_tick (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_large_tick VALUES
                        (1, '2020-01-01T00:30:00.000000Z', '2020-01-01T00:30:00.000000Z'),
                        (2, '2020-01-02T00:30:00.000000Z', '2020-01-02T00:30:00.000000Z'),
                        (3, '2020-01-02T02:00:00.000000Z', '2020-01-02T02:00:00.000000Z'),
                        (4, '2022-09-27T00:30:00.000000Z', '2022-09-27T00:30:00.000000Z'),
                        (5, '2025-06-22T00:30:00.000000Z', '2025-06-22T00:30:00.000000Z'),
                        (6, '2025-06-23T00:30:00.000000Z', '2025-06-23T00:30:00.000000Z')
                    """);

            final int count = 2_000;
            final long baseDay = MicrosFormatUtils.parseTimestamp("2020-01-01T00:00:00.000000Z");
            final String[] tickExprs = new String[count];
            final StringSink daySink = new StringSink();
            for (int i = 0; i < count; i++) {
                daySink.clear();
                MicrosFormatUtils.appendDateTimeUSec(daySink, baseDay + i * Micros.DAY_MICROS);
                // Keep YYYY-MM-DD prefix and append ";1h"
                tickExprs[i] = "'" + daySink.subSequence(0, 10) + ";1h'";
            }

            final StringBuilder descList = new StringBuilder(count * 16);
            final StringBuilder ascList = new StringBuilder(count * 16);
            final StringBuilder interleavedList = new StringBuilder(count * 16);
            int lo = 0;
            int hi = count - 1;
            for (int i = 0; i < count; i++) {
                if (i > 0) {
                    descList.append(',');
                    ascList.append(',');
                    interleavedList.append(',');
                }
                descList.append(tickExprs[count - 1 - i]);
                ascList.append(tickExprs[i]);
                interleavedList.append(tickExprs[(i & 1) == 0 ? lo++ : hi--]);
            }

            final String expectedWithOuter = """
                    v\tts
                    2\t2020-01-02T00:30:00.000000Z
                    4\t2022-09-27T00:30:00.000000Z
                    5\t2025-06-22T00:30:00.000000Z
                    """;

            // Descending tick-expression IN with static outer filter (exceeds MAX_RETAINED_SCRATCH_CAPACITY).
            final String descOuterSql = "SELECT v, ts FROM t_large_tick WHERE ts IN (" + descList + ") AND ts >= '2020-01-02'";
            final String descOuterOracle = "SELECT v, ts FROM t_large_tick WHERE nts IN (" + descList + ") AND nts >= '2020-01-02'";
            assertMatchesOracle(descOuterSql, descOuterOracle);
            assertQuery(descOuterSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_large_tick")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns(expectedWithOuter);

            // Interleaved tick-expression IN with static outer filter.
            final String interleavedOuterSql = "SELECT v, ts FROM t_large_tick WHERE ts IN (" + interleavedList + ") AND ts >= '2020-01-02'";
            final String interleavedOuterOracle = "SELECT v, ts FROM t_large_tick WHERE nts IN (" + interleavedList + ") AND nts >= '2020-01-02'";
            assertMatchesOracle(interleavedOuterSql, interleavedOuterOracle);
            assertQuery(interleavedOuterSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_large_tick")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns(expectedWithOuter);

            // Ascending tick-expression IN without outer filter (static IN path).
            final String ascFastSql = "SELECT v, ts FROM t_large_tick WHERE ts IN (" + ascList + ")";
            final String ascFastOracle = "SELECT v, ts FROM t_large_tick WHERE nts IN (" + ascList + ")";
            assertMatchesOracle(ascFastSql, ascFastOracle);
            assertQuery(ascFastSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_large_tick")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            1\t2020-01-01T00:30:00.000000Z
                            2\t2020-01-02T00:30:00.000000Z
                            4\t2022-09-27T00:30:00.000000Z
                            5\t2025-06-22T00:30:00.000000Z
                            """);

            // Descending tick-expression IN with dynamic outer filter (!intervals.isStatic() inBuilder path).
            final long t2 = MicrosFormatUtils.parseTimestamp("2020-01-02T00:00:00.000000Z");
            final long tMid = MicrosFormatUtils.parseTimestamp("2022-01-01T00:00:00.000000Z");
            final String descDynOuterSql = "SELECT v, ts FROM t_large_tick WHERE ts IN (" + descList + ") AND ts >= $1";
            final String descDynOuterOracle = "SELECT v, ts FROM t_large_tick WHERE nts IN (" + descList + ") AND nts >= $1";
            assertFactoryMatchesNonDesignatedOracle(
                    descDynOuterSql,
                    descDynOuterOracle,
                    new long[][]{{t2}, {tMid}, {Numbers.LONG_NULL}}
            );
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2);
            assertQuery(descDynOuterSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_large_tick")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns(expectedWithOuter);

            // Descending tick-expression IN mixed with a runtime bind variable and static outer filter.
            final long t6 = MicrosFormatUtils.parseTimestamp("2025-06-23T00:30:00.000000Z");
            final long t1 = MicrosFormatUtils.parseTimestamp("2020-01-01T00:30:00.000000Z");
            final String descBindOuterSql = "SELECT v, ts FROM t_large_tick WHERE ts IN (" + descList + ", $1) AND ts >= '2020-01-02'";
            final String descBindOuterOracle = "SELECT v, ts FROM t_large_tick WHERE nts IN (" + descList + ", $1) AND nts >= '2020-01-02'";
            assertFactoryMatchesNonDesignatedOracle(
                    descBindOuterSql,
                    descBindOuterOracle,
                    new long[][]{{t6}, {t1}, {Numbers.LONG_NULL}}
            );
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t6);
            assertQuery(descBindOuterSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_large_tick")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            2\t2020-01-02T00:30:00.000000Z
                            4\t2022-09-27T00:30:00.000000Z
                            5\t2025-06-22T00:30:00.000000Z
                            6\t2025-06-23T00:30:00.000000Z
                            """);

            // Descending tick-expression NOT IN with static outer filter.
            final String notInDescSql = "SELECT v, ts FROM t_large_tick WHERE ts NOT IN (" + descList + ") AND ts >= '2020-01-02'";
            final String notInDescOracle = "SELECT v, ts FROM t_large_tick WHERE nts NOT IN (" + descList + ") AND nts >= '2020-01-02'";
            assertMatchesOracle(notInDescSql, notInDescOracle);
            assertQuery(notInDescSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_large_tick")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            3\t2020-01-02T02:00:00.000000Z
                            6\t2025-06-23T00:30:00.000000Z
                            """);

            // Descending tick-expression NOT IN with dynamic outer filter.
            final String notInDescDynSql = "SELECT v, ts FROM t_large_tick WHERE ts NOT IN (" + descList + ") AND ts >= $1";
            final String notInDescDynOracle = "SELECT v, ts FROM t_large_tick WHERE nts NOT IN (" + descList + ") AND nts >= $1";
            assertFactoryMatchesNonDesignatedOracle(
                    notInDescDynSql,
                    notInDescDynOracle,
                    new long[][]{{t2}, {tMid}, {Numbers.LONG_NULL}}
            );

            // Deterministically verify O(K log K) batching across all intersectIn paths: each K-element
            // IN/NOT IN list must perform a single bulk builder operation instead of O(K) per-element merges.
            final IntervalOpCounters counters = new IntervalOpCounters();
            final CountingIntervalExtractor extractor = new CountingIntervalExtractor(configuration, counters);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    FunctionBindingHarness harness = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))
            ) {
                final IntervalBoundSource bindSource = new InstantiatedIntervalBounds(harness.getInstantiator());
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t2);
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, ascFastSql, 1, 0, 0, count * 2, -1);
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, descOuterSql, 1, 0, 0, (count - 1) * 2, -1);
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, interleavedOuterSql, 1, 0, 0, (count - 1) * 2, -1);
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, descDynOuterSql, 0, 1, 0, (count - 1) * 2, -1);
                bindVariableService.setTimestamp(0, t6);
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, descBindOuterSql, 0, 1, 0, count * 2, -1);
                bindVariableService.setTimestamp(0, t2);
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, notInDescSql, 0, 0, 1, (count - 1) * 2, -1);
                // Batched NOT IN over K disjoint ticks produces one dynamic outer bound + (K + 1) inverted
                // slots in dynamicRangeList, rather than 1 + 2*K from per-element subtraction.
                assertBatchedInExtraction(compiler, harness, extractor, counters, bindSource, notInDescDynSql, 0, 0, 1, (count - 1) * 2, 1 + (count + 1));
            } finally {
                extractor.clear();
            }
        });
    }

    @Test
    public void testMultiElementInDescendingInterleavedOverlappingAndNotInTickIntervals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_in_edge (v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_in_edge VALUES
                        (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-01T00:59:59.999999Z', '2024-01-01T00:59:59.999999Z'),
                        (3, '2024-01-01T01:30:00.000000Z', '2024-01-01T01:30:00.000000Z'),
                        (4, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z'),
                        (5, '2024-01-02T00:45:00.000000Z', '2024-01-02T00:45:00.000000Z'),
                        (6, '2024-01-02T01:15:00.000000Z', '2024-01-02T01:15:00.000000Z'),
                        (7, '2024-01-02T02:30:00.000000Z', '2024-01-02T02:30:00.000000Z'),
                        (8, '2024-01-03T00:30:00.000000Z', '2024-01-03T00:30:00.000000Z'),
                        (9, '2024-01-04T00:30:00.000000Z', '2024-01-04T00:30:00.000000Z'),
                        (10, '2024-01-05T00:30:00.000000Z', '2024-01-05T00:30:00.000000Z')
                    """);

            final long t2Start = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long t2Mid = MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z");
            final long t5 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:30:00.000000Z");

            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    execute("ALTER TABLE t_in_edge CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
                }

                // Overlapping, adjacent, duplicate, bracket-expanded tick intervals mixed with points
                // (including boundary points), NULL, empty tick interval, and sub-microsecond constant.
                final String complexInSql = """
                        SELECT v, ts FROM t_in_edge
                        WHERE ts IN (
                            '2024-01-[02,04];1h',
                            '2024-01-02T00:30;1h',
                            '2024-01-01T01:00;1h',
                            '2024-01-01;1h',
                            '2024-01-01;1h',
                            '2024-01-01T00:00:00.000000Z',
                            '2024-01-01T00:59:59.999999Z',
                            '2024-01-02#Mon',
                            NULL,
                            '2024-01-02T02:30:00.0000001Z',
                            '2024-01-[01,03];1h'
                        ) AND ts >= '2024-01-01T00:30:00.000000Z'
                        """;
                final String complexInOracle = complexInSql.replace("ts IN", "nts IN").replace("ts >=", "nts >=");
                assertMatchesOracle(complexInSql, complexInOracle);
                assertQuery(complexInSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_edge")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                2\t2024-01-01T00:59:59.999999Z
                                3\t2024-01-01T01:30:00.000000Z
                                4\t2024-01-02T00:00:00.000000Z
                                5\t2024-01-02T00:45:00.000000Z
                                6\t2024-01-02T01:15:00.000000Z
                                8\t2024-01-03T00:30:00.000000Z
                                9\t2024-01-04T00:30:00.000000Z
                                """);

                // Negated NOT IN with descending, overlapping, adjacent, duplicate, and bracket-expanded
                // tick intervals, points, NULL, empty tick interval, and sub-microsecond constant.
                final String complexNotInSql = """
                        SELECT v, ts FROM t_in_edge
                        WHERE ts NOT IN (
                            '2024-01-[02,04];1h',
                            '2024-01-04;1h',
                            '2024-01-04;1h',
                            '2024-01-02T01:00;1h',
                            '2024-01-02T00:30;1h',
                            '2024-01-02;1h',
                            '2024-01-01T00:59:59.999999Z',
                            '2024-01-02#Mon',
                            '2024-01-02T02:30:00.0000001Z',
                            NULL
                        ) AND ts >= '2024-01-01'
                        """;
                final String complexNotInOracle = complexNotInSql.replace("ts NOT IN", "nts NOT IN").replace("ts >=", "nts >=");
                assertMatchesOracle(complexNotInSql, complexNotInOracle);
                assertQuery(complexNotInSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_edge")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                1\t2024-01-01T00:00:00.000000Z
                                3\t2024-01-01T01:30:00.000000Z
                                7\t2024-01-02T02:30:00.000000Z
                                8\t2024-01-03T00:30:00.000000Z
                                10\t2024-01-05T00:30:00.000000Z
                                """);

                // Sub-microsecond constant beside a tick interval in NOT IN: TemporalLiteralBinder
                // retains the sub-microsecond constant to avoid leaving a single STRING member,
                // and IntervalExtractor skips it via isExactTimestampElement() == false.
                final String subMicroNotInSql = "SELECT v, ts FROM t_in_edge WHERE ts NOT IN ('2024-01-01T00:00:00.0000001Z', '2024-01-02;1h') AND ts >= '2024-01-01'";
                final String subMicroNotInOracle = "SELECT v, ts FROM t_in_edge WHERE nts NOT IN ('2024-01-01T00:00:00.0000001Z', '2024-01-02;1h') AND nts >= '2024-01-01'";
                assertMatchesOracle(subMicroNotInSql, subMicroNotInOracle);
                assertQuery(subMicroNotInSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_edge")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-01T00:59:59.999999Z
                                3\t2024-01-01T01:30:00.000000Z
                                6\t2024-01-02T01:15:00.000000Z
                                7\t2024-01-02T02:30:00.000000Z
                                8\t2024-01-03T00:30:00.000000Z
                                9\t2024-01-04T00:30:00.000000Z
                                10\t2024-01-05T00:30:00.000000Z
                                """);

                // All-unmatchable NOT IN (empty tick interval + sub-microsecond constant):
                // TemporalLiteralBinder folds the IN predicate to false (and NOT IN to true) at bind
                // time before IntervalExtractor runs, yielding a full frame scan with no filter.
                final String unmatchableNotInSql = "SELECT v, ts FROM t_in_edge WHERE ts NOT IN ('2024-01-02#Mon', '2024-01-01T00:00:00.0000001Z')";
                final String unmatchableNotInOracle = "SELECT v, ts FROM t_in_edge WHERE nts NOT IN ('2024-01-02#Mon', '2024-01-01T00:00:00.0000001Z')";
                final String allEdgeRows = """
                        v\tts
                        1\t2024-01-01T00:00:00.000000Z
                        2\t2024-01-01T00:59:59.999999Z
                        3\t2024-01-01T01:30:00.000000Z
                        4\t2024-01-02T00:00:00.000000Z
                        5\t2024-01-02T00:45:00.000000Z
                        6\t2024-01-02T01:15:00.000000Z
                        7\t2024-01-02T02:30:00.000000Z
                        8\t2024-01-03T00:30:00.000000Z
                        9\t2024-01-04T00:30:00.000000Z
                        10\t2024-01-05T00:30:00.000000Z
                        """;
                assertMatchesOracle(unmatchableNotInSql, unmatchableNotInOracle);
                assertQuery(unmatchableNotInSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanContaining("Frame forward scan on: t_in_edge")
                        .withPlanNotContaining("Interval forward scan", "Filter", "filter:")
                        .returns(allEdgeRows);

                // All-NULL NOT IN reaches IntervalExtractor.intersectIn with isNullIncluded=true,
                // subtracting [LONG_NULL, LONG_NULL] so the scan interval excludes MIN rather than
                // spanning ("MIN","MAX").
                final String[] allNullNotInTemplates = {
                        "SELECT v, ts FROM t_in_edge WHERE %s NOT IN (NULL, NULL)",
                        "SELECT v, ts FROM t_in_edge WHERE %s NOT IN ('2024-01-02#Mon', NULL)"
                };
                for (String template : allNullNotInTemplates) {
                    final String sql = template.replace("%s", "ts");
                    final String oracleSql = template.replace("%s", "nts");
                    assertMatchesOracle(sql, oracleSql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlan("""
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t_in_edge
                                          intervals: [("-290308-12-21T19:59:05.224193Z","MAX")]
                                    """)
                            .returns(allEdgeRows);
                }

                // Standalone all-NULL IN (no outer filter) reaches the static intersectIn path with
                // isNullIncluded=false and collapses directly to Empty table rather than scanning ["MIN","MIN"].
                final String[] standaloneNullInTemplates = {
                        "SELECT v, ts FROM t_in_edge WHERE %s IN (NULL, NULL)",
                        "SELECT v, ts FROM t_in_edge WHERE %s IN ('2024-01-02#Mon', NULL)"
                };
                for (String template : standaloneNullInTemplates) {
                    final String sql = template.replace("%s", "ts");
                    final String oracleSql = template.replace("%s", "nts");
                    assertMatchesOracle(sql, oracleSql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlan("Empty table\n")
                            .returns("v\tts\n");
                }

                // Disjoint static multi-element IN + static outer filter (with and without a residual
                // filter) sets isIntrinsicFalse on the static IN branch and folds to Empty table.
                final String[] disjointStaticInTemplates = {
                        "SELECT v, ts FROM t_in_edge WHERE %s IN ('2024-01-01;1h', '2024-01-02;1h') AND %s >= '2024-01-05'",
                        "SELECT v, ts FROM t_in_edge WHERE %s IN ('2024-01-01;1h', '2024-01-02;1h') AND %s >= '2024-01-05' AND v = 10"
                };
                for (String template : disjointStaticInTemplates) {
                    final String sql = template.replace("%s", "ts");
                    final String oracleSql = template.replace("%s", "nts");
                    assertMatchesOracle(sql, oracleSql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlan("Empty table\n")
                            .returns("v\tts\n");
                }

                // NOT IN that eliminates the entire outer range collapses to Empty table when evaluated last.
                final String notInCollapseSql = "SELECT v, ts FROM t_in_edge WHERE ts NOT IN ('2024-01-02T01:00;1h', '2024-01-02;1h') AND ts >= '2024-01-02' AND ts < '2024-01-02T02:00:00'";
                final String notInCollapseOracle = "SELECT v, ts FROM t_in_edge WHERE nts NOT IN ('2024-01-02T01:00;1h', '2024-01-02;1h') AND nts >= '2024-01-02' AND nts < '2024-01-02T02:00:00'";
                assertMatchesOracle(notInCollapseSql, notInCollapseOracle);
                assertQuery(notInCollapseSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("Empty table\n")
                        .returns("v\tts\n");

                // Single-partition static IN combined with dynamic outer filter promotes through
                // inBuilder and preserves the static upper bound.
                final String singlePartDynSql = "SELECT v, ts FROM t_in_edge WHERE ts IN ('2024-01-02T02:00;1h', '2024-01-02;1h') AND ts >= $1";
                final String singlePartDynOracle = "SELECT v, ts FROM t_in_edge WHERE nts IN ('2024-01-02T02:00;1h', '2024-01-02;1h') AND nts >= $1";
                assertFactoryMatchesNonDesignatedOracle(
                        singlePartDynSql,
                        singlePartDynOracle,
                        new long[][]{{t2Start}, {t2Mid}, {t5}, {Numbers.LONG_NULL}}
                );
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t2Mid);
                assertQuery(singlePartDynSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_edge")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                7\t2024-01-02T02:30:00.000000Z
                                """);

                // Nested OR subtree with descending tick IN on one branch and interleaved tick + dynamic
                // bind variable on the other branch.
                final String orNestedSql = """
                        SELECT v, ts FROM t_in_edge
                        WHERE (ts >= '2024-01-02T00:30:00Z' AND ts IN ('2024-01-04;1h', '2024-01-02;1h', '2024-01-01;1h'))
                           OR (ts >= $1 AND ts IN ('2024-01-03;1h', '2024-01-01T01:00;1h', $2))
                        """;
                final String orNestedOracle = """
                        SELECT v, ts FROM t_in_edge
                        WHERE (nts >= '2024-01-02T00:30:00Z' AND nts IN ('2024-01-04;1h', '2024-01-02;1h', '2024-01-01;1h'))
                           OR (nts >= $1 AND nts IN ('2024-01-03;1h', '2024-01-01T01:00;1h', $2))
                        """;
                assertFactoryMatchesNonDesignatedOracle(
                        orNestedSql,
                        orNestedOracle,
                        new long[][]{{t2Start, t5}, {t2Mid, t2Start}, {Numbers.LONG_NULL, t5}}
                );
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, t2Start);
                bindVariableService.setTimestamp(1, t5);
                assertQuery(orNestedSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_in_edge")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                v\tts
                                5\t2024-01-02T00:45:00.000000Z
                                8\t2024-01-03T00:30:00.000000Z
                                9\t2024-01-04T00:30:00.000000Z
                                10\t2024-01-05T00:30:00.000000Z
                                """);

                // Projected dateadd offset over descending tick-expression IN and outer range.
                final String offsetSql = """
                        SELECT shifted, v FROM (
                            SELECT dateadd('h', 1, ts) AS shifted, v FROM t_in_edge
                        ) WHERE shifted IN ('2024-01-04T01:00;1h', '2024-01-02T01:00;1h', '2024-01-03T01:30:00.000000Z')
                          AND shifted >= '2024-01-02T01:30:00.000000Z'
                        """;
                final String offsetOracle = """
                        SELECT shifted, v FROM (
                            SELECT dateadd('h', 1, nts) AS shifted, v FROM t_in_edge
                        ) WHERE shifted IN ('2024-01-04T01:00;1h', '2024-01-02T01:00;1h', '2024-01-03T01:30:00.000000Z')
                          AND shifted >= '2024-01-02T01:30:00.000000Z'
                        """;
                assertMatchesOracle(offsetSql, offsetOracle);
                assertQuery(offsetSql)
                        .noLeakCheck()
                        .timestamp("shifted")
                        .withPlanContaining("Interval forward scan on: t_in_edge")
                        .withPlanNotContaining("Filter", "filter:")
                        .returns("""
                                shifted\tv
                                2024-01-02T01:45:00.000000Z\t5
                                2024-01-03T01:30:00.000000Z\t8
                                2024-01-04T01:30:00.000000Z\t9
                                """);
            }

            // Indexed SYMBOL single-partition ORDER BY sym with static multi-element IN + dynamic
            // outer filter: intervals.isStatic() is false after ts >= $1, so intersectIn promotes
            // through inBuilder and preserves the single-partition static upper bound, avoiding
            // Encode sort light in favor of DeferredSingleSymbolFilterPageFrame.
            execute("CREATE TABLE t_in_idx (sym SYMBOL INDEX, v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_in_idx VALUES
                        ('A', 1, '2024-01-01T00:30:00.000000Z', '2024-01-01T00:30:00.000000Z'),
                        ('A', 2, '2024-01-02T00:45:00.000000Z', '2024-01-02T00:45:00.000000Z'),
                        ('B', 3, '2024-01-02T01:15:00.000000Z', '2024-01-02T01:15:00.000000Z'),
                        ('A', 4, '2024-01-02T02:30:00.000000Z', '2024-01-02T02:30:00.000000Z'),
                        ('B', 5, '2024-01-02T02:45:00.000000Z', '2024-01-02T02:45:00.000000Z'),
                        ('A', 6, '2024-01-03T00:30:00.000000Z', '2024-01-03T00:30:00.000000Z')
                    """);
            final String singlePartIdxSql = """
                    SELECT sym, v, ts
                    FROM t_in_idx
                    WHERE sym = 'A'
                      AND ts IN ('2024-01-02T02:00;1h', '2024-01-02;1h')
                      AND ts >= $1
                    ORDER BY sym
                    """;
            final String singlePartIdxOracle = """
                    SELECT sym, v, ts
                    FROM t_in_idx
                    WHERE sym = 'A'
                      AND nts IN ('2024-01-02T02:00;1h', '2024-01-02;1h')
                      AND nts >= $1
                    ORDER BY sym
                    """;
            assertFactoryMatchesNonDesignatedOracle(
                    singlePartIdxSql,
                    singlePartIdxOracle,
                    new long[][]{{t2Start}, {t2Mid}, {t5}, {Numbers.LONG_NULL}}
            );
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, t2Start);
            assertQuery(singlePartIdxSql)
                    .noLeakCheck()
                    .withPlan("""
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: sym deferred: true
                                  filter: sym='A'
                                Interval forward scan on: t_in_idx
                                  intervals: [("2024-01-02T00:00:00.000000Z","2024-01-02T00:59:59.999999Z"),("2024-01-02T02:00:00.000000Z","2024-01-02T02:59:59.999999Z")]
                            """)
                    .returns("""
                            sym\tv\tts
                            A\t2\t2024-01-02T00:45:00.000000Z
                            A\t4\t2024-01-02T02:30:00.000000Z
                            """);

            // TIMESTAMP_NS descending/overlapping tick intervals + nanosecond points + NOT IN.
            execute("CREATE TABLE t_in_edge_ns (v INT, ts TIMESTAMP_NS, nts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_in_edge_ns VALUES
                        (1, '2024-01-01T00:30:00.000000100Z', '2024-01-01T00:30:00.000000100Z'),
                        (2, '2024-01-02T00:45:00.000000200Z', '2024-01-02T00:45:00.000000200Z'),
                        (3, '2024-01-02T01:15:00.000000300Z', '2024-01-02T01:15:00.000000300Z'),
                        (4, '2024-01-03T00:30:00.000000400Z', '2024-01-03T00:30:00.000000400Z')
                    """);
            final String nsDescInSql = "SELECT v, ts FROM t_in_edge_ns WHERE ts IN ('2024-01-03;1h', '2024-01-02T00:30;1h', '2024-01-02;1h', '2024-01-01T00:30:00.000000100Z') AND ts >= '2024-01-02'";
            final String nsDescInOracle = "SELECT v, ts FROM t_in_edge_ns WHERE nts IN ('2024-01-03;1h', '2024-01-02T00:30;1h', '2024-01-02;1h', '2024-01-01T00:30:00.000000100Z') AND nts >= '2024-01-02'";
            assertMatchesOracle(nsDescInSql, nsDescInOracle);
            assertQuery(nsDescInSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_in_edge_ns")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            2\t2024-01-02T00:45:00.000000200Z
                            3\t2024-01-02T01:15:00.000000300Z
                            4\t2024-01-03T00:30:00.000000400Z
                            """);

            final String nsNotInSql = "SELECT v, ts FROM t_in_edge_ns WHERE ts NOT IN ('2024-01-03;1h', '2024-01-02T00:30;30m', '2024-01-02;1h', '2024-01-01T00:30:00.000000100Z') AND ts >= '2024-01-01'";
            final String nsNotInOracle = "SELECT v, ts FROM t_in_edge_ns WHERE nts NOT IN ('2024-01-03;1h', '2024-01-02T00:30;30m', '2024-01-02;1h', '2024-01-01T00:30:00.000000100Z') AND nts >= '2024-01-01'";
            assertMatchesOracle(nsNotInSql, nsNotInOracle);
            assertQuery(nsNotInSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_in_edge_ns")
                    .withPlanNotContaining("Filter", "filter:")
                    .returns("""
                            v\tts
                            3\t2024-01-02T01:15:00.000000300Z
                            """);
        });
    }

    private static FilterPlan findScanFilter(LogicalPlan plan) {
        if (plan instanceof FilterPlan filter && filter.inputAt(0) instanceof ScanPlan) {
            return filter;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final FilterPlan filter = findScanFilter(plan.inputAt(i));
            if (filter != null) {
                return filter;
            }
        }
        return null;
    }

    private static String generateRandomExpr(Rnd rnd, String[] dates, String[] days, int depth) {
        if (depth >= 3 || (depth > 0 && rnd.nextInt(10) < 4)) {
            return generateRandomLeaf(rnd, dates, days);
        }
        final boolean isOr = rnd.nextBoolean();
        final int branches = 2 + rnd.nextInt(2);
        final StringSink sb = new StringSink();
        sb.put('(');
        for (int i = 0; i < branches; i++) {
            if (i > 0) {
                sb.put(isOr ? " OR " : " AND ");
            }
            sb.put(generateRandomExpr(rnd, dates, days, depth + 1));
        }
        sb.put(')');
        return sb.toString();
    }

    private static String generateRandomLeaf(Rnd rnd, String[] dates, String[] days) {
        final String d1 = dates[rnd.nextInt(dates.length)];
        final String d2 = dates[rnd.nextInt(dates.length)];
        final String day = days[rnd.nextInt(days.length)];
        return switch (rnd.nextInt(15)) {
            case 0 -> "ts = '" + d1 + "'";
            case 1 -> "ts != '" + d1 + "'";
            case 2 -> "ts < '" + d1 + "'";
            case 3 -> "ts <= '" + d1 + "'";
            case 4 -> "ts > '" + d1 + "'";
            case 5 -> "ts >= '" + d1 + "'";
            case 6 -> "ts BETWEEN '" + d1 + "' AND '" + d2 + "'";
            case 7 -> "ts NOT BETWEEN '" + d1 + "' AND '" + d2 + "'";
            case 8 -> "ts IN '" + day + "'";
            case 9 -> "ts IN ('" + d1 + "', '" + d2 + "')";
            case 10 -> "ts NOT IN ('" + d1 + "', '" + d2 + "')";
            case 11 -> "sym = '" + (rnd.nextBoolean() ? "A" : "B") + "'";
            case 12 -> "ts >= $" + (1 + rnd.nextInt(3));
            case 13 -> "date_trunc('day', ts) = '" + day + "'";
            default -> "to_timezone(ts, '+02:00') >= '" + d1 + "'";
        };
    }

    private void assertBatchedInExtraction(
            SqlCompilerImpl compiler,
            FunctionBindingHarness harness,
            CountingIntervalExtractor extractor,
            IntervalOpCounters counters,
            IntervalBoundSource bindSource,
            String sql,
            int expectedIntersectCalls,
            int expectedUnionCalls,
            int expectedSubtractCalls,
            int expectedCalculatedLongs,
            int expectedDynamicRangeSize
    ) throws Exception {
        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            final FilterPlan filter = findScanFilter(compiler.getPlanForTesting());
            Assert.assertNotNull(filter);
            final ScanPlan scan = (ScanPlan) filter.inputAt(0);
            counters.reset();
            final BoundExpression residual = extractor.extract(
                    filter.getPredicate(),
                    scan.getNativeTimestampColumnId(),
                    scan.getOutput(),
                    false,
                    bindSource,
                    harness.getRewriter(),
                    0,
                    sqlExecutionContext
            );
            Assert.assertNull(residual);
            Assert.assertEquals("intersectIntervals calls", expectedIntersectCalls, counters.intersectIntervalsCalls);
            Assert.assertEquals("unionIntervals calls", expectedUnionCalls, counters.unionIntervalsCalls);
            Assert.assertEquals("subtractIntervals calls", expectedSubtractCalls, counters.subtractIntervalsCalls);
            try (RuntimeIntrinsicIntervalModel model = extractor.build(PartitionBy.DAY)) {
                Assert.assertNotNull(model);
                final LongList calculated = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals("calculated interval longs", expectedCalculatedLongs, calculated.size());
                if (expectedDynamicRangeSize >= 0) {
                    Assert.assertEquals(
                            "dynamicRangeList size",
                            expectedDynamicRangeSize,
                            ((RuntimeIntervalModel) model).getDynamicRangeList().size()
                    );
                }
            } finally {
                extractor.clear();
            }
        }
    }

    private void assertCompiledFactoriesEqual(RecordCursorFactory oracle, RecordCursorFactory actual) throws SqlException {
        try (
                RecordCursor expected = oracle.getCursor(sqlExecutionContext);
                RecordCursor got = actual.getCursor(sqlExecutionContext)
        ) {
            TestUtils.assertEquals(expected, oracle.getMetadata(), got, actual.getMetadata(), false);
        }
    }

    private void assertCursorCount(RecordCursorFactory factory, int expectedRows) throws SqlException {
        int count = 0;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                cursor.getRecord();
                count++;
            }
        }
        Assert.assertEquals(expectedRows, count);
    }

    private void assertCursorRows(RecordCursorFactory factory, CharSequence expected) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            assertCursor(expected, cursor, factory.getMetadata(), true);
        }
    }

    private void assertFactoryMatchesNonDesignatedOracle(
            String actualSql,
            String oracleSql,
            long[][] bindCombinations
    ) throws Exception {
        bindVariableService.clear();
        for (int i = 0; i < bindCombinations[0].length; i++) {
            bindVariableService.setTimestamp(i, bindCombinations[0][i]);
        }
        try (
                RecordCursorFactory actual = select(actualSql);
                RecordCursorFactory oracle = select(oracleSql)
        ) {
            assertOracleHasNoIntervalScan(oracle, oracleSql);
            for (long[] combo : bindCombinations) {
                for (int i = 0; i < combo.length; i++) {
                    bindVariableService.setTimestamp(i, combo[i]);
                }
                assertCompiledFactoriesEqual(oracle, actual);
            }
        }
    }

    private void assertMatchesOracle(String actualSql, String oracleSql) throws Exception {
        try (
                RecordCursorFactory oracle = select(oracleSql);
                RecordCursorFactory actual = select(actualSql)
        ) {
            assertOracleHasNoIntervalScan(oracle, oracleSql);
            assertCompiledFactoriesEqual(oracle, actual);
        }
    }

    private void assertMatchesOracleOn(String tableName, String whereExpr) throws Exception {
        final String actualSql = "SELECT v, ts FROM " + tableName + " WHERE " + whereExpr;
        final String oracleSql = "SELECT v, ts FROM " + tableName + " WHERE (" + whereExpr + ") OR " + FULL_SCAN_ORACLE_DISJUNCT;
        assertMatchesOracle(actualSql, oracleSql);
    }

    private void assertOracleHasNoIntervalScan(RecordCursorFactory oracle, String oracleSql) {
        final String plan = planText(oracle);
        Assert.assertFalse(
                "oracle query unexpectedly used interval pruning:\n" + oracleSql + "\nplan:\n" + plan,
                Chars.contains(plan, "Interval forward scan")
                        || Chars.contains(plan, "Interval backward scan")
                        || Chars.contains(plan, "Empty table")
                        || Chars.contains(plan, "CoveringIndex")
        );
    }

    private void assertSameCompileFailure(String actualSql, String oracleSql) {
        String oracleMsg = null;
        try {
            try (RecordCursorFactory ignored = select(oracleSql)) {
                Assert.fail("expected oracle SQL to fail: " + oracleSql);
            }
        } catch (SqlException e) {
            oracleMsg = e.getFlyweightMessage().toString();
        }
        try {
            try (RecordCursorFactory ignored = select(actualSql)) {
                Assert.fail("expected actual SQL to fail identically to oracle (" + oracleMsg + "): " + actualSql);
            }
        } catch (SqlException e) {
            Assert.assertEquals("error mismatch for: " + actualSql, oracleMsg, e.getFlyweightMessage().toString());
        }
    }

    private void createStandardTable(String name, String partitionBy, String tsType) throws SqlException {
        execute("CREATE TABLE " + name + " (sym SYMBOL, v INT, ts " + tsType + ") TIMESTAMP(ts) PARTITION BY " + partitionBy);
        execute("INSERT INTO " + name + " VALUES " +
                "('A', 1, '2024-01-01T00:00:00.000000Z')," +
                "('B', 2, '2024-01-01T12:00:00.000000Z')," +
                "('A', 3, '2024-01-02T00:00:00.000000Z')," +
                "('B', 4, '2024-01-02T12:00:00.000000Z')," +
                "('A', 5, '2024-01-03T00:00:00.000000Z')," +
                "('B', 6, '2024-01-03T12:00:00.000000Z')," +
                "('A', 7, '2024-01-04T00:00:00.000000Z')," +
                "('B', 8, '2024-01-04T12:00:00.000000Z')," +
                "('A', 9, '2024-01-05T00:00:00.000000Z')," +
                "('B', 10, '2024-01-05T12:00:00.000000Z')," +
                "('A', 11, '2024-01-06T00:00:00.000000Z')," +
                "('B', 12, '2024-01-06T12:00:00.000000Z')");
    }

    private void createStandardTableWithNonDesignatedColumn(String name) throws SqlException {
        execute("CREATE TABLE " + name + " (sym SYMBOL, v INT, ts TIMESTAMP, nts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO\s""" + name + """
                 VALUES
                    ('A', 1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                    ('B', 2, '2024-01-01T12:00:00.000000Z', '2024-01-01T12:00:00.000000Z'),
                    ('A', 3, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z'),
                    ('B', 4, '2024-01-02T12:00:00.000000Z', '2024-01-02T12:00:00.000000Z'),
                    ('A', 5, '2024-01-03T00:00:00.000000Z', '2024-01-03T00:00:00.000000Z'),
                    ('B', 6, '2024-01-03T12:00:00.000000Z', '2024-01-03T12:00:00.000000Z'),
                    ('A', 7, '2024-01-04T00:00:00.000000Z', '2024-01-04T00:00:00.000000Z'),
                    ('B', 8, '2024-01-04T12:00:00.000000Z', '2024-01-04T12:00:00.000000Z'),
                    ('A', 9, '2024-01-05T00:00:00.000000Z', '2024-01-05T00:00:00.000000Z'),
                    ('B', 10, '2024-01-05T12:00:00.000000Z', '2024-01-05T12:00:00.000000Z'),
                    ('A', 11, '2024-01-06T00:00:00.000000Z', '2024-01-06T00:00:00.000000Z'),
                    ('B', 12, '2024-01-06T12:00:00.000000Z', '2024-01-06T12:00:00.000000Z')
                """);
    }

    private static final class CountingIntervalExtractor extends IntervalExtractor {
        private final IntervalOpCounters counters;

        CountingIntervalExtractor(CairoConfiguration configuration, IntervalOpCounters counters) {
            super(configuration, new CountingIntervalModelBuilder(counters));
            this.counters = counters;
        }

        @Override
        protected RuntimeIntervalModelBuilder newIntervalModelBuilder() {
            return new CountingIntervalModelBuilder(counters);
        }
    }

    private static final class CountingIntervalModelBuilder extends RuntimeIntervalModelBuilder {
        private final IntervalOpCounters counters;

        CountingIntervalModelBuilder(IntervalOpCounters counters) {
            this.counters = counters;
        }

        @Override
        public void intersectIntervals(LongList intervals) {
            counters.intersectIntervalsCalls++;
            super.intersectIntervals(intervals);
        }

        @Override
        public void subtractIntervals(LongList intervals) {
            counters.subtractIntervalsCalls++;
            super.subtractIntervals(intervals);
        }

        @Override
        public void unionIntervals(LongList intervals) {
            counters.unionIntervalsCalls++;
            super.unionIntervals(intervals);
        }
    }

    private static final class IntervalOpCounters {
        int intersectIntervalsCalls;
        int subtractIntervalsCalls;
        int unionIntervalsCalls;

        void reset() {
            intersectIntervalsCalls = 0;
            subtractIntervalsCalls = 0;
            unionIntervalsCalls = 0;
        }
    }
}
