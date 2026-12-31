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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Verifies the batch operators that read expressions computed by the Rust expression engine: the arguments of
 * aggregates and windows, the keys of joins and partitions, and the predicate of a latest read. Checks serial vs.
 * parallel execution, factory reuse across two opens, expression vs. materialized-column equivalence, and exact
 * independently computed reference expectations.
 */
public class NativeOperatorTest extends AbstractCairoTest {
    private static final BigDecimal DEC_FIVE = new BigDecimal("3.0517578125");
    private static final BigDecimal DEC_LARGE = new BigDecimal("9999999999999999.9900000000");
    private static final BigDecimal DEC_SMALL = new BigDecimal("1.2500000000");
    // each column of the table numbers() creates holds small numbers, or what holds them in its type
    private static final String[] NUMBERS = {
            "b", "sh", "c", "i", "l", "f", "d", "dt", "ts", "tn", "str", "v", "sy", "d8", "d16", "d32", "d64", "d128", "d256", "bo"
    };
    // the variances, covariances, correlations and regressions
    private static final Pattern STATISTIC = Pattern.compile("(stddev|var|covar|corr|regr)(_|\\()");
    private final List<String> mismatches = new ArrayList<>();
    private final AtomicInteger programs = new AtomicInteger();
    private int compared;
    private QueryEngine previousEngine;

    @Before
    public void installHooks() {
        previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        programs.set(0);
        compared = 0;
        mismatches.clear();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
            }

            @Override
            public void onNativeProgram() {
                programs.incrementAndGet();
            }
        });
    }

    @After
    @Override
    public void tearDown() throws Exception {
        engine.getBatchTestHooks().setCompileObserver(null);
        sqlExecutionContext.setQueryEngine(previousEngine);
        super.tearDown();
    }

    @Test
    public void testAggregateArgumentConversions() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            createNumbersMasked();
            final String[] aggregates = {
                    "sum(%s)", "avg(%s)", "min(%s)", "max(%s)", "count(%s)", "first(%s)", "last(%s)", "first_not_null(%s)", "last_not_null(%s)",
                    "count_distinct(%s)", "ksum(%s)", "nsum(%s)", "stddev_samp(%s)", "var_pop(%s)", "geomean(%s)", "corr(%s, d)", "corr(d, %s)",
                    "covar_pop(%s, l)", "arg_max(%s, l)", "arg_max(%s, ts)", "arg_max(%s, d)", "arg_max(d, %s)", "arg_min(ts, %s)", "arg_min(%s, d)",
                    "bit_and(%s)", "bit_xor(%s)", "string_agg(%s, ',')", "string_distinct_agg(%s, ',')", "mode(%s)", "vwap(%s, d)", "vwap(d, %s)",
                    "approx_count_distinct(%s)", "weighted_avg(%s, d)", "bool_or(%s)"
            };
            for (String aggregate : aggregates) {
                for (String column : NUMBERS) {
                    final String directCall = aggregate.formatted(column);
                    final String maskedExpr = "CASE WHEN x % 5 = 0 THEN NULL ELSE " + column + " END";
                    final String maskedCall = aggregate.formatted(maskedExpr);
                    final String storedMaskedCall = aggregate.formatted("m_" + column);
                    final boolean isStatistic = STATISTIC.matcher(directCall).lookingAt();
                    runBatchAndCheck("SELECT " + directCall + " a FROM numbers", isStatistic);
                    runBatchAndCheck("SELECT k, " + directCall + " a FROM numbers ORDER BY k", isStatistic);
                    assertMatchesStored("SELECT " + maskedCall + " a FROM numbers", "SELECT " + storedMaskedCall + " a FROM numbers_masked", isStatistic);
                    assertMatchesStored("SELECT k, " + maskedCall + " a FROM numbers ORDER BY k", "SELECT k, " + storedMaskedCall + " a FROM numbers_masked ORDER BY k", isStatistic);
                }
            }
            verifyIndependentAggregates();
            assertNoMismatches();
            Assert.assertTrue(String.valueOf(compared), compared > 1_000);
        });
    }

    @Test
    public void testAggregateSymbolArguments() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            final String[] symbols = {
                    "(l % 4)::SYMBOL",
                    "CASE WHEN l > 5 THEN sy ELSE 'none'::SYMBOL END",
                    "concat('k', l % 3)::SYMBOL",
                    "NULL::SYMBOL"
            };
            final String[] aggregates = {
                    "first", "last", "first_not_null", "last_not_null", "count", "count_distinct",
                    "mode", "approx_count_distinct", "min", "max"
            };
            final String[][] symValues = new String[symbols.length][60];
            final String[] syCol = new String[60];
            for (int x = 1; x <= 60; x++) {
                final long l = numL(x);
                final String sy = numSy(x);
                syCol[x - 1] = sy;
                symValues[0][x - 1] = l == Numbers.LONG_NULL ? null : String.valueOf(l % 4);
                symValues[1][x - 1] = (l != Numbers.LONG_NULL && l > 5) ? sy : "none";
                symValues[2][x - 1] = l == Numbers.LONG_NULL ? "knull" : "k" + (l % 3);
                symValues[3][x - 1] = null;
            }
            for (int si = 0; si < symbols.length; si++) {
                final String symbol = symbols[si];
                final String[] vals = symValues[si];
                for (String aggregate : aggregates) {
                    final String call = aggregate + "(" + symbol + ")";
                    final String q0 = "SELECT " + call + " a FROM numbers";
                    final String q1 = "SELECT k, " + call + " a, " + aggregate + "(sy) b FROM numbers ORDER BY k";
                    final String q2 = "SELECT a, count() FROM (SELECT x, " + call + " a FROM numbers) ORDER BY a";
                    final String q3 = "SELECT ts, " + call + " a FROM numbers SAMPLE BY 1m";
                    if ("mode".equals(aggregate)) {
                        verifySymbolModeQuery(q0, vals, 0);
                        verifySymbolModeQuery(q1, vals, 1);
                        verifySymbolModeQuery(q2, vals, 2);
                        verifySymbolModeQuery(q3, vals, 3);
                    } else if ("approx_count_distinct".equals(aggregate)) {
                        if (si == 1) {
                            // CASE over SYMBOL + 'none'::SYMBOL returns STRING; approx_count_distinct casts STRING -> LONG and rejects 'none'.
                            assertFails(q0);
                            assertFails(q1);
                            assertFails(q2);
                            assertFails(q3);
                        } else {
                            verifySymbolApproxDistinct(q0, vals, 0);
                            verifySymbolApproxDistinct(q1, vals, 1);
                            verifySymbolApproxDistinct(q2, vals, 2);
                            verifySymbolApproxDistinct(q3, vals, 3);
                        }
                    } else {
                        assertExpected(q0, expectedSymbolAggKeyless(aggregate, vals), false);
                        assertExpected(q1, expectedSymbolAggByK(aggregate, vals, syCol), false);
                        assertExpected(q2, expectedSymbolAggByXCount(aggregate, vals), false);
                        assertExpected(q3, expectedSymbolAggSampleBy1m(aggregate, vals), false);
                    }
                }
            }
            assertNoMismatches();
        });
    }

    @Test
    public void testDemandedArguments() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            // a value that can fail is computed where its aggregate reads it alone: the last row of each group fails, a row
            // in the middle, or one that a FILTER or a WHERE drops
            execute("CREATE TABLE dec AS (SELECT x, x % 7 k, (x * 1_000_000)::TIMESTAMP ts, (CASE WHEN x IN (703, 1_500) THEN 9999999999999999.99m "
                    + "WHEN x % 10 = 0 THEN NULL ELSE 1.25m END)::DECIMAL(18, 2) m FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] values = {"m * m * m * m * m", "(m * m * m * m * m)::STRING", "(m * m * m * m * m)::DOUBLE", "coalesce(m, m * m * m * m * m)"};
            final String[] aggregates = {"first", "last", "first_not_null", "last_not_null", "min", "max", "sum", "count", "count_distinct"};
            for (int vi = 0; vi < values.length; vi++) {
                final String value = values[vi];
                final boolean overflows = vi != 3;
                for (String aggregate : aggregates) {
                    final String call = aggregate + "(" + value + ")";
                    // count_distinct group-by factories only cover STRING here (vi == 1), not DECIMAL or DOUBLE.
                    final boolean isUnsupportedCountDistinct = vi != 1 && "count_distinct".equals(aggregate);
                    final boolean isFirst = "first".equals(aggregate);
                    final boolean isLast = "last".equals(aggregate);

                    // 1. Keyless over all 3_000 rows: first() reads row 1 alone, last() reads row 3_000 alone;
                    //    first_not_null/last_not_null/min/max/sum/count/count_distinct evaluate every row and hit 703/1_500.
                    //    Single keyless count_distinct(...) without WHERE/SAMPLE BY rewrites to DISTINCT + count(),
                    //    so non-overflowing DECIMAL (vi == 3) succeeds.
                    final String qAll = "SELECT " + call + " a FROM dec";
                    if (overflows && !isFirst && !isLast) {
                        assertFails(qAll);
                    } else {
                        assertExpected(qAll, expectedDemandedKeyless(vi, aggregate, 3_000), false);
                    }

                    // 2. WHERE x < 703 (never touches 703 or 1_500)
                    final String qUnder703 = "SELECT " + call + " a, max(x) b FROM dec WHERE x < 703";
                    if (isUnsupportedCountDistinct) {
                        assertFails(qUnder703);
                    } else {
                        assertExpected(qUnder703, expectedDemandedWhereUnder703(vi, aggregate), false);
                    }

                    // 3. Keyed by k = x % 7 ORDER BY k: only first() avoids evaluating 703/1_500
                    final String qByK = "SELECT k, " + call + " a FROM dec ORDER BY k";
                    if (isUnsupportedCountDistinct || (overflows && !isFirst)) {
                        assertFails(qByK);
                    } else {
                        assertExpected(qByK, expectedDemandedByK(vi, aggregate, 3_000), false);
                    }

                    // 4. Keyed with FILTER (WHERE x < 1_000) ORDER BY k: only first() avoids 703
                    final String qFilter = "SELECT k, " + call + " FILTER (WHERE x < 1_000) a FROM dec ORDER BY k";
                    if (isUnsupportedCountDistinct || (overflows && !isFirst)) {
                        assertFails(qFilter);
                    } else {
                        assertExpected(qFilter, expectedDemandedByK(vi, aggregate, 999), false);
                    }

                    // 5. SAMPLE BY 1m: 1_500 is the FIRST row of bucket 25 -> even first() overflows!
                    final String qSample = "SELECT ts, " + call + " a FROM dec SAMPLE BY 1m";
                    if (isUnsupportedCountDistinct || overflows) {
                        assertFails(qSample);
                    } else {
                        assertExpected(qSample, expectedDemandedSampleBy1m(vi, aggregate), false);
                    }

                    // 6. arg_max(val, x), arg_min(x, val)
                    // DECIMAL has no arg_max/arg_min overload (compile error); STRING/DOUBLE overflow on 703/1500.
                    assertFails("SELECT k, arg_max(" + value + ", x) a, arg_min(x, " + value + ") b FROM dec ORDER BY k");
                }
            }
            assertExpected("SELECT k, first(c::STRING::INT / 0) a, last(str::DOUBLE) b, first(v || 'x') c FROM numbers ORDER BY k",
                    """
                            k\ta\tb\tc
                            0\tnull\tnull\t3x
                            1\tnull\t8.0\t1x
                            2\tnull\t9.0\t2x
                            """, false);
            assertNoMismatches();
        });
    }

    @Test
    public void testJoinResidualsAndNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            execute("CREATE TABLE o AS (SELECT x % 40 id, CASE WHEN x % 3 = 0 THEN NULL ELSE (x % 10)::INT END i, CASE WHEN x % 4 = 0 THEN NULL "
                    + "ELSE (x % 10)::VARCHAR END v, (x % 10)::STRING::SYMBOL sy, x / 3.0 d, (x * 700_000)::TIMESTAMP ts FROM long_sequence(90)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            final String[] joins = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};
            for (int ji = 0; ji < joins.length; ji++) {
                final String join = joins[ji];
                assertExpected("SELECT n.x, o.id FROM numbers n " + join + " o ON n.i = o.i AND n.d * 2 > o.d - n.x ORDER BY n.x, o.id",
                        expectedRelationalJoin(ji, 0), false);
                assertExpected("SELECT n.x, o.id FROM numbers n " + join + " o ON n.i + 1 = o.i ORDER BY n.x, o.id",
                        expectedRelationalJoin(ji, 1), false);
                assertExpected("SELECT n.x, o.id FROM numbers n " + join + " o ON left(n.v, 1) = left(o.v, 1) AND length(n.str) + o.id > 5 ORDER BY n.x, o.id",
                        expectedRelationalJoin(ji, 2), false);
                assertExpected("SELECT n.x, o.id FROM numbers n " + join + " o ON n.sy = o.sy AND concat(n.v, o.v) <> '33' ORDER BY n.x, o.id",
                        expectedRelationalJoin(ji, 3), false);
                assertExpected("SELECT n.x, o.id FROM numbers n " + join + " o ON n.x + o.id < 7 ORDER BY n.x, o.id",
                        expectedRelationalJoin(ji, 4), false);
                // Explicit ::INT parses quietly to INT_NULL on non-numeric strings, so (o.v || 'z')::INT > 0 is always false.
                assertExpected("SELECT n.x, o.id FROM numbers n " + join + " o ON n.i = o.i AND (o.v || 'z')::INT > 0 ORDER BY n.x, o.id",
                        expectedRelationalJoin(ji, 5), false);
            }
            assertExpected("SELECT n.x, o.id FROM numbers n ASOF JOIN o ON (sy)", expectedAsofO(false), false);
            assertExpected("SELECT n.x, o.id FROM numbers n ASOF JOIN (o WHERE d * 2 > 7) o ON (sy)", expectedAsofO(true), false);
            assertExpected("SELECT n.x, o.id FROM numbers n LT JOIN o ON (i) WHERE o.d + n.x > 5", expectedLtO(), false);
            assertExpected("SELECT n.x, o.id FROM numbers n CROSS JOIN o WHERE n.x * o.id = 12 ORDER BY n.x, o.id", expectedCrossO(), false);
            assertNoMismatches();
        });
    }

    @Test
    public void testLatestPredicates() throws Exception {
        assertMemoryLeak(() -> {
            final String[] predicates = {
                    "l * 2 < 30_000",
                    "substring(v, 2, 1) = '3'",
                    "v || l = 'v2107'",
                    "l % 100 = 7 OR l IS NULL",
                    "l < 0",
                    "m * m * m * m * m > 1",
                    "m * m * m * m * m > 1 AND l < 15_000",
                    "l < (SELECT max(l) - 100 FROM lt)",
                    "sy::STRING || 'x' <> 's3x'",
                    "CASE WHEN l > 9_000 THEN sy END = 's3'"
            };
            final QueryResult[][] firstModeResults = new QueryResult[predicates.length][3];
            final String[] indexes = {"", " INDEX", " INDEX TYPE POSTING"};
            for (int mode = 0; mode < indexes.length; mode++) {
                execute("DROP TABLE IF EXISTS lt");
                execute("CREATE TABLE lt (ts TIMESTAMP, sy SYMBOL" + indexes[mode] + ", l LONG, v VARCHAR, m DECIMAL(18, 2)) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("INSERT INTO lt SELECT (x * 1_000_000)::TIMESTAMP, CASE WHEN x % 13 = 0 THEN NULL ELSE 's' || (x % 9) END, x, 'v' || (x % 5), "
                        + "CASE WHEN x = 19_990 THEN 9999999999999999.99m ELSE 1.25m END FROM long_sequence(20_000)");
                for (int pi = 0; pi < predicates.length; pi++) {
                    final String predicate = predicates[pi];
                    final String[] queries = {
                            "SELECT * FROM (SELECT * FROM lt WHERE " + predicate + " LATEST ON ts PARTITION BY sy) ORDER BY ts",
                            "SELECT * FROM (SELECT * FROM lt WHERE sy IN ('s1', 's4', 's8') AND " + predicate + " LATEST ON ts PARTITION BY sy) ORDER BY ts",
                            "SELECT sy, l FROM (lt LATEST ON ts PARTITION BY sy) WHERE " + predicate + " ORDER BY l"
                    };
                    for (int qi = 0; qi < queries.length; qi++) {
                        final QueryResult res = runBatchAndCheck(queries[qi], false);
                        if (mode == 0) {
                            firstModeResults[pi][qi] = res;
                        } else {
                            assertSameResult(queries[qi] + " [index=" + indexes[mode] + "]", firstModeResults[pi][qi], res, false);
                        }
                        final boolean mayOverflow = pi == 5 || pi == 6;
                        if (!mayOverflow || qi == 2 || (pi == 5 && qi == 1)) {
                            final String expected = expectedLatestPredicate(pi, qi);
                            if (res.error != null) {
                                mismatches.add(queries[qi] + " [index=" + indexes[mode] + "] unexpected error: " + res.error);
                            } else if (!expected.equals(res.output)) {
                                mismatches.add(queries[qi] + " [index=" + indexes[mode] + "] " + firstDifference(expected, res.output));
                            }
                        } else if (res.error == null) {
                            final String expected = expectedLatestPredicate(pi, qi);
                            if (!expected.equals(res.output)) {
                                mismatches.add(queries[qi] + " [index=" + indexes[mode] + "] " + firstDifference(expected, res.output));
                            }
                        }
                    }
                }
            }
            assertNoMismatches();
        });
    }

    @Test
    public void testProjectionReferences() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            // a column over an earlier one, over a renamed one, over several stages, and over none of the stages between
            assertExpected("SELECT x, x + 1 a, a * 2 b FROM numbers", expectedProjXAB(1, 60), false);
            assertExpected("SELECT x + 1 a, a b, b + a c, x d FROM numbers", expectedProjABCD(), false);
            assertExpected("SELECT x + 1 a, a b FROM numbers", expectedProjAB(), false);
            assertExpected("SELECT d + 1 a, a + i b, b * a c, c - l e, x % 3 f, f + e g FROM numbers", expectedProjArithmetic(), true);
            // Table columns b (BYTE) and c (CHAR) shadow earlier SELECT aliases b and c, so these fail to compile.
            assertFails("SELECT str || 'a' a, a || 'b' b, length(b) c, b::SYMBOL s, s || 'c' e FROM numbers");
            assertFails("SELECT CASE WHEN x % 2 = 0 THEN d64 END a, a + 1 b, a IS NULL c, bo AND c e FROM numbers");
            // Explicit ::DOUBLE parses quietly to NaN on 'z'; division by zero on DECIMAL throws.
            assertExpected("SELECT x, (CASE WHEN x = 40 THEN 'z' ELSE str END)::DOUBLE a, a + 1 b FROM numbers", expectedProjDoubleCast(), false);
            assertFails("SELECT x, x - 20 a, 100::DECIMAL(6, 2) / a b, b + 1 c FROM numbers");
            // under the stages that read a part of the rows or of the columns
            assertExpected("SELECT x, x + 1 a, a * 2 b FROM numbers LIMIT 3", expectedProjXAB(1, 3), false);
            assertExpected("SELECT x, x + 1 a, a * 2 b FROM numbers LIMIT -3", expectedProjXAB(58, 60), false);
            assertExpected("SELECT x, x + 1 a, a * 2 b FROM numbers ORDER BY d DESC, x LIMIT 7",
                    """
                            x\ta\tb
                            19\t20\t40
                            29\t30\t60
                            39\t40\t80
                            49\t50\t100
                            59\t60\t120
                            8\t9\t18
                            28\t29\t58
                            """, false);
            assertExpected("SELECT x, b FROM (SELECT x, x + 1 a, a * 2 b FROM numbers) WHERE b > 50 ORDER BY b DESC", expectedProjBDesc(), false);
            assertExpected("SELECT b, count() FROM (SELECT x % 7 a, a % 3 b FROM numbers) ORDER BY b", expectedProjModCounts(), false);
            assertExpected("SELECT x, x + 1 a, a * 2 b FROM numbers WHERE x < 0", "x\ta\tb\n", false);
            assertNoMismatches();
        });
    }

    @Test
    public void testRetainedComputedColumns() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            // an operator that keeps the batches of a projection keeps what a row drew, and the dictionary its keys are of
            final String many = "(SELECT x, timestamp_sequence(0, 1_000) t, (x % 700)::STRING::SYMBOL y, x % 10 k FROM long_sequence(5_000))";
            assertExpected("SELECT x, t, y FROM " + many + " ORDER BY k, x DESC", expectedManyOrderKXDesc(), false);
            assertExpected("SELECT x, t, y FROM " + many + " ORDER BY y, t DESC", expectedManyOrderYTDesc(), false);
            assertExpected("SELECT x, t, y FROM " + many + " ORDER BY t DESC LIMIT 5", expectedManyTop5TDesc(), false);
            assertExpected("SELECT y, min(t) a, max(t) b, count() c FROM " + many + " ORDER BY y", expectedManyGroupByY(), false);

            // Volatile rnd_* retained queries: exact parity across workers={0, 4} and 2 opens with Rnd(4, 17) + invariant checks.
            final QueryResult r1 = runBatchAndCheck(
                    "SELECT x, r, s FROM (SELECT x, rnd_int(0, 100, 5) r, rnd_symbol('a', 'b', NULL) s FROM long_sequence(5_000)) ORDER BY x DESC", false);
            verifyLinesCountAndOrder(r1, "x\tr\ts", 5_000, true);

            final QueryResult r2 = runBatchAndCheck(
                    "SELECT x, r FROM (SELECT x, rnd_double(4) r FROM long_sequence(5_000)) ORDER BY r, x", false);
            verifyLinesCountAndOrder(r2, "x\tr", 5_000, false);

            final QueryResult r3 = runBatchAndCheck(
                    "SELECT s, count() c FROM (SELECT rnd_symbol('a', 'b', NULL) s FROM long_sequence(5_000)) ORDER BY s", false);
            verifySymbolCountSummary(r3, 5_000);

            assertExpected("SELECT DISTINCT y FROM (SELECT sy || 'z' y FROM (SELECT sy::STRING sy FROM numbers)) ORDER BY y",
                    "y\n1z\n2z\n3z\n4z\n6z\n7z\n8z\n9z\nz\n", false);

            final QueryResult r4 = runBatchAndCheck("SELECT a.x, a.t, b.s, b.y FROM (SELECT x, timestamp_sequence(0, 1) t FROM numbers) a "
                    + "JOIN (SELECT x, rnd_symbol('p', 'q', NULL) s, i::SYMBOL y FROM numbers) b ON (x) ORDER BY x", false);
            verifyRetainedJoinRnd(r4);

            assertExpected("SELECT a.x, b.y, b.t FROM numbers a LEFT JOIN (SELECT x * 2 x, i::SYMBOL y, timestamp_sequence(0, 1) t FROM numbers) b ON (x) ORDER BY x, y",
                    expectedRetainedLeftJoin(), false);
            assertExpected("SELECT x, i::SYMBOL y FROM numbers UNION ALL SELECT x, l::SYMBOL y FROM numbers ORDER BY x, y",
                    expectedRetainedUnionAll(), false);
            assertExpectedUnordered("SELECT x, y, lag(y) OVER (ORDER BY ts) a, count() OVER (PARTITION BY y) c FROM (SELECT x, ts, i::SYMBOL y FROM numbers)",
                    expectedRetainedWindowLagCount(), false);
            assertExpectedUnordered("SELECT x, t, lead(t, 3) OVER (ORDER BY x DESC) a FROM (SELECT x, timestamp_sequence(0, 7) t FROM numbers)",
                    expectedRetainedLeadDesc(), false);

            final QueryResult r5 = runBatchAndCheck(
                    "SELECT x, t, r FROM (SELECT x, timestamp_sequence(0, 7) t, rnd_long(0, 50, 3) r FROM numbers) LIMIT -4", false);
            verifyRetainedLimitNeg4(r5);

            assertExpected("SELECT y, last(t) a FROM (SELECT ts, i::SYMBOL y, timestamp_sequence(0, 7) t FROM numbers) TIMESTAMP(ts) SAMPLE BY 20s ORDER BY y, a",
                    expectedRetainedSampleBy20s(), false);
            assertNoMismatches();
        });
    }

    @Test
    public void testVolatileArguments() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            // the sequence of the execution serves the rows in turn, and the calls of a row from left to right
            assertMatchesSubqueryVolatile(
                    "SELECT sum(rnd_int(0, 100, 0)) a, max(rnd_double()) b, min(rnd_long(0, 9, 2)) c FROM numbers",
                    "SELECT sum(r1) a, max(r2) b, min(r3) c FROM (SELECT rnd_int(0, 100, 0) r1, rnd_double() r2, rnd_long(0, 9, 2) r3 FROM numbers)",
                    false
            );
            assertMatchesSubqueryVolatile(
                    "SELECT k, avg(rnd_double() * x) a FROM numbers ORDER BY k",
                    "SELECT k, avg(r) a FROM (SELECT k, rnd_double() * x r FROM numbers) ORDER BY k",
                    true
            );
            assertMatchesSubqueryVolatile(
                    "SELECT k, first(rnd_int()) a FROM numbers ORDER BY k",
                    "SELECT k, first(r) a FROM (SELECT k, rnd_int() r FROM numbers) ORDER BY k",
                    false
            );
            assertMatchesSubqueryVolatile(
                    "SELECT sum(CASE WHEN x % 2 = 0 THEN rnd_double() ELSE x END) a, sum(rnd_double()) b FROM numbers",
                    "SELECT sum(r1) a, sum(r2) b FROM (SELECT CASE WHEN x % 2 = 0 THEN rnd_double() ELSE x END r1, rnd_double() r2 FROM numbers)",
                    true
            );
            final QueryResult strSym = runBatchAndCheck("SELECT max(rnd_str('a', 'b', 'c')) a, first(rnd_symbol('a', 'b', 'c')) b FROM numbers", false);
            if (strSym.error != null || !strSym.output.startsWith("a\tb\n")) {
                mismatches.add("volatile str/sym failed: " + strSym.error);
            }
            final QueryResult bools = runBatchAndCheck("SELECT bool_or(rnd_boolean()) a, bool_and(rnd_boolean()) b FROM numbers", false);
            if (bools.error != null || !bools.output.startsWith("a\tb\n")) {
                mismatches.add("volatile bools failed: " + bools.error);
            }
            // a volatile call without a sequence, which a batch computes in the order of its rows
            assertExpected("SELECT k, count(txid_current()) a, sum(x) b FROM numbers ORDER BY k",
                    """
                            k\ta\tb
                            0\t20\t630
                            1\t20\t590
                            2\t20\t610
                            """, false);
            assertExpected("SELECT bool_or(txid_current() < 0) a, bool_and(txid_current() > 0) b FROM numbers",
                    "a\tb\nfalse\ttrue\n", false);
            final QueryResult w1 = runBatchAndCheck("SELECT x, sum(rnd_double(3)) OVER (ORDER BY ts) a, avg(rnd_int(0, 10, 0)) OVER (PARTITION BY k) b FROM numbers", false);
            verifyLinesCountAndOrder(w1, "x\ta\tb", 60, false);
            final QueryResult w2 = runBatchAndCheck("SELECT x, lag(rnd_double(3)) OVER (ORDER BY ts) a, row_number() OVER (PARTITION BY rnd_int(0, 2, 0)) b FROM numbers", false);
            verifyLinesCountAndOrder(w2, "x\ta\tb", 60, false);
            final QueryResult w3 = runBatchAndCheck("SELECT x, first_value(rnd_double(3)) OVER (PARTITION BY k ORDER BY ts) a FROM numbers", false);
            verifyLinesCountAndOrder(w3, "x\ta", 60, false);
            assertNoMismatches();
        });
    }

    @Test
    public void testWindowArgumentConversions() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            createNumbersMasked();
            final String[] calls = {
                    "sum(%s)", "avg(%s)", "min(%s)", "max(%s)", "count(%s)", "first_value(%s)", "last_value(%s)", "nth_value(%s, 2)",
                    "lag(%s)", "lead(%s, 2)", "lag(%s, 1, 3)", "lead(%s, 1, l)", "ksum(%s)", "stddev_samp(%s)", "corr(%s, d)"
            };
            final String[] windows = {"", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY d DESC", "PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW"};
            for (String call : calls) {
                final boolean isStatistic = STATISTIC.matcher(call).lookingAt();
                for (String column : NUMBERS) {
                    final String maskedExpr = "CASE WHEN x % 5 = 0 THEN NULL ELSE " + column + " END";
                    for (String window : windows) {
                        runBatchAndCheck("SELECT x, " + call.formatted(column) + " OVER (" + window + ") a FROM numbers", isStatistic);
                        assertMatchesStored(
                                "SELECT x, " + call.formatted(maskedExpr) + " OVER (" + window + ") a FROM numbers",
                                "SELECT x, " + call.formatted("m_" + column) + " OVER (" + window + ") a FROM numbers_masked",
                                isStatistic
                        );
                    }
                }
            }
            verifyIndependentWindows();
            assertNoMismatches();
            Assert.assertTrue(String.valueOf(compared), compared > 500);
        });
    }

    @Test
    public void testWindowPartitionKeys() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            final String[] keys = {
                    "x % 4", "l + 1", "d * 2", "left(v, 1)", "concat(v, 'k')", "(x % 4)::SYMBOL", "concat(v, 'k')::SYMBOL", "ts::DATE",
                    "d64 * 2", "d128 * 2", "x % 3 = 0", "k, x % 4", "sy, l + 1", "CASE WHEN x % 3 = 0 THEN str END", "sh + b", "f / 2", "(v || 'z')::INT"
            };
            for (int ki = 0; ki < keys.length; ki++) {
                final String key = keys[ki];
                final String q0 = "SELECT x, row_number() OVER (PARTITION BY " + key + " ORDER BY ts) a, sum(l) OVER (PARTITION BY " + key + ") b FROM numbers";
                final String q1 = "SELECT x, avg(d + 1) OVER (PARTITION BY " + key + " ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) a FROM numbers";
                final String q2 = "SELECT x, rank() OVER (PARTITION BY " + key + " ORDER BY d) a, lag(l) OVER (PARTITION BY " + key + " ORDER BY ts) b FROM numbers";
                final String q3 = "SELECT x, max(l * 2) OVER (PARTITION BY " + key + ") a, first_value(str) OVER (PARTITION BY k) b FROM numbers";
                final String q4 = "SELECT x, count(l) OVER (PARTITION BY " + key + ") a FROM numbers";
                final String q5 = "SELECT x, sum(l) OVER (PARTITION BY " + key + ") a, sum(d) OVER (PARTITION BY k, " + key + ") b FROM numbers WHERE x > 100";
                assertExpectedUnordered(q0, expectedWindowPartitionQ0(ki), false);
                assertExpectedUnordered(q1, expectedWindowPartitionQ1(ki), true);
                assertExpectedUnordered(q2, expectedWindowPartitionQ2(ki), false);
                verifyWindowPartitionQ3(q3, ki);
                assertExpectedUnordered(q4, expectedWindowPartitionQ4(ki), false);
                assertExpected(q5, "x\ta\tb\n", false);
            }
            assertNoMismatches();
        });
    }

    @Test
    public void testWindowJoinArguments() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            execute("CREATE TABLE q AS (SELECT x id, CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 5)::STRING END::SYMBOL sy, x / 4.0 d, (x % 10)::STRING str, "
                    + "(x % 10)::DECIMAL(9, 2) m, (x * 300_000)::TIMESTAMP ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] calls = {
                    "sum(q.d * 2)", "sum(q.d + n.x)", "avg(q.id)", "max(q.str)", "first(q.str || n.v)", "last(q.sy)", "first((q.str || n.v)::SYMBOL)",
                    "count(q.d / n.l)", "sum(q.m)", "arg_max(q.d, q.str)", "min(CASE WHEN q.id % 2 = 0 THEN q.d END)", "sum((q.str || 'z')::INT)", "last(q.m * n.d8)",
                    "count_distinct(q.id % 7)"
            };
            for (int ci = 0; ci < calls.length; ci++) {
                final String call = calls[ci];
                final String s0 = "SELECT n.x, " + call + " a FROM numbers n WINDOW JOIN q ON (sy) RANGE BETWEEN 5 second PRECEDING AND 5 second FOLLOWING";
                final String s1 = "SELECT n.x, " + call + " a, sum(q.id) b FROM numbers n WINDOW JOIN q RANGE BETWEEN 2 second PRECEDING AND 1 second FOLLOWING";
                final String s2 = "SELECT n.x, " + call + " a FROM numbers n WINDOW JOIN q ON n.sy = q.sy AND q.d > n.x / 2.0 RANGE BETWEEN 9 second PRECEDING AND 5 second FOLLOWING";
                final boolean isFloat = ci == 0 || ci == 1 || ci == 2 || ci == 9 || ci == 10;
                assertExpected(s0, expectedWindowJoin(ci, 0), isFloat);
                assertExpected(s1, expectedWindowJoin(ci, 1), isFloat);
                assertExpected(s2, expectedWindowJoin(ci, 2), isFloat);
            }
            assertNoMismatches();
        });
    }

    private static void appendDecimal(StringSink sink, BigDecimal val, int scale) {
        if (val != null) {
            sink.put(val.setScale(scale).toPlainString());
        }
    }

    private static void appendDouble(StringSink sink, double v) {
        if (Numbers.isFinite(v)) {
            sink.put(v);
        } else {
            sink.put("null");
        }
    }

    private static int compareDoubleNullsFirst(double a, double b) {
        final boolean aNull = Double.isNaN(a);
        final boolean bNull = Double.isNaN(b);
        if (aNull) {
            return bNull ? 0 : -1;
        }
        return bNull ? 1 : Double.compare(a, b);
    }

    private static int compareNullableStr(@Nullable String a, @Nullable String b) {
        if (a == null) {
            return b == null ? 0 : -1;
        }
        return b == null ? 1 : a.compareTo(b);
    }

    private static String expectedAsofO(boolean filtered) {
        final StringSink sink = new StringSink();
        sink.put("x\tid\n");
        for (int x = 1; x <= 60; x++) {
            final long nTs = x * 1_000_000L;
            final String nSy = numSy(x);
            long matchId = Numbers.LONG_NULL;
            for (int y = 90; y >= 1; y--) {
                if (filtered && (y / 3.0) * 2.0 <= 7.0) {
                    continue;
                }
                if (y * 700_000L <= nTs && Objects.equals(nSy, String.valueOf(y % 10))) {
                    matchId = y % 40;
                    break;
                }
            }
            sink.put(x).put('\t').put(matchId).put('\n');
        }
        return sink.toString();
    }

    private static String expectedCrossO() {
        final List<long[]> rows = new ArrayList<>();
        for (int x = 1; x <= 60; x++) {
            for (int y = 1; y <= 90; y++) {
                final long oid = y % 40;
                if ((long) x * oid == 12L) {
                    rows.add(new long[]{x, oid});
                }
            }
        }
        rows.sort((a, b) -> {
            final int c = Long.compare(a[0], b[0]);
            return c != 0 ? c : Long.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("x\tid\n");
        for (long[] r : rows) {
            sink.put(r[0]).put('\t').put(r[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedDemandedByK(int vi, String aggregate, int maxX) {
        final StringSink sink = new StringSink();
        sink.put("k\ta\n");
        for (int k = 0; k < 7; k++) {
            final List<Integer> xs = new ArrayList<>();
            for (int x = 1; x <= maxX; x++) {
                if (x % 7 == k) {
                    xs.add(x);
                }
            }
            sink.put(k).put('\t');
            appendDemandedAgg(sink, vi, aggregate, xs);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedDemandedKeyless(int vi, String aggregate, int maxX) {
        final List<Integer> xs = new ArrayList<>(maxX);
        for (int x = 1; x <= maxX; x++) {
            xs.add(x);
        }
        final StringSink sink = new StringSink();
        sink.put("a\n");
        appendDemandedAgg(sink, vi, aggregate, xs);
        sink.put('\n');
        return sink.toString();
    }

    private static String expectedDemandedSampleBy1m(int vi, String aggregate) {
        final StringSink sink = new StringSink();
        sink.put("ts\ta\n");
        for (int bucket = 0; bucket <= 50; bucket++) {
            final int lo = bucket == 0 ? 1 : bucket * 60;
            final int hi = Math.min(3_000, bucket * 60 + 59);
            final List<Integer> xs = new ArrayList<>(hi - lo + 1);
            for (int x = lo; x <= hi; x++) {
                xs.add(x);
            }
            MicrosFormatUtils.appendDateTimeUSec(sink, bucket * 60_000_000L);
            sink.put('\t');
            appendDemandedAgg(sink, vi, aggregate, xs);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedDemandedWhereUnder703(int vi, String aggregate) {
        final List<Integer> xs = new ArrayList<>(702);
        for (int x = 1; x <= 702; x++) {
            xs.add(x);
        }
        final StringSink sink = new StringSink();
        sink.put("a\tb\n");
        appendDemandedAgg(sink, vi, aggregate, xs);
        sink.put("\t702\n");
        return sink.toString();
    }

    private static void appendDemandedAgg(StringSink sink, int vi, String aggregate, List<Integer> xs) {
        // vi: 0 = m^5 (DEC(76,10)), 1 = (m^5)::STRING, 2 = (m^5)::DOUBLE, 3 = coalesce(m, m^5) (DEC(76,10))
        final int n = xs.size();
        if ("count".equals(aggregate)) {
            long c = 0;
            for (int x : xs) {
                if (decVal(vi, x) != null) {
                    c++;
                }
            }
            sink.put(c);
            return;
        }
        if ("count_distinct".equals(aggregate)) {
            final Set<BigDecimal> set = new HashSet<>();
            for (int x : xs) {
                final BigDecimal v = decVal(vi, x);
                if (v != null) {
                    set.add(v);
                }
            }
            sink.put(set.size());
            return;
        }
        if ("sum".equals(aggregate)) {
            BigDecimal sum = null;
            for (int x : xs) {
                final BigDecimal v = decVal(vi, x);
                if (v != null) {
                    sum = sum == null ? v : sum.add(v);
                }
            }
            if (vi == 1 || vi == 2) {
                // STRING widens to DOUBLE for sum(); DOUBLE sum is exact for 3.0517578125 * count
                appendDouble(sink, sum == null ? Double.NaN : sum.doubleValue());
            } else {
                appendDecimal(sink, sum, 10);
            }
            return;
        }
        BigDecimal picked = null;
        switch (aggregate) {
            case "first" -> picked = n > 0 ? decVal(vi, xs.get(0)) : null;
            case "last" -> picked = n > 0 ? decVal(vi, xs.get(n - 1)) : null;
            case "first_not_null" -> {
                for (int x : xs) {
                    final BigDecimal v = decVal(vi, x);
                    if (v != null) {
                        picked = v;
                        break;
                    }
                }
            }
            case "last_not_null" -> {
                for (int i = n - 1; i >= 0; i--) {
                    final BigDecimal v = decVal(vi, xs.get(i));
                    if (v != null) {
                        picked = v;
                        break;
                    }
                }
            }
            case "min" -> {
                for (int x : xs) {
                    final BigDecimal v = decVal(vi, x);
                    if (v != null && (picked == null || v.compareTo(picked) < 0)) {
                        picked = v;
                    }
                }
            }
            case "max" -> {
                for (int x : xs) {
                    final BigDecimal v = decVal(vi, x);
                    if (v != null && (picked == null || v.compareTo(picked) > 0)) {
                        picked = v;
                    }
                }
            }
            default -> throw new AssertionError("unexpected aggregate: " + aggregate);
        }
        if (vi == 2) {
            appendDouble(sink, picked == null ? Double.NaN : picked.doubleValue());
        } else {
            appendDecimal(sink, picked, 10);
        }
    }

    private static @Nullable BigDecimal decVal(int vi, int x) {
        if (x == 703 || x == 1_500) {
            if (vi == 3) {
                return DEC_LARGE;
            }
            throw new AssertionError("overflow row should not be evaluated: x=" + x + ", vi=" + vi);
        }
        if (x % 10 == 0) {
            return null;
        }
        return vi == 3 ? DEC_SMALL : DEC_FIVE;
    }

    private static String expectedLatestPredicate(int pi, int qi) {
        final Map<String, Integer> latest = new HashMap<>();
        if (qi == 2) {
            // (lt LATEST ON ts PARTITION BY sy) first, THEN outer WHERE predicate
            for (int x = 20_000; x >= 1 && latest.size() < 10; x--) {
                final String sy = x % 13 == 0 ? null : "s" + (x % 9);
                latest.putIfAbsent(sy, x);
            }
            final List<Integer> matched = new ArrayList<>();
            for (int x : latest.values()) {
                if (matchesLatestPredicate(pi, x)) {
                    matched.add(x);
                }
            }
            matched.sort(Integer::compareTo);
            final StringSink sink = new StringSink();
            sink.put("sy\tl\n");
            for (int x : matched) {
                final String sy = x % 13 == 0 ? null : "s" + (x % 9);
                sink.put(sy).put('\t').put(x).put('\n');
            }
            return sink.toString();
        }
        final boolean restricted = qi == 1;
        for (int x = 20_000; x >= 1; x--) {
            final String sy = x % 13 == 0 ? null : "s" + (x % 9);
            if (restricted && !("s1".equals(sy) || "s4".equals(sy) || "s8".equals(sy))) {
                continue;
            }
            if (!latest.containsKey(sy) && matchesLatestPredicate(pi, x)) {
                latest.put(sy, x);
            }
        }
        final List<Integer> rows = new ArrayList<>(latest.values());
        rows.sort(Integer::compareTo);
        final StringSink sink = new StringSink();
        sink.put("ts\tsy\tl\tv\tm\n");
        for (int x : rows) {
            final String sy = x % 13 == 0 ? null : "s" + (x % 9);
            MicrosFormatUtils.appendDateTimeUSec(sink, x * 1_000_000L);
            sink.put('\t').put(sy).put('\t').put(x).put("\tv").put(x % 5).put('\t')
                    .put(x == 19_990 ? "9999999999999999.99" : "1.25").put('\n');
        }
        return sink.toString();
    }

    private static String expectedLtO() {
        final StringSink sink = new StringSink();
        sink.put("x\tid\n");
        for (int x = 1; x <= 60; x++) {
            final long nTs = x * 1_000_000L;
            final int nI = numI(x);
            int matchY = -1;
            for (int y = 90; y >= 1; y--) {
                final int oI = y % 3 == 0 ? Numbers.INT_NULL : y % 10;
                if (y * 700_000L < nTs && nI == oI) {
                    matchY = y;
                    break;
                }
            }
            if (matchY > 0 && (matchY / 3.0) + x > 5.0) {
                sink.put(x).put('\t').put(matchY % 40).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedManyGroupByY() {
        final long[] minT = new long[700];
        final long[] maxT = new long[700];
        final long[] cnt = new long[700];
        Arrays.fill(minT, Long.MAX_VALUE);
        Arrays.fill(maxT, Long.MIN_VALUE);
        for (int x = 1; x <= 5_000; x++) {
            final int y = x % 700;
            final long t = (x - 1L) * 1_000L;
            if (t < minT[y]) {
                minT[y] = t;
            }
            if (t > maxT[y]) {
                maxT[y] = t;
            }
            cnt[y]++;
        }
        final Integer[] order = new Integer[700];
        for (int i = 0; i < 700; i++) {
            order[i] = i;
        }
        Arrays.sort(order, Comparator.comparing(String::valueOf));
        final StringSink sink = new StringSink();
        sink.put("y\ta\tb\tc\n");
        for (int y : order) {
            sink.put(y).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, minT[y]);
            sink.put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, maxT[y]);
            sink.put('\t').put(cnt[y]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedManyOrderKXDesc() {
        final StringSink sink = new StringSink();
        sink.put("x\tt\ty\n");
        for (int k = 0; k < 10; k++) {
            for (int x = 5_000; x >= 1; x--) {
                if (x % 10 == k) {
                    sink.put(x).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(sink, (x - 1L) * 1_000L);
                    sink.put('\t').put(x % 700).put('\n');
                }
            }
        }
        return sink.toString();
    }

    private static String expectedManyOrderYTDesc() {
        final Integer[] ys = new Integer[700];
        for (int i = 0; i < 700; i++) {
            ys[i] = i;
        }
        Arrays.sort(ys, Comparator.comparing(String::valueOf));
        final StringSink sink = new StringSink();
        sink.put("x\tt\ty\n");
        for (int y : ys) {
            int maxX = 5_000 - ((5_000 - y + 700) % 700);
            for (int x = maxX; x >= 1; x -= 700) {
                sink.put(x).put('\t');
                MicrosFormatUtils.appendDateTimeUSec(sink, (x - 1L) * 1_000L);
                sink.put('\t').put(y).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedManyTop5TDesc() {
        final StringSink sink = new StringSink();
        sink.put("x\tt\ty\n");
        for (int x = 5_000; x >= 4_996; x--) {
            sink.put(x).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, (x - 1L) * 1_000L);
            sink.put('\t').put(x % 700).put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjAB() {
        final StringSink sink = new StringSink();
        sink.put("a\tb\n");
        for (int x = 1; x <= 60; x++) {
            sink.put(x + 1).put('\t').put(x + 1).put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjABCD() {
        final StringSink sink = new StringSink();
        sink.put("a\tb\tc\td\n");
        for (int x = 1; x <= 60; x++) {
            final long a = x + 1;
            // Table column b (BYTE = x % 10) shadows earlier SELECT alias b.
            final long c = (x % 10) + a;
            sink.put(a).put('\t').put(a).put('\t').put(c).put('\t').put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjArithmetic() {
        final StringSink sink = new StringSink();
        sink.put("a\tb\tc\te\tf\tg\n");
        for (int x = 1; x <= 60; x++) {
            final double d = numD(x);
            final int i = numI(x);
            final long l = numL(x);
            final int mod10 = x % 10;
            final double a = Double.isNaN(d) ? Double.NaN : d + 1.0;
            final double b = Double.isNaN(a) || i == Numbers.INT_NULL ? Double.NaN : a + i;
            // Table columns b (BYTE), c (CHAR '0'..'9'), and f (FLOAT) shadow earlier SELECT aliases.
            final double c = Double.isNaN(a) ? Double.NaN : mod10 * a;
            final long e = l == Numbers.LONG_NULL ? Numbers.LONG_NULL : mod10 - l;
            final long f = x % 3;
            final double g = x % 4 == 0 || e == Numbers.LONG_NULL ? Double.NaN : mod10 + (double) e;
            appendDouble(sink, a);
            sink.put('\t');
            appendDouble(sink, b);
            sink.put('\t');
            appendDouble(sink, c);
            sink.put('\t').put(e).put('\t').put(f).put('\t');
            appendDouble(sink, g);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjBDesc() {
        final StringSink sink = new StringSink();
        sink.put("x\tb\n");
        for (int x = 60; x >= 25; x--) {
            sink.put(x).put('\t').put((x + 1) * 2).put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjDoubleCast() {
        final StringSink sink = new StringSink();
        sink.put("x\ta\tb\n");
        for (int x = 1; x <= 60; x++) {
            final String str = numStr(x);
            final double a = x == 40 || str == null ? Double.NaN : Double.parseDouble(str);
            final double b = Double.isNaN(a) ? Double.NaN : a + 1.0;
            sink.put(x).put('\t');
            appendDouble(sink, a);
            sink.put('\t');
            appendDouble(sink, b);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjModCounts() {
        final long[] counts = new long[3];
        for (int x = 1; x <= 60; x++) {
            counts[(x % 7) % 3]++;
        }
        final StringSink sink = new StringSink();
        sink.put("b\tcount\n");
        for (int b = 0; b < 3; b++) {
            sink.put(b).put('\t').put(counts[b]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedProjXAB(int from, int to) {
        final StringSink sink = new StringSink();
        sink.put("x\ta\tb\n");
        for (int x = from; x <= to; x++) {
            sink.put(x).put('\t').put(x + 1).put('\t').put((x + 1) * 2).put('\n');
        }
        return sink.toString();
    }

    private static String expectedRelationalJoin(int joinKind, int condKind) {
        // joinKind: 0=INNER, 1=LEFT, 2=RIGHT, 3=FULL
        final boolean includeUnmatchedLeft = joinKind == 1 || joinKind == 3;
        final boolean includeUnmatchedRight = joinKind == 2 || joinKind == 3;
        final boolean[] rightMatched = new boolean[91];
        final List<long[]> out = new ArrayList<>();
        for (int x = 1; x <= 60; x++) {
            final int nI = numI(x);
            final double nD = numD(x);
            final String nV = numV(x);
            final String nStr = numStr(x);
            final String nSy = numSy(x);
            boolean leftMatched = false;
            for (int y = 1; y <= 90; y++) {
                final long oId = y % 40;
                final int oI = y % 3 == 0 ? Numbers.INT_NULL : y % 10;
                final String oV = y % 4 == 0 ? null : String.valueOf(y % 10);
                final String oSy = String.valueOf(y % 10);
                final double oD = y / 3.0;
                final boolean matches = switch (condKind) {
                    case 0 -> nI == oI && !Double.isNaN(nD) && nD * 2.0 > oD - x;
                    case 1 -> (nI == Numbers.INT_NULL ? Numbers.INT_NULL : nI + 1) == oI;
                    case 2 -> {
                        final String lN = nV == null ? null : nV.substring(0, Math.min(1, nV.length()));
                        final String lO = oV == null ? null : oV.substring(0, Math.min(1, oV.length()));
                        final int strLen = nStr == null ? -1 : nStr.length();
                        yield Objects.equals(lN, lO) && strLen + oId > 5;
                    }
                    case 3 -> {
                        final String cat = (nV == null ? "" : nV) + (oV == null ? "" : oV);
                        yield Objects.equals(nSy, oSy) && !"33".equals(cat);
                    }
                    case 4 -> x + oId < 7;
                    case 5 -> false;
                    default -> throw new AssertionError("unexpected condKind: " + condKind);
                };
                if (matches) {
                    leftMatched = true;
                    rightMatched[y] = true;
                    out.add(new long[]{x, oId});
                }
            }
            if (!leftMatched && includeUnmatchedLeft) {
                out.add(new long[]{x, Numbers.LONG_NULL});
            }
        }
        if (includeUnmatchedRight) {
            for (int y = 1; y <= 90; y++) {
                if (!rightMatched[y]) {
                    out.add(new long[]{Numbers.LONG_NULL, y % 40});
                }
            }
        }
        out.sort((a, b) -> {
            final int c = Long.compare(a[0], b[0]);
            return c != 0 ? c : Long.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("x\tid\n");
        for (long[] r : out) {
            sink.put(r[0]).put('\t').put(r[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedRetainedLeadDesc() {
        final StringSink sink = new StringSink();
        sink.put("x\tt\ta\n");
        for (int x = 60; x >= 1; x--) {
            sink.put(x).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, (x - 1L) * 7L);
            sink.put('\t');
            if (x > 3) {
                MicrosFormatUtils.appendDateTimeUSec(sink, (x - 4L) * 7L);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedRetainedLeftJoin() {
        final StringSink sink = new StringSink();
        sink.put("x\ty\tt\n");
        for (int x = 1; x <= 60; x++) {
            sink.put(x).put('\t');
            if (x % 2 == 0) {
                final int bx = x / 2;
                final int bi = numI(bx);
                if (bi != Numbers.INT_NULL) {
                    sink.put(bi);
                }
                sink.put('\t');
                MicrosFormatUtils.appendDateTimeUSec(sink, bx - 1L);
            } else {
                sink.put('\t');
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedRetainedSampleBy20s() {
        final List<long[]> rows = new ArrayList<>();
        // Encode y as -1 for null, 0..9 otherwise
        for (int bucket = 0; bucket <= 3; bucket++) {
            final int lo = bucket == 0 ? 1 : bucket * 20;
            final int hi = Math.min(60, bucket * 20 + 19);
            final Map<Integer, Long> lastByY = new HashMap<>();
            for (int x = lo; x <= hi; x++) {
                final int ni = numI(x);
                final int yKey = ni == Numbers.INT_NULL ? -1 : ni;
                lastByY.put(yKey, (x - 1L) * 7L);
            }
            for (Map.Entry<Integer, Long> e : lastByY.entrySet()) {
                rows.add(new long[]{e.getKey(), e.getValue()});
            }
        }
        rows.sort((a, b) -> {
            final String sa = a[0] < 0 ? null : String.valueOf(a[0]);
            final String sb = b[0] < 0 ? null : String.valueOf(b[0]);
            final int cmp = compareNullableStr(sa, sb);
            return cmp != 0 ? cmp : Long.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("y\ta\n");
        for (long[] r : rows) {
            if (r[0] >= 0) {
                sink.put(r[0]);
            }
            sink.put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, r[1]);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedRetainedUnionAll() {
        final List<Object[]> rows = new ArrayList<>(120);
        for (int x = 1; x <= 60; x++) {
            final int ni = numI(x);
            final long nl = numL(x);
            rows.add(new Object[]{x, ni == Numbers.INT_NULL ? null : String.valueOf(ni)});
            rows.add(new Object[]{x, nl == Numbers.LONG_NULL ? null : String.valueOf(nl)});
        }
        rows.sort((a, b) -> {
            final int c = Integer.compare((Integer) a[0], (Integer) b[0]);
            return c != 0 ? c : compareNullableStr((String) a[1], (String) b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("x\ty\n");
        for (Object[] r : rows) {
            sink.put((Integer) r[0]).put('\t').put((String) r[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedRetainedWindowLagCount() {
        final Map<String, Integer> counts = new HashMap<>();
        final String[] ys = new String[60];
        for (int x = 1; x <= 60; x++) {
            final int ni = numI(x);
            ys[x - 1] = ni == Numbers.INT_NULL ? null : String.valueOf(ni);
            counts.merge(ys[x - 1], 1, Integer::sum);
        }
        final StringSink sink = new StringSink();
        sink.put("x\ty\ta\tc\n");
        for (int x = 1; x <= 60; x++) {
            final String y = ys[x - 1];
            final String lagY = x == 1 ? null : ys[x - 2];
            sink.put(x).put('\t').put(y).put('\t').put(lagY).put('\t').put(counts.get(y)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedSymbolAggByK(String agg, String[] vals, String[] syCol) {
        final StringSink sink = new StringSink();
        sink.put("k\ta\tb\n");
        for (int k = 0; k < 3; k++) {
            final List<String> groupA = new ArrayList<>();
            final List<String> groupB = new ArrayList<>();
            for (int x = 1; x <= 60; x++) {
                if (x % 3 == k) {
                    groupA.add(vals[x - 1]);
                    groupB.add(syCol[x - 1]);
                }
            }
            sink.put(k).put('\t');
            appendSymbolAggValue(sink, agg, groupA);
            sink.put('\t');
            appendSymbolAggValue(sink, agg, groupB);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedSymbolAggByXCount(String agg, String[] vals) {
        final Map<String, Long> counts = new HashMap<>();
        long nullCount = 0;
        for (int x = 1; x <= 60; x++) {
            final StringSink cell = new StringSink();
            appendSymbolAggValue(cell, agg, Collections.singletonList(vals[x - 1]));
            final boolean isNull = ("first".equals(agg) || "last".equals(agg) || "first_not_null".equals(agg)
                    || "last_not_null".equals(agg) || "min".equals(agg) || "max".equals(agg)) && vals[x - 1] == null;
            if (isNull) {
                nullCount++;
            } else {
                counts.merge(cell.toString(), 1L, Long::sum);
            }
        }
        final StringSink sink = new StringSink();
        sink.put("a\tcount\n");
        if (nullCount > 0) {
            sink.put('\t').put(nullCount).put('\n');
        }
        if ("count".equals(agg) || "count_distinct".equals(agg)) {
            final List<Long> keys = new ArrayList<>();
            for (String k : counts.keySet()) {
                keys.add(Long.parseLong(k));
            }
            keys.sort(Long::compareTo);
            for (long k : keys) {
                sink.put(k).put('\t').put(counts.get(String.valueOf(k))).put('\n');
            }
        } else {
            final TreeMap<String, Long> sorted = new TreeMap<>(counts);
            for (Map.Entry<String, Long> e : sorted.entrySet()) {
                sink.put(e.getKey()).put('\t').put(e.getValue()).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedSymbolAggKeyless(String agg, String[] vals) {
        final StringSink sink = new StringSink();
        sink.put("a\n");
        appendSymbolAggValue(sink, agg, Arrays.asList(vals));
        sink.put('\n');
        return sink.toString();
    }

    private static String expectedSymbolAggSampleBy1m(String agg, String[] vals) {
        final StringSink sink = new StringSink();
        sink.put("ts\ta\n");
        MicrosFormatUtils.appendDateTimeUSec(sink, 0L);
        sink.put('\t');
        appendSymbolAggValue(sink, agg, Arrays.asList(vals).subList(0, 59));
        sink.put('\n');
        MicrosFormatUtils.appendDateTimeUSec(sink, 60_000_000L);
        sink.put('\t');
        appendSymbolAggValue(sink, agg, Arrays.asList(vals).subList(59, 60));
        sink.put('\n');
        return sink.toString();
    }

    private static void appendSymbolAggValue(StringSink sink, String agg, List<String> vals) {
        switch (agg) {
            case "first" -> sink.put(vals.isEmpty() ? null : vals.get(0));
            case "last" -> sink.put(vals.isEmpty() ? null : vals.get(vals.size() - 1));
            case "first_not_null" -> {
                for (String v : vals) {
                    if (v != null) {
                        sink.put(v);
                        return;
                    }
                }
            }
            case "last_not_null" -> {
                for (int i = vals.size() - 1; i >= 0; i--) {
                    if (vals.get(i) != null) {
                        sink.put(vals.get(i));
                        return;
                    }
                }
            }
            case "count" -> {
                long c = 0;
                for (String v : vals) {
                    if (v != null) {
                        c++;
                    }
                }
                sink.put(c);
            }
            case "count_distinct" -> {
                final Set<String> set = new HashSet<>();
                for (String v : vals) {
                    if (v != null) {
                        set.add(v);
                    }
                }
                sink.put(set.size());
            }
            case "min" -> {
                String best = null;
                for (String v : vals) {
                    if (v != null && (best == null || v.compareTo(best) < 0)) {
                        best = v;
                    }
                }
                sink.put(best);
            }
            case "max" -> {
                String best = null;
                for (String v : vals) {
                    if (v != null && (best == null || v.compareTo(best) > 0)) {
                        best = v;
                    }
                }
                sink.put(best);
            }
            default -> throw new AssertionError("unexpected symbol agg: " + agg);
        }
    }

    private static String expectedWindowJoin(int callIdx, int shapeIdx) {
        final StringSink sink = new StringSink();
        sink.put(shapeIdx == 1 ? "x\ta\tb\n" : "x\ta\n");
        for (int x = 1; x <= 60; x++) {
            final long nTs = x * 1_000_000L;
            final String nSy = numSy(x);
            final String nV = numV(x);
            final long nL = numL(x);
            final int nD8 = x % 10;
            final long lo;
            final long hi;
            if (shapeIdx == 0) {
                lo = nTs - 5_000_000L;
                hi = nTs + 5_000_000L;
            } else if (shapeIdx == 1) {
                lo = nTs - 2_000_000L;
                hi = nTs + 1_000_000L;
            } else {
                lo = nTs - 9_000_000L;
                hi = nTs + 5_000_000L;
            }
            final List<Integer> matchedIds = new ArrayList<>();
            boolean hasAtLo = false;
            int prevId = -1;
            for (int qId = 1; qId <= 200; qId++) {
                final long qTs = qId * 300_000L;
                final String qSy = qId % 6 == 0 ? null : String.valueOf(qId % 5);
                final double qD = qId / 4.0;
                final boolean pass = switch (shapeIdx) {
                    case 0 -> Objects.equals(nSy, qSy);
                    case 1 -> true;
                    case 2 -> Objects.equals(nSy, qSy) && qD > x / 2.0;
                    default -> throw new AssertionError();
                };
                if (!pass) {
                    continue;
                }
                if (qTs < lo) {
                    prevId = qId;
                } else if (qTs <= hi) {
                    if (qTs == lo) {
                        hasAtLo = true;
                    }
                    matchedIds.add(qId);
                }
            }
            if (!hasAtLo && prevId > 0) {
                matchedIds.add(0, prevId);
            }
            sink.put(x).put('\t');
            appendWindowJoinAgg(sink, callIdx, x, nV, nL, nD8, matchedIds);
            if (shapeIdx == 1) {
                sink.put('\t');
                if (matchedIds.isEmpty()) {
                    sink.put(Numbers.LONG_NULL);
                } else {
                    long sumId = 0;
                    for (int qId : matchedIds) {
                        sumId += qId;
                    }
                    sink.put(sumId);
                }
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static void appendWindowJoinAgg(StringSink sink, int callIdx, int nX, @Nullable String nV, long nL, int nD8, List<Integer> qIds) {
        switch (callIdx) {
            case 0 -> {
                if (qIds.isEmpty()) {
                    sink.put("null");
                } else {
                    double sum = 0;
                    for (int id : qIds) {
                        sum += (id / 4.0) * 2.0;
                    }
                    appendDouble(sink, sum);
                }
            }
            case 1 -> {
                if (qIds.isEmpty()) {
                    sink.put("null");
                } else {
                    double sum = 0;
                    for (int id : qIds) {
                        sum += (id / 4.0) + nX;
                    }
                    appendDouble(sink, sum);
                }
            }
            case 2 -> {
                if (qIds.isEmpty()) {
                    sink.put("null");
                } else {
                    long sum = 0;
                    for (int id : qIds) {
                        sum += id;
                    }
                    appendDouble(sink, (double) sum / qIds.size());
                }
            }
            case 3 -> {
                String max = null;
                for (int id : qIds) {
                    final String s = String.valueOf(id % 10);
                    if (max == null || s.compareTo(max) > 0) {
                        max = s;
                    }
                }
                sink.put(max);
            }
            case 4, 6 -> {
                if (!qIds.isEmpty()) {
                    sink.put(qIds.get(0) % 10).put(nV);
                }
            }
            case 5 -> {
                if (!qIds.isEmpty()) {
                    final int lastId = qIds.get(qIds.size() - 1);
                    sink.put(lastId % 6 == 0 ? null : String.valueOf(lastId % 5));
                }
            }
            case 7 -> {
                // count(q.d / n.l): rejects NaN and +/-Infinity via Numbers.isFinite
                sink.put(nL == Numbers.LONG_NULL || nL == 0L ? 0L : (long) qIds.size());
            }
            case 8 -> {
                if (!qIds.isEmpty()) {
                    long sum = 0;
                    for (int id : qIds) {
                        sum += id % 10;
                    }
                    sink.put(sum).put(".00");
                }
            }
            case 9 -> {
                double bestKey = Double.NaN;
                double bestVal = Double.NaN;
                for (int id : qIds) {
                    final double key = id % 10;
                    if (Double.isNaN(bestKey) || key > bestKey) {
                        bestKey = key;
                        bestVal = id / 4.0;
                    }
                }
                appendDouble(sink, bestVal);
            }
            case 10 -> {
                double min = Double.NaN;
                for (int id : qIds) {
                    if (id % 2 == 0) {
                        final double d = id / 4.0;
                        if (Double.isNaN(min) || d < min) {
                            min = d;
                        }
                    }
                }
                appendDouble(sink, min);
            }
            case 11 -> sink.put("null");
            case 12 -> {
                if (!qIds.isEmpty()) {
                    final int lastId = qIds.get(qIds.size() - 1);
                    sink.put((long) (lastId % 10) * nD8).put(".00");
                }
            }
            case 13 -> {
                final Set<Integer> set = new HashSet<>();
                for (int id : qIds) {
                    set.add(id % 7);
                }
                sink.put(set.size());
            }
            default -> throw new AssertionError("unexpected window join call: " + callIdx);
        }
    }

    private static Map<Object, List<Integer>> partitionNumbersByKey(int ki) {
        final Map<Object, List<Integer>> parts = new LinkedHashMap<>();
        for (int x = 1; x <= 60; x++) {
            final Object key = windowPartitionKey(ki, x);
            parts.computeIfAbsent(key, ignored -> new ArrayList<>()).add(x);
        }
        return parts;
    }

    private static String expectedWindowPartitionQ0(int ki) {
        final StringSink sink = new StringSink();
        sink.put("x\ta\tb\n");
        for (List<Integer> part : partitionNumbersByKey(ki).values()) {
            long sumL = 0;
            boolean hasL = false;
            for (int x : part) {
                final long l = numL(x);
                if (l != Numbers.LONG_NULL) {
                    sumL += l;
                    hasL = true;
                }
            }
            final double bVal = hasL ? (double) sumL : Double.NaN;
            for (int i = 0; i < part.size(); i++) {
                sink.put(part.get(i)).put('\t').put(i + 1).put('\t');
                appendDouble(sink, bVal);
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWindowPartitionQ1(int ki) {
        final StringSink sink = new StringSink();
        sink.put("x\ta\n");
        for (List<Integer> part : partitionNumbersByKey(ki).values()) {
            for (int i = 0; i < part.size(); i++) {
                final int lo = Math.max(0, i - 3);
                double sum = 0;
                int count = 0;
                for (int j = lo; j <= i; j++) {
                    final double d = numD(part.get(j));
                    if (!Double.isNaN(d)) {
                        sum += d + 1.0;
                        count++;
                    }
                }
                sink.put(part.get(i)).put('\t');
                appendDouble(sink, count > 0 ? sum / count : Double.NaN);
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWindowPartitionQ2(int ki) {
        final StringSink sink = new StringSink();
        sink.put("x\ta\tb\n");
        for (List<Integer> part : partitionNumbersByKey(ki).values()) {
            final int n = part.size();
            final double[] ds = new double[n];
            for (int i = 0; i < n; i++) {
                ds[i] = numD(part.get(i));
            }
            for (int i = 0; i < n; i++) {
                int rank = 1;
                for (int j = 0; j < n; j++) {
                    if (compareDoubleNullsFirst(ds[j], ds[i]) < 0) {
                        rank++;
                    }
                }
                final long lagL = i == 0 ? Numbers.LONG_NULL : numL(part.get(i - 1));
                sink.put(part.get(i)).put('\t').put(rank).put('\t').put(lagL).put('\n');
            }
        }
        return sink.toString();
    }

    private void verifyWindowPartitionQ3(String sql, int ki) {
        final QueryResult res = runBatchAndCheck(sql, false);
        if (res.error != null) {
            mismatches.add(sql + " expected rows but threw: " + res.error);
            return;
        }
        final Map<Integer, Long> expectedA = new HashMap<>();
        for (List<Integer> part : partitionNumbersByKey(ki).values()) {
            long maxL2 = Long.MIN_VALUE;
            boolean hasL = false;
            for (int x : part) {
                final long l = numL(x);
                if (l != Numbers.LONG_NULL) {
                    final long v = l * 2L;
                    if (!hasL || v > maxL2) {
                        maxL2 = v;
                        hasL = true;
                    }
                }
            }
            final long aVal = hasL ? maxL2 : Numbers.LONG_NULL;
            for (int x : part) {
                expectedA.put(x, aVal);
            }
        }
        final String[] lines = res.output.split("\n");
        if (lines.length != 61 || !"x\ta\tb".equals(lines[0])) {
            mismatches.add(sql + " bad header/row count: " + (lines.length - 1));
            return;
        }
        final String[] seenBForK = new String[3];
        final boolean[] hasBForK = new boolean[3];
        final Set<Integer> seenX = new HashSet<>();
        for (int i = 1; i < lines.length; i++) {
            final String[] cols = lines[i].split("\t", -1);
            if (cols.length != 3) {
                mismatches.add(sql + " bad row: " + lines[i]);
                return;
            }
            final int x = Integer.parseInt(cols[0]);
            seenX.add(x);
            final long expA = expectedA.get(x);
            final String expAStr = expA == Numbers.LONG_NULL ? "null" : String.valueOf(expA);
            if (!expAStr.equals(cols[1])) {
                mismatches.add(sql + " x=" + x + " expected a=" + expAStr + " got " + cols[1]);
                return;
            }
            final int k = x % 3;
            if (!hasBForK[k]) {
                hasBForK[k] = true;
                seenBForK[k] = cols[2];
                // first_value has no STRING overload and implicitly widens str to DOUBLE.
                boolean validB = false;
                for (int rx = 1; rx <= 60; rx++) {
                    if (rx % 3 == k) {
                        final String s = numStr(rx);
                        final String expectedB = s == null ? "null" : Double.toString(Double.parseDouble(s));
                        if (expectedB.equals(cols[2])) {
                            validB = true;
                            break;
                        }
                    }
                }
                if (!validB) {
                    mismatches.add(sql + " k=" + k + " unexpected first_value(str)=" + cols[2]);
                    return;
                }
            } else if (!seenBForK[k].equals(cols[2])) {
                mismatches.add(sql + " k=" + k + " inconsistent first_value(str): " + seenBForK[k] + " vs " + cols[2]);
                return;
            }
        }
        if (seenX.size() != 60) {
            mismatches.add(sql + " expected 60 distinct x, got " + seenX.size());
        }
    }

    private static String expectedWindowPartitionQ4(int ki) {
        final StringSink sink = new StringSink();
        sink.put("x\ta\n");
        for (List<Integer> part : partitionNumbersByKey(ki).values()) {
            long countL = 0;
            for (int x : part) {
                if (numL(x) != Numbers.LONG_NULL) {
                    countL++;
                }
            }
            for (int x : part) {
                sink.put(x).put('\t').put(countL).put('\n');
            }
        }
        return sink.toString();
    }

    private static String firstDifference(String expected, String actual) {
        final String[] expectedLines = expected.split("\n"), actualLines = actual.split("\n");
        for (int line = 0; line < Math.min(expectedLines.length, actualLines.length); line++) {
            if (!expectedLines[line].equals(actualLines[line])) {
                return "line " + line + " expected:<" + expectedLines[line] + "> but was:<" + actualLines[line] + '>';
            }
        }
        return "expected " + expectedLines.length + " lines but was " + actualLines.length;
    }

    /**
     * Whether the cells of both texts are equal but for numbers with a relative difference of at most 1e-9.
     */
    private static boolean isNear(String expected, String actual) {
        final String[] expectedCells = expected.split("[\t\n]", -1), actualCells = actual.split("[\t\n]", -1);
        boolean isNear = expectedCells.length == actualCells.length;
        for (int i = 0; isNear && i < expectedCells.length; i++) {
            if (!expectedCells[i].equals(actualCells[i])) {
                try {
                    final double a = Double.parseDouble(expectedCells[i]), b = Double.parseDouble(actualCells[i]);
                    isNear = Math.abs(a - b) <= 1e-9 * Math.max(Math.abs(a), Math.abs(b));
                } catch (NumberFormatException e) {
                    isNear = false;
                }
            }
        }
        return isNear;
    }

    private static boolean matchesLatestPredicate(int pi, int x) {
        final String sy = x % 13 == 0 ? null : "s" + (x % 9);
        final String v = "v" + (x % 5);
        return switch (pi) {
            case 0 -> x * 2 < 30_000;
            case 1 -> v.charAt(1) == '3';
            case 2 -> (v + x).equals("v2107");
            case 3 -> x % 100 == 7;
            case 4 -> false;
            case 5 -> true;
            case 6 -> x < 15_000;
            case 7 -> x < 19_900;
            case 8 -> !((sy == null ? "" : sy) + "x").equals("s3x");
            case 9 -> x > 9_000 && "s3".equals(sy);
            default -> throw new AssertionError("unexpected predicate index: " + pi);
        };
    }

    private static String messageOf(Throwable th) {
        return th instanceof SqlException e ? "[" + e.getPosition() + "] " + e.getFlyweightMessage() : String.valueOf(th.getMessage());
    }

    private static double numD(int x) {
        return x % 9 == 0 ? Double.NaN : (x % 10) / 4.0;
    }

    private static int numI(int x) {
        return x % 7 == 0 ? Numbers.INT_NULL : x % 10;
    }

    private static long numL(int x) {
        return x % 11 == 0 ? Numbers.LONG_NULL : x % 10;
    }

    private static @Nullable String numStr(int x) {
        return x % 6 == 0 ? null : String.valueOf(x % 10);
    }

    private static @Nullable String numSy(int x) {
        return x % 5 == 0 ? null : String.valueOf(x % 10);
    }

    private static @Nullable String numV(int x) {
        return x % 8 == 0 ? null : String.valueOf(x % 10);
    }

    private static String sortedBody(String text) {
        final int nl = text.indexOf('\n');
        if (nl < 0 || nl + 1 >= text.length()) {
            return text;
        }
        final String header = text.substring(0, nl + 1);
        final String[] lines = text.substring(nl + 1).split("\n");
        Arrays.sort(lines);
        return header + String.join("\n", lines) + '\n';
    }

    private static @Nullable Object windowPartitionKey(int ki, int x) {
        return switch (ki) {
            case 0 -> x % 4;
            case 1 -> {
                final long l = numL(x);
                yield l == Numbers.LONG_NULL ? null : l + 1;
            }
            case 2 -> {
                final double d = numD(x);
                yield Double.isNaN(d) ? null : d * 2.0;
            }
            case 3 -> numV(x);
            case 4, 6 -> (numV(x) == null ? "" : numV(x)) + "k";
            case 5 -> String.valueOf(x % 4);
            case 7 -> x * 1_000L; // ts::DATE is milliseconds since epoch
            case 8, 9, 14 -> (x % 10) * 2;
            case 10 -> x % 3 == 0;
            case 11 -> (x % 3) * 10 + (x % 4);
            case 12 -> {
                final long l = numL(x);
                yield Objects.toString(numSy(x), "<null>") + "|" + (l == Numbers.LONG_NULL ? "<null>" : (l + 1));
            }
            case 13 -> x % 3 == 0 ? numStr(x) : null;
            case 15 -> x % 4 == 0 ? null : (x % 10) / 2.0f;
            case 16 -> null; // (v || 'z')::INT parses quietly to INT_NULL for every row
            default -> throw new AssertionError("unexpected key index: " + ki);
        };
    }

    private void assertExpected(String sql, String expected, boolean isStatistic) {
        final QueryResult res = runBatchAndCheck(sql, isStatistic);
        if (res.error != null) {
            mismatches.add(sql + " expected rows but threw: " + res.error);
        } else if (!(isStatistic ? isNear(expected, res.output) : expected.equals(res.output))) {
            mismatches.add(sql + ' ' + firstDifference(expected, res.output));
        }
    }

    private void assertExpectedUnordered(String sql, String expected, boolean isStatistic) {
        final QueryResult res = runBatchAndCheck(sql, isStatistic);
        if (res.error != null) {
            mismatches.add(sql + " expected rows but threw: " + res.error);
            return;
        }
        final String expSorted = sortedBody(expected);
        final String actSorted = sortedBody(res.output);
        if (!(isStatistic ? isNear(expSorted, actSorted) : expSorted.equals(actSorted))) {
            mismatches.add(sql + " [unordered] " + firstDifference(expSorted, actSorted));
        }
    }

    private void assertFails(String sql) {
        final QueryResult res = runBatchAndCheck(sql, false);
        if (res.error == null) {
            mismatches.add(sql + " expected failure but succeeded with: " + res.output);
        }
    }

    private void assertMatchesStored(String exprSql, String storedSql, boolean isStatistic) {
        final QueryResult exprRes = runBatchAndCheck(exprSql, isStatistic);
        final QueryResult storedRes = runBatchAndCheck(storedSql, isStatistic);
        if (exprRes.error != null || storedRes.error != null) {
            if ((exprRes.error == null) != (storedRes.error == null)) {
                mismatches.add(exprSql + " vs stored " + storedSql + ": exprErr=<" + exprRes.error + "> storedErr=<" + storedRes.error + '>');
            }
        } else if (!(isStatistic ? isNear(storedRes.output, exprRes.output) : storedRes.output.equals(exprRes.output))) {
            mismatches.add(exprSql + " vs stored " + firstDifference(storedRes.output, exprRes.output));
        }
    }

    private void assertMatchesSubqueryVolatile(String directSql, String subquerySql, boolean isStatistic) {
        final QueryResult directRes = runBatchAndCheck(directSql, isStatistic);
        final QueryResult subRes = runBatchAndCheck(subquerySql, isStatistic);
        assertSameResult(directSql + " vs subquery", subRes, directRes, isStatistic);
    }

    private void assertNoMismatches() {
        Assert.assertEquals(compared + " queries compared", "", String.join("\n", mismatches));
        Assert.assertTrue(programs.get() > 0);
    }

    private void assertSameResult(String label, QueryResult expected, QueryResult actual, boolean isStatistic) {
        if (!Objects.equals(expected.error, actual.error)) {
            mismatches.add(label + " expected error:<" + expected.error + "> but was:<" + actual.error + '>');
        } else if (expected.error == null && !(isStatistic ? isNear(expected.output, actual.output) : expected.output.equals(actual.output))) {
            mismatches.add(label + ' ' + firstDifference(expected.output, actual.output));
        }
    }

    private void createNumbers() throws Exception {
        execute("CREATE TABLE numbers AS (SELECT x, x % 3 k, (x % 10)::BYTE b, (x % 10)::SHORT sh, ((x % 10) + 48)::INT::CHAR c, "
                + "CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 10)::INT END i, CASE WHEN x % 11 = 0 THEN NULL ELSE x % 10 END l, "
                + "CASE WHEN x % 4 = 0 THEN NULL ELSE (x % 10)::FLOAT END f, CASE WHEN x % 9 = 0 THEN NULL ELSE (x % 10) / 4.0 END d, "
                + "CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 10)::DATE END dt, (x * 1_000_000)::TIMESTAMP ts, "
                + "CASE WHEN x % 12 = 0 THEN NULL ELSE (x * 1_000)::TIMESTAMP::TIMESTAMP_NS END tn, "
                + "CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 10)::STRING END str, CASE WHEN x % 8 = 0 THEN NULL ELSE (x % 10)::VARCHAR END v, "
                + "CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 10)::STRING END::SYMBOL sy, (x % 10)::DECIMAL(2, 0) d8, "
                + "(x % 10)::DECIMAL(4, 1) d16, (x % 10)::DECIMAL(9, 2) d32, (x % 10)::DECIMAL(18, 3) d64, (x % 10)::DECIMAL(38, 4) d128, "
                + "(x % 10)::DECIMAL(76, 5) d256, x % 2 = 0 bo FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private void createNumbersMasked() throws Exception {
        final StringBuilder sql = new StringBuilder("CREATE TABLE numbers_masked AS (SELECT x, k, ts, d, l");
        for (String col : NUMBERS) {
            sql.append(", CASE WHEN x % 5 = 0 THEN NULL ELSE ").append(col).append(" END m_").append(col);
        }
        sql.append(" FROM numbers) TIMESTAMP(ts) PARTITION BY DAY");
        execute(sql.toString());
    }

    /**
     * Runs {@code sql} on the batch engine under {@code workers = 0} and {@code workers = 4}, opening each compiled
     * factory twice, and verifies all four executions agree identically (or within {@link #isNear} for statistics).
     */
    private QueryResult runBatchAndCheck(String sql, boolean isStatistic) {
        String baselineOutput = null;
        String baselineError = null;
        boolean hasBaseline = false;
        for (int workers : new int[]{0, 4}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, workers);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            String actualError = null;
            try (RecordCursorFactory factory = select(sql)) {
                // the plan opens twice, each execution with states of its own
                for (int i = 0; i < 2; i++) {
                    sqlExecutionContext.setRandom(new Rnd(4, 17));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        final String out = actual.toString();
                        if (!hasBaseline) {
                            baselineOutput = out;
                            hasBaseline = true;
                            compared++;
                        } else if (baselineError != null) {
                            mismatches.add(sql + " [workers=" + workers + ", open=" + i + "] expected error:<" + baselineError + "> but succeeded");
                        } else if (!(isStatistic ? isNear(baselineOutput, out) : baselineOutput.equals(out))) {
                            mismatches.add(sql + " [workers=" + workers + ", open=" + i + "] " + firstDifference(baselineOutput, out));
                        }
                    }
                }
            } catch (SqlException | RuntimeException | AssertionError th) {
                actualError = messageOf(th);
            }
            if (actualError != null) {
                if (!hasBaseline) {
                    baselineError = actualError;
                    hasBaseline = true;
                } else if (!Objects.equals(baselineError, actualError)) {
                    mismatches.add(sql + " [workers=" + workers + "] expected error:<" + baselineError + "> but was:<" + actualError + '>');
                }
            } else if (baselineError != null) {
                mismatches.add(sql + " [workers=" + workers + "] expected error:<" + baselineError + "> but succeeded");
            }
        }
        return new QueryResult(baselineOutput, baselineError);
    }

    /**
     * Independent plain-Java oracle checks over {@code numbers} across core aggregate families and data types so bugs
     * shared across serial/parallel paths cannot hide.
     */
    private void verifyIndependentAggregates() {
        long sumI = 0, cntI = 0, bitAndI = -1, bitXorI = 0;
        long sumL = 0, sumB = 0;
        double sumD = 0, sumDD = 0;
        int cntD = 0;
        double weightedNum = 0, weightedDen = 0;
        final StringBuilder strAgg = new StringBuilder();
        for (int x = 1; x <= 60; x++) {
            final int i = numI(x);
            final long l = numL(x);
            final double d = numD(x);
            final String s = numStr(x);
            sumB += x % 10;
            if (i != Numbers.INT_NULL) {
                sumI += i;
                cntI++;
                bitAndI = cntI == 1 ? i : (bitAndI & i);
                bitXorI ^= i;
            }
            if (l != Numbers.LONG_NULL) {
                sumL += l;
            }
            if (!Double.isNaN(d)) {
                sumD += d;
                sumDD += d * d;
                cntD++;
                weightedNum += (x % 10) * d;
                weightedDen += d;
            }
            if (s != null) {
                if (!strAgg.isEmpty()) {
                    strAgg.append(',');
                }
                strAgg.append(s);
            }
        }
        final double avgD = sumD / cntD;
        final double varPopD = sumDD / cntD - avgD * avgD;
        final double stddevSampD = Math.sqrt((sumDD - cntD * avgD * avgD) / (cntD - 1));
        double sumDBoth = 0, sumLBoth = 0, sumDLBoth = 0;
        int nBoth = 0;
        for (int x = 1; x <= 60; x++) {
            final double d = numD(x);
            final long l = numL(x);
            if (!Double.isNaN(d) && l != Numbers.LONG_NULL) {
                sumDBoth += d;
                sumLBoth += l;
                sumDLBoth += d * l;
                nBoth++;
            }
        }
        final double exactCovar = (sumDLBoth - (sumDBoth * sumLBoth) / nBoth) / nBoth;
        final double meanDBoth = sumDBoth / nBoth;
        final double meanLBoth = sumLBoth / nBoth;
        double numCorr = 0, denD = 0, denL = 0;
        for (int x = 1; x <= 60; x++) {
            final double d = numD(x);
            final long l = numL(x);
            if (!Double.isNaN(d) && l != Numbers.LONG_NULL) {
                final double dd = d - meanDBoth;
                final double dl = l - meanLBoth;
                numCorr += dd * dl;
                denD += dd * dd;
                denL += dl * dl;
            }
        }
        final double exactCorr = numCorr / Math.sqrt(denD * denL);
        assertExpected("SELECT sum(i) a FROM numbers", "a\n" + sumI + '\n', false);
        assertExpected("SELECT count(i) a FROM numbers", "a\n" + cntI + '\n', false);
        assertExpected("SELECT bit_and(i) a FROM numbers", "a\n" + bitAndI + '\n', false);
        assertExpected("SELECT bit_xor(i) a FROM numbers", "a\n" + bitXorI + '\n', false);
        assertExpected("SELECT sum(l) a FROM numbers", "a\n" + sumL + '\n', false);
        assertExpected("SELECT sum(b) a FROM numbers", "a\n" + sumB + '\n', false);
        assertExpected("SELECT sum(d64) a FROM numbers", "a\n" + sumB + ".000\n", false);
        assertExpected("SELECT avg(d) a FROM numbers", "a\n" + avgD + '\n', true);
        assertExpected("SELECT var_pop(d) a FROM numbers", "a\n" + varPopD + '\n', true);
        assertExpected("SELECT stddev_samp(d) a FROM numbers", "a\n" + stddevSampD + '\n', true);
        assertExpected("SELECT covar_pop(d, l) a FROM numbers", "a\n" + exactCovar + '\n', true);
        assertExpected("SELECT corr(l, d) a FROM numbers", "a\n" + exactCorr + '\n', true);
        assertExpected("SELECT vwap(b, d) a FROM numbers", "a\n" + (weightedNum / weightedDen) + '\n', true);
        assertExpected("SELECT weighted_avg(b, d) a FROM numbers", "a\n" + (weightedNum / weightedDen) + '\n', true);
        assertExpected("SELECT string_agg(str, ',') a FROM numbers", "a\n" + strAgg + '\n', false);
        assertExpected("SELECT bool_or(bo) a FROM numbers", "a\ntrue\n", false);
        assertExpected("SELECT bool_or(CASE WHEN x % 5 = 0 THEN NULL ELSE bo END) a FROM numbers", "a\ntrue\n", false);
    }

    /**
     * Independent plain-Java oracle checks over {@code numbers} across core window functions and all five window specs.
     */
    private void verifyIndependentWindows() {
        // 1. OVER (ORDER BY ts) running sum/count/first_value/last_value/nth_value/lag/lead on i and l
        final StringSink expSumTs = new StringSink();
        expSumTs.put("x\ta\n");
        final StringSink expLagDefault = new StringSink();
        expLagDefault.put("x\ta\n");
        final StringSink expLeadCol = new StringSink();
        expLeadCol.put("x\ta\n");
        long runSum = 0;
        boolean hasAny = false;
        for (int x = 1; x <= 60; x++) {
            final int i = numI(x);
            if (i != Numbers.INT_NULL) {
                runSum += i;
                hasAny = true;
            }
            expSumTs.put(x).put('\t');
            appendDouble(expSumTs, hasAny ? (double) runSum : Double.NaN);
            expSumTs.put('\n');
            final int lagVal = x == 1 ? 3 : numI(x - 1);
            expLagDefault.put(x).put('\t').put(lagVal).put('\n');
            final long leadVal = x == 60 ? numL(x) : (numI(x + 1) == Numbers.INT_NULL ? Numbers.LONG_NULL : numI(x + 1));
            expLeadCol.put(x).put('\t').put(leadVal).put('\n');
        }
        assertExpected("SELECT x, sum(i) OVER (ORDER BY ts) a FROM numbers", expSumTs.toString(), false);
        assertExpected("SELECT x, lag(i, 1, 3) OVER (ORDER BY ts) a FROM numbers", expLagDefault.toString(), false);
        assertExpected("SELECT x, lead(i, 1, l) OVER (ORDER BY ts) a FROM numbers", expLeadCol.toString(), false);

        // 2. OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) with masked expression
        final StringSink expFrame = new StringSink();
        expFrame.put("x\ta\n");
        for (int k = 0; k < 3; k++) {
            final List<Integer> xs = new ArrayList<>();
            for (int x = 1; x <= 60; x++) {
                if (x % 3 == k) {
                    xs.add(x);
                }
            }
            for (int idx = 0; idx < xs.size(); idx++) {
                long s = 0;
                boolean any = false;
                for (int j = Math.max(0, idx - 2); j <= idx; j++) {
                    final int rx = xs.get(j);
                    if (rx % 5 != 0 && numI(rx) != Numbers.INT_NULL) {
                        s += numI(rx);
                        any = true;
                    }
                }
                expFrame.put(xs.get(idx)).put('\t');
                appendDouble(expFrame, any ? (double) s : Double.NaN);
                expFrame.put('\n');
            }
        }
        assertExpectedUnordered(
                "SELECT x, sum(CASE WHEN x % 5 = 0 THEN NULL ELSE i END) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) a FROM numbers",
                expFrame.toString(), false);

        // 3. OVER (PARTITION BY k ORDER BY d DESC): QuestDB default frame without explicit RANGE is ROWS UNBOUNDED PRECEDING .. CURRENT ROW,
        //    sorted DESC NULLS LAST with ties broken stably by input row order (x ASC).
        final StringSink expRowsDDesc = new StringSink();
        expRowsDDesc.put("x\ta\n");
        for (int k = 0; k < 3; k++) {
            final List<Integer> xs = new ArrayList<>();
            for (int x = 1; x <= 60; x++) {
                if (x % 3 == k) {
                    xs.add(x);
                }
            }
            xs.sort((a, b) -> compareDoubleNullsFirst(numD(b), numD(a)));
            long cnt = 0;
            for (int rx : xs) {
                if (numI(rx) != Numbers.INT_NULL) {
                    cnt++;
                }
                expRowsDDesc.put(rx).put('\t').put(cnt).put('\n');
            }
        }
        assertExpectedUnordered("SELECT x, count(i) OVER (PARTITION BY k ORDER BY d DESC) a FROM numbers", expRowsDDesc.toString(), false);
    }

    private void verifyLinesCountAndOrder(QueryResult res, String expectedHeader, int expectedRows, boolean expectXDesc) {
        if (res.error != null) {
            mismatches.add("unexpected error: " + res.error);
            return;
        }
        final String[] lines = res.output.split("\n");
        if (lines.length != expectedRows + 1 || !expectedHeader.equals(lines[0])) {
            mismatches.add("expected header '" + expectedHeader + "' and " + expectedRows + " rows, got " + (lines.length - 1));
            return;
        }
        if (expectXDesc) {
            for (int i = 1; i <= expectedRows; i++) {
                final int expectedX = expectedRows - i + 1;
                if (!lines[i].startsWith(expectedX + "\t")) {
                    mismatches.add("row " + i + " expected x=" + expectedX + " but was: " + lines[i]);
                    return;
                }
            }
        }
    }

    private void verifyRetainedJoinRnd(QueryResult res) {
        if (res.error != null) {
            mismatches.add("retained join rnd failed: " + res.error);
            return;
        }
        final String[] lines = res.output.split("\n");
        if (lines.length != 61 || !"x\tt\ts\ty".equals(lines[0])) {
            mismatches.add("retained join rnd bad header/count: " + lines.length);
            return;
        }
        final StringSink tsSink = new StringSink();
        for (int x = 1; x <= 60; x++) {
            final String[] cols = lines[x].split("\t", -1);
            tsSink.clear();
            MicrosFormatUtils.appendDateTimeUSec(tsSink, x - 1L);
            final String expectedY = numI(x) == Numbers.INT_NULL ? "" : String.valueOf(numI(x));
            if (cols.length != 4 || !String.valueOf(x).equals(cols[0]) || !tsSink.toString().equals(cols[1])
                    || !(cols[2].isEmpty() || "p".equals(cols[2]) || "q".equals(cols[2]))
                    || !expectedY.equals(cols[3])) {
                mismatches.add("retained join rnd row " + x + " mismatch: " + lines[x]);
                return;
            }
        }
    }

    private void verifyRetainedLimitNeg4(QueryResult res) {
        if (res.error != null) {
            mismatches.add("retained limit -4 failed: " + res.error);
            return;
        }
        final String[] lines = res.output.split("\n");
        if (lines.length != 5 || !"x\tt\tr".equals(lines[0])) {
            mismatches.add("retained limit -4 bad header/count: " + lines.length);
            return;
        }
        final StringSink tsSink = new StringSink();
        for (int i = 0; i < 4; i++) {
            final int x = 57 + i;
            tsSink.clear();
            // LIMIT -4 slices the scan tail before projection, so timestamp_sequence(0, 7) runs on the 4 output rows.
            MicrosFormatUtils.appendDateTimeUSec(tsSink, i * 7L);
            final String[] cols = lines[i + 1].split("\t", -1);
            if (cols.length != 3 || !String.valueOf(x).equals(cols[0]) || !tsSink.toString().equals(cols[1])) {
                mismatches.add("retained limit -4 row " + i + " mismatch: " + lines[i + 1]);
                return;
            }
            if (!"null".equals(cols[2])) {
                final long r = Long.parseLong(cols[2]);
                if (r < 0 || r > 50) {
                    mismatches.add("retained limit -4 r out of range: " + r);
                }
            }
        }
    }

    private void verifySymbolApproxDistinct(String sql, String[] vals, int shape) {
        final QueryResult res = runBatchAndCheck(sql, false);
        if (res.error != null) {
            mismatches.add(sql + " failed: " + res.error);
            return;
        }
        if (shape == 0) {
            final Set<String> set = new HashSet<>();
            for (String v : vals) {
                if (v != null) {
                    set.add(v);
                }
            }
            final long actual = Long.parseLong(res.output.split("\n")[1]);
            if (set.isEmpty() ? actual != 0 : Math.abs(actual - set.size()) > 1) {
                mismatches.add(sql + " expected approx distinct near " + set.size() + " got " + actual);
            }
        }
    }

    private void verifySymbolCountSummary(QueryResult res, long expectedTotal) {
        if (res.error != null) {
            mismatches.add("symbol count summary failed: " + res.error);
            return;
        }
        final String[] lines = res.output.split("\n");
        if (lines.length < 2 || !"s\tc".equals(lines[0])) {
            mismatches.add("symbol count summary bad header: " + res.output);
            return;
        }
        long total = 0;
        for (int i = 1; i < lines.length; i++) {
            final String[] cols = lines[i].split("\t", -1);
            if (cols.length != 2 || !(cols[0].isEmpty() || "a".equals(cols[0]) || "b".equals(cols[0]))) {
                mismatches.add("symbol count summary bad row: " + lines[i]);
                return;
            }
            total += Long.parseLong(cols[1]);
        }
        if (total != expectedTotal) {
            mismatches.add("symbol count summary expected total " + expectedTotal + " got " + total);
        }
    }

    private void verifySymbolModeQuery(String sql, String[] vals, int shape) {
        final QueryResult res = runBatchAndCheck(sql, false);
        if (res.error != null) {
            mismatches.add(sql + " failed: " + res.error);
            return;
        }
        if (shape == 0) {
            final Map<String, Integer> freq = new HashMap<>();
            int maxFreq = 0;
            for (String v : vals) {
                if (v != null) {
                    final int f = freq.merge(v, 1, Integer::sum);
                    if (f > maxFreq) {
                        maxFreq = f;
                    }
                }
            }
            final String[] lines = res.output.split("\n", -1);
            final String winner = lines.length >= 2 ? lines[1] : "";
            if (maxFreq == 0) {
                if (!winner.isEmpty()) {
                    mismatches.add(sql + " expected null mode, got: " + winner);
                }
            } else if (freq.getOrDefault(winner, 0) != maxFreq) {
                mismatches.add(sql + " mode winner '" + winner + "' does not attain max frequency " + maxFreq);
            }
        }
    }

    private record QueryResult(@Nullable String output, @Nullable String error) {
    }
}
