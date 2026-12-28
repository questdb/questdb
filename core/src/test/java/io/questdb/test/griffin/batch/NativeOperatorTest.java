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
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Compares the operators that read expressions with the LEGACY engine, which shares none of their code, where the Rust
 * expression engine computes those expressions: the arguments of aggregates and windows, the keys of joins and
 * partitions, and the predicate of a latest read. Results, errors and error positions must be the same.
 */
public class NativeOperatorTest extends AbstractCairoTest {
    // each column of the table numbers() creates holds small numbers, or what holds them in its type
    private static final String[] NUMBERS = {
            "b", "sh", "c", "i", "l", "f", "d", "dt", "ts", "tn", "str", "v", "sy", "d8", "d16", "d32", "d64", "d128", "d256", "bo"
    };
    // the variances, covariances, correlations and regressions
    private static final Pattern STATISTIC = Pattern.compile("(stddev|var|covar|corr|regr)(_|\\()");
    private final List<String> mismatches = new ArrayList<>();
    private final AtomicInteger programs = new AtomicInteger();
    private int compared;

    @Before
    public void installHooks() {
        programs.set(0);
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
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        super.tearDown();
    }

    @Test
    public void testAggregateArgumentConversions() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            final String[] aggregates = {
                    "sum(%s)", "avg(%s)", "min(%s)", "max(%s)", "count(%s)", "first(%s)", "last(%s)", "first_not_null(%s)", "last_not_null(%s)",
                    "count_distinct(%s)", "ksum(%s)", "nsum(%s)", "stddev_samp(%s)", "var_pop(%s)", "geomean(%s)", "corr(%s, d)", "corr(d, %s)",
                    "covar_pop(%s, l)", "arg_max(%s, l)", "arg_max(%s, ts)", "arg_max(%s, d)", "arg_max(d, %s)", "arg_min(ts, %s)", "arg_min(%s, d)",
                    "bit_and(%s)", "bit_xor(%s)", "string_agg(%s, ',')", "string_distinct_agg(%s, ',')", "mode(%s)", "vwap(%s, d)", "vwap(d, %s)",
                    "approx_count_distinct(%s)", "weighted_avg(%s, d)", "bool_or(%s)"
            };
            for (String aggregate : aggregates) {
                for (String column : NUMBERS) {
                    // the column itself, whose getter converts it, and a call over it, whose rows can be NULL
                    for (String value : new String[]{column, "CASE WHEN x % 5 = 0 THEN NULL ELSE " + column + " END"}) {
                        final String call = aggregate.formatted(value);
                        final boolean isStatistic = STATISTIC.matcher(call).lookingAt();
                        compare("SELECT " + call + " a FROM numbers", isStatistic);
                        compare("SELECT k, " + call + " a FROM numbers ORDER BY k", isStatistic);
                    }
                }
            }
            assertNoMismatches();
            Assert.assertTrue(String.valueOf(compared), compared > 1_000);
        });
    }

    @Test
    public void testAggregateSymbolArguments() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            for (String symbol : new String[]{"(l % 4)::SYMBOL", "CASE WHEN l > 5 THEN sy ELSE 'none'::SYMBOL END", "concat('k', l % 3)::SYMBOL", "NULL::SYMBOL"}) {
                for (String aggregate : new String[]{"first", "last", "first_not_null", "last_not_null", "count", "count_distinct", "mode",
                        "approx_count_distinct", "min", "max"}) {
                    final String call = aggregate + "(" + symbol + ")";
                    compare("SELECT " + call + " a FROM numbers");
                    compare("SELECT k, " + call + " a, " + aggregate + "(sy) b FROM numbers ORDER BY k");
                    compare("SELECT a, count() FROM (SELECT x, " + call + " a FROM numbers) ORDER BY a");
                    compare("SELECT ts, " + call + " a FROM numbers SAMPLE BY 1m");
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
            for (String value : new String[]{"m * m * m * m * m", "(m * m * m * m * m)::STRING", "(m * m * m * m * m)::DOUBLE", "coalesce(m, m * m * m * m * m)"}) {
                for (String aggregate : new String[]{"first", "last", "first_not_null", "last_not_null", "min", "max", "sum", "count", "count_distinct"}) {
                    final String call = aggregate + "(" + value + ")";
                    if ("last".equals(aggregate)) {
                        // BATCH computes the value of the last row alone, LEGACY that of each
                        compare("SELECT " + value + " a FROM dec LIMIT -1", "SELECT " + call + " a FROM dec", false);
                    } else {
                        compare("SELECT " + call + " a FROM dec");
                    }
                    compare("SELECT " + call + " a, max(x) b FROM dec WHERE x < 703");
                    compare("SELECT k, " + call + " a FROM dec ORDER BY k");
                    compare("SELECT k, " + call + " FILTER (WHERE x < 1_000) a FROM dec ORDER BY k");
                    compare("SELECT ts, " + call + " a FROM dec SAMPLE BY 1m");
                    compare("SELECT k, arg_max(" + value + ", x) a, arg_min(x, " + value + ") b FROM dec ORDER BY k");
                }
            }
            compare("SELECT k, first(c::STRING::INT / 0) a, last(str::DOUBLE) b, first(v || 'x') c FROM numbers ORDER BY k");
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
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                compare("SELECT n.x, o.id FROM numbers n " + join + " o ON n.i = o.i AND n.d * 2 > o.d - n.x ORDER BY n.x, o.id");
                compare("SELECT n.x, o.id FROM numbers n " + join + " o ON n.i + 1 = o.i ORDER BY n.x, o.id");
                compare("SELECT n.x, o.id FROM numbers n " + join + " o ON left(n.v, 1) = left(o.v, 1) AND length(n.str) + o.id > 5 ORDER BY n.x, o.id");
                compare("SELECT n.x, o.id FROM numbers n " + join + " o ON n.sy = o.sy AND concat(n.v, o.v) <> '33' ORDER BY n.x, o.id");
                compare("SELECT n.x, o.id FROM numbers n " + join + " o ON n.x + o.id < 7 ORDER BY n.x, o.id");
                compare("SELECT n.x, o.id FROM numbers n " + join + " o ON n.i = o.i AND (o.v || 'z')::INT > 0 ORDER BY n.x, o.id");
            }
            compare("SELECT n.x, o.id FROM numbers n ASOF JOIN o ON (sy)");
            compare("SELECT n.x, o.id FROM numbers n ASOF JOIN (o WHERE d * 2 > 7) o ON (sy)");
            compare("SELECT n.x, o.id FROM numbers n LT JOIN o ON (i) WHERE o.d + n.x > 5");
            compare("SELECT n.x, o.id FROM numbers n CROSS JOIN o WHERE n.x * o.id = 12 ORDER BY n.x, o.id");
            assertNoMismatches();
        });
    }

    @Test
    public void testLatestPredicates() throws Exception {
        assertMemoryLeak(() -> {
            for (String index : new String[]{"", " INDEX", " INDEX TYPE POSTING"}) {
                execute("DROP TABLE IF EXISTS lt");
                execute("CREATE TABLE lt (ts TIMESTAMP, sy SYMBOL" + index + ", l LONG, v VARCHAR, m DECIMAL(18, 2)) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("INSERT INTO lt SELECT (x * 1_000_000)::TIMESTAMP, CASE WHEN x % 13 = 0 THEN NULL ELSE 's' || (x % 9) END, x, 'v' || (x % 5), "
                        + "CASE WHEN x = 19_990 THEN 9999999999999999.99m ELSE 1.25m END FROM long_sequence(20_000)");
                for (String predicate : new String[]{"l * 2 < 30_000", "substring(v, 2, 1) = '3'", "v || l = 'v2107'", "l % 100 = 7 OR l IS NULL", "l < 0",
                        "m * m * m * m * m > 1", "m * m * m * m * m > 1 AND l < 15_000", "l < (SELECT max(l) - 100 FROM lt)", "sy::STRING || 'x' <> 's3x'", "CASE WHEN l > 9_000 THEN sy END = 's3'"}) {
                    compare("SELECT * FROM (SELECT * FROM lt WHERE " + predicate + " LATEST ON ts PARTITION BY sy) ORDER BY ts");
                    compare("SELECT * FROM (SELECT * FROM lt WHERE sy IN ('s1', 's4', 's8') AND " + predicate + " LATEST ON ts PARTITION BY sy) ORDER BY ts");
                    compare("SELECT sy, l FROM (lt LATEST ON ts PARTITION BY sy) WHERE " + predicate + " ORDER BY l");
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
            compare("SELECT x, x + 1 a, a * 2 b FROM numbers");
            compare("SELECT x + 1 a, a b, b + a c, x d FROM numbers");
            compare("SELECT x + 1 a, a b FROM numbers");
            compare("SELECT d + 1 a, a + i b, b * a c, c - l e, x % 3 f, f + e g FROM numbers");
            compare("SELECT str || 'a' a, a || 'b' b, length(b) c, b::SYMBOL s, s || 'c' e FROM numbers");
            compare("SELECT CASE WHEN x % 2 = 0 THEN d64 END a, a + 1 b, a IS NULL c, bo AND c e FROM numbers");
            // a row fails where the column it reads, or the column itself, fails
            compare("SELECT x, (CASE WHEN x = 40 THEN 'z' ELSE str END)::DOUBLE a, a + 1 b FROM numbers");
            compare("SELECT x, x - 20 a, 100::DECIMAL(6, 2) / a b, b + 1 c FROM numbers");
            // under the stages that read a part of the rows or of the columns
            compare("SELECT x, x + 1 a, a * 2 b FROM numbers LIMIT 3");
            compare("SELECT x, x + 1 a, a * 2 b FROM numbers LIMIT -3");
            compare("SELECT x, x + 1 a, a * 2 b FROM numbers ORDER BY d DESC, x LIMIT 7");
            compare("SELECT x, b FROM (SELECT x, x + 1 a, a * 2 b FROM numbers) WHERE b > 50 ORDER BY b DESC");
            compare("SELECT b, count() FROM (SELECT x % 7 a, a % 3 b FROM numbers) ORDER BY b");
            compare("SELECT x, x + 1 a, a * 2 b FROM numbers WHERE x < 0");
            assertNoMismatches();
        });
    }

    @Test
    public void testRetainedComputedColumns() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            // an operator that keeps the batches of a projection keeps what a row drew, and the dictionary its keys are of
            final String many = "(SELECT x, timestamp_sequence(0, 1_000) t, (x % 700)::STRING::SYMBOL y, x % 10 k FROM long_sequence(5_000))";
            compare("SELECT x, t, y FROM " + many + " ORDER BY k, x DESC");
            compare("SELECT x, t, y FROM " + many + " ORDER BY y, t DESC");
            compare("SELECT x, t, y FROM " + many + " ORDER BY t DESC LIMIT 5");
            compare("SELECT y, min(t) a, max(t) b, count() c FROM " + many + " ORDER BY y");
            compare("SELECT x, r, s FROM (SELECT x, rnd_int(0, 100, 5) r, rnd_symbol('a', 'b', NULL) s FROM long_sequence(5_000)) ORDER BY x DESC");
            compare("SELECT x, r FROM (SELECT x, rnd_double(4) r FROM long_sequence(5_000)) ORDER BY r, x");
            compare("SELECT s, count() c FROM (SELECT rnd_symbol('a', 'b', NULL) s FROM long_sequence(5_000)) ORDER BY s");
            compare("SELECT DISTINCT y FROM (SELECT sy || 'z' y FROM (SELECT sy::STRING sy FROM numbers)) ORDER BY y");
            compare("SELECT a.x, a.t, b.s, b.y FROM (SELECT x, timestamp_sequence(0, 1) t FROM numbers) a "
                    + "JOIN (SELECT x, rnd_symbol('p', 'q', NULL) s, i::SYMBOL y FROM numbers) b ON (x) ORDER BY x");
            compare("SELECT a.x, b.y, b.t FROM numbers a LEFT JOIN (SELECT x * 2 x, i::SYMBOL y, timestamp_sequence(0, 1) t FROM numbers) b ON (x) ORDER BY x, y");
            compare("SELECT x, i::SYMBOL y FROM numbers UNION ALL SELECT x, l::SYMBOL y FROM numbers ORDER BY x, y");
            compare("SELECT x, y, lag(y) OVER (ORDER BY ts) a, count() OVER (PARTITION BY y) c FROM (SELECT x, ts, i::SYMBOL y FROM numbers)");
            compare("SELECT x, t, lead(t, 3) OVER (ORDER BY x DESC) a FROM (SELECT x, timestamp_sequence(0, 7) t FROM numbers)");
            compare("SELECT x, t, r FROM (SELECT x, timestamp_sequence(0, 7) t, rnd_long(0, 50, 3) r FROM numbers) LIMIT -4");
            compare("SELECT y, last(t) a FROM (SELECT ts, i::SYMBOL y, timestamp_sequence(0, 7) t FROM numbers) TIMESTAMP(ts) SAMPLE BY 20s ORDER BY y, a");
            assertNoMismatches();
        });
    }

    @Test
    public void testVolatileArguments() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            // the sequence of the execution serves the rows in turn, and the calls of a row from left to right
            compare("SELECT sum(rnd_int(0, 100, 0)) a, max(rnd_double()) b, min(rnd_long(0, 9, 2)) c FROM numbers");
            compare("SELECT k, avg(rnd_double() * x) a FROM numbers ORDER BY k");
            compare("SELECT k, first(rnd_int()) a FROM numbers ORDER BY k");
            compare("SELECT sum(CASE WHEN x % 2 = 0 THEN rnd_double() ELSE x END) a, sum(rnd_double()) b FROM numbers");
            compare("SELECT max(rnd_str('a', 'b', 'c')) a, first(rnd_symbol('a', 'b', 'c')) b FROM numbers");
            compare("SELECT bool_or(rnd_boolean()) a, bool_and(rnd_boolean()) b FROM numbers");
            // a volatile call without a sequence, which a batch computes in the order of its rows
            compare("SELECT k, count(txid_current()) a, sum(x) b FROM numbers ORDER BY k");
            compare("SELECT bool_or(txid_current() < 0) a, bool_and(txid_current() > 0) b FROM numbers");
            compare("SELECT x, sum(rnd_double(3)) OVER (ORDER BY ts) a, avg(rnd_int(0, 10, 0)) OVER (PARTITION BY k) b FROM numbers");
            compare("SELECT x, lag(rnd_double(3)) OVER (ORDER BY ts) a, row_number() OVER (PARTITION BY rnd_int(0, 2, 0)) b FROM numbers");
            compare("SELECT x, first_value(rnd_double(3)) OVER (PARTITION BY k ORDER BY ts) a FROM numbers");
            assertNoMismatches();
        });
    }

    @Test
    public void testWindowArgumentConversions() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            final String[] calls = {
                    "sum(%s)", "avg(%s)", "min(%s)", "max(%s)", "count(%s)", "first_value(%s)", "last_value(%s)", "nth_value(%s, 2)",
                    "lag(%s)", "lead(%s, 2)", "lag(%s, 1, 3)", "lead(%s, 1, l)", "ksum(%s)", "stddev_samp(%s)", "corr(%s, d)"
            };
            final String[] windows = {"", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY d DESC", "PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW"};
            for (String call : calls) {
                for (String column : NUMBERS) {
                    for (String value : new String[]{column, "CASE WHEN x % 5 = 0 THEN NULL ELSE " + column + " END"}) {
                        for (String window : windows) {
                            compare("SELECT x, " + call.formatted(value) + " OVER (" + window + ") a FROM numbers", STATISTIC.matcher(call).lookingAt());
                        }
                    }
                }
            }
            assertNoMismatches();
            Assert.assertTrue(String.valueOf(compared), compared > 500);
        });
    }

    @Test
    public void testWindowPartitionKeys() throws Exception {
        assertMemoryLeak(() -> {
            createNumbers();
            for (String key : new String[]{"x % 4", "l + 1", "d * 2", "left(v, 1)", "concat(v, 'k')", "(x % 4)::SYMBOL", "concat(v, 'k')::SYMBOL", "ts::DATE",
                    "d64 * 2", "d128 * 2", "x % 3 = 0", "k, x % 4", "sy, l + 1", "CASE WHEN x % 3 = 0 THEN str END", "sh + b", "f / 2", "(v || 'z')::INT"}) {
                compare("SELECT x, row_number() OVER (PARTITION BY " + key + " ORDER BY ts) a, sum(l) OVER (PARTITION BY " + key + ") b FROM numbers");
                compare("SELECT x, avg(d + 1) OVER (PARTITION BY " + key + " ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) a FROM numbers");
                compare("SELECT x, rank() OVER (PARTITION BY " + key + " ORDER BY d) a, lag(l) OVER (PARTITION BY " + key + " ORDER BY ts) b FROM numbers");
                compare("SELECT x, max(l * 2) OVER (PARTITION BY " + key + ") a, first_value(str) OVER (PARTITION BY k) b FROM numbers");
                compare("SELECT x, count(l) OVER (PARTITION BY " + key + ") a FROM numbers");
                compare("SELECT x, sum(l) OVER (PARTITION BY " + key + ") a, sum(d) OVER (PARTITION BY k, " + key + ") b FROM numbers WHERE x > 100");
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
            for (String call : new String[]{"sum(q.d * 2)", "sum(q.d + n.x)", "avg(q.id)", "max(q.str)", "first(q.str || n.v)", "last(q.sy)", "first((q.str || n.v)::SYMBOL)",
                    "count(q.d / n.l)", "sum(q.m)", "arg_max(q.d, q.str)", "min(CASE WHEN q.id % 2 = 0 THEN q.d END)", "sum((q.str || 'z')::INT)", "last(q.m * n.d8)",
                    "count_distinct(q.id % 7)"}) {
                compare("SELECT n.x, " + call + " a FROM numbers n WINDOW JOIN q ON (sy) RANGE BETWEEN 5 second PRECEDING AND 5 second FOLLOWING");
                compare("SELECT n.x, " + call + " a, sum(q.id) b FROM numbers n WINDOW JOIN q RANGE BETWEEN 2 second PRECEDING AND 1 second FOLLOWING");
                compare("SELECT n.x, " + call + " a FROM numbers n WINDOW JOIN q ON n.sy = q.sy AND q.d > n.x / 2.0 RANGE BETWEEN 9 second PRECEDING AND 5 second FOLLOWING");
            }
            assertNoMismatches();
        });
    }

    /**
     * Whether the cells of both texts are equal but for numbers with a relative difference of at most 1e-9: the kernels add
     * the rows of a statistic up in lanes, so the terms of its recurrence round in another order than legacy's.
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

    private static String messageOf(Throwable th) {
        return th instanceof SqlException e ? "[" + e.getPosition() + "] " + e.getFlyweightMessage() : String.valueOf(th.getMessage());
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

    private void assertNoMismatches() {
        Assert.assertEquals(compared + " queries compared", "", String.join("\n", mismatches));
        Assert.assertTrue(programs.get() > 0);
    }

    /**
     * Compares the rows of {@code sql} or its error, and keeps what differs for {@link #assertNoMismatches}.
     */
    private void compare(String sql) {
        compare(sql, false);
    }

    private void compare(String sql, boolean isStatistic) {
        compare(sql, sql, isStatistic);
    }

    /**
     * Compares the rows of {@code sql} with those that LEGACY returns for {@code reference}, those of a query of
     * {@link #STATISTIC} as {@link #isNear} does.
     */
    private void compare(String reference, String sql, boolean isStatistic) {
        final StringSink expected = new StringSink();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        String error = null;
        try {
            sqlExecutionContext.setRandom(new Rnd(4, 17));
            printSql(reference, expected);
            compared++;
        } catch (SqlException | RuntimeException th) {
            error = messageOf(th);
        }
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
                        if (error == null && !(isStatistic ? isNear(expected.toString(), actual.toString()) : expected.toString().contentEquals(actual))) {
                            mismatches.add(sql + " [workers=" + workers + ", open=" + i + "] " + firstDifference(expected.toString(), actual.toString()));
                        }
                    }
                }
            } catch (SqlException | RuntimeException | AssertionError th) {
                actualError = messageOf(th);
            }
            if (!Objects.equals(error, actualError)) {
                mismatches.add(sql + " [workers=" + workers + "] expected error:<" + error + "> but was:<" + actualError + '>');
            }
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
}
