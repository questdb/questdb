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

package io.questdb.test.griffin.engine.functions.bool;

import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Pins which conjuncts {@code BooleanFilterReorderer} may move ahead of a conjunct written before
 * them: only those that cannot fail on any row of a table scan
 * ({@code Function.isInfallible()}). Each case compiles {@code WHERE <guard> AND <conjunct>}, where
 * the guard costs more than the conjunct and cannot move itself, and asserts the order of the
 * filter in the plan. The plan renders the conjunct the way the plan of {@code WHERE <conjunct>}
 * alone renders it, so each case reads that rendering from the conjunct's own plan.
 */
public class BooleanFilterReordererInfallibleTest extends AbstractCairoTest {
    // Fails through an argument the JSON extraction computes, so it never moves itself; at
    // COMPLEXITY_JSON it costs more than every conjunct below.
    // Rejects every row of the table that holds the value extremes.
    private static final String EXTREMES_GUARD = "json_extract(v, '$.k') = 'never'";
    private static final String GUARD = "json_extract(v2, '$.k') = 'x'";

    // Conjuncts over arguments that can fail or that no opt-in covers: none moves ahead of the guard.
    private static final String[] FALLIBLE_CONJUNCTS = {
            // CHAR
            "c = 'x'",
            "c::INT > 5",
            // DECIMAL of each width
            "d8 > 1",
            "d16 = 1.5m",
            "d32 < 2",
            "d64 IS NULL",
            "d128 > 0",
            "d256 = 1",
            // UUID, IPv4, LONG256, GEOHASH, arrays, INTERVAL
            "u = '11111111-1111-1111-1111-111111111111'",
            "ip = '1.2.3.4'",
            "l256 IS NULL",
            "g = #sp05",
            "arr[1] > 0",
            "t2 IN interval('2021-01-01', '2021-02-01')",
            // VARCHAR, STRING and bind variables read as numbers
            "v = 12",
            "v > 5",
            "s = 12",
            "s > 5",
            "v + 1 > 5",
            "i = $4",
            // timestamps of two units, converted per row
            "t2 = tn",
            "t2 < tn",
            "tn < '2021-01-01'",
            "t2 BETWEEN t3 AND tn",
            "t2 BETWEEN tn AND t3",
            "t2 BETWEEN tn AND tn2",
            // IN over a column element
            "i IN (i2, 3)",
            // arithmetic, casts and other functions
            "i + 1 > 0",
            "i::LONG > 0",
            "length(v) > 0",
            "replace(v, 'a', 'b') = 'x'",
            "now() > t2",
            // a comparison of an argument that can fail with one that cannot, on either side
            "i + 1 < i2",
            "l + 1 = l2",
            "l = l2 + 1",
            "l + 1 < l2",
            "(sh + 1)::SHORT = sh2",
            "sh = (sh2 + 1)::SHORT",
            "(b + 1)::BYTE = b2",
            "b = (b2 + 1)::BYTE",
            "dbl + 1 = dbl2",
            "dbl = dbl2 + 1",
            "dbl + 1 < dbl2",
            "t2::DATE = dt",
            "dt = t2::DATE",
            "t2::DATE < dt",
            "dt < t2::DATE",
            "dateadd('d', 1, t2) = t3",
            "t2 = dateadd('d', 1, t3)",
            "dateadd('d', 1, t2) < t3",
            "dateadd('d', 1, t2) BETWEEN t3 AND t2",
            "t2 BETWEEN dateadd('d', 1, t3) AND t3",
            "t2 BETWEEN t3 AND dateadd('d', 1, t3)",
            "(v > 5) = bo",
            "bo = (v > 5)",
            "replace(v, 'a', 'b') = v2",
            "v = replace(v2, 'a', 'b')",
            "s::VARCHAR = v2",
            "v = s2::VARCHAR",
            "s::VARCHAR = s2",
            "v = s || 'a'",
            "replace(v, 'a', 'b') = s",
            "s || 'a' = s2",
            "s = s2 || 'a'",
            "concat(sym, 'a')::SYMBOL = s",
            "sym = s || 'a'",
            "starts_with(s || 'a', 'ab')",
            "starts_with(s, s2 || 'a')",
            "starts_with(replace(v, 'a', 'b'), v2)",
            "starts_with(v, replace(v2, 'a', 'b'))",
            "starts_with(s::VARCHAR, v2)",
            "starts_with(v, s::VARCHAR)",
            "replace(v, 'a', 'b') = $4",
            "starts_with(replace(v, 'a', 'b'), 'ab')",
            // each opt-in that reads one argument per row, over an argument that can fail or that no
            // opt-in covers: replace() gives a STRING, starts_with() over it a BOOLEAN, a cast a
            // VARCHAR or a SYMBOL, arithmetic a number and dateadd() a timestamp of either unit
            "replace(v, 'a', 'b') LIKE 'a%'",
            "replace(v, 'a', 'b') LIKE '%a'",
            "replace(v, 'a', 'b') LIKE '%a%'",
            "replace(v, 'a', 'b') LIKE 'a%c'",
            "replace(v, 'a', 'b') LIKE $5",
            "replace(v, 'a', 'b') ILIKE 'a%'",
            "replace(v, 'a', 'b') ILIKE '%a'",
            "replace(v, 'a', 'b') ILIKE '%a%'",
            "replace(v, 'a', 'b') ~ 'a'",
            "replace(v, 'a', 'b') ~ $5",
            "replace(v, 'a', 'b') !~ 'a'",
            "replace(v, 'a', 'b') IN ('a', 'b')",
            "replace(v, 'a', 'b') IN ($5, 'b')",
            "replace(v, 'a', 'b') IS NULL",
            "replace(v, 'a', 'b') = ''",
            "NOT starts_with(replace(v, 'a', 'b'), 'ab')",
            "s::VARCHAR LIKE 'abc%'",
            "s::VARCHAR LIKE '%abc'",
            "s::VARCHAR LIKE '%a%'",
            "s::VARCHAR LIKE '%abc%'",
            "s::VARCHAR LIKE '%abcdefghij%'",
            "s::VARCHAR ILIKE 'abc%'",
            "s::VARCHAR ILIKE '%abc'",
            "s::VARCHAR ILIKE '%abc%'",
            "s::VARCHAR IN ('a', 'b')",
            "s::VARCHAR IN ($4, 'b')",
            "s::VARCHAR = 'abc'",
            "s::VARCHAR = ''",
            "s::VARCHAR = $4",
            "s::VARCHAR IS NULL",
            "concat(sym, 'a')::SYMBOL IN ('a', 'b')",
            "concat(sym, 'a')::SYMBOL IS NULL",
            "(i + 1) IS NULL",
            "(l + 1) IS NULL",
            "(l + 1) IN (1)",
            "(l + 1) IN (1, 2)",
            "(l + 1) IN (1, 2, 3)",
            "(l + 1) IN ($2, 3)",
            "(dbl + 1) IS NULL",
            "(dbl + 1) IN (1.0, 2.0)",
            "(f + 1) IS NULL",
            "dateadd('d', 1, t2) = '2021-01-01'",
            "dateadd('d', 1, t2) = $6",
            "$6 = dateadd('d', 1, tn)",
            "dateadd('d', 1, t2) BETWEEN '2021-01-01' AND '2021-02-01'",
            "dateadd('d', 1, t2) IN ('2021-01-01', '2021-01-02')",
            "dateadd('d', 1, t2) IN '2021'",
            "dateadd('d', 1, t2) IS NULL",
            // a VARCHAR column that an opt-in reads as a timestamp
            "v = '2021-01-01'::TIMESTAMP",
            // a nest that holds a conjunct that can fail, at each position of OR and of the ANDs of
            // two, three and four
            "(i = 1 OR v > 5)",
            "(v > 5 OR i = 1)",
            "NOT (l = 2 AND s = 12)",
            "(i = 1 OR (v > 5 AND l = 2))",
            "(i = 1 OR (l = 2 AND v > 5))",
            "(i = 1 OR (v > 5 AND l = 2 AND sh = 3))",
            "(i = 1 OR (l = 2 AND v > 5 AND sh = 3))",
            "(i = 1 OR (l = 2 AND sh = 3 AND v > 5))",
            "(i = 1 OR (v > 5 AND l = 2 AND sh = 3 AND b = 4))",
            "(i = 1 OR (l = 2 AND v > 5 AND sh = 3 AND b = 4))",
            "(i = 1 OR (l = 2 AND sh = 3 AND v > 5 AND b = 4))",
            "(i = 1 OR (l = 2 AND sh = 3 AND b = 4 AND v > 5))"
    };

    // Conjuncts that cannot fail on a table row: each moves ahead of the costlier guard.
    private static final String[] INFALLIBLE_CONJUNCTS = {
            // INT
            "i = 1",
            "i <> 1",
            "i = i2",
            "1 = i",
            "sh = 1",
            "b = 1",
            "sh = i",
            "i < 1",
            "i <= i2",
            "i > 1",
            "i >= 1",
            "sh < 1",
            "b < b2",
            "i = $1",
            "i < $1",
            "sh = $1",
            "i IS NULL",
            "i IS NOT NULL",
            // LONG
            "l = 1",
            "l = 10_000_000_000",
            "l = l2",
            "l = i",
            "l = sh",
            "dt = l",
            "t2 = l",
            "l < 1",
            "l < l2",
            "l < i",
            "i < l",
            "sh < l",
            "t2 < l",
            "l = $2",
            "l < $2",
            "l = :lp",
            "l IS NULL",
            "l IS NOT NULL",
            "i IN (1, 2)",
            "i IN (1, 2, 3)",
            "l IN (1, 2, 3)",
            "sh IN (1, 2, 3)",
            "b IN (1, 2, 3)",
            "i IN (1)",
            "l IN (1)",
            "i NOT IN (1, 2, 3)",
            "i IN ($1, 2)",
            "l IN ($2, 3)",
            // SHORT, BYTE
            "sh = sh2",
            "b = b2",
            "b = sh",
            // DOUBLE, FLOAT
            "dbl = 1.5",
            "dbl = dbl2",
            "dbl = i",
            "dbl = l",
            "dbl = f",
            "f = 1.5",
            "f = f2",
            "f = i",
            "f = dbl",
            "dbl < 1.5",
            "dbl < dbl2",
            "dbl < i",
            "dbl < l",
            "f < 1.5",
            "f < f2",
            "f < dbl",
            "b < dbl",
            "l < dbl",
            "dbl = $3",
            "dbl < $3",
            "f = $8",
            "dbl IS NULL",
            "f IS NULL",
            "f IS NOT NULL",
            "dbl IN (1.0, 2.0)",
            "f IN (1.0, 2.0)",
            // DATE
            "dt = '2021-01-01'",
            "dt = dt2",
            "dt < '2021-01-01'",
            "dt < dt2",
            "dt IS NULL",
            "dt IS NOT NULL",
            "dt = $7",
            // TIMESTAMP and TIMESTAMP_NS, each compared within its own unit
            "t2 = '2021-01-01'",
            "t2 = t3",
            "dt = t2",
            "t2 = dt",
            "tn = '2021-01-01'",
            "tn = tn2",
            "t2 = $6",
            "$6 = tn",
            "t2 < '2021-01-01'",
            "t2 < t3",
            "dt < t2",
            "t2 < dt",
            "tn < tn2",
            "t2 < $6",
            "dt IN ('2021-01-01', '2021-01-02')",
            "t2 IN ('2021-01-01', '2021-01-02')",
            "tn IN ('2021-01-01', '2021-01-02')",
            "t2 IN '2021'",
            "t2 IS NULL",
            "t2 IS NOT NULL",
            "tn IS NULL",
            "i BETWEEN 1 AND 5",
            "l BETWEEN 1 AND 5",
            "dt BETWEEN '2021-01-01' AND '2021-02-01'",
            "t2 BETWEEN '2021-01-01' AND '2021-02-01'",
            "tn BETWEEN '2021-01-01' AND '2021-02-01'",
            "i BETWEEN i2 AND 5",
            "l NOT BETWEEN 1 AND 5",
            "t2 BETWEEN $6 AND $7",
            // BOOLEAN
            "bo",
            "NOT bo",
            "bo = true",
            "bo = bo2",
            "bo <> false",
            "bo = $9",
            // VARCHAR
            "v = 'abc'",
            "v <> 'abc'",
            "'abc' = v",
            "v = ''",
            "v <> ''",
            "v = v2",
            "v = $4",
            "v IS NULL",
            "v IS NOT NULL",
            "v = s",
            "v = sym",
            "v IN ('a', 'b')",
            "v NOT IN ('a', 'b')",
            "v IN ($4, 'b')",
            "v LIKE 'abc'",
            "v LIKE 'abc%'",
            "v LIKE '%abc'",
            "v LIKE '%abc%'",
            "v LIKE 'a%c'",
            "v LIKE 'a_c'",
            "v LIKE '%'",
            "v LIKE '%a%'",
            "v LIKE '%abcdefghij%'",
            "v NOT LIKE '%abc%'",
            "v ILIKE 'abc'",
            "v ILIKE 'abc%'",
            "v ILIKE '%abc'",
            "v ILIKE '%abc%'",
            "v ILIKE 'ä%'",
            "v ILIKE '%ä'",
            "v ILIKE '%ä%'",
            "v LIKE $4",
            "v ILIKE $4",
            "v ~ 'abc'",
            "v !~ 'abc'",
            "v ~ $4",
            "starts_with(v, 'ab')",
            "starts_with(v, v2)",
            "starts_with(v, $4)",
            "starts_with(v, s)",
            // STRING
            "s = 'abc'",
            "s <> 'abc'",
            "s = ''",
            "s = s2",
            "s = $5",
            "s IS NULL",
            "s IS NOT NULL",
            "s IN ('a', 'b')",
            "s IN ($5, 'b')",
            "s LIKE 'abc'",
            "s LIKE 'abc%'",
            "s LIKE '%abc'",
            "s LIKE '%abc%'",
            "s LIKE 'a%c'",
            "s ILIKE 'abc%'",
            "s ILIKE '%abc'",
            "s ILIKE '%abc%'",
            "s ILIKE 'a%c'",
            "s LIKE $5",
            "s ~ 'abc'",
            "s !~ 'abc'",
            "s ~ $5",
            "starts_with(s, 'ab')",
            "starts_with(s, s2)",
            // SYMBOL
            "sym = 'a'",
            "sym <> 'a'",
            "sym = ''",
            "sym = sym2",
            "sym = s",
            "sym = $4",
            "sym = $5",
            "sym IS NULL",
            "sym IS NOT NULL",
            "sym IN ('a', 'b')",
            "sym NOT IN ('a', 'b')",
            "sym IN ($4, 'b')",
            "sym LIKE 'abc'",
            "sym LIKE 'a%'",
            "sym LIKE '%a'",
            "sym LIKE '%a%'",
            "sym LIKE 'a%c'",
            "sym ILIKE 'a%'",
            "sym ILIKE '%a%'",
            "sym ILIKE '%a'",
            "sym LIKE $4",
            "sym LIKE $5",
            "sym ~ 'a'",
            "sym ~ $4",
            "sym !~ 'a'",
            "starts_with(sym, 'ab')",
            // nests of conjuncts that cannot fail, through OR, NOT and the AND of two, three and four
            "(i = 1 OR l = 2)",
            "(v LIKE '%a%' OR i = 1)",
            "NOT (i = 1 AND v LIKE '%a%')",
            "(i = 1 OR (l = 2 AND sh = 3))",
            "(i = 1 OR (l = 2 AND sh = 3 AND b = 4))",
            "(i = 1 OR (l = 2 AND sh = 3 AND b = 4 AND f = 5))"
    };

    @Test
    public void testFallibleConjunctsKeepWrittenOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariables();
            final String guard = filterOf(GUARD);
            final StringBuilder failures = new StringBuilder();
            for (String conjunct : FALLIBLE_CONJUNCTS) {
                final String expected = "filter: (" + guard + " and " + filterOf(conjunct) + ")";
                checkFilterOrder("u", GUARD + " AND " + conjunct, expected, failures);
            }
            assertNoFailures(failures);
        });
    }

    @Test
    public void testInfallibleConjunctsMoveAheadOfCostlierGuard() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariables();
            final String guard = filterOf(GUARD);
            final StringBuilder failures = new StringBuilder();
            for (String conjunct : INFALLIBLE_CONJUNCTS) {
                final String expected = "filter: (" + filterOf(conjunct) + " and " + guard + ")";
                checkFilterOrder("u", GUARD + " AND " + conjunct, expected, failures);
            }
            assertNoFailures(failures);
        });
    }

    @Test
    public void testInfallibleConjunctsOverValueExtremes() throws Exception {
        assertMemoryLeak(() -> {
            // Every row's v holds {"k":"x"}, so the guard rejects each row and v ~ '.*' passes each one.
            // The conjuncts move ahead of the guard and run on every row, extremes included.
            execute(
                    """
                            CREATE TABLE x (
                                id INT, i INT, l LONG, sh SHORT, b BYTE, dbl DOUBLE, f FLOAT, bo BOOLEAN,
                                dt DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, vs VARCHAR, s STRING, sym SYMBOL, v VARCHAR
                            )
                            """
            );
            final String longText = "a".repeat(10_000);
            execute(
                    "INSERT INTO x VALUES " +
                            "(1, NULL, NULL, 0, 0, NULL, NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, '{\"k\":\"x\"}'), " +
                            "(2, -2_147_483_647, -9_223_372_036_854_775_807, -32_768, -128, -1.7976931348623157E308, -3.4028234663852886E38, true, " +
                            "'1600-01-01T00:00:00.000Z', '0001-01-01T00:00:00.000000Z', '1677-09-22T00:00:00.000000000Z', '', '', '', '{\"k\":\"x\"}'), " +
                            "(3, -1, -1, -1, -1, -1.0, -1.0, false, '1969-12-31T23:59:59.999Z', '1969-12-31T23:59:59.999999Z', " +
                            "'1969-12-31T23:59:59.999999999Z', 'é', 'é', 'é', '{\"k\":\"x\"}'), " +
                            "(4, 0, 0, 0, 0, -0.0, -0.0, true, '1970-01-01T00:00:00.000Z', '1970-01-01T00:00:00.000000Z', " +
                            "'1970-01-01T00:00:00.000000000Z', '\uD83D\uDE00', '\uD83D\uDE00', '\uD83D\uDE00', '{\"k\":\"x\"}'), " +
                            "(5, 1, 1, 1, 1, 4.9E-324, 1.401298464324817E-45, false, '1970-01-01T00:00:00.001Z', '1970-01-01T00:00:00.000001Z', " +
                            "'1970-01-01T00:00:00.000000001Z', 'a', 'a', 'a', '{\"k\":\"x\"}'), " +
                            "(6, 2_147_483_647, 9_223_372_036_854_775_807, 32_767, 127, 1.7976931348623157E308, 3.4028234663852886E38, true, " +
                            "'9999-12-31T23:59:59.999Z', '9999-12-31T23:59:59.999999Z', '2262-04-11T00:00:00.000000000Z', '" + longText + "', '" +
                            longText + "', '" + longText + "', '{\"k\":\"x\"}'), " +
                            "(7, 7, 7, 7, 7, 'Infinity'::DOUBLE, 'Infinity'::FLOAT, true, NULL, NULL, NULL, 'b', 'b', 'b', '{\"k\":\"x\"}'), " +
                            "(8, 8, 8, 8, 8, '-Infinity'::DOUBLE, '-Infinity'::FLOAT, false, NULL, NULL, NULL, 'ab', 'ab', 'ab', '{\"k\":\"x\"}')"
            );
            final String[] conjuncts = {
                    "i > 0",
                    "i = 2_147_483_647",
                    "i <> -2_147_483_647",
                    "i IS NULL",
                    "l < 0",
                    "l = 9_223_372_036_854_775_807",
                    "l IN (-1, 0, 1)",
                    "l IS NOT NULL",
                    "sh = -32_768",
                    "sh < 0",
                    "b IN (-128, 127)",
                    "b > 0",
                    "i < l",
                    "dbl < 0",
                    "dbl = -0.0",
                    "dbl IS NULL",
                    "dbl > 1e308",
                    "f = 0",
                    "f IS NOT NULL",
                    "f < dbl",
                    "bo = true",
                    "NOT bo",
                    "dt < '1970-01-01'",
                    "dt IS NULL",
                    "t2 = '9999-12-31T23:59:59.999999Z'",
                    "t2 < '1970-01-01'",
                    "dt < t2",
                    "tn BETWEEN '1970-01-01' AND '2262-01-01'",
                    "tn IS NULL",
                    "vs = ''",
                    "vs <> ''",
                    "vs IS NULL",
                    "vs LIKE '%é%'",
                    "vs ~ '\uD83D\uDE00'",
                    "vs LIKE 'aaa%'",
                    "starts_with(vs, 'aa')",
                    "s ILIKE '%A%'",
                    "s = ''",
                    "s IN ('a', 'é')",
                    "sym IN ('a', '')",
                    "sym IS NULL",
                    "sym LIKE '%b%'"
            };
            final StringBuilder failures = new StringBuilder();
            for (String conjunct : conjuncts) {
                checkFilterOrder("x", EXTREMES_GUARD + " AND " + conjunct, "filter: (" + filterOfTable("x", conjunct) + " and json_extract()='never')", failures);
                assertQuery("SELECT id FROM x WHERE " + EXTREMES_GUARD + " AND " + conjunct)
                        .noLeakCheck()
                        .returns("id\n");
                assertSqlCursors("SELECT id FROM x WHERE " + conjunct, "SELECT id FROM x WHERE v ~ '.*' AND " + conjunct);
            }
            assertNoFailures(failures);
        });
    }

    @Test
    public void testRuntimeConstantTimestampEqualitiesMoveAheadOfCostlierGuard() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariables();
            execute("INSERT INTO u (i, ts) VALUES (1, '2024-01-01'), (2, '2024-01-02')");
            // Over bind variables alone the filter is a runtime constant, and FunctionParser hands its
            // conjuncts to the reorderer unwrapped. An equality of a TIMESTAMP bind variable with a
            // constant, or with another one, reads both values once, in init(), and so moves ahead of
            // the costlier regex. $6 and $10 both hold 1970-01-01T00:00:01, and $4 matches.
            final String guard = "$4 ~ 'abc'";
            for (String conjunct : new String[]{"$6 = '1970-01-01T00:00:01.000000Z'", "$6 = $10"}) {
                assertQuery("SELECT i FROM u WHERE " + guard + " AND " + conjunct)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("filter: (" + filterOf(conjunct) + " and " + filterOf(guard) + ")")
                        .returns("""
                                i
                                1
                                2
                                """);
            }
        });
    }

    private static void assertNoFailures(StringBuilder failures) {
        if (!failures.isEmpty()) {
            Assert.fail(failures.toString());
        }
    }

    private static void checkFilterOrder(String table, String where, String expectedFilter, StringBuilder failures) throws Exception {
        printSql("EXPLAIN SELECT * FROM " + table + " WHERE " + where);
        final String plan = sink.toString();
        if (!plan.contains(expectedFilter)) {
            failures.append("WHERE ").append(where).append("\n  expected ").append(expectedFilter)
                    .append("\n  plan: ").append(plan.replace('\n', ' ')).append('\n');
        }
    }

    private static void bindVariables() throws Exception {
        bindVariableService.clear();
        bindVariableService.setInt(0, 1);
        bindVariableService.setLong(1, 2);
        bindVariableService.setDouble(2, 3.0);
        bindVariableService.setVarchar(3, new Utf8String("abc"));
        bindVariableService.setStr(4, "abc");
        bindVariableService.setTimestamp(5, 1_000_000L);
        bindVariableService.setDate(6, 1_000L);
        bindVariableService.setFloat(7, 1.5f);
        bindVariableService.setBoolean(8, true);
        bindVariableService.setTimestamp(9, 1_000_000L);
        bindVariableService.setLong("lp", 2);
    }

    private static void createTable() throws Exception {
        execute(
                """
                        CREATE TABLE u (
                            i INT, i2 INT, l LONG, l2 LONG, sh SHORT, sh2 SHORT, b BYTE, b2 BYTE,
                            dbl DOUBLE, dbl2 DOUBLE, f FLOAT, f2 FLOAT, bo BOOLEAN, bo2 BOOLEAN,
                            dt DATE, dt2 DATE, t2 TIMESTAMP, t3 TIMESTAMP, tn TIMESTAMP_NS, tn2 TIMESTAMP_NS,
                            v VARCHAR, v2 VARCHAR, s STRING, s2 STRING, sym SYMBOL, sym2 SYMBOL, c CHAR,
                            d8 DECIMAL(2, 1), d16 DECIMAL(4, 2), d32 DECIMAL(9, 2), d64 DECIMAL(18, 2),
                            d128 DECIMAL(38, 2), d256 DECIMAL(76, 2), u UUID, ip IPV4, l256 LONG256,
                            g GEOHASH(4c), arr DOUBLE[], ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """
        );
    }

    // The plan's rendering of the filter of a query whose WHERE clause holds the conjunct alone.
    private static String filterOf(String conjunct) throws Exception {
        return filterOfTable("u", conjunct);
    }

    private static String filterOfTable(String table, String conjunct) throws Exception {
        printSql("EXPLAIN SELECT * FROM " + table + " WHERE " + conjunct);
        final String plan = sink.toString();
        final int start = plan.indexOf("filter: ");
        Assert.assertTrue("WHERE " + conjunct + " has no filter in:\n" + plan, start > -1);
        final int end = plan.indexOf('\n', start);
        return plan.substring(start + "filter: ".length(), end);
    }
}
