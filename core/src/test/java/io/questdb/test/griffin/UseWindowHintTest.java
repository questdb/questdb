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

import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The use_window hint, {@code use_window(@name ...)} in the hint comment of a SELECT: the batch engine computes the
 * aggregates of the sub-query that {@code qb_name(name)} names as window functions over the rows of the query, which
 * then reads the tables of the sub-query once. The hint never changes a result, so each query runs on the LEGACY engine
 * without the hint for the expected rows, except where a test computes them by hand, and on the batch engine with the
 * hint; the plan then reads the table fact once per window less, or has a note that says why the query has no window.
 * <p>
 * The tables have keys that repeat on both sides, NULL keys, which match each other in QuestDB, and keys that only one
 * side has. The DOUBLE and FLOAT values are multiples of 0.25, so that their sums are exact in any order.
 */
public class UseWindowHintTest extends AbstractBatchPlanTest {
    private static final String FALLIBLE_CONDITION = "a condition may fail on rows that the order of the query drops first";
    private static final String FILTERED_GROUPS = "a LEFT JOIN keeps the rows of the groups that a condition of the sub-query drops";
    private static final String HINT = "/*+ use_window(@q) */ ";
    private static final String NOT_JOINED = "the query does not join every table of the sub-query";
    private static final String NOT_KEYED = "the query does not equate every grouping column of the sub-query with the same column of its own";
    private static final String NOT_ONE_GROUPING = "the sub-query is not one GROUP BY over tables that INNER joins join";
    private static final String NO_WINDOW_FUNCTION = "no window computes an aggregate of the sub-query";
    private static final String OTHER_CONDITION = "the query does not have every condition of the sub-query";
    private static final String OUTER_STEP = "an outer, SEMI, ANTI or time-series join keeps the tables of the sub-query apart";
    private static final String NO_JOIN = "no join reads a sub-query of that name";
    private static final String QUERY = "/*+ qb_name(q) */ ";
    private static final String SHAPED = "the leading hint joins the tables of the sub-query apart";
    private static final String VOLATILE_INPUT = "an input or a condition may give other values when the join reads it again";

    @Test
    public void testAggregates() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String column : new String[]{"i", "l", "f", "d", "dc", "s", "b", "ts", "dt"}) {
                for (String function : new String[]{"min", "max", "avg", "sum", "count"}) {
                    final boolean isTime = column.equals("ts") || column.equals("dt");
                    if (isTime && (function.equals("avg") || function.equals("sum"))) {
                        continue;
                    }
                    assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, " + function + "(" + column + ") a FROM fact GROUP BY k) q"
                            + " ON q.k = f.k ORDER BY id", 1);
                    assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f CROSS JOIN (SELECT " + QUERY + function + "(" + column + ") a FROM fact) q ORDER BY id", 1);
                }
            }
            assertWindows("SELECT " + HINT + "f.id, q.a, q.b, q.c FROM fact f JOIN (SELECT " + QUERY + "k, count(*) a, sum(f + d) b, max(i) - min(i) c FROM fact GROUP BY k) q"
                    + " ON q.k = f.k ORDER BY id", 1);
            // a sub-query with no aggregate returns the keys, which the rows have
            assertWindows("SELECT " + HINT + "f.id, q.k FROM fact f JOIN (SELECT " + QUERY + "DISTINCT k FROM fact) q ON q.k = f.k ORDER BY id", 0, 1);
            final String from = " FROM fact GROUP BY k) q ON q.k = f.k ORDER BY id";
            for (String aggregate : new String[]{"max(v)", "min(str)", "max(sym)", "max(ch)", "min(ip)", "max(flag)", "count(DISTINCT i)", "count_distinct(v)", "count_distinct(sym)",
                    "bit_and(s)", "bit_xor(l)", "bool_or(flag)", "round(stddev(d), 6)", "round(var_pop(i), 6)", "round(corr(d, f), 6)", "round(covar_samp(d, l), 6)",
                    "round(skewness(d), 6)", "round(regr_slope(d, l), 6)", "round(weighted_avg(d, l), 6)", "ksum(d)", "nsum(f)", "round(geomean(l), 6)", "sum(l256)",
                    "approx_count_distinct(i)", "approx_percentile(l, 0.5)", "approx_median(l)", "percentile_cont(d, 0.25)", "percentile_disc(d, 0.75)", "sum(dc * dc)", "avg(dc * 3m)"}) {
                assertWindows("SELECT " + HINT + "f.id, q.a, q.b FROM fact f JOIN (SELECT " + QUERY + "k, " + aggregate + " a, min(i) b" + from, 1);
                assertWindows("SELECT " + HINT + "f.id, q.a, q.b FROM fact f CROSS JOIN (SELECT " + QUERY + aggregate + " a, min(i) b FROM fact) q ORDER BY id", 1);
            }
            for (String aggregate : new String[]{"max(i) FILTER (WHERE l > 9)", "count(*) FILTER (WHERE l > 9)", "first(i)", "string_agg(v, ',')", "mode(i)", "array_elem_sum(ARRAY[d, f])"}) {
                assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, max(l) b, " + aggregate + " a" + from, NO_WINDOW_FUNCTION);
            }
        });
    }

    @Test
    public void testConditions() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT " + HINT + "f.id, f.i, d.w FROM fact f JOIN dim d ON f.k = d.k WHERE ";
            final String order = " ORDER BY f.id, d.w";
            // the condition of the sub-query keeps the same rows from the window, others apply after it
            assertWindows(select + "f.g = 1 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k AND g = 1)" + order, 1);
            assertWindows(select + "1 = f.g AND f.l > 3 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE g = 1 AND k = f.k AND l > 3)" + order, 1);
            assertWindows(select + "f.l > 20 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)" + order, 1);
            assertWindows(select + "f.l > d.w AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)" + order, 1);
            assertWindows(select + "f.g = 1 AND f.l > 20 AND d.w < 25 AND f.k < 2 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = d.k AND g = 1)" + order, 1);
            assertIgnored(select + "f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k AND g = 1)" + order, OTHER_CONDITION);
            assertIgnored(select + "f.g = 2 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k AND g = 1)" + order, OTHER_CONDITION);
            // a condition on the grouping column of the sub-query is one on whole groups, whichever side has it
            assertWindows(select + "f.k < 3 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k AND k < 3)" + order, 1);
            // conditions on the aggregate itself, or on none of its columns
            assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, max(i) a, min(l) b FROM fact GROUP BY k) q ON q.k = f.k AND f.i = q.a"
                    + " WHERE q.b < f.l ORDER BY f.id", 1);
            assertWindows("SELECT " + HINT + "f.id, q.a FROM (SELECT " + QUERY + "k, max(i) a, min(l) b FROM fact GROUP BY k) q JOIN fact f ON q.k = f.k AND q.a = f.i"
                    + " WHERE q.b < f.l ORDER BY f.id", 1);
            // one that reads the grouping column of the sub-query, on a table below the window and on one after it
            for (String join : new String[]{"JOIN dim d ON d.k = f.k", "JOIN dim d ON d.k = f.g"}) {
                for (String condition : new String[]{" WHERE d.w > q.k * 10 + d.k", " AND d.w > q.k * 10", " WHERE f.i > q.k * 3"}) {
                    assertWindows("SELECT " + HINT + "f.id, d.w, q.a FROM fact f JOIN (SELECT " + QUERY + "k, max(i) a FROM fact GROUP BY k) q ON q.k = f.k " + join
                            + condition + order, 1);
                }
            }
            assertIgnored(select + "f.dc / f.id > 1 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)" + order, null);
            // a condition on whole groups that fails for a row that another condition drops, which would apply after it
            final String fallible = "1.0m / (f.k - 5) <> 3.0m AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)";
            assertIgnored("SELECT " + HINT + "f.id FROM fact f WHERE f.id % 7 <> 5 AND " + fallible + " ORDER BY f.id", FALLIBLE_CONDITION);
            assertIgnored("SELECT " + HINT + "f.id FROM (SELECT * FROM fact WHERE id % 7 <> 5) f WHERE " + fallible + " ORDER BY f.id", FALLIBLE_CONDITION);
            // it reads the same rows as before where the other condition is on another table
            assertWindows(select + "f.id % 7 <> 5 AND 1.0m / (d.k - 5) <> 3.0m AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)" + order, 1);
            assertIgnoredNote(select + "f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k) AND f.l > rnd_double()" + order, VOLATILE_INPUT);
        });
    }

    @Test
    public void testConditionsOnComputedColumns() throws Exception {
        // the condition that applies after the window reads a column under the projection of the CTE, which has the window
        // and the join pass on that column
        assertMemoryLeak(() -> {
            createTables();
            final String groups = "WITH o AS (SELECT k, g, count(*)::INT n, max(i) m, max(v) v FROM fact GROUP BY k, g) SELECT " + HINT;
            final String above = " WHERE o.n IS NOT NULL AND o.m >= (SELECT " + QUERY + "max(m) FROM o x WHERE x.k = o.k)";
            assertStatement(groups + "o.k, o.g, o.m, d.w FROM o JOIN dim d ON o.k = d.k" + above + " ORDER BY 1, 2, 3, 4", null, 1, 1, null);
            assertStatement(groups + "o.k, o.g, o.m FROM o" + above + " ORDER BY 1, 2, 3", null, 1, 1, null);
            assertStatement(groups + "count(*) c, max(d.w) w FROM o JOIN dim d ON o.k = d.k" + above, null, 1, 1, null);
            // the sub-query has an aggregate that no window computes, next to one that a window does, over a column that the
            // join does not read
            final String query = " JOIN (SELECT " + QUERY + "k, max(n + 1) a, max(v) FILTER (WHERE n > 1) b FROM o GROUP BY k) q ON q.k = o.k";
            assertIgnored(groups + "o.k, o.g, o.m, d.w, q.b FROM o JOIN dim d ON o.k = d.k" + query + " ORDER BY 1, 2, 3, 4", NO_WINDOW_FUNCTION);
            assertIgnored(groups + "* FROM o" + query + " ORDER BY 1, 2, 3, 4", NO_WINDOW_FUNCTION);
            assertIgnored(groups + "count(*) c, max(q.b) b FROM o" + query, NO_WINDOW_FUNCTION);
            assertIgnored("SELECT " + HINT + "count(*) c, max(q.b) b FROM (SELECT id, k FROM fact) x JOIN (SELECT " + QUERY + "k, max(i) a, max(v) FILTER (WHERE id > 9) b"
                    + " FROM fact GROUP BY k) q ON q.k = x.k", NO_WINDOW_FUNCTION);
        });
    }

    @Test
    public void testConditionsOnGroups() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, avg(i) a FROM fact GROUP BY k";
            for (String having : new String[]{"avg(i) > 5", "sum(l) > 900 AND k < 5", "k < 5 AND now() > 0", "min(i) < 0 OR count(*) > 40"}) {
                assertWindows(select + " HAVING " + having + ") q ON q.k = f.k ORDER BY f.id", 1);
                assertWindows(select + " HAVING " + having + ") q ON q.k = f.k JOIN dim d ON d.k = q.k AND d.w > q.a WHERE f.i < q.a ORDER BY f.id, d.w", 1);
            }
            assertWindows(select + " HAVING avg(i) + 1 > (SELECT avg(i) FROM fact)) q ON q.k = f.k ORDER BY f.id", 1, 2);
            assertWindows(select + ") q ON q.k = f.k WHERE q.a > 5 ORDER BY f.id", 1);
            // conditions on the grouping columns, which one of two tables has
            final String names = "SELECT " + HINT + "f.id, d.w, q.a FROM fact f JOIN dim d ON d.k = f.k JOIN (SELECT " + QUERY + "y.name, y.k, avg(x.i) a"
                    + " FROM fact x JOIN dim y ON y.k = x.k WHERE x.k < 4 AND y.name > 'b'";
            assertWindows(names + " AND (y.name < 'c' OR x.k > 2)) q ON q.name = d.name AND q.k = f.k ORDER BY f.id, d.w", 1);
            // the table of the query is one of its sub-queries
            assertWindows("SELECT " + HINT + "f.id, q.a FROM (SELECT id, k, i FROM fact) f JOIN (SELECT " + QUERY + "k, avg(i) a FROM fact WHERE k < 4 GROUP BY k) q"
                    + " ON q.k = f.k ORDER BY f.id", 1);
            // AbstractBatchPlanTest always plans on BATCH, where the expr-group join now rewrites to a window.
            assertWindows("SELECT " + HINT + "f.id, q.a FROM (SELECT id, k + g e, i FROM fact) f JOIN (SELECT " + QUERY + "e, avg(i) a FROM (SELECT k + g e, i FROM fact)"
                    + " GROUP BY e HAVING e < 4) q ON q.e = f.e ORDER BY f.id", 1);
            assertIgnored(names + " AND x.k + x.g > 3) q ON q.name = d.name AND q.k = f.k ORDER BY f.id, d.w", OTHER_CONDITION);
            assertIgnored(select.replace("GROUP BY k", "WHERE k <> 5 AND 1.0m / (k - 5) <> 3.0m") + ") q ON q.k = f.k ORDER BY f.id", FALLIBLE_CONDITION);
            assertIgnored(select.replace(" JOIN ", " LEFT JOIN ").replace("GROUP BY k", "WHERE k < 5") + ") q ON q.k = f.k ORDER BY f.id", OTHER_CONDITION);
            assertWindows("SELECT " + HINT + "f.id, q.b FROM fact f JOIN (SELECT " + QUERY + "k, a * 2 b FROM (SELECT k, max(i) a, count(*) c FROM fact GROUP BY k)"
                    + " WHERE a + c > 50) q ON q.k = f.k WHERE q.b < 34 ORDER BY f.id", 1);
            assertWindows("SELECT " + HINT + "f.id FROM fact f JOIN (SELECT " + QUERY + "k FROM fact GROUP BY k HAVING k > 3) q ON q.k = f.k ORDER BY f.id", 0);
            // a row of a LEFT JOIN stays without its group
            assertIgnored(select.replace(" JOIN ", " LEFT JOIN ") + " HAVING avg(i) > 5) q ON q.k = f.k ORDER BY f.id", FILTERED_GROUPS);
            assertIgnored(select + " HAVING avg(i) > rnd_double() * 0) q ON q.k = f.k ORDER BY f.id", VOLATILE_INPUT);
        });
    }

    @Test
    public void testDerivedTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = "(SELECT " + QUERY + "k, max(i) a, avg(l) b FROM fact GROUP BY k) q";
            for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
                assertWindows("SELECT " + HINT + "f.id, q.a, q.b, q.k FROM fact f " + join + " " + query + " ON q.k = f.k ORDER BY f.id", 1);
                assertWindows("SELECT " + HINT + "f.id, q.a + q.b x, d.name FROM fact f JOIN dim d ON d.k = f.k " + join + " " + query
                        + " ON q.k = d.k WHERE f.g < 2 ORDER BY f.id, d.name", 1);
                assertWindows("SELECT " + HINT + "f.id, q.a, t.p FROM fact f " + join + " " + query + " ON q.k = f.k JOIN tag t ON t.g = f.g ORDER BY f.id, t.p", 1);
                assertWindows("SELECT " + HINT + "f.id, q.a, t.p FROM fact f " + join + " " + query + " ON q.k = f.k LEFT JOIN tag t ON t.g = f.g AND t.p > q.a"
                        + " ORDER BY f.id, t.p", 1);
            }
            assertWindows("SELECT " + HINT + "f.id, q.a FROM " + query + " JOIN fact f ON q.k = f.k ORDER BY f.id", 1);
            assertWindows("SELECT " + HINT + "f.id, q.a, d.w FROM " + query + " JOIN dim d ON q.k = d.k JOIN fact f ON q.k = f.k ORDER BY f.id, d.w", 1);
            assertWindows("SELECT " + HINT + "f.id, q.a, d.w FROM " + query + " JOIN dim d ON q.k = d.k JOIN fact f ON d.k = f.k ORDER BY f.id, d.w", 1);
            assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN " + query + " ON q.k = f.k AND q.a > f.i ORDER BY f.id", 1);
            // the LEFT JOIN keeps a row that its condition leaves without a group
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f LEFT JOIN " + query + " ON q.k = f.k AND q.a > f.i ORDER BY f.id", NOT_KEYED);
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f LEFT JOIN " + query + " ON q.k = f.k AND q.a = f.i ORDER BY f.id", NOT_KEYED);
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f JOIN " + query + " ON q.k = f.g ORDER BY f.id", NOT_KEYED);
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f CROSS JOIN " + query + " ORDER BY f.id, q.a", NOT_KEYED);
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f RIGHT JOIN " + query + " ON q.k = f.k ORDER BY f.id", NOT_ONE_GROUPING);
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f FULL JOIN " + query + " ON q.k = f.k ORDER BY f.id", NOT_ONE_GROUPING);
            assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k + 1 k, max(i) a FROM fact) q ON q.k = f.k + 1 ORDER BY f.id", 1);
            // groups by another expression, or by two columns of which the join has one
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k + 1 k, max(i) a FROM fact) q ON q.k = f.k + 2 ORDER BY f.id", NOT_KEYED);
            assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, g, max(i) a FROM fact) q ON q.k = f.k ORDER BY f.id, q.a", NOT_KEYED);
            assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, g, max(i) a FROM fact) q ON q.k = f.k AND f.g = q.g ORDER BY f.id", 1);
        });
    }

    @Test
    public void testDroppedColumns() throws Exception {
        // the aggregate reads a column that the query does not read of its own table
        assertMemoryLeak(() -> {
            createTables();
            final String tables = " FROM (SELECT %s FROM fact) a %s tag t ON a.g = t.g)";
            final String inner = "SELECT " + HINT + "x.id, d.w, q.a FROM (SELECT a.id, a.k, a.i" + tables + " x JOIN dim d ON d.k = x.k JOIN (SELECT " + QUERY
                    + "y.k, avg(y.l) a FROM (SELECT a.k, a.l" + tables + " y JOIN dim d ON d.k = y.k GROUP BY y.k) q ON q.k = x.k ORDER BY 1, 2, 3";
            final String left = "SELECT " + HINT + "x.id, q.a FROM (SELECT a.id, a.k, a.i, t.p" + tables + " x CROSS JOIN long_sequence(1) JOIN (SELECT " + QUERY
                    + "y.k, avg(y.l) a FROM (SELECT a.k, a.l" + tables + " y CROSS JOIN long_sequence(1) GROUP BY y.k) q ON q.k = x.k ORDER BY 1, 2";
            final String all = "id, k, i, l, g";
            assertWindows(String.format(inner, all, "JOIN", all, "JOIN"), 1);
            assertWindows(String.format(left, all, "LEFT JOIN", all, "LEFT JOIN"), 1);
            // the derived table of the query has no such column
            assertIgnored(String.format(inner, "id, k, i, g", "JOIN", "k, l, g", "JOIN"), NOT_JOINED);
            assertIgnored(String.format(left, "id, k, i, g", "LEFT JOIN", "k, l, g", "LEFT JOIN"), NOT_JOINED);
        });
    }

    @Test
    public void testDuplicateKeysByHand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, v LONG)");
            execute("CREATE TABLE c (k INT, n VARCHAR)");
            execute("INSERT INTO o VALUES (1, 1, 10), (2, 1, 5), (3, 1, NULL), (4, 2, 7), (5, 3, 100), (6, NULL, 1), (7, NULL, 2), (8, 5, NULL)");
            execute("INSERT INTO c VALUES (1, 'x'), (1, 'y'), (2, 'y'), (4, 'z'), (NULL, 'w'), (5, 'v')");
            assertWindows("SELECT " + HINT + "o.id, c.n, q.mn, q.mx, q.a FROM o JOIN c ON c.k = o.k"
                    + " JOIN (SELECT " + QUERY + "k, min(v) mn, max(v) mx, avg(v) a FROM o GROUP BY k) q ON q.k = c.k ORDER BY id, n", 1, 1, """
                    id	n	mn	mx	a
                    1	x	5	10	7.5
                    1	y	5	10	7.5
                    2	x	5	10	7.5
                    2	y	5	10	7.5
                    3	x	5	10	7.5
                    3	y	5	10	7.5
                    4	y	7	7	7.0
                    6	w	1	2	1.5
                    7	w	1	2	1.5
                    8	v	null	null	null
                    """);
            // the rows of the key 1 are in the join twice, which reads them after the window
            assertWindows("SELECT " + HINT + "o.id, c.n, q.s FROM o JOIN c ON c.k = o.k JOIN (SELECT " + QUERY + "k, sum(v) s FROM o GROUP BY k) q ON q.k = c.k ORDER BY id, n",
                    1, 1, """
                            id	n	s
                            1	x	15
                            1	y	15
                            2	x	15
                            2	y	15
                            3	x	15
                            3	y	15
                            4	y	7
                            6	w	3
                            7	w	3
                            8	v	null
                            """);
            assertWindows("SELECT " + HINT + "o.id, o.v FROM o WHERE v = (SELECT " + QUERY + "max(v) FROM o x WHERE x.k = o.k) ORDER BY id", 1, 1, """
                    id	v
                    1	10
                    4	7
                    5	100
                    7	2
                    8	null
                    """);
        });
    }

    @Test
    public void testFoldOfGroupBy() throws Exception {
        // a window function that a query writes leaves infinities out, and takes values within 1e-10 for the same
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fact (id INT, k INT, d DOUBLE, f FLOAT, l LONG)");
            execute("""
                    INSERT INTO fact VALUES
                        (1, 1, 1.0, 1.0, 9_007_199_254_740_993), (2, 1, 'Infinity', 'Infinity', 2), (3, 1, NULL, NULL, NULL),
                        (4, 2, 5e-11, 2.5, 9_223_372_036_854_775_807), (5, 2, 1e-11, -2.5, 9_223_372_036_854_775_807), (6, 2, 3e-11, 0.1, -5),
                        (7, 3, '-Infinity', '-Infinity', 1), (8, 3, 'Infinity', 'Infinity', 1),
                        (9, 4, '-Infinity', '-Infinity', -9_223_372_036_854_775_807), (10, 4, 7.5, 7.5, -9_223_372_036_854_775_807),
                        (11, 5, NULL, NULL, NULL), (12, NULL, -0.0, -0.0, 0), (13, NULL, -0.0, -0.0, 0)
                    """);
            for (String column : new String[]{"d", "f", "l"}) {
                for (String function : new String[]{"min", "max", "avg", "sum", "count"}) {
                    final String sql = "SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, " + function + "(" + column + ") a FROM fact GROUP BY k) q"
                            + " ON q.k = f.k ORDER BY id";
                    // the vectorized GROUP BY of the LEGACY engine counts DOUBLE/FLOAT infinities, where its other ones and
                    // the batch engine do not; and each engine rounds a sum of LONG values beyond 2^53 at other rows
                    final boolean isOwn = (function.equals("count") && !column.equals("l")) || column.equals("l") && function.equals("avg");
                    assertWindows(sql, 1, 1, isOwn ? rows(QueryEngine.BATCH, withoutHints(sql)) : null);
                }
            }
            // infinities print as null, so verify positive and negative infinities on both DOUBLE and FLOAT via comparisons
            assertWindows("SELECT " + HINT + "f.id, q.a, q.a > 1e300 pos, q.a < -1e300 neg, q.sd > 1e300 sdp, q.sd < -1e300 sdn,"
                    + " q.af > 1e30 posf, q.af < -1e30 negf, q.sf > 1e30 sfp, q.sf < -1e30 sfn, q.c"
                    + " FROM fact f JOIN (SELECT " + QUERY + "k, avg(d) a, sum(d) sd, avg(f) af, sum(f) sf, count(d) c FROM fact GROUP BY k) q ON q.k = f.k"
                    + " WHERE f.id IN (1, 4, 7, 9) ORDER BY id", 1, 1, """
                    id\ta\tpos\tneg\tsdp\tsdn\tposf\tnegf\tsfp\tsfn\tc
                    1\tnull\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse\t1
                    4\t3.0E-11\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\t3
                    7\tnull\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\t0
                    9\tnull\tfalse\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse\ttrue\t1
                    """);
            assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + "k, min(d) a FROM fact GROUP BY k) q ON q.k = f.k WHERE f.id IN (4, 5) ORDER BY id", 1, 1, """
                    id\ta
                    4\t1.0E-11
                    5\t1.0E-11
                    """);
        });
    }

    @Test
    public void testFoldOverRepeatedRows() throws Exception {
        // the mean of twelve values of 0.1 is not 0.1
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fact AS (SELECT x::INT id, (x % 2)::INT k, 0.1 d, 0.1::FLOAT f FROM long_sequence(8))");
            execute("CREATE TABLE dim AS (SELECT (x % 2)::INT k, x::INT w FROM long_sequence(6))");
            for (String function : new String[]{"avg(d)", "sum(d)", "avg(f)", "sum(f)"}) {
                assertWindows("SELECT " + HINT + "f.id, d.w, q.a FROM fact f JOIN dim d ON d.k = f.k JOIN (SELECT " + QUERY + "k, " + function
                        + " a FROM fact GROUP BY k) q ON q.k = d.k ORDER BY f.id, d.w", 1);
            }
        });
    }

    @Test
    public void testGroupsOfComputedValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String group : new String[]{"i % 4", "k + g", "timestamp_floor('6h', ts)", "concat(v, sym)", "coalesce(k, 0)", "l::INT", "CASE WHEN flag THEN i ELSE 0 END"}) {
                final String own = group.replaceAll("\\b(i|k|g|ts|v|sym|l|flag)\\b", "f.$1");
                for (String aggregate : new String[]{"avg(d)", "sum(i)", "count(*)"}) {
                    assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + group + " e, " + aggregate + " a FROM fact GROUP BY e) q ON q.e = "
                            + own + " WHERE f.id < 200 ORDER BY f.id", 1);
                }
                assertWindows("SELECT " + HINT + "f.id, q.a FROM fact f LEFT JOIN (SELECT " + QUERY + group + " e, k, max(i) a FROM fact GROUP BY e, k) q ON q.k = f.k AND q.e = "
                        + own + " ORDER BY f.id", 1);
                assertIgnored("SELECT " + HINT + "f.id, q.a FROM fact f JOIN (SELECT " + QUERY + group + " e, max(i) a FROM fact GROUP BY e) q ON q.e = "
                        + own.replace("f.k + f.g", "f.k - f.g").replace("% 4", "% 5").replace("6h", "12h").replace("f.v, f.sym", "f.sym, f.v").replace("f.k, 0", "f.k, 1")
                        .replace("f.l::INT", "f.i").replace("ELSE 0", "ELSE 1") + " ORDER BY f.id", NOT_KEYED);
            }
            // a correlated condition, a key between two tables of the sub-query, and a table that has the value already
            assertWindows("SELECT " + HINT + "f.id FROM fact f WHERE f.i > (SELECT " + QUERY + "avg(x.i) FROM fact x WHERE x.k + 1 = f.k + 1) ORDER BY f.id", 1);
            assertWindows("SELECT " + HINT + "f.id, d.w FROM fact f JOIN dim d ON d.k = f.k + 1 WHERE f.i > (SELECT " + QUERY + "avg(x.i) FROM fact x JOIN dim y ON y.k = x.k + 1"
                    + " WHERE y.name = d.name) ORDER BY f.id, d.w", 1);
            assertWindows("SELECT " + HINT + "f.id, q.a FROM (SELECT id, k + g e, i FROM fact) f JOIN (SELECT " + QUERY + "e, max(i) a FROM (SELECT k + g e, i FROM fact) GROUP BY e) q"
                    + " ON q.e = f.e ORDER BY f.id", 1);
        });
    }

    @Test
    public void testIgnoredSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT " + HINT + "f.id FROM fact f JOIN dim d ON f.k = d.k WHERE f.i ";
            assertIgnored(select + "> (SELECT " + QUERY + "avg(p) FROM tag WHERE tag.g = f.g) ORDER BY f.id", NOT_JOINED);
            assertIgnored(select + "> (SELECT " + QUERY + "avg(f1.i) FROM fact f1 JOIN fact f2 ON f1.id = f2.id WHERE f1.k = f.k) ORDER BY f.id", NOT_JOINED);
            assertIgnored(select + "> (SELECT " + QUERY + "avg(f1.i) FROM fact f1 LEFT JOIN dim d1 ON f1.k = d1.k WHERE f1.k = f.k) ORDER BY f.id", NOT_ONE_GROUPING);
            assertIgnored("SELECT " + HINT + "f.id FROM fact f JOIN (SELECT " + QUERY + "k, i FROM fact LIMIT 5) q ON q.k = f.k ORDER BY f.id", NOT_ONE_GROUPING);
            assertIgnored("SELECT " + HINT + "f.id, q.m FROM fact f JOIN (SELECT " + QUERY + "ts, max(i) m FROM fact SAMPLE BY 1h) q ON q.ts = f.ts ORDER BY f.id", NOT_ONE_GROUPING);
            assertIgnored("SELECT " + HINT + "f.id, q.m FROM fact f JOIN (SELECT " + QUERY + "k, g, max(i) m FROM fact GROUP BY ROLLUP(k, g)) q ON q.k = f.k ORDER BY 1, 2", NOT_ONE_GROUPING);
            assertIgnored("SELECT " + HINT + "f.id FROM fact f WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k AND rnd_double() < 2) ORDER BY f.id", VOLATILE_INPUT);
            // a projection over the groups gives one value per group, but would give one per row of the window
            assertIgnored("SELECT " + HINT + "f.k, max(q.a) = min(q.a) c FROM fact f JOIN (SELECT " + QUERY + "k, max(i) + rnd_double() a FROM fact GROUP BY k) q ON q.k = f.k"
                    + " GROUP BY f.k ORDER BY f.k", VOLATILE_INPUT);
            // a condition that waits for the writes of a table
            assertIgnored(select + "> (SELECT " + QUERY + "avg(i) FROM fact x WHERE x.k = f.k) AND (f.id > 9 OR wait_wal_table('tag')) ORDER BY f.id", VOLATILE_INPUT);
            // a sub-query that no other one reads its rows from joins as a scalar, or as a SEMI or ANTI join
            assertIgnoredNote(select + "> (SELECT " + QUERY + "avg(i) FROM fact) ORDER BY f.id", NO_JOIN);
            assertIgnoredNote(select + "IN (SELECT " + QUERY + "i FROM fact x WHERE x.k = f.k) ORDER BY f.id", NOT_ONE_GROUPING);
            assertIgnoredNote("SELECT " + HINT + "f.id FROM fact f WHERE EXISTS (SELECT " + QUERY + "1 FROM fact x WHERE x.k = f.k) ORDER BY f.id", NOT_ONE_GROUPING);
            // the LEGACY engine never follows the hint
            final String query = select + "> (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k) ORDER BY f.id";
            TestUtils.assertEquals(explain(QueryEngine.LEGACY, withoutHints(query)), explain(QueryEngine.LEGACY, query));
        });
    }

    @Test
    public void testKeyTypes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String key : new String[]{"b", "s", "i", "l", "f", "d", "dc", "v", "sym", "ts", "str", "ch", "u", "ip", "flag", "dt", "geo", "l256"}) {
                final String sql = "SELECT " + HINT + "f.id, q.a, q.k FROM fact f JOIN (SELECT " + QUERY + key + " k, max(id) a FROM fact GROUP BY " + key + ") q ON q.k = f." + key
                        + " ORDER BY f.id";
                // floating-point numbers that differ in the last digits are equal, but not the same group
                if (key.equals("f") || key.equals("d")) {
                    assertIgnored(sql, NOT_KEYED);
                } else {
                    assertWindows(sql, 1);
                }
            }
            // a second key of the sub-query, on a column of another type
            assertWindows("SELECT " + HINT + "f.id, t.p, q.a FROM fact f JOIN tag t ON t.g = f.g JOIN (SELECT " + QUERY + "k, max(i) a FROM fact) q ON q.k = f.k AND q.k = t.p ORDER BY 1, 2", 1);
            assertWindows("SELECT " + HINT + "f.id, t.p, q.a FROM fact f CROSS JOIN tag t JOIN (SELECT " + QUERY + "k, max(i) a FROM fact) q ON q.k = f.k AND q.k = t.p ORDER BY 1, 2", 1);
            assertWindows("SELECT " + HINT + "f.id, t.p, q.a FROM fact f CROSS JOIN tag t JOIN (SELECT " + QUERY + "k, sum(f) a FROM fact) q ON q.k = f.k AND q.k = t.p ORDER BY 1, 2", 1);
        });
    }

    @Test
    public void testLeadingHint() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = " f.id, d.w, t.p FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON t.g = f.g"
                    + " WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = d.k) ORDER BY f.id, d.w, t.p";
            for (String shape : new String[]{"f d t", "d f t", "t f d", "f t d", "t (f d)", "(d f) t", "t d f"}) {
                assertWindows("SELECT /*+ use_window(@q) leading(" + shape + ") */" + select, 1);
            }
            assertIgnored("SELECT /*+ use_window(@q) leading(d (f t)) */" + select, SHAPED);
            assertIgnored("SELECT /*+ use_window(@q) leading(d (f q)) */ f.id, d.w, q.a FROM fact f JOIN dim d ON d.k = f.k JOIN (SELECT " + QUERY
                    + "k, max(i) a FROM fact) q ON q.k = f.k ORDER BY f.id, d.w", SHAPED);
            // the tables below the window have equal columns only where the table after it joins them
            for (String shape : new String[]{"t f o", "t (f o)", "f o t", "o f t"}) {
                assertWindows("SELECT /*+ use_window(@q) leading(" + shape + ") */ f.id, o.w, t.p FROM tag t JOIN fact f ON f.g = t.g JOIN (SELECT k, w, w % 3 g FROM dim) o"
                        + " ON o.k = f.k AND o.g = t.g WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k) ORDER BY f.id, o.w, t.p", 1);
            }
        });
    }

    @Test
    public void testNoHintFailsAQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the solver joins c, which has no key, after the tables of the sub-query, where the RIGHT JOIN before them leaves its rows without a
            assertStatement("SELECT " + HINT + "f.id, c.w, q.a FROM dim a LEFT JOIN quotes c ON a.w > c.w RIGHT JOIN dim b ON a.k = b.k JOIN fact f ON f.k = b.k"
                            + " JOIN tag t ON t.g = f.g JOIN (SELECT " + QUERY + "x.k, max(x.i) a FROM fact x JOIN tag y ON y.g = x.g GROUP BY x.k) q ON q.k = f.k ORDER BY 1, 2, 3",
                    "use_window(@q) ignored: " + OUTER_STEP, 0, 2, null);
            // the condition of the sub-query, which the join has over the grouping column of the sub-query itself
            assertWindows("SELECT " + HINT + "f.id, q.a FROM (SELECT " + QUERY + "k, max(i) a FROM fact WHERE g > k GROUP BY k) q JOIN dim d ON d.k = q.k"
                    + " JOIN fact f ON f.k = d.k AND f.g > q.k ORDER BY f.id, q.a", 1);
            // a condition of a table below the window that reads a sub-query which a LEFT JOIN joins, after that table then
            for (String condition : new String[]{"(b.m IS NULL OR f.k > b.m)", "(b.k IS NULL OR f.k > b.k)", "(b.k IS NULL OR f.i > b.k)", "coalesce(b.m, 5) > f.i"}) {
                final String sql = "SELECT /*+ use_window(@a @b) */ f.id, a.m, b.m FROM (SELECT /*+ qb_name(a) */ k, max(i) m FROM fact) a LEFT JOIN (SELECT /*+ qb_name(b) */ k,"
                        + " max(i) m FROM fact%s) b ON b.k = a.k JOIN fact f ON f.k = a.k AND " + condition + " ORDER BY f.id";
                assertStatement(String.format(sql, ""), null, 2, 1, null);
                assertStatement(String.format(sql, " WHERE g > 1"), "use_window(@b) ignored: " + OTHER_CONDITION, 1, 2, null);
            }
        });
    }

    @Test
    public void testNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertWindows("SELECT " + HINT + "f.id FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k) AND d.w > 1_000", 1);
            execute("TRUNCATE TABLE fact");
            assertWindows("SELECT " + HINT + "f.id FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)", 1);
            assertWindows("SELECT " + HINT + "count(*) FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)", 1);
        });
    }

    @Test
    public void testOtherJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String condition = " WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)";
            final String order = " ORDER BY 1, 2";
            assertWindows("SELECT " + HINT + "f.id, d.w FROM fact f LEFT JOIN dim d ON f.k = d.k" + condition + order, 1);
            assertWindows("SELECT " + HINT + "f.id, t.p FROM fact f LEFT JOIN tag t ON f.g = t.g" + condition + order, 1);
            assertWindows("SELECT " + HINT + "f.id, t.p FROM fact f LEFT JOIN tag t ON f.g = t.g AND f.i > t.p JOIN dim d ON d.k = f.k" + condition + order, 1);
            // groupings of another table repeat no row where the join has a key on each of their columns
            assertWindows("SELECT " + HINT + "f.id, o.n FROM fact f JOIN (SELECT k, count(*) n FROM dim GROUP BY k) o ON o.k = f.k"
                    + condition.replace("avg(i)", "sum(f)") + order, 1);
            assertWindows("SELECT " + HINT + "f.id, o.n FROM fact f JOIN (SELECT k, w, count(*) n FROM dim GROUP BY k, w) o ON o.k = f.k"
                    + condition.replace("avg(i)", "sum(f)") + order, 1);
            // the groupings and the rows of the window have no key on each other, but on the sub-query and on a table that the window does not read
            final String keyed = "SELECT " + HINT + "f.id, o.n, q.a FROM tag x RIGHT JOIN tag t ON x.p = t.p JOIN fact f ON f.k = t.g JOIN (SELECT %s, count(*) n FROM dim GROUP BY %s) o ON o.k = t.g%s"
                    + " JOIN (SELECT " + QUERY + "k, %s a FROM fact) q ON q.k = o.k ORDER BY 1, 2, 3";
            for (String aggregate : new String[]{"sum(f)", "count(*)", "max(i)"}) {
                assertWindows(String.format(keyed, "k", "k", "", aggregate), 1);
            }
            for (String aggregate : new String[]{"sum(f)", "max(i)"}) {
                assertWindows(String.format(keyed, "k, (w % 3)::LONG g", "k, g", " AND o.g = t.p", aggregate), 1);
            }
            assertWindows("SELECT " + HINT + "f.id, l.n FROM fact f CROSS JOIN LATERAL (SELECT count(*) n FROM tag t WHERE t.g = f.g) l" + condition + order, 1);
            assertWindows("SELECT " + HINT + "f.id, f.i FROM fact f" + condition + " AND EXISTS (SELECT 1 FROM tag t WHERE t.g = f.g)" + order, 1);
            assertWindows("SELECT " + HINT + "f.id, f.i FROM fact f" + condition + " AND f.g NOT IN (SELECT g FROM tag WHERE p > 3)" + order, 1);
            // the condition drops the rows of the RIGHT and FULL JOINs without a row of fact, which leaves an INNER and a LEFT JOIN
            assertStatement("SELECT " + HINT + "f.id, d.w FROM fact f RIGHT JOIN dim d ON f.k = d.k" + condition + order, null, 1, 1, null);
            assertIgnored("SELECT " + HINT + "f.id, d.w, q.a FROM fact f RIGHT JOIN dim d ON f.k = d.k LEFT JOIN (SELECT " + QUERY + "k, max(i) a FROM fact) q ON q.k = f.k"
                    + " ORDER BY 1, 2, 3", null);
            assertIgnored("SELECT " + HINT + "f.id, d.w, q.a FROM dim d LEFT JOIN fact f ON f.k = d.k LEFT JOIN (SELECT " + QUERY + "k, max(i) a FROM fact) q ON q.k = f.k"
                    + " ORDER BY 1, 2, 3", NOT_JOINED);
            assertIgnored("SELECT " + HINT + "f.id, d.w, q.a FROM fact f ASOF JOIN quotes d ON f.k = d.w JOIN (SELECT " + QUERY + "k, max(i) a FROM fact) q ON q.k = f.k"
                    + " ORDER BY 1, 2, 3", OUTER_STEP);
            // a table that the partition needs joins on the rows of the outer step
            assertIgnored("SELECT " + HINT + "f.id, t.p FROM fact f LEFT JOIN tag t ON f.g = t.g JOIN dim d ON d.k = f.k AND d.k = t.g" + condition + order, OUTER_STEP);
            assertIgnored("SELECT " + HINT + "f.id, l.n FROM fact f CROSS JOIN LATERAL (SELECT count(*) n FROM tag t WHERE t.g < f.k) l" + condition + order,
                    "a sub-query reads the rows of a table of the join");
            // the condition of the sub-query names the first of two copies of its table, or the second
            assertWindows("SELECT " + HINT + "a.id, b.id bid FROM fact a JOIN fact b ON a.i = b.i WHERE b.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = b.k)" + order, 1, 2);
            assertWindows("SELECT " + HINT + "a.id, b.id bid FROM fact a JOIN fact b ON a.i = b.i WHERE a.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = a.k)" + order, 1, 2);
        });
    }

    @Test
    public void testPairingOfJoinedTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, v INT)");
            execute("CREATE TABLE y (k INT, j INT)");
            execute("INSERT INTO x VALUES (1, 6), (1, 7), (2, 8), (2, 3), (3, 9)");
            execute("INSERT INTO y VALUES (1, 1), (1, 2), (2, 2), (3, 1)");
            final String table = "(SELECT x.k, x.v, y.j, y.k yk FROM x JOIN y ON x.k = y.k) ";
            execute("CREATE TABLE o (n INT, low INT)");
            execute("INSERT INTO o VALUES (1, 4), (2, 5)");
            // c1 lacks the condition of the sub-query, and c2 joins its tables on another column that is the same only next to c1
            assertStatement("SELECT " + HINT + "c1.v, c2.v w, q.m FROM " + table + "c1 JOIN o o1 ON o1.n = c1.k JOIN o o2 ON o2.n = c1.k JOIN " + table.replace("= y.k", "= y.j")
                    + "c2 ON c2.k = c1.k AND c2.j = o1.n AND c2.yk = o2.n AND c2.v > o1.low JOIN (SELECT " + QUERY + "z.k, max(z.v) m FROM " + table
                    + "z JOIN o ON o.n = z.k WHERE z.v > o.low GROUP BY z.k) q ON q.k = c1.k ORDER BY 1, 2, 3", "use_window(@q) ignored: " + OTHER_CONDITION, 0, -1, null);

            // Backtracking in WindowMatch.findTwins: earlier copies (x1, y1) match the table scans first and fail in
            // contains(), so matcher state must roll back cleanly before succeeding on (x2, y2).
            assertStatement("SELECT " + HINT + "x1.v v1, x2.v v2, q.m FROM x x1 JOIN y y1 ON x1.k = y1.j"
                    + " JOIN x x2 ON x2.k = x1.k JOIN y y2 ON x2.k = y2.k"
                    + " JOIN (SELECT " + QUERY + "x.k, max(x.v) m FROM x JOIN y ON x.k = y.k GROUP BY x.k) q ON q.k = x2.k"
                    + " ORDER BY 1, 2, 3", null, 1, -1, null);
        });
    }

    @Test
    public void testPlacedGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String condition = " WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)";
            // the window takes the place of the sub-query, the only input that the hint does not name
            for (String values : new String[]{"count(*)", "sum(t.g), max(f.id)", "f.g, count(*) c"}) {
                assertStatement("SELECT /*+ use_window(@q) place_group_by(f t) */ " + values + " FROM fact f JOIN tag t ON f.g = t.g" + condition
                        + (values.endsWith(" c") ? " GROUP BY f.g ORDER BY f.g" : ""), "place_group_by(f t) ignored: it names every input of the join", 1, 1, null);
            }
            // the window over the joined tables lies between the GROUP BY and their join
            assertStatement("SELECT /*+ use_window(@q) place_group_by(f d) */ count(*) FROM fact f JOIN dim d ON f.k = d.k" + condition,
                    "place_group_by(f d) ignored: no GROUP BY reads the rows of the join directly", 1, 1, null);
        });
    }

    @Test
    public void testPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertBatchPlan("SELECT " + HINT + "f.id, d.w, t.p FROM fact f JOIN tag t ON f.g = t.g JOIN dim d ON f.k = d.k"
                    + " WHERE f.l > 3 AND f.g = 1 AND d.w > 9 AND f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = d.k AND l > 3)", """
                    ----------------------------------------------------
                    |  Id | Operation                | Table | Workers |
                    ----------------------------------------------------
                    |   0 | Projection               |       |       1 |
                    |*  1 | └─Hash Join              |       |       1 |
                    |*  2 |   ├─Filter               |       |       1 |
                    |   3 |   │ └─Projection         |       |       1 |
                    |   4 |   │   └─Cached Window    |       |       1 |
                    |*  5 |   │     └─Hash Join      |       |       1 |
                    |*  6 |   │       ├─Table Scan   | fact  |       1 |
                    |   7 |   │       └─Hash Build   |       |       1 |
                    |*  8 |   │         └─Table Scan | dim   |       1 |
                    |   9 |   └─Hash Build           |       |       1 |
                    |* 10 |     └─Table Scan         | tag   |       1 |
                    ----------------------------------------------------
                    
                       0 - columns: [f.id AS id, d.w AS w, t.p]
                       1 - condition: f.g = t.g
                       2 - filter: f.g = 1 AND f.i > avg
                       3 - columns: [avg, f.id, f.g, f.i, d.w]
                       4 - functions: [avg(f.i)]
                           partition by: [f.k]
                           frame: range between unbounded preceding and unbounded following
                       5 - condition: f.k = d.k
                       6 - filter: f.l > 3
                       8 - filter: d.w > 9
                      10 - filter: t.g = 1
                    """);
        });
    }

    @Test
    public void testPlanOfAComputedAverage() throws Exception {
        // One projection computes the value of the window call, and the aggregate reads the filter directly.
        assertMemoryLeak(() -> {
            createTables();
            assertBatchPlan("SELECT " + HINT + "sum(f.id) FROM fact f JOIN dim d ON f.k = d.k"
                    + " WHERE d.w > 9 AND f.i < (SELECT " + QUERY + "0.5 * avg(i) FROM fact WHERE k = d.k)", """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Group By               |       |       1 |
                    |* 1 | └─Filter               |       |       1 |
                    |  2 |   └─Projection         |       |       1 |
                    |  3 |     └─Cached Window    |       |       1 |
                    |* 4 |       └─Hash Join      |       |       1 |
                    |  5 |         ├─Table Scan   | fact  |       1 |
                    |  6 |         └─Hash Build   |       |       1 |
                    |* 7 |           └─Table Scan | dim   |       1 |
                    -------------------------------------------------
                    
                      0 - values: [sum(f.id)]
                      1 - filter: f.i < column
                      2 - columns: [0.5 * avg AS column, f.id AS f.id, f.i AS f.i]
                      3 - functions: [avg(f.i)]
                          partition by: [f.k]
                          frame: range between unbounded preceding and unbounded following
                      4 - condition: f.k = d.k
                      7 - filter: d.w > 9
                    """);
        });
    }

    @Test
    public void testRepeatedRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String aggregate : new String[]{"sum(d)", "count(i)", "count(*)", "sum(f) / count(i)"}) {
                final String query = "(SELECT " + QUERY + aggregate + " FROM fact WHERE k = f.k)";
                // a table that may repeat the rows of the sub-query joins after the window, as one that joins on other columns does
                assertWindows("SELECT " + HINT + "f.id, d.w FROM fact f JOIN dim d ON f.k = d.k WHERE f.i < " + query + " ORDER BY f.id, d.w", 1);
                assertWindows("SELECT " + HINT + "f.id, d.w, t.p FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON t.g = d.k AND t.g = f.k WHERE f.i < " + query
                        + " ORDER BY f.id, d.w, t.p", 1);
                assertWindows("SELECT " + HINT + "f.id, t.p FROM fact f JOIN tag t ON f.g = t.g WHERE f.i < " + query + " ORDER BY f.id, t.p", 1);
                assertWindows("SELECT " + HINT + "f.id FROM fact f WHERE f.i < " + query + " ORDER BY f.id", 1);
            }
            for (String aggregate : new String[]{"min(i)", "max(i)", "avg(i)", "max(i) - min(i)"}) {
                assertWindows("SELECT " + HINT + "f.id, d.w FROM fact f JOIN dim d ON f.k = d.k WHERE f.i < (SELECT " + QUERY + aggregate + " FROM fact WHERE k = f.k)"
                        + " ORDER BY f.id, d.w", 1);
            }
            // the average of 0.1 three times over is 0.10000000000000002
            execute("CREATE TABLE dose (k INT, d DOUBLE, s FLOAT, l LONG, i INT, dc DECIMAL(10, 2), w DECIMAL(76, 2))");
            execute("INSERT INTO dose VALUES (1, 0.1, 0.1, 9_007_199_254_740_993, 7, 0.10m, 0.10m), (1, NULL, NULL, NULL, NULL, NULL, NULL), (8, 0.7, 0.7, 3, 5, 0.70m, 0.70m)");
            for (String column : new String[]{"d", "s", "l", "i", "dc", "w", "i * 0.1", "dc * dc"}) {
                assertWindows("SELECT " + HINT + "f.k, q.a, d.w FROM dose f JOIN dim d ON d.k = f.k JOIN (SELECT " + QUERY + "k, avg(" + column + ") a FROM dose GROUP BY k) q"
                        + " ON q.k = f.k ORDER BY 1, 2, 3", 1, 0);
            }
            // a table that joins another one of the grouping columns
            assertWindows("SELECT " + HINT + "f.id, d.w, t.p FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON t.g = d.w - 9 WHERE f.i < (SELECT " + QUERY
                    + "max(i) FROM fact WHERE k = f.k) ORDER BY f.id, d.w, t.p", 1);
            assertWindows("SELECT " + HINT + "f.id, d.w, t.p FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON t.g = d.k WHERE f.i < (SELECT " + QUERY
                    + "max(i) FROM fact WHERE k = f.k) ORDER BY f.id, d.w, t.p", 1);
        });
    }

    @Test
    public void testSeveralSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "f.id, d.w FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT /*+ qb_name(a) */ avg(i) FROM fact WHERE k = f.k)"
                    + " AND f.l < (SELECT /*+ qb_name(b) */ max(l) FROM fact WHERE k = f.k) ORDER BY f.id, d.w";
            assertStatement("SELECT /*+ use_window(@a @b) */ " + select, null, 2, 1, null);
            assertStatement("SELECT /*+ use_window(@b) use_window(@a) */ " + select, "use_window(@b) ignored: the SELECT has another one after it", 1, 2, null);
            assertStatement("SELECT /*+ use_window(@b) */ " + select, null, 1, 2, null);
            // the window of the first one hides the table from the second one, which has other partitions
            assertStatement("SELECT /*+ use_window(@a @b) */ f.id, a.m, b.m FROM fact f JOIN (SELECT /*+ qb_name(a) */ k, max(i) m FROM fact) a ON a.k = f.k"
                    + " JOIN (SELECT /*+ qb_name(b) */ g, sum(f) m FROM fact) b ON b.g = f.g ORDER BY f.id", "use_window(@b) ignored: " + NOT_JOINED, 1, 2, null);
            // both group by the same column, whichever input the second one joins
            for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
                for (String key : new String[]{"f.k", "a.k"}) {
                    assertStatement("SELECT /*+ use_window(@a @b) */ f.id, a.m, b.m, b.k FROM fact f " + join + " (SELECT /*+ qb_name(a) */ k, max(i) m FROM fact) a ON a.k = f.k "
                            + join + " (SELECT /*+ qb_name(b) */ k, sum(f) m FROM fact) b ON b.k = " + key + " ORDER BY f.id", null, 2, 1, null);
                }
            }
            // the table that has the grouping column joins last, after the second one, whether that becomes a window or not
            final String last = "SELECT /*+ use_window(@a @b) */ f.id, a.m, b.m FROM (SELECT /*+ qb_name(a) */ k, max(i) m FROM fact) a LEFT JOIN (SELECT /*+ qb_name(b) */ k, %s m"
                    + " FROM fact) b ON b.k = a.k %s ORDER BY f.id, a.m, b.m";
            assertStatement(String.format(last, "sum(f)", "JOIN fact f ON f.k = a.k"), null, 2, 1, null);
            assertStatement(String.format(last, "max(v) FILTER (WHERE l > 9)", "JOIN fact f ON f.k = a.k"), "use_window(@b) ignored: " + NO_WINDOW_FUNCTION, 1, 2, null);
            assertStatement(String.format(last, "max(l)", "JOIN dim d ON d.k = b.k JOIN fact f ON f.k = a.k"), null, 2, 1, null);
            assertStatement(String.format(last, "sum(f)", "JOIN dim d ON d.k = b.k JOIN fact f ON f.k = a.k"), null, 2, 1, null);
            // the key of the second one on the first one is another key on the column that the window partitions by, which filters the groups
            assertStatement("SELECT /*+ use_window(@a @b) */ f.id, a.m, b.m FROM fact f LEFT JOIN (SELECT /*+ qb_name(a) */ k, max(i) m FROM fact) a ON a.k = f.k"
                    + " LEFT JOIN (SELECT /*+ qb_name(b) */ k, g, sum(f) m FROM fact) b ON b.k = a.k AND b.g = f.k ORDER BY f.id, b.m", "use_window(@b) ignored: " + FILTERED_GROUPS, 1, 2, null);
            // the second key of the step on the column that both windows partition by filters its input
            for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
                assertWindows("SELECT " + HINT + "f.id, q.m, d.n FROM fact f " + join + " (SELECT " + QUERY + "k, max(i) m FROM fact) q ON q.k = f.k " + join
                        + " (SELECT k, w % 3 g, count(*) n FROM dim GROUP BY k, g) d ON d.k = q.k AND d.g = f.k ORDER BY f.id, d.n", 1);
            }
            // one that no table of the query matches
            assertStatement("SELECT /*+ use_window(@a @b) */ f.id, a.m, b.m FROM fact f JOIN (SELECT /*+ qb_name(a) */ k, max(i) m FROM fact) a ON a.k = f.k"
                    + " LEFT JOIN (SELECT /*+ qb_name(b) */ g, sum(p) m FROM tag) b ON b.g = f.g ORDER BY f.id", "use_window(@b) ignored: " + NOT_JOINED, 1, 1, null);
            // one in the other
            assertStatement("SELECT f.id FROM fact f WHERE f.i >= (SELECT /*+ use_window(@b) */ max(x.i) FROM fact x WHERE x.k = f.k"
                    + " AND x.l > (SELECT /*+ qb_name(b) */ avg(l) FROM fact y WHERE y.k = x.k)) ORDER BY f.id", null, 1, 2, null);
            assertStatement("SELECT /*+ use_window(@a) */ f.id FROM fact f WHERE f.i >= (SELECT /*+ qb_name(a) use_window(@b) */ max(x.i) FROM fact x WHERE x.k = f.k"
                    + " AND x.l > (SELECT /*+ qb_name(b) */ avg(l) FROM fact y WHERE y.k = x.k)) ORDER BY f.id", "use_window(@a) ignored: " + NOT_JOINED, 1, 2, null);
        });
    }

    @Test
    public void testSeveralTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = "FROM fact x JOIN tag y ON x.g = y.g WHERE y.p < 5 AND x.k = ";
            for (String aggregate : new String[]{"sum(x.d)", "count(*)", "max(x.i * y.p)", "avg(y.p)"}) {
                assertWindows("SELECT " + HINT + "f.id, t.p FROM fact f JOIN tag t ON f.g = t.g WHERE t.p < 5 AND f.i < (SELECT " + QUERY + aggregate + " " + query + "f.k)"
                        + " ORDER BY f.id, t.p", 1);
                assertWindows("SELECT " + HINT + "f.id, t.p FROM tag t, fact f WHERE f.g = t.g AND t.p < 5 AND t.p > 1 AND f.l > 3 AND f.i < (SELECT " + QUERY + aggregate
                        + " " + query + "f.k) ORDER BY f.id, t.p", 1);
            }
            assertWindows("SELECT " + HINT + "f.id, t.p, d.w FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE t.p < 5 AND f.i < (SELECT " + QUERY
                    + "max(x.i * y.p) " + query + "d.k) ORDER BY f.id, t.p, d.w", 1);
            assertIgnored("SELECT " + HINT + "f.id, t.p FROM fact f JOIN tag t ON f.l = t.p WHERE t.p < 5 AND f.i < (SELECT " + QUERY + "max(x.i) " + query + "f.k)"
                    + " ORDER BY f.id, t.p", OTHER_CONDITION);
            assertIgnored("SELECT " + HINT + "f.id, t.p FROM fact f JOIN tag t ON f.g = t.g WHERE f.i < (SELECT " + QUERY + "max(x.i) " + query + "f.k)"
                    + " ORDER BY f.id, t.p", OTHER_CONDITION);
            // columns that a derived table of the sub-query computes
            assertWindows("SELECT " + HINT + "f.id, t.p FROM fact f JOIN tag t ON f.g = t.g WHERE f.i < (SELECT " + QUERY
                    + "max(x.j) FROM (SELECT k, i + 1 j, g FROM fact) x JOIN tag y ON x.g = y.g WHERE x.k = f.k) ORDER BY f.id, t.p", 1);
            // one table twice, whose pairs the conditions tell apart
            assertWindows("SELECT " + HINT + "a.id, b.id bid FROM fact a JOIN fact b ON a.i = b.i WHERE a.g = 1 AND b.g = 2 AND a.l < (SELECT " + QUERY
                    + "sum(y.d) FROM fact x JOIN fact y ON y.i = x.i WHERE y.g = 1 AND x.g = 2 AND x.k = b.k) ORDER BY a.id, bid", 1);
            // the table of the sub-query joins on a key that the sub-query does not have
            assertWindows("SELECT " + HINT + "f.id, t.p FROM fact f JOIN tag t ON f.g = t.g AND f.l = t.p WHERE f.i < (SELECT " + QUERY
                    + "sum(x.f) FROM fact x JOIN tag y ON x.g = y.g WHERE x.k = f.k) ORDER BY f.id, t.p", 1);
        });
    }

    @Test
    public void testSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "f.id, f.i, d.w FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k)";
            final String hinted = "SELECT " + HINT + select;
            assertWindows("SELECT id, w FROM (" + hinted + ") WHERE w > 10 ORDER BY id, w", 1);
            assertWindows("WITH c AS (" + hinted + ") SELECT id, w FROM c ORDER BY id, w", 1);
            assertWindows("SELECT " + HINT + "* FROM (SELECT " + select + ") ORDER BY id, w", 1);
            assertStatement(hinted + " UNION ALL " + hinted.replace("avg(i)", "min(i)") + " ORDER BY id, w, i", null, 2, 2, null);
            assertStatement(hinted + " EXCEPT SELECT " + select.replace("avg(i)", "min(l)") + " ORDER BY id, w, i", null, 1, 3, null);
            execute("CREATE VIEW wv AS (" + hinted + ")");
            assertWindows("SELECT * FROM wv ORDER BY id, w", 1);
            assertWindows("SELECT " + HINT + "d.name, count(*) c, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT " + QUERY
                    + "avg(i) FROM fact WHERE k = f.k) GROUP BY d.name ORDER BY d.name", 1);
            assertWindows(hinted + " ORDER BY f.id DESC, d.w LIMIT 5", 1);
            assertWindows(hinted + " ORDER BY f.id DESC, d.w LIMIT -5", 1);
            assertWindows("SELECT " + HINT + "DISTINCT f.g FROM fact f JOIN dim d ON f.k = d.k WHERE f.i > (SELECT " + QUERY + "avg(i) FROM fact WHERE k = f.k) ORDER BY g", 1);
            assertWindows("SELECT dim.name, x.id FROM dim LEFT JOIN (" + hinted + ") x ON dim.w = x.w ORDER BY name, id", 1);
            assertWindows("SELECT /*+ USE_WINDOW(@Q) */ " + select + " ORDER BY id, w", 1);
            assertWindows("SELECT /*+ use_window(@\"my q\") */ " + select.replace("qb_name(q)", "qb_name(\"my q\")") + " ORDER BY id, w", 1);
            // a name that no sub-query has
            assertStatement("SELECT /*+ use_window(@z) */ " + select + " ORDER BY id, w", "use_window(@z) ignored: " + NO_JOIN, 0, 2, null);
        });
    }

    @Test
    public void testSubqueryWithoutKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT " + HINT + "f.id, q.a FROM fact f CROSS JOIN (SELECT " + QUERY + "max(l) a FROM fact";
            assertWindows(select + ") q ORDER BY f.id", 1);
            assertWindows(select + " WHERE g = 1) q WHERE f.g = 1 ORDER BY f.id", 1);
            // it returns a row whether its condition holds or not
            for (String condition : new String[]{"now() < '1980-01-01'", "now() > '1980-01-01'", "g = 1", "g = 1 AND g = 2"}) {
                assertIgnored(select + " WHERE " + condition + ") q ORDER BY f.id", OTHER_CONDITION);
            }
        });
    }

    /**
     * How many operations of the plan have a cell, their name or their table, that ends with the text.
     */
    private static int count(String plan, int cell, String text) {
        int count = 0;
        for (String line : plan.split("\n")) {
            final String[] cells = line.split("\\|");
            count += cells.length == 5 && cells[cell].strip().endsWith(text) ? 1 : 0;
        }
        return count;
    }

    private static void createTables() throws SqlException {
        createFactTables();
        execute("CREATE TABLE quotes (ts TIMESTAMP, w INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO quotes VALUES (0, 1), (3_600_000_000, 2)");
    }

    /**
     * The plan without the notes about ignored hints.
     */
    private static String withoutNotes(String plan) {
        return plan.replaceAll(" *- [^\n]* ignored: [^\n]*\n", "").replaceAll("\n\nNote\n$", "\n");
    }

    /**
     * Asserts that the batch engine ignores the hint, for the reason, null for any, and plans the statement as it does
     * without the hint.
     */
    private void assertIgnored(String sql, String reason) throws Exception {
        TestUtils.assertEquals(explain(QueryEngine.BATCH, sql.replace("use_window(@q)", "")), withoutNotes(explain(QueryEngine.BATCH, sql)));
        assertStatement(sql, "use_window(@q) ignored: " + (reason == null ? "" : reason), 0, -1, null);
    }

    private void assertIgnoredNote(String sql, String reason) throws Exception {
        TestUtils.assertContains(explain(QueryEngine.BATCH, sql), "use_window(@q) ignored: " + reason);
    }

    /**
     * Asserts that the batch engine returns the expected rows, when null those that the LEGACY engine returns for the
     * statement without its hints, and that its plan has the note about an ignored hint, none when null, that many
     * windows, and that many scans of tables, any number of them when negative.
     */
    private void assertStatement(String sql, String note, int windowCount, int factCount, String expectedRows) throws Exception {
        // only the batch engine joins the rows of a correlated EXISTS, of IN and of NOT IN
        final QueryEngine reference = sql.contains("EXISTS") || sql.contains(" IN (") ? QueryEngine.BATCH : QueryEngine.LEGACY;
        final String expected = expectedRows != null ? expectedRows : rows(reference, withoutHints(sql));
        final String plan = explain(QueryEngine.BATCH, sql);
        if (note == null) {
            Assert.assertFalse(sql + '\n' + plan, plan.contains(" ignored: "));
        } else {
            Assert.assertTrue(sql + '\n' + plan, plan.contains(note));
        }
        Assert.assertEquals(sql + '\n' + plan, windowCount, count(plan, 2, "Window"));
        if (factCount > -1) {
            Assert.assertEquals(sql + '\n' + plan, factCount, count(plan, 3, "fact") + count(plan, 3, "o"));
        }
        TestUtils.assertEquals(sql + '\n' + plan, expected, rows(QueryEngine.BATCH, sql));
    }

    private void assertWindows(String sql, int windowCount) throws Exception {
        assertWindows(sql, windowCount, sql.contains("fact b ") ? 2 : 1);
    }

    private void assertWindows(String sql, int windowCount, int factCount) throws Exception {
        assertStatement(sql, null, windowCount, factCount, null);
    }

    private void assertWindows(String sql, int windowCount, int factCount, String expectedRows) throws Exception {
        assertStatement(sql, null, windowCount, factCount, expectedRows);
    }
}
