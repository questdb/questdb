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
import io.questdb.std.ObjList;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;

/**
 * The shape that the parentheses of a leading hint give a join of the batch engine, {@code leading((a b) (c d))}: the
 * left side of each pair probes the hash table that the right side builds. The hint gives the join exactly that shape,
 * or EXPLAIN says why it does not, and the rows stay those of the unhinted query (and independently computed reference
 * results).
 * <p>
 * The tests write the shape of a plan as the hint does, each table by its alias, which is the name of the table here,
 * the probing side of each join before the building one.
 */
public class LeadingShapeHintTest extends AbstractBatchPlanTest {
    private static final String ABC_ROWS = """
            aid\tbid\tcid
            1\t11\t21
            1\t11\t24
            2\t12\t22
            4\t14\t21
            4\t14\t24
            """;
    private static final String CHAIN = " FROM a JOIN b ON a.k = b.k JOIN c ON b.m = c.m JOIN d ON c.n = d.n";
    private static final String CHAIN_ROWS = """
            aid\tbid\tcid\tdid
            1\t11\t21\t31
            1\t11\t21\t32
            1\t11\t24\t33
            4\t14\t21\t31
            4\t14\t21\t32
            4\t14\t24\t33
            """;

    @Test
    public void testChainOfInnerJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // by hand, with a NULL key that matches a NULL one
            final String select = " a.id aid, b.id bid, c.id cid, d.id did" + CHAIN;
            assertQuery("SELECT" + select + " ORDER BY aid, bid, cid, did").noLeakCheck().returns(CHAIN_ROWS);
            final ObjList<String> shapes = shapes("a", "b", "c", "d");
            Assert.assertEquals(120, shapes.size());
            for (int i = 0, n = shapes.size(); i < n; i++) {
                final String shape = shapes.getQuick(i);
                // tables that no condition joins join each of their rows with each
                assertShape(shape, "SELECT /*+ leading" + shape + " */" + select);
                assertRows(CHAIN_ROWS, "SELECT /*+ leading" + shape + " */" + select + " ORDER BY aid, bid, cid, did");
            }
        });
    }

    @Test
    public void testFallibleConditions() throws Exception {
        // in another order the condition divides by the zero of a row that the order of the query drops first
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, k INT)");
            execute("CREATE TABLE y (k INT, m INT, z DECIMAL(10, 2))");
            execute("CREATE TABLE w (m INT)");
            execute("INSERT INTO x VALUES (1, 1), (2, 2)");
            execute("INSERT INTO y VALUES (1, 1, 4.00m), (2, 1, 0.50m), (3, 1, 0.00m)");
            execute("INSERT INTO w VALUES (1), (2)");
            final String note = "leading(w (y x)) ignored: a condition may fail on rows that the order of the query drops first";
            for (String from : new String[]{
                    "x JOIN y ON x.k = y.k JOIN w ON w.m = y.m WHERE x.id / y.z > 1",
                    "x JOIN y ON x.k = y.k JOIN w ON w.m = y.m LEFT JOIN w v ON v.m = x.id AND x.id / y.z > 1 WHERE v.m IS NOT NULL",
                    "x JOIN y ON x.k = y.k JOIN w ON w.m = y.m CROSS JOIN LATERAL (SELECT max(u.id / y.z) r FROM x u WHERE u.id = y.k) l WHERE l.r > 1"
            }) {
                final String sql = "SELECT /*+ leading(w (y x)) */ x.id FROM " + from;
                assertRows("id\n2\n", sql);
                Assert.assertTrue(explain(QueryEngine.BATCH, sql), explain(QueryEngine.BATCH, sql).contains(note));
            }
        });
    }

    @Test
    public void testLegacyEngine() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = " a.id aid, b.id bid, c.id cid, d.id did" + CHAIN;
            final String plan = explain(QueryEngine.LEGACY, "SELECT" + select);
            for (String hint : new String[]{"a (b c)", "(a b) (c d)", "d (c (b a))"}) {
                Assert.assertEquals(plan, explain(QueryEngine.LEGACY, "SELECT /*+ leading(" + hint + ") */" + select));
            }
            // an order without a shape is for both engines
            Assert.assertNotEquals(plan, explain(QueryEngine.LEGACY, "SELECT /*+ leading(d c b a) */" + select));
        });
    }

    @Test
    public void testOtherJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            int followed = 0;
            for (String from : new String[]{
                    "a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m",
                    "a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON a.m = c.m",
                    "a LEFT JOIN b ON a.k = b.k JOIN c ON b.m = c.m",
                    "a LEFT JOIN b ON a.k = b.k JOIN c ON a.m = c.m",
                    "a JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m",
                    "a JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m AND a.id < 4",
                    "a JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m AND a.m = c.m",
                    "a RIGHT JOIN b ON a.k = b.k JOIN c ON b.m = c.m",
                    "a JOIN b ON a.k = b.k RIGHT JOIN c ON b.m = c.m",
                    "a FULL JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m",
                    "a LEFT JOIN b ON a.k = b.k FULL JOIN c ON b.m = c.m",
                    "a CROSS JOIN b JOIN c ON b.m = c.m",
                    "a, b, c WHERE a.k = b.k AND b.m = c.m",
                    "a, b, c WHERE a.k = b.k AND a.m = c.m AND b.m = c.m",
                    "a, b, c WHERE a.k = b.k AND a.id + b.id > c.id - 10",
                    // two columns of a table equal one of another
                    "a JOIN c ON c.m = a.k AND c.n = a.k JOIN b ON b.k = c.m",
                    "a JOIN c ON c.m = a.k AND c.n = a.k JOIN b ON b.k = a.k",
                    "a JOIN b ON a.k = b.k AND a.id + 10 = b.id JOIN c ON b.m = c.m WHERE a.id + c.id < 26",
                    "a JOIN b ON a.k = b.k JOIN c ON b.m = c.m WHERE a.id = 1 OR c.id = 22",
                    "a JOIN b ON a.k = b.k AND a.id + b.id > 12 JOIN c ON b.m = c.m AND c.id + a.id < 26"
            }) {
                final String select = " a.id aid, b.id bid, c.id cid FROM " + from;
                final String order = " ORDER BY aid, bid, cid";
                final String expected = batchRows("SELECT" + select + order);
                if (from.equals("a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m")) {
                    TestUtils.assertEquals("""
                            aid\tbid\tcid
                            1\t11\t21
                            1\t11\t24
                            2\t12\t22
                            2\t13\tnull
                            3\tnull\t25
                            4\t14\t21
                            4\t14\t24
                            """, expected);
                } else if (from.equals("a JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m")) {
                    TestUtils.assertEquals("""
                            aid\tbid\tcid
                            1\t11\t21
                            1\t11\t24
                            2\t12\t22
                            2\t13\tnull
                            4\t14\t21
                            4\t14\t24
                            """, expected);
                } else if (from.equals("a, b, c WHERE a.k = b.k AND b.m = c.m")) {
                    TestUtils.assertEquals(ABC_ROWS, expected);
                }
                final ObjList<String> shapes = shapes("a", "b", "c");
                for (String part : new String[]{"(a b)", "(b a)", "(b c)", "(c b)", "(a c)", "(c a)"}) {
                    shapes.add(part);
                }
                for (int i = 0, n = shapes.size(); i < n; i++) {
                    final String shape = shapes.getQuick(i);
                    final String sql = "SELECT /*+ leading(" + shape + ") */" + select;
                    assertRows(expected, sql + order);
                    final String plan = explain(QueryEngine.BATCH, sql);
                    if (!plan.contains(" ignored: ")) {
                        Assert.assertTrue(sql + '\n' + plan, shape(sql).contains(shape));
                        followed++;
                    }
                }
            }
            // 12 shapes and 6 pairs of the four joins of INNER and CROSS steps alone, whose tables join in any order
            Assert.assertTrue("followed " + followed, followed >= 6 * 18);
        });
    }

    @Test
    public void testOuterJoinBuildsEitherInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] conditions = {
                    "a.k = b.k", "a.k = b.k AND a.m = b.m", "a.k = b.k AND a.id + b.id > 13", "a.k = b.k AND a.id > 1", "a.k = b.k AND b.id < 13",
                    "a.id + 10 < b.id", "a.id > 2", "a.k = b.k AND 1 = 2"
            };
            for (String join : new String[]{"LEFT", "RIGHT", "FULL"}) {
                for (int condIdx = 0; condIdx < conditions.length; condIdx++) {
                    final String condition = conditions[condIdx];
                    final String from = " FROM a " + join + " JOIN b ON " + condition;
                    final String[] selects = {
                            " a.id aid, b.id bid" + from, " count(*) n" + from, " a.k, count(*) n, sum(b.id) s" + from + " GROUP BY a.k",
                            " a.id aid, b.id bid" + from + " WHERE b.id > 11", " a.id aid, b.id bid" + from + " WHERE a.id > 1", " a.id aid, b.id bid" + from + " WHERE a.id < 3 AND b.id > 11"
                    };
                    for (int sIdx = 0; sIdx < selects.length; sIdx++) {
                        final String select = selects[sIdx];
                        final String expected = sorted(batchRows("SELECT" + select));
                        if (sIdx == 0) {
                            TestUtils.assertEquals(join + " / " + condition, sorted(expectedOuterJoin(join, condIdx)), expected);
                        }
                        for (String probing : new String[]{"a", "b"}) {
                            final String building = probing.equals("a") ? "b" : "a";
                            final String sql = "SELECT /*+ leading(" + probing + ' ' + building + ") */" + select;
                            assertNotes(sql);
                            TestUtils.assertEquals(sql, expected, sorted(batchRows(sql)));
                            if (!condition.contains("1 = 2")) {
                                assertTables(sql, probing, building);
                            }
                        }
                    }
                    // the name of the join tells which of the two inputs below it keeps its rows without a match
                    final String select = " a.id aid, b.id bid" + from;
                    final String kept = join.equals("FULL") ? "Full" : join.equals("LEFT") ? "Left" : "Right";
                    final String mirrored = join.equals("FULL") ? "Full" : join.equals("LEFT") ? "Right" : "Left";
                    final String operation = condition.contains("a.k = b.k") ? "Hash " : "Nested Loop ";
                    TestUtils.assertContains(explain(QueryEngine.BATCH, "SELECT /*+ leading(a b) */" + select), operation + kept + " Join ");
                    TestUtils.assertContains(explain(QueryEngine.BATCH, "SELECT /*+ leading(b a) */" + select), operation + mirrored + " Join ");
                }
            }
            // a join of several tables is the build of a later step
            final String select = " a.id aid, b.id bid, c.id cid FROM a JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m";
            final String expectedAbcLeft = """
                    aid\tbid\tcid
                    1\t11\t21
                    1\t11\t24
                    2\t12\t22
                    2\t13\tnull
                    4\t14\t21
                    4\t14\t24
                    """;
            for (String shape : new String[]{"(c (a b))", "(c (b a))"}) {
                final String sql = "SELECT /*+ leading(" + shape.substring(1, shape.length() - 1) + ") */" + select;
                assertShape(shape, sql);
                assertNotes(sql);
                assertRows(expectedAbcLeft, sql + " ORDER BY aid, bid, cid");
            }
        });
    }

    @Test
    public void testOuterJoinProbesTheRowsItKeeps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x * 60_000_000L)::TIMESTAMP ts, (x % 50)::INT k, x::INT id FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE p AS (SELECT (x * 90_000_000L)::TIMESTAMP ts, x::INT id FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE c AS (SELECT (x * 3)::INT m, x::INT n FROM long_sequence(100))");
            final String kept = "leading(c t): the join builds c, as the query reads the order of the rows it joins c to";
            final String[] probeConditions = {"c.m = t.k", "c.m = t.k AND c.n < t.id", "c.m + 1_900 < t.id"};
            final String[][] expectedTotals = {
                    {"count\tsum\n2000\t2001000\n", "count\tsum\n2000\t2001000\n", "count\tsum\n3520\t4993384\n"},
                    {"count\tsum\n560\t561960\n", "count\tsum\n560\t561960\n", "count\tsum\n1426\t2808755\n"}
            };
            // the filter makes the join an INNER or CROSS one, once its order is known
            final String[] filters = {"", " WHERE n > 2"};
            for (int fIdx = 0; fIdx < filters.length; fIdx++) {
                final String filter = filters[fIdx];
                for (int cIdx = 0; cIdx < probeConditions.length; cIdx++) {
                    final String condition = probeConditions[cIdx];
                    final String from = " FROM (SELECT #t.ts, t.id, t.k, c.n FROM t LEFT JOIN c ON " + condition + ")" + filter;
                    // the join puts its rows out as the build holds them, and a sort above it orders them
                    for (String query : new String[]{
                            "SELECT ts, id, n@ ORDER BY id, n", "SELECT k, count(), sum(n)@ GROUP BY k ORDER BY k", "SELECT count(), sum(id)@"
                    }) {
                        final String sql = query.replace("@", from);
                        final String hinted = sql.replace("#", "/*+ leading(c t) */ ");
                        assertTables(hinted, "c", "t");
                        assertNotes(hinted);
                        assertSameBatchRows(sql.replace("#", ""), hinted);
                        if (query.startsWith("SELECT count(), sum(id)")) {
                            assertRows(expectedTotals[fIdx][cIdx], hinted);
                        }
                    }
                    // ORDER BY reads the time order of t, which a build of t does not keep
                    final String ordered = "SELECT ts, id, n" + from + " ORDER BY ts";
                    final String orderedHint = ordered.replace("#", "/*+ leading(c t) */ ");
                    assertTables(orderedHint, "t", "c");
                    assertNotes(orderedHint, kept);
                    assertSameBatchRowsUnordered(ordered.replace("#", ""), orderedHint);
                    for (String query : new String[]{
                            "SELECT x.id, x.n, p.id pid FROM (SELECT *@) x ASOF JOIN p", "SELECT ts, count()@ SAMPLE BY 1h", "SELECT ts, count() c, first(id) f@ SAMPLE BY 1h FILL(PREV)",
                            "SELECT ts, id, n, sum(id) OVER (ORDER BY ts RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW) s@"
                    }) {
                        final String sql = query.replace("@", from);
                        final String hinted = sql.replace("#", "/*+ leading(c t) */ ");
                        assertNotes(hinted, "leading(c t) ignored: the query needs the designated timestamp of the first input");
                        assertSameBatchRowsUnordered(sql.replace("#", ""), hinted);
                    }
                }
            }
        });
    }

    @Test
    public void testSemiJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String exists = " a.id aid, b.id bid FROM a, b WHERE a.k = b.k AND %s (SELECT /*+ qb_name(q) */ 1 FROM c WHERE c.m = b.m%s)";
            for (String test : new String[]{"EXISTS", "NOT EXISTS"}) {
                for (String filter : new String[]{"", " AND c.id <> a.id", " AND c.id < 22"}) {
                    final String select = String.format(exists, test, filter);
                    final boolean isExists = test.equals("EXISTS");
                    final boolean isRestricted = filter.equals(" AND c.id < 22");
                    final String expected;
                    if (isExists) {
                        expected = isRestricted ? "aid\tbid\n1\t11\n4\t14\n" : "aid\tbid\n1\t11\n2\t12\n4\t14\n";
                    } else {
                        expected = isRestricted ? "aid\tbid\n2\t12\n2\t13\n" : "aid\tbid\n2\t13\n";
                    }
                    assertRows(expected, "SELECT" + select + " ORDER BY aid, bid");
                    for (String hint : new String[]{
                            "a b c@q", "(a b) c@q", "(b a) c@q", "(b c@q) a", "a (b c@q)", "c@q (a b)", "c@q (b a)", "c@q b a", "(c@q b) a", "a (c@q b)", "c@q", "b c@q", "c@q b",
                            "a c@q b"
                    }) {
                        assertRows(expected, "SELECT /*+ leading(" + hint + ") */" + select + " ORDER BY aid, bid");
                    }
                }
            }
            final String select = String.format(exists, "EXISTS", "");
            assertShape("((a b) c)", "SELECT /*+ leading(a b c@q) */" + select);
            assertShape("((b c) a)", "SELECT /*+ leading((b c@q) a) */" + select);
            assertShape("(a (b c))", "SELECT /*+ leading(a (b c@q)) */" + select);
            assertNotes("SELECT /*+ leading(a (b c@q)) */" + select);
            // the hash table holds the rows that the sub-query filters
            assertShape("(c (a b))", "SELECT /*+ leading(c@q (a b)) */" + select);
            assertNotes("SELECT /*+ leading(c@q (a b)) */" + select);
            assertShape("(a (c b))", "SELECT /*+ leading(a (c@q b)) */" + select);
            assertNotes("SELECT /*+ leading(a (c@q b)) */" + select);
            assertShape("(c (a b))", "SELECT /*+ leading(c@q (a b)) */" + String.format(exists, "NOT EXISTS", ""));
            assertNotes("SELECT /*+ leading(c@q (a b)) */" + String.format(exists, "NOT EXISTS", ""));
        });
    }

    @Test
    public void testSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = " a.id aid, b.id bid, c.id cid" + " FROM a JOIN b ON a.k = b.k JOIN c ON b.m = c.m";
            final String hinted = "SELECT /*+ leading(a (c b)) */" + select;
            final String order = " ORDER BY aid, bid, cid";
            execute("CREATE VIEW shaped AS (" + hinted + ")");
            drainWalAndViewQueues();
            for (String sql : new String[]{
                    hinted, "SELECT * FROM (" + hinted + ")", "WITH x AS (" + hinted + ") SELECT * FROM x", "SELECT * FROM shaped",
                    // the hint of a SELECT is for the joins of the SELECTs in it, too
                    "SELECT /*+ leading(a (c b)) */ * FROM (SELECT" + select + ")",
                    "SELECT /*+ leading(\"a\" (\"c\" \"b\")) */" + select
            }) {
                assertShape("(a (c b))", sql);
                assertNotes(sql);
                assertRows(ABC_ROWS, sql + order);
            }
            // aliases, one of them quoted
            final String aliased = "SELECT /*+ leading(x (\"the c\" y)) */ x.id aid, y.id bid, \"the c\".id cid FROM a x JOIN b y ON x.k = y.k JOIN c \"the c\" ON y.m = \"the c\".m";
            assertShape("(a (c b))", aliased);
            assertRows(ABC_ROWS, aliased + order);
            // each branch of a set operation has a hint of its own, or none
            final String union = hinted + " UNION ALL SELECT /*+ leading((b a) c) */" + select + " UNION ALL SELECT" + select;
            assertShape("(a (c b)) ((b a) c) " + shape("SELECT" + select), union);
            assertNotes(union);
            assertRows("""
                    aid\tbid\tcid
                    1\t11\t21
                    1\t11\t21
                    1\t11\t21
                    1\t11\t24
                    1\t11\t24
                    1\t11\t24
                    2\t12\t22
                    2\t12\t22
                    2\t12\t22
                    4\t14\t21
                    4\t14\t21
                    4\t14\t21
                    4\t14\t24
                    4\t14\t24
                    4\t14\t24
                    """, "SELECT * FROM (" + union + ")" + order);
            // the consumers of the joined rows
            final String counts = " a.id aid, count(*) n, max(c.id) m FROM a JOIN b ON a.k = b.k JOIN c ON b.m = c.m WHERE c.id > $1 GROUP BY a.id ORDER BY n DESC, aid LIMIT 2";
            bindVariableService.clear();
            bindVariableService.setInt(0, 21);
            assertShape("group((a (c b)))", "SELECT /*+ leading(a (c b)) */" + counts);
            final String expectedCounts = "aid\tn\tm\n1\t1\t24\n2\t1\t22\n";
            assertRows(expectedCounts, "SELECT" + counts);
            assertRows(expectedCounts, "SELECT /*+ leading(a (c b)) */" + counts);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE copied AS (" + hinted + ")");
                execute("INSERT INTO copied " + hinted);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final String expectedCopied = """
                    aid\tbid\tcid
                    1\t11\t21
                    1\t11\t21
                    1\t11\t24
                    1\t11\t24
                    2\t12\t22
                    2\t12\t22
                    4\t14\t21
                    4\t14\t21
                    4\t14\t24
                    4\t14\t24
                    """;
            assertQuery("SELECT * FROM copied" + order).noLeakCheck().expectSize().returns(expectedCopied);
            assertRows(expectedCopied, "SELECT * FROM copied" + order);
        });
    }

    @Test
    public void testSubqueryProbesTheRowsItFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x * 60_000_000L)::TIMESTAMP ts, (x % 50)::INT k, x::INT id FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE p AS (SELECT (x * 90_000_000L)::TIMESTAMP ts, x::INT id FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE c AS (SELECT (x * 3)::INT m FROM long_sequence(1_000))");
            final String kept = "leading(c@q t): the %s join builds its sub-query, as the query reads the order of the rows it filters";
            for (String kind : new String[]{"SEMI", "ANTI"}) {
                final String filter = " FROM t WHERE " + (kind.equals("SEMI") ? "" : "NOT ") + "EXISTS (SELECT /*+ qb_name(q) */ 1 FROM c WHERE c.m = t.k)";
                final String operation = "Hash Right " + (kind.equals("SEMI") ? "Semi" : "Anti") + " Join";
                // the join puts its rows out as the build holds them, and a sort above it orders them
                for (String query : new String[]{
                        "SELECT #t.ts, t.id@ ORDER BY t.id",
                        "SELECT #t.k, count(), sum(t.id)@ GROUP BY t.k ORDER BY t.k",
                        "SELECT #t.ts, count()@ SAMPLE BY 1h",
                        "SELECT count(), sum(id) FROM (SELECT #*@)"
                }) {
                    final String sql = query.replace("@", filter);
                    final String hinted = sql.replace("#", "/*+ leading(c@q t) */ ");
                    TestUtils.assertContains(explain(QueryEngine.BATCH, hinted), operation);
                    assertNotes(hinted);
                    assertRows(rows(QueryEngine.BATCH, sql.replace("#", "")), hinted);
                }
                // a consumer reads the time order of t, which a build of t does not keep
                for (String query : new String[]{
                        "SELECT #t.ts, t.id@ ORDER BY t.ts",
                        "SELECT #t.ts, t.id@ ORDER BY t.ts LIMIT 5",
                        "SELECT #t.ts, first(t.id)@ SAMPLE BY 1h FILL(PREV)",
                        "SELECT #t.ts, t.id, sum(t.id) OVER (ORDER BY t.ts) s@"
                }) {
                    final String sql = query.replace("@", filter);
                    final String hinted = sql.replace("#", "/*+ leading(c@q t) */ ");
                    TestUtils.assertNotContains(explain(QueryEngine.BATCH, hinted), operation);
                    assertNotes(hinted, String.format(kept, kind));
                    assertRows(rows(QueryEngine.BATCH, sql.replace("#", "")), hinted);
                }
                final String sql = "SELECT x.id, p.id pid FROM (SELECT #*" + filter + ") x ASOF JOIN p";
                final String hinted = sql.replace("#", "/*+ leading(c@q t) */ ");
                assertNotes(hinted, "leading(c@q t) ignored: the query needs the designated timestamp of the first input");
                assertRows(rows(QueryEngine.BATCH, sql.replace("#", "")), hinted);
            }
        });
    }

    @Test
    public void testUnnamedTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = " a.id aid, b.id bid, c.id cid, d.id did" + CHAIN;
            final String order = " ORDER BY aid, bid, cid, did";
            // the tables that the hint leaves out join after its shape, each where a condition joins it
            for (String[] hint : new String[][]{
                    {"(c d)", "(((c d) b) a)"}, {"(d c)", "(((d c) b) a)"}, {"(b c)", null}, {"(c b)", null}, {"(a (b c))", "((a (b c)) d)"}, {"b (c d)", "((b (c d)) a)"},
                    {"(b (c d))", "((b (c d)) a)"}, {"d", "(((d c) b) a)"}
            }) {
                final String sql = "SELECT /*+ leading(" + hint[0] + ") */" + select;
                assertNotes(sql);
                if (hint[1] != null) {
                    assertShape(hint[1], sql);
                } else {
                    Assert.assertTrue(shape(sql), shape(sql).startsWith("((" + hint[0]));
                }
                assertRows(CHAIN_ROWS, sql + order);
            }
        });
    }

    private static void addShapes(ObjList<String> shapes, String[] names, int lo, int hi) {
        if (hi - lo == 1) {
            shapes.add(names[lo]);
            return;
        }
        for (int mid = lo + 1; mid < hi; mid++) {
            final ObjList<String> left = new ObjList<>();
            final ObjList<String> right = new ObjList<>();
            addShapes(left, names, lo, mid);
            addShapes(right, names, mid, hi);
            for (int i = 0, n = left.size(); i < n; i++) {
                for (int k = 0, m = right.size(); k < m; k++) {
                    shapes.add('(' + left.getQuick(i) + ' ' + right.getQuick(k) + ')');
                }
            }
        }
    }

    private static String expectedOuterJoin(String join, int condIdx) {
        final Integer[][] aRows = {{1, 10, 100}, {2, 20, 200}, {3, 30, 300}, {4, null, null}};
        final Integer[][] bRows = {{11, 10, 100}, {12, 20, 200}, {13, 20, 300}, {14, null, 100}, {15, 50, null}};
        final boolean keepLeft = "LEFT".equals(join) || "FULL".equals(join);
        final boolean keepRight = "RIGHT".equals(join) || "FULL".equals(join);
        final boolean[] bMatched = new boolean[bRows.length];
        final StringBuilder sb = new StringBuilder("aid\tbid\n");
        for (Integer[] a : aRows) {
            boolean aMatched = false;
            for (int j = 0; j < bRows.length; j++) {
                final Integer[] b = bRows[j];
                final boolean eqK = Objects.equals(a[1], b[1]);
                final boolean match = switch (condIdx) {
                    case 0 -> eqK;
                    case 1 -> eqK && Objects.equals(a[2], b[2]);
                    case 2 -> eqK && a[0] + b[0] > 13;
                    case 3 -> eqK && a[0] > 1;
                    case 4 -> eqK && b[0] < 13;
                    case 5 -> a[0] + 10 < b[0];
                    case 6 -> a[0] > 2;
                    case 7 -> false;
                    default -> throw new IllegalArgumentException("unexpected condition index: " + condIdx);
                };
                if (match) {
                    aMatched = true;
                    bMatched[j] = true;
                    sb.append(a[0]).append('\t').append(b[0]).append('\n');
                }
            }
            if (!aMatched && keepLeft) {
                sb.append(a[0]).append("\tnull\n");
            }
        }
        if (keepRight) {
            for (int j = 0; j < bRows.length; j++) {
                if (!bMatched[j]) {
                    sb.append("null\t").append(bRows[j][0]).append('\n');
                }
            }
        }
        return sb.toString();
    }

    private static void permute(ObjList<String> shapes, String[] names, int index) {
        if (index == names.length) {
            addShapes(shapes, names, 0, index);
        }
        for (int i = index; i < names.length; i++) {
            swap(names, i, index);
            permute(shapes, names, index + 1);
            swap(names, i, index);
        }
    }

    /**
     * Every shape of a join of the tables: each order of them, with each way to pair them up.
     */
    private static ObjList<String> shapes(String... names) {
        final ObjList<String> shapes = new ObjList<>();
        permute(shapes, names, 0);
        return shapes;
    }

    private static void swap(String[] names, int i, int k) {
        final String name = names[i];
        names[i] = names[k];
        names[k] = name;
    }

    private void assertNotes(String sql, String... notes) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final StringBuilder expected = new StringBuilder();
        for (String note : notes) {
            expected.append("  - ").append(note).append('\n');
        }
        final StringBuilder actual = new StringBuilder();
        plan.lines().filter(line -> line.contains("- leading(")).forEach(line -> actual.append(line).append('\n'));
        Assert.assertEquals(plan, expected.toString(), actual.toString());
    }

    private void assertRows(String expected, String sql) throws Exception {
        TestUtils.assertEquals(sql, expected, batchRows(sql));
    }

    /**
     * Asserts that the plan of the batch engine reads {@code tables} in this order, each join its probing input first.
     */
    private void assertTables(String sql, String... tables) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final String[] scans = plan.lines().filter(line -> line.contains("Table Scan")).map(line -> line.split("\\|")[3].trim()).toArray(String[]::new);
        Assert.assertArrayEquals(sql + '\n' + plan, tables, scans);
    }

    private void createTables() throws SqlException {
        execute("CREATE TABLE a (id INT, k INT, m INT)");
        execute("CREATE TABLE b (id INT, k INT, m INT)");
        execute("CREATE TABLE c (id INT, m INT, n INT)");
        execute("CREATE TABLE d (id INT, n INT)");
        execute("INSERT INTO a VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300), (4, null, null)");
        execute("INSERT INTO b VALUES (11, 10, 100), (12, 20, 200), (13, 20, 300), (14, null, 100), (15, 50, null)");
        execute("INSERT INTO c VALUES (21, 100, 1000), (22, 200, 2000), (23, 400, 1000), (24, 100, 3000), (25, null, null)");
        execute("INSERT INTO d VALUES (31, 1000), (32, 1000), (33, 3000), (34, 4000), (35, 5000)");
    }
}
