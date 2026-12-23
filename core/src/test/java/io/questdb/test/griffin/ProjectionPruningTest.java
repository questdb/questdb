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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.Chars;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * A sub-query or view whose computed columns no consumer reads leaves a projection of plain columns, which plans as the
 * table it reads. Each query compares with the query over the table, which computes nothing.
 */
public class ProjectionPruningTest extends AbstractCairoTest {

    @Test
    public void testHashBuildCopiesTheColumnsReadAboveIt() throws Exception {
        // The build of a hash join copies the rows of its input. A projection over the input leaves out the columns that
        // only the input itself reads, as its filter does. The expected rows follow from the data by hand.
        assertMemoryLeak(() -> {
            createJoinTables();
            // the query, the columns the projection of its last input selects, null for none, and the rows
            final String[][] cases = {
                    {"SELECT a.id, b.id bid FROM a JOIN b ON a.k = b.k WHERE b.x > 4 AND b.v IS NOT NULL", "[b.id, b.k]", "1\t10\n3\t13\n"},
                    {"SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > 5", "[b.id, b.k]", "1\tnull\n2\t12\n3\t13\n"},
                    {"SELECT a.id, b.id bid FROM a RIGHT JOIN b ON a.k = b.k WHERE b.x > 4", "[b.id, b.k]", "1\t10\n2\t12\n3\t13\n"},
                    {"SELECT count() id, max(a.id) bid FROM a JOIN b ON a.k = b.k WHERE b.x > 4", "[b.k]", "3\t3\n"},
                    {"SELECT a.id, c.id bid FROM a JOIN b ON a.k = b.k JOIN c ON b.id = c.k WHERE c.x > 5", "[c.id, c.k]", "2\t21\n3\t22\n"},
                    // a grouping key and a sort key that nothing above reads
                    {"SELECT a.id, g.n bid FROM a JOIN (SELECT k, x, count() n FROM b GROUP BY k, x) g ON a.k = g.k", "[k, n]", "1\t1\n1\t1\n2\t1\n3\t1\n"},
                    {"SELECT a.id, b.id bid FROM a JOIN (SELECT id, k, x FROM b ORDER BY x DESC LIMIT 2) b ON a.k = b.k", "[id, k]", "2\t12\n3\t13\n"},
                    // the ON condition or the output reads the filtered column too
                    {"SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > 4 AND b.x > a.x + 3", null, "1\t10\n2\t12\n3\t13\n"},
                    {"SELECT a.id, b.x bid FROM a JOIN b ON a.k = b.k WHERE b.x > 4", null, "1\t5\n2\t6\n3\t7\n"},
                    // a join without keys keeps the frames of the table it scans
                    {"SELECT a.id, b.id bid FROM a CROSS JOIN b WHERE b.x > 6", null, "1\t13\n2\t13\n3\t13\n"}
            };
            for (String[] c : cases) {
                final String sql = c[0] + " ORDER BY id, bid";
                final String rows = "id\tbid\n" + c[2];
                final StringSink legacyRows = new StringSink();
                printSql(sql, legacyRows);
                TestUtils.assertEquals(sql, rows, legacyRows);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(rows);
                } finally {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                }
                // operation 0 is the select list of the query
                final String projection = batchPlan(c[0]).lines().filter(line -> line.matches(" +[1-9] - columns: .*"))
                        .map(line -> line.replaceAll(".*columns: ", "")).reduce((_, last) -> last).orElse(null);
                Assert.assertEquals(c[0], c[1], projection);
            }
            // the page frame engine reads the rows of a build in place
            TestUtils.assertEquals(
                    """
                            QUERY PLAN
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: 4<x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """,
                    plan("SELECT a.id, b.id bid FROM a JOIN b ON a.k = b.k WHERE b.x > 4").replaceAll("Async( JIT)? Filter", "Async JIT Filter")
            );
        });
    }

    @Test
    public void testHashBuildProjectionKeepsSymbolKeysOfSelfJoin() throws Exception {
        // both inputs read one symbol table, so the join compares the ids of its symbols, not their text
        assertMemoryLeak(() -> {
            createJoinTables();
            for (String sql : new String[]{
                    "SELECT t.id, u.id uid FROM b t JOIN b u ON t.s = u.s WHERE u.x > 4",
                    "SELECT t.id, u.id uid FROM b t JOIN (SELECT id, s FROM b WHERE x > 4) u ON t.s = u.s"
            }) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    // b 10 holds A, b 11 and b 12 hold B and b 13 NULL; x is 3 in b 11
                    assertQuery(sql + " ORDER BY id, uid").noLeakCheck().noRandomAccess().returns("id\tuid\n10\t10\n11\t12\n12\t12\n13\t13\n");
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                         RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        LogicalPlan plan = compiler.getPlanForTesting();
                        while (!(plan instanceof JoinPlan join)) {
                            plan = plan.inputAt(0);
                        }
                        final JoinKey key = join.getOrderedInputs().getQuick(1).getKeys().getQuick(0);
                        Assert.assertEquals(sql, JoinKey.Mapping.SHARED_SYMBOL_TABLE, key.getMapping());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                }
            }
        });
    }

    @Test
    public void testReadComputedColumnKeepsItsProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[][] cases = {
                    {"SELECT a, c FROM v WHERE a > 5", "SELECT a, a + b c FROM t WHERE a > 5"},
                    {"SELECT c FROM (SELECT a, a + 1 c FROM t) LIMIT 3", "SELECT a + 1 c FROM t LIMIT 3"},
                    {"SELECT m.a, m.c, n.a FROM (SELECT a, ts, a + 1 c FROM t) m ASOF JOIN (SELECT a, ts FROM t) n", "SELECT m.a, m.a + 1 c, n.a FROM t m ASOF JOIN t n"}
            };
            for (String[] c : cases) {
                assertSqlCursors(c[1], c[0]);
                Assert.assertTrue(c[0], Chars.contains(plan(c[0]), "VirtualRecord"));
            }
        });
    }

    @Test
    public void testUnreadComputedColumnLeavesTheTable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[][] cases = {
                    {"SELECT a FROM v WHERE a > 5", "SELECT a FROM t WHERE a > 5", "Async"},
                    {"SELECT a FROM (SELECT a, a + 1 c FROM t) ORDER BY a DESC LIMIT 3", "SELECT a FROM t ORDER BY a DESC LIMIT 3", "Async Top K"},
                    {"SELECT a, b FROM (SELECT a, b, a + b c, ts FROM t) LIMIT 3", "SELECT a, b FROM t LIMIT 3", "Frame forward scan on: t"},
                    {"SELECT sum(a) FROM v", "SELECT sum(a) FROM t", "vectorized: true"},
                    {"SELECT a FROM (SELECT * FROM (SELECT a, a + b c FROM t)) WHERE a < 9", "SELECT a FROM t WHERE a < 9", "Async"},
                    {"SELECT m.a, n.a FROM (SELECT a, ts, a + 1 c FROM t) m ASOF JOIN (SELECT a, ts, a + 1 c FROM t) n", "SELECT m.a, n.a FROM t m ASOF JOIN t n", "AsOf Join Fast"},
                    {
                            """
                            SELECT m.ts, sum(p.x) FROM (SELECT ts, s, a + 1 c FROM t) m WINDOW JOIN p ON (m.s = p.s)
                            RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING EXCLUDE PREVAILING
                            """,
                            """
                            SELECT m.ts, sum(p.x) FROM t m WINDOW JOIN p ON (m.s = p.s)
                            RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING EXCLUDE PREVAILING
                            """,
                            "Async Window Fast Join"
                    }
            };
            for (String[] c : cases) {
                assertSqlCursors(c[1], c[0]);
                final String plan = plan(c[0]);
                Assert.assertFalse(plan, Chars.contains(plan, "VirtualRecord"));
                Assert.assertTrue(plan, Chars.contains(plan, c[2]));
                Assert.assertEquals(plan(c[1]), plan);
            }
            // SAMPLE BY over a sub-query runs serially, unlike over a table, and still reads the table directly
            final String sampleBy = "SELECT ts, sum(a) FROM v SAMPLE BY 1h";
            assertSqlCursors("SELECT ts, sum(a) FROM t SAMPLE BY 1h", sampleBy);
            Assert.assertFalse(plan(sampleBy), Chars.contains(plan(sampleBy), "VirtualRecord"));
        });
    }

    private static String batchPlan(String sql) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            return plan(sql);
        } finally {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        }
    }

    private static void createJoinTables() throws Exception {
        execute("CREATE TABLE a (id INT, k INT, x INT)");
        execute("CREATE TABLE b (id INT, k INT, x INT, s SYMBOL, v VARCHAR)");
        execute("CREATE TABLE c (id INT, k INT, x INT)");
        execute("INSERT INTO a VALUES (1, 1, 1), (2, 2, 2), (3, NULL, 3)");
        execute("INSERT INTO b VALUES (10, 1, 5, 'A', 'u'), (11, 1, 3, 'B', 'v'), (12, 2, 6, 'B', NULL), (13, NULL, 7, NULL, 'w')");
        execute("INSERT INTO c VALUES (20, 10, 5), (21, 12, 6), (22, 13, 7)");
    }

    private static void createTables() throws Exception {
        execute("""
                CREATE TABLE t AS (
                    SELECT x a, x * 2 b, rnd_symbol('x', 'y') s, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(1_000)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("""
                CREATE TABLE p AS (
                    SELECT x::DOUBLE x, rnd_symbol('x', 'y') s, timestamp_sequence(0, 500_000) ts FROM long_sequence(1_000)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("CREATE VIEW v AS (SELECT a, s, ts, a + b c FROM t)");
    }

    private static String plan(String sql) throws Exception {
        final StringSink sink = new StringSink();
        printSql("EXPLAIN " + sql, sink);
        return sink.toString();
    }
}
