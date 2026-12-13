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
import io.questdb.cairo.SqlJitMode;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The parser rejects an expression whose operators and function calls nest deeper than
 * {@code cairo.sql.expression.max.depth}, at the first node past the limit, so that the recursive walkers of the
 * expression in binding, optimisation, code generation and execution stay within the stack of a thread of the JVM's
 * default stack size. It regroups a chain of AND or OR operators that would nest past the limit into a balanced tree
 * first.
 */
public class ExpressionMaxDepthTest extends AbstractCairoTest {
    private static final int MAX_DEPTH = 1000;
    private static final String TOO_DEEP = "expression is too deeply nested [max=" + MAX_DEPTH + ']';
    // the default thread stack size of the JVM on Linux x64 and Windows, the smallest among the supported platforms
    private static final long WORKER_STACK_SIZE = 1024 * 1024;

    @Test
    public void testChainAtLimitKeepsShape() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final StringBuilder chain = new StringBuilder("x = 0");
            final StringBuilder filter = new StringBuilder("(".repeat(MAX_DEPTH - 1)).append("x=0");
            for (int i = 1; i < MAX_DEPTH; i++) {
                chain.append(" OR x = ").append(i);
                filter.append(" or x=").append(i).append(')');
            }
            runOnWorkerStack(() -> assertQuery("SELECT x FROM t WHERE " + chain)
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("filter: " + filter + '\n')
                    .returns("x\n1\n3\n"));
        });
    }

    @Test
    public void testChainInWindowPastConfiguredLimitRegrouped() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 3);
            final String chain = "x = 1 OR x = 3 OR x = 5 OR x = 7";
            assertRowsOnly("SELECT x FROM t WHERE " + chain, "x\n1\n3\n");
            assertRowsOnly("SELECT x, " + chain + " m FROM t", "x\tm\n1\ttrue\n-2\tfalse\n3\ttrue\n");
            assertRowsOnly("SELECT x, sum(x) OVER (PARTITION BY " + chain + ") y FROM t", "x\ty\n1\t4.0\n-2\t-2.0\n3\t4.0\n");
            assertRowsOnly("SELECT x, sum(x) OVER w y FROM t WINDOW w AS (PARTITION BY " + chain + ")", "x\ty\n1\t4.0\n-2\t-2.0\n3\t4.0\n");
            final String pastLimit = chain + " OR x = 9";
            final String[] queries = {
                    "SELECT x FROM t WHERE " + pastLimit,
                    "SELECT x, " + pastLimit + " m FROM t",
                    "SELECT x, sum(x) OVER (PARTITION BY " + pastLimit + ") y FROM t",
                    "SELECT x, sum(x) OVER (ORDER BY " + pastLimit + ") y FROM t",
                    "SELECT x, sum(x) OVER w y FROM t WINDOW w AS (PARTITION BY " + pastLimit + ")",
            };
            for (String sql : queries) {
                assertExceptionNoLeakCheck(sql, sql.lastIndexOf("OR"), "expression is too deeply nested [max=3]");
            }
        });
    }

    @Test
    public void testChainPastConfiguredLimitRegrouped() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 3);
            assertQuery("SELECT x FROM t WHERE x = 1 OR x = 3 OR x = 5")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("filter: ((x=1 or x=3) or x=5)\n")
                    .returns("x\n1\n3\n");
            assertQuery("SELECT x FROM t WHERE x = 1 OR x = 3 OR x = 5 OR x < 0")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("filter: ((x=1 or x=3) or (x=5 or x<0))\n")
                    .returns("x\n1\n-2\n3\n");
            assertRowsOnly("SELECT x FROM t WHERE x > 0 AND x < 5 AND x != 3 AND b", "x\n1\n");
            // five operands nest four deep however they group: the operator that joins the fifth exceeds the limit
            final String sql = "SELECT x FROM t WHERE x = 1 OR x = 3 OR x = 5 OR x < 0 OR x = 7";
            assertExceptionNoLeakCheck(sql, sql.lastIndexOf("OR"), "expression is too deeply nested [max=3]");
            assertRowsOnly("SELECT x FROM t WHERE x = 1 OR x = 3", "x\n1\n3\n");
        });
    }

    @Test
    public void testCompensatedScalarPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelatedTables();
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 6);
            // the count over no rows reads coalesce(c, 0), a level below the expression that reads c
            assertRowsOnly(
                    "SELECT a.k, l.c" + " + 1".repeat(5) + " y FROM a CROSS JOIN LATERAL (SELECT count(*) c FROM b WHERE b.k = a.k) l",
                    "k\ty\n1\t7\n2\t6\n3\t5\n"
            );
            final String projection = "SELECT a.k, l.c" + " + 1".repeat(6) + " y FROM a CROSS JOIN LATERAL (SELECT count(*) c FROM b WHERE b.k = a.k) l";
            assertExceptionNoLeakCheck(projection, projection.lastIndexOf('+', projection.indexOf(" y FROM")), "expression is too deeply nested [max=6]");

            // the ON condition of a LEFT LATERAL guards the count over no rows, and the consumer reads the guarded count
            assertRowsOnly(
                    "SELECT a.k, l.c FROM a LEFT JOIN LATERAL (SELECT count(*) c FROM b WHERE b.k = a.k) l ON l.c" + " + 1".repeat(3) + " > 0",
                    "k\tc\n1\t2\n2\t1\n3\t0\n"
            );
            final String consumer = "SELECT a.k, l.c FROM a LEFT JOIN LATERAL (SELECT count(*) c FROM b WHERE b.k = a.k) l ON l.c" + " + 1".repeat(4) + " > 0";
            assertExceptionNoLeakCheck(consumer, consumer.indexOf("l.c"), "expression is too deeply nested [max=6]");
            final String condition = "SELECT a.k, l.c FROM a LEFT JOIN LATERAL (SELECT count(*) c FROM b WHERE b.k = a.k) l ON l.c" + " + 1".repeat(5) + " > 0";
            assertExceptionNoLeakCheck(condition, condition.lastIndexOf('>'), "expression is too deeply nested [max=6]");
            // over no rows, the count in the expression reads coalesce(c, 0), as deep as the count(*) call it replaces
            assertRowsOnly(
                    "SELECT a.k, l.c FROM a LEFT JOIN LATERAL (SELECT count(*)" + " + 1".repeat(5) + " c FROM b WHERE b.k = a.k) l ON true",
                    "k\tc\n1\t7\n2\t6\n3\t5\n"
            );
            assertRowsOnly("SELECT a.k, l.c FROM a CROSS JOIN LATERAL (SELECT count(*) c FROM b WHERE b.k = a.k) l", "k\tc\n1\t2\n2\t1\n3\t0\n");
        });
    }

    @Test
    public void testConfiguredLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2);
            assertRowsOnly("SELECT x + 1 + 1 y FROM t", "y\n3\n0\n5\n");
            assertRowsOnly("SELECT abs(abs(x)) y FROM t", "y\n1\n2\n3\n");
            assertExceptionNoLeakCheck("SELECT x + 1 + 1 + 1 y FROM t", 17, "expression is too deeply nested [max=2]");
            assertExceptionNoLeakCheck("SELECT abs(abs(abs(x))) y FROM t", 7, "expression is too deeply nested [max=2]");
            assertExceptionNoLeakCheck("SELECT x FROM t WHERE x = 1 OR x = 3 OR x = 5", 37, "expression is too deeply nested [max=2]");

            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 1);
            assertRowsOnly("SELECT x + 1 y FROM t", "y\n2\n-1\n4\n");
            assertRowsOnly("SELECT x FROM t WHERE b", "x\n1\n3\n");
            assertExceptionNoLeakCheck("SELECT x + 1 + 1 y FROM t", 13, "expression is too deeply nested [max=1]");
            assertExceptionNoLeakCheck("SELECT x FROM t WHERE x = 1 OR x = 3", 28, "expression is too deeply nested [max=1]");
        });
    }

    @Test
    public void testContextsPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String chain = chain("x", " + ", MAX_DEPTH + 2);
            final int offset = nthOperatorOffset("x", " + ", MAX_DEPTH + 1);
            final String[] contexts = {
                    "SELECT #", " FROM t",
                    "SELECT x FROM t WHERE #", " > 0",
                    "SELECT x FROM t ORDER BY #", "",
                    "SELECT s, sum(#", ") FROM t",
                    "SELECT x, sum(x) OVER (PARTITION BY #", ") FROM t",
                    "SELECT x, sum(x) OVER (ORDER BY #", ") FROM t",
                    "SELECT x FROM t a JOIN t b ON a.x = #", "",
                    "WITH c AS (SELECT #", " y FROM t) SELECT y FROM c",
                    "SELECT y FROM (SELECT #", " y FROM t)",
                    "SELECT x FROM t UNION ALL SELECT #", " FROM t",
                    "UPDATE t SET x = #", "",
                    "INSERT INTO t (x, ts) VALUES (#", ", 0)",
                    "EXPLAIN SELECT #", " FROM t",
                    "DECLARE @v := #", " SELECT @v FROM t",
                    "SELECT x FROM t LIMIT #", "",
                    "DECLARE @v := x SELECT #", " + @v FROM t",
            };
            for (int i = 0; i < contexts.length; i += 2) {
                final String prefix = contexts[i].substring(0, contexts[i].length() - 1);
                final String sql = prefix + chain + contexts[i + 1];
                try {
                    assertExceptionNoLeakCheck(sql, prefix.length() + offset, TOO_DEEP);
                } catch (AssertionError e) {
                    throw new AssertionError(contexts[i] + contexts[i + 1] + ": " + e.getMessage(), e);
                }
            }
            assertRowsOnly("SELECT x FROM t", "x\n1\n-2\n3\n");
        });
    }

    @Test
    public void testDeclaredValueAtLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            runOnWorkerStack(() -> assertRowsOnly(
                    "DECLARE @a := " + chain("x", " + ", MAX_DEPTH + 1) + " SELECT @a y FROM t",
                    "y\n1001\n-2002\n3003\n"
            ));
        });
    }

    @Test
    public void testDeclaredVariableComposesPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final int valueDepth = 600;
            final String value = chain("x", " + ", valueDepth + 1);
            runOnWorkerStack(() -> assertRowsOnly(
                    "DECLARE @a := " + value + " SELECT @a + " + chain("x", " + ", MAX_DEPTH - valueDepth) + " y FROM t",
                    "y\n1001\n-2002\n3003\n"
            ));

            final String outer = chain("x", " + ", MAX_DEPTH - valueDepth + 1);
            final String query = "DECLARE @a := " + value + " SELECT @a + " + outer + " y FROM t";
            assertExceptionNoLeakCheck(
                    query,
                    query.indexOf("@a + ") + 3 + nthOperatorOffset("x", " + ", MAX_DEPTH - valueDepth) + 2,
                    TOO_DEEP
            );

            final String declaration = "DECLARE @a := " + value + ", @b := @a + " + outer + " SELECT @b FROM t";
            assertExceptionNoLeakCheck(
                    declaration,
                    declaration.indexOf("@a + ") + 3 + nthOperatorOffset("x", " + ", MAX_DEPTH - valueDepth) + 2,
                    TOO_DEEP
            );
            assertRowsOnly("DECLARE @a := x + 1 SELECT @a y FROM t", "y\n2\n-1\n4\n");
        });
    }

    @Test
    public void testDeclaredVariableInWindowPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final int valueDepth = 600;
            final String declaration = "DECLARE @a := " + chain("x", " + ", valueDepth + 1) + ", @n := " + chain("1", " + ", valueDepth + 1) + ' ';
            final String outer = chain("x", " + ", MAX_DEPTH - valueDepth + 1);
            final String constants = chain("1", " + ", MAX_DEPTH - valueDepth + 1);
            final String[] windows = {
                    "PARTITION BY @a + " + outer,
                    "ORDER BY @a + " + outer,
                    "ORDER BY ts ROWS BETWEEN @n + " + constants + " PRECEDING AND CURRENT ROW",
            };
            for (String window : windows) {
                final String sql = declaration + "SELECT x, sum(x) OVER (" + window + ") FROM t";
                final int reference = sql.lastIndexOf(window.contains("@a") ? "@a + " : "@n + ");
                final String operand = window.contains("@a") ? "x" : "1";
                assertExceptionNoLeakCheck(sql, reference + 5 + nthOperatorOffset(operand, " + ", MAX_DEPTH - valueDepth), TOO_DEEP);
            }
            runOnWorkerStack(() -> assertRowsOnly(
                    declaration + "SELECT x, sum(x) OVER (PARTITION BY @a + " + chain("x", " + ", MAX_DEPTH - valueDepth) + ") y FROM t",
                    "x\ty\n1\t1.0\n-2\t-2.0\n3\t3.0\n"
            ));
        });
    }

    @Test
    public void testDecorrelatedOnConditionPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelatedTables();
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 6);
            // the ON condition reads v, which decorrelation lifts above the join as a.x * 2, a level deeper
            assertRowsOnly(
                    "SELECT a.k, l.v FROM a LEFT JOIN LATERAL (SELECT a.x * 2 v FROM b WHERE b.k = a.k) l ON l.v" + " + 1".repeat(4) + " > 0",
                    "k\tv\n1\t20\n1\t20\n2\t40\n3\tnull\n"
            );
            final String sql = "SELECT a.k, l.v FROM a LEFT JOIN LATERAL (SELECT a.x * 2 v FROM b WHERE b.k = a.k) l ON l.v" + " + 1".repeat(5) + " > 0";
            assertExceptionNoLeakCheck(sql, sql.lastIndexOf('>'), "expression is too deeply nested [max=6]");
            assertRowsOnly("SELECT a.k, l.v FROM a LEFT JOIN LATERAL (SELECT a.x * 2 v FROM b WHERE b.k = a.k) l ON l.v > 0", "k\tv\n1\t20\n1\t20\n2\t40\n3\tnull\n");
        });
    }

    @Test
    public void testDefault() {
        Assert.assertEquals(MAX_DEPTH, configuration.getSqlExpressionMaxDepth());
    }

    @Test
    public void testFilterOverTimestampOffsetPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            runOnWorkerStack(() -> {
                // below the projection, the filter reads dateadd('h', 1, ts) for ts2, a level deeper
                final int pushedTerms = MAX_DEPTH - 3;
                assertQuery(offsetFilter(pushedTerms))
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlan("""
                                SelectedRecord
                                    Async Filter workers: 1
                                      filter: %d<hour(dateadd('h',1,ts))%s
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                """.formatted(pushedTerms + 1, "+x".repeat(pushedTerms)))
                        .returns("x\n3\n");
                final int keptTerms = MAX_DEPTH - 2;
                assertQuery(offsetFilter(keptTerms))
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlan("""
                                SelectedRecord
                                    Filter filter: %d<hour(ts2)%s
                                        VirtualRecord
                                          functions: [x,dateadd('h',1,ts)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                """.formatted(keptTerms + 1, "+x".repeat(keptTerms)))
                        .returns("x\n3\n");
            });
        });
    }

    @Test
    public void testHashJoinGroupByDeclinedPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (k INT, g INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE q (k INT, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p VALUES
                        (1, 10, '2024-01-01T00:00:00.000000Z'),
                        (2, 10, '2024-01-01T01:00:00.000000Z'),
                        (3, 20, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO q VALUES
                        (1, 5, '2024-01-01T00:00:00.000000Z'),
                        (2, 6, '2024-01-01T01:00:00.000000Z'),
                        (3, 7, '2024-01-02T00:00:00.000000Z')
                    """);
            // the aggregate, as deep as its chain of + operators, reads the projected u, 600 deep, at its deepest leaf
            final int projectedDepth = 600;
            final String projected = chain("q.w", " + ", projectedDepth + 1);
            runOnWorkerStack(() -> {
                final int atLimit = MAX_DEPTH - projectedDepth;
                assertQuery("SELECT g, sum(u" + " + 1".repeat(atLimit - 1) + ") s FROM (SELECT p.g, " + projected + " u FROM p JOIN q ON p.k = q.k) GROUP BY g ORDER BY g")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining("Hash Join Group By")
                        .returns("g\ts\n10\t" + (601 * (5 + 6) + 2 * (atLimit - 1)) + "\n20\t" + (601 * 7 + atLimit - 1) + "\n");
                final int pastLimit = atLimit + 1;
                assertQuery("SELECT g, sum(u" + " + 1".repeat(pastLimit - 1) + ") s FROM (SELECT p.g, " + projected + " u FROM p JOIN q ON p.k = q.k) GROUP BY g ORDER BY g")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining("GroupBy", "Hash Join Light")
                        .withPlanNotContaining("Hash Join Group By")
                        .returns("g\ts\n10\t" + (601 * (5 + 6) + 2 * (pastLimit - 1)) + "\n20\t" + (601 * 7 + pastLimit - 1) + "\n");
            });
        });
    }

    @Test
    public void testLimitOnWorkerStack() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            runOnWorkerStack(() -> {
                assertQuery("SELECT " + chain("x", " + ", MAX_DEPTH + 1) + " y FROM t")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining("VirtualRecord", "x+x+x")
                        .returns("y\n1001\n-2002\n3003\n");
                assertRowsOnly("SELECT " + nestRight("x", " + ", MAX_DEPTH + 1) + " y FROM t", "y\n1001\n-2002\n3003\n");
                assertRowsOnly("SELECT " + nest("abs(", "x", ")", MAX_DEPTH) + " y FROM t", "y\n1\n2\n3\n");
                assertRowsOnly("SELECT " + chain("b", " AND ", MAX_DEPTH + 1) + " y FROM t", "y\ntrue\nfalse\ntrue\n");
                assertRowsOnly("SELECT x FROM t WHERE " + chain("x", " + ", MAX_DEPTH) + " > 0", "x\n1\n3\n");
                assertRowsOnly("SELECT x FROM t WHERE " + chain("b", " AND ", MAX_DEPTH + 1), "x\n1\n3\n");
                assertRowsOnly("SELECT x FROM t WHERE " + nest("NOT ", "b", "", MAX_DEPTH), "x\n1\n3\n");
                assertRowsOnly("SELECT x FROM t WHERE " + chain("s = 'a'", " OR ", MAX_DEPTH), "x\n1\n3\n");
                assertRowsOnly("SELECT x FROM t WHERE " + chain("ts < '2024-01-02'", " AND ", MAX_DEPTH), "x\n1\n-2\n");
                assertRowsOnly("SELECT s, sum(" + chain("x", " + ", MAX_DEPTH) + ") y FROM t ORDER BY s", "s\ty\na\t4000\nb\t-2000\n");
                assertRowsOnly("SELECT x, sum(" + chain("x", " + ", MAX_DEPTH) + ") OVER (ORDER BY ts) y FROM t", "x\ty\n1\t1000.0\n-2\t-1000.0\n3\t2000.0\n");
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                assertRowsOnly("SELECT x FROM t WHERE " + chain("x < 5", " AND ", MAX_DEPTH), "x\n1\n-2\n3\n");
            });
        });
    }

    @Test
    public void testLongChainsRegrouped() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE u AS (
                        SELECT x::INT i, ('s' || x)::SYMBOL s, ('s' || x)::SYMBOL k, timestamp_sequence('2024-01-01', 3_600_000_000) ts
                        FROM long_sequence(20)
                    ), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final int terms = 10_000;
            final StringBuilder intOr = new StringBuilder("i = 1");
            final StringBuilder symbolOr = new StringBuilder("s = 's1'");
            final StringBuilder indexedOr = new StringBuilder("k = 's1'");
            for (int i = 1; i < terms; i++) {
                intOr.append(" OR i = ").append(2 * i + 1);
                symbolOr.append(" OR s = 's").append(2 * i + 1).append('\'');
                indexedOr.append(" OR k = 's").append(2 * i + 1).append('\'');
            }
            final StringBuilder oddRows = new StringBuilder("i\n");
            final StringBuilder oddValues = new StringBuilder("i\tm\n");
            final StringBuilder keptRows = new StringBuilder("i\n");
            final StringBuilder keptValues = new StringBuilder("i\tm\n");
            for (int i = 1; i <= 20; i++) {
                final boolean isOdd = i % 2 == 1;
                final boolean isKept = i == 1 || i == 2 || i == 4;
                if (isOdd) {
                    oddRows.append(i).append('\n');
                }
                if (isKept) {
                    keptRows.append(i).append('\n');
                }
                oddValues.append(i).append('\t').append(isOdd).append('\n');
                keptValues.append(i).append('\t').append(isKept).append('\n');
            }
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    runOnWorkerStack(() -> {
                        for (String chain : new String[]{intOr.toString(), symbolOr.toString(), indexedOr.toString()}) {
                            assertRowsOnly("SELECT i FROM u WHERE " + chain, oddRows.toString());
                            assertRowsOnly("SELECT i, " + chain + " m FROM u", oddValues.toString());
                        }
                        for (String column : new String[]{"s", "k"}) {
                            final String chain = exclusionChain(column, terms);
                            assertRowsOnly("SELECT i FROM u WHERE " + chain, keptRows.toString());
                            assertRowsOnly("SELECT i, " + chain + " m FROM u", keptValues.toString());
                        }
                    });
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testMixedChainPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // AND and OR alternate, so regrouping finds no chain of one operator to flatten
            final String pastLimit = alternatingChain(MAX_DEPTH + 2);
            assertExceptionNoLeakCheck("SELECT x FROM t WHERE " + pastLimit, 22 + alternatingOperatorOffset(pastLimit, MAX_DEPTH + 1), TOO_DEEP);
            runOnWorkerStack(() -> assertRowsOnly("SELECT x FROM t WHERE " + alternatingChain(MAX_DEPTH), "x\n1\n3\n"));
        });
    }

    @Test
    public void testNestedCallsPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertExceptionNoLeakCheck("SELECT " + nest("abs(", "x", ")", MAX_DEPTH + 1) + " FROM t", 7, TOO_DEEP);
            assertExceptionNoLeakCheck("SELECT x FROM t WHERE " + nest("NOT ", "b", "", MAX_DEPTH + 1), 22, TOO_DEEP);
            assertRowsOnly("SELECT abs(x) y FROM t", "y\n1\n2\n3\n");
        });
    }

    @Test
    public void testParentheses() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertExceptionNoLeakCheck("SELECT " + nestRight("x", " + ", MAX_DEPTH + 2) + " FROM t", 9, TOO_DEEP);
            runOnWorkerStack(() -> assertRowsOnly("SELECT " + nest("(", "x + x", ")", 10 * MAX_DEPTH) + " y FROM t", "y\n2\n-4\n6\n"));
        });
    }

    @Test
    public void testPlusChainPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final int position = 7 + nthOperatorOffset("x", " + ", MAX_DEPTH + 1);
            assertExceptionNoLeakCheck("SELECT " + chain("x", " + ", MAX_DEPTH + 2) + " FROM t", position, TOO_DEEP);
            runOnWorkerStack(() -> assertExceptionNoLeakCheck("SELECT " + chain("x", " + ", 5_000) + " FROM t", position, TOO_DEEP));
            assertRowsOnly("SELECT x + x y FROM t", "y\n2\n-4\n6\n");
        });
    }

    @Test
    public void testSampleByZonedRangePastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 0);
            // the range compares the timestamp with to_utc(dateadd('h', 0, $1), 'Europe/Berlin'), three levels deep
            final String sql = "SELECT ts, count() FROM t SAMPLE BY 1d FROM dateadd('h', 0, $1) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
            assertExceptionNoLeakCheck(sql, sql.indexOf("dateadd"), "expression is too deeply nested [max=2]");
        });
    }

    @Test
    public void testWindowCallsPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String unary = "SELECT x, sum(x) OVER (PARTITION BY " + nest("abs(", "x", ")", MAX_DEPTH + 1) + ") FROM t";
            assertExceptionNoLeakCheck(unary, unary.indexOf("abs("), TOO_DEEP);
            final String variadic = "SELECT x, sum(x) OVER (PARTITION BY coalesce(x, x, " + chain("x", " + ", MAX_DEPTH + 1) + ")) FROM t";
            assertExceptionNoLeakCheck(variadic, variadic.indexOf("coalesce"), TOO_DEEP);
            final String declared = "DECLARE @a := " + chain("x", " + ", 601) + " SELECT coalesce(x, x, @a + " + chain("x", " + ", MAX_DEPTH - 600) + ") FROM t";
            assertExceptionNoLeakCheck(declared, declared.indexOf("coalesce"), TOO_DEEP);
            runOnWorkerStack(() -> {
                assertRowsOnly(
                        "SELECT x, sum(x) OVER (PARTITION BY " + nest("abs(", "x", ")", MAX_DEPTH) + ") y FROM t",
                        "x\ty\n1\t1.0\n-2\t-2.0\n3\t3.0\n"
                );
                assertRowsOnly(
                        "SELECT x, sum(x) OVER (PARTITION BY coalesce(x, x, " + chain("x", " + ", MAX_DEPTH) + ")) y FROM t",
                        "x\ty\n1\t1.0\n-2\t-2.0\n3\t3.0\n"
                );
                assertRowsOnly(
                        "DECLARE @a := " + chain("x", " + ", 601) + " SELECT coalesce(x, x, @a + " + chain("x", " + ", MAX_DEPTH - 601) + ") y FROM t",
                        "y\n1\n-2\n3\n"
                );
            });
        });
    }

    /**
     * Nests {@code operatorCount} operators over b, alternating AND and OR, each in its own parentheses.
     */
    private static String alternatingChain(int operatorCount) {
        final StringBuilder sb = new StringBuilder("(".repeat(operatorCount)).append('b');
        for (int i = 1; i <= operatorCount; i++) {
            sb.append(i % 2 == 1 ? " AND b)" : " OR b)");
        }
        return sb.toString();
    }

    /**
     * The offset of the n-th operator, counted from 1, in an {@link #alternatingChain} of at least n operators.
     */
    private static int alternatingOperatorOffset(String chain, int n) {
        int offset = -1;
        for (int i = 0, found = 0; found < n; i++) {
            if (chain.startsWith(" AND ", i) || chain.startsWith(" OR ", i)) {
                found++;
                offset = i + 1;
            }
        }
        return offset;
    }

    private static String chain(String operand, String operator, int operandCount) {
        final StringBuilder sb = new StringBuilder(operand);
        for (int i = 1; i < operandCount; i++) {
            sb.append(operator).append(operand);
        }
        return sb.toString();
    }

    private static void createCorrelatedTables() throws Exception {
        execute("CREATE TABLE a (k INT, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (k INT, y LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-02T00:00:00.000000Z'),
                    (3, 30, '2024-01-03T00:00:00.000000Z')
                """);
        execute("""
                INSERT INTO b VALUES
                    (1, 5, '2024-01-01T00:00:00.000000Z'),
                    (1, 6, '2024-01-02T00:00:00.000000Z'),
                    (2, 7, '2024-01-03T00:00:00.000000Z')
                """);
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (x LONG, b BOOLEAN, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    (1, true, 'a', '2024-01-01T00:00:00.000000Z'),
                    (-2, false, 'b', '2024-01-01T01:00:00.000000Z'),
                    (3, true, 'a', '2024-01-02T00:00:00.000000Z')
                """);
    }

    /**
     * Conjuncts the column to s1, s2, s3 or s4, and then to none of {@code conjunctCount} - 1 values, the last of them
     * s3: the rows whose column reads s1, s2 or s4 pass.
     */
    private static String exclusionChain(String column, int conjunctCount) {
        final StringBuilder sb = new StringBuilder(column).append(" IN ('s1', 's2', 's3', 's4')");
        for (int i = 0; i < conjunctCount - 2; i++) {
            sb.append(" AND ").append(column).append(" != 'n").append(i).append('\'');
        }
        return sb.append(" AND ").append(column).append(" != 's3'").toString();
    }

    private static String nest(String open, String inner, String close, int count) {
        return open.repeat(count) + inner + close.repeat(count);
    }

    private static String nestRight(String operand, String operator, int operandCount) {
        return (operand + operator + '(').repeat(operandCount - 1) + operand + ")".repeat(operandCount - 1);
    }

    /**
     * A filter over ts2, a timestamp offset of the designated timestamp, that nests {@code terms} + 2 deep: the
     * hour of ts2 plus x once per term, compared with the hour plus {@code terms}, which only the third row exceeds.
     */
    private static String offsetFilter(int terms) {
        return "SELECT x FROM (SELECT x, dateadd('h', 1, ts) ts2 FROM t) WHERE hour(ts2)" + " + x".repeat(terms) + " > " + (terms + 1);
    }

    /**
     * The offset of the n-th operator, counted from 1, in a chain of operands, see {@link #chain}: the operator's
     * token starts after its leading space.
     */
    private static int nthOperatorOffset(String operand, String operator, int n) {
        return operand.length() + (n - 1) * (operator.length() + operand.length()) + 1;
    }

    private static void runOnWorkerStack(TestUtils.LeakProneCode code) throws Exception {
        final Throwable[] failure = new Throwable[1];
        final Thread thread = new Thread(null, () -> {
            try {
                code.run();
            } catch (Throwable th) {
                failure[0] = th;
            } finally {
                Path.clearThreadLocals();
            }
        }, "expression-depth", WORKER_STACK_SIZE);
        thread.start();
        thread.join();
        if (failure[0] instanceof Exception e) {
            throw e;
        }
        if (failure[0] instanceof Error e) {
            throw e;
        }
    }
}
