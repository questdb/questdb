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
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The parser rejects an expression whose operators and function calls nest deeper than
 * {@code cairo.sql.expression.max.depth}, at the first node past the limit, so that the recursive walkers of the
 * expression in binding, optimisation, code generation and execution stay within the stack of a thread of the JVM's
 * default stack size.
 */
public class ExpressionMaxDepthTest extends AbstractCairoTest {
    private static final int MAX_DEPTH = 1000;
    private static final String TOO_DEEP = "expression is too deeply nested [max=" + MAX_DEPTH + ']';
    // the default thread stack size of the JVM on Linux x64 and Windows, the smallest among the supported platforms
    private static final long WORKER_STACK_SIZE = 1024 * 1024;

    @Test
    public void testAndChainPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String chain = chain("b", " AND ", MAX_DEPTH + 2);
            final String sql = "SELECT x FROM t WHERE " + chain;
            assertExceptionNoLeakCheck(sql, sql.indexOf(chain) + nthOperatorOffset("b", " AND ", MAX_DEPTH + 1), TOO_DEEP);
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
    public void testDefault() {
        Assert.assertEquals(MAX_DEPTH, configuration.getSqlExpressionMaxDepth());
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
    public void testNestedCallsPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertExceptionNoLeakCheck("SELECT " + nest("abs(", "x", ")", MAX_DEPTH + 1) + " FROM t", 7, TOO_DEEP);
            assertExceptionNoLeakCheck("SELECT x FROM t WHERE " + nest("NOT ", "b", "", MAX_DEPTH + 1), 22, TOO_DEEP);
            assertRowsOnly("SELECT abs(x) y FROM t", "y\n1\n2\n3\n");
        });
    }

    @Test
    public void testOrChainPastLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String chain = chain("s = 'a'", " OR ", MAX_DEPTH + 1);
            final String sql = "SELECT x FROM t WHERE " + chain;
            assertExceptionNoLeakCheck(sql, sql.indexOf(chain) + nthOperatorOffset("s = 'a'", " OR ", MAX_DEPTH), TOO_DEEP);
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

    private static String chain(String operand, String operator, int operandCount) {
        final StringBuilder sb = new StringBuilder(operand);
        for (int i = 1; i < operandCount; i++) {
            sb.append(operator).append(operand);
        }
        return sb.toString();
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

    private static String nest(String open, String inner, String close, int count) {
        return open.repeat(count) + inner + close.repeat(count);
    }

    private static String nestRight(String operand, String operator, int operandCount) {
        return (operand + operator + '(').repeat(operandCount - 1) + operand + ")".repeat(operandCount - 1);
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
