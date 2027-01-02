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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.griffin.ExpressionParserListener;
import io.questdb.griffin.ExpressionTreeBuilder;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The parser rejects an expression whose operators and function calls nest deeper than
 * {@code cairo.sql.expression.max.depth}, at the first node past the limit, so that the recursive walkers of the
 * expression in binding, optimisation, code generation and execution stay within the stack of a thread of the JVM's
 * default stack size. It regroups a chain of AND or OR operators that would nest past the limit into a balanced tree
 * first. The planner takes conjunctions apart and combines their conjuncts anew, into one AND that holds them all, so
 * a conjunction nests no deeper the more conjuncts it has.
 */
public class ExpressionMaxDepthTest extends AbstractCairoTest {
    private static final Log LOG = LogFactory.getLog(ExpressionMaxDepthTest.class);
    // half the smallest default stack, which a walker that recurses once per conjunct of LONG_CONJUNCTION overflows
    private static final long CONJUNCTION_STACK_SIZE = 512 * 1024;
    private static final int LONG_CONJUNCTION = 3_000;
    private static final int MAX_DEPTH = 1000;
    // the most predicates that a conjunction of ON clause predicates nests one inside the other
    private static final int MAX_PREDICATE_CHAIN = 128;
    private static final String TOO_DEEP = "expression is too deeply nested [max=" + MAX_DEPTH + ']';
    // the default thread stack size of the JVM on Linux x64 and Windows, the smallest among the supported platforms
    private static final long WORKER_STACK_SIZE = 1024 * 1024;

    @Test
    public void testChainAtLimitKeepsShape() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final StringBuilder chain = new StringBuilder("x = 0");
            final StringBuilder filter = new StringBuilder("(".repeat(MAX_DEPTH - 1)).append("x=0");
            final StringBuilder batchIn = new StringBuilder("x IN (0");
            for (int i = 1; i < MAX_DEPTH; i++) {
                chain.append(" OR x = ").append(i);
                filter.append(" or x=").append(i).append(')');
                batchIn.append(", ").append(i);
            }
            batchIn.append(')');
            runOnWorkerStack(() -> assertQuery("SELECT x FROM t WHERE " + chain)
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("filter: " + filter + '\n')
                    .withBatchPlanContaining("Table Scan", "filter: " + batchIn)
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
            for (String sql : new String[]{
                    "SELECT x, sum(x) OVER (PARTITION BY " + chain + ") y FROM t",
                    "SELECT x, sum(x) OVER w y FROM t WINDOW w AS (PARTITION BY " + chain + ")"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining("partition by [((x=1 or x=3) or (x=5 or x=7))]")
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Projection      |       |       1 |
                                |  1 | └─Cached Window |       |       1 |
                                |  2 |   └─Table Scan  | t     |       1 |
                                ------------------------------------------
                                
                                  0 - columns: [x, y]
                                  1 - functions: [sum(x) AS y]
                                      partition by: [x IN (1, 3, 5, 7)]
                                      frame: range between unbounded preceding and current row
                                """)
                        .returns("x\ty\n1\t4.0\n-2\t-2.0\n3\t4.0\n");
            }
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
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Table Scan | t     |       1 |
                            -------------------------------------
                            
                              0 - filter: x IN (1, 3, 5)
                            """)
                    .returns("x\n1\n3\n");
            assertQuery("SELECT x FROM t WHERE x = 1 OR x = 3 OR x = 5 OR x < 0")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("filter: ((x=1 or x=3) or (x=5 or x<0))\n")
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Table Scan | t     |       1 |
                            -------------------------------------
                            
                              0 - filter: x IN (1, 3, 5) OR x < 0
                            """)
                    .returns("x\n1\n-2\n3\n");
            assertRowsOnly("SELECT x FROM t WHERE x > 0 AND x < 5 AND x != 3 AND b", "x\n1\n");
            // five operands nest four deep however they group: the operator that joins the fifth exceeds the limit
            final String sql = "SELECT x FROM t WHERE x = 1 OR x = 3 OR x = 5 OR x < 0 OR x = 7";
            assertExceptionNoLeakCheck(sql, sql.lastIndexOf("OR"), "expression is too deeply nested [max=3]");
            assertRowsOnly("SELECT x FROM t WHERE x = 1 OR x = 3", "x\n1\n3\n");
        });
    }

    @Test
    public void testChainRegroupKeepsValueAndOperandOrder() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringSink expression = new StringSink();
            final StringSink regrouped = new StringSink();
            final StringSink parsed = new StringSink();
            final StringSink regroupedTree = new StringSink();
            final StringSink parsedTree = new StringSink();
            int regroupedCount = 0;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int i = 0; i < 2_000; i++) {
                    final int maxDepth = 4 + rnd.nextInt(8);
                    expression.clear();
                    appendRandomExpression(rnd, expression, 2 + rnd.nextInt(2), maxDepth, randomOperator(rnd));
                    final ExpressionTreeBuilder builder = new ExpressionTreeBuilder(maxDepth);
                    final int regroupedValues;
                    try {
                        compiler.testParseExpression(expression, builder);
                        final ExpressionNode root = builder.poll();
                        regroupedValues = truthTable(root);
                        regrouped.clear();
                        appendLeaves(root, regrouped);
                        regroupedTree.clear();
                        appendTree(root, regroupedTree);
                    } catch (SqlException e) {
                        continue;
                    }
                    final ExpressionTreeBuilder unlimited = new ExpressionTreeBuilder(Integer.MAX_VALUE);
                    compiler.testParseExpression(expression, unlimited);
                    final ExpressionNode root = unlimited.poll();
                    parsed.clear();
                    appendLeaves(root, parsed);
                    Assert.assertEquals(expression.toString(), truthTable(root), regroupedValues);
                    Assert.assertEquals(expression.toString(), parsed.toString(), regrouped.toString());
                    parsedTree.clear();
                    appendTree(root, parsedTree);
                    if (!Chars.equals(parsedTree, regroupedTree)) {
                        regroupedCount++;
                    }
                }
            }
            Assert.assertTrue("regrouped " + regroupedCount, regroupedCount > 100);
        });
    }

    @Test
    public void testChainRegroupMatchesReference() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringSink expression = new StringSink();
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            final StringSink unlimited = new StringSink();
            int regroupedCount = 0;
            int rejectedCount = 0;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int i = 0; i < 3_000; i++) {
                    final int maxDepth = 4 + rnd.nextInt(8);
                    expression.clear();
                    appendRandomExpression(rnd, expression, 2 + rnd.nextInt(2), maxDepth, randomOperator(rnd));
                    parseReference(compiler, expression, maxDepth, expected);
                    parse(compiler, expression, maxDepth, actual);
                    Assert.assertEquals(expression.toString(), expected.toString(), actual.toString());
                    parseReference(compiler, expression, Integer.MAX_VALUE, unlimited);
                    if (Chars.startsWith(actual, "error")) {
                        rejectedCount++;
                    } else if (!Chars.equals(unlimited, actual)) {
                        regroupedCount++;
                    }
                }
            }
            Assert.assertTrue("regrouped " + regroupedCount, regroupedCount > 100);
            Assert.assertTrue("rejected " + rejectedCount, rejectedCount > 100);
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
    public void testConjunctionKeepsFoldedSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                for (boolean isAppended : new boolean[]{true, false}) {
                    final BoundExpression folded = combineColumns(rewriter, 0, 3);
                    final Subquery subquery = new Subquery();
                    folded.addFoldedSubquery(subquery);
                    BoundExpression conjunction = folded;
                    for (int i = 3; i < 10; i++) {
                        conjunction = isAppended
                                ? rewriter.combineConjunction(conjunction, booleanColumn(i), 0)
                                : rewriter.combineConjunction(booleanColumn(i), conjunction, 0);
                    }
                    assertFoldedSubqueries(conjunction, subquery);

                    final BoundExpression first = ((FunctionExpression) conjunction).argumentAt(0);
                    assertFoldedSubqueries(rewriter.removeConjunct(conjunction, first), subquery);
                    assertFoldedSubqueries(rewriter.retainConjuncts(conjunction, conjunct -> conjunct == first), subquery);
                    final BoundExpressionRewriter.ConjunctSplit split = new BoundExpressionRewriter.ConjunctSplit();
                    rewriter.splitConjuncts(conjunction, conjunct -> ((ColumnExpression) conjunct).getColumnId() % 2 == 0, split);
                    assertFoldedSubqueries(split.getMatched(), subquery);
                    assertFoldedSubqueries(split.getRemainder(), subquery);
                }

                // an AND that is an argument of another, as a rewrite can leave it
                final BoundExpression nested = combineColumns(rewriter, 0, 3);
                final Subquery subquery = new Subquery();
                nested.addFoldedSubquery(subquery);
                final ObjList<BoundExpression> arguments = new ObjList<>();
                arguments.add(booleanColumn(3));
                arguments.add(nested);
                final BoundExpression outer = new FunctionExpression().of((FunctionExpression) combineColumns(rewriter, 3, 2), arguments, 0);
                assertFoldedSubqueries(rewriter.removeConjunct(outer, arguments.getQuick(0)), subquery);
                assertFoldedSubqueries(rewriter.removeConjunct(outer, ((FunctionExpression) nested).argumentAt(1)), subquery);
            }
        });
    }

    @Test
    public void testConjunctionStaysFlat() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                // combines neighbours of a list of conjunctions until one is left: the first one grows to the right, the
                // last one to the left, and random ones between them
                for (int run = 0; run < 50; run++) {
                    final int count = 2 + rnd.nextInt(500);
                    final int firstShare = rnd.nextInt(101);
                    final int lastShare = rnd.nextInt(101 - firstShare);
                    final ObjList<BoundExpression> conjunctions = new ObjList<>();
                    for (int i = 0; i < count; i++) {
                        conjunctions.add(booleanColumn(i));
                    }
                    while (conjunctions.size() > 1) {
                        final int size = conjunctions.size();
                        final int share = rnd.nextInt(100);
                        final int at = share < firstShare ? 0 : share < firstShare + lastShare ? size - 2 : rnd.nextInt(size - 1);
                        conjunctions.setQuick(at, rewriter.combineConjunction(conjunctions.getQuick(at), conjunctions.getQuick(at + 1), 0));
                        conjunctions.remove(at + 1);
                    }
                    assertConjuncts(conjunctions.getQuick(0), 0, count);
                }

                // two conjunctions extend one, which does not change, whichever extends it first
                final BoundExpression shared = combineColumns(rewriter, 0, 5);
                final BoundExpression longer = rewriter.combineConjunction(shared, combineColumns(rewriter, 5, 4), 0);
                final BoundExpression shorter = rewriter.combineConjunction(shared, booleanColumn(5), 0);
                final BoundExpression longest = rewriter.combineConjunction(longer, booleanColumn(9), 0);
                assertConjuncts(shared, 0, 5);
                assertConjuncts(longer, 0, 9);
                assertConjuncts(shorter, 0, 6);
                assertConjuncts(longest, 0, 10);
                final FunctionExpression copy = new FunctionExpression().of((FunctionExpression) shared, 7);
                Assert.assertEquals(7, copy.getPosition());
                assertConjuncts(copy, 0, 5);
                Assert.assertSame(shared, rewriter.retainConjuncts(shared, _ -> true));
                Assert.assertNull(rewriter.retainConjuncts(shared, _ -> false));
                assertConjuncts(rewriter.retainConjuncts(longest, conjunct -> ((ColumnExpression) conjunct).getColumnId() > 2), 3, 7);
                Assert.assertEquals(3, ((ColumnExpression) rewriter.retainConjuncts(longest, conjunct -> ((ColumnExpression) conjunct).getColumnId() == 3)).getColumnId());
            }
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
    public void testDeepOperandChainRegrouped() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final int terms = 2_000;
            final String deep = "(" + chain("x", " + ", 980) + ") > 0";
            for (int shape = 0; shape < 5; shape++) {
                final String chain = hostileChain(shape, deep, terms);
                runOnWorkerStack(() -> {
                    assertRowsOnly("SELECT x FROM t WHERE " + chain, "x\n1\n3\n");
                    assertRowsOnly(
                            "SELECT x, sum(x) OVER (PARTITION BY " + chain + ") y FROM t",
                            "x\ty\n1\t4.0\n-2\t-2.0\n3\t4.0\n"
                    );
                });
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    parseReference(compiler, chain, MAX_DEPTH, expected);
                    Assert.assertTrue(parse(compiler, chain, MAX_DEPTH, actual) > 0);
                }
                Assert.assertFalse(Chars.startsWith(actual, "error"));
                Assert.assertEquals(expected.toString(), actual.toString());
            }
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
                        // BoundExpressionRewriter declines expanding substitutions above MAX_SUBSTITUTED_NODES (1024),
                        // keeping Filter above Projection/VirtualRecord on both LEGACY and BATCH
                        .withPlan("""
                                SelectedRecord
                                    Filter filter: %d<hour(ts2)%s
                                        VirtualRecord
                                          functions: [x,dateadd('h',1,ts)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                """.formatted(pushedTerms + 1, "+x".repeat(pushedTerms)))
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Projection       |       |       1 |
                                |* 1 | └─Filter         |       |       1 |
                                |  2 |   └─Projection   |       |       1 |
                                |  3 |     └─Table Scan | t     |       1 |
                                -------------------------------------------
                                
                                  0 - columns: [x]
                                  1 - filter: hour(ts2)%s > %d
                                  2 - columns: [x, dateadd('h', 1, ts) AS ts2]
                                """.formatted(" + x".repeat(pushedTerms), pushedTerms + 1))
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
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Projection       |       |       1 |
                                |* 1 | └─Filter         |       |       1 |
                                |  2 |   └─Projection   |       |       1 |
                                |  3 |     └─Table Scan | t     |       1 |
                                -------------------------------------------
                                
                                  0 - columns: [x]
                                  1 - filter: hour(ts2)%s > %d
                                  2 - columns: [x, dateadd('h', 1, ts) AS ts2]
                                """.formatted(" + x".repeat(keptTerms), keptTerms + 1))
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
                // BoundExpressionRewriter declines expanding substitutions above MAX_SUBSTITUTED_NODES (1024)
                // (projected has 1,201 AST nodes), so neither depth fuses Hash Join with Group By.
                final int atLimit = MAX_DEPTH - projectedDepth;
                assertQuery("SELECT g, sum(u" + " + 1".repeat(atLimit - 1) + ") s FROM (SELECT p.g, " + projected + " u FROM p JOIN q ON p.k = q.k) GROUP BY g ORDER BY g")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining("GroupBy", "Hash Join Light")
                        .withPlanNotContaining("Hash Join Group By")
                        .withBatchPlanContaining("Group By", "Projection", "Hash Join", "condition: p.k = q.k")
                        .returns("g\ts\n10\t" + (601 * (5 + 6) + 2 * (atLimit - 1)) + "\n20\t" + (601 * 7 + atLimit - 1) + "\n");
                final int pastLimit = atLimit + 1;
                assertQuery("SELECT g, sum(u" + " + 1".repeat(pastLimit - 1) + ") s FROM (SELECT p.g, " + projected + " u FROM p JOIN q ON p.k = q.k) GROUP BY g ORDER BY g")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining("GroupBy", "Hash Join Light")
                        .withPlanNotContaining("Hash Join Group By")
                        .withBatchPlanContaining("Group By", "Projection", "Hash Join", "condition: p.k = q.k")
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
                        .withBatchPlanContaining("Projection", "x + x + x")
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
    public void testLongConjunctionErrors() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTables();
            final String[] queries = {
                    "SELECT a.k FROM a ASOF JOIN b ON a.k = b.k AND #", "unsupported ASOF join expression [expr='#']",
                    "SELECT a.k FROM a LT JOIN b ON a.k = b.k AND #", "unsupported LT join expression [expr='#']",
                    "SELECT a.k FROM a SPLICE JOIN b ON a.k = b.k AND #", "unsupported SPLICE join expression [expr='#']",
            };
            TestUtils.runOnStack(CONJUNCTION_STACK_SIZE, () -> {
                for (int i = 0; i < queries.length; i += 2) {
                    for (int count : new int[]{1, 2, 10, MAX_PREDICATE_CHAIN, MAX_PREDICATE_CHAIN + 1, LONG_CONJUNCTION}) {
                        final String chain = exclusions("a.x", 1_001, count);
                        final String sql = queries[i].replace("#", chain);
                        // the error points at the operator of the last conjunct
                        assertExceptionNoLeakCheck(sql, sql.lastIndexOf("!="), queries[i + 1].replace("#", chain.replace("AND", "and")));
                        // only an OR needs its parentheses
                        final String groups = "(a.x = 1 OR a.x = 2) AND starts_with(a.s, 'x') AND " + chain + " AND (a.x = 3 OR a.x = 4)";
                        final String groupsSql = queries[i].replace("#", groups);
                        assertExceptionNoLeakCheck(groupsSql, groupsSql.lastIndexOf("OR"),
                                queries[i + 1].replace("#", groups.replace("AND", "and").replace("OR", "or")));
                    }
                    final String or = "a.x = 1 OR a.x = 2";
                    final String orSql = queries[i].replace("#", '(' + or + ')');
                    assertExceptionNoLeakCheck(orSql, orSql.lastIndexOf("OR"), queries[i + 1].replace("#", or.replace("OR", "or")));
                }
                final String[] sources = {
                        "a", "a JOIN b ON a.k = b.k", "a LEFT JOIN b ON a.k = b.k", "a RIGHT JOIN b ON a.k = b.k", "a FULL JOIN b ON a.k = b.k",
                        "a CROSS JOIN b", "a ASOF JOIN b ON a.k = b.k", "a LT JOIN b ON a.k = b.k", "a SPLICE JOIN b ON a.k = b.k"
                };
                for (String source : sources) {
                    for (int count : new int[]{2, LONG_CONJUNCTION}) {
                        final String sql = "SELECT a.k FROM " + source + " WHERE " + exclusions("a.x", 1_001, count) + " AND a.x";
                        assertExceptionNoLeakCheck(sql, sql.lastIndexOf("a.x"), "expression type mismatch, expected: BOOLEAN, actual: LONG");
                    }
                }
            });
        });
    }

    @Test
    public void testLongConjunctions() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTables();
            // a.x is 1 to 8, and b matches each row of a, so the filter keeps 1, 3, 4, 6 and 8
            final String[] queries = {
                    "SELECT a.k FROM a WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a JOIN b ON a.k = b.k AND # ORDER BY k",
                    "SELECT a.k, b.y FROM a LEFT JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a LEFT JOIN b ON a.k = b.k AND # ORDER BY k",
                    "SELECT a.k, b.y FROM a RIGHT JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a RIGHT JOIN b ON a.k = b.k AND # ORDER BY y",
                    "SELECT a.k, b.y FROM a FULL JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a ASOF JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a LT JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a SPLICE JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM a CROSS JOIN b WHERE # ORDER BY k, y",
                    "SELECT a.k, b.y, c.y cy FROM a JOIN b ON a.k = b.k RIGHT JOIN b c ON a.k = c.k WHERE # ORDER BY k",
                    "SELECT a.k, sum(b.y) FROM a WINDOW JOIN b ON (a.k = b.k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING WHERE # ORDER BY k",
                    "SELECT h.offset / 1_000_000 o, sum(b.y) FROM a HORIZON JOIN b ON (a.k = b.k) RANGE FROM 0s TO 2s STEP 1s AS h WHERE # ORDER BY o",
                    "SELECT a.k FROM (SELECT k, x FROM a WHERE k != 4) a WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM (SELECT k, x FROM a WHERE k != 4) a RIGHT JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, b.y FROM (SELECT DISTINCT k, x FROM a) a JOIN b ON a.k = b.k WHERE # ORDER BY k",
                    "SELECT a.k, a.x FROM (SELECT k, x FROM a UNION ALL SELECT k, y FROM b) a WHERE # ORDER BY k",
                    "SELECT b.k, l.x FROM b JOIN LATERAL (SELECT a.x FROM a WHERE a.k = b.k AND #) l ORDER BY k",
                    "SELECT b.k, l.c FROM b CROSS JOIN LATERAL (SELECT count(*) c FROM a WHERE a.k = b.k AND #) l ORDER BY k",
                    "SELECT b.k FROM b WHERE b.s IN (SELECT a.s FROM a JOIN b ON a.k = b.k WHERE #) ORDER BY k",
                    "SELECT count() FROM a JOIN b ON a.k = b.k WHERE NOT (#)",
            };
            final String[] slaveQueries = {
                    "SELECT a.k, b.x FROM a LEFT JOIN b2 b ON a.k = b.k AND # ORDER BY k",
                    "SELECT a.k, sum(b.x) FROM a WINDOW JOIN b2 b ON (a.k = b.k AND #) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING ORDER BY k",
                    "SELECT h.offset / 1_000_000 o, sum(b.x) FROM a HORIZON JOIN b2 b ON (a.k = b.k AND #) RANGE FROM 0s TO 2s STEP 1s AS h ORDER BY o",
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    TestUtils.runOnStack(CONJUNCTION_STACK_SIZE, () -> {
                        assertRowsOnly("SELECT a.k FROM a JOIN b ON a.k = b.k WHERE " + longExclusions("a.x") + " ORDER BY k", "k\n1\n3\n4\n6\n8\n");
                        for (String query : queries) {
                            assertLongConjunction(query, "a.x");
                        }
                        for (String query : slaveQueries) {
                            assertLongConjunction(query, "b.x");
                        }
                    });
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }

            TestUtils.runOnStack(CONJUNCTION_STACK_SIZE, () -> {
                // conjuncts that read both sides
                final StringBuilder bothSides = new StringBuilder("a.x != b.y + 1");
                for (int i = 1; i < LONG_CONJUNCTION; i++) {
                    bothSides.append(" AND a.x > b.y - ").append(i);
                }
                bothSides.append(" AND a.x + b.y != 6");
                for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "ASOF JOIN"}) {
                    assertRowsOnly("SELECT a.k FROM a " + join + " b ON a.k = b.k WHERE " + bothSides + " ORDER BY k", "k\n1\n2\n4\n5\n6\n7\n8\n");
                }

                execute("UPDATE a SET k = -a.k FROM b WHERE a.k = b.k AND " + longExclusions("a.x"));
                assertRowsOnly("SELECT k FROM a", "k\n-1\n2\n-3\n-4\n5\n-6\n7\n-8\n");
            });
        });
    }

    @Test
    public void testLongConjunctionPlan() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTables();
            for (int count : new int[]{2, 4, 5, 6, 7, 16, 17, 200}) {
                final String filter = "filter: (" + exclusions("k", 1, count).replace("AND", "and").replace(" != ", "!=") + ")\n";
                final StringBuilder batchNotIn = new StringBuilder("k NOT IN (1");
                for (int i = 2; i <= count; i++) {
                    batchNotIn.append(", ").append(i);
                }
                batchNotIn.append(')');
                assertQuery("SELECT k FROM a WHERE " + exclusions("k", 1, count))
                        .noLeakCheck()
                        .withBatchPlanContaining("Table Scan", "filter: " + batchNotIn + '\n')
                        .assertsPlanContaining(filter);
                assertQuery("SELECT k FROM a WHERE k != 1 AND (" + exclusions("k", 2, count - 1) + ")")
                        .noLeakCheck()
                        .withBatchPlanContaining("Table Scan", "filter: " + batchNotIn + '\n')
                        .assertsPlanContaining(filter);
                // the AND of a disjunct prints as one list too
                assertQuery("SELECT k FROM a WHERE x = 9 OR k != 1 AND (" + exclusions("k", 2, count - 1) + ")")
                        .noLeakCheck()
                        .withBatchPlanContaining("Table Scan", "filter: x = 9 OR " + batchNotIn + '\n')
                        .assertsPlanContaining("filter: (x=9 or " + filter.substring("filter: ".length(), filter.length() - 1) + ")\n");
            }
        });
    }

    @Test
    public void testLongConjunctionOverSetBranches() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTables();
            // The branch over b keeps the filter above the rows it selects. The filter rejects the second row of a and the
            // fifth of b.
            final String filter = exclusions("ts", 1_001, LONG_CONJUNCTION) + " AND ts != 2_000_000 AND ts != 4_999_999";
            for (String branch : new String[]{
                    "SELECT k, ts FROM b LIMIT 8",
                    "SELECT k, ts FROM b LATEST ON ts PARTITION BY s",
                    "SELECT row_number() OVER () k, ts FROM b",
                    "SELECT k, ts FROM b",
            }) {
                TestUtils.runOnStack(CONJUNCTION_STACK_SIZE, () -> assertRowsOnly(
                        "SELECT k FROM (SELECT k, ts FROM a UNION ALL (" + branch + ")) WHERE " + filter + " ORDER BY k",
                        "k\n1\n1\n2\n3\n3\n4\n4\n5\n6\n6\n7\n7\n8\n8\n"
                ));
            }
        });
    }

    @Test
    public void testLongMixedConjunctions() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTables();
            // a conjunct or a disjunct for each value from 1001, which no row holds, around ones that reject the rows 2
            // and 5
            final StringBuilder orsInAnd = new StringBuilder("(a.x != 2 OR a.k < 0)");
            final StringBuilder andsInOr = new StringBuilder("(a.x > 2 AND a.k != 5) OR a.x = 1");
            final StringBuilder notOr = new StringBuilder("NOT (a.x = 2");
            final StringBuilder longOrs = new StringBuilder("(a.x != 2 OR a.x = 1001");
            for (int i = 0; i < LONG_CONJUNCTION; i++) {
                final int value = 1_001 + i;
                orsInAnd.append(" AND (a.x != ").append(value).append(" OR a.k < 0)");
                andsInOr.append(" OR (a.x = ").append(value).append(" AND a.k > 0)");
                notOr.append(" OR a.x = ").append(value);
                longOrs.append(" OR a.x = ").append(value);
            }
            orsInAnd.append(" AND (a.x != 5 OR a.k < 0)");
            notOr.append(" OR a.x = 5)");
            longOrs.append(") AND (a.x != 5 OR a.k < 0) AND ").append(exclusions("a.x", 1_001, LONG_CONJUNCTION));
            final String expected = "k\n1\n3\n4\n6\n7\n8\n";
            TestUtils.runOnStack(CONJUNCTION_STACK_SIZE, () -> {
                for (CharSequence filter : new CharSequence[]{orsInAnd, andsInOr, notOr, longOrs}) {
                    assertRowsOnly("SELECT a.k FROM a WHERE " + filter + " ORDER BY k", expected);
                    assertRowsOnly("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k WHERE " + filter + " ORDER BY k", expected);
                    assertRowsOnly("SELECT a.k FROM a RIGHT JOIN b ON a.k = b.k WHERE " + filter + " ORDER BY k", expected);
                }
            });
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
    public void testRegroupVisitsGrowNearLinearly() throws Exception {
        assertMemoryLeak(() -> {
            final int maxDepth = 64;
            final String deep = "NOT ".repeat(40) + 'b';
            for (int shape = 0; shape < 5; shape++) {
                for (int terms : new int[]{2_000, 16_000}) {
                    final long visits = regroupVisits(maxDepth, hostileChain(shape, deep, terms));
                    final long bound = 4L * terms * (32 - Integer.numberOfLeadingZeros(terms));
                    Assert.assertTrue("shape " + shape + ", terms " + terms + ": " + visits, visits <= bound);
                }
            }
        });
    }

    @Test
    public void testRegroupedTreeShapes() throws Exception {
        assertMemoryLeak(() -> {
            final String[] cases = {
                    "3", "b0 OR b1 OR b2 OR b3", "(((b0@0 or@3 b1@6) or@9 b2@12) or@15 b3@18)",
                    "3", "b0 OR b1 OR b2 OR b3 OR b4", "(((b0@0 or@3 b1@6) or@9 (b2@12 or@15 b3@18)) or@21 b4@24)",
                    "3", "b0 OR b1 OR b2 OR b3 OR b4 OR b5 OR b6",
                    "(((b0@0 or@3 b1@6) or@9 (b2@12 or@15 b3@18)) or@21 ((b4@24 or@27 b5@30) or@33 b6@36))",
                    "3", "b0 OR (b1 OR (b2 OR (b3 OR b4)))",
                    "(((b0@0 or@3 b1@7) or@10 (b2@14 or@17 b3@21)) or@24 b4@27)",
                    "4", "NOT NOT b0 OR b1 OR b2 OR b3", "((not@0(not@4(b0@8)) or@11 b1@14) or@17 (b2@20 or@23 b3@26))",
                    "4", "NOT NOT b0 OR b1 OR b2 OR b3 OR b4", "error at 29: expression is too deeply nested [max=4]",
                    "4", "b0 OR b1 OR b2 OR NOT NOT b3 OR b4",
                    "((((b0@0 or@3 b1@6) or@9 b2@12) or@15 not@18(not@22(b3@26))) or@29 b4@32)",
                    "4", "b0 OR b1 OR b2 OR NOT NOT b3 OR b4 OR b5",
                    "error at 29: expression is too deeply nested [max=4]",
                    "3", "b0 AND b1 OR b2 OR b3 OR b4 AND NOT b5",
                    "error at 16: expression is too deeply nested [max=3]",
                    "4", "b0 AND b1 OR b2 OR b3 OR b4 AND NOT b5 OR b6",
                    "error at 39: expression is too deeply nested [max=4]",
                    "6", "b0 OR b1 OR b2 OR b3 OR b0 OR b1 OR b2 OR b3 OR b0 OR b1 OR b2 OR b3"
                    + " OR ((b0 AND b1) OR b2 OR b3 OR b0 OR b1 OR b2 OR b3)",
                    "(((((b0@0 or@3 b1@6) or@9 (b2@12 or@15 b3@18))"
                            + " or@21 ((b0@24 or@27 b1@30) or@33 (b2@36 or@39 b3@42)))"
                            + " or@45 ((b0@48 or@51 b1@54) or@57 (b2@60 or@63 b3@66)))"
                            + " or@69 ((((b0@74 and@77 b1@81) or@85 b2@88) or@91 (b3@94 or@97 b0@100))"
                            + " or@103 ((b1@106 or@109 b2@112) or@115 b3@118)))",
            };
            final StringSink actual = new StringSink();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int i = 0; i < cases.length; i += 3) {
                    parse(compiler, cases[i + 1], Integer.parseInt(cases[i]), actual);
                    Assert.assertEquals(cases[i + 1], cases[i + 2], actual.toString());
                }
            }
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

    @Test
    public void testWindowInWindowSpecPastConfiguredLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // the compiler predates the change of the limit, which its parser reads statement by statement
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2);
                assertQuery("SELECT x, sum(x) OVER "
                        + "(PARTITION BY x + row_number() OVER (PARTITION BY x + 1 + 1 + 1)) FROM t")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(82, "expression is too deeply nested [max=2]");
                assertQuery("SELECT x, sum(x) OVER (ORDER BY ts ROWS BETWEEN "
                        + "1 + row_number() OVER (ORDER BY x + 1 + 1 + 1) PRECEDING AND CURRENT ROW) FROM t")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(90, "expression is too deeply nested [max=2]");
                assertQuery("SELECT x, sum(x) OVER "
                        + "(PARTITION BY x + row_number() OVER (PARTITION BY x + 1 + 1)) FROM t")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(38, "window function is not allowed in PARTITION BY clause");
            }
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
     * Asserts that one AND holds the {@code count} columns from {@code firstId}, in order.
     */
    private static void assertConjuncts(BoundExpression conjunction, int firstId, int count) {
        final FunctionExpression and = (FunctionExpression) conjunction;
        Assert.assertTrue(and.isAnd());
        Assert.assertEquals(count, and.getArgumentCount());
        Assert.assertEquals(count, and.getArguments().size());
        Assert.assertEquals(count, and.getArgumentPositions().size());
        for (int i = 0; i < count; i++) {
            Assert.assertEquals(firstId + i, ((ColumnExpression) and.argumentAt(i)).getColumnId());
            Assert.assertSame(and.argumentAt(i), and.getArguments().getQuick(i));
            Assert.assertEquals(and.argumentAt(i).getPosition(), and.getArgumentPosition(i));
        }
    }

    /**
     * Asserts that the expression records the sub-query folded into it, once and in no other part of it.
     */
    private static void assertFoldedSubqueries(BoundExpression expression, Subquery subquery) {
        final ObjList<Subquery> subqueries = new ObjList<>();
        expression.walk(part -> {
            if (part.hasFoldedSubqueries()) {
                subqueries.addAll(part.getFoldedSubqueries());
            }
            return TreeWalk.CONTINUE;
        });
        Assert.assertEquals(1, subqueries.size());
        Assert.assertSame(subquery, subqueries.getQuick(0));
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

    /**
     * Appends the leaves of the tree in the order its evaluation reads them, each with its position.
     */
    private static void appendLeaves(ExpressionNode node, StringSink sink) {
        if (node.paramCount == 0) {
            sink.put(node.token).put('@').put(node.position).put(' ');
        } else {
            if (node.lhs != null) {
                appendLeaves(node.lhs, sink);
            }
            appendLeaves(node.rhs, sink);
        }
    }

    /**
     * Appends a random boolean expression over b0 to b3: chains of one or both of AND and OR, right-nested chains,
     * parenthesized groups and negations, over operands that are mostly leaves. A nested chain mostly takes the
     * operator of the chain around it, so the two join into one chain. A leaf sometimes nests under a few NOT
     * operators, or under {@code maxNot} - 3 to - 1 of them, and rarely under {@code maxNot} + 1.
     */
    private static void appendRandomExpression(Rnd rnd, StringSink sink, int budget, int maxNot, String outerOperator) {
        switch (budget > 0 ? rnd.nextInt(10) : 9) {
            case 0, 1, 2, 3 -> {
                final int terms = 2 + rnd.nextInt(budget > 1 ? 24 : 8);
                final String operator = rnd.nextInt(4) == 0 ? randomOperator(rnd) : outerOperator;
                final boolean isMixed = rnd.nextInt(5) == 0;
                for (int i = 0; i < terms; i++) {
                    if (i > 0) {
                        sink.put(isMixed ? randomOperator(rnd) : operator);
                    }
                    appendRandomOperand(rnd, sink, budget - 1, maxNot, operator);
                }
            }
            case 4, 5 -> {
                final int terms = 2 + rnd.nextInt(12);
                final String operator = rnd.nextInt(4) == 0 ? randomOperator(rnd) : outerOperator;
                for (int i = 1; i < terms; i++) {
                    appendRandomOperand(rnd, sink, budget - 1, maxNot, operator);
                    sink.put(operator).put('(');
                }
                appendRandomOperand(rnd, sink, budget - 1, maxNot, operator);
                sink.put(")".repeat(terms - 1));
            }
            case 6 -> {
                sink.put("NOT (");
                appendRandomExpression(rnd, sink, budget - 1, maxNot, randomOperator(rnd));
                sink.put(')');
            }
            case 7 -> {
                sink.put('(');
                appendRandomExpression(rnd, sink, budget - 1, maxNot, outerOperator);
                sink.put(')');
            }
            default -> {
                final int kind = rnd.nextInt(1_000);
                if (kind == 0) {
                    sink.put("NOT ".repeat(maxNot + 1));
                } else if (kind < 5) {
                    sink.put("NOT ".repeat(maxNot - 1));
                } else if (kind < 15) {
                    sink.put("NOT ".repeat(Math.max(0, maxNot - 2 - rnd.nextInt(2))));
                } else if (kind < 100) {
                    sink.put("NOT ".repeat(1 + rnd.nextInt(2)));
                }
                sink.put('b').put(rnd.nextInt(4));
            }
        }
    }

    private static void appendRandomOperand(Rnd rnd, StringSink sink, int budget, int maxNot, String operator) {
        final int kind = rnd.nextInt(10);
        if (kind < 6) {
            appendRandomExpression(rnd, sink, 0, maxNot, operator);
        } else if (kind < 8) {
            sink.put('(');
            appendRandomExpression(rnd, sink, budget, maxNot, operator);
            sink.put(')');
        } else {
            appendRandomExpression(rnd, sink, budget, maxNot, operator);
        }
    }

    /**
     * Appends the tree with the position of each node, and the operands of each operator in parentheses.
     */
    private static void appendTree(ExpressionNode node, StringSink sink) {
        switch (node.paramCount) {
            case 0 -> sink.put(node.token).put('@').put(node.position);
            case 1 -> {
                sink.put(node.token).put('@').put(node.position).put('(');
                appendTree(node.rhs, sink);
                sink.put(')');
            }
            default -> {
                sink.put('(');
                appendTree(node.lhs, sink);
                sink.put(' ').put(node.token).put('@').put(node.position).put(' ');
                appendTree(node.rhs, sink);
                sink.put(')');
            }
        }
    }

    private static ColumnExpression booleanColumn(int columnId) {
        return new ColumnExpression().of(columnId, ColumnType.BOOLEAN, 10 * columnId, true, false);
    }

    private static String chain(String operand, String operator, int operandCount) {
        final StringBuilder sb = new StringBuilder(operand);
        for (int i = 1; i < operandCount; i++) {
            sb.append(operator).append(operand);
        }
        return sb.toString();
    }

    /**
     * Combines {@code count} columns from {@code lo}, one at a time.
     */
    private static BoundExpression combineColumns(BoundExpressionRewriter rewriter, int lo, int count) throws SqlException {
        BoundExpression conjunction = null;
        for (int i = lo; i < lo + count; i++) {
            conjunction = rewriter.combineConjunction(conjunction, booleanColumn(i), 0);
        }
        return conjunction;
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

    /**
     * Two tables with a row for each key from 1 to 8, which every other column but the time repeats, and a third that
     * names the value of the second x.
     */
    private static void createKeyedTables() throws Exception {
        execute("CREATE TABLE a AS (SELECT x::INT k, x, x::STRING::SYMBOL s, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b AS (SELECT k, x y, s, (ts::LONG - 1)::TIMESTAMP ts FROM a) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b2 AS (SELECT k, y x, ts FROM b) TIMESTAMP(ts) PARTITION BY DAY");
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

    private static boolean evaluate(ExpressionNode node, int assignment) {
        return switch (node.paramCount) {
            case 0 -> (assignment & (1 << (node.token.charAt(1) - '0'))) != 0;
            case 1 -> !evaluate(node.rhs, assignment);
            default -> SqlKeywords.isAndKeyword(node.token)
                    ? evaluate(node.lhs, assignment) && evaluate(node.rhs, assignment)
                    : evaluate(node.lhs, assignment) || evaluate(node.rhs, assignment);
        };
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

    /**
     * Conjuncts the column to none of {@code count} values from {@code lo}.
     */
    private static String exclusions(String column, int lo, int count) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.append(i > 0 ? " AND " : "").append(column).append(" != ").append(lo + i);
        }
        return sb.toString();
    }

    /**
     * A chain of {@code terms} ORs over the operand {@code deep} and b: left-deep after a deep first operand (shape 0),
     * right-nested around a deep last operand (shape 1), right-nested over AND conjunctions (shape 2), left-deep around
     * a deep operand in the middle (shape 3), or left-deep after a deep first operand over groups that each start with
     * an AND conjunction (shape 4).
     */
    private static String hostileChain(int shape, String deep, int terms) {
        return switch (shape) {
            case 0 -> deep + " OR b".repeat(terms);
            case 1 -> "b OR (".repeat(terms) + deep + ")".repeat(terms);
            case 2 -> "(b AND b) OR (".repeat(terms) + deep + ")".repeat(terms);
            case 3 -> "b OR ".repeat(terms / 2) + deep + " OR b".repeat(terms - terms / 2);
            default -> deep + " OR ((b AND b) OR b)".repeat(terms / 2);
        };
    }

    /**
     * {@link #LONG_CONJUNCTION} conjuncts, of which the first, the one in the middle and the last reject the values 2,
     * 5 and 7 and the others no value of the column.
     */
    private static String longExclusions(String column) {
        final int half = LONG_CONJUNCTION / 2;
        return column + " != 2 AND " + exclusions(column, 1_001, half) + " AND " + column + " != 5 AND "
                + exclusions(column, 1_001 + half, half) + " AND " + column + " != 7";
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

    /**
     * Parses the expression with a tree builder of the depth limit, appends the tree it builds, or the error it raises,
     * to {@code sink}, and returns the visits of its regrouping.
     */
    private static long parse(SqlCompiler compiler, CharSequence expression, int maxDepth, StringSink sink) {
        final ExpressionTreeBuilder builder = new ExpressionTreeBuilder(maxDepth);
        sink.clear();
        try {
            compiler.testParseExpression(expression, builder);
            appendTree(builder.poll(), sink);
        } catch (SqlException e) {
            sink.put("error at ").put(e.getPosition()).put(": ").put(e.getFlyweightMessage());
        }
        return builder.getRegroupVisitCount();
    }

    private static void parseReference(SqlCompiler compiler, CharSequence expression, int maxDepth, StringSink sink) {
        final ReferenceTreeBuilder builder = new ReferenceTreeBuilder(maxDepth);
        sink.clear();
        try {
            compiler.testParseExpression(expression, builder);
            appendTree(builder.poll(), sink);
        } catch (SqlException e) {
            sink.put("error at ").put(e.getPosition()).put(": ").put(e.getFlyweightMessage());
        }
    }

    private static String randomOperator(Rnd rnd) {
        return switch (rnd.nextInt(4)) {
            case 0 -> " OR ";
            case 1 -> " or ";
            case 2 -> " AND ";
            default -> " and ";
        };
    }

    private static long regroupVisits(int maxDepth, String expression) throws SqlException {
        final ExpressionTreeBuilder builder = new ExpressionTreeBuilder(maxDepth);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.testParseExpression(expression, builder);
            Assert.assertNotNull(builder.poll());
        }
        return builder.getRegroupVisitCount();
    }

    private static void runOnWorkerStack(TestUtils.LeakProneCode code) throws Exception {
        TestUtils.runOnStack(WORKER_STACK_SIZE, code);
    }

    /**
     * The values of the expression over b0 to b3 for each of their 16 assignments, one bit per assignment.
     */
    private static int truthTable(ExpressionNode root) {
        int values = 0;
        for (int assignment = 0; assignment < 16; assignment++) {
            if (evaluate(root, assignment)) {
                values |= 1 << assignment;
            }
        }
        return values;
    }

    /**
     * Asserts that the query, whose filter # stands for, returns the same rows, at least one, for
     * {@link #longExclusions} as for the three conjuncts of it that reject a value.
     */
    private void assertLongConjunction(String query, String column) throws Exception {
        final StringSink expected = new StringSink();
        printSql(query.replace("#", column + " != 2 AND " + column + " != 5 AND " + column + " != 7"), expected);
        Assert.assertTrue(query, Chars.indexOf(expected, '\n') < expected.length() - 1);
        try {
            assertRowsOnly(query.replace("#", longExclusions(column)), expected.toString());
        } catch (Throwable th) {
            throw new AssertionError(query + ": " + th, th);
        }
    }

    /**
     * Builds expression trees the way ExpressionTreeBuilder regrouped a chain of AND or OR operators before it kept
     * the operands of its chains: at each regroup it collects the operands of the whole chain again, measures the
     * depth of each, and pairs adjacent subtrees level by level, rejecting the first pairing past the limit. The
     * tests hold the incremental regrouping to the trees and errors of this reference.
     */
    private static final class ReferenceTreeBuilder implements ExpressionParserListener {
        private final IntList depths = new IntList();
        private final int maxDepth;
        private final ObjList<ExpressionNode> nodes = new ObjList<>();

        ReferenceTreeBuilder(int maxDepth) {
            this.maxDepth = maxDepth;
        }

        @Override
        public void onNode(ExpressionNode node) throws SqlException {
            int operandDepth = -1;
            switch (node.paramCount) {
                case 0 -> {
                }
                case 1 -> {
                    operandDepth = popDepth();
                    node.rhs = popNode();
                }
                case 2 -> {
                    operandDepth = Math.max(popDepth(), popDepth());
                    node.rhs = popNode();
                    node.lhs = popNode();
                }
                default -> {
                    for (int i = 0; i < node.paramCount; i++) {
                        operandDepth = Math.max(operandDepth, popDepth());
                        node.args.add(popNode());
                    }
                }
            }
            if (operandDepth >= maxDepth && node.type == ExpressionNode.OPERATION && node.paramCount == 2
                    && (SqlKeywords.isAndKeyword(node.token) || SqlKeywords.isOrKeyword(node.token))) {
                regroup(node);
            } else {
                nodes.add(node);
                depths.add(depthOf(node, operandDepth));
            }
        }

        ExpressionNode poll() {
            popDepth();
            return popNode();
        }

        private static void flatten(
                ExpressionNode node,
                ExpressionNode root,
                ObjList<ExpressionNode> operands,
                ObjList<ExpressionNode> operators
        ) {
            if (node.type == ExpressionNode.OPERATION && node.paramCount == 2
                    && Chars.equalsIgnoreCase(node.token, root.token)) {
                flatten(node.lhs, root, operands, operators);
                operators.add(node);
                flatten(node.rhs, root, operands, operators);
            } else {
                operands.add(node);
            }
        }

        private int checkDepth(int position, int operandDepth) throws SqlException {
            if (operandDepth + 1 > maxDepth) {
                throw SqlException.$(position, "expression is too deeply nested [max=").put(maxDepth).put(']');
            }
            return operandDepth + 1;
        }

        private int depthOf(ExpressionNode node, int operandDepth) throws SqlException {
            final boolean isDeclaration = node.type == ExpressionNode.OPERATION && Chars.equals(node.token, ":=");
            return isDeclaration ? operandDepth : checkDepth(node.position, operandDepth);
        }

        private int depthOfTree(ExpressionNode node) throws SqlException {
            int operandDepth = -1;
            if (node.rhs != null) {
                operandDepth = depthOfTree(node.rhs);
            }
            if (node.paramCount < 3) {
                if (node.lhs != null) {
                    operandDepth = Math.max(operandDepth, depthOfTree(node.lhs));
                }
            } else {
                for (int i = 0; i < node.paramCount; i++) {
                    operandDepth = Math.max(operandDepth, depthOfTree(node.args.getQuick(i)));
                }
            }
            return depthOf(node, operandDepth);
        }

        private int popDepth() {
            final int depth = depths.getLast();
            depths.setPos(depths.size() - 1);
            return depth;
        }

        private ExpressionNode popNode() {
            final ExpressionNode node = nodes.getLast();
            nodes.setPos(nodes.size() - 1);
            return node;
        }

        private void regroup(ExpressionNode root) throws SqlException {
            final ObjList<ExpressionNode> operands = new ObjList<>();
            final ObjList<ExpressionNode> operators = new ObjList<>();
            flatten(root, root, operands, operators);
            final IntList operandDepths = new IntList();
            final IntList ends = new IntList();
            for (int i = 0, n = operands.size(); i < n; i++) {
                operandDepths.add(depthOfTree(operands.getQuick(i)));
                ends.add(i);
            }
            int count = operands.size();
            while (count > 1) {
                int paired = 0;
                for (int i = 0; i < count; i += 2, paired++) {
                    if (i + 1 < count) {
                        final ExpressionNode operator = operators.getQuick(ends.getQuick(i));
                        operator.lhs = operands.getQuick(i);
                        operator.rhs = operands.getQuick(i + 1);
                        operands.setQuick(paired, operator);
                        final int pairDepth = Math.max(operandDepths.getQuick(i), operandDepths.getQuick(i + 1));
                        operandDepths.setQuick(paired, checkDepth(operator.position, pairDepth));
                        ends.setQuick(paired, ends.getQuick(i + 1));
                    } else {
                        operands.setQuick(paired, operands.getQuick(i));
                        operandDepths.setQuick(paired, operandDepths.getQuick(i));
                        ends.setQuick(paired, ends.getQuick(i));
                    }
                }
                count = paired;
            }
            nodes.add(operands.getQuick(0));
            depths.add(operandDepths.getQuick(0));
        }
    }
}
