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

package io.questdb.test.griffin.engine.join;

import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that {@code SqlOptimiser} stability and null-rejection probes walk each WHERE AST once in
 * O(AST) time, avoid redundant function parses on non-rejecting comparisons and multi-pass implied-key
 * joins, preserve cheap-vs-expensive null-rejector preference, and safely shrink/reuse scratch state
 * across pooled compiles.
 */
public class RightJoinNullRejectionCompileTest extends AbstractCairoTest {

    @Test
    public void testAsofJoinNullRejectionStopsAfterFirstRejector() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final StringBuilder sql = new StringBuilder(
                    "SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE "
            );
            for (int i = 1; i <= 20; i++) {
                if (i > 1) {
                    sql.append(" AND ");
                }
                sql.append("b.k = ").append(i);
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long checksBefore = compiler.getNullRejectionChecksForTesting();
                final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
                // The first conjunct rejects the NULL row of b; remaining conjuncts skip re-checking b.
                Assert.assertEquals(1, compiler.getNullRejectionChecksForTesting() - checksBefore);
                Assert.assertEquals(1, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);

                // A bare-column > conjunct already marks b rejected without any function parse.
                final String bareFirst = "SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k > 0 AND b.k = 1 AND b.k = 2";
                final long checksBefore2 = compiler.getNullRejectionChecksForTesting();
                final long parsesBefore2 = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(bareFirst, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(0, compiler.getNullRejectionChecksForTesting() - checksBefore2);
                Assert.assertEquals(0, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore2);
            }
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = 10 AND b.k = 10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // ASOF join exercises collectNullProbeColumns() (requireStable=false) with foldable constants,
            // non-effectively-constant functions, bind variables, and compound constant expressions.
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = 10 + 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = $1 AND (b.k + 1) > $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = length('1234567890')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testBindVariableAndRuntimeConstantFallbackToOperandProbe() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // Non-rejecting > with a bind variable: bare $1 skips parseFunction() and falls back to
            // hasNullOnNullRowOperand(), which parses only the lhs once (no double parse).
            final String nonRejectBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.x, 1000) > $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(nonRejectBindSql, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(1, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);
            }
            assertBindQuery(
                    nonRejectBindSql,
                    false,
                    true,
                    BindVarTuple.ok("int 5", "id\tk\n1\t10\nnull\t20\n", s -> s.setInt(0, 5)),
                    BindVarTuple.ok("int 2000", "id\tk\n", s -> s.setInt(0, 2000))
            );

            // Rejecting > with a bind variable on an expression: evaluateOnNullRow() returns UNKNOWN,
            // so hasNullOnNullRowOperand() still proves (a.x + 1) is NULL on the NULL row and enables
            // the unconditional scan-filter copy (no Conditional Filter wrapper).
            final String rejectBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x + 1) > $1";
            assertBindQuery(
                    rejectBindSql,
                    true,
                    false,
                    BindVarTuple.ok("int 5", "id\tk\n1\t10\n", s -> s.setInt(0, 5)),
                    BindVarTuple.ok("int null", "id\tk\n", s -> s.setInt(0, Numbers.INT_NULL)),
                    BindVarTuple.ok("int min+1", "id\tk\n1\t10\n", s -> s.setInt(0, Integer.MIN_VALUE + 1))
            );

            // Rejecting BETWEEN with bind variable bounds falls back to hasNullOnNullRowOperand().
            final String rejectBetweenBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x + 1) BETWEEN $1 AND $2";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 20);
            assertQuery(rejectBetweenBindSql)
                    .noLeakCheck()
                    .assertsPlanContaining("filter: x+1 between $0::int and $1::int");
            assertQuery(rejectBetweenBindSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Runtime-constant rhs (now()) and non-effectively-constant function rhs (length('abc'))
            // stay stable, clear nullProbeCollectable, and still fall back to hasNullOnNullRowOperand().
            final String nonEffConstSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x + 1) > length('abc')";
            assertQuery(nonEffConstSql)
                    .noLeakCheck()
                    .assertsPlanContaining("filter: 3<x+1");
            assertQuery(nonEffConstSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String runtimeConstSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE dateadd('s', 1, a.ts) < now()";
            assertQuery(runtimeConstSql)
                    .noLeakCheck()
                    .assertsPlanContaining("filter: dateadd('s',1,ts)<now()");
            assertQuery(runtimeConstSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Compound expression containing a bind variable (0 * $1) still evaluates via parseFunction()
            // rather than prematurely aborting on the inner BIND_VARIABLE leaf.
            final String compoundBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x = (0 * $1)";
            bindVariableService.clear();
            bindVariableService.setInt(0, 7);
            assertQuery(compoundBindSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            """);

            // Bind variable before another literal and nontrivial constant clears nullProbeCollectable
            // mid-walk while still checking stability of subsequent subtrees.
            final String bindThenConstOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.x = $1 OR a.y = (1 + 19)";
            bindVariableService.clear();
            bindVariableService.setInt(0, 999);
            assertQuery(bindThenConstOr)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Bind variable on a RIGHT JOIN master equality key must not push a transitive filter.
            final String transitiveBindKeySql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id = $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(transitiveBindKeySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Bare-column inequality with a compound constant takes the stability-only walk
            // (hasNullRejectingOperand() == true -> checkFoldable == false) through checkStableColumnFreeExpression().
            final String bareColCompoundConstSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x > (1 + 8)";
            assertQuery(bareColCompoundConstSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Compile-time constant function rejected by isEffectivelyConstantExpression() (abs(11))
            // in a non-bare-column predicate enters the fused walk (checkFoldable == true), clears
            // nullProbeCollectable while remaining stable, and falls back to operand null-rejection.
            final String constFuncSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x + 1 = abs(11)";
            assertQuery(constFuncSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Bind variable equality in a post-RIGHT INNER ON clause registers a transitive fact with a
            // BIND_VARIABLE constNode and hits isFoldableConstantExpression()'s BIND_VARIABLE fast-return.
            final String innerOnBindTransitiveSql = "SELECT a.id, d.k, b.k, c.k FROM a"
                    + " INNER JOIN b d ON d.id = a.id"
                    + " RIGHT JOIN b ON a.id = b.id"
                    + " INNER JOIN b c ON c.id = a.id AND a.id = $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(innerOnBindTransitiveSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1\tk2
                            1\t10\t10\t10
                            """);
        });
    }

    @Test
    public void testImpliedKeyCrossPassMemoPreservesCheapOverExpensiveAndShrinks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, y INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE c (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 10, 20, 'alpha', '2024-01-01T00:00:00.000000Z'),
                    (2, null, 20, 'beta', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO c VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO d VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T01:00:00.000000Z')
                    """);

            // Small (N = 5 < 16) and large (N = 24 >= 16) non-rejecting conjuncts in a RIGHT JOIN +
            // implied INNER JOIN query: isNullRejectedAfter() evaluates each conjunct once and caches
            // its state in nullRejectionStateByNode, so addScanFilterCopyCandidate() performs zero extra parses.
            // N = 5 exercises clear(), N = 24 exercises shrink/replacement.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int n : new int[]{5, 24}) {
                    final StringBuilder sql = new StringBuilder(
                            "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0 INNER JOIN c ON c.id = a.id AND c.id = b.id WHERE "
                    );
                    for (int i = 1; i <= n; i++) {
                        if (i > 1) {
                            sql.append(" AND ");
                        }
                        sql.append("coalesce(a.x, 1000) > ").append(i);
                    }
                    final long checksBefore = compiler.getNullRejectionChecksForTesting();
                    final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                    Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.assertEquals("n=" + n, n, compiler.getNullRejectionChecksForTesting() - checksBefore);
                    Assert.assertEquals("n=" + n, n, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);
                }

                // Cached cheap null-rejector: isNullRejectedAfter() caches NULL_REJECTION_REJECTING_CHEAP on a.x = 10,
                // so addScanFilterCopyCandidate() reuses it and skips null-probing a.y = 20.
                final String cheapCachedSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                        + " INNER JOIN c ON c.id = a.id AND c.id = b.id WHERE a.x = 10 AND a.y = 20";
                final long checksBeforeCheap = compiler.getNullRejectionChecksForTesting();
                final long parsesBeforeCheap = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(cheapCachedSql, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(1, compiler.getNullRejectionChecksForTesting() - checksBeforeCheap);
                Assert.assertEquals(1, compiler.getNullProbeFunctionParsesForTesting() - parsesBeforeCheap);

                // Cached expensive null-rejector followed by a cheap one across two RIGHT joins:
                // isNullRejectedAfter() evaluates md5(a.s) IS NOT NULL first and caches
                // NULL_REJECTION_REJECTING_EXPENSIVE. addScanFilterCopyCandidate() must NOT mark a as having
                // a cheap rejector from that cached entry; it must still inspect a.x = 10 and prefer it for
                // the intermediate null-extension filter.
                final String expThenCheapSql = "SELECT a.id, b.k, d.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                        + " RIGHT JOIN d ON d.id = a.id INNER JOIN c ON c.id = a.id AND c.id = b.id"
                        + " WHERE md5(a.s) IS NOT NULL AND a.x = 10";
                assertQuery(expThenCheapSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tk\tk1\tk2
                                1\t10\t10\t10
                                """);
                final String plan = planOf(expThenCheapSql);
                // Both RIGHT joins downgrade to Hash Join Light; cheap x=10 runs on the scan of a
                // (and is elided post-join), while md5(a.s) stays post-join above the outer join (d).
                final int outerRightJoin = plan.indexOf("condition: d.id=a.id");
                Assert.assertTrue(plan, outerRightJoin > 0);
                final String belowOuterRight = plan.substring(outerRightJoin);
                Assert.assertTrue(belowOuterRight, belowOuterRight.contains("filter: x=10"));
                Assert.assertFalse(belowOuterRight, belowOuterRight.contains("md5("));
                Assert.assertTrue(plan, plan.contains("Filter filter: md5(a.s) is not null"));

                // Cached unstable rejecting predicate must still be rejected by stability check in assignFilters.
                final String cachedUnstableSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                        + " INNER JOIN c ON c.id = a.id AND c.id = b.id WHERE a.x > rnd_int(0, 10, 0)";
                final String unstablePlan = planOf(cachedUnstableSql);
                final int rightJoinPos = unstablePlan.indexOf("Hash Right Outer Join");
                Assert.assertTrue(unstablePlan, rightJoinPos > 0);
                Assert.assertFalse(unstablePlan, unstablePlan.substring(rightJoinPos).contains("rnd_int"));
            }

            // INNER ON conjuncts with position != Integer.MAX_VALUE must not pollute nullRejectionStateByNode.
            final String innerOnSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " INNER JOIN c ON c.id = a.id AND c.id = b.id AND a.x = 10";
            assertQuery(innerOnSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1
                            1\t10\t10
                            """);

            // Multi-table > in WHERE populates collectNullRejectingOperand with NULL_REJECTION_REJECTING_CHEAP
            // and triggers isNullRejectedAfter()'s fast-path pass over already-rejecting conjuncts (both
            // non-matching model b.k > c.k - 1 and matching model a.x > b.k - 1).
            final String multiTableGtSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " INNER JOIN c ON c.id = a.id AND c.id = b.id WHERE b.k > c.k - 1 AND a.x > b.k - 1";
            assertQuery(multiTableGtSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1
                            1\t10\t10
                            """);

            // Key equality on a RIGHT JOIN master key exercises isNullRejectingComparison() and scratch
            // nullProbeMetadata(int) in addTransitiveFilters().
            final String transitiveKeySql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id = 1";
            assertQuery(transitiveKeySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testLateralRightJoinSkipsRedundantOperandProbe() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // LATERAL body where an ON clause reads the outer row (a.id) before RIGHT JOIN r:
            // LateralJoinRewriter.isNullRejectingConjunct() calls optimiser.isNullRejectingPredicate().
            final String nonRejectLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE coalesce(b.k, 1000) > 1"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(nonRejectLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            1\t20
                            2\t10
                            2\t20
                            """);

            // Same LATERAL shape with bind variable falls back to hasNullOnNullRowOperand() via
            // isNullRejectingPredicate() when evaluateOnNullRow() returns NULL_ROW_UNKNOWN.
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            final String bindRejectLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE (b.k + 1) > $1"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(bindRejectLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Same LATERAL shape reading a column outside [lo, hi] (r.k) hits addNullProbeColumn() == false
            // in probe-only mode (!requireStable -> PROBE_FAILED).
            final String crossModelLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE b.k + r.k > 10"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(crossModelLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testLeftDeepOrScalesLinearly() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String d40 = buildLeftOrQuery(40, false);
            final String d80 = buildLeftOrQuery(80, false);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long visits40 = measureAstVisits(compiler, d40);
                final long visits80 = measureAstVisits(compiler, d80);
                final long parses80 = measureFunctionParses(compiler, d80);
                // Doubling depth doubles AST visits (linear O(AST)), never 4x (O(AST^2)).
                Assert.assertTrue("visits40=" + visits40 + ", visits80=" + visits80, visits80 * 10 < visits40 * 22);
                // Only 1 full-expression NULL-row parse; no constant subtrees to parse separately.
                Assert.assertEquals(1, parses80);
            }
            assertQuery(buildLeftOrQuery(12, false))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testMultiArgExpressionsSubqueriesAndErrorFallbacks() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();

            // Multi-arg IN with constant, compound constant, and bind variable args.
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            final String inWithBind = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x IN (1, 1 + 2, $1)";
            assertQuery(inWithBind)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Multi-arg IN with compound constants folds to a null-rejecting scan filter copy.
            final String inConst = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x IN (1, 2 + 8, 3 + 4)";
            assertQuery(inConst)
                    .noLeakCheck()
                    .assertsPlanContaining("filter: x in [1,7,10]");
            assertQuery(inConst)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Multi-arg CASE with unstable branch must abort stability and keep probeConstNodes clean.
            final String caseUnstable = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE CASE WHEN a.x = 10 THEN 1 + 2 WHEN a.x = 2 THEN rnd_int(0, 5, 0) ELSE 3 END > 0";
            assertQuery(caseUnstable)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Async Filter");

            // Multi-arg CASE with QUERY inside args must abort without compiling subquery as scan copy.
            final String caseQueryArg = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE CASE WHEN a.x >= (SELECT k FROM b LIMIT 1) THEN 1 ELSE 0 END > 0";
            assertQuery(caseQueryArg)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Subquery on lhs or rhs must abort stability immediately without calling parseFunction() on QUERY.
            final String queryRhs = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x >= (SELECT k FROM b LIMIT 1)";
            assertQuery(queryRhs)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            final String queryLhs = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x >= (SELECT k FROM b LIMIT 1)) OR a.x = 10";
            assertQuery(queryLhs)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Literal-free CASE subtree deferred to parent =.
            final String constCase = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.x = CASE WHEN 1 = 2 THEN 5 ELSE 10 END";
            assertQuery(constCase)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Erroring CHAR numeric widening in < returns NULL_ROW_ERROR on the first evaluateOnNullRecord()
            // pass and skips hasNullOnNullRowOperand() (1 parse, not 2).
            execute("CREATE TABLE ac (id INT, ch CHAR)");
            execute("INSERT INTO ac VALUES (1, '1')");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(
                        "SELECT ac.id, b.k FROM ac RIGHT JOIN b ON ac.id = b.id WHERE coalesce(ac.ch, ac.ch) < 9",
                        sqlExecutionContext
                ).getRecordCursorFactory());
                Assert.assertEquals(1, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);
            }

            // Non-rejecting 3-arg BETWEEN skips operand probe after NULL_ROW_TRUE (1 parse for BETWEEN + 2 for 1+0/2000+0).
            final String nonRejectBetween = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE coalesce(a.x, 1000) BETWEEN (1 + 0) AND (2000 + 0)";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(nonRejectBetween, sqlExecutionContext).getRecordCursorFactory());
                // 2 fused constant parses ((1+0) and (2000+0)) + 1 full-expression probe parse.
                Assert.assertEquals(3, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);
            }
            assertQuery(nonRejectBetween)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            null\t20
                            """);

            // Erroring constant subtree (invalid regex) fails stability cleanly without leaking state.
            final String badRegexInWhere = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.flag = ('a' ~ '[')";
            assertExceptionNoLeakCheck(badRegexInWhere, 75, "Unclosed character class");

            // Invalid regex on a column passes stability and exercises evaluateOnNullRecord() catch path.
            final String badRegexOnCol = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ '['";
            assertExceptionNoLeakCheck(badRegexOnCol, 65, "Unclosed character class");

            // Non-boolean predicate exercises evaluateOnNullRecord() non-boolean return path.
            final String nonBoolWhere = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x + 1";
            assertExceptionNoLeakCheck(nonBoolWhere, 62, "boolean expression expected");

            // Unstable lhs and rhs constant expressions, plus unstable conjunct and bind variable after a
            // cheap null-rejector (stability-only path where checkFoldable == false).
            final String unstableLhs = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (rnd_int(0, 5, 0) + 1) = a.x";
            assertQuery(unstableLhs)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Async");
            final String unstableAfterCheap = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.x > 0 AND a.y = $1 AND a.y = rnd_int(0, 5, 0)";
            bindVariableService.clear();
            bindVariableService.setInt(0, 20);
            final String unstableAfterCheapPlan = planOf(unstableAfterCheap);
            final int unstableJoinPos = unstableAfterCheapPlan.indexOf("Hash Join Light");
            Assert.assertTrue(unstableAfterCheapPlan, unstableJoinPos > 0);
            Assert.assertFalse(unstableAfterCheapPlan, unstableAfterCheapPlan.substring(unstableJoinPos).contains("rnd_int"));

            // Two consecutive expensive null-rejectors keep the first one (scanFilteredTables.add == false && !isCheap).
            final String twoExpensive = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE md5(a.s) IS NOT NULL AND sha256(a.s) IS NOT NULL";
            assertQuery(twoExpensive)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // SPLICE JOIN skips scan-filter copying via hasSpliceJoin().
            final String spliceSql = "SELECT a.id, b.k FROM a SPLICE JOIN b WHERE a.x = 10";
            assertQuery(spliceSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Non-nullable types (BOOLEAN, BYTE, SHORT) evaluate to NULL_ROW_TRUE and preserve unmatched rows,
            // including when the column is a RIGHT JOIN equality key (isNullRejectingComparison() == false).
            final String nonNullableSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.flag = false AND a.by = 0 AND a.sh = 0";
            assertQuery(nonNullableSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            null\t20
                            """);
            final String nonNullableJoinKeySql = "SELECT a.id, r.id FROM a RIGHT JOIN"
                    + " (SELECT 1 id, true flag UNION ALL SELECT 2 id, false flag) r"
                    + " ON a.flag = r.flag WHERE a.flag = false";
            assertQuery(nonNullableJoinKeySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            null\t2
                            """);
        });
    }

    @Test
    public void testNonRejectingComparisonsSkipOperandProbe() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final StringBuilder sql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
            );
            for (int i = 1; i <= 50; i++) {
                if (i > 1) {
                    sql.append(" AND ");
                }
                sql.append("coalesce(a.x, 1000) > ").append(i);
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
                // 1 parse per conjunct (50 total), NOT 2x (100) with redundant hasNullOnNullRowOperand().
                Assert.assertEquals(50, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);
            }
            assertQuery("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.x, 1000) > 5 AND coalesce(a.x, 1000) > 6")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            null\t20
                            """);
        });
    }

    @Test
    public void testNullProbeColumnIndexWideDistinctColumnsAndScratchShrink() throws Exception {
        assertMemoryLeak(() -> {
            final int maxCols = 128;
            final StringBuilder waDdl = new StringBuilder("CREATE TABLE wa (id INT");
            for (int i = 0; i < maxCols; i++) {
                waDdl.append(", c").append(i).append(" INT");
            }
            waDdl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(waDdl.toString());

            final StringBuilder wbwDdl = new StringBuilder("CREATE TABLE wbw (id INT, k INT");
            for (int i = 0; i < 64; i++) {
                wbwDdl.append(", b").append(i).append(" INT");
            }
            wbwDdl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(wbwDdl.toString());

            execute("CREATE TABLE wb (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE wc (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            final StringBuilder waIns = new StringBuilder("INSERT INTO wa VALUES ");
            appendWideRow(waIns, 1, maxCols, 1, false, "2024-01-01T00:00:00.000000Z");
            waIns.append(", ");
            appendWideRow(waIns, 2, maxCols, 1, true, "2024-01-01T01:00:00.000000Z");
            waIns.append(", ");
            appendWideRow(waIns, 3, maxCols, 0, false, "2024-01-01T02:00:00.000000Z");
            waIns.append(", ");
            appendWideRow(waIns, 5, maxCols, 1, false, "2024-01-01T04:00:00.000000Z");
            execute(waIns.toString());

            final StringBuilder wbwIns = new StringBuilder("INSERT INTO wbw VALUES ");
            appendWideBRow(wbwIns, 1, 10, 64, 1, false, "2024-01-01T00:00:00.000000Z");
            wbwIns.append(", ");
            appendWideBRow(wbwIns, 2, 20, 64, 1, true, "2024-01-01T01:00:00.000000Z");
            wbwIns.append(", ");
            appendWideBRow(wbwIns, 3, 30, 64, 0, false, "2024-01-01T02:00:00.000000Z");
            execute(wbwIns.toString());

            execute("""
                    INSERT INTO wb VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-01T01:00:00.000000Z'),
                    (3, 30, '2024-01-01T02:00:00.000000Z'),
                    (4, 40, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO wc VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, '2024-01-01T01:00:00.000000Z'),
                    (3, 300, '2024-01-01T02:00:00.000000Z')
                    """);

            final String oneColSql = "SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE (wa.c0 + 1) > 1";
            final String boundary16Sql = buildWideBalancedArithQuery("RIGHT", "wa.c", 16, "> 0");
            final String wide64RightSql = buildWideBalancedArithQuery("RIGHT", "wa.c", 64, "> 0");
            final String wide128RightSql = buildWideBalancedArithQuery("RIGHT", "wa.c", 128, "> 0");
            final String wide64FullSql = buildWideBalancedArithQuery("FULL", "wa.c", 64, "> 0") + " ORDER BY wa.id";
            final String wide64BalancedOrSql = buildWideBalancedOrQuery(64) + " ORDER BY wa.id";
            final String wide64FlatOrSql = buildWideFlatOrQuery(64) + " ORDER BY wa.id";
            final String wide64BindSql = buildWideBalancedArithQuery("RIGHT", "wa.c", 64, "> $1");
            final String wide64AsofSql = "SELECT wa.id, wbw.k FROM wa ASOF JOIN wbw ON wa.id = wbw.id WHERE "
                    + buildBalancedSum("wbw.b", 0, 64) + " > 0";
            final String wide64LeftInnerSql = "SELECT wa.id, wbw.k, wc.k FROM wa LEFT JOIN wbw ON wa.id = wbw.id"
                    + " INNER JOIN wc ON wa.id = wc.id WHERE wbw.id = wc.id AND "
                    + buildBalancedSum("wbw.b", 0, 64) + " > 0";
            final String wide32OtherIneqSql = "SELECT wa.id, wb.k FROM wa ASOF JOIN wb ON wa.id = wb.id WHERE wb.k > (wa.c0 + WA.C0 + "
                    + buildBalancedSum("wa.c", 1, 32) + ")";
            final String caseDupSql = "SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE (wa.c0 + WA.C0 + wa.C1 + WA.c1) > 2";

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCap = compiler.getNullProbeColumnIndexCapacityForTesting();
                // Empty clear (size == 0 branch) keeps initial capacity and zero scratch references.
                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // 1-column predicate stays at initial capacity and clears cleanly (0 < size < 16 branch).
                Misc.free(compiler.compile(oneColSql, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Case-insensitive duplicates map to 2 distinct probe columns, staying at initial capacity.
                Misc.free(compiler.compile(caseDupSql, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Exact 16-distinct-column boundary: hash map rehashes past initial slots (32 -> 64)
                // while IntList capacity stays 16; clear() replaces the map back to initial capacity.
                Misc.free(compiler.compile(boundary16Sql, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertTrue(
                        "Expected hash map to grow at 16 distinct columns, cap=" + compiler.getNullProbeColumnIndexCapacityForTesting(),
                        compiler.getNullProbeColumnIndexCapacityForTesting() > initialCap
                );
                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // 64 distinct columns grow both the hash map (>= 128 slots at load factor 0.5) and IntList (>= 64);
                // compiling a small follow-up query without explicit clear() shrinks them back to initialCap.
                final long visits64 = measureAstVisits(compiler, wide64RightSql);
                Assert.assertTrue(
                        "Expected hash map + type buffer capacity >= 192 for 64 distinct columns, got "
                                + compiler.getNullProbeColumnIndexCapacityForTesting(),
                        compiler.getNullProbeColumnIndexCapacityForTesting() >= 192
                );
                Misc.free(compiler.compile(oneColSql, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Doubling distinct columns from 64 to 128 keeps AST visits linear and parses at 1.
                final long parsesBefore128 = compiler.getNullProbeFunctionParsesForTesting();
                final long visits128 = measureAstVisits(compiler, wide128RightSql);
                Assert.assertEquals(1, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore128);
                Assert.assertTrue("visits64=" + visits64 + ", visits128=" + visits128, visits128 * 10 < visits64 * 22);
                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // ASOF, LEFT+INNER, cross-table inequality (collectOtherProbeColumns), and bind variable
                // (nullOnNullRowType) all populate and reset the hash index cleanly.
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                for (String sql : new String[]{wide64FullSql, wide64BalancedOrSql, wide64FlatOrSql, wide64BindSql, wide64AsofSql, wide64LeftInnerSql, wide32OtherIneqSql}) {
                    Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.assertTrue(
                            "Expected wide index growth for " + sql,
                            compiler.getNullProbeColumnIndexCapacityForTesting() > initialCap
                    );
                    compiler.clear();
                    Assert.assertEquals(sql, initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                    Assert.assertEquals(sql, 0, compiler.getScratchReferenceCountForTesting());
                }

                // Erroring wide predicate cleans up and shrinks scratch state on clear(), and the compiler remains usable.
                final String badWideSql = "SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ("
                        + buildBalancedSum("wa.c", 0, 64) + " + no_such_wide_func(wa.c0)) > 0";
                final int expectedErrPos = badWideSql.indexOf("no_such_wide_func");
                try {
                    Misc.free(compiler.compile(badWideSql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException for unknown function");
                } catch (SqlException expected) {
                    Assert.assertEquals(expectedErrPos, expected.getPosition());
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("unknown function name: no_such_wide_func"));
                }
                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullProbeColumnIndexCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
                Misc.free(compiler.compile(oneColSql, sqlExecutionContext).getRecordCursorFactory());
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

            // Verify exact plans and results across join types, OR shapes, case-insensitive duplicates, and bind values.
            assertQuery(wide64RightSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(wide64FullSql)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t10
                            5\tnull
                            """);
            assertQuery(wide64BalancedOrSql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t10
                            2\t20
                            """);
            assertQuery(wide64FlatOrSql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t10
                            2\t20
                            """);
            assertQuery(wide64AsofSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(wide64LeftInnerSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1
                            1\t10\t100
                            """);
            assertQuery(wide32OtherIneqSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            3\t30
                            """);
            assertQuery(caseDupSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertBindQuery(
                    wide64BindSql,
                    true,
                    false,
                    BindVarTuple.ok("int 0", "id\tk\n1\t10\n", s -> s.setInt(0, 0)),
                    BindVarTuple.ok("int 100", "id\tk\n", s -> s.setInt(0, 100)),
                    BindVarTuple.ok("int null", "id\tk\n", s -> s.setInt(0, Numbers.INT_NULL)),
                    BindVarTuple.ok("int -1", "id\tk\n1\t10\n3\t30\n", s -> s.setInt(0, -1))
            );

            // Mixed column types in one predicate preserve per-type NULL semantics (nullable vs non-nullable).
            execute("CREATE TABLE mt (id INT, i INT, l LONG, d DOUBLE, s VARCHAR, flag BOOLEAN, sh SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO mt VALUES (1, 1, 2, 3.5, 'ok', true, 5, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT mt.id, wb.k FROM mt RIGHT JOIN wb ON mt.id = wb.id WHERE (mt.i + mt.l + mt.d > 0) AND length(mt.s) > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery("SELECT mt.id, wb.k FROM mt RIGHT JOIN wb ON mt.id = wb.id WHERE (mt.i + mt.l > 0) OR (mt.flag = false AND mt.sh = 0) ORDER BY wb.k")
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t10
                            null\t20
                            null\t30
                            null\t40
                            """);
        });
    }

    @Test
    public void testRightDeepConstantOrScalesLinearlyAndParsesEachConstOnce() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String d100 = buildRightDeepConstOrQuery(100, true);
            final String d200 = buildRightDeepConstOrQuery(200, true);
            final String d200Reject = buildRightDeepConstOrQuery(200, false);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long visits100 = measureAstVisits(compiler, d100);
                final long visits200 = measureAstVisits(compiler, d200);
                final long parses200 = measureFunctionParses(compiler, d200);
                final long parses200Reject = measureFunctionParses(compiler, d200Reject);

                // Strictly linear O(AST): doubling D doubles visits (not 4x O(AST^2)).
                Assert.assertTrue("visits100=" + visits100 + ", visits200=" + visits200, visits200 * 10 < visits100 * 22);
                // Fused pass parses each of the 200 (1 = 2) subtrees ONCE plus 1 full-expression NULL probe.
                Assert.assertEquals(201, parses200);
                Assert.assertEquals(201, parses200Reject);
            }
            assertQuery(buildRightDeepConstOrQuery(10, false))
                    .noLeakCheck()
                    .assertsPlanContaining("filter: x=10");
            assertQuery(buildRightDeepConstOrQuery(10, false))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(buildRightDeepConstOrQuery(10, true))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            null\t20
                            """);
        });
    }

    @Test
    public void testWidePredicateMetadataReuseAndNestedSubqueryPushdownSafety() throws Exception {
        assertMemoryLeak(() -> {
            // 18 distinct columns in one predicate (> NULL_PROBE_METADATA_CAPACITY = 16) exercises
            // clearNullProbeMetadata() replacement, followed by reusing the same compiler for a small query.
            final StringBuilder ddl = new StringBuilder("CREATE TABLE wide (id INT");
            for (int i = 0; i < 18; i++) {
                ddl.append(", c").append(i).append(" INT");
            }
            ddl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(ddl.toString());
            execute("CREATE TABLE r (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wide VALUES (1, 1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO r VALUES (1, 10, '2024-01-01T00:00:00.000000Z'), (2, 20, '2024-01-01T01:00:00.000000Z')");

            final StringBuilder widePred = new StringBuilder("wide.c0");
            for (int i = 1; i < 18; i++) {
                widePred.append(" + wide.c").append(i);
            }
            final String wideSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE " + widePred + " = 18";
            final String smallSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE wide.c0 = 1";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                Misc.free(compiler.compile(wideSql, sqlExecutionContext).getRecordCursorFactory());
                Misc.free(compiler.compile(smallSql, sqlExecutionContext).getRecordCursorFactory());
            }
            assertQuery(wideSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(smallSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Nested RIGHT JOIN where outer column expression changes nullability (coalesce(wide.c0, 0) AS v):
            // clearing nullRejectionStateByNode at the end of assignFilters ensures moveWhereInsideSubQueries
            // re-evaluates against the inner level's schema after in-place token rewriting.
            final String nestedSql = "SELECT sub.id, r2.k FROM ("
                    + "SELECT wide.id, coalesce(wide.c0, 0) AS v FROM wide RIGHT JOIN r ON wide.id = r.id"
                    + ") sub RIGHT JOIN r r2 ON sub.id = r2.id WHERE sub.v = 0";
            assertQuery(nestedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            """);
        });
    }

    @Test
    public void testThrowingInequalityParseBudgetAndScratchCleanup() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Bare column vs runtime-constant function reuses the single parse from
                // checkStableColumnFreeExpression() with zero extra null-probe parses.
                for (String sql : new String[]{
                        "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ts > dateadd('d', -1, now())",
                        "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x < cast(now() as string)",
                        "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x < to_str(now(), 'yyyy-MM-dd')"
                }) {
                    final long parsesBefore = compiler.getNullProbeFunctionParsesForTesting();
                    Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.assertEquals(sql, 1, compiler.getNullProbeFunctionParsesForTesting() - parsesBefore);
                    compiler.clear();
                    Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
                }

                // Multi-table cross-column inequality also leaves zero scratch references after clear().
                Misc.free(compiler.compile(
                        "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id > 0 INNER JOIN b c ON c.id = a.id AND c.id = b.id WHERE a.x < concat(b.k, 'x')",
                        sqlExecutionContext
                ).getRecordCursorFactory());
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
        });
    }

    @Test
    public void testDeepRightSkewedPredicatesDoNotOverflowWalkOrRename() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final int deep = 12_000;

            // 1. 12,000-deep right-skewed predicate with a bind variable at the leaf paired with an earlier
            //    invalid regex: SqlOptimiser runs iterative walkPredicateAst() and ExpressionNode.deepClone()
            //    across all 12,000 levels before SqlCodeGenerator fails on the regex, with zero stack overflow
            //    on default -Xss1m and zero retained scratch references afterwards.
            final StringBuilder deepBindSql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ '[' AND "
            );
            for (int i = 0; i < deep; i++) {
                deepBindSql.append("coalesce(a.x, ");
            }
            deepBindSql.append("$1");
            for (int i = 0; i < deep; i++) {
                deepBindSql.append(')');
            }
            deepBindSql.append(" = 1");

            // 2. 12,000-deep right-skewed predicate ending in an unknown function: exercises iterative
            //    walkPredicateAst(), ExpressionNode.deepClone(), AND renameNullProbeLiterals() across all
            //    12,000 levels before FunctionParser rejects the unknown function.
            final StringBuilder deepRenameSql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
            );
            for (int i = 0; i < deep; i++) {
                deepRenameSql.append("coalesce(a.x, ");
            }
            deepRenameSql.append("no_such_probe_func(a.x)");
            for (int i = 0; i < deep; i++) {
                deepRenameSql.append(')');
            }
            deepRenameSql.append(" = 1");

            // 3. 12,000-deep right-skewed predicate ending in a subquery: exercises walkPredicateAst()
            //    PROBE_FAILED early-exit cleanup from depth 12,000.
            final StringBuilder deepSubquerySql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ '[' AND "
            );
            for (int i = 0; i < deep; i++) {
                deepSubquerySql.append("coalesce(a.x, ");
            }
            deepSubquerySql.append("(SELECT 1)");
            for (int i = 0; i < deep; i++) {
                deepSubquerySql.append(')');
            }
            deepSubquerySql.append(" = 1");

            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long visitsBeforeBind = compiler.getNullProbeAstVisitsForTesting();
                try {
                    Misc.free(compiler.compile(deepBindSql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException from invalid regex");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("Unclosed character class"));
                }
                Assert.assertTrue(
                        "Expected walkPredicateAst() to traverse all 12,000 levels",
                        compiler.getNullProbeAstVisitsForTesting() - visitsBeforeBind > 2L * deep
                );
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                final long visitsBeforeRename = compiler.getNullProbeAstVisitsForTesting();
                try {
                    Misc.free(compiler.compile(deepRenameSql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException from unknown function");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("unknown function name"));
                }
                Assert.assertTrue(
                        "Expected walkPredicateAst() to traverse all 12,000 levels",
                        compiler.getNullProbeAstVisitsForTesting() - visitsBeforeRename > 2L * deep
                );
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                final long visitsBeforeSubq = compiler.getNullProbeAstVisitsForTesting();
                try {
                    Misc.free(compiler.compile(deepSubquerySql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException from subquery inside coalesce");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("inconvertible types"));
                }
                Assert.assertTrue(
                        "Expected walkPredicateAst() to traverse to depth 12,000 before QUERY abort",
                        compiler.getNullProbeAstVisitsForTesting() - visitsBeforeSubq > 2L * deep
                );
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

            // 4. End-to-end RIGHT JOIN with 1,500-deep multi-arg coalesce mixing literals and maximal
            //    constant subtrees (1 + 2): verifies iterative walkPredicateAst() + renameNullProbeLiterals()
            //    preserve exact null-rejection, single-pass constant folding, and query results.
            final int endToEndDepth = 1_500;
            final StringBuilder multiArgSql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
            );
            for (int i = 0; i < endToEndDepth; i++) {
                multiArgSql.append("coalesce(a.x, ");
            }
            multiArgSql.append("coalesce(a.x, a.x, 1 + 2)");
            for (int i = 0; i < endToEndDepth; i++) {
                multiArgSql.append(')');
            }
            multiArgSql.append(" = 10");
            assertQuery(multiArgSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(multiArgSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light");
        });
    }

    private static void appendBalancedOr(StringBuilder sb, int lo, int hi) {
        if (hi - lo == 1) {
            sb.append("wa.c").append(lo).append(" = 1");
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedOr(sb, lo, mid);
        sb.append(" OR ");
        appendBalancedOr(sb, mid, hi);
        sb.append(')');
    }

    private static void appendBalancedSum(StringBuilder sb, String prefix, int lo, int hi) {
        if (hi - lo == 1) {
            sb.append(prefix).append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedSum(sb, prefix, lo, mid);
        sb.append(" + ");
        appendBalancedSum(sb, prefix, mid, hi);
        sb.append(')');
    }

    private static void appendWideBRow(StringBuilder sb, int id, int k, int cols, int val, boolean nullFirst, String ts) {
        sb.append('(').append(id).append(", ").append(k);
        for (int i = 0; i < cols; i++) {
            sb.append(", ");
            if (i == 0 && nullFirst) {
                sb.append("null");
            } else {
                sb.append(val);
            }
        }
        sb.append(", '").append(ts).append("')");
    }

    private static void appendWideRow(StringBuilder sb, int id, int cols, int val, boolean nullFirst, String ts) {
        sb.append('(').append(id);
        for (int i = 0; i < cols; i++) {
            sb.append(", ");
            if (i == 0 && nullFirst) {
                sb.append("null");
            } else {
                sb.append(val);
            }
        }
        sb.append(", '").append(ts).append("')");
    }

    private static String buildBalancedSum(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        appendBalancedSum(sb, prefix, lo, hi);
        return sb.toString();
    }

    private static String buildLeftOrQuery(int depth, boolean nonRejecting) {
        final StringBuilder sb = new StringBuilder(
                "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
        );
        if (nonRejecting) {
            sb.append("a.x IS NULL OR ");
        }
        for (int i = 1; i <= depth; i++) {
            if (i > 1) {
                sb.append(" OR ");
            }
            sb.append("a.x = ").append(i);
        }
        return sb.toString();
    }

    private static String buildRightDeepConstOrQuery(int depth, boolean nonRejecting) {
        final StringBuilder sb = new StringBuilder(
                "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
        );
        for (int i = 0; i < depth; i++) {
            sb.append("1 = 2 OR (");
        }
        sb.append(nonRejecting ? "a.x IS NULL" : "a.x = 10");
        for (int i = 0; i < depth; i++) {
            sb.append(")");
        }
        return sb.toString();
    }

    private static String buildWideBalancedArithQuery(String joinType, String prefix, int cols, String cmpSuffix) {
        return "SELECT wa.id, wb.k FROM wa " + joinType + " JOIN wb ON wa.id = wb.id WHERE "
                + buildBalancedSum(prefix, 0, cols) + " " + cmpSuffix;
    }

    private static String buildWideBalancedOrQuery(int cols) {
        final StringBuilder sb = new StringBuilder("SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ");
        appendBalancedOr(sb, 0, cols);
        return sb.toString();
    }

    private static String buildWideFlatOrQuery(int cols) {
        final StringBuilder sb = new StringBuilder("SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ");
        for (int i = 0; i < cols; i++) {
            if (i > 0) {
                sb.append(" OR ");
            }
            sb.append("wa.c").append(i).append(" = 1");
        }
        return sb.toString();
    }

    private static long measureAstVisits(SqlCompilerImpl compiler, CharSequence sql) throws Exception {
        final long before = compiler.getNullProbeAstVisitsForTesting();
        Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
        return compiler.getNullProbeAstVisitsForTesting() - before;
    }

    private static long measureFunctionParses(SqlCompilerImpl compiler, CharSequence sql) throws Exception {
        final long before = compiler.getNullProbeFunctionParsesForTesting();
        Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
        return compiler.getNullProbeFunctionParsesForTesting() - before;
    }

    private void assertBindQuery(String sql, boolean expectUnconditionalScanFilter, boolean expectConditionalScanFilter, BindVarTuple... tuples) throws Exception {
        bindVariableService.clear();
        bindVariableService.setInt(0, 5);
        final String plan = planOf(sql);
        final String expectedJoin = expectUnconditionalScanFilter ? "Hash Join Light" : "Hash Right Outer Join";
        final int joinPos = plan.indexOf(expectedJoin);
        Assert.assertTrue(plan, joinPos > 0);
        final String belowJoin = plan.substring(joinPos);
        if (expectUnconditionalScanFilter) {
            Assert.assertTrue(plan, belowJoin.contains("filter:"));
            Assert.assertFalse(plan, belowJoin.contains("Conditional Filter"));
        } else if (expectConditionalScanFilter) {
            Assert.assertTrue(plan, belowJoin.contains("Conditional Filter"));
        } else {
            Assert.assertFalse(plan, belowJoin.contains("filter:"));
        }
        final ObjList<BindVarTuple> list = new ObjList<>(tuples.length);
        for (BindVarTuple tuple : tuples) {
            list.add(tuple);
        }
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .assertBinds(list);
    }

    private void createBaseTables() throws Exception {
        execute("CREATE TABLE a (id INT, x INT, y INT, s VARCHAR, flag BOOLEAN, by BYTE, sh SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a VALUES
                (1, 10, 20, 'alpha', true, 1, 1, '2024-01-01T00:00:00.000000Z'),
                (2, null, 20, 'beta', true, 2, 2, '2024-01-01T01:00:00.000000Z')
                """);
        execute("""
                INSERT INTO b VALUES
                (1, 10, '2024-01-01T00:00:00.000000Z'),
                (3, 20, '2024-01-01T01:00:00.000000Z')
                """);
    }

    private String planOf(String sql) throws Exception {
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }
}
