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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that implied outer-join key null-rejection checks in {@code SqlOptimiser} avoid
 * unmemoized O(W * N * C) scans across both CHEAP and UNCHECKED predicates, keep downstream
 * blocker checks O(1), preserve lazy {@code nullRejectionChecks} and {@code Ambiguous column}
 * short-circuiting, and shrink scratch buffers on {@code clear()}.
 */
public class ImpliedOuterJoinKeyCompileTest extends AbstractCairoTest {

    @Test
    public void testDownstreamJoinBlockersAndFullLeftInnerOnShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, v INT, a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, 1, 1, 1, 'a', '2024-01-01T00:00:00.000000Z'),
                    (2, 2, 0, 2, 'b', '2024-01-01T01:00:00.000000Z'),
                    (3, 1, 2, 99, 'c', '2024-01-01T02:00:00.000000Z')
                    """);

            // FULL OUTER join exercises both slave-side point check (isModelNullRejectedAfter) and
            // master-side prefix check (isMasterNullingJoinNullRejected), including UNCHECKED predicates.
            final String fullCheapSql = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    FULL JOIN t t2 ON t1.a = t2.a
                    INNER JOIN t t3 ON t3.k = t0.k AND t3.k = t1.k AND t3.k = t2.k
                    WHERE t3.v > 0 AND t2.v > 0 AND t1.v > 0 AND t0.v > 0
                    """;
            assertQuery(fullCheapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String fullUncheckedSql = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    FULL JOIN t t2 ON t1.a = t2.a
                    INNER JOIN t t3 ON t3.k = t0.k AND t3.k = t1.k AND t3.k = t2.k
                    WHERE t3.v = 1 AND t2.v = 1 AND t1.v = 1 AND t0.v = 1
                    """;
            assertQuery(fullUncheckedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            // LEFT OUTER join with UNCHECKED slave rejector followed by a RIGHT JOIN exercises
            // updating nullRejectionMaxPosByModel from Shape A before Shape B builds the BIT.
            final String leftThenRightUnchecked = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a = t1.a
                    RIGHT JOIN t t2 ON t1.a = t2.a
                    INNER JOIN t t3 ON t3.k = t0.k AND t3.k = t1.k AND t3.k = t2.k
                    WHERE t1.v = 1 AND t0.v = 1 AND t2.v = 1 AND t3.v = 1
                    """;
            assertQuery(leftThenRightUnchecked)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            // LEFT OUTER join with CHEAP slave rejector after an earlier non-rejecting LEFT join.
            final String leftCheapSql = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t1.v > 0 AND t0.v > 0
                    """;
            assertQuery(leftCheapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            // Downstream ASOF join blocks promoting implied keys on an earlier RIGHT join (so
            // constrainTimeSeriesJoinsAhead keeps the ASOF join ahead of the non-equi RIGHT join),
            // while still allowing an earlier LEFT join to keep its master timestamp.
            final String rightBeforeAsof = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a < t1.a
                    ASOF JOIN t t2 ON t0.k = t2.k
                    WHERE t0.v > 0 AND t0.k = t1.k
                    """;
            assertQuery(rightBeforeAsof)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            final String leftBeforeAsof = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a < t1.a
                    ASOF JOIN t t2 ON t0.k = t2.k
                    WHERE t0.k = t1.k
                    """;
            assertQuery(leftBeforeAsof)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .returns("""
                            count
                            1
                            """);

            // Downstream SPLICE join blocks promoting implied keys on an earlier LEFT join,
            // so the LEFT join stays unkeyed and SPLICE JOIN t2 executes against t0 directly.
            final String leftBeforeSplice = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a < t1.a
                    SPLICE JOIN t t2 ON t0.k = t2.k
                    WHERE t0.k = t1.k
                    """;
            assertQuery(leftBeforeSplice)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("impliedKey: true")
                    .returns("""
                            count
                            1
                            """);

            // Multiple INNER JOIN ON conjuncts at different positions (including pos <= modelIndex
            // and descending position collection) with mixed CHEAP and UNCHECKED predicates.
            final String multiInnerOnSql = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k AND t0.v > 0 AND t2.v > 0
                    RIGHT JOIN t t3 ON t2.a = t3.a
                    INNER JOIN t t4 ON t4.k = t0.k AND t4.k = t3.k AND t0.v = 1 AND t1.v = 1
                    """;
            assertQuery(multiInnerOnSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            // Earlier INNER JOIN has CHEAP rejector at pos=2 while later INNER JOIN has UNCHECKED at pos=4;
            // pos=4 must still be probed for join 3 (between pos=2 and pos=4), while join 1 uses pos=2 cheaply.
            final String mixedPosInnerOn = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k AND t0.v > 0
                    RIGHT JOIN t t3 ON t2.a = t3.a
                    INNER JOIN t t4 ON t4.k = t2.k AND t4.k = t3.k AND coalesce(t0.v, 1) > 0 AND t0.v = 1
                    """;
            assertQuery(mixedPosInnerOn)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            // Earlier INNER JOIN has UNCHECKED rejector at pos=2 with NO merge at t2, so t0.v = 1 remains
            // in t0's unchecked list when t4 queries join 3 (pos=3): probeUncheckedNullRejectionForModel
            // breaks immediately on conjunctPos (2) <= position (3) without running any function parse.
            final String earlierInnerOnDoesNotRejectLaterRight = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t1.k AND t0.v = 1
                    RIGHT JOIN t t3 ON t2.a = t3.a
                    INNER JOIN t t4 ON t4.k = t2.k AND t4.k = t3.k
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long checksBefore = compiler.getNullRejectionChecksForTesting();
                Misc.free(compiler.compile(earlierInnerOnDoesNotRejectLaterRight, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(0, compiler.getNullRejectionChecksForTesting() - checksBefore);
            }
            assertQuery(earlierInnerOnDoesNotRejectLaterRight)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            // No null-rejection candidates at all (hits !hasNullRejectionCandidate in isNullExtensionRejected).
            final String noWhereInnerDerived = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    """;
            assertQuery(noWhereInnerDerived)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            5
                            """);

            // CHEAP-only WHERE on t0 does NOT reject LEFT JOIN slave t1 (hits isModelNullRejectedAfter -> false
            // with zero UNCHECKED conjuncts) and does NOT reject FULL JOIN slave t1; CHEAP-only WHERE on t1
            // rejects FULL JOIN slave t1 but NOT master t0 (hits ensureNullRejectionIndexBuilt's !hasUnchecked
            // NOT_REJECTED path and FULL JOIN's !isMasterNullingJoinNullRejected branch).
            final String leftUnrejectedSlaveCheap = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t0.v > 0
                    """;
            assertQuery(leftUnrejectedSlaveCheap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String fullUnrejectedSlaveCheap = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t0.v > 0
                    """;
            assertQuery(fullUnrejectedSlaveCheap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String fullUnrejectedMasterCheap = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t1.v > 0
                    """;
            assertQuery(fullUnrejectedMasterCheap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            // CHEAP rejector preceding UNCHECKED predicate on the same model skips adding the UNCHECKED entry
            // (nullRejectionChecks == 0); expensive UNCHECKED rejector (md5) caches NULL_REJECTION_REJECTING_EXPENSIVE.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final String cheapBeforeUnchecked = """
                        SELECT count(*) FROM t t0
                        RIGHT JOIN t t1 ON t0.a = t1.a
                        INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                        WHERE t0.v > 0 AND t0.v = 1
                        """;
                final long checksBefore = compiler.getNullRejectionChecksForTesting();
                Misc.free(compiler.compile(cheapBeforeUnchecked, sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(0, compiler.getNullRejectionChecksForTesting() - checksBefore);
            }
            final String expensiveUnchecked = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE md5(t0.s) IS NOT NULL
                    """;
            assertQuery(expensiveUnchecked)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            5
                            """);
        });
    }

    @Test
    public void testForwardRefDuplicateEqualitiesAvoidCubicRescanAndAmbiguousThrow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, v INT, a INT)");
            execute("INSERT INTO t VALUES (1, 1, 1, 1)");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Reverse-ordered CHEAP WHERE + W=400 duplicate equalities on forward-referencing t1.
                // Previously scanned O(W * N * C) (~720,000 scans at N=60, W=400).
                final long scansCheap40 = compileFailingAndCountScans(compiler, buildFwdRefDupEq(40, 200, true, true));
                final long scansCheap80 = compileFailingAndCountScans(compiler, buildFwdRefDupEq(80, 400, true, true));
                Assert.assertTrue("expected scans(80) bounded, got " + scansCheap80 + " (scans40=" + scansCheap40 + ")",
                        scansCheap80 < 5_000 && scansCheap80 < scansCheap40 * 3.5);

                // Reverse-ordered UNCHECKED WHERE (= 1) + W=400 duplicate equalities on forward-referencing t1.
                final long checksBefore = compiler.getNullRejectionChecksForTesting();
                final long scansUnchecked80 = compileFailingAndCountScans(compiler, buildFwdRefDupEq(80, 400, true, false));
                final long checksDelta = compiler.getNullRejectionChecksForTesting() - checksBefore;
                Assert.assertEquals("probing t0.v = 1 once should cover all joins", 1, checksDelta);
                Assert.assertTrue("expected unchecked fwd-ref scans bounded, got " + scansUnchecked80,
                        scansUnchecked80 < 5_000);

                // Two distinct forward-referencing keyless RIGHT joins + a non-forward-ref keyless RIGHT join:
                // exercises both branches of forwardRefOuterJoins cache lookup (hit TRUE vs UNCHECKED)
                // and reusing an already-initialized forwardRefOuterJoins cache on the second forward-ref join.
                final String twoFwdRefsSql = """
                        SELECT count(*) FROM t t0
                        RIGHT JOIN t t1 ON t1.a < t3.a
                        RIGHT JOIN t t2 ON t2.a < t3.a
                        RIGHT JOIN t t3 ON t0.a < t3.a
                        WHERE t0.v > 0 AND t0.k = t1.k AND t0.k = t2.k AND t0.k = t3.k AND t0.k = t1.k
                        """;
                try {
                    Misc.free(compiler.compile(twoFwdRefsSql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("expected SqlException");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getFlyweightMessage().toString(),
                            e.getFlyweightMessage().toString().contains("Invalid column: t3.a"));
                }
            }

            // Regression guard: moving prior-model hasForwardRef checks ahead of
            // areInterveningMasterNullingJoinsRejected() would run LiteralCollector on prior keyed
            // RIGHT JOIN r's unqualified `shared` column (present in both a and e) and throw Ambiguous column.
            execute("CREATE TABLE a (k INT, x INT, shared INT)");
            execute("CREATE TABLE e (k INT, shared INT)");
            execute("CREATE TABLE r (k INT, y INT)");
            execute("CREATE TABLE b (k INT, x INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO a VALUES (1, 1, 5)");
            execute("INSERT INTO e VALUES (1, 20)");
            execute("INSERT INTO r VALUES (1, 10)");
            execute("INSERT INTO b VALUES (1, 2)");
            execute("INSERT INTO d VALUES (1)");

            // d (idx 4) is an unrejected master-nulling join after keyless LEFT JOIN b (idx 3),
            // and WHERE has zero null-rejection candidates (only a.k = b.k).
            final String ambiguousPriorBehindUnrejected = """
                    SELECT a.k, b.x, d.k dk
                    FROM a
                    LEFT JOIN e ON e.k = a.k
                    RIGHT JOIN r ON r.k = a.k AND r.y > shared
                    LEFT JOIN b ON a.x < b.x
                    RIGHT JOIN d ON d.k = b.k
                    WHERE a.k = b.k
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long fwdChecksBefore = compiler.getForwardRefOuterJoinChecksForTesting();
                final RecordCursorFactory f = compiler.compile(ambiguousPriorBehindUnrejected, sqlExecutionContext).getRecordCursorFactory();
                Misc.free(f);
                Assert.assertEquals(0, compiler.getForwardRefOuterJoinChecksForTesting() - fwdChecksBefore);
            }
            assertQuery(ambiguousPriorBehindUnrejected)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tx\tdk
                            1\t2\t1
                            """);

            // Keyless LEFT JOIN after the last master-nulling join hits the O(1) nullingAnchorByModelPos < 0 fast path.
            final String leftAfterLastRight = """
                    SELECT a.k, b.x
                    FROM a
                    RIGHT JOIN r ON r.k = a.k
                    LEFT JOIN b ON a.x < b.x
                    WHERE a.k = b.k
                    """;
            assertQuery(leftAfterLastRight)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("impliedKey: true")
                    .returns("""
                            k\tx
                            1\t2
                            """);
        });
    }

    @Test
    public void testInnerDerivedRightJoinChainLinearNullRejectionScans() throws Exception {
        assertMemoryLeak(() -> {
            createWideTable();

            // Verify exact execution result and plan on a small chain before scaling checks.
            assertQuery(buildInnerDerived(4, 2, true, true))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            count
                            4
                            """);

            assertQuery(buildEasiestTrigger(4, 10, 2))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            count
                            0
                            """);

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Reverse-ordered CHEAP WHERE: doubling N from 40 to 80 (W = 4*N, C = N+1)
                // previously multiplied scans by ~8x (>100,000 scans at N=80); fixed is O(N + W).
                final long scans40 = compileAndCountScans(compiler, buildInnerDerived(40, 4, true, true));
                final long scans80 = compileAndCountScans(compiler, buildInnerDerived(80, 4, true, true));
                Assert.assertTrue(
                        "expected linear scan growth on inner_wide_rev, got scans40=" + scans40 + " scans80=" + scans80,
                        scans80 < 2_000 && scans80 < scans40 * 3.5
                );

                // Easiest trigger: C trailing-table filters in WHERE + t0.v > 0 in trailing INNER JOIN ON.
                final long easiest40 = compileAndCountScans(compiler, buildEasiestTrigger(40, 80, 4));
                final long easiest80 = compileAndCountScans(compiler, buildEasiestTrigger(80, 160, 4));
                Assert.assertTrue(
                        "expected linear scan growth on easiest trigger, got easiest40=" + easiest40 + " easiest80=" + easiest80,
                        easiest80 < 2_000 && easiest80 < easiest40 * 3.5
                );
            }
        });
    }

    @Test
    public void testNullRejectionScratchShrinksOnClearAndLeavesZeroReferences() throws Exception {
        assertMemoryLeak(() -> {
            createWideTable();

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCap = compiler.getNullRejectionScratchCapacityForTesting();

                // Wide CHEAP query (>256 tables) grows per-model lists above the 256 threshold.
                Misc.free(compiler.compile(buildInnerDerived(280, 1, true, true), sqlExecutionContext).getRecordCursorFactory());
                Assert.assertTrue(compiler.getNullRejectionScratchCapacityForTesting() > 256);

                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullRejectionScratchCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Wide UNCHECKED query (>256 tables) grows BIT, unchecked lists, and bitset above threshold.
                Misc.free(compiler.compile(buildInnerDerived(280, 1, true, false), sqlExecutionContext).getRecordCursorFactory());
                Assert.assertTrue(compiler.getNullRejectionScratchCapacityForTesting() > 1_024);

                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getNullRejectionScratchCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Small query after clear works cleanly without growing past threshold.
                Misc.free(compiler.compile(buildInnerDerived(12, 1, true, false), sqlExecutionContext).getRecordCursorFactory());
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
        });
    }

    @Test
    public void testUncheckedNullRejectorsScaleWithoutCubicScan() throws Exception {
        assertMemoryLeak(() -> {
            createWideTable();

            // Exact execution result with UNCHECKED (= 1) rejectors.
            assertQuery(buildInnerDerived(4, 2, true, false))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            count
                            1
                            """);

            // Correctness oracle for non-rejecting UNCHECKED predicates (coalesce):
            // must NOT promote p.k = q.k onto RIGHT JOIN q, or NULL-extended p matches r=(1, null, 1).
            execute("CREATE TABLE p (id INT, a INT, k INT, v INT)");
            execute("CREATE TABLE q (id INT, a INT, k INT, v INT)");
            execute("CREATE TABLE r (id INT, k INT, v INT)");
            execute("INSERT INTO p VALUES (1, 10, 99, 1)");
            execute("INSERT INTO q VALUES (1, 10, null, 1)");
            execute("INSERT INTO r VALUES (1, null, 1)");
            assertQuery("""
                    SELECT p.id, q.id, r.id
                    FROM p
                    RIGHT JOIN q ON p.a = q.a
                    INNER JOIN r ON r.k = p.k AND r.k = q.k
                    WHERE coalesce(p.v, 1) > 0 AND coalesce(q.v, 1) > 0
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tid1\tid2
                            """);

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Reverse-ordered UNCHECKED (= 1) WHERE at N=40 vs N=80 (crosses 64-bit word boundary!).
                final long checksBefore40 = compiler.getNullRejectionChecksForTesting();
                final long scans40 = compileAndCountScans(compiler, buildInnerDerived(40, 4, true, false));
                Assert.assertEquals(1, compiler.getNullRejectionChecksForTesting() - checksBefore40);

                final long checksBefore80 = compiler.getNullRejectionChecksForTesting();
                final long scans80 = compileAndCountScans(compiler, buildInnerDerived(80, 4, true, false));
                Assert.assertEquals(1, compiler.getNullRejectionChecksForTesting() - checksBefore80);
                Assert.assertTrue(
                        "expected near-linear scan growth on UNCHECKED rejectors, got scans40=" + scans40 + " scans80=" + scans80,
                        scans80 < 3_000 && scans80 < scans40 * 3.5
                );

                // Multi-word bitset boundary test: N=70 RIGHT joins, only t63.v = 1 and t65.v = 1 reject.
                // Exercises hiWord == 0 (joinIndex=64) and hiWord == 1 (joinIndex=65, 66..69).
                final StringBuilder multiWord = new StringBuilder("SELECT count(*) FROM t t0");
                for (int i = 1; i < 70; i++) {
                    multiWord.append(" RIGHT JOIN t t").append(i)
                            .append(" ON t").append(i - 1).append(".a = t").append(i).append(".a");
                }
                multiWord.append(" INNER JOIN t t70 ON t70.k = t62.k AND t70.k = t64.k AND t70.k = t66.k AND t70.k = t68.k");
                multiWord.append(" WHERE coalesce(t62.v, 1) > 0 AND t63.v = 1 AND t65.v = 1");
                final long checksBeforeMw = compiler.getNullRejectionChecksForTesting();
                Misc.free(compiler.compile(multiWord, sqlExecutionContext).getRecordCursorFactory());
                // Probing t62 (non-rejecting) and t63 (rejecting) covers join 64, 65, 66..69 without probing t65.
                Assert.assertEquals(2, compiler.getNullRejectionChecksForTesting() - checksBeforeMw);

                // All-non-rejecting UNCHECKED WHERE (coalesce) at N=80, M=4:
                // each join caches NOT_REJECTED and never rescans across W=320 merges.
                final long checksBeforeNonRej = compiler.getNullRejectionChecksForTesting();
                final long scansNonRej = compileAndCountScans(compiler, buildNonRejectingCoalesceChain(80, 4));
                final long nonRejChecks = compiler.getNullRejectionChecksForTesting() - checksBeforeNonRej;
                Assert.assertTrue("each model's coalesce probed at most once, got " + nonRejChecks, nonRejChecks <= 80);
                Assert.assertTrue("expected bounded scans for non-rejecting coalesce chain, got " + scansNonRej, scansNonRej < 4_000);
            }
        });
    }

    private static String buildEasiestTrigger(int n, int trailingFilters, int colsPerTable) {
        final StringBuilder sb = new StringBuilder(n * 128 + trailingFilters * 24);
        sb.append("SELECT count(*) FROM t t0");
        for (int i = 1; i < n; i++) {
            sb.append(" RIGHT JOIN t t").append(i)
                    .append(" ON t").append(i - 1).append(".a = t").append(i).append(".a");
        }
        sb.append(" INNER JOIN t t").append(n).append(" ON ");
        boolean first = true;
        for (int c = 0; c < colsPerTable; c++) {
            final String col = colsPerTable == 1 ? ".k" : (".c" + c);
            for (int i = 0; i < n; i++) {
                if (!first) {
                    sb.append(" AND ");
                }
                first = false;
                sb.append("t").append(n).append(col).append(" = t").append(i).append(col);
            }
        }
        sb.append(" AND t0.v > 0 WHERE ");
        for (int j = 0; j < trailingFilters; j++) {
            if (j > 0) {
                sb.append(" AND ");
            }
            sb.append("t").append(n).append(".v > ").append(j);
        }
        return sb.toString();
    }

    private static String buildFwdRefDupEq(int n, int dupCount, boolean reverseWhere, boolean cheapPred) {
        final StringBuilder sb = new StringBuilder(n * 100 + dupCount * 24);
        sb.append("SELECT count(*) FROM t t0");
        sb.append(" RIGHT JOIN t t1 ON t1.a < t2.a");
        for (int i = 2; i < n; i++) {
            sb.append(" RIGHT JOIN t t").append(i)
                    .append(" ON t").append(i - 1).append(".a = t").append(i).append(".a");
        }
        sb.append(" WHERE ");
        final String pred = cheapPred ? ".v > 0" : ".v = 1";
        if (reverseWhere) {
            for (int i = n - 1; i >= 0; i--) {
                if (i < n - 1) {
                    sb.append(" AND ");
                }
                sb.append("t").append(i).append(pred);
            }
        } else {
            for (int i = 0; i < n; i++) {
                if (i > 0) {
                    sb.append(" AND ");
                }
                sb.append("t").append(i).append(pred);
            }
        }
        for (int d = 0; d < dupCount; d++) {
            sb.append(" AND t0.k = t1.k");
        }
        return sb.toString();
    }

    private static String buildInnerDerived(int n, int colsPerTable, boolean reverseWhere, boolean cheapPred) {
        final StringBuilder sb = new StringBuilder(n * 128);
        sb.append("SELECT count(*) FROM t t0");
        for (int i = 1; i < n; i++) {
            sb.append(" RIGHT JOIN t t").append(i)
                    .append(" ON t").append(i - 1).append(".a = t").append(i).append(".a");
        }
        sb.append(" INNER JOIN t t").append(n).append(" ON ");
        boolean first = true;
        for (int c = 0; c < colsPerTable; c++) {
            final String col = colsPerTable == 1 ? ".k" : (".c" + c);
            for (int i = 0; i < n; i++) {
                if (!first) {
                    sb.append(" AND ");
                }
                first = false;
                sb.append("t").append(n).append(col).append(" = t").append(i).append(col);
            }
        }
        sb.append(" WHERE ");
        final String pred = cheapPred ? ".v > 0" : ".v = 1";
        if (reverseWhere) {
            for (int i = n; i >= 0; i--) {
                if (i < n) {
                    sb.append(" AND ");
                }
                sb.append("t").append(i).append(pred);
            }
        } else {
            for (int i = 0; i <= n; i++) {
                if (i > 0) {
                    sb.append(" AND ");
                }
                sb.append("t").append(i).append(pred);
            }
        }
        return sb.toString();
    }

    private static String buildNonRejectingCoalesceChain(int n, int colsPerTable) {
        final StringBuilder sb = new StringBuilder(n * 140);
        sb.append("SELECT count(*) FROM t t0");
        for (int i = 1; i < n; i++) {
            sb.append(" RIGHT JOIN t t").append(i)
                    .append(" ON t").append(i - 1).append(".a = t").append(i).append(".a");
        }
        sb.append(" INNER JOIN t t").append(n).append(" ON ");
        boolean first = true;
        for (int c = 0; c < colsPerTable; c++) {
            final String col = colsPerTable == 1 ? ".k" : (".c" + c);
            for (int i = 0; i < n; i++) {
                if (!first) {
                    sb.append(" AND ");
                }
                first = false;
                sb.append("t").append(n).append(col).append(" = t").append(i).append(col);
            }
        }
        sb.append(" WHERE ");
        for (int i = n; i >= 0; i--) {
            if (i < n) {
                sb.append(" AND ");
            }
            sb.append("coalesce(t").append(i).append(".v, 1) > 0");
        }
        return sb.toString();
    }

    private static long compileAndCountScans(SqlCompilerImpl compiler, CharSequence sql) throws Exception {
        final long before = compiler.getNullRejectionConjunctScansForTesting();
        Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
        return compiler.getNullRejectionConjunctScansForTesting() - before;
    }

    private static long compileFailingAndCountScans(SqlCompilerImpl compiler, CharSequence sql) {
        final long before = compiler.getNullRejectionConjunctScansForTesting();
        try {
            Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
            Assert.fail("expected SqlException");
        } catch (SqlException e) {
            Assert.assertTrue(e.getFlyweightMessage().toString(),
                    e.getFlyweightMessage().toString().contains("Invalid column: t2.a"));
        }
        return compiler.getNullRejectionConjunctScansForTesting() - before;
    }

    private void createWideTable() throws Exception {
        execute("CREATE TABLE t (id INT, k INT, v INT, a INT, c0 INT, c1 INT, c2 INT, c3 INT)");
        execute("""
                INSERT INTO t VALUES
                (1, 1, 1, 1, 1, 1, 1, 1),
                (2, 2, 0, 2, 2, 2, 2, 2),
                (3, 3, null, 3, 3, 3, 3, 3),
                (4, 1, 2, 99, 1, 1, 1, 1)
                """);
    }
}
