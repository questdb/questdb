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
 * Verifies lazy per-prefix memoization of {@code isReadByLaterModelItReads()} inside
 * {@code SqlOptimiser.constrainRightAndFullJoinsAfterPrefix()}: linear walk counts across
 * outer-join boundaries, both TRUE and FALSE cached outcomes, zero cache/pool touch when no
 * qualifying forward-referencing LEFT join exists, subquery/UNION/CTE and exception isolation,
 * and shrink-on-clear capacity bounds.
 */
public class LeftJoinReadBackMemoTest extends AbstractCairoTest {

    @Test
    public void testBoundsWalksLinearInLeftJoinsAcrossEquiAndNonEquiOuterBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
            execute("CREATE TABLE r (k INT, v INT)");
            execute("INSERT INTO r VALUES (1, 10), (2, 25), (4, 40)");

            // Small correctness check against equivalent query with INNER joins written before LEFT joins.
            final String forwardSql = """
                    SELECT t0.k k0, l1.k l1k, l2.k l2k, r1.k r1k, r2.k r2k
                    FROM t t0
                    LEFT JOIN t l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    LEFT JOIN t l2 ON l2.k = m2.k
                    JOIN t m2 ON m2.k = m1.k AND m2.v >= l1.v
                    RIGHT JOIN r r1 ON r1.k = m2.k
                    RIGHT JOIN r r2 ON r2.k = r1.k
                    ORDER BY 1, 2, 3, 4, 5
                    """;
            final String referenceSql = """
                    SELECT t0.k k0, l1.k l1k, l2.k l2k, r1.k r1k, r2.k r2k
                    FROM t t0
                    JOIN t m1 ON m1.k = t0.k
                    LEFT JOIN t l1 ON l1.k = m1.k
                    JOIN t m2 ON m2.k = m1.k AND m2.v >= l1.v
                    LEFT JOIN t l2 ON l2.k = m2.k
                    RIGHT JOIN r r1 ON r1.k = m2.k
                    RIGHT JOIN r r2 ON r2.k = r1.k
                    ORDER BY 1, 2, 3, 4, 5
                    """;
            assertQuery(forwardSql)
                    .noLeakCheck()
                    .returns("""
                            k0\tl1k\tl2k\tr1k\tr2k
                            null\tnull\tnull\t4\t4
                            1\t1\t1\t1\t1
                            2\t2\t2\t2\t2
                            """);
            assertSqlCursors(referenceSql, forwardSql);

            // Scaling checks across L=30, R=30 and L=60, R=60 for equi RIGHT, non-equi RIGHT,
            // equi FULL, and non-equi FULL chains: walks must equal L (never L * R).
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCount(compiler, buildChainMQuery(30, 30, "RIGHT", "="), 30);
                assertWalkCount(compiler, buildChainMQuery(60, 60, "RIGHT", "="), 60);
                assertWalkCount(compiler, buildChainMQuery(30, 30, "RIGHT", "<="), 30);
                assertWalkCount(compiler, buildChainMQuery(30, 30, "FULL", "="), 30);
                assertWalkCount(compiler, buildChainMQuery(30, 30, "FULL", "<="), 30);
                assertWalkCount(compiler, buildCrossNonEquiQuery(30, 30), 30);
                assertWalkCount(compiler, buildCrossNonEquiQuery(60, 60), 60);

                // Bound intHashSetPool usage: lazy laterReaders takes at most one pooled set per level.
                Assert.assertTrue(
                        "expected bounded intHashSetPool pos, got " + compiler.getIntHashSetPoolPosForTesting(),
                        compiler.getIntHashSetPoolPosForTesting() <= 16
                );
            }
        });
    }

    @Test
    public void testCachesBothTrueAndFalseReadBackStatesAcrossMultipleBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g0 (a0 INT, b0 INT)");
            execute("CREATE TABLE g1 (a1 INT, b1 INT)");
            execute("CREATE TABLE g2 (a2 INT, b2 INT)");
            execute("CREATE TABLE g3 (a3 INT, b3 INT)");
            execute("CREATE TABLE g4 (a4 INT, b4 INT)");
            execute("CREATE TABLE g5 (a5 INT, b5 INT)");
            execute("CREATE TABLE g6 (a6 INT, b6 INT)");
            execute("CREATE TABLE g7 (a7 INT, b7 INT)");
            execute("CREATE TABLE g8 (a8 INT, b8 INT)");
            execute("CREATE TABLE g9 (a9 INT, b9 INT)");
            execute("INSERT INTO g0 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g1 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g2 VALUES (1, 10), (3, 30)");
            execute("INSERT INTO g3 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g4 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g5 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g6 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g7 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g8 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO g9 VALUES (1, 10), (2, 20)");

            // Prefix contains three forward-referencing LEFT joins before three RIGHT boundaries:
            //   1) g1 (idx 1): reads g2 (idx 2), g2 reads g0 -> FALSE (pinned)
            //   2) g3 (idx 3): reads g4 (idx 4), g4 reads g3 back -> direct cycle TRUE (unpinned)
            //   3) g5 (idx 5): reads g7 (idx 7), g6 reads g5, g7 reads g6 -> transitive cycle TRUE (unpinned)
            // constrainRightAndFullJoinsAfterPrefix checks all three LEFT joins at each of the three
            // RIGHT boundaries before codegen rejects the cyclic forward reference, serving both cached
            // FALSE and cached TRUE hits on boundaries 2 and 3 with exactly 3 walks (not 3 * 3 = 9).
            final String mixedCyclesSql = """
                    SELECT g0.a0, g8.a8
                    FROM g0
                    LEFT JOIN g1 ON g1.a1 = g2.a2
                    JOIN g2 ON g2.a2 = g0.a0
                    LEFT JOIN g3 ON g3.a3 = g4.a4
                    JOIN g4 ON g4.a4 = g0.a0 AND g4.b4 >= g3.b3
                    LEFT JOIN g5 ON g5.a5 = g7.a7
                    JOIN g6 ON g6.a6 = g5.a5
                    JOIN g7 ON g7.a7 = g6.a6
                    RIGHT JOIN g8 ON g8.a8 = g0.a0
                    RIGHT JOIN g9 ON g9.a9 = g8.a8
                    RIGHT JOIN g8 r3 ON r3.a8 = g9.a9
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCountOnError(compiler, mixedCyclesSql, "Invalid column: g7.a7", 3);
            }

            // Pinned forward-referencing LEFT JOIN before three non-equi RIGHT/FULL boundaries plus a
            // trailing outer join keyed on shared prefix columns: g2 reads g3 (FALSE -> pinned),
            // memoized across all 3 outer boundaries -> 1 walk, not 3.
            final String pinnedNonEquiSql = """
                    SELECT g0.a0, g2.a2, g4.a4, g6.a6, g7.a7, g5.a5
                    FROM g0
                    CROSS JOIN g1
                    LEFT JOIN g2 ON g2.a2 = g3.a3
                    CROSS JOIN g3
                    RIGHT JOIN g4 ON g4.a4 <= g0.a0
                    RIGHT JOIN g6 ON g6.a6 <= g4.a4
                    FULL JOIN g7 ON g7.a7 <= g6.a6
                    LEFT JOIN g5 ON g5.a5 = g0.a0 AND g5.b5 = g1.b1
                    ORDER BY 1, 2, 3, 4, 5, 6
                    """;
            final String pinnedNonEquiRefSql = """
                    SELECT g0.a0, g2.a2, g4.a4, g6.a6, g7.a7, g5.a5
                    FROM g0
                    CROSS JOIN g1
                    CROSS JOIN g3
                    LEFT JOIN g2 ON g2.a2 = g3.a3
                    RIGHT JOIN g4 ON g4.a4 <= g0.a0
                    RIGHT JOIN g6 ON g6.a6 <= g4.a4
                    FULL JOIN g7 ON g7.a7 <= g6.a6
                    LEFT JOIN g5 ON g5.a5 = g0.a0 AND g5.b5 = g1.b1
                    ORDER BY 1, 2, 3, 4, 5, 6
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCount(compiler, pinnedNonEquiSql, 1);
            }
            assertSqlCursors(pinnedNonEquiRefSql, pinnedNonEquiSql);

            // Direct read-back cycle with non-equi LEFT JOIN before three non-equi FULL/RIGHT
            // boundaries: g1 reads g2 and g2 reads g1 back (TRUE -> unpinned across all 3 boundaries,
            // 1 walk instead of 3), so codegen rejects the unresolved forward reference g2.a2.
            final String unpinnedCycleNonEquiSql = """
                    SELECT g0.a0, g1.a1, g3.a3
                    FROM g0
                    LEFT JOIN g1 ON g1.a1 < g2.a2
                    JOIN g2 ON g2.a2 = g1.b1
                    FULL JOIN g3 ON g3.a3 < g0.a0
                    RIGHT JOIN g4 ON g4.a4 <= g3.a3
                    FULL JOIN g5 ON g5.a5 < g4.a4
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCountOnError(compiler, unpinnedCycleNonEquiSql, "Invalid column: g2.a2", 1);
            }

            // Direct read-back cycle with equi LEFT JOIN before two non-equi RIGHT boundaries:
            // g2 stays unpinned (TRUE cached across both boundaries -> 1 walk) and codegen rejects
            // the cyclic prefix order.
            final String readBackEquiLeftNonEquiRightSql = """
                    SELECT g0.a0, g2.a2, g4.a4
                    FROM g0
                    LEFT JOIN g2 ON g2.a2 = g3.a3
                    JOIN g3 ON g3.a3 = g0.a0 AND g3.b3 >= g2.b2
                    RIGHT JOIN g4 ON g4.a4 <= g0.a0
                    RIGHT JOIN g6 ON g6.a6 <= g4.a4
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCountOnError(compiler, readBackEquiLeftNonEquiRightSql, "could not determine join order for this table", 1);
            }
        });
    }

    @Test
    public void testShrinksOversizedCacheOnClearAndReusesBelowCap() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");

            // L=130, R=3 -> 1 + 260 + 3 = 264 join models (> 256 retained capacity cap).
            final String wideSql = buildChainMQuery(130, 3, "RIGHT", "=");
            // L=10, R=3 -> 1 + 20 + 3 = 24 join models (<= 256 cap).
            final String smallSql = buildChainMQuery(10, 3, "RIGHT", "=");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCap = compiler.getLeftJoinReadBackCacheCapacityForTesting();
                Assert.assertEquals(16, initialCap);

                assertWalkCount(compiler, wideSql, 130);
                Assert.assertTrue(
                        "expected grown cache capacity >= 264, got " + compiler.getLeftJoinReadBackCacheCapacityForTesting(),
                        compiler.getLeftJoinReadBackCacheCapacityForTesting() >= 264
                );

                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());

                assertWalkCount(compiler, smallSql, 10);
                final int smallCap = compiler.getLeftJoinReadBackCacheCapacityForTesting();
                Assert.assertTrue("expected capacity in [24, 256], got " + smallCap, smallCap >= 24 && smallCap <= 256);

                compiler.clear();
                Assert.assertEquals(smallCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());
            }
        });
    }

    @Test
    public void testSubqueryUnionCteIsolationAndExceptionRecovery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 10), (3, 30)");

            // Two valid UNION ALL branches in one compile() call (no SqlOptimiser.clear() between branches):
            // each branch has 1 forward-referencing LEFT join before 2 RIGHT boundaries -> 2 walks total.
            final String validUnionSql = """
                    SELECT t0.k, r2.k rk
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    UNION ALL
                    SELECT t0.k, r2.k rk
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    CROSS JOIN t m1
                    RIGHT JOIN u r1 ON r1.k <= t0.k
                    RIGHT JOIN u r2 ON r2.k <= r1.k
                    ORDER BY 1, 2
                    """;
            final String validUnionRefSql = """
                    SELECT t0.k, r2.k rk
                    FROM t t0
                    JOIN t m1 ON m1.k = t0.k
                    LEFT JOIN u l1 ON l1.k = m1.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    UNION ALL
                    SELECT t0.k, r2.k rk
                    FROM t t0
                    CROSS JOIN t m1
                    LEFT JOIN u l1 ON l1.k = m1.k
                    RIGHT JOIN u r1 ON r1.k <= t0.k
                    RIGHT JOIN u r2 ON r2.k <= r1.k
                    ORDER BY 1, 2
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCount(compiler, validUnionSql, 2);
            }
            assertQuery(validUnionSql)
                    .noLeakCheck()
                    .returns("""
                            k\trk
                            null\t1
                            null\t3
                            null\t3
                            1\t1
                            1\t1
                            1\t1
                            2\t1
                            2\t1
                            """);
            assertSqlCursors(validUnionRefSql, validUnionSql);

            // Opposing read-back states at prefixIndex=1 across UNION ALL branches (no clear() between
            // branches): Branch 1 caches FALSE, Branch 2 has TRUE (cycle), and vice versa. optimiseJoins
            // processes every branch before codegen, so both directions must walk once per branch (2 walks)
            // without leaking cached state from Branch 1 into Branch 2.
            final String unionFalseThenTrue = """
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    UNION ALL
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k < m1.k
                    JOIN t m1 ON m1.k = l1.v
                    FULL JOIN u r1 ON r1.k < t0.k
                    FULL JOIN u r2 ON r2.k < r1.k
                    """;
            final String unionTrueThenFalse = """
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k < m1.k
                    JOIN t m1 ON m1.k = l1.v
                    FULL JOIN u r1 ON r1.k < t0.k
                    FULL JOIN u r2 ON r2.k < r1.k
                    UNION ALL
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCountOnError(compiler, unionFalseThenTrue, "Invalid column: m1.k", 2);
                assertWalkCountOnError(compiler, unionTrueThenFalse, "Invalid column: m1.k", 2);

                // Follow-up compile on the same pooled SqlCompilerImpl must recover cleanly.
                assertWalkCount(compiler, validUnionSql, 2);
            }

            // Nested subquery in FROM and CTE (3 independent join levels, 2 RIGHT boundaries each -> 3 walks).
            final String nestedAndCteSql = """
                    WITH cte AS (
                        SELECT t0.k, t0.v
                        FROM t t0
                        LEFT JOIN u l1 ON l1.k = m1.k
                        JOIN t m1 ON m1.k = t0.k
                        RIGHT JOIN u r1 ON r1.k = m1.k
                        RIGHT JOIN u r2 ON r2.k = r1.k
                    )
                    SELECT sub.k sk, r2.k rk
                    FROM (
                        SELECT t0.k, t0.v
                        FROM t t0
                        LEFT JOIN u l1 ON l1.k = m1.k
                        JOIN t m1 ON m1.k = t0.k
                        RIGHT JOIN u r1 ON r1.k = m1.k
                        RIGHT JOIN u r2 ON r2.k = r1.k
                    ) sub
                    LEFT JOIN cte l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = sub.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    ORDER BY 1, 2
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCount(compiler, nestedAndCteSql, 3);
            }
            assertQuery(nestedAndCteSql)
                    .noLeakCheck()
                    .returns("""
                            sk\trk
                            null\t3
                            1\t1
                            """);

            // Nested subquery with opposing read-back states: outer caches prefixIndex=1 -> FALSE,
            // inner FROM subquery has prefixIndex=1 -> TRUE (cycle). Must run 2 walks and reject inner.
            final String outerFalseInnerTrueSql = """
                    SELECT sub.k
                    FROM (
                        SELECT t0.k
                        FROM t t0
                        LEFT JOIN u l1 ON l1.k < m1.k
                        JOIN t m1 ON m1.k = l1.v
                        FULL JOIN u r1 ON r1.k < t0.k
                        FULL JOIN u r2 ON r2.k < r1.k
                    ) sub
                    LEFT JOIN u l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = sub.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertWalkCountOnError(compiler, outerFalseInnerTrueSql, "Invalid column: m1.k", 2);
                assertWalkCount(compiler, validUnionSql, 2);
            }

            // SqlException mid-compile on branch 2 after branch 1 populated leftJoinReadBackStates,
            // followed by a valid compile on the same pooled SqlCompilerImpl.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try {
                    Misc.free(compiler.compile("""
                            SELECT t0.k
                            FROM t t0
                            LEFT JOIN u l1 ON l1.k = m1.k
                            JOIN t m1 ON m1.k = t0.k
                            RIGHT JOIN u r1 ON r1.k = m1.k
                            RIGHT JOIN u r2 ON r2.k = r1.k
                            UNION ALL
                            SELECT t0.k
                            FROM t t0
                            LEFT JOIN u l1 ON l1.k = no_such_col
                            RIGHT JOIN u r1 ON r1.k = t0.k
                            """, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("expected Invalid column: no_such_col");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("Invalid column: no_such_col"));
                }

                // Follow-up compile on the same compiler must recover cleanly with exact walk count.
                assertWalkCount(compiler, validUnionSql, 2);
            }
        });
    }

    @Test
    public void testZeroCacheTouchWhenNoQualifyingForwardRefLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 10), (3, 30)");

            // Case 1: 20 backward-referencing LEFT joins + 20 RIGHT joins (maxRefIndex <= prefixIndex).
            StringBuilder backwardOnly = new StringBuilder("SELECT t0.k FROM t t0");
            for (int i = 1; i <= 20; i++) {
                backwardOnly.append(" LEFT JOIN t l").append(i)
                        .append(" ON l").append(i).append(".k = ")
                        .append(i == 1 ? "t0.k" : ("l" + (i - 1) + ".k"));
            }
            for (int j = 1; j <= 20; j++) {
                backwardOnly.append(" RIGHT JOIN t r").append(j)
                        .append(" ON r").append(j).append(".k = ")
                        .append(j == 1 ? "l20.k" : ("r" + (j - 1) + ".k"));
            }

            // Case 2: 20 forward-referencing LEFT joins with NO RIGHT/FULL boundaries.
            StringBuilder noOuterBoundary = new StringBuilder("SELECT t0.k FROM t t0");
            for (int i = 1; i <= 20; i++) {
                noOuterBoundary.append(" LEFT JOIN t l").append(i).append(" ON l").append(i).append(".k = m").append(i).append(".k")
                        .append(" JOIN t m").append(i).append(" ON m").append(i).append(".k = ")
                        .append(i == 1 ? "t0.k" : ("m" + (i - 1) + ".k"));
            }

            // Case 3: Forward-referencing INNER join before RIGHT joins (maxRefIndex > prefixIndex, !isLeftJoin).
            final String forwardInnerOnly = """
                    SELECT t0.k, r2.k rk
                    FROM t t0
                    JOIN t m1 ON m1.k = m2.k
                    JOIN t m2 ON m2.k = t0.k
                    RIGHT JOIN u r1 ON r1.k = m2.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    ORDER BY 1, 2
                    """;

            // Case 4: LEFT join referencing past lastReadableIndex (across a barrier) -> maxRefIndex > lastReadableIndex
            // short-circuits before isReadByLaterModelItReads() and never initializes the cache.
            final String pastLastReadable = """
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN t l1 ON l1.k = r1.k
                    RIGHT JOIN u r1 ON r1.k = t0.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    """;

            // Case 5: Movable keyless LEFT join (CROSS LEFT) before RIGHT join (else-if movableLeftJoins branch).
            final String movableKeylessLeft = """
                    SELECT t0.k, l1.k lk, r1.k rk
                    FROM t t0
                    LEFT JOIN t l1 ON l1.v >= t0.v
                    RIGHT JOIN u r1 ON r1.k = t0.k
                    ORDER BY 1, 2, 3
                    """;

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCap = compiler.getLeftJoinReadBackCacheCapacityForTesting();
                Assert.assertEquals(16, initialCap);

                assertWalkCount(compiler, backwardOnly.toString(), 0);
                Assert.assertEquals(initialCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());

                assertWalkCount(compiler, noOuterBoundary.toString(), 0);
                Assert.assertEquals(initialCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());

                assertWalkCount(compiler, forwardInnerOnly, 0);
                Assert.assertEquals(initialCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());

                assertWalkCountOnError(compiler, pastLastReadable, "could not determine join order for this table", 0);
                Assert.assertEquals(initialCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());

                assertWalkCount(compiler, movableKeylessLeft, 0);
                Assert.assertEquals(initialCap, compiler.getLeftJoinReadBackCacheCapacityForTesting());
            }

            assertQuery(movableKeylessLeft)
                    .noLeakCheck()
                    .returns("""
                            k\tlk\trk
                            null\tnull\t3
                            1\t1\t1
                            1\t2\t1
                            """);
        });
    }

    private static void assertWalkCount(SqlCompilerImpl compiler, String sql, long expectedWalks) throws SqlException {
        final long before = compiler.getLeftJoinReadBackWalksForTesting();
        final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
        final long walks = compiler.getLeftJoinReadBackWalksForTesting() - before;
        Misc.free(factory);
        Assert.assertEquals(expectedWalks, walks);
    }

    private static void assertWalkCountOnError(
            SqlCompilerImpl compiler,
            String sql,
            String expectedMessage,
            long expectedWalks
    ) {
        final long before = compiler.getLeftJoinReadBackWalksForTesting();
        try {
            Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
            Assert.fail("expected SqlException containing: " + expectedMessage);
        } catch (SqlException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
        }
        final long walks = compiler.getLeftJoinReadBackWalksForTesting() - before;
        Assert.assertEquals(expectedWalks, walks);
    }

    // L forward-referencing LEFT joins paired with chained INNER joins (each reading previous l_{i-1}),
    // followed by R RIGHT/FULL boundaries (compiles on master too when op is "=" or "<=").
    private static String buildChainMQuery(int leftCount, int rightCount, String joinKw, String op) {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT t0.k FROM t t0");
        for (int i = 1; i <= leftCount; i++) {
            sb.append(" LEFT JOIN t l").append(i).append(" ON l").append(i).append(".k = m").append(i).append(".k");
            sb.append(" JOIN t m").append(i).append(" ON m").append(i).append(".k = ");
            if (i == 1) {
                sb.append("t0.k");
            } else {
                sb.append("m").append(i - 1).append(".k AND m").append(i).append(".v >= l").append(i - 1).append(".v");
            }
        }
        for (int j = 1; j <= rightCount; j++) {
            sb.append(' ').append(joinKw).append(" JOIN t r").append(j)
                    .append(" ON r").append(j).append(".k ").append(op).append(' ')
                    .append(j == 1 ? ("m" + leftCount + ".k") : ("r" + (j - 1) + ".k"));
        }
        return sb.toString();
    }

    // L forward-referencing LEFT joins paired with CROSS joins, followed by R non-equi RIGHT joins.
    private static String buildCrossNonEquiQuery(int leftCount, int rightCount) {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT t0.k FROM t t0");
        for (int i = 1; i <= leftCount; i++) {
            sb.append(" LEFT JOIN t l").append(i).append(" ON l").append(i).append(".k = m").append(i).append(".k");
            if (i > 1) {
                sb.append(" AND l").append(i).append(".v >= l").append(i - 1).append(".v");
            }
            sb.append(" CROSS JOIN t m").append(i);
        }
        for (int j = 1; j <= rightCount; j++) {
            sb.append(" RIGHT JOIN t r").append(j)
                    .append(" ON r").append(j).append(".k <= ")
                    .append(j == 1 ? ("l" + leftCount + ".k") : ("r" + (j - 1) + ".k"));
        }
        return sb.toString();
    }
}
