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
 * Verifies lazy per-model memoization of {@code isForwardReferencingOuterJoin()} inside
 * {@code SqlOptimiser.attachImpliedOuterJoinKeys()}, reuse of {@code tempIntHashSet},
 * per-level isolation across sub-queries/UNIONs and exceptions, and shrink-on-clear bounds.
 */
public class ForwardRefOuterJoinMemoTest extends AbstractCairoTest {

    @Test
    public void testNonEquiOuterAndFilteredInnerJoinOrderingEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r1 (k INT, x INT)");
            execute("CREATE TABLE l1 (k INT, x INT)");
            execute("CREATE TABLE r2 (k INT, x INT)");
            execute("CREATE TABLE m (k INT, x INT)");
            execute("CREATE TABLE l2 (k INT, x INT)");
            execute("CREATE TABLE q (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES (1, 10, '2024-01-01T00:00:02.000000Z'), (2, 20, '2024-01-01T00:00:04.000000Z')");
            execute("INSERT INTO r1 VALUES (1, 5), (2, 25)");
            execute("INSERT INTO l1 VALUES (1, 1), (2, 100)");
            execute("INSERT INTO r2 VALUES (1, 2), (2, 30)");
            execute("INSERT INTO m VALUES (1, 10), (2, 20), (3, 30)");
            execute("INSERT INTO l2 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO q VALUES (1, 7, '2024-01-01T00:00:01.000000Z'), (2, 9, '2024-01-01T00:00:03.000000Z')");

            // 1. firstPredicateBoundary < sourceIndex < originIndex with a second boundary in [sourceIndex, originIndex):
            //    r1 (idx 1) < l1 (idx 2) < r2 (idx 3) < m (idx 4), where m filters l1.x > 0.
            final String betweenBoundaries = "SELECT a.k ak, r1.k r1k, l1.k l1k, r2.k r2k, m.k mk "
                    + "FROM a RIGHT JOIN r1 ON r1.x > a.x LEFT JOIN l1 ON l1.k = r1.k "
                    + "RIGHT JOIN r2 ON r2.x > l1.x JOIN m ON m.k = r2.k AND l1.x > 0 ORDER BY 1, 2, 3, 4, 5";
            final String betweenBoundariesNested = "SELECT p.ak, p.r1k, p.l1k, p.r2k, m.k mk FROM ("
                    + "SELECT p1.ak, p1.r1k, p1.l1k, p1.l1x, r2.k r2k FROM ("
                    + "SELECT p0.ak, p0.r1k, l1.k l1k, l1.x l1x FROM ("
                    + "SELECT a.k ak, r1.k r1k FROM a RIGHT JOIN r1 ON r1.x > a.x) p0 "
                    + "LEFT JOIN l1 ON l1.k = p0.r1k) p1 "
                    + "RIGHT JOIN r2 ON r2.x > p1.l1x) p "
                    + "JOIN m ON m.k = p.r2k AND p.l1x > 0 ORDER BY 1, 2, 3, 4, 5";
            assertQuery(betweenBoundaries)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tl1k\tr2k\tmk
                            null\t1\t1\t1\t1
                            null\t1\t1\t2\t2
                            """);
            assertQuery(betweenBoundariesNested)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tl1k\tr2k\tmk
                            null\t1\t1\t1\t1
                            null\t1\t1\t2\t2
                            """);

            // 2. firstPredicateBoundary < sourceIndex < originIndex with NO boundary in [sourceIndex, originIndex):
            //    r1 (idx 1) < l1 (idx 2) < m (idx 3), where m filters l1.x > 0.
            final String noBoundaryBetween = "SELECT a.k ak, r1.k r1k, l1.k l1k, m.k mk "
                    + "FROM a RIGHT JOIN r1 ON r1.x > a.x LEFT JOIN l1 ON l1.k = r1.k "
                    + "JOIN m ON m.k = r1.k AND l1.x > 0 ORDER BY 1, 2, 3, 4";
            assertQuery(noBoundaryBetween)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tl1k\tmk
                            null\t1\t1\t1
                            1\t2\t2\t2
                            2\t2\t2\t2
                            """);

            // 3. constrainOuterJoinsAfterExpressionParents interaction: filtered INNER join m behind non-equi r1,
            //    followed by LEFT JOIN l2 with derived outer-join expression referencing m and a.
            final String exprParentQuery = "SELECT a.k ak, r1.k r1k, m.k mk, l2.k l2k "
                    + "FROM a RIGHT JOIN r1 ON r1.x > a.x JOIN m ON m.k = r1.k AND m.x > 0 "
                    + "LEFT JOIN l2 ON l2.k = m.k AND l2.k = a.k ORDER BY 1, 2, 3, 4";
            assertQuery(exprParentQuery)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tmk\tl2k
                            null\t1\t1\tnull
                            1\t2\t2\tnull
                            2\t2\t2\t2
                            """);

            // 4. sourceIndex > originIndex (forward-referencing INNER ON filter) crossing a later boundary r2.
            final String forwardSourceQuery = "SELECT a.k ak, r1.k r1k, m.k mk, r2.k r2k, l2.k l2k "
                    + "FROM a RIGHT JOIN r1 ON r1.x > a.x JOIN m ON m.k = r1.k AND l2.x > 0 "
                    + "RIGHT JOIN r2 ON r2.x > m.x JOIN l2 ON l2.k = r2.k ORDER BY 1, 2, 3, 4, 5";
            assertQuery(forwardSourceQuery)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tmk\tr2k\tl2k
                            null\tnull\tnull\t1\t1
                            null\t1\t1\t2\t2
                            1\t2\t2\t2\t2
                            2\t2\t2\t2\t2
                            """);

            // 5. timeSeriesJoinsAhead (ASOF JOIN runs ahead of non-equi RIGHT JOIN) combined with filtered INNER JOIN.
            final String timeSeriesAheadQuery = "SELECT a.k ak, r1.k r1k, q.v qv, m.k mk "
                    + "FROM a RIGHT JOIN r1 ON r1.x > a.x ASOF JOIN q ON (q.k = a.k) "
                    + "JOIN m ON m.k = r1.k AND q.v > 0 ORDER BY 1, 2, 3, 4";
            final String timeSeriesAheadNested = "SELECT p.ak, p.r1k, p.qv, m.k mk FROM ("
                    + "SELECT p0.ak, p0.qv, r1.k r1k FROM ("
                    + "SELECT a.k ak, a.x ax, q.v qv FROM a ASOF JOIN q ON (q.k = a.k)) p0 "
                    + "RIGHT JOIN r1 ON r1.x > p0.ax) p "
                    + "JOIN m ON m.k = p.r1k AND p.qv > 0 ORDER BY 1, 2, 3, 4";
            assertQuery(timeSeriesAheadQuery)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tqv\tmk
                            1\t2\t7\t2
                            2\t2\t9\t2
                            """);
            assertQuery(timeSeriesAheadNested)
                    .noLeakCheck()
                    .returns("""
                            ak\tr1k\tqv\tmk
                            1\t2\t7\t2
                            2\t2\t9\t2
                            """);
        });
    }

    @Test
    public void testMidLoopDependencyEdgeStillChecksPriorForwardRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k1 INT, k2 INT, x INT)");
            execute("CREATE TABLE p (k1 INT, y INT)");
            execute("CREATE TABLE b (k1 INT, k2 INT, u INT)");
            execute("CREATE TABLE c (k INT)");

            // `p` (idx 1) is a forward-referencing LEFT JOIN (`p.y < c.k`), NOT a RIGHT/FULL join and
            // NOT referenced in `b`'s ON clause (`a.x > b.u`).
            // First WHERE equality (`p.k1 = b.k1`) links `p -> b` via linkDependencies(parent, 1, 2).
            // Second WHERE equality (`a.k2 = b.k2`) now sees `p.getDependencies().contains(2) == true`
            // and MUST check `isForwardReferencingOuterJoin(parent, 1)`, catching `p`'s forward ref.
            assertQuery("""
                    SELECT a.k1, b.k2
                    FROM a
                    LEFT JOIN p ON p.y < c.k
                    LEFT JOIN b ON a.x > b.u
                    JOIN c ON a.k1 = c.k
                    WHERE p.k1 = b.k1 AND a.k2 = b.k2
                    """)
                    .noLeakCheck()
                    .failsWith("Invalid column: c.k");
        });
    }

    @Test
    public void testSubqueryAndUnionLevelIsolationAndExceptionRecovery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT, k INT)");
            execute("INSERT INTO a VALUES (4, 1, 1), (5, 2, 2)");
            execute("CREATE TABLE d (y INT, v INT, k INT)");
            execute("INSERT INTO d VALUES (4, 3, 1), (9, 1, 2)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 2), (3, 2, 1)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (2)");

            // Two UNION ALL branches in the same optimise() call (no SqlOptimiser.clear() between branches):
            // Branch 1 caches p=1 (d) -> FALSE and promotes b.
            // Branch 2 has p=1 (d) forward-referencing c (d.y = c.k), which MUST NOT read Branch 1's cached FALSE.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try {
                    Misc.free(compiler.compile("""
                            SELECT a.x, b.x AS bx
                            FROM a
                            RIGHT JOIN d ON d.y = a.x AND d.v > 0
                            LEFT JOIN b ON a.x > b.u
                            WHERE a.k = b.k
                            UNION ALL
                            SELECT a.x, b.x AS bx
                            FROM a
                            RIGHT JOIN d ON d.y = c.k
                            LEFT JOIN b ON a.x > b.u
                            JOIN c ON a.w = c.k AND b.k = c.k
                            """, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("expected Invalid column: c.k");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("Invalid column: c.k"));
                }

                // Follow-up compile on the SAME pooled SqlCompilerImpl must recover cleanly and promote implied key.
                assertQuery("""
                        SELECT a.x ax, d.y dy, b.x bx
                        FROM a
                        RIGHT JOIN d ON d.y = a.x AND d.v > 0
                        LEFT JOIN b ON a.x > b.u
                        WHERE a.k = b.k
                        ORDER BY 1, 2, 3
                        """)
                        .noLeakCheck()
                        .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns("""
                                ax\tdy\tbx
                                null\t9\tnull
                                4\t4\t2
                                """);

                // Nested subquery inside FROM with independent join levels (both valid, both promoted).
                assertQuery("""
                        SELECT sub.ax, b.x bx
                        FROM (
                            SELECT a.x ax, a.k ak
                            FROM a
                            RIGHT JOIN d ON d.y = a.x AND d.v > 0
                            LEFT JOIN b ON a.x > b.u
                            WHERE a.k = b.k AND a.x IS NOT NULL
                        ) sub
                        RIGHT JOIN d ON d.y = sub.ax AND d.v > 0
                        LEFT JOIN b ON sub.ax > b.u
                        WHERE sub.ak = b.k AND sub.ax IS NOT NULL
                        ORDER BY 1, 2
                        """)
                        .noLeakCheck()
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                ax\tbx
                                4\t2
                                """);
            }
        });
    }


    @Test
    public void testNonEquiOuterJoinWithAmbiguousUncheckedOnAndKeylessFilteredInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, shared INT)");
            execute("CREATE TABLE b (k INT, shared INT)");
            execute("CREATE TABLE r (k INT, y INT)");
            execute("CREATE TABLE c (k INT, y INT)");
            execute("INSERT INTO a VALUES (1, 10)");
            execute("INSERT INTO b VALUES (1, 20)");
            execute("INSERT INTO r VALUES (1, 15), (2, 5)");
            execute("INSERT INTO c VALUES (1, 5), (2, 0)");

            // `r` is a non-equi RIGHT JOIN whose ON clause references unqualified `shared` present in both `a` and `b`.
            // `c` is a keyless filtered INNER JOIN (homogenized to JOIN_CROSS with no dependents), so Loop 2 sees no
            // consumer after `r` and does not probe `r` with isForwardReferencingOuterJoin(). Loop 3 must use
            // collectReferencedJoinModels() with tempIntHashSet (not isForwardReferencingOuterJoin() and not
            // intHashSetPool.next()), so it neither throws Ambiguous column nor inflates intHashSetPool.
            final String sql = "SELECT a.k, r.k rk, c.y FROM a LEFT JOIN b ON a.k = b.k RIGHT JOIN r ON r.y > shared JOIN c ON c.y > 0 AND c.y < 10 ORDER BY 1, 2, 3";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
// [pr7674-only]                 final long before = compiler.getForwardRefOuterJoinChecksForTesting();
                Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(0, compiler.getForwardRefOuterJoinChecksForTesting() - before);
// [pr7674-only]                 Assert.assertTrue("expected bounded intHashSetPool pos, got " + compiler.getIntHashSetPoolPosForTesting(),
// [pr7674-only]                         compiler.getIntHashSetPoolPosForTesting() <= 16);
// [pr7674-only]                 Assert.assertEquals(0, compiler.getOrderingEdgeListSizeForTesting());
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            k\trk\ty
                            null\t2\t5
                            1\t1\t5
                            """);
        });
    }
}
