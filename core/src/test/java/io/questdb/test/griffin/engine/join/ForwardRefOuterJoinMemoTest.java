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
    public void testLazyCacheAvoidsEagerValidationOfUncheckedLaterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT, shared INT)");
            execute("CREATE TABLE b (k INT, x INT, shared INT)");
            execute("CREATE TABLE c (k INT, x INT, y INT)");
            execute("INSERT INTO a VALUES (1, 10, 5)");
            execute("INSERT INTO b VALUES (1, 20, 5)");
            execute("INSERT INTO c VALUES (1, 30, 5)");

            // `b` is at slaveIdx=1, so attachImpliedOuterJoinKeys() checks 0 prior models (p < 1 is empty).
            // `c` at p=2 has an unqualified column `shared` present in both `a` and `b`.
            // QuestDB resolves `shared` at codegen time without error, whereas eager precomputation of
            // isForwardReferencingOuterJoin(parent, 2) via LiteralCollector would throw Ambiguous column.
            // Lazy per-p memoization never probes p=2 and keeps the query valid.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long before = compiler.getForwardRefOuterJoinChecksForTesting();
                Misc.free(compiler.compile(
                        "SELECT a.k FROM a LEFT JOIN b ON a.x < b.x LEFT JOIN c ON c.y < shared WHERE a.k = b.k",
                        sqlExecutionContext
                ).getRecordCursorFactory());
                Assert.assertEquals(0, compiler.getForwardRefOuterJoinChecksForTesting() - before);
            }
        });
    }

    @Test
    public void testLinearForwardRefChecksAndZeroPoolChurn() throws Exception {
        assertMemoryLeak(() -> {
            StringBuilder ddl = new StringBuilder();
            for (int t = 0; t < 21; t++) {
                ddl.setLength(0);
                ddl.append("CREATE TABLE t").append(t).append(" (x INT, k INT");
                for (int c = 0; c < 40; c++) {
                    ddl.append(", c").append(c).append(" INT");
                }
                ddl.append(")");
                execute(ddl.toString());
            }

            // 10 keyed RIGHT joins (with extra ON filter so outerJoinExpressionClause != null)
            // + 10 keyless LEFT joins, 400 distinct cross-table WHERE equalities.
            // Without memoization, attachImpliedOuterJoinKeys() calls isForwardReferencingOuterJoin()
            // 4,360 times and acquires 4,360 IntHashSets from intHashSetPool.
            StringBuilder sql = new StringBuilder("SELECT count(*) FROM t0");
            for (int i = 1; i <= 10; i++) {
                sql.append(" RIGHT OUTER JOIN t").append(i)
                        .append(" ON t").append(i - 1).append(".k = t").append(i).append(".k")
                        .append(" AND t").append(i - 1).append(".c0 < t").append(i).append(".c0");
            }
            for (int i = 11; i <= 20; i++) {
                sql.append(" LEFT OUTER JOIN t").append(i)
                        .append(" ON t0.x < t").append(i).append(".x");
            }
            sql.append(" WHERE ");
            boolean first = true;
            for (int i = 11; i <= 20; i++) {
                for (int c = 0; c < 40; c++) {
                    if (!first) {
                        sql.append(" AND ");
                    }
                    first = false;
                    sql.append("t0.c").append(c).append(" = t").append(i).append(".c").append(c);
                }
            }

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long before = compiler.getForwardRefOuterJoinChecksForTesting();
                final RecordCursorFactory f = compiler.compile(sql.toString(), sqlExecutionContext).getRecordCursorFactory();
                final long checks = compiler.getForwardRefOuterJoinChecksForTesting() - before;
                final int poolPos = compiler.getIntHashSetPoolPosForTesting();
                Misc.free(f);

                // At most one check per distinct prior model (10 RIGHT + 9 LEFT = 19), NOT 4,360.
                Assert.assertEquals(19, checks);
                // isForwardReferencingOuterJoin() reuses tempIntHashSet instead of draining intHashSetPool.
                Assert.assertTrue("expected bounded intHashSetPool pos, got " + poolPos, poolPos <= 16);

                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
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
    public void testShrinksOversizedCacheOnClearAndReusesBelowCap() throws Exception {
        assertMemoryLeak(() -> {
            for (int t = 0; t < 270; t++) {
                execute("CREATE TABLE w" + t + " (x INT, k INT)");
            }

            // 270 tables (> 256 cap): triggers forwardRefOuterJoins growth past FORWARD_REF_CACHE_MAX_RETAINED_CAPACITY.
            StringBuilder wideSql = new StringBuilder("SELECT count(*) FROM w0");
            for (int i = 1; i <= 260; i++) {
                wideSql.append(" RIGHT OUTER JOIN w").append(i)
                        .append(" ON w").append(i - 1).append(".k = w").append(i).append(".k")
                        .append(" AND w").append(i - 1).append(".x < w").append(i).append(".x");
            }
            for (int i = 261; i < 270; i++) {
                wideSql.append(" LEFT OUTER JOIN w").append(i)
                        .append(" ON w0.x < w").append(i).append(".x");
            }
            wideSql.append(" WHERE w0.k = w261.k AND w0.k = w262.k");

            // 20 tables (<= 256 cap): stays below cap and reuses buffer across clear().
            StringBuilder smallSql = new StringBuilder("SELECT count(*) FROM w0");
            for (int i = 1; i <= 10; i++) {
                smallSql.append(" RIGHT OUTER JOIN w").append(i)
                        .append(" ON w").append(i - 1).append(".k = w").append(i).append(".k")
                        .append(" AND w").append(i - 1).append(".x < w").append(i).append(".x");
            }
            for (int i = 11; i < 20; i++) {
                smallSql.append(" LEFT OUTER JOIN w").append(i)
                        .append(" ON w0.x < w").append(i).append(".x");
            }
            smallSql.append(" WHERE w0.k = w11.k AND w0.k = w12.k");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCap = compiler.getForwardRefOuterJoinCacheCapacityForTesting();
                Assert.assertEquals(16, initialCap);

                Misc.free(compiler.compile(wideSql.toString(), sqlExecutionContext).getRecordCursorFactory());
                Assert.assertTrue(compiler.getForwardRefOuterJoinCacheCapacityForTesting() >= 270);

                compiler.clear();
                Assert.assertEquals(initialCap, compiler.getForwardRefOuterJoinCacheCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                Misc.free(compiler.compile(smallSql.toString(), sqlExecutionContext).getRecordCursorFactory());
                final int smallCap = compiler.getForwardRefOuterJoinCacheCapacityForTesting();
                Assert.assertTrue(smallCap >= 20 && smallCap <= 256);

                compiler.clear();
                Assert.assertEquals(smallCap, compiler.getForwardRefOuterJoinCacheCapacityForTesting());
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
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
    public void testZeroCacheTouchOnPureEquiPriorsAndNonQualifyingWhere() throws Exception {
        assertMemoryLeak(() -> {
            for (int t = 0; t < 40; t++) {
                execute("CREATE TABLE t" + t + " (x INT, k INT)");
            }

            // Case 1: 20 pure equi-keyed RIGHT joins (outerJoinExpressionClause == null) + 19 keyless LEFT joins
            // with cross-table WHERE equalities. The null-clause fast path avoids initializing forwardRefOuterJoins.
            StringBuilder pureEquiPriors = new StringBuilder("SELECT count(*) FROM t0");
            for (int i = 1; i <= 20; i++) {
                pureEquiPriors.append(" RIGHT OUTER JOIN t").append(i)
                        .append(" ON t").append(i - 1).append(".k = t").append(i).append(".k");
            }
            pureEquiPriors.append(" LEFT OUTER JOIN t21 ON t0.x < t21.x WHERE t0.k = t21.k");

            // Case 2: 20 keyless RIGHT joins + 19 keyless LEFT joins, 100 ordinary range WHERE predicates (0 cross-table eq).
            StringBuilder ordinaryWhere = new StringBuilder("SELECT count(*) FROM t0");
            for (int i = 1; i <= 20; i++) {
                ordinaryWhere.append(" RIGHT OUTER JOIN t").append(i)
                        .append(" ON t").append(i - 1).append(".x < t").append(i).append(".x");
            }
            for (int i = 21; i < 40; i++) {
                ordinaryWhere.append(" LEFT OUTER JOIN t").append(i)
                        .append(" ON t0.x < t").append(i).append(".x");
            }
            ordinaryWhere.append(" WHERE ");
            for (int w = 0; w < 100; w++) {
                if (w > 0) {
                    ordinaryWhere.append(" AND ");
                }
                ordinaryWhere.append("t").append(w % 40).append(".x > ").append(w);
            }

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCap = compiler.getForwardRefOuterJoinCacheCapacityForTesting();
                Assert.assertEquals(16, initialCap);

                final long b1 = compiler.getForwardRefOuterJoinChecksForTesting();
                Misc.free(compiler.compile(pureEquiPriors.toString(), sqlExecutionContext).getRecordCursorFactory());
                Assert.assertEquals(0, compiler.getForwardRefOuterJoinChecksForTesting() - b1);
                // Cache was never even initialized/grown past initial capacity (16) despite 22 tables.
                Assert.assertEquals(initialCap, compiler.getForwardRefOuterJoinCacheCapacityForTesting());

                Misc.free(compiler.compile(ordinaryWhere.toString(), sqlExecutionContext).getRecordCursorFactory());
                // attachImpliedOuterJoinKeys() never initialized forwardRefOuterJoins despite 40 tables.
                Assert.assertEquals(initialCap, compiler.getForwardRefOuterJoinCacheCapacityForTesting());
            }
        });
    }
}
