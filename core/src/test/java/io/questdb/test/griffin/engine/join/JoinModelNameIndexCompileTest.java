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
 * Verifies the per-level adaptive join-model column-name index in {@code SqlOptimiser}:
 * <ul>
 *     <li>Long LEFT, RIGHT, FULL, and INNER join chains with unqualified ON names scale linearly
 *     in aliasToColumnMap scans rather than quadratically, both on narrow and wide tables and
 *     with multiple unqualified literals per ON clause.</li>
 *     <li>Qualified chains, small joins, and wide-table joins with sparse unqualified literals
 *     never build the index (zero overhead on non-target workloads).</li>
 *     <li>Exact semantic equivalence with the linear scans for outer-join ON qualification
 *     (shared with later tables, 3+ holders, forward references, ambiguous-in-scope, last join),
 *     Unicode case-insensitive and quoted dot-containing identifiers, SqlException cleanup,
 *     nested/UNION levels, moveWhereInsideSubQueries null-extension checks, and shrink-on-clear
 *     capacity bounds on pooled compilers.</li>
 * </ul>
 */
public class JoinModelNameIndexCompileTest extends AbstractCairoTest {

    @Test
    public void testAmbiguousAndInvalidUnqualifiedColumnsCleanUpIndexState() throws Exception {
        assertMemoryLeak(() -> {
            createUniqueTables(80);
            // Add extra tables that share column name `dup` in scope before the failing join
            execute("CREATE TABLE d0 (dup INT, dk0 INT)");
            execute("CREATE TABLE d1 (dup INT, dk1 INT)");
            execute("CREATE TABLE d2 (dk2 INT)");

            final StringBuilder ambig = new StringBuilder("SELECT count(*) FROM t0");
            for (int i = 1; i < 70; i++) {
                ambig.append(" LEFT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }
            ambig.append(" LEFT JOIN d0 ON dk0 = c69")
                    .append(" LEFT JOIN d1 ON dk1 = dk0")
                    .append(" LEFT JOIN d2 ON dk2 = dup");

            final StringBuilder invalid = new StringBuilder("SELECT count(*) FROM t0");
            for (int i = 1; i < 75; i++) {
                invalid.append(" LEFT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }
            invalid.append(" LEFT JOIN t75 ON c75 = no_such_col");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try {
                    Misc.free(compiler.compile(ambig.toString(), sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("expected Ambiguous column");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("Ambiguous column"));
                }
                // finally block must have released the active level so a follow-up compile succeeds cleanly
                compileAndMeasure(compiler, unqualifiedChain(80, "LEFT JOIN"));

                try {
                    Misc.free(compiler.compile(invalid.toString(), sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("expected Invalid column");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("Invalid column"));
                }
                compileAndMeasure(compiler, unqualifiedChain(80, "LEFT JOIN"));

                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
        });
    }

    @Test
    public void testIndexShrinksAfterLargeQueryAndReusesBelowThreshold() throws Exception {
        assertMemoryLeak(() -> {
            createUniqueTables(200);
            // Duplicate-heavy tables: 200 distinct shared names across 200 pairs -> duplicates IntList > 256 ints
            for (int i = 0; i < 200; i++) {
                execute("CREATE TABLE dup_a" + i + " (k_a" + i + " INT, s" + i + " INT)");
                execute("CREATE TABLE dup_b" + i + " (k_b" + i + " INT, s" + i + " INT)");
            }

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int initialCapacity = compiler.getJoinModelNameIndexCapacityForTesting();

                // Compile > 128 distinct columns so the map rehashes above initial retained capacity,
                // and verify it shrinks back on scope exit.
                final long[] large = compileAndMeasure(compiler, unqualifiedChain(200, "FULL JOIN"));
                Assert.assertEquals(1, large[0]);
                Assert.assertEquals(initialCapacity, compiler.getJoinModelNameIndexCapacityForTesting());

                // Compile with 200 duplicate column names (400 ints in duplicates list > 256) and verify shrink.
                final StringBuilder dupSql = new StringBuilder("SELECT count(*) FROM dup_a0");
                for (int i = 1; i < 200; i++) {
                    dupSql.append(" LEFT JOIN dup_a").append(i).append(" ON k_a").append(i).append(" = k_a").append(i - 1);
                }
                for (int i = 0; i < 200; i++) {
                    dupSql.append(" LEFT JOIN dup_b").append(i).append(" ON k_b").append(i).append(" = k_a").append(i);
                }
                final long[] dupStats = compileAndMeasure(compiler, dupSql.toString());
                Assert.assertEquals(1, dupStats[0]);
                Assert.assertEquals(initialCapacity, compiler.getJoinModelNameIndexCapacityForTesting());

                // Repeated compiles below the 128-key threshold reuse the retained map cleanly.
                for (int i = 0; i < 3; i++) {
                    final long[] small = compileAndMeasure(compiler, unqualifiedChain(90, "LEFT JOIN"));
                    Assert.assertEquals(1, small[0]);
                    Assert.assertEquals(initialCapacity, compiler.getJoinModelNameIndexCapacityForTesting());
                }

                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
        });
    }

    @Test
    public void testLinearModelScansOnLongOuterAndInnerJoinChains() throws Exception {
        assertMemoryLeak(() -> {
            createUniqueTables(160);
            execute("INSERT INTO t0 VALUES (1)");
            for (int i = 1; i < 160; i++) {
                execute("INSERT INTO t" + i + " VALUES (1)");
            }

            final String[] joinTypes = {"LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "JOIN"};
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String jt : joinTypes) {
                    final long[] small = compileAndMeasure(compiler, unqualifiedChain(80, jt));
                    final long[] large = compileAndMeasure(compiler, unqualifiedChain(160, jt));
                    Assert.assertEquals(jt + " small must build index once", 1, small[0]);
                    Assert.assertEquals(jt + " large must build index once", 1, large[0]);
                    Assert.assertTrue(
                            jt + " model scans must grow linearly: 80 tables=" + small[1] + ", 160 tables=" + large[1],
                            large[1] < 3 * small[1]
                    );
                }
            }

            for (String jt : joinTypes) {
                assertQuery(unqualifiedChain(160, jt))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                1
                                """);
            }
        });
    }

    @Test
    public void testLinearModelScansOnWideTablesWithUnqualifiedChain() throws Exception {
        assertMemoryLeak(() -> {
            createWideTables(160, 10);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long[] small = compileAndMeasure(compiler, wideUnqualifiedChain(80, "FULL JOIN", false));
                final long[] large = compileAndMeasure(compiler, wideUnqualifiedChain(160, "FULL JOIN", false));
                Assert.assertEquals(1, small[0]);
                Assert.assertEquals(1, large[0]);
                Assert.assertTrue(
                        "wide unqualified chain scans must grow linearly: 80 tables=" + small[1] + ", 160 tables=" + large[1],
                        large[1] < 3 * small[1]
                );
            }
        });
    }

    @Test
    public void testLinearModelScansWithFourUnqualifiedLiteralsPerOnClause() throws Exception {
        assertMemoryLeak(() -> {
            createWideTables(160, 2);
            for (int i = 0; i < 160; i++) {
                execute("INSERT INTO w" + i + " VALUES (1, " + (1000 - i) + ")");
            }

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String jt : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                    final long[] small = compileAndMeasure(compiler, wideUnqualifiedChain(80, jt, true));
                    final long[] large = compileAndMeasure(compiler, wideUnqualifiedChain(160, jt, true));
                    Assert.assertEquals(jt + " 4-lit small build", 1, small[0]);
                    Assert.assertEquals(jt + " 4-lit large build", 1, large[0]);
                    Assert.assertTrue(
                            jt + " 4-lit scans must grow linearly: 80 tables=" + small[1] + ", 160 tables=" + large[1],
                            large[1] < 3 * small[1]
                    );
                }
            }

            assertQuery(wideUnqualifiedChain(160, "LEFT JOIN", true))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);
        });
    }

    @Test
    public void testMoveWhereInsideSubQueriesNullExtensionUsesIndex() throws Exception {
        assertMemoryLeak(() -> {
            createUniqueTables(100);
            execute("INSERT INTO t0 VALUES (1), (2)");
            for (int i = 1; i < 100; i++) {
                execute("INSERT INTO t" + i + " VALUES (1)");
            }

            final StringBuilder inner = new StringBuilder("SELECT c0, c99 FROM t0");
            for (int i = 1; i < 100; i++) {
                inner.append(" RIGHT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }
            final String sql = "SELECT count(*) FROM (" + inner + ") WHERE c0 > 0";

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long[] stats = compileAndMeasure(compiler, sql);
                Assert.assertTrue("index should build for inner 100-table level", stats[0] >= 1);
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);
        });
    }

    @Test
    public void testNestedSubqueriesAndUnionLevelsDoNotBleedIndexState() throws Exception {
        assertMemoryLeak(() -> {
            createUniqueTables(80);
            for (int i = 0; i < 80; i++) {
                execute("CREATE TABLE u" + i + " (d" + i + " INT)");
                execute("INSERT INTO t" + i + " VALUES (1)");
                execute("INSERT INTO u" + i + " VALUES (1)");
            }

            final StringBuilder sub1 = new StringBuilder("SELECT c0 AS k, c79 AS v FROM t0");
            for (int i = 1; i < 80; i++) {
                sub1.append(" LEFT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }

            final StringBuilder sub2 = new StringBuilder("SELECT d0 AS k, d79 AS v FROM u0");
            for (int i = 1; i < 80; i++) {
                sub2.append(" LEFT JOIN u").append(i).append(" ON d").append(i).append(" = d").append(i - 1);
            }

            final String sql = "SELECT count(*) FROM ((" + sub1 + ") UNION ALL (" + sub2 + "))";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long[] stats = compileAndMeasure(compiler, sql);
                Assert.assertEquals("each union branch should build its own index once", 2, stats[0]);
            }

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
        });
    }

    @Test
    public void testOuterJoinOnNameQualificationBoundaryAmbiguousAtJoinIndex() throws Exception {
        assertMemoryLeak(() -> {
            // 8 narrow tables (totalCols = 10 or 11 <= 64, buildThreshold = 64).
            // The 4 preceding unqualified LEFT JOINs (t1..t3, b_prev) perform 4 * 2 * 8 = 64 probes
            // in qualifyOuterJoinOnNamesSharedWithLaterModels(), setting built = true before joinIndex = 5 (b_curr).
            // At joinIndex = 5: b_prev (4) and b_curr (5) both expose `w`, so firstModel (4) < secondModel (5) == joinIndex (5).
            // findScopeModelSharedWithLater() must return -1 (strict `< secondModel`, not `<=`), leaving `w`
            // unqualified so compilation fails with Ambiguous column instead of rewriting `w` to `b_prev.w`.
            createUniqueTables(4);
            execute("CREATE TABLE b_prev (k4 INT, w INT)");
            execute("CREATE TABLE b_curr (k5 INT, w INT)");
            execute("CREATE TABLE b_tail (k6 INT)");
            execute("CREATE TABLE b_tail2 (k7 INT)");
            execute("CREATE TABLE b_later (k6_w INT, w INT)");

            final String prefix = "SELECT count(*) FROM t0"
                    + " LEFT JOIN t1 ON c1 = c0"
                    + " LEFT JOIN t2 ON c2 = c1"
                    + " LEFT JOIN t3 ON c3 = c2"
                    + " LEFT JOIN b_prev ON k4 = c3";

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // 2-holder boundary across LEFT, RIGHT, and FULL outer joins:
                // b_prev (4) and b_curr (5) expose `w`; trailing joins b_tail (6) and b_tail2 (7) do not.
                for (String jt : new String[]{"LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                    final String sql = prefix
                            + ' ' + jt + " b_curr ON k5 = k4 AND w = 10"
                            + " LEFT JOIN b_tail ON k6 = k5"
                            + " LEFT JOIN b_tail2 ON k7 = k6";
                    assertAmbiguousAndMeasure(compiler, sql, sql.indexOf("w = 10"), 1, 64 + 10);
                }

                // 3-holder boundary: b_prev (4), b_curr (5), and later b_later (6) all expose `w`.
                // Even with a third later holder, `w` is ambiguous at joinIndex = 5 (secondModel == joinIndex).
                final String sql3Holders = prefix
                        + " LEFT JOIN b_curr ON k5 = k4 AND w = 10"
                        + " LEFT JOIN b_later ON k6_w = k5"
                        + " LEFT JOIN b_tail2 ON k7 = k5";
                assertAmbiguousAndMeasure(compiler, sql3Holders, sql3Holders.indexOf("w = 10"), 1, 64 + 11);

                // Unindexed parity (built == false): same firstModel (1) < secondModel (2) == joinIndex (2) boundary.
                final String sqlUnindexed = "SELECT count(*) FROM t3"
                        + " LEFT JOIN b_prev ON k4 = c3"
                        + " LEFT JOIN b_curr ON k5 = k4 AND w = 10"
                        + " LEFT JOIN b_tail ON k6 = k5";
                assertAmbiguousAndMeasure(compiler, sqlUnindexed, sqlUnindexed.indexOf("w = 10"), 0, -1);

                // Confirm index state cleaned up after SqlException and subsequent compiles succeed.
                compileAndMeasure(compiler, prefix + " LEFT JOIN b_curr ON k5 = k4 LEFT JOIN b_tail ON k6 = k5");
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }
        });
    }

    @Test
    public void testOuterJoinOnNameQualificationBoundaryOwnedByJoinIndex() throws Exception {
        assertMemoryLeak(() -> {
            // 8 narrow tables (totalCols = 10 <= 64, buildThreshold = 64).
            // The 4 preceding unqualified LEFT JOINs (t1..t4) perform 4 * 2 * 8 = 64 probes
            // in qualifyOuterJoinOnNamesSharedWithLaterModels(), setting built = true before joinIndex = 5 (b_curr).
            // At joinIndex = 5: b_curr (5) and b_later (6) expose `w`, so firstModel (5) == joinIndex (5) < secondModel (6).
            // findScopeModelSharedWithLater() must return 5 (`firstModel <= joinIndex`, not `<`) so `w`
            // qualifies to `b_curr.w` rather than failing as ambiguous or binding to `b_later.w`.
            createUniqueTables(5);
            for (int i = 0; i < 5; i++) {
                execute("INSERT INTO t" + i + " VALUES (1), (2)");
            }
            execute("CREATE TABLE b_curr (k5 INT, w INT)");
            execute("INSERT INTO b_curr VALUES (1, 10), (1, -5)");
            execute("CREATE TABLE b_later (k6 INT, w INT)");
            execute("INSERT INTO b_later VALUES (1, -9), (2, -9)");
            execute("CREATE TABLE b_tail (k7 INT)");
            execute("INSERT INTO b_tail VALUES (1), (2)");

            final String prefix = "SELECT t4.c4, b_curr.w AS curr_w, b_later.w AS later_w FROM t0"
                    + " LEFT JOIN t1 ON c1 = c0"
                    + " LEFT JOIN t2 ON c2 = c1"
                    + " LEFT JOIN t3 ON c3 = c2"
                    + " LEFT JOIN t4 ON c4 = c3";

            final String sqlLeftMatch = prefix
                    + " LEFT JOIN b_curr ON k5 = c4 AND w = 10"
                    + " LEFT JOIN b_later ON k6 = c4"
                    + " LEFT JOIN b_tail ON k7 = c4"
                    + " ORDER BY t4.c4, curr_w";

            // Predicate value -9 exists only in b_later, not in b_curr -> must not match b_curr rows.
            final String sqlLeftNoMatch = prefix
                    + " LEFT JOIN b_curr ON k5 = c4 AND w = -9"
                    + " LEFT JOIN b_later ON k6 = c4"
                    + " LEFT JOIN b_tail ON k7 = c4"
                    + " ORDER BY t4.c4, curr_w";

            final String sqlRight = prefix
                    + " RIGHT JOIN b_curr ON k5 = c4 AND w = 10"
                    + " LEFT JOIN b_later ON k6 = k5"
                    + " LEFT JOIN b_tail ON k7 = k5"
                    + " ORDER BY t4.c4, curr_w";

            final String sqlFull = prefix
                    + " FULL JOIN b_curr ON k5 = c4 AND w = 10"
                    + " LEFT JOIN b_later ON k6 = k5"
                    + " LEFT JOIN b_tail ON k7 = k5"
                    + " ORDER BY t4.c4, curr_w";

            final String sqlUnindexed = "SELECT t4.c4, b_curr.w AS curr_w, b_later.w AS later_w FROM t4"
                    + " LEFT JOIN b_curr ON k5 = c4 AND w = 10"
                    + " LEFT JOIN b_later ON k6 = c4"
                    + " ORDER BY t4.c4, curr_w";

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String sql : new String[]{sqlLeftMatch, sqlLeftNoMatch, sqlRight, sqlFull}) {
                    final long[] stats = compileAndMeasure(compiler, sql);
                    Assert.assertEquals("indexed path must build once", 1, stats[0]);
                    Assert.assertEquals(
                            "index must build before joinIndex=5 (64 probes + 10 build cols)",
                            64 + 10,
                            stats[1]
                    );
                }

                final long[] unindexedStats = compileAndMeasure(compiler, sqlUnindexed);
                Assert.assertEquals("3-table query must stay on linear scan", 0, unindexedStats[0]);

                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

            assertQuery(sqlLeftMatch)
                    .noLeakCheck()
                    .returns("""
                            c4\tcurr_w\tlater_w
                            1\t10\t-9
                            2\tnull\t-9
                            """);

            assertQuery(sqlLeftNoMatch)
                    .noLeakCheck()
                    .returns("""
                            c4\tcurr_w\tlater_w
                            1\tnull\t-9
                            2\tnull\t-9
                            """);

            assertQuery(sqlRight)
                    .noLeakCheck()
                    .returns("""
                            c4\tcurr_w\tlater_w
                            null\t-5\t-9
                            1\t10\t-9
                            """);

            assertQuery(sqlFull)
                    .noLeakCheck()
                    .returns("""
                            c4\tcurr_w\tlater_w
                            null\t-5\t-9
                            1\t10\t-9
                            2\tnull\tnull
                            """);

            assertQuery(sqlUnindexed)
                    .noLeakCheck()
                    .returns("""
                            c4\tcurr_w\tlater_w
                            1\t10\t-9
                            2\tnull\t-9
                            """);
        });
    }

    @Test
    public void testOuterJoinOnNameQualificationSemanticsAcrossIndexedLevel() throws Exception {
        assertMemoryLeak(() -> {
            // Build an 80-table level so the name index is built BEFORE reaching the shared-name outer joins.
            // `w` appears in 3 models: s_early (index 70), s_mid (index 73), s_late (index 76).
            // - At LEFT JOIN s_use1 (index 71): s_early (70) <= 71 < s_mid (73) -> qualifies `w` to s_early.w!
            // - At CROSS JOIN s_cross (index 72) + RIGHT JOIN s_right (index 74): prefix pin must hold so
            //   the unmatched s_right row (99) appears once, not multiplied by s_cross.
            // - At LEFT JOIN s_use2 (index 75): s_early (70) and s_mid (73) are BOTH <= 75 -> ambiguous in
            //   scope (must NOT be qualified to s_early.w).
            createUniqueTables(70);
            for (int i = 0; i < 70; i++) {
                execute("INSERT INTO t" + i + " VALUES (1)");
            }
            execute("CREATE TABLE s_early (k70 INT, w INT)");
            execute("INSERT INTO s_early VALUES (1, 10)");
            execute("CREATE TABLE s_use1 (k71 INT, val71 INT)");
            execute("INSERT INTO s_use1 VALUES (1, 100)");
            execute("CREATE TABLE s_cross (k72 INT)");
            execute("INSERT INTO s_cross VALUES (1), (2)");
            execute("CREATE TABLE s_mid (k73 INT, w INT)");
            execute("INSERT INTO s_mid VALUES (1, -5)");
            execute("CREATE TABLE s_right (k74 INT)");
            execute("INSERT INTO s_right VALUES (1), (99)");
            execute("CREATE TABLE s_late (k75 INT, w INT)");
            execute("INSERT INTO s_late VALUES (1, -9)");

            final StringBuilder prefix = new StringBuilder();
            prefix.append("FROM t0");
            for (int i = 1; i < 70; i++) {
                prefix.append(" LEFT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }

            // Case 1: w shared by 3 models (s_early=70, s_mid=73, s_late=76); at join 71 (m0=70 <= 71 < m1=73),
            // `w > 0` must qualify to `s_early.w > 0` (true for w=10), and prefix pin for s_right keeps the
            // unmatched row (k74=99) once (2 matched * s_cross + 1 unmatched = 3 rows).
            final String sql3Holders = "SELECT s_right.k74, s_use1.val71 " + prefix
                    + " LEFT JOIN s_early ON k70 = c69"
                    + " LEFT JOIN s_use1 ON k71 = k70 AND w > 0"
                    + " CROSS JOIN s_cross"
                    + " LEFT JOIN s_mid ON k73 = k70"
                    + " RIGHT JOIN s_right ON k74 = k70"
                    + " LEFT JOIN s_late ON k75 = k74"
                    + " ORDER BY s_right.k74, s_use1.val71";

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long[] stats = compileAndMeasure(compiler, sql3Holders);
                Assert.assertEquals("indexed path must be active", 1, stats[0]);
            }

            assertQuery(sql3Holders)
                    .noLeakCheck()
                    .returns("""
                            k74\tval71
                            1\t100
                            1\t100
                            99\tnull
                            """);

            // Case 2: two holders ALREADY in scope before the outer join (s_early=70, s_mid=71 <= 72)
            // plus a third later holder (s_late=73): `w = 10` must NOT be qualified and must fail as ambiguous.
            final String sqlAmbigInScope = "SELECT count(*) " + prefix
                    + " LEFT JOIN s_early ON k70 = c69"
                    + " LEFT JOIN s_mid ON k73 = k70"
                    + " LEFT JOIN s_use1 ON k71 = k70 AND w = 10"
                    + " LEFT JOIN s_late ON k75 = k70";
            assertExceptionNoLeakCheck(sqlAmbigInScope, sqlAmbigInScope.indexOf("w = 10"), "Ambiguous column");

            // Case 3: forward reference only (no holder <= joinIndex, 2 holders > joinIndex):
            // `w` exists only in s_mid (71) and s_late (72), referenced at join 70 -> must NOT be qualified.
            final String sqlForwardRef = "SELECT count(*) " + prefix
                    + " LEFT JOIN s_use1 ON k71 = c69 AND w = 10"
                    + " LEFT JOIN s_mid ON k73 = c69"
                    + " LEFT JOIN s_late ON k75 = c69";
            assertExceptionNoLeakCheck(sqlForwardRef, sqlForwardRef.indexOf("w = 10"), "Ambiguous column");
        });
    }

    @Test
    public void testUnicodeCaseInsensitiveAndQuotedColumnNamesAcrossIndexedLevel() throws Exception {
        assertMemoryLeak(() -> {
            createUniqueTables(75);
            for (int i = 0; i < 75; i++) {
                execute("INSERT INTO t" + i + " VALUES (1)");
            }
            execute("CREATE TABLE u_a (ka INT, \"Ä\" INT, ab INT)");
            execute("INSERT INTO u_a VALUES (1, 7, 42)");
            execute("CREATE TABLE u_b (kb INT, vb INT)");
            execute("INSERT INTO u_b VALUES (1, 99)");
            // Later table shares both Unicode "Ä"/"ä" (different case) and quoted subquery alias "col space"
            execute("CREATE TABLE u_c (kc INT, \"ä\" INT, ab INT)");
            execute("INSERT INTO u_c VALUES (1, -1, -2)");

            final StringBuilder sb = new StringBuilder("SELECT u_b.vb FROM t0");
            for (int i = 1; i < 75; i++) {
                sb.append(" LEFT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }
            // References "ä" (Unicode case-folded to "Ä" in sub_a, shared with sub_c),
            // "COL SPACE" (case-folded quoted subquery alias, shared with sub_c),
            // and qualified sub_a."a.b" (dot inside quotes).
            sb.append(" LEFT JOIN (SELECT ka, \"Ä\", ab AS \"col space\", ab AS \"a.b\" FROM u_a) sub_a ON ka = c74")
                    .append(" LEFT JOIN u_b ON kb = ka AND \"ä\" = 7 AND \"COL SPACE\" = 42 AND sub_a.\"a.b\" = 42")
                    .append(" LEFT JOIN (SELECT kc, \"ä\", ab AS \"col space\" FROM u_c) sub_c ON kc = ka");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long[] stats = compileAndMeasure(compiler, sb.toString());
                Assert.assertEquals("indexed path must be active", 1, stats[0]);
            }

            assertQuery(sb.toString())
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            vb
                            99
                            """);
        });
    }

    @Test
    public void testZeroIndexBuildOnQualifiedChainsSmallJoinsAndSparseUnqualifiedWideTables() throws Exception {
        assertMemoryLeak(() -> {
            createWideTables(100, 10);
            // 2 very wide tables (200 columns each)
            final StringBuilder ddl0 = new StringBuilder("CREATE TABLE wide_a (k0 INT");
            final StringBuilder ddl1 = new StringBuilder("CREATE TABLE wide_b (k1 INT");
            for (int c = 1; c < 200; c++) {
                ddl0.append(", a_col_").append(c).append(" INT");
                ddl1.append(", b_col_").append(c).append(" INT");
            }
            execute(ddl0.append(')').toString());
            execute(ddl1.append(')').toString());

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // 1) Fully qualified 100-table wide chain: 0 builds and 0 model scans
                final StringBuilder qual = new StringBuilder("SELECT count(*) FROM w0");
                for (int i = 1; i < 100; i++) {
                    qual.append(" FULL JOIN w").append(i)
                            .append(" ON w").append(i).append(".c").append(i)
                            .append(" = w").append(i - 1).append(".c").append(i - 1);
                }
                final long[] qualStats = compileAndMeasure(compiler, qual.toString());
                Assert.assertEquals("qualified chain must never build name index", 0, qualStats[0]);
                Assert.assertEquals("qualified chain must perform zero unqualified scans", 0, qualStats[1]);

                // 2) 2-table 200-column outer join with unqualified ON: 0 builds, minimal scans
                final long[] twoTableStats = compileAndMeasure(
                        compiler,
                        "SELECT count(*) FROM wide_a LEFT JOIN wide_b ON k1 = k0"
                );
                Assert.assertEquals("2-table wide join must never build name index", 0, twoTableStats[0]);
                Assert.assertTrue("2-table join should do only a handful of probes, got " + twoTableStats[1], twoTableStats[1] <= 12);

                // 3) 100 wide tables (1,000 total cols) with only 1 unqualified ON join and 98 qualified joins:
                //    linear probes (~600) < totalCols (1,000), so ski-rental threshold skips building the index.
                final StringBuilder sparse = new StringBuilder("SELECT count(*) FROM w0 LEFT JOIN w1 ON c1 = c0");
                for (int i = 2; i < 100; i++) {
                    sparse.append(" LEFT JOIN w").append(i)
                            .append(" ON w").append(i).append(".c").append(i)
                            .append(" = w").append(i - 1).append(".c").append(i - 1);
                }
                final long[] sparseStats = compileAndMeasure(compiler, sparse.toString());
                Assert.assertEquals("sparse unqualified wide chain must not build index", 0, sparseStats[0]);
            }
        });
    }

    private static String unqualifiedChain(int tableCount, String joinType) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0");
        for (int i = 1; i < tableCount; i++) {
            sb.append(' ').append(joinType).append(" t").append(i)
                    .append(" ON c").append(i).append(" = c").append(i - 1);
        }
        return sb.toString();
    }

    private static String wideUnqualifiedChain(int tableCount, String joinType, boolean fourLiteralsPerOn) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM w0");
        for (int i = 1; i < tableCount; i++) {
            sb.append(' ').append(joinType).append(" w").append(i)
                    .append(" ON c").append(i).append(" = c").append(i - 1);
            if (fourLiteralsPerOn) {
                sb.append(" AND p").append(i).append("_1 < p").append(i - 1).append("_1");
            }
        }
        return sb.toString();
    }

    private void assertAmbiguousAndMeasure(
            SqlCompilerImpl compiler,
            String sql,
            int expectedPosition,
            long expectedBuilds,
            long expectedScans
    ) {
        final long buildsBefore = compiler.getJoinModelNameIndexBuildsForTesting();
        final long scansBefore = compiler.getJoinModelNameScansForTesting();
        try {
            Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
            Assert.fail("expected Ambiguous column for: " + sql);
        } catch (SqlException e) {
            Assert.assertEquals(expectedPosition, e.getPosition());
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("Ambiguous column"));
        }
        Assert.assertEquals(expectedBuilds, compiler.getJoinModelNameIndexBuildsForTesting() - buildsBefore);
        if (expectedScans >= 0) {
            Assert.assertEquals(expectedScans, compiler.getJoinModelNameScansForTesting() - scansBefore);
        }
    }

    private long[] compileAndMeasure(SqlCompilerImpl compiler, String sql) throws Exception {
        final long buildsBefore = compiler.getJoinModelNameIndexBuildsForTesting();
        final long scansBefore = compiler.getJoinModelNameScansForTesting();
        final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
        Misc.free(factory);
        return new long[]{
                compiler.getJoinModelNameIndexBuildsForTesting() - buildsBefore,
                compiler.getJoinModelNameScansForTesting() - scansBefore
        };
    }

    private void createUniqueTables(int tableCount) throws Exception {
        for (int i = 0; i < tableCount; i++) {
            execute("CREATE TABLE t" + i + " (c" + i + " INT)");
        }
    }

    private void createWideTables(int tableCount, int colsPerTable) throws Exception {
        for (int i = 0; i < tableCount; i++) {
            final StringBuilder ddl = new StringBuilder("CREATE TABLE w").append(i)
                    .append(" (c").append(i).append(" INT");
            for (int c = 1; c < colsPerTable; c++) {
                ddl.append(", p").append(i).append('_').append(c).append(" INT");
            }
            execute(ddl.append(')').toString());
        }
    }
}
