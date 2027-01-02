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

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Verifies where the WHERE clause over a RIGHT or FULL join runs. A conjunct that rejects the row of NULLs reduces the
 * join to INNER or LEFT, whose inputs take the conjuncts as those of a written INNER join do: a row evaluates each
 * conjunct once, on the scan, however expensive it is, and the scan keeps its access path (interval, index, symbol
 * pattern, Parquet row groups). A reference query, whose LIMIT keeps the whole filter above the join, gives the rows.
 */
public class RightJoinScanFilterCopyCostTest extends AbstractCairoTest {
    // the stack of the threads that compile expressions nested past the default cairo.sql.expression.max.depth
    private static final long DEEP_NESTING_STACK_SIZE = 16 * 1024 * 1024;
    private static final String EXPECTED_ASYNC_FILTER = JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter";

    @Test
    public void testChainedNonEquiJoinsAndNestedSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (2), (9), (NULL)");

            final String nonEquiThenEquiInterval = "SELECT a.id, b.k bk, d.k dk FROM a RIGHT JOIN b ON a.v > b.v"
                    + " RIGHT JOIN d ON a.id = d.k WHERE a.ts IN '2024-01-05' ORDER BY a.id, bk, dk";
            assertMatchesReference(
                    nonEquiThenEquiInterval,
                    "SELECT a.id, a.bk, a.dk FROM (SELECT a.id, b.k bk, d.k dk, a.ts FROM a RIGHT JOIN b ON a.v > b.v"
                            + " RIGHT JOIN d ON a.id = d.k LIMIT 1_000_000_000) a WHERE a.ts IN '2024-01-05' ORDER BY a.id, a.bk, a.dk"
            );
            assertQuery(nonEquiThenEquiInterval)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Hash Join", "Interval Scan", "filter: a.v > b.v")
                    .assertsPlanContaining(
                            "Cross Join",
                            "Interval forward scan on: a"
                    );

            final String nonEquiThenEquiId = "SELECT a.id, b.k bk, d.k dk FROM a RIGHT JOIN b ON a.v > b.v"
                    + " RIGHT JOIN d ON a.id = d.k WHERE a.id > 0 ORDER BY a.id, bk, dk";
            assertMatchesReference(
                    nonEquiThenEquiId,
                    "SELECT a.id, a.bk, a.dk FROM (SELECT a.id, b.k bk, d.k dk FROM a RIGHT JOIN b ON a.v > b.v"
                            + " RIGHT JOIN d ON a.id = d.k LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.bk, a.dk"
            );
            assertQuery(nonEquiThenEquiId)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Hash Join", "filter: a.v > b.v", "a.id > 0")
                    .assertsPlanContaining("Cross Join", "filter: 0<id");

            final String nestedEqui = "SELECT sub.id, d.k FROM (SELECT a.id, a.s FROM a RIGHT JOIN b ON a.id = b.k) sub"
                    + " RIGHT JOIN d ON sub.id = d.k WHERE sub.id > 0 ORDER BY sub.id, d.k";
            assertMatchesReference(
                    nestedEqui,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, d.k FROM (SELECT a.id, a.s FROM a RIGHT JOIN b ON a.id = b.k) sub"
                            + " RIGHT JOIN d ON sub.id = d.k LIMIT 1_000_000_000) sub WHERE sub.id > 0 ORDER BY sub.id, sub.k"
            );
            final String nestedEquiPlan = explainPlan(nestedEqui);
            // Batch uses Hash Join without Light suffix and inline Table Scan filters.
            Assert.assertEquals(nestedEquiPlan, 2, countOccurrences(nestedEquiPlan, batchPlanMarker("Hash Join Light")));
            Assert.assertFalse(nestedEquiPlan, nestedEquiPlan.contains(batchPlanMarker("Hash Right Outer Join")));
            Assert.assertFalse(nestedEquiPlan, nestedEquiPlan.contains(isBatchEngine() ? "Filter workers:" : "Filter filter:"));
            Assert.assertEquals(nestedEquiPlan, 1, countOccurrences(nestedEquiPlan, batchExprToken("0<id")));

            final String nestedNonEqui = "SELECT sub.id, d.k FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                    + " RIGHT JOIN d ON sub.id = d.k WHERE sub.id > 0 ORDER BY sub.id, d.k";
            assertMatchesReference(
                    nestedNonEqui,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, d.k FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                            + " RIGHT JOIN d ON sub.id = d.k LIMIT 1_000_000_000) sub WHERE sub.id > 0 ORDER BY sub.id, sub.k"
            );
            final String nestedNonEquiPlan = explainPlan(nestedNonEqui);
            Assert.assertTrue(nestedNonEquiPlan, nestedNonEquiPlan.contains("Cross Join"));
            Assert.assertTrue(nestedNonEquiPlan, nestedNonEquiPlan.contains(batchPlanMarker("Hash Join Light")));
            Assert.assertEquals(nestedNonEquiPlan, 1, countOccurrences(nestedNonEquiPlan, batchExprToken("0<id")));

            final String nestedNonEquiMd5 = "SELECT sub.id, d.k FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                    + " RIGHT JOIN d ON sub.id = d.k WHERE md5(sub.s) IS NOT NULL ORDER BY sub.id, d.k";
            assertMatchesReference(
                    nestedNonEquiMd5,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, d.k, sub.s FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                            + " RIGHT JOIN d ON sub.id = d.k LIMIT 1_000_000_000) sub WHERE md5(sub.s) IS NOT NULL ORDER BY sub.id, sub.k"
            );
            final String nestedNonEquiMd5Plan = explainPlan(nestedNonEquiMd5);
            Assert.assertEquals(nestedNonEquiMd5Plan, 1, countOccurrences(nestedNonEquiMd5Plan, "md5("));

            // Partial UNION ALL pushdown (second branch fenced by LIMIT) before RIGHT JOIN:
            final String partialUnion = "SELECT u.id, b.k FROM ("
                    + "SELECT id, ts FROM a UNION ALL SELECT id, ts FROM (SELECT id, ts FROM a LIMIT 100)"
                    + ") u RIGHT JOIN b ON u.id = b.k WHERE u.ts IN '2024-01-05' ORDER BY u.id, b.k";
            assertQuery(partialUnion)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            1\t1
                            2\t2
                            2\t2
                            """);
            assertQuery(partialUnion)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "Union All", "Interval Scan")
                    .assertsPlanContaining("Hash Join Light");
            assertQuery(partialUnion)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("filter: u.ts")
                    .assertsPlanNotContaining("Filter filter: u.ts");

            final String keylessLeftBeforeRight = "SELECT a.id, t1.k tk, b.k bk FROM a LEFT JOIN t1 ON true"
                    + " RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 ORDER BY a.id, tk, bk";
            assertQuery(keylessLeftBeforeRight)
                    .noLeakCheck()
                    .returns("""
                            id\ttk\tbk
                            1\t1\t1
                            1\t2\t1
                            1\t5\t1
                            2\t1\t2
                            2\t2\t2
                            2\t5\t2
                            """);
            assertQuery(keylessLeftBeforeRight)
                    .noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "Hash Join", "filter: a.id > 0")
                    .assertsPlanContaining("Hash Join Light");
            assertQuery(keylessLeftBeforeRight)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Hash Right Join")
                    .assertsPlanNotContaining("Hash Right Outer Join", "Filter filter: 0<a.id");
        });
    }

    @Test
    public void testGuardedScanFilterCopyCoverageBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createShortCircuitTables();
            execute("CREATE TABLE d_sc (id INT, k INT)");
            execute("INSERT INTO d_sc VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            execute("CREATE TABLE d_bad (id INT, k INT, dval STRING)");
            execute("INSERT INTO d_bad VALUES (1, 10, '200'), (2, 20, 'bad')");
            execute("CREATE TABLE c_int (id INT)");
            execute("INSERT INTO c_int VALUES (1), (2), (9)");
            execute("CREATE TABLE a_arr (id INT, arr DOUBLE[])");
            execute("INSERT INTO a_arr VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[1e30, 2.0])");

            final String expectedHit = """
                    id\tval
                    1\t10
                    """;

            // 1. Scalar subquery timestamp bound alongside inner WHERE extraction.
            assertQuery("""
                    SELECT a.id
                    FROM a_sc a
                    WHERE a.ts >= (SELECT max(ts) FROM a_sc WHERE id = 1)
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            2
                            3
                            4
                            """);

            // 2. Balanced and right-deep AND predicates over DISTINCT.
            assertQuery("""
                    SELECT id
                    FROM (SELECT DISTINCT id, k, lg, sh FROM a_sc)
                    WHERE (id > 0 AND k > 0) AND (lg > 0 AND sh > 0)
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id
                            1
                            2
                            4
                            """);
            assertQuery("""
                    SELECT id
                    FROM (SELECT DISTINCT id, k, lg FROM a_sc)
                    WHERE id > 0 AND (k > 0 AND lg > 0)
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id
                            1
                            2
                            4
                            """);

            // 3. SqlCodeGenerator.removeScanFilterCopies (single-leaf and multi-leaf AND) on HashJoinGroupBy build retry.
            assertQuery("""
                    SELECT a.id, count()
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.idx_sym = 's1'
                    GROUP BY a.id
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcount
                            1\t1
                            2\t1
                            """);
            assertQuery("""
                    SELECT a.id, count()
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.idx_sym = 's1' AND a.k > 0
                    GROUP BY a.id
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcount
                            1\t1
                            2\t1
                            """);

            // 4. JOIN_UNNEST postJoinWhereClause: pruned-to-null guarded copy, mixed non-throwing + throwing copy, and plain UNNEST filter.
            final String expectedUnnestHit = """
                    id\tuval\tval
                    1\t1.0\t10
                    1\t2.0\t10
                    """;
            final String unnestPrunedToNullSql = """
                    SELECT sub.id, sub.uval, b.val
                    FROM (
                        SELECT a.id, u.val AS uval
                        FROM a_arr a
                        CROSS JOIN UNNEST(a.arr) AS u(val)
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE b.val = 10 AND sub.id > 0 AND sub.uval::DECIMAL(6, 2) > 0m
                    ORDER BY sub.id, sub.uval
                    """;
            assertQuery(unnestPrunedToNullSql).noLeakCheck().returns(expectedUnnestHit);
            Assert.assertFalse(planFrom(unnestPrunedToNullSql, "Hash Join Light").contains("DECIMAL(6,2)"));

            final String unnestMixedSql = """
                    SELECT sub.id, sub.uval, b.val
                    FROM (
                        SELECT a.id, u.val AS uval
                        FROM a_arr a
                        CROSS JOIN UNNEST(a.arr) AS u(val)
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE b.val = 10 AND sub.id > 0 AND sub.uval > 0.0 AND sub.uval::DECIMAL(6, 2) > 0m
                    ORDER BY sub.id, sub.uval
                    """;
            assertQuery(unnestMixedSql).noLeakCheck().returns(expectedUnnestHit);
            final String unnestMixedBelow = planFrom(unnestMixedSql, "Hash Join Light");
            Assert.assertTrue(unnestMixedBelow, unnestMixedBelow.contains(batchExprToken("0.0<u.val")));
            Assert.assertFalse(unnestMixedBelow, unnestMixedBelow.contains("DECIMAL(6,2)"));

            assertQuery("""
                    SELECT a.id, u.val
                    FROM a_arr a
                    CROSS JOIN UNNEST(a.arr) AS u(val)
                    WHERE u.val > 1.0
                    ORDER BY a.id, u.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t2.0
                            2\t2.0
                            2\t1.0E30
                            """);

            // 5. FunctionParser non-throwing checks: NULL arg in isFixedWidthIntType and 2-char array subscript op `[]`.
            for (String sibling : new String[]{
                    "left(a.s, NULL) IS NULL",
                    "arr[1] = 1.0",
            }) {
                final String sql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                        + " WHERE a.s ~ '^[0-9]+$' AND (" + sibling + ") AND a.s > 100 ORDER BY a.id";
                assertQuery(sql).noLeakCheck().returns(expectedHit);
                Assert.assertFalse(sql, planFrom(sql, "Hash Join Light").contains("100<s"));
            }

            // 6. SqlOptimiser boundaries:
            //    - non-integer constant in BETWEEN (isSimpleIntOrLongConstant)
            //    - preExistingGuardTable with compile-time constWhereClause (1 = 0) and two pre-existing whereClause tables
            //    - LATERAL FULL JOIN coalesced tag guard before RIGHT JOIN
            //    - addTransitiveFilters cross-type (INT vs LONG) and UNION ALL source/target guards
            //    - scanFilterNullRejectorByTable scratch shrink (>= 16 tables)
            //    - moveWhereInsideSubQueries nulling-join uncopied unstable predicate and non-null-rejector predicate
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.lg BETWEEN 10L AND '2024-01-01'
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            2\t20
                            """);
            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                        WHERE 1 = 0
                    )
                    WHERE s > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("id\tval\n");
            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                        INNER JOIN d_sc d ON b.id = d.id
                        WHERE b.val = 10 AND d.k = 1
                    )
                    WHERE s > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns(expectedHit);
            assertQuery("""
                    SELECT o.id, lat.lk, lat.cid
                    FROM b_sc o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS lk, c.id AS cid
                        FROM (SELECT k, s FROM a_sc WHERE id = o.id) a
                        FULL JOIN (SELECT k, dval FROM d_bad WHERE id = o.id) d ON a.k = d.k
                        RIGHT JOIN c_sc c ON a.k = c.id * 10
                        WHERE o.id = 1 AND d.dval > 100
                    ) lat
                    ORDER BY o.id, lat.lk, lat.cid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlk\tcid
                            1\t10\t1
                            """);
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT a.id, a.sym
                        FROM a_sc a
                        INNER JOIN d_bad d ON a.sym = d.dval
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.sym = '200'
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns(expectedHit);
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT u.id
                        FROM (SELECT id FROM a_sc UNION ALL SELECT id FROM c_int) u
                        INNER JOIN c_int c ON u.id = c.id
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.id = 1
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t10
                            """);
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT c.id
                        FROM c_int c
                        INNER JOIN (SELECT id FROM a_sc UNION ALL SELECT id FROM c_int) u ON c.id = u.id
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.id = 1
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t10
                            """);

            // 17-table join ahead of RIGHT JOIN exceeds SCAN_FILTER_COPY_SCRATCH_CAPACITY (16) and shrinks scratch maps.
            final StringBuilder wideJoinSql = new StringBuilder("SELECT a0.id, b.val FROM a_sc a0");
            for (int t = 1; t <= 16; t++) {
                wideJoinSql.append(" INNER JOIN c_int c").append(t).append(" ON a0.id = c").append(t).append(".id");
            }
            wideJoinSql.append(" RIGHT JOIN b_sc b ON a0.id = b.id WHERE a0.id = 1");
            for (int t = 1; t <= 16; t++) {
                wideJoinSql.append(" AND c").append(t).append(".id = 1");
            }
            wideJoinSql.append(" ORDER BY a0.id");
            assertQuery(wideJoinSql.toString()).noLeakCheck().returns(expectedHit);

            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                    )
                    WHERE (id = 1 OR systimestamp() < 0) AND s > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns(expectedHit);
            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                    )
                    WHERE s IS NULL
                    ORDER BY id, val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            null\t90
                            3\t30
                            """);
        });
    }

    @Test
    public void testHashJoinGroupByFusedWithExpensiveDirectFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            final String sql = "SELECT b.k, count(*) FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL GROUP BY b.k ORDER BY b.k";
            assertMatchesReference(
                    sql,
                    "SELECT a.k, count(*) FROM (SELECT a.id, b.k, a.s FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL GROUP BY a.k ORDER BY a.k"
            );
            final String plan = explainPlan(sql);
            // md5 must appear only in the post-join filter, never on the scan of a
            Assert.assertEquals(plan, 1, countOccurrences(plan, "md5("));
        });
    }

    @Test
    public void testReducedJoinsOnFiltersBindVariablesAndHeavyArrayFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (2), (9)");

            final String rightNonEquiOn = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND a.v > b.v WHERE a.id > 0 ORDER BY a.id, b.k";
            assertMatchesReference(
                    rightNonEquiOn,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 ORDER BY a.id, a.k"
            );
            assertQuery(rightNonEquiOn)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "filter: a.v > b.v", "filter: a.id > 0")
                    .assertsPlanContaining("Hash Join Light", "Filter filter: b.v<a.v");
            assertQuery(rightNonEquiOn)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Hash Right Join")
                    .assertsPlanNotContaining("0<a.id");

            for (String[] pair : new String[][]{
                    {
                            "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND false WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND false LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
                    {
                            "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND true WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND true LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
                    {
                            "SELECT a.id, b.k, d.k dk FROM a RIGHT JOIN b ON a.id = b.k AND false RIGHT JOIN d ON b.k = d.k WHERE a.id > 0 ORDER BY a.id, b.k, dk",
                            "SELECT a.id, a.k, a.dk FROM (SELECT a.id, b.k, d.k dk FROM a RIGHT JOIN b ON a.id = b.k AND false RIGHT JOIN d ON b.k = d.k LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k, a.dk"
                    },
                    {
                            "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND false WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND false LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
                    {
                            "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND true WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND true LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
            }) {
                assertMatchesReference(pair[0], pair[1]);
            }

            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                final String rtSql = "SELECT a.id, b.k FROM a " + joinType + " JOIN b ON a.id = b.k AND $1 WHERE a.id > 0 ORDER BY a.id, b.k";
                final String expectedTrue = joinType.equals("RIGHT")
                        ? "id\tk\n1\t1\n2\t2\n"
                        : "id\tk\n1\t1\n2\t2\n3\tnull\n4\tnull\n";
                final String expectedFalse = joinType.equals("RIGHT")
                        ? "id\tk\n"
                        : "id\tk\n1\tnull\n2\tnull\n3\tnull\n4\tnull\n";
                assertQuery(rtSql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                BindVarTuple.ok(joinType + " true", expectedTrue, s -> s.setBoolean(0, true)),
                                BindVarTuple.ok(joinType + " false", expectedFalse, s -> s.setBoolean(0, false)),
                                BindVarTuple.ok(joinType + " true again", expectedTrue, s -> s.setBoolean(0, true))
                        ));
            }
            bindVariableService.clear();

            for (String where : new String[]{
                    "a.id > 0 AND md5(a.s) IS NOT NULL",
                    "a.id > 0 AND lower(a.s) > ''",
                    "a.id > 0 AND to_str(a.ts, 'yyyy-MM-dd') > ''",
            }) {
                final String mixedSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where + " ORDER BY a.id, b.k";
                assertMatchesReference(mixedSql, equiRightJoinRef(where, " ORDER BY a.id, a.k"));
                final String plan = explainPlan(mixedSql);
                Assert.assertTrue(plan, plan.contains(batchPlanMarker("Hash Join Light")));
                // Batch prints scan filters as `filter: a.id > 0 AND ...` directly under Table Scan.
                Assert.assertTrue(plan, plan.contains(isBatchEngine() ? "filter: a.id > 0 AND " : "filter: (0<id and "));
                Assert.assertEquals(plan, 1, countOccurrences(plan, batchExprToken("0<id")));
                if (!isBatchEngine()) {
                    Assert.assertFalse(plan, plan.contains("0<a.id"));
                }
            }
            // replace() fails on a result above the configured size, so it filters the rows the join keeps
            final String replaceWhere = "a.id > 0 AND replace(a.s, 'a', 'b') > ''";
            final String replaceSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + replaceWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(replaceSql, equiRightJoinRef(replaceWhere, " ORDER BY a.id, a.k"));
            assertEvaluatedAboveJoin(replaceSql, "replace(", "replace(", "0<id");

            // Mixed cheap + volatile + non-null-rejecting siblings
            final String volatileWhere = "a.id > 0 AND a.c >= rnd_int(-1000000, -100000, 0)";
            final String volatileSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + volatileWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(volatileSql, equiRightJoinRef(volatileWhere, " ORDER BY a.id, a.k"));
            assertQuery(volatileSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "rnd_int(", "filter: a.id > 0")
                    .assertsPlanContaining("Hash Join Light", "rnd_int");
            assertQuery(volatileSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Hash Right Join")
                    .assertsPlanNotContaining("0<a.id");

            for (String sparklineSql : new String[]{
                    "SELECT sparkline(a.lat) FROM a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0",
                    "SELECT sparkline(a.lat) FROM a FULL JOIN b ON a.id = b.k WHERE a.id > 0",
                    "SELECT sparkline(a.lat) FROM a FULL JOIN b ON a.id < b.k WHERE a.id > 0",
            }) {
                final String reducedSql = sparklineSql.replace("RIGHT JOIN", "INNER JOIN").replace("FULL JOIN", "LEFT JOIN");
                assertSqlCursors(reducedSql, sparklineSql);
                Assert.assertEquals(explainPlan(reducedSql), explainPlan(sparklineSql));
            }

            final String nonNullRejWhere = "a.id > 0 AND a.c != 1";
            final String nonNullRejSibling = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + nonNullRejWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(nonNullRejSibling, equiRightJoinRef(nonNullRejWhere, " ORDER BY a.id, a.k"));
            assertQuery(nonNullRejSibling)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "filter: a.id > 0 AND a.c != 1")
                    .assertsPlanContaining("Hash Join Light");
            assertQuery(nonNullRejSibling)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("└─Filter")
                    .assertsPlanNotContaining("Filter filter:");

            execute("CREATE TABLE arr_a (id INT, arr DOUBLE[], m DOUBLE[][])");
            execute("INSERT INTO arr_a VALUES (1, ARRAY[3.0, 1.0, 2.0], ARRAY[[1.0, 2.0]]), (2, ARRAY[5.0, 4.0], ARRAY[[2.0, 1.0]]), (3, NULL, NULL)");
            for (String where : new String[]{
                    "array_sort(arr_a.arr)[1] >= 0",
                    "array_sort(arr_a.arr, true)[1] >= 0",
                    "array_sort(arr_a.arr, true, true)[1] >= 0",
            }) {
                final String directSql = "SELECT arr_a.id, b.k FROM arr_a RIGHT JOIN b ON arr_a.id = b.k WHERE " + where + " ORDER BY arr_a.id, b.k";
                assertQuery(directSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                final String directBelow = planFrom(directSql, "Hash Join Light");
                // Batch attaches scan predicates directly to Table Scan (`filter:`) rather than a separate Filter node.
                Assert.assertEquals(directSql + '\n' + directBelow, 1, countOccurrences(directBelow, isBatchEngine() ? "filter:" : "Filter"));

                final String ampSql = "SELECT arr_a.id, t1.k, b.k FROM arr_a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE " + where + " ORDER BY arr_a.id, t1.k, b.k";
                final String ampBelow = planFrom(ampSql, "Cross Join");
                Assert.assertTrue(ampSql + '\n' + ampBelow, ampBelow.contains(isBatchEngine() ? "filter:" : "Filter"));
            }
            final String matmulDirect = "SELECT arr_a.id, b.k FROM arr_a RIGHT JOIN b ON arr_a.id = b.k WHERE arr_a.id > 0 AND matmul(arr_a.m, ARRAY[[1.0], [1.0]])[1, 1] >= 0 ORDER BY arr_a.id, b.k";
            assertQuery(matmulDirect)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            // matmul() fails on arrays whose shapes do not fit, so it filters the rows the join keeps
            assertEvaluatedAboveJoin(matmulDirect, "matmul(", "matmul(", "0<id");
            final String matmulAmp = "SELECT arr_a.id, t1.k, b.k FROM arr_a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE arr_a.id > 0 AND matmul(arr_a.m, ARRAY[[1.0], [1.0]])[1, 1] >= 0 ORDER BY arr_a.id, t1.k, b.k";
            assertEvaluatedAbove(matmulAmp, "Cross Join", "matmul(", "matmul(", "0<id");
        });
    }

    @Test
    public void testCrossJoinBeforeRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            assertPlanAndMatchesReference(
                    "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE a.s ~ '^alpha'",
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE a.s ~ '^alpha'",
                    "Cross Join",
                    true,
                    "s ~ ^alpha"
            );
            assertPlanAndMatchesReference(
                    "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE md5(a.s) IS NOT NULL",
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE md5(a.s) IS NOT NULL",
                    "Cross Join",
                    true,
                    "md5(s) is not null"
            );

            final String crossSlaveMd5 = "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE md5(t1.s) IS NOT NULL";
            assertMatchesReference(
                    crossSlaveMd5,
                    "SELECT t1.id, t1.k, t1.k1 FROM (SELECT a.id, t1.k, b.k AS k1, t1.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) t1 WHERE md5(t1.s) IS NOT NULL"
            );
            final String crossSlaveMd5Below = planFrom(crossSlaveMd5, "Cross Join");
            Assert.assertEquals(crossSlaveMd5Below, 1, countOccurrences(crossSlaveMd5Below, "md5("));

            final String crossSlaveId = "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE t1.k > 0";
            assertMatchesReference(
                    crossSlaveId,
                    "SELECT t1.id, t1.k, t1.k1 FROM (SELECT a.id, t1.k, b.k AS k1 FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) t1 WHERE t1.k > 0"
            );
            final String crossSlaveIdBelow = planFrom(crossSlaveId, "Cross Join");
            Assert.assertTrue(crossSlaveIdBelow, crossSlaveIdBelow.contains(isBatchEngine() ? "filter: t1.k > 0" : "filter: 0<k"));

            final String crossSlaveIntervalAndMd5 = "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k"
                    + " WHERE t1.ts IN '2024-01-05' AND md5(t1.s) IS NOT NULL";
            assertMatchesReference(
                    crossSlaveIntervalAndMd5,
                    "SELECT t1.id, t1.k, t1.k1 FROM (SELECT a.id, t1.k, b.k AS k1, t1.s, t1.ts FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) t1"
                            + " WHERE t1.ts IN '2024-01-05' AND md5(t1.s) IS NOT NULL"
            );
            final String crossSlaveIntervalBelow = planFrom(crossSlaveIntervalAndMd5, "Cross Join");
            Assert.assertTrue(crossSlaveIntervalBelow, crossSlaveIntervalBelow.contains(isBatchEngine() ? "Interval Scan table: t1" : "Interval forward scan on: t1"));
            Assert.assertEquals(crossSlaveIntervalBelow, 1, countOccurrences(crossSlaveIntervalBelow, "md5("));

            assertPlanAndMatchesReference(
                    "SELECT a.id, t1.k, b.k FROM a JOIN t1 ON t1.k > a.id RIGHT JOIN b ON b.k = t1.k WHERE a.s ~ '^alpha'",
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a JOIN t1 ON t1.k > a.id RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE a.s ~ '^alpha'",
                    "Cross Join",
                    true,
                    "s ~ ^alpha"
            );

            final String keyedPrefix = "SELECT a.id, t1.k, b.k FROM a JOIN t1 ON t1.k = a.id RIGHT JOIN b ON b.k = a.id"
                    + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    keyedPrefix,
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a JOIN t1 ON t1.k = a.id RIGHT JOIN b ON b.k = a.id LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String keyedPrefixBelow = planFrom(keyedPrefix, "Hash Join Light");
            Assert.assertEquals(keyedPrefixBelow, 1, countOccurrences(keyedPrefixBelow, "md5("));
            Assert.assertTrue(keyedPrefixBelow, keyedPrefixBelow.contains(isBatchEngine() ? "filter: a.id > 0 AND md5(a.s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));
        });
    }

    @Test
    public void testMultipleExpensiveConjunctsAndWorkerFilters() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String twoExpensiveWhere = "md5(a.s) IS NOT NULL AND a.s ~ '^alpha'";
            final String twoExpensive = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + twoExpensiveWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(twoExpensive, equiRightJoinRef(twoExpensiveWhere, " ORDER BY a.id, a.k"));
            final String twoExpensiveBelow = planFrom(twoExpensive, "Hash Join Light");
            Assert.assertTrue(twoExpensiveBelow, twoExpensiveBelow.contains(isBatchEngine() ? "filter: md5(a.s) IS NOT NULL AND a.s ~ '^alpha'" : "filter: (md5(s) is not null and s ~ ^alpha)"));

            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int origJit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setParallelFilterEnabled(true);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                final String[] workerQueries = {
                        "SELECT sub.id, b.k FROM (SELECT id, c, v, s FROM a WHERE s ~ '^alpha') sub"
                                + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0 AND md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k",
                        "SELECT sub.id, b.k FROM (SELECT id, c, v, s FROM a WHERE s ~ '^alpha') sub"
                                + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0 AND sub.c = 1 AND md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k",
                        "SELECT sub.id, b.k FROM (SELECT id, c, v, s FROM a WHERE s ~ '^alpha') sub"
                                + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0 AND sub.c = 1 AND sub.v >= 100 AND md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k",
                };
                for (String sql : workerQueries) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .returns("id\tk\n1\t1\n");
                    final String below = planFrom(sql, "Hash Join Light");
                    Assert.assertEquals(below, 1, countOccurrences(below, "md5("));
                    Assert.assertTrue(below, below.contains(batchExprToken("s ~ ^alpha")) && below.contains(batchExprToken("0<id")));
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
                sqlExecutionContext.setJitMode(origJit);
            }

            bindVariableService.clear();
            final String untypedBindSql = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE $1 AND id > 0) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k";
            try (RecordCursorFactory factory = select(untypedBindSql)) {
                bindVariableService.setBoolean(0, true);
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("id\tk\n1\t1\n2\t2\n");

                bindVariableService.setBoolean(0, false);
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("id\tk\n");
            }
            bindVariableService.clear();

            execute("CREATE TABLE c_err (k INT, v INT)");
            execute("INSERT INTO c_err VALUES (1, 5), (4, 20)");
            final String rhsThrows = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE id >= (SELECT k FROM c_err WHERE v > 10 LIMIT 1)) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.s ~ '['";
            assertException(rhsThrows, rhsThrows.indexOf("'['") + 1, "Unclosed character class");

            final String nonBoolLeaf = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE id) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE md5(sub.s) IS NOT NULL";
            assertException(nonBoolLeaf, nonBoolLeaf.indexOf("WHERE id") + 6, "boolean expression expected");

            final String bothBad = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE s ~ '[') sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.s ~ '('";
            assertException(bothBad, bothBad.indexOf("'['") + 1, "Unclosed character class");
        });
    }

    @Test
    public void testExpensiveConjunctWithSiblingSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, s VARCHAR, sym SYMBOL, idx_sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'a_one',   's1', 's1', '2024-01-05T01:00:00.000000Z'),
                    (2, 'a_two',   's2', 's2', '2024-01-05T02:00:00.000000Z'),
                    (3, 'a_three', 's1', 's1', '2024-01-05T03:00:00.000000Z'),
                    (4, 'a_four',  's2', 's2', '2024-01-05T04:00:00.000000Z')
                    """);
            execute("CREATE TABLE t1 (id INT, v INT, s VARCHAR)");
            execute("INSERT INTO t1 VALUES (1, 1, 't1_one'), (2, 1, 't1_two'), (3, 1, 't1_three'), (4, 1, 't1_four')");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO b VALUES (1), (2), (3), (4), (5)");
            execute("CREATE TABLE c (k INT, v INT, sym SYMBOL, idx_sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO c VALUES
                    (1, 5,  's1', 's1', '2024-01-05T01:00:00.000000Z'),
                    (4, 20, 's1', 's1', '2024-01-05T02:00:00.000000Z')
                    """);
            execute("CREATE TABLE c2 (idx_sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO c2 VALUES
                    ('s1', '2024-01-05T01:00:00.000000Z'),
                    ('s2', '2024-01-06T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE orders (id INT, sym SYMBOL, note VARCHAR)");
            execute("INSERT INTO orders VALUES (1, 'AAPL', 'BUY 100'), (2, 'DEAD', 'BUY 200'), (3, 'AAPL', 'SELL 50'), (4, 'DEAD', 'BUY 300')");
            execute("CREATE TABLE instruments (sym SYMBOL, active BOOLEAN)");
            execute("INSERT INTO instruments VALUES ('AAPL', true), ('DEAD', false)");
            execute("CREATE TABLE benchmarks (k INT)");
            execute("INSERT INTO benchmarks VALUES (1), (2), (9)");
            execute("""
                    CREATE VIEW active_orders_view AS (
                        SELECT id, sym, note FROM orders
                        WHERE sym IN (SELECT sym FROM instruments WHERE active = true)
                    )
                    """);

            final String postJoinSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT a.id, t1.s
                        FROM a LEFT JOIN t1 ON a.id = t1.id
                        WHERE a.id + t1.v > (SELECT k FROM c WHERE c.v > 10 LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(postJoinSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\tt1_four\t4\n");
            final String postJoinBelow = planFrom(postJoinSql, "Hash Join Light");
            Assert.assertTrue(postJoinBelow, postJoinBelow.contains(isBatchEngine() ? "v > 10" : "10<v"));
            Assert.assertEquals(postJoinBelow, 1, countOccurrences(postJoinBelow, "md5("));

            final String cteSql = """
                    WITH active_orders AS (
                        SELECT id, sym, note FROM orders
                        WHERE sym IN (SELECT sym FROM instruments WHERE active = true)
                    )
                    SELECT o.id, b.k
                    FROM active_orders o FULL JOIN benchmarks b ON o.id = b.k
                    WHERE o.note ~ '^BUY'
                    ORDER BY o.id, b.k
                    """;
            assertQuery(cteSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n");
            final String cteBelow = planFrom(cteSql, "Hash Left Outer Join Light");
            Assert.assertTrue(cteBelow, cteBelow.contains("filter: active"));
            Assert.assertEquals(cteBelow, 1, countOccurrences(cteBelow, isBatchEngine() ? "note ~ '^BUY'" : "note ~ ^BUY"));

            final String viewSql = """
                    SELECT o.id, b.k
                    FROM active_orders_view o FULL JOIN benchmarks b ON o.id = b.k
                    WHERE o.note ~ '^BUY'
                    ORDER BY o.id, b.k
                    """;
            assertQuery(viewSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n");

            // Also verify CTE under JIT=DISABLED and parallelFilter=false
            final int origJit = sqlExecutionContext.getJitMode();
            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                sqlExecutionContext.setParallelFilterEnabled(false);
                assertQuery(cteSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n");
            } finally {
                sqlExecutionContext.setJitMode(origJit);
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
            }

            final String latestOnSubqSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM c LATEST ON ts PARTITION BY sym LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(latestOnSubqSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String latestOnBelow = planFrom(latestOnSubqSql, "Hash Join Light");
            Assert.assertTrue(latestOnBelow, latestOnBelow.contains(isBatchEngine() ? "Latest By" : "LatestBy"));
            Assert.assertEquals(latestOnBelow, 1, countOccurrences(latestOnBelow, "md5("));

            final String latestOnWhereSubqSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM c WHERE v > 10 LATEST ON ts PARTITION BY sym LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(latestOnWhereSubqSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String latestOnWhereBelow = planFrom(latestOnWhereSubqSql, "Hash Join Light");
            Assert.assertTrue(latestOnWhereBelow, latestOnWhereBelow.contains(isBatchEngine() ? "Latest By" : "LatestBy")
                    && latestOnWhereBelow.contains(isBatchEngine() ? "v > 10" : "10<v"));
            Assert.assertEquals(latestOnWhereBelow, 1, countOccurrences(latestOnWhereBelow, "md5("));

            final String intervalSubqSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM c WHERE ts >= '2024-01-05T02:00:00.000000Z' LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(intervalSubqSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String intervalSubqBelow = planFrom(intervalSubqSql, "Hash Join Light");
            Assert.assertTrue(intervalSubqBelow, intervalSubqBelow.contains(isBatchEngine() ? "Interval Scan table: c" : "Interval forward scan on: c"));
            Assert.assertEquals(intervalSubqBelow, 1, countOccurrences(intervalSubqBelow, "md5("));

            final String distinctSubqSql = """
                    SELECT sub.id, sub.sym, b.k
                    FROM (
                        SELECT id, s, sym FROM a
                        WHERE sym IN (SELECT DISTINCT idx_sym FROM c2 WHERE ts >= '2024-01-06T00:00:00.000000Z')
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(distinctSubqSql)
                    .noLeakCheck()
                    .returns("id\tsym\tk\n2\ts2\t2\n4\ts2\t4\n");
            final String distinctBelow = planFrom(distinctSubqSql, "Hash Join Light");
            Assert.assertTrue(distinctBelow, distinctBelow.contains(isBatchEngine() ? "Interval Scan table: c2" : "Interval forward scan on: c2"));
            Assert.assertEquals(distinctBelow, 1, countOccurrences(distinctBelow, "md5("));

            final String boolSubqFalseSql = """
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE (SELECT active FROM instruments WHERE sym = 'DEAD' LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(boolSubqFalseSql)
                    .noLeakCheck()
                    .returns("id\tk\n");

            final String boolSubqTrueSql = """
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE (SELECT active FROM instruments WHERE sym = 'AAPL' LIMIT 1) AND id = 4
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(boolSubqTrueSql)
                    .noLeakCheck()
                    .returns("id\tk\n4\t4\n");

            final String sharedCteSql = """
                    WITH shared_c AS (
                        SELECT k, v FROM c WHERE v > 10
                    )
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM shared_c LIMIT 1)
                          AND id <= (SELECT max(k) FROM shared_c)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(sharedCteSql)
                    .noLeakCheck()
                    .returns("id\tk\n4\t4\n");

            // 9) Nested re-entrant RIGHT JOIN + md5 inside sibling subquery
            final String reentrantSubqSql = """
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (
                            SELECT max(x.id) FROM a x RIGHT JOIN b y ON x.id = y.k
                            WHERE x.id < 3 AND md5(x.s) IS NOT NULL
                        )
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(reentrantSubqSql)
                    .noLeakCheck()
                    .returns("id\tk\n2\t2\n3\t3\n4\t4\n");
            final String reentrantPlan = explainPlan(reentrantSubqSql);
            Assert.assertEquals(reentrantPlan, 2, countOccurrences(reentrantPlan, "md5("));
            Assert.assertTrue(reentrantPlan, reentrantPlan.contains(isBatchEngine() ? "id < 3" : "id<3"));

            final String intrinsicSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s, idx_sym FROM a
                        WHERE idx_sym = 's2' AND id >= (SELECT k FROM c WHERE c.v > 10 LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(intrinsicSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String intrinsicBelow = planFrom(intrinsicSql, "Hash Join Light");
            Assert.assertTrue(intrinsicBelow, (intrinsicBelow.contains(isBatchEngine() ? "Index Scan" : "Index forward scan on: idx_sym")
                    || intrinsicBelow.contains("Covering Index"))
                    && intrinsicBelow.contains(isBatchEngine() ? "v > 10" : "10<v"));
            Assert.assertEquals(intrinsicBelow, 1, countOccurrences(intrinsicBelow, "md5("));

            final String adaptiveSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s, idx_sym FROM a
                        WHERE idx_sym ~ '^s' AND id >= (SELECT k FROM c WHERE c.v > 10 LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(adaptiveSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String adaptiveBelow = planFrom(adaptiveSql, "Hash Join Light");
            Assert.assertTrue(adaptiveBelow, adaptiveBelow.contains(isBatchEngine() ? "idx_sym ~ '^s'" : "AdaptiveSymbolPattern")
                    && adaptiveBelow.contains(isBatchEngine() ? "v > 10" : "10<v"));
            // Batch prints the single pushed scan filter once; legacy AdaptiveSymbolPattern prints both routes.
            Assert.assertEquals(adaptiveBelow, isBatchEngine() ? 1 : 2, countOccurrences(adaptiveBelow, "md5("));
        });
    }

    @Test
    public void testEquiRightJoinExpensivePredicatesAlone() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String[] predicates = {
                    "md5(a.s) IS NOT NULL",
                    "md5(a.str) IS NOT NULL",
                    "md5(a.bin) IS NOT NULL",
                    "sha1(a.s) IS NOT NULL",
                    "sha1(a.str) IS NOT NULL",
                    "sha1(a.bin) IS NOT NULL",
                    "sha256(a.s) IS NOT NULL",
                    "sha256(a.str) IS NOT NULL",
                    "sha256(a.bin) IS NOT NULL",
                    "a.s ~ '[a-z]+[0-9]+'",
                    "a.str ~ '[a-z]+[0-9]+'",
                    "a.s LIKE '%a%1%'",
                    "a.s ILIKE '%A%1%'",
                    "a.str LIKE '%a%1%'",
                    "glob(a.str, '*a*1*')",
                    "json_extract(a.j, '$.k') = 'v1'",
                    "lower(a.s) > ''",
                    "lower(a.str) > ''",
                    "upper(a.s) > ''",
                    "upper(a.str) > ''",
                    "split_part(a.s, 'a', 1) > ''",
                    "split_part(a.str, 'a', 1) > ''",
                    "to_str(a.ts, 'yyyy-MM-dd') > ''",
                    "concat(a.s, a.s) > ''",
                    "concat(a.str, a.str) > ''",
                    "substring(a.s, 1, 3) > ''",
                    "substring(a.str, 1, 3) > ''",
                    "trim(a.s) > ''",
                    "ltrim(a.s) > ''",
                    "rtrim(a.s) > ''",
                    "trim(a.str) > ''",
                    "left(a.s, 3) > ''",
                    "right(a.s, 3) > ''",
                    "quote_ident(a.s) > ''",
                    "base64(a.bin, 16) > ''",
                    "a.c::string = '1'",
                    "a.str::double > 0",
                    "to_timestamp(a.s, 'yyyy-MM-dd') IS NOT NULL",
                    "to_date(a.str, 'yyyy-MM-dd') IS NOT NULL",
                    "strpos(a.s, 'a') > 0",
                    "strpos(a.str, 'a') > 0",
                    "a.s LIKE '%alpha1234%'",
                    "a.str ILIKE '%alpha%'",
            };

            for (String where : predicates) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where;
                assertMatchesReference(sql, equiRightJoinRef(where, ""));
                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertEquals(sql + '\n' + below, 1, countOccurrences(below, isBatchEngine() ? "filter:" : "Filter"));
            }

            // these fail on a value of a column, past a configured size or out of a coordinate's range, so they filter
            // the rows the join keeps
            for (String[] fallible : new String[][]{
                    {"regexp_replace(a.s, '[0-9]+', 'X') > ''", "regexp_replace("},
                    {"regexp_replace(a.str, '[0-9]+', 'X') > ''", "regexp_replace("},
                    {"geo_distance_meters(a.lat, a.lon, 0.0, 0.0) < 500000", "geo_distance_meters("},
                    {"replace(a.s, 'a', 'b') > ''", "replace("},
                    {"replace(a.str, 'a', 'b') > ''", "replace("},
                    {"lpad(a.s, 10) > ''", "lpad("},
                    {"lpad(a.s, 10, 'x') > ''", "lpad("},
                    {"lpad(a.str, 10) > ''", "lpad("},
                    {"lpad(a.str, 10, 'x') > ''", "lpad("},
                    {"rpad(a.s, 10) > ''", "rpad("},
                    {"rpad(a.s, 10, 'x') > ''", "rpad("},
                    {"rpad(a.str, 10) > ''", "rpad("},
                    {"rpad(a.str, 10, 'x') > ''", "rpad("},
                    {"geo_within_radius_latlon(a.lat, a.lon, a.lat, a.lon, 100.0)", "geo_within_radius_latlon("},
            }) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + fallible[0];
                assertMatchesReference(sql, equiRightJoinRef(fallible[0], ""));
                assertEvaluatedAboveJoin(sql, fallible[1], fallible[1]);
            }

            bindVariableService.clear();
            bindVariableService.setStr(0, "%a%1%");
            final String bindLikeWhere = "a.id > 0 AND a.s LIKE $1";
            final String bindLikeSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + bindLikeWhere;
            assertMatchesReference(bindLikeSql, equiRightJoinRef(bindLikeWhere, ""));
            final String bindLikeBelow = planFrom(bindLikeSql, "Hash Join Light");
            assertEvaluatedInOrder(bindLikeBelow, isBatchEngine() ? "filter: a.id > 0 AND " : "filter: (0<id and ", isBatchEngine() ? "$1" : "$0::string");
        });
    }

    @Test
    public void testEquiRightJoinCheapPredicatesAndManyCheapConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String[][] cheapCases = {
                    {"a.id > 0", "filter: 0<id", "filter: a.id > 0"},
                    {"a.s = 'alpha1'", "filter: s='alpha1'", "filter: a.s = 'alpha1'"},
                    {"a.s LIKE '%alpha%'", "filter: s like %alpha%", "filter: a.s LIKE '%alpha%'"},
                    {"length(a.s) > 3", "filter: 3<length(s)", "filter: length(a.s) > 3"},
                    {"a.sym ~ '^s1'", "filter: sym ~ ^s1", "filter: a.sym ~ '^s1'"},
                    {"a.sym::string = 's1'", "filter: sym::string='s1'", "filter: a.sym::STRING = 's1'"},
                    {"coalesce(a.s, 'z') = 'alpha1'", "coalesce(s,'z')='alpha1'", "coalesce(a.s, 'z') = 'alpha1'"},
                    {"nullif(a.s, 'zzz') = 'alpha1'", "nullif(s,'zzz')='alpha1'", "nullif(a.s, 'zzz') = 'alpha1'"},
                    {"CASE WHEN a.id > 0 THEN a.s ELSE 'z' END = 'alpha1'", "case(", "case("},
                    {"(a.id::double + a.c::double) * 1.5 > 0", "Filter", "filter:"},
            };
            for (String[] c : cheapCases) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + c[0];
                assertMatchesReference(sql, equiRightJoinRef(c[0], ""));
                final String below = planFrom(sql, "Hash Join Light");
                // Batch formats expressions in SQL syntax with uppercase keywords and spaces.
                Assert.assertTrue(sql + '\n' + below, below.contains(isBatchEngine() ? c[2] : c[1]));
            }

            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            final String foldedRtIntervalWhere = "a.id > 0 AND a.ts >= to_timestamp($1, 'yyyy-MM-dd')";
            final String foldedRtIntervalSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + foldedRtIntervalWhere;
            assertMatchesReference(foldedRtIntervalSql, equiRightJoinRef(foldedRtIntervalWhere, ""));
            final String foldedRtIntervalBelow = planFrom(foldedRtIntervalSql, "Hash Join Light");
            Assert.assertTrue(foldedRtIntervalBelow, foldedRtIntervalBelow.contains(batchExprToken("0<id")));
            Assert.assertTrue(foldedRtIntervalBelow, foldedRtIntervalBelow.contains(isBatchEngine() ? "Interval Scan table: a" : "Interval forward scan on: a"));

            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha");
            final String foldedRtFilterWhere = "a.id > 0 AND a.c >= strpos($1, 'a')";
            final String foldedRtFilterSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + foldedRtFilterWhere;
            assertMatchesReference(foldedRtFilterSql, equiRightJoinRef(foldedRtFilterWhere, ""));
            final String foldedRtFilterBelow = planFrom(foldedRtFilterSql, "Hash Join Light");
            Assert.assertTrue(foldedRtFilterBelow, foldedRtFilterBelow.contains(batchExprToken("0<id")));
            Assert.assertTrue(foldedRtFilterBelow, foldedRtFilterBelow.contains(isBatchEngine() ? "strpos($1, 'a')" : "strpos($0::string,'a')"));

            final StringBuilder manyOr = new StringBuilder("(a.c = 1");
            for (int i = 2; i <= 35; i++) {
                manyOr.append(" OR a.c = ").append(i);
            }
            manyOr.append(')');
            final String manyOrWhere = manyOr.toString();
            final String manyOrSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + manyOrWhere;
            assertMatchesReference(manyOrSql, equiRightJoinRef(manyOrWhere, ""));
            final String manyOrBelow = planFrom(manyOrSql, "Hash Join Light");
            Assert.assertTrue(manyOrBelow, manyOrBelow.contains(isBatchEngine() ? "filter:" : "Filter"));
            Assert.assertTrue(manyOrBelow, manyOrBelow.contains(isBatchEngine() ? "35" : "c=35"));

            final StringBuilder manyCheap = new StringBuilder("a.id > 0");
            for (int i = 1; i <= 35; i++) {
                manyCheap.append(" AND a.c != ").append(-i);
            }
            final String manyCheapWhere = manyCheap.toString();
            final String manyCheapSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + manyCheapWhere;
            assertMatchesReference(manyCheapSql, equiRightJoinRef(manyCheapWhere, ""));
            final String manyBelow = planFrom(manyCheapSql, "Hash Join Light");
            Assert.assertTrue(manyBelow, manyBelow.contains(isBatchEngine() ? "filter:" : "Async JIT Filter") || manyBelow.contains("Filter"));
            Assert.assertTrue(manyBelow, manyBelow.contains(isBatchEngine() ? "-35" : "c!=-35"));

            for (String where : new String[]{
                    "concat(a.s, a.s) > ''",
                    "trim(a.s) > ''",
                    "a.c::string = '1'",
            }) {
                final String amplifiedSql = "SELECT a.id, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE " + where;
                final String amplifiedRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE " + where;
                assertMatchesReference(amplifiedSql, amplifiedRef);
                final String ampBelow = planFrom(amplifiedSql, "Cross Join");
                Assert.assertTrue(amplifiedSql + '\n' + ampBelow, ampBelow.contains(isBatchEngine() ? "filter:" : "Filter"));
            }
        });
    }

    @Test
    public void testEquiRightJoinExpensivePredicateWithCheapSibling() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String[] predicates = {
                    "a.id > 0 AND md5(a.s) IS NOT NULL",
                    "md5(a.s) IS NOT NULL AND a.id > 0",
                    "a.id > 0 AND a.s ~ '[a-z]+[0-9]+'",
                    "a.id > 0 AND a.s !~ '^zzz$'",
                    "a.id > 0 AND a.str !~ '^zzz$'",
                    "a.id > 0 AND sha256(a.s) IS NOT NULL",
                    "a.id > 0 AND json_extract(a.j, '$.k') = 'v1'",
                    "a.id > 0 AND md5(a.s) IS NULL",
                    "a.id > 0 AND (md5(a.s) IS NOT NULL OR a.c = 1)",
                    "a.id > 0 AND concat(a.s, '_x', a.s) != ''",
                    "a.id > 0 AND substring(a.s, 1, 3) != ''",
                    "a.id > 0 AND trim(a.s) != ''",
                    "a.id > 0 AND coalesce(trim(a.s), 'z') > ''",
                    "a.id > 0 AND CASE WHEN a.c > 0 THEN concat(a.s, '_x') ELSE 'z' END > ''",
                    "a.id > 0 AND a.c::string != ''",
                    "a.id > 0 AND strpos(a.s, 'a') > 0",
                    "a.id > 0 AND to_timestamp(a.s, 'yyyy-MM-dd') IS NULL",
            };

            for (String where : predicates) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where;
                assertMatchesReference(sql, equiRightJoinRef(where, ""));
                final String below = planFrom(sql, "Hash Join Light");
                if (isBatchEngine()) {
                    // Batch also copies the cheap key bound a.id > 0 transitively onto b as b.k > 0.
                    Assert.assertEquals(sql + '\n' + below, 2, countOccurrences(below, "filter:"));
                    Assert.assertTrue(sql + '\n' + below, below.contains("filter: b.k > 0"));
                } else {
                    Assert.assertEquals(sql + '\n' + below, 1, countOccurrences(below, "Filter"));
                }
                final String expectedConjunct = isBatchEngine()
                        ? (where.endsWith("a.id > 0") ? " AND a.id > 0" : "filter: a.id > 0 AND ")
                        : (where.endsWith("a.id > 0") ? " and 0<id)" : "filter: (0<id and ");
                Assert.assertTrue(sql + '\n' + below, below.contains(expectedConjunct));
            }
            // regexp_replace() fails on a result above the configured size, so it filters the rows the join keeps
            final String regexpWhere = "a.id > 0 AND regexp_replace(a.s, '[0-9]+', 'X') != ''";
            final String regexpSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + regexpWhere;
            assertMatchesReference(regexpSql, equiRightJoinRef(regexpWhere, ""));
            assertEvaluatedAboveJoin(regexpSql, "regexp_replace(", "regexp_replace(", "0<id");
        });
    }

    @Test
    public void testEquiRightJoinPreservesAccessPathsWithExpensiveSibling() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String intervalAndMd5Where = "a.ts IN '2024-01-05' AND md5(a.s) IS NOT NULL";
            final String intervalAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + intervalAndMd5Where;
            assertMatchesReference(intervalAndMd5, equiRightJoinRef(intervalAndMd5Where, ""));
            final String intervalBelow = planFrom(intervalAndMd5, "Hash Join Light");
            Assert.assertTrue(intervalBelow, intervalBelow.contains(isBatchEngine() ? "Interval Scan table: a" : "Interval forward scan on: a"));
            Assert.assertEquals(intervalBelow, 1, countOccurrences(intervalBelow, "md5("));

            final String idxEqAndMd5Where = "a.idx_sym = 's1' AND md5(a.s) IS NOT NULL";
            final String idxEqAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + idxEqAndMd5Where;
            assertMatchesReference(idxEqAndMd5, equiRightJoinRef(idxEqAndMd5Where, ""));
            final String idxEqBelow = planFrom(idxEqAndMd5, "Hash Join Light");
            Assert.assertTrue(idxEqBelow, idxEqBelow.contains(isBatchEngine() ? "Index Scan" : "Index forward scan on: idx_sym")
                    || idxEqBelow.contains("Covering Index"));
            Assert.assertEquals(idxEqBelow, 1, countOccurrences(idxEqBelow, "md5("));

            final String idxPatAndMd5Where = "a.idx_sym ~ '^s1' AND md5(a.s) IS NOT NULL";
            final String idxPatAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + idxPatAndMd5Where;
            assertMatchesReference(idxPatAndMd5, equiRightJoinRef(idxPatAndMd5Where, ""));
            final String idxPatBelow = planFrom(idxPatAndMd5, "Hash Join Light");
            Assert.assertTrue(idxPatBelow, idxPatBelow.contains(isBatchEngine() ? "idx_sym ~ '^s1'" : "idx_sym ~ ^s1"));
            // Legacy prints the filter under both routes; batch prints a single Index Scan filter.
            Assert.assertEquals(idxPatBelow, isBatchEngine() ? 1 : 2, countOccurrences(idxPatBelow, "md5("));
        });
    }

    @Test
    public void testExecutionModesJitOffParallelOffErrorsAndReentrancy() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            final int callerJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);

                        final String directMd5Where = "md5(a.s) IS NOT NULL";
                        final String directMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + directMd5Where;
                        assertMatchesReference(directMd5, equiRightJoinRef(directMd5Where, ""));
                        final String directMd5Below = planFrom(directMd5, "Hash Join Light");
                        Assert.assertTrue("jit=" + jitMode + ", parallel=" + isParallel + '\n' + directMd5Below,
                                directMd5Below.contains(isBatchEngine() ? "filter: md5(a.s) IS NOT NULL" : "filter: md5(s) is not null"));

                        final String directMixedWhere = "a.id > 0 AND md5(a.s) IS NOT NULL";
                        final String directMixed = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + directMixedWhere;
                        assertMatchesReference(directMixed, equiRightJoinRef(directMixedWhere, ""));
                        final String directMixedBelow = planFrom(directMixed, "Hash Join Light");
                        Assert.assertTrue(directMixedBelow, directMixedBelow.contains(isBatchEngine() ? "filter: a.id > 0 AND md5(a.s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));
                        Assert.assertEquals(directMixedBelow, 1, countOccurrences(directMixedBelow, "md5("));

                        final String nonEquiMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + directMixedWhere;
                        assertMatchesReference(nonEquiMd5, nonEquiRightJoinRef(directMixedWhere));
                        final String nonEquiBelow = planFrom(nonEquiMd5, "Cross Join");
                        Assert.assertEquals(nonEquiBelow, 1, countOccurrences(nonEquiBelow, isBatchEngine() ? "filter: a.id > 0 AND md5(a.s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }

            final String badDirect = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND a.s ~ '['";
            assertException(badDirect, badDirect.indexOf("'['") + 1, "Unclosed character class");

            final String badRescanned = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE a.id > 0 AND a.s ~ '['";
            assertException(badRescanned, badRescanned.indexOf("'['") + 1, "Unclosed character class");

            // Re-entrancy: a scalar subquery with its own RIGHT JOIN + md5 inside an outer RIGHT JOIN WHERE
            final String reentrant = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.id > (SELECT min(x.id) - 1 FROM a x RIGHT JOIN b y ON x.id = y.k WHERE md5(x.s) IS NOT NULL)"
                    + " AND md5(a.s) IS NOT NULL";
            assertQuery(reentrant)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String reentrantPlan = explainPlan(reentrant);
            final int firstOuterJoin = reentrantPlan.indexOf(batchPlanMarker("Hash Join Light"));
            Assert.assertTrue(reentrantPlan, firstOuterJoin > 0);
            Assert.assertEquals(reentrantPlan, 2, countOccurrences(reentrantPlan, "md5("));
        });
    }

    @Test
    public void testFullJoinEquiAndNonEquiExpensivePredicates() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String equiFull = "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    equiFull,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a FULL JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String equiFullBelow = planFrom(equiFull, "Hash Left Outer Join Light");
            Assert.assertTrue(equiFullBelow, isBatchEngine()
                    ? equiFullBelow.contains("filter: a.id > 0 AND md5(a.s) IS NOT NULL")
                    : (equiFullBelow.contains(EXPECTED_ASYNC_FILTER) && equiFullBelow.contains("filter: (0<id and md5(s) is not null)")));
            Assert.assertEquals(equiFullBelow, 1, countOccurrences(equiFullBelow, "md5("));

            final String nonEquiFullMixed = "SELECT a.id, b.k FROM a FULL JOIN b ON a.v > b.v WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    nonEquiFullMixed,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a FULL JOIN b ON a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String nonEquiFullMixedBelow = planFrom(nonEquiFullMixed, "Nested Loop Left Join");
            Assert.assertTrue(nonEquiFullMixedBelow, nonEquiFullMixedBelow.contains(isBatchEngine() ? "filter: a.id > 0 AND md5(a.s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));
            Assert.assertEquals(nonEquiFullMixedBelow, 1, countOccurrences(nonEquiFullMixedBelow, "md5("));

            final String nonEquiFullMd5 = "SELECT a.id, b.k FROM a FULL JOIN b ON a.v > b.v WHERE md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    nonEquiFullMd5,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a FULL JOIN b ON a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE md5(a.s) IS NOT NULL"
            );
            final String nonEquiFullMd5Below = planFrom(nonEquiFullMd5, "Nested Loop Left Join");
            Assert.assertTrue(nonEquiFullMd5Below, nonEquiFullMd5Below.contains(isBatchEngine() ? "filter: md5(a.s) IS NOT NULL" : "filter: md5(s) is not null"));
        });
    }

    @Test
    public void testFunctionComplexityOverrides() throws Exception {
        // Tests legacy VirtualRecordCursorFactory.getColumnComplexity() overrides.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            createRichTables();
            Assert.assertTrue(exprComplexity("md5(s) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("md5(str) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("md5(bin) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha1(s) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha1(bin) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha256(s) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha256(bin) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("s ~ '[a-z]+'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("s !~ '[a-z]+'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("str !~ '[a-z]+'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("regexp_replace(s, 'a', 'b') != ''") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("s LIKE '%a%b%'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("glob(str, '*a*')") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("json_extract(j, '$.k') = 'v1'") >= Function.COMPLEXITY_JSON);
            Assert.assertTrue(exprComplexity("geo_distance_meters(lat, lon, 0.0, 0.0) < 100") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("replace(s, 'a', 'b') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("replace(str, 'a', 'b') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lower(s) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lower(str) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("upper(s) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("upper(str) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("split_part(s, 'a', 1) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("split_part(str, 'a', 1) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("split_part(str, 'a'::char, 1) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(s, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(s, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(str, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(str, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(s, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(s, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(str, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(str, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("to_str(ts, 'yyyy-MM-dd') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("to_str(ts::date, 'yyyy-MM-dd') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("array_sort(ARRAY[lat, lon])[1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("array_sort(ARRAY[lat, lon], true)[1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("array_sort(ARRAY[lat, lon], true, true)[1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("matmul(ARRAY[[lat, lon]], ARRAY[[lat], [lon]])[1, 1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("geo_within_radius_latlon(lat, lon, lat, lon, 100.0)") >= Function.COMPLEXITY_GEO);

            Assert.assertTrue(exprComplexity("concat(s, '_x') > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("substring(s, 1, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("substring(str, 1, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("trim(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("ltrim(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("rtrim(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("trim(str) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("left(s, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("right(s, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("quote_ident(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("base64(bin, 16) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("c::string = '1'") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("str::double > 0") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_timestamp(s, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_timestamp(str, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_date(s, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_date(str, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_pg_date(s) IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_pg_date(str) IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("strpos(s, 'a') > 0") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("strpos(str, 'a') > 0") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("s LIKE '%alpha1234%'") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("str ILIKE '%alpha%'") >= Function.COMPLEXITY_STRING_OP);

            execute("CREATE TABLE a_arr (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_arr VALUES (1, ARRAY[1.0, 2.0, 3.0], '2024-01-05T01:00:00.000000Z'), (2, ARRAY[4.0, 5.0], '2024-01-05T02:00:00.000000Z')");
            for (String arrExpr : new String[]{
                    "array_sum(arr) > 0",
                    "array_avg(arr) > 0",
                    "array_min(arr) > 0",
                    "array_max(arr) > 0",
                    "array_count(arr) > 0",
                    "array_stddev(arr) >= 0",
                    "dot_product(arr, arr) > 0",
                    "array_position(arr, 1.0) > 0",
            }) {
                Assert.assertTrue(arrExpr, exprComplexityOn("a_arr", arrExpr) >= Function.COMPLEXITY_GEO);
            }
            for (String arrStrOpExpr : new String[]{
                    "insertion_point(arr, 2.0) > 0",
                    "array_cum_sum(arr)[1] > 0",
                    "array_reverse(arr)[1] > 0",
                    "(arr + arr)[1] > 0",
            }) {
                Assert.assertTrue(arrStrOpExpr, exprComplexityOn("a_arr", arrStrOpExpr) >= Function.COMPLEXITY_STRING_OP);
            }
            Assert.assertTrue(exprComplexityOn("a_arr", "arr[1] > 0") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexityOn("a_arr", "dim_length(arr, 1) > 0") < Function.COMPLEXITY_STRING_OP);

            for (String arrSql : new String[]{
                    "SELECT a.id, b.k FROM a_arr a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND array_sum(a.arr) > 0",
                    "SELECT a.id, b.k FROM a_arr a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND array_cum_sum(a.arr)[1] > 0",
            }) {
                final String arrBelow = planFrom(arrSql, "Hash Join Light");
                assertEvaluatedInOrder(arrBelow, "filter: (0<id and ", arrSql.contains("array_sum") ? "array_sum" : "array_cum_sum");
            }

            bindVariableService.clear();
            bindVariableService.setStr(0, "%a%");
            Assert.assertTrue(exprComplexity("s LIKE $1") >= Function.COMPLEXITY_REGEX);

            Assert.assertTrue(exprComplexity("id > 0") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("s = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("s LIKE '%alpha%'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("length(s) > 3") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("sym ~ '^s1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("sym::string = 's1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("coalesce(s, 'z') = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("nullif(s, 'z') = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("CASE WHEN id > 0 THEN s ELSE 'z' END = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("trim('  abc  ') = 'abc'") < Function.COMPLEXITY_STRING_OP);
        }));
    }

    @Test
    public void testHashJoinGroupByWithExpensiveFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            final String sql = "SELECT b.k, count(*) FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL GROUP BY b.k ORDER BY b.k";
            assertMatchesReference(
                    sql,
                    "SELECT a.k, count(*) FROM (SELECT a.id, b.k, a.s FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL GROUP BY a.k ORDER BY a.k"
            );
            final String plan = explainPlan(sql);
            Assert.assertEquals(plan, 1, countOccurrences(plan, "md5("));
        });
    }

    @Test
    public void testMultiRightJoinCheapAndExpensivePredicates() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (2), (NULL), (NULL)");

            final String multiRefPrefix = "SELECT count(*) FROM (SELECT a.c, a.s FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k LIMIT 1_000_000_000) a WHERE ";

            final String sql = "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k"
                    + " WHERE md5(a.s) IS NOT NULL AND a.c > 0";
            assertMatchesReference(sql, multiRefPrefix + "md5(a.s) IS NOT NULL AND a.c > 0");
            final String plan = explainPlan(sql);
            Assert.assertEquals(plan, 1, countOccurrences(plan, "md5("));
            Assert.assertEquals(plan, 2, countOccurrences(plan, batchPlanMarker("Hash Join Light")));
            Assert.assertFalse(plan, plan.contains(batchPlanMarker("Hash Right Outer Join")));
            Assert.assertTrue(plan, plan.contains(isBatchEngine() ? "filter: md5(a.s) IS NOT NULL AND a.c > 0" : "filter: (md5(s) is not null and 0<c)"));
            if (!isBatchEngine()) {
                Assert.assertFalse(plan, plan.contains("0<a.c"));
            } else {
                // Batch renders a.c > 0 inside the scan filter; verify it appears once and is not duplicated above the join.
                Assert.assertEquals(plan, 1, countOccurrences(plan, "a.c > 0"));
            }

            final String sqlEq = "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k"
                    + " WHERE md5(a.s) IS NOT NULL AND a.c = 1";
            assertMatchesReference(sqlEq, multiRefPrefix + "md5(a.s) IS NOT NULL AND a.c = 1");
            final String planEq = explainPlan(sqlEq);
            Assert.assertEquals(planEq, 1, countOccurrences(planEq, "md5("));
            Assert.assertEquals(planEq, 2, countOccurrences(planEq, batchPlanMarker("Hash Join Light")));
            Assert.assertFalse(planEq, planEq.contains(batchPlanMarker("Hash Right Outer Join")));
            Assert.assertTrue(planEq, planEq.contains(isBatchEngine() ? "filter: md5(a.s) IS NOT NULL AND a.c = 1" : "filter: (md5(s) is not null and c=1)"));
            if (!isBatchEngine()) {
                Assert.assertFalse(planEq, planEq.contains("a.c=1"));
            } else {
                // Batch renders a.c = 1 inside the scan filter; verify it appears once and is not duplicated above the join.
                Assert.assertEquals(planEq, 1, countOccurrences(planEq, "a.c = 1"));
            }

            final String sqlConcat = "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k"
                    + " WHERE concat(a.s, a.s) > '' AND a.c > 0";
            assertMatchesReference(sqlConcat, multiRefPrefix + "concat(a.s, a.s) > '' AND a.c > 0");
            final String planConcat = explainPlan(sqlConcat);
            Assert.assertEquals(planConcat, 1, countOccurrences(planConcat, "concat("));
            Assert.assertEquals(planConcat, 2, countOccurrences(planConcat, batchPlanMarker("Hash Join Light")));
            Assert.assertFalse(planConcat, planConcat.contains(batchPlanMarker("Hash Right Outer Join")));
            Assert.assertTrue(planConcat, planConcat.contains(isBatchEngine() ? "filter: concat(a.s, a.s) > '' AND a.c > 0" : "filter: (''<concat([s,s]) and 0<c)"));
            if (!isBatchEngine()) {
                Assert.assertFalse(planConcat, planConcat.contains("0<a.c"));
            } else {
                // Batch renders a.c > 0 inside the scan filter; verify it appears once and is not duplicated above the join.
                Assert.assertEquals(planConcat, 1, countOccurrences(planConcat, "a.c > 0"));
            }
        });
    }

    @Test
    public void testNonEquiRightJoinExpensivePredicates() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            for (String where : new String[]{
                    "md5(a.s) IS NOT NULL",
                    "a.id > 0",
                    "a.id > 0 AND md5(a.s) IS NOT NULL",
                    "a.s ~ '^alpha'",
            }) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + where;
                assertMatchesReference(sql, nonEquiRightJoinRef(where));
                final String below = planFrom(sql, "Cross Join");
                Assert.assertEquals(sql + '\n' + below, 1, countOccurrences(below, isBatchEngine() ? "filter:" : "Filter"));
            }

            final String intervalAndMd5Where = "a.ts IN '2024-01-05' AND md5(a.s) IS NOT NULL";
            final String intervalAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + intervalAndMd5Where;
            assertMatchesReference(intervalAndMd5, nonEquiRightJoinRef(intervalAndMd5Where));
            final String intervalBelow = planFrom(intervalAndMd5, "Cross Join");
            Assert.assertTrue(intervalBelow, intervalBelow.contains(isBatchEngine() ? "Interval Scan table: a" : "Interval forward scan on: a"));
            Assert.assertEquals(intervalBelow, 1, countOccurrences(intervalBelow, "md5("));

            final String idxAndMd5Where = "a.idx_sym = 's1' AND md5(a.s) IS NOT NULL";
            final String idxAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + idxAndMd5Where;
            assertMatchesReference(idxAndMd5, nonEquiRightJoinRef(idxAndMd5Where));
            final String idxBelow = planFrom(idxAndMd5, "Cross Join");
            Assert.assertTrue(idxBelow, idxBelow.contains(isBatchEngine() ? "Index Scan" : "Index forward scan on: idx_sym")
                    || idxBelow.contains("Covering Index"));
            Assert.assertEquals(idxBelow, 1, countOccurrences(idxBelow, "md5("));

            final String subqNonEqui = "SELECT s.id, b.k FROM (SELECT id, v, s FROM a) s RIGHT JOIN b ON s.v > b.v"
                    + " WHERE s.id > 0 AND md5(s.s) IS NOT NULL";
            assertMatchesReference(
                    subqNonEqui,
                    "SELECT s.id, s.k FROM (SELECT s.id, b.k, s.s FROM (SELECT id, v, s FROM a) s RIGHT JOIN b ON s.v > b.v LIMIT 1_000_000_000) s"
                            + " WHERE s.id > 0 AND md5(s.s) IS NOT NULL"
            );
            final String subqNonEquiBelow = planFrom(subqNonEqui, "Cross Join");
            Assert.assertEquals(subqNonEquiBelow, 1, countOccurrences(subqNonEquiBelow, isBatchEngine() ? "filter: id > 0 AND md5(s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));

            final String nestedMonotonic = "SELECT sub.id, b2.k FROM ("
                    + "SELECT a.id, a.v, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k"
                    + ") sub RIGHT JOIN b b2 ON sub.v > b2.v WHERE md5(sub.s) IS NOT NULL";
            assertMatchesReference(
                    nestedMonotonic,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, b2.k, sub.s FROM ("
                            + "SELECT a.id, a.v, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k"
                            + ") sub RIGHT JOIN b b2 ON sub.v > b2.v LIMIT 1_000_000_000) sub WHERE md5(sub.s) IS NOT NULL"
            );
            final String nestedMonotonicBelow = planFrom(nestedMonotonic, "Cross Join");
            Assert.assertEquals(nestedMonotonicBelow, 1, countOccurrences(nestedMonotonicBelow, "md5("));
        });
    }

    @Test
    public void testSubqueryCteViewUnionLatestOnAndUserOwnWhere() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String outerWhereSubq = "SELECT * FROM (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k)"
                    + " WHERE id > 0 AND md5(s) IS NOT NULL";
            assertMatchesReference(
                    outerWhereSubq,
                    "SELECT * FROM (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000)"
                            + " WHERE id > 0 AND md5(s) IS NOT NULL"
            );
            final String outerWhereBelow = planFrom(outerWhereSubq, "Hash Join Light");
            Assert.assertTrue(outerWhereBelow, isBatchEngine()
                    ? outerWhereBelow.contains("filter: a.id > 0 AND md5(a.s) IS NOT NULL")
                    : (outerWhereBelow.contains(EXPECTED_ASYNC_FILTER) && outerWhereBelow.contains("filter: (0<id and md5(s) is not null)")));
            Assert.assertEquals(outerWhereBelow, 1, countOccurrences(outerWhereBelow, "md5("));

            // CTE wrapping RIGHT JOIN
            final String cteSql = "WITH j AS (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k)"
                    + " SELECT id, k FROM j WHERE md5(s) IS NOT NULL";
            assertMatchesReference(
                    cteSql,
                    "WITH j AS (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000)"
                            + " SELECT id, k FROM j WHERE md5(s) IS NOT NULL"
            );
            final String cteBelow = planFrom(cteSql, "Hash Join Light");
            Assert.assertEquals(cteBelow, 1, countOccurrences(cteBelow, "md5("));

            // View wrapping RIGHT JOIN
            execute("CREATE VIEW v_rj AS (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k)");
            final String viewSql = "SELECT id, k FROM v_rj WHERE md5(s) IS NOT NULL";
            assertQuery(viewSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String viewBelow = planFrom(viewSql, "Hash Join Light");
            Assert.assertEquals(viewBelow, 1, countOccurrences(viewBelow, "md5("));

            final String unionSql = "SELECT u.id, b.k FROM (SELECT id, s FROM a UNION ALL SELECT id, s FROM a) u"
                    + " RIGHT JOIN b ON u.id = b.k WHERE u.id > 0 AND md5(u.s) IS NOT NULL";
            assertQuery(unionSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n1\t1\n2\t2\n");
            final String unionBelow = planFrom(unionSql, "Hash Join Light");
            // Batch pushes the filter into both Union All branches (2 scans); legacy applies one filter above Union All.
            Assert.assertEquals(unionBelow, isBatchEngine() ? 2 : 1, countOccurrences(unionBelow, "md5("));
            Assert.assertTrue(unionBelow, unionBelow.contains(isBatchEngine() ? "filter: id > 0 AND md5(s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));

            final String userOwnWhere = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE md5(s) IS NOT NULL) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0";
            assertQuery(userOwnWhere)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String userOwnBelow = planFrom(userOwnWhere, "Hash Join Light");
            Assert.assertTrue(userOwnBelow, userOwnBelow.contains(isBatchEngine() ? "md5(s) IS NOT NULL" : "md5(s) is not null"));

            // Timestamp offset (and_offset) pushdown through subquery + md5 sibling
            final String offsetSql = "SELECT sub.id, b.k FROM (SELECT id, s, dateadd('h', 1, ts) ts2 FROM a) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.ts2 IN '2024-01-05' AND md5(sub.s) IS NOT NULL";
            assertQuery(offsetSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String offsetBelow = planFrom(offsetSql, "Hash Join Light");
            Assert.assertTrue(offsetBelow, offsetBelow.contains(isBatchEngine() ? "Interval Scan table: a" : "Interval forward scan on: a"));
            Assert.assertEquals(offsetBelow, 1, countOccurrences(offsetBelow, "md5("));

            final String latestByEqui = "SELECT a.id, b.k FROM a LATEST BY sym"
                    + " RIGHT JOIN b ON a.id = b.k WHERE md5(a.s) IS NOT NULL";
            assertQuery(latestByEqui)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n2\t2\n");
            final String latestByEquiBelow = planFrom(latestByEqui, "Hash Join Light");
            Assert.assertEquals(latestByEquiBelow, 1, countOccurrences(latestByEquiBelow, "md5("));

            final String latestByNonEqui = "SELECT a.id, b.k FROM a LATEST BY sym"
                    + " RIGHT JOIN b ON a.v > b.v WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    latestByNonEqui,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a LATEST BY sym RIGHT JOIN b ON a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String latestByNonEquiBelow = planFrom(latestByNonEqui, "Cross Join");
            Assert.assertEquals(latestByNonEquiBelow, 1, countOccurrences(latestByNonEquiBelow, isBatchEngine() ? "filter: a.id > 0 AND md5(a.s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));

            // LATEST ON subquery before equi & non-equi RIGHT JOIN
            final String latestOnEqui = "SELECT s.id, b.k FROM (SELECT * FROM a LATEST ON ts PARTITION BY sym) s"
                    + " RIGHT JOIN b ON s.id = b.k WHERE md5(s.s) IS NOT NULL";
            assertQuery(latestOnEqui)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n2\t2\n");
            final String latestOnEquiBelow = planFrom(latestOnEqui, "Hash Join Light");
            Assert.assertEquals(latestOnEquiBelow, 1, countOccurrences(latestOnEquiBelow, "md5("));

            final String latestOnNonEqui = "SELECT s.id, b.k FROM (SELECT * FROM a LATEST ON ts PARTITION BY sym) s"
                    + " RIGHT JOIN b ON s.v > b.v WHERE s.id > 0 AND md5(s.s) IS NOT NULL";
            assertMatchesReference(
                    latestOnNonEqui,
                    "SELECT s.id, s.k FROM (SELECT s.id, b.k, s.s FROM (SELECT * FROM a LATEST ON ts PARTITION BY sym) s"
                            + " RIGHT JOIN b ON s.v > b.v LIMIT 1_000_000_000) s WHERE s.id > 0 AND md5(s.s) IS NOT NULL"
            );
            final String latestOnNonEquiBelow = planFrom(latestOnNonEqui, "Cross Join");
            Assert.assertEquals(latestOnNonEquiBelow, 1, countOccurrences(latestOnNonEquiBelow, isBatchEngine() ? "filter: id > 0 AND md5(s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("ALTER TABLE a CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final String equiMixedWhere = "a.id > 0 AND md5(a.s) IS NOT NULL";
            final String equiMixed = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + equiMixedWhere;
            assertMatchesReference(equiMixed, equiRightJoinRef(equiMixedWhere, ""));
            final String equiMixedBelow = planFrom(equiMixed, "Hash Join Light");
            Assert.assertTrue(equiMixedBelow, equiMixedBelow.contains(isBatchEngine() ? "filter: a.id > 0 AND md5(a.s) IS NOT NULL" : "filter: (0<id and md5(s) is not null)"));
            Assert.assertEquals(equiMixedBelow, 1, countOccurrences(equiMixedBelow, "md5("));

            final String nonEquiIntervalMd5Where = "a.ts IN '2024-01-05' AND md5(a.s) IS NOT NULL";
            final String nonEquiIntervalMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + nonEquiIntervalMd5Where;
            assertMatchesReference(nonEquiIntervalMd5, nonEquiRightJoinRef(nonEquiIntervalMd5Where));
            final String nonEquiBelow = planFrom(nonEquiIntervalMd5, "Cross Join");
            Assert.assertTrue(nonEquiBelow, nonEquiBelow.contains(isBatchEngine() ? "Interval Scan table: a" : "Interval forward scan on: a"));
            // Without a Stage-0 predicate, batch prints both filter and dictionary filter lines on parquet scans.
            Assert.assertEquals(nonEquiBelow, isBatchEngine() ? 2 : 1, countOccurrences(nonEquiBelow, "md5("));
        });
    }

    @Test
    public void testReadParquetUnderNonEquiRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            final String savedInputRoot = inputRoot;
            final boolean savedParallel = sqlExecutionContext.isParallelReadParquetEnabled();
            final boolean savedPruning = sqlExecutionContext.isParquetRowGroupPruningEnabled();
            try {
                inputRoot = root;
                // 500 rows encoded into 5 row groups of 100 rows each (RG0: 1..100, ..., RG4: 401..500).
                execute("""
                        CREATE TABLE pq_src AS (
                            SELECT
                                CAST(x AS INT) AS id,
                                CAST(x AS INT) AS v,
                                CAST('str_' || x AS STRING) AS s,
                                CAST('vc_' || x AS VARCHAR) AS vc
                            FROM long_sequence(500)
                        )
                        """);
                execute("CREATE TABLE pq_right (k INT, v INT)");
                execute("INSERT INTO pq_right VALUES (1, 100), (2, 240), (3, 300), (4, NULL)");

                try (
                        Path path = new Path();
                        PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                        TableReader reader = engine.getReader("pq_src");
                        DirectLongList bloomCols = new DirectLongList(3, MemoryTag.NATIVE_DEFAULT)
                ) {
                    path.of(root).concat("pq_src.parquet");
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    bloomCols.add(0);
                    bloomCols.add(2);
                    bloomCols.add(3);
                    PartitionEncoder.encodeWithOptions(
                            partitionDescriptor,
                            path,
                            ParquetCompression.COMPRESSION_UNCOMPRESSED,
                            true,
                            false,
                            100,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            bloomCols.getAddress(),
                            (int) bloomCols.size(),
                            0.01,
                            0.0,
                            -1,
                            -1L,
                            -1L
                    );
                    Assert.assertTrue(Files.exists(path.$()));
                }

                final String nativeSql = "SELECT a.id, b.k FROM pq_src a RIGHT JOIN pq_right b ON a.v > b.v WHERE a.id = 250 ORDER BY a.id, b.k";
                sink.clear();
                printSql(nativeSql);
                final String expected = sink.toString();

                for (boolean parallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelReadParquetEnabled(parallel);
                    sqlExecutionContext.setParquetRowGroupPruningEnabled(true);

                    final String pqSql = "SELECT p.id, b.k FROM read_parquet('pq_src.parquet') p"
                            + " RIGHT JOIN pq_right b ON p.v > b.v WHERE p.id = 250 ORDER BY p.id, b.k";
                    final String belowJoin = planFrom(pqSql, "Cross Join");
                    final String expectedScan = isBatchEngine()
                            ? "Function Scan table: read_parquet"
                            : (parallel ? "parquet page frame scan" : "parquet file sequential scan");
                    Assert.assertTrue(belowJoin, belowJoin.contains(expectedScan));
                    Assert.assertEquals(belowJoin, 1, countOccurrences(belowJoin, isBatchEngine() ? "  filter: p.id = 250" : "filter: id=250"));

                    assertQuery(pqSql)
                            .noLeakCheck()
                            .returns(expected);
                    // the join scans the filtered side once
                    Assert.assertEquals(4, countRowGroupsSkippedInSinglePass(pqSql));

                    final String regexSql = "SELECT p.id, b.k FROM read_parquet('pq_src.parquet') p"
                            + " RIGHT JOIN pq_right b ON p.v > b.v WHERE p.s ~ '^str_250$' ORDER BY p.id, b.k";
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery(regexSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());

                    final String mixedSql = "SELECT sub.id, b.k FROM (SELECT * FROM read_parquet('pq_src.parquet') WHERE v > 0) sub"
                            + " RIGHT JOIN pq_right b ON sub.v > b.v WHERE sub.id = 250 ORDER BY sub.id, b.k";
                    assertQuery(mixedSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(4, countRowGroupsSkippedInSinglePass(mixedSql));

                    sqlExecutionContext.setParquetRowGroupPruningEnabled(false);
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery(pqSql)
                            .noLeakCheck()
                            .returns(expected);
                    assertQuery(mixedSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());
                    sqlExecutionContext.setParquetRowGroupPruningEnabled(true);

                    final String nestedNonDetSql = "SELECT t.id, b.k FROM ("
                            + "SELECT * FROM (SELECT * FROM read_parquet('pq_src.parquet')) s WHERE rnd_int(0, 10, 0) >= 0"
                            + ") t RIGHT JOIN pq_right b ON t.v > b.v WHERE t.id = 250 ORDER BY t.id, b.k";
                    assertQuery(nestedNonDetSql)
                            .noLeakCheck()
                            .returns(expected);

                    bindVariableService.clear();
                    bindVariableService.setStr("j", "{\"k\":\"vc_250\"}");
                    final String nestedJsonSql = "SELECT t.id, b.k FROM ("
                            + "SELECT * FROM (SELECT * FROM read_parquet('pq_src.parquet')) s WHERE rnd_int(0, 10, 0) >= 0"
                            + ") t RIGHT JOIN pq_right b ON t.v > b.v"
                            + " WHERE t.id IS NOT NULL AND t.vc = json_extract(:j, '$.k') ORDER BY t.id, b.k";
                    assertQuery(nestedJsonSql)
                            .noLeakCheck()
                            .returns(expected);

                    final String badSql = "SELECT sub.id, b.k FROM (SELECT * FROM read_parquet('pq_src.parquet') WHERE v = no_such_func(1)) sub"
                            + " RIGHT JOIN pq_right b ON sub.v > b.v WHERE sub.id > 0";
                    assertException(badSql, badSql.indexOf("no_such_func"), "unknown function name");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelReadParquetEnabled(savedParallel);
                sqlExecutionContext.setParquetRowGroupPruningEnabled(savedPruning);
                inputRoot = savedInputRoot;
            }
        });
    }

    @Test
    public void testRuntimeConstAndBooleanSubQueryWorkerFilterParity() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE flags (k INT, active BOOLEAN)");
            execute("INSERT INTO flags VALUES (1, true), (2, false)");

            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int origJit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setParallelFilterEnabled(true);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

                final String twoRuntimeConstSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE ((id IS NULL AND false) OR $1 > 0)
                              AND ((id IS NULL AND false) OR $2 > 0)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%' AND sub.id IS NOT NULL
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(twoRuntimeConstSql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                BindVarTuple.ok("null,null", "id\tk\n", s -> {
                                    s.setInt(0, Numbers.INT_NULL);
                                    s.setInt(1, Numbers.INT_NULL);
                                }),
                                BindVarTuple.ok("1,-1", "id\tk\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, -1);
                                }),
                                BindVarTuple.ok("1,1", "id\tk\n1\t1\n2\t2\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, 1);
                                }),
                                BindVarTuple.ok("-1,1", "id\tk\n", s -> {
                                    s.setInt(0, -1);
                                    s.setInt(1, 1);
                                }),
                                BindVarTuple.ok("1,1 again", "id\tk\n1\t1\n2\t2\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, 1);
                                })
                        ));
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setInt(1, Numbers.INT_NULL);
                try (RecordCursorFactory factory = select(twoRuntimeConstSql)) {
                    for (int[] bindPair : new int[][]{{Numbers.INT_NULL, Numbers.INT_NULL}, {1, -1}, {1, 1}, {-1, 1}, {1, 1}}) {
                        bindVariableService.setInt(0, bindPair[0]);
                        bindVariableService.setInt(1, bindPair[1]);
                        assertFactoryStateSharedCount(factory, 1, false);
                    }
                }

                final String threeRuntimeConstSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE ($1 > 0) AND ($2 > 0) AND ($1 + $2 > 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%' AND sub.id IS NOT NULL
                        ORDER BY sub.id, b.k
                        """;
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setInt(1, 1);
                assertQuery(threeRuntimeConstSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                assertStateSharedCount(threeRuntimeConstSql, 1, false);

                final String singleBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%'
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(singleBoolSubqSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                assertStateSharedCount(singleBoolSubqSql, 2, true);

                final String runtimeConstAndBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE ($1 > 0)
                              AND ($2 > 0)
                              AND (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%' AND sub.id IS NOT NULL
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(runtimeConstAndBoolSubqSql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                BindVarTuple.ok("1,1", "id\tk\n1\t1\n2\t2\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, 1);
                                }),
                                BindVarTuple.ok("0,1", "id\tk\n", s -> {
                                    s.setInt(0, 0);
                                    s.setInt(1, 1);
                                })
                        ));
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setInt(1, 1);
                assertStateSharedCount(runtimeConstAndBoolSubqSql, 2, true);

                final String twoBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                              AND (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%'
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(twoBoolSubqSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                assertStateSharedCount(twoBoolSubqSql, 3, true);

                final String nonBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, s FROM a
                            WHERE (SELECT k FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.s ~ '('
                        """;
                assertException(nonBoolSubqSql, nonBoolSubqSql.indexOf("SELECT k"), "boolean expression expected");
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
                sqlExecutionContext.setJitMode(origJit);
            }
        });
    }

    @Test
    public void testDeepAndWidePredicates() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final StringBuilder richOr = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE (");
            for (int i = 1; i <= 1_000; i++) {
                if (i > 1) {
                    richOr.append(" OR ");
                }
                richOr.append("(a.id::double + a.c::double) = ").append(i);
            }
            richOr.append(") ORDER BY a.id, b.k");
            final String richOrSql = richOr.toString();
            assertQuery(richOrSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String richOrPlan = explainPlan(richOrSql);
            final int richOrHjIdx = richOrPlan.indexOf(batchPlanMarker("Hash Join Light"));
            Assert.assertTrue(richOrPlan, richOrHjIdx >= 0);
            Assert.assertFalse(richOrPlan, richOrPlan.substring(0, richOrHjIdx).contains("Filter"));
            Assert.assertTrue(richOrPlan, richOrPlan.substring(richOrHjIdx).contains(isBatchEngine() ? "filter:" : "Filter"));

            final String richOrWithMd5Sql = richOrSql.replace(") ORDER BY", " OR md5(a.s) = 'deadbeef') ORDER BY");
            assertQuery(richOrWithMd5Sql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String richOrWithMd5Plan = explainPlan(richOrWithMd5Sql);
            final int richOrMd5HjIdx = richOrWithMd5Plan.indexOf(batchPlanMarker("Hash Join Light"));
            Assert.assertTrue(richOrWithMd5Plan, richOrMd5HjIdx >= 0);
            Assert.assertFalse(richOrWithMd5Plan, richOrWithMd5Plan.substring(0, richOrMd5HjIdx).contains("Filter"));
            Assert.assertTrue(richOrWithMd5Plan, richOrWithMd5Plan.substring(richOrMd5HjIdx).contains(isBatchEngine() ? "filter:" : "Filter"));

            final String richOrAndMd5Sql = richOrSql.replace(" ORDER BY", " AND md5(a.s) IS NOT NULL ORDER BY");
            assertQuery(richOrAndMd5Sql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String richOrAndMd5Plan = explainPlan(richOrAndMd5Sql);
            final int richOrAndMd5HjIdx = richOrAndMd5Plan.indexOf(batchPlanMarker("Hash Join Light"));
            Assert.assertTrue(richOrAndMd5Plan, richOrAndMd5HjIdx >= 0);
            Assert.assertFalse(richOrAndMd5Plan, richOrAndMd5Plan.substring(0, richOrAndMd5HjIdx).contains("Filter"));
            Assert.assertTrue(richOrAndMd5Plan, richOrAndMd5Plan.substring(richOrAndMd5HjIdx).contains(isBatchEngine() ? "filter:" : "Filter"));
            Assert.assertEquals(richOrAndMd5Plan, 1, countOccurrences(richOrAndMd5Plan.substring(richOrAndMd5HjIdx), "md5("));

            final StringBuilder balancedOr = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE ");
            appendBalancedOr(balancedOr, 1, Function.COMPLEXITY_MAX);
            balancedOr.append(" ORDER BY a.id, b.k");
            final String balancedOrSql = balancedOr.toString();
            assertQuery(balancedOrSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String balancedOrPlan = explainPlan(balancedOrSql);
            final int balancedOrHjIdx = balancedOrPlan.indexOf(batchPlanMarker("Hash Join Light"));
            Assert.assertTrue(balancedOrPlan, balancedOrHjIdx >= 0);
            Assert.assertFalse(balancedOrPlan, balancedOrPlan.substring(0, balancedOrHjIdx).contains("Filter"));
            Assert.assertTrue(balancedOrPlan, balancedOrPlan.substring(balancedOrHjIdx).contains(isBatchEngine() ? "filter:" : "Filter"));

            final StringBuilder flatCoalesce = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE coalesce(a.id");
            for (int i = 1; i < Function.COMPLEXITY_MAX; i++) {
                flatCoalesce.append(", a.id");
            }
            flatCoalesce.append(") = 1 ORDER BY a.id, b.k");
            final String flatCoalesceSql = flatCoalesce.toString();
            assertQuery(flatCoalesceSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n");
            final String flatCoalescePlan = explainPlan(flatCoalesceSql);
            final int flatCoalesceHjIdx = flatCoalescePlan.indexOf(batchPlanMarker("Hash Join Light"));
            Assert.assertTrue(flatCoalescePlan, flatCoalesceHjIdx >= 0);
            Assert.assertFalse(flatCoalescePlan, flatCoalescePlan.substring(0, flatCoalesceHjIdx).contains("Filter"));
            Assert.assertTrue(flatCoalescePlan, flatCoalescePlan.substring(flatCoalesceHjIdx).contains(isBatchEngine() ? "filter:" : "Filter"));

            for (int n : new int[]{900, 2_499, 2_500}) {
                final StringBuilder deepCoalesce = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE ");
                for (int i = 0; i < n; i++) {
                    deepCoalesce.append("coalesce(a.id + a.c, ");
                }
                deepCoalesce.append("a.id");
                for (int i = 0; i < n; i++) {
                    deepCoalesce.append(')');
                }
                deepCoalesce.append(" = 2 ORDER BY a.id, b.k");
                final String sql = deepCoalesce.toString();
                if (n > 1_000) {
                    assertQuery(sql).noLeakCheck().failsWith("expression is too deeply nested [max=1000]");
                    node1.setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 4_000);
                }
                try {
                    // a limit past the default takes a stack past the default
                    TestUtils.runOnStack(n > 1_000 ? DEEP_NESTING_STACK_SIZE : 0, () -> assertFilterBelowJoin(sql, "id\tk\n1\t1\n"));
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 1_000);
                }
            }

            for (int addDepth : new int[]{900, 3_400}) {
                final StringBuilder deepAdd = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE ");
                for (int i = 0; i < addDepth; i++) {
                    deepAdd.append("(a.id + ");
                }
                deepAdd.append("a.id");
                for (int i = 0; i < addDepth; i++) {
                    deepAdd.append(')');
                }
                deepAdd.append(" > 0 ORDER BY a.id, b.k");
                final String deepAddSql = deepAdd.toString();
                if (addDepth > 1_000) {
                    assertQuery(deepAddSql).noLeakCheck().failsWith("expression is too deeply nested [max=1000]");
                    node1.setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 4_000);
                }
                try {
                    TestUtils.runOnStack(addDepth > 1_000 ? DEEP_NESTING_STACK_SIZE : 0, () -> assertFilterBelowJoin(deepAddSql, "id\tk\n1\t1\n2\t2\n"));
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 1_000);
                }
            }
        });
    }

    @Test
    public void testFunctionParserRuntimeConstFastPathPreservesFoldingAndReentrancy() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String constArgRtWhere = "a.id > 0 AND a.c >= strpos(to_str(interval_start(today('UTC')), 'yyyy-MM-dd'), '-')";
            final String constArgRtSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + constArgRtWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(constArgRtSql, equiRightJoinRef(constArgRtWhere, " ORDER BY a.id, a.k"));
            final String constArgRtBelow = planFrom(constArgRtSql, "Hash Join Light");
            Assert.assertTrue(constArgRtBelow, constArgRtBelow.contains("strpos("));

            final String zeroArgRtWhere = "a.id > 0 AND a.c >= strpos(to_str(now(), 'yyyy-MM-dd'), '-')";
            final String zeroArgRtSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + zeroArgRtWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(zeroArgRtSql, equiRightJoinRef(zeroArgRtWhere, " ORDER BY a.id, a.k"));
            final String zeroArgRtBelow = planFrom(zeroArgRtSql, "Hash Join Light");
            Assert.assertTrue(zeroArgRtBelow, zeroArgRtBelow.contains("strpos("));

            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha");
            final String reentrantWhere = "a.id > 0 AND (SELECT count() FROM t1) > 0 AND a.c >= strpos($1, 'a')";
            final String reentrantSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + reentrantWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(reentrantSql, equiRightJoinRef(reentrantWhere, " ORDER BY a.id, a.k"));
            final String reentrantBelow = planFrom(reentrantSql, "Hash Join Light");
            Assert.assertTrue(reentrantBelow, reentrantBelow.contains(isBatchEngine() ? "strpos($1, 'a')" : "strpos($0::string,'a')"));

            final String sameExprReentrantSql = "SELECT a.id, CASE WHEN (to_timestamp($1, 'yyyy-MM-dd') >= (SELECT min(ts) FROM t1) AND a.c >= strpos($1, '2')) THEN a.c + 1 ELSE a.c END x FROM a ORDER BY a.id";
            assertQuery(sameExprReentrantSql)
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(cases(BindVarTuple.ok("2024-01-06", """
                            id\tx
                            0\t0
                            1\t2
                            2\t3
                            3\tnull
                            4\t2
                            """, s -> s.setStr(0, "2024-01-06"))));

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String innerBindWhere = "a.id > 0 AND a.c >= (SELECT count()::int FROM t1 WHERE k >= $1)";
            final String innerBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + innerBindWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(innerBindSql, equiRightJoinRef(innerBindWhere, " ORDER BY a.id, a.k"));
        });
    }

    @Test
    public void testIContainsAsciiStrLikeAndGeoWrappers() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE a_geo (id INT, c INT, v INT, s VARCHAR, str STRING, j VARCHAR, lat DOUBLE, lon DOUBLE, r DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a_geo VALUES
                    (1, 1, 100, 'AlphaNeedle12345_x', 'alpha_str_1', '{"lat":37.77,"lon":-122.42}', 37.77, -122.42, 10.0, '2024-01-05T01:00:00.000000Z'),
                    (2, 2, 200, 'beta_other_value',   'beta_str_2',  '{"lat":10.0,"lon":10.0}',     10.0,  10.0,   10.0, '2024-01-05T02:00:00.000000Z'),
                    (3, NULL, 300, NULL,               NULL,          NULL,                          NULL,  NULL,   NULL, '2024-01-05T03:00:00.000000Z'),
                    (4, 1, 400, 'prefix_ALPHANEEDLE12345', 'alpha_4', '{"lat":37.78,"lon":-122.41}', 37.78, -122.41, 10.0, '2024-01-06T01:00:00.000000Z')
                    """);

            // Legacy VirtualRecordCursorFactory exposes Function.getComplexity() overrides directly.
            if (!isBatchEngine()) {
                Assert.assertTrue(exprComplexityOn("a_geo", "s ILIKE '%alpha%'") >= Function.COMPLEXITY_STRING_OP);
                Assert.assertTrue(exprComplexityOn("a_geo", "s ILIKE '%alphaneedle12345%'") >= Function.COMPLEXITY_STRING_OP);
                Assert.assertTrue(exprComplexityOn("a_geo", "str LIKE '%alpha%'") >= Function.COMPLEXITY_STRING_OP);
                for (String expensiveGeo : new String[]{
                        "geo_within_radius_latlon(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, 37.77, -122.42, 100000.0)",
                        "within_box(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0)",
                        "within_box(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, lat - 1.0, lon - 1.0, lat + 1.0, lon + 1.0)",
                        "within_radius(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, 37.77, -122.42, 10.0)",
                        "within_radius(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, lat, lon, r)",
                }) {
                    Assert.assertTrue(expensiveGeo, exprComplexityOn("a_geo", expensiveGeo) >= Function.COMPLEXITY_JSON);
                }
            }

            final String[] expensivePredicates = {
                    "a.s ILIKE '%alpha%'",
                    "a.s ILIKE '%alphaneedle12345%'",
                    "a.str LIKE '%alpha%'",
                    "within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0)",
                    "within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, a.lat - 1.0, a.lon - 1.0, a.lat + 1.0, a.lon + 1.0)",
                    "within_radius(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 10.0)",
                    "within_radius(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, a.lat, a.lon, a.r)",
            };
            for (String pred : expensivePredicates) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND " + pred + " ORDER BY a.id, b.k";
                final String refSql = "SELECT a.id, a.k FROM ("
                        + "SELECT a.id, b.k, a.s, a.str, a.j, a.lat, a.lon, a.r FROM a_geo a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                        + ") a WHERE a.id > 0 AND " + pred + " ORDER BY a.id, a.k";
                assertMatchesReference(sql, refSql);

                final String below = planFrom(sql, "Hash Join Light");
                if (isBatchEngine()) {
                    // Batch also copies the cheap key bound a.id > 0 transitively onto b as b.k > 0.
                    Assert.assertEquals(sql + '\n' + below, 2, countOccurrences(below, "filter:"));
                    Assert.assertTrue(sql + '\n' + below, below.contains("filter: b.k > 0"));
                } else {
                    Assert.assertEquals(sql + '\n' + below, 1, countOccurrences(below, "Filter"));
                }
                Assert.assertTrue(sql + '\n' + below, below.contains(isBatchEngine() ? "filter: a.id > 0 AND " : "filter: (0<id and "));
            }

            // geo_within_radius_latlon() fails on a coordinate out of range, so it filters the rows the join keeps
            for (String fallibleGeo : new String[]{
                    "geo_within_radius_latlon(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 100000.0)",
                    "geo_within_radius_latlon(a.lat, a.lon, 37.77, -122.42, 100000.0)",
            }) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND " + fallibleGeo + " ORDER BY a.id, b.k";
                final String refSql = "SELECT a.id, a.k FROM ("
                        + "SELECT a.id, b.k, a.j, a.lat, a.lon FROM a_geo a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                        + ") a WHERE a.id > 0 AND " + fallibleGeo + " ORDER BY a.id, a.k";
                assertMatchesReference(sql, refSql);
                assertEvaluatedAboveJoin(sql, "geo_within_radius_latlon(", "geo_within_radius_latlon(", "0<id");
            }

            for (String cheapGeo : new String[]{
                    "within_box(a.lat, a.lon, 30.0, -130.0, 40.0, -110.0)",
                    "within_box(a.lat + 1.0, a.lon + 1.0, a.lat - 1.0, a.lon - 1.0, a.lat + 2.0, a.lon + 2.0)",
                    "within_radius(a.lat, a.lon, 37.77, -122.42, 10.0)",
                    "within_radius(a.lat, a.lon, a.lat, a.lon, a.r)",
            }) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE " + cheapGeo + " ORDER BY a.id, b.k";
                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertTrue("Expected plain-column geo predicate to stay on scan for: " + sql + '\n' + below,
                        below.contains(isBatchEngine() ? "filter:" : "Filter"));
            }

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            for (String condPred : new String[]{
                    "NOT (a.s ILIKE '%alphaneedle12345%')",
                    "(geo_within_radius_latlon(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 100000.0) OR a.id IS NULL)",
                    "(within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0) OR a.id IS NULL)",
                    "(within_radius(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 10.0) OR a.id IS NULL)",
            }) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE a.c >= $1 AND " + condPred + " ORDER BY a.id, b.k";
                final String refSql = "SELECT a.id, a.k FROM ("
                        + "SELECT a.id, b.k, a.c, a.s, a.j FROM a_geo a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                        + ") a WHERE a.c >= $1 AND " + condPred + " ORDER BY a.id, a.k";
                assertMatchesReference(sql, refSql);

                final String below = planFrom(sql, "Hash Right Outer Join Light");
                Assert.assertTrue(below, below.contains("Conditional Filter"));
                final int guardLineEnd = below.indexOf('\n', below.indexOf("Conditional Filter"));
                Assert.assertTrue(below, guardLineEnd > 0);
                final String belowConditional = below.substring(guardLineEnd);
                Assert.assertTrue("Expected scan filter on cheap c >= $1 below Conditional Filter for: " + sql + '\n' + below,
                        isBatchEngine()
                                ? belowConditional.contains("filter: c >= $1")
                                : (belowConditional.contains(EXPECTED_ASYNC_FILTER) && belowConditional.contains("filter: c>=$0::int")));
                Assert.assertFalse("Expensive predicate leaked into Conditional Filter scan for: " + sql + '\n' + below,
                        belowConditional.contains("ilike") || belowConditional.contains("ILIKE")
                                || belowConditional.contains("json_extract")
                                || belowConditional.contains("within_box") || belowConditional.contains("within_radius")
                                || belowConditional.contains("geo_within_radius_latlon"));
            }

            execute("CREATE TABLE d_geo (k INT)");
            execute("INSERT INTO d_geo VALUES (1), (2), (NULL)");
            for (String chainedPred : new String[]{
                    "a.s ILIKE '%alphaneedle12345%'",
                    "geo_within_radius_latlon(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 100000.0)",
                    "within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0)",
            }) {
                final String sql = "SELECT a.id, b.k, d.k FROM a_geo a RIGHT JOIN b ON a.v > b.v RIGHT JOIN d_geo d ON a.id = d.k"
                        + " WHERE " + chainedPred + " AND a.id > 0 ORDER BY a.id, b.k, d.k";
                final String refSql = "SELECT a.id, a.k, a.k1 FROM ("
                        + "SELECT a.id, b.k, d.k AS k1, a.s, a.j FROM a_geo a RIGHT JOIN b ON a.v > b.v RIGHT JOIN d_geo d ON a.id = d.k LIMIT 1_000_000_000"
                        + ") a WHERE " + chainedPred + " AND a.id > 0 ORDER BY a.id, a.k, a.k1";
                assertMatchesReference(sql, refSql);

                final String plan = explainPlan(sql);
                final String marker = chainedPred.contains("ILIKE")
                        ? (isBatchEngine() ? "ILIKE" : "ilike")
                        : chainedPred.contains("geo_within_radius_latlon")
                          ? "geo_within_radius_latlon"
                          : "within_box";
                Assert.assertEquals("Expected single evaluation in outermost filter for: " + sql + '\n' + plan,
                        1, countOccurrences(plan, marker));
                if (marker.equals("geo_within_radius_latlon")) {
                    // it fails on a coordinate out of range, so it filters the rows the joins keep
                    assertEvaluatedAbove(sql, "Hash Join Light", marker, marker, "0<id");
                } else if (isBatchEngine()) {
                    // Batch pushes both predicates onto Table Scan table: a_geo below Hash Join.
                    assertEvaluatedInOrder(slicePlanFrom(plan, sql, "Hash Join Light"), "Table Scan table: a_geo", marker, "AND a.id > 0");
                } else {
                    assertEvaluatedInOrder(slicePlanFrom(plan, sql, "Hash Join Light"), marker, " and 0<id)", "Frame forward scan on: a_geo");
                }
            }
        });
    }

    @Test
    public void testDeepConjunctChains() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int k : new int[]{100, 400, 1_600}) {
                    final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                            + buildLeftDeepGt("a.v", k) + " ORDER BY a.id, b.k";
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(factory);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals("Unexpected row count for K=" + k, 0, rows);
                        }
                    }
                    compiler.clear();
                }

                final int deepK = 3_000;
                final String deepRight = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, b.k";
                final String deepFull = "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, b.k";
                final String deepCte = "WITH c AS (SELECT id, v FROM a WHERE " + buildLeftDeepNeq("a.id", deepK - 1)
                        + ") SELECT c.id, b.k FROM c RIGHT JOIN b ON c.id = b.k WHERE c.v > 0 ORDER BY c.id, b.k";
                final String deepAmplified = "SELECT a.id, t1.k tk, b.k bk FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, tk, bk";
                final String deepRescanned = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, b.k";

                for (String sql : new String[]{deepRight, deepFull, deepCte, deepAmplified, deepRescanned}) {
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(factory);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertTrue("Expected matching rows for: " + sql.substring(0, 80), rows >= 2);
                        }
                    }
                    compiler.clear();
                }

                // 3. Verify deep NOT (a.id = ... OR ...) De Morgan rewrite + VIEW holding K-1 ANDs
                final String deepNotOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.v > 0 AND NOT ("
                        + buildLeftDeepEqOr("a.id", 1_500) + ") ORDER BY a.id, b.k";
                assertQuery(deepNotOr)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t2
                                """);

                execute("CREATE VIEW v_deep_neq AS (SELECT id, v FROM a WHERE " + buildLeftDeepNeq("a.id", 1_000) + ")");
                assertQuery("SELECT v.id, b.k FROM v_deep_neq v RIGHT JOIN b ON v.id = b.k WHERE v.v > 0 ORDER BY v.id, b.k")
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t2
                                """);
            }

            final String balancedCheap = buildBalancedAnd("a.v > -", 1, 64);
            final String rightDeepCheap = buildRightDeepAnd("a.v > -", 1, 64);
            final String balancedMixed = "(" + buildBalancedAnd("a.v > -", 1, 16)
                    + " AND (md5(a.s) IS NOT NULL AND md5(a.s) != ''))"
                    + " AND ((md5(a.s) IS NOT NULL AND " + buildBalancedAnd("a.id != ", 10_001, 10_016) + "))";
            final String rightDeepMixed = "md5(a.s) IS NOT NULL AND (a.v > 0 AND (md5(a.s) != '' AND (a.id > 0 AND md5(a.s) != 'x')))";
            final String balancedAllExpensive = "(md5(a.s) IS NOT NULL AND md5(a.s) != 'a')"
                    + " AND (md5(a.s) != 'b' AND md5(a.s) != 'c')";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String where : new String[]{balancedCheap, rightDeepCheap, balancedMixed, rightDeepMixed, balancedAllExpensive}) {
                    final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where + " ORDER BY a.id, b.k";
                    assertMatchesReference(sql, equiRightJoinRef(where, " ORDER BY a.id, a.k"));
                }

                final String mixedSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + balancedMixed + " ORDER BY a.id, b.k";
                final String mixedPlan = explainPlan(mixedSql);
                // Batch folds duplicate md5(a.s) != ... conjuncts into a single md5(a.s) NOT IN (...).
                final int expectedMixedMd5 = isBatchEngine() ? 1 : 3;
                Assert.assertEquals(mixedPlan, expectedMixedMd5, countOccurrences(mixedPlan, "md5("));
                final String belowMixed = slicePlanFrom(mixedPlan, mixedSql, "Hash Join Light");
                Assert.assertEquals(belowMixed, expectedMixedMd5, countOccurrences(belowMixed, "md5("));

                final String allExpSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + balancedAllExpensive + " ORDER BY a.id, b.k";
                final String belowAllExp = slicePlanFrom(explainPlan(allExpSql), allExpSql, "Hash Join Light");
                Assert.assertEquals(belowAllExp, isBatchEngine() ? 1 : 4, countOccurrences(belowAllExp, "md5("));

                final String ampSql = "SELECT a.id, t1.k tk, b.k bk FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k WHERE "
                        + balancedCheap + " ORDER BY a.id, tk, bk";
                assertMatchesReference(
                        ampSql,
                        "SELECT a.id, a.tk, a.bk FROM (SELECT a.id, t1.k tk, b.k bk, a.v FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                                + " WHERE " + balancedCheap + " ORDER BY a.id, a.tk, a.bk"
                );

                final String rescPureSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(rescPureSql, nonEquiRightJoinRef(balancedCheap) + " ORDER BY a.id, a.k");

                final String rescMixedSql = "WITH c AS (SELECT id, v FROM a WHERE " + buildBalancedAnd("a.id != ", 20_001, 20_016) + ")"
                        + " SELECT c.id, b.k FROM c RIGHT JOIN b ON c.v > b.v WHERE " + balancedCheap.replace("a.v", "c.v")
                        + " ORDER BY c.id, b.k";
                assertQuery(rescMixedSql)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t1
                                2\t2
                                3\t1
                                3\t2
                                3\t9
                                4\t1
                                4\t2
                                4\t9
                                """);

                final String intervalSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.ts IN '2024-01-05' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(intervalSql, equiRightJoinRef("a.ts IN '2024-01-05' AND " + balancedCheap, " ORDER BY a.id, a.k"));

                final String emptyIntrinsicSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.ts IN '2024-01-05' AND a.ts IN '2024-01-06' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertQuery(emptyIntrinsicSql)
                        .noLeakCheck()
                        .returns("id\tk\n");

                final String indexedSymSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.idx_sym = 's1' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(indexedSymSql, equiRightJoinRef("a.idx_sym = 's1' AND " + balancedCheap, " ORDER BY a.id, a.k"));

                final String excludedSymSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.idx_sym != 's0' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(excludedSymSql, equiRightJoinRef("a.idx_sym != 's0' AND " + balancedCheap, " ORDER BY a.id, a.k"));

                final String keySubQuerySql = "WITH c AS (SELECT id, v, idx_sym FROM a WHERE a.idx_sym IN (SELECT a2.idx_sym FROM a a2 WHERE a2.id = 1))"
                        + " SELECT c.id, b.k FROM c RIGHT JOIN b ON c.id = b.k WHERE c.v > 0 ORDER BY c.id, b.k";
                assertQuery(keySubQuerySql)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                """);

                node1.setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 1);
                try {
                    final String restoredAndSubtrees = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99"
                            + " ORDER BY a.id, b.k";
                    assertMatchesReference(
                            restoredAndSubtrees,
                            equiRightJoinRef("a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99", " ORDER BY a.id, a.k")
                    );
                    final String restoredRightSpine = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0"
                            + " ORDER BY a.id, b.k";
                    assertMatchesReference(
                            restoredRightSpine,
                            equiRightJoinRef("a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0", " ORDER BY a.id, a.k")
                    );
                    final String restoredRescanned = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99"
                            + " ORDER BY a.id, b.k";
                    assertMatchesReference(
                            restoredRescanned,
                            nonEquiRightJoinRef("a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99") + " ORDER BY a.id, a.k"
                    );
                    final String restoredAmplified = "SELECT a.id, t1.k tk, b.k bk FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99"
                            + " ORDER BY a.id, tk, bk";
                    assertMatchesReference(
                            restoredAmplified,
                            "SELECT a.id, a.tk, a.bk FROM (SELECT a.id, t1.k tk, b.k bk, a.idx_sym, a.v FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                                    + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99 ORDER BY a.id, a.tk, a.bk"
                    );
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 100);
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testReentrancyAndFailureCleanup() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String innerWhere = buildLeftDeepAnd("a2.v > -", 1, 24);
            final String outerLeft = buildLeftDeepAnd("a.v > -", 1, 20);
            final String outerRight = buildRightDeepAnd("a.id != ", 30_001, 30_020);
            final String reentrantOk = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                    + outerLeft
                    + " AND a.sym IN (SELECT a2.sym FROM a a2 RIGHT JOIN b b2 ON a2.id = b2.k WHERE " + innerWhere + ")"
                    + " AND " + outerRight
                    + " ORDER BY a.id, b.k";
            assertQuery(reentrantOk)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            2\t2
                            """);

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final String innerThrows = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                        + outerLeft
                        + " AND a.sym IN (SELECT a2.sym FROM a a2 RIGHT JOIN b b2 ON a2.id = b2.k WHERE "
                        + innerWhere + " AND a2.s ~ '[')"
                        + " AND " + outerRight;
                assertQuery(innerThrows)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(innerThrows.indexOf("'['") + 1, "Unclosed character class");
                compiler.clear();

                final String outerThrowsRightDeep = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                        + "a.v > 0 AND (md5(a.s) IS NOT NULL AND (a.sym IN (SELECT a2.sym FROM a a2 RIGHT JOIN b b2 ON a2.id = b2.k WHERE " + innerWhere + ")"
                        + " AND (" + buildRightDeepAnd("a.v > -", 1, 30) + " AND a.s ~ '[')))";
                assertQuery(outerThrowsRightDeep)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(outerThrowsRightDeep.indexOf("'['") + 1, "Unclosed character class");
                compiler.clear();

                final String prunedThenThrows = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                        + " WHERE md5(a.s) IS NOT NULL AND a.s ~ '['";
                assertQuery(prunedThenThrows)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(prunedThenThrows.indexOf("'['") + 1, "Unclosed character class");
                compiler.clear();

                assertQuery(reentrantOk)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t2
                                """);
                compiler.clear();
            }

            final String constFalseSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                    + buildBalancedAnd("a.v > -", 1, 16) + " AND false AND " + buildRightDeepAnd("a.id != ", 40_001, 40_016);
            assertQuery(constFalseSql)
                    .noLeakCheck()
                    .returns("id\tk\n");

            final String scalarCursorSurfaceSql = "WITH c AS (SELECT id, s FROM a WHERE (SELECT true))"
                    + " SELECT c.id, b.k FROM c RIGHT JOIN b ON c.id = b.k"
                    + " WHERE md5(c.s) IS NOT NULL AND md5(c.s) != 'z' ORDER BY c.id, b.k";
            assertQuery(scalarCursorSurfaceSql)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            2\t2
                            """);

            final String symPatternBalanced = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.idx_sym ~ 's[12]' AND " + buildBalancedAnd("a.v > -", 1, 16)
                    + " ORDER BY a.id, b.k";
            assertMatchesReference(
                    symPatternBalanced,
                    equiRightJoinRef("a.idx_sym ~ 's[12]' AND " + buildBalancedAnd("a.v > -", 1, 16), " ORDER BY a.id, a.k")
            );

            final String symPatternBailout = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.idx_sym ~ 's[12]' AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0) AND "
                    + buildBalancedAnd("a.v > -", 1, 16)
                    + " ORDER BY a.id, b.k";
            assertMatchesReference(
                    symPatternBailout,
                    equiRightJoinRef("a.idx_sym ~ 's[12]' AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0) AND "
                            + buildBalancedAnd("a.v > -", 1, 16), " ORDER BY a.id, a.k")
            );

            final String symPatternBailoutPopulated = "SELECT a1.id, a2.id id2, b.k FROM a a1"
                    + " RIGHT JOIN b ON a1.id = b.k"
                    + " RIGHT JOIN a a2 ON b.k = a2.id"
                    + " WHERE a1.v > 0 AND a2.idx_sym ~ 's[12]' AND a2.sym IN (SELECT a3.sym FROM a a3 WHERE a3.id > 0)"
                    + " AND " + buildBalancedAnd("a2.v > -", 1, 16)
                    + " ORDER BY a1.id, id2, b.k";
            assertQuery(symPatternBailoutPopulated)
                    .noLeakCheck()
                    .returns("""
                            id\tid2\tk
                            1\t1\t1
                            2\t2\t2
                            """);

            execute("CREATE TABLE b_big (k INT, v INT)");
            execute("INSERT INTO b_big VALUES (1, 50), (2, 150), (9, 250), (10, 350), (11, 450), (12, 550)");

            final String hjGbFusedRetry = "SELECT b.k, count(a.id) cnt FROM a RIGHT JOIN b_big b ON a.id = b.k"
                    + " WHERE a.idx_sym = 's1' AND a.v > 0 AND a.id != 99"
                    + " GROUP BY b.k ORDER BY b.k";
            // the WHERE clause reduces the RIGHT join to INNER, which fuses into the GROUP BY as the INNER JOIN does
            assertQuery(hjGbFusedRetry)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Group By", "Hash Join", "key filter: idx_sym = 's1'", "filter: a.v > 0 AND a.id != 99")
                    .withPlanContaining("Async Hash Join Group By", "buildJitFilter: (idx_sym='s1' and 0<v and id!=99)")
                    .returns("""
                            k\tcnt
                            1\t1
                            """);

            final String hjGbFusedMixed = "WITH c AS (SELECT id, v, idx_sym FROM a WHERE a.id != 99 AND a.v > -10)"
                    + " SELECT b.k, count(c.id) cnt FROM c RIGHT JOIN b_big b ON c.id = b.k"
                    + " WHERE c.idx_sym = 's1' AND c.v > 0"
                    + " GROUP BY b.k ORDER BY b.k";
            // the build filter runs the conjuncts of the CTE and of the WHERE clause
            assertQuery(hjGbFusedMixed)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Group By", "Hash Join", "key filter: idx_sym = 's1'", "filter: id != 99 AND v > -10 AND v > 0")
                    .withPlanContaining("Async Hash Join Group By", "buildJitFilter: (id!=99 and -10<v and idx_sym='s1' and 0<v)")
                    .returns("""
                            k\tcnt
                            1\t1
                            """);

            final String hjGbBailout = "SELECT b.k, count(a.id) cnt FROM a RIGHT JOIN (SELECT k FROM b_big LIMIT 100) b ON a.id = b.k"
                    + " WHERE " + buildLeftDeepNeq("a.id", 300) + " AND a.v > 0"
                    + " GROUP BY b.k ORDER BY b.k";
            assertQuery(hjGbBailout)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Group By", "Hash Join", "Limit")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            k\tcnt
                            1\t1
                            2\t1
                            """);

            final String symPatternLargeBailout = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.idx_sym ~ 's[12]' AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0) AND "
                    + buildLeftDeepNeq("a.id", 300) + " AND a.v > 0"
                    + " ORDER BY a.id, b.k";
            assertQuery(symPatternLargeBailout)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            2\t2
                            """);

            final String symPatternPopulatedLargeBailout = "SELECT a1.id, a2.id id2, b.k FROM a a1"
                    + " INNER JOIN a a2 ON a1.id = a2.id"
                    + " RIGHT JOIN b ON a2.id = b.k"
                    + " WHERE a1.v > 0 AND a2.idx_sym ~ 's[12]' AND a2.sym IN (SELECT a3.sym FROM a a3 WHERE a3.id > 0)"
                    + " AND " + buildLeftDeepNeq("a2.id", 300) + " AND a2.v > 0"
                    + " ORDER BY a1.id, id2, b.k";
            assertQuery(symPatternPopulatedLargeBailout)
                    .noLeakCheck()
                    .returns("""
                            id\tid2\tk
                            1\t1\t1
                            2\t2\t2
                            """);

            final String hjGbNestedSingleLeaf = "WITH inner_a AS (SELECT id, v, idx_sym FROM a)"
                    + " SELECT b.k, count(outer_a.id) cnt"
                    + " FROM (SELECT id, v, idx_sym FROM inner_a WHERE v > -10) outer_a"
                    + " RIGHT JOIN b_big b ON outer_a.id = b.k"
                    + " WHERE outer_a.idx_sym = 's1'"
                    + " GROUP BY b.k ORDER BY b.k";
            assertQuery(hjGbNestedSingleLeaf)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tcnt
                            1\t1
                            """);

            final String hjGbSql = "SELECT a.id, count() cnt FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE " + buildBalancedAnd("a.v > -", 1, 16)
                    + " AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0)"
                    + " GROUP BY a.id ORDER BY a.id";
            assertQuery(hjGbSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt
                            1\t1
                            2\t1
                            """);
        });
    }

    @Test
    public void testChainedJoinsPreserveShortCircuiting() throws Exception {
        assertMemoryLeak(() -> {
            createShortCircuitTables();
            execute("CREATE TABLE d_sc (id INT)");
            execute("INSERT INTO d_sc VALUES (1), (2)");
            execute("CREATE TABLE e_sc (id INT)");
            execute("INSERT INTO e_sc VALUES (1), (2), (3)");

            final String expectedChained = """
                    id\tval\tcid
                    1\t20\t1
                    1\t30\t1
                    1\t90\t1
                    """;

            for (String where : new String[]{
                    "a.s ~ '^[0-9]+$' AND a.s > 100",
                    "a.s ~ '^[0-9]+$' AND 100 < a.s",
                    "a.id != 2 AND a.s > 100",
                    "a.s ~ '^[0-9]+$' AND a.s BETWEEN 100 AND 300",
                    "a.s ~ '^[0-9]+$' AND a.id < a.s",
                    "a.s ~ '^[0-9]+$' AND a.s > a.id",
                    "a.s ~ '^[0-9]+$' AND a.k > 1m",
                    "a.s ~ '^[0-9]+$' AND a.ts2 > '2024-01-05T00:00:00.000000Z'",
                    "a.s ~ '^[0-9]+$' AND a.ts2 BETWEEN '2024-01-05T00:00:00.000000Z' AND '2024-01-05T23:59:59.000000Z'",
            }) {
                final String sql = "SELECT a.id, b.val, c.id cid"
                        + " FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id"
                        + " WHERE " + where + " ORDER BY a.id, b.val, cid";
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Cross Join")
                        .withPlanContaining("Cross Join")
                        .returns(expectedChained);
            }

            final String skipCloneSql = "SELECT a.id, b.val, c.id cid"
                    + " FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id"
                    + " WHERE (lower(a.status) = 'filled' OR a.status IS NULL) AND a.notional / a.qty > 100m"
                    + " ORDER BY a.id, b.val, cid";
            assertQuery(skipCloneSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .returns(expectedChained);
            assertEvaluatedAboveJoin(skipCloneSql, "a.notional/a.qty", "notional/qty", "to_lowercase(status)='filled'");

            final String skipClonePreservesLaterTableSql = """
                    SELECT a.id, b.id bid, c.id cid, d.id did
                    FROM a_sc a INNER JOIN b_sc b ON a.id = b.id
                    RIGHT JOIN c_sc c ON a.id < c.id
                    RIGHT JOIN d_sc d ON a.id = d.id
                    WHERE (lower(a.status) = 'filled' OR a.status IS NULL)
                      AND a.notional / a.qty > 100m
                      AND b.val > 0
                    ORDER BY a.id, bid, cid, did
                    """;
            assertQuery(skipClonePreservesLaterTableSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .returns("""
                            id\tbid\tcid\tdid
                            1\t1\t2\t1
                            1\t1\t9\t1
                            """);
            final String skipCloneLaterBelowOuter = planFrom(skipClonePreservesLaterTableSql, "Hash Join Light");
            Assert.assertTrue(skipCloneLaterBelowOuter, skipCloneLaterBelowOuter.contains(isBatchEngine() ? "val > 0" : "filter: 0<val"));
            assertEvaluatedAboveJoin(skipClonePreservesLaterTableSql, "a.notional/a.qty", "notional/qty", "to_lowercase(status)='filled'");

            final String[][] nonThrowingBareCases = {
                    {"a.s ~ '^[0-9]+$' AND a.k > 0 AND a.k < 30", "0<a.k"},
                    {"a.s ~ '^[0-9]+$' AND 0 < a.k AND a.k < 30", "0<a.k"},
                    {"a.s ~ '^[0-9]+$' AND a.k BETWEEN 1 AND 15", "a.k between 1 and 15"},
                    {"a.s ~ '^[0-9]+$' AND a.k BETWEEN a.id AND a.lg AND a.k < 15", "a.k between a.id and a.lg"},
                    {"a.s ~ '^[0-9]+$' AND a.k > 1L AND a.k < 15", "1L<a.k"},
                    {"a.s ~ '^[0-9]+$' AND a.k < 25l", "a.k<25L"},
                    {"a.s ~ '^[0-9]+$' AND a.d > 1.0e+0f AND a.k < 15", "1.0f<a.d"},
                    {"a.s ~ '^[0-9]+$' AND a.d < 20.0d", "a.d<20.0"},
                    {"a.s ~ '^[0-9]+$' AND a.d > 5.0E-1F AND a.k < 15", "0.5f<a.d"},
                    {"a.s ~ '^[0-9]+$' AND a.d < 20.0D", "a.d<20.0"},
                    {"a.s ~ '^[0-9]+$' AND a.k > -5 AND a.k < 15", "-5<a.k"},
                    {"a.s ~ '^[0-9]+$' AND a.ts < a.ts2", "a.ts<a.ts2"},
                    {"a.s ~ '^[0-9]+$' AND a.ts BETWEEN a.ts AND a.ts2 AND a.k < 15", "a.ts between a.ts and a.ts2"},
                    {"a.s ~ '^[0-9]+$' AND a.dt BETWEEN a.dt AND a.dt AND a.k < 15", "a.dt between a.dt and a.dt"},
                    {"a.s ~ '^[0-9]+$' AND a.s > '1'", "'1'<a.s"},
                    {"a.s ~ '^[0-9]+$' AND a.s < a.idx_sym", "a.s<a.idx_sym"},
            };
            for (String[] c : nonThrowingBareCases) {
                final String sql = "SELECT a.id, b.val, c.id cid"
                        + " FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id"
                        + " WHERE " + c[0] + " ORDER BY a.id, b.val, cid";
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Cross Join")
                        .withPlanContaining("Cross Join")
                        .returns(expectedChained);
                final String belowOuter = planFrom(sql, "Hash Join Light");
                if (isBatchEngine()) {
                    // Batch keeps the regex first and appends the pushed bare comparison on Table Scan a_sc.
                    Assert.assertTrue(sql + '\n' + belowOuter, belowOuter.contains("a.s ~ '^[0-9]+$' AND "));
                } else {
                    assertEvaluatedInOrder(belowOuter, "s ~ ^[0-9]+$", c[1].replace("a.", ""));
                }
            }

            final String[][] expensiveNonThrowingNullExtCases = {
                    {"a.s = '200' AND md5(a.s) IS NOT NULL", "a.s='200'"},
                    {"md5(a.s) IS NOT NULL AND a.s ~ '^200$'", "md5(a.s) is not null"},
                    {"sha1(a.s) IS NOT NULL AND a.s ~ '^200$'", "sha1(a.s) is not null"},
                    {"sha256(a.s) IS NOT NULL AND a.s ~ '^200$'", "sha256(a.s) is not null"},
                    {"md5(a.bin) IS NOT NULL AND a.s ~ '^200$'", "md5(a.bin) is not null"},
                    {"sha1(a.bin) IS NOT NULL AND a.s ~ '^200$'", "sha1(a.bin) is not null"},
                    {"sha256(a.bin) IS NOT NULL AND a.s ~ '^200$'", "sha256(a.bin) is not null"},
                    {"lower(a.status) = 'filled' AND a.s ~ '^200$'", "to_lowercase(a.status)='filled'"},
                    {"to_lowercase(a.status) = 'filled' AND a.s ~ '^200$'", "to_lowercase(a.status)='filled'"},
                    {"upper(a.status) = 'FILLED' AND a.s ~ '^200$'", "to_uppercase(a.status)='FILLED'"},
                    {"to_uppercase(a.status) = 'FILLED' AND a.s ~ '^200$'", "to_uppercase(a.status)='FILLED'"},
                    {"trim(a.s) = '200'", "trim(a.s)='200'"},
                    {"ltrim(a.s) = '200'", "ltrim(a.s)='200'"},
                    {"rtrim(a.s) = '200'", "rtrim(a.s)='200'"},
                    {"substring(a.s, 1, 3) = '200'", "substring(a.s,1,3)='200'"},
                    {"strpos(a.s, '2') = 1", "strpos(a.s,'2')=1"},
                    {"strpos(a.s, a.ch) = 0 AND a.s ~ '^200$'", "strpos(a.s,a.ch)=0"},
                    {"position(a.s, '0') = 2", "strpos(a.s,'0')=2"},
                    {"(a.s || a.v) = '200200'", "concat([a.s,a.v])='200200'"},
                    {"concat(a.s, a.v, '!') = '200200!'", "concat([a.s,a.v,'!'])='200200!'"},
                    {"concat(a.s) = '200'", "concat([a.s])='200'"},
                    {"a.s::INT = 200", "a.s::int=200"},
                    {"a.s::BOOLEAN = true AND a.s ~ '^200$'", "a.s::boolean"},
                    {"a.s::VARCHAR = '200'", "a.s::varchar='200'"},
                    {"a.ch::STRING = '5' AND a.s ~ '^200$'", "a.ch::string='5'"},
                    {"a.ch::VARCHAR = '5' AND a.s ~ '^200$'", "a.ch::varchar='5'"},
                    {"a.flag::STRING = 'true' AND a.s ~ '^200$'", "a.flag::string='true'"},
                    {"a.flag::VARCHAR = 'true' AND a.s ~ '^200$'", "a.flag::varchar='true'"},
                    {"a.k::STRING = '10'", "a.k::string='10'"},
                    {"a.k::VARCHAR = '10'", "a.k::varchar='10'"},
                    {"to_timestamp(a.s, 'yyyy') IS NOT NULL AND a.s ~ '^200$'", "null!=to_timestamp(a.s)"},
            };
            for (String[] c : expensiveNonThrowingNullExtCases) {
                final String sql = "SELECT a.id, b.val, c.id cid"
                        + " FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id"
                        + " WHERE " + c[0] + " ORDER BY a.id, b.val, cid";
                final String expected = (c[0].startsWith("to_timestamp") || c[0].startsWith("a.s::BOOLEAN"))
                        ? "id\tval\tcid\n"
                        : expectedChained;
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Cross Join")
                        .withPlanContaining("Cross Join")
                        .returns(expected);
                final String belowOuter = planFrom(sql, "Hash Join Light");
                if (isBatchEngine()) {
                    Assert.assertTrue(sql + '\n' + belowOuter, belowOuter.contains("Table Scan table: a_sc") && belowOuter.contains("filter: "));
                } else {
                    Assert.assertTrue(sql + '\n' + belowOuter, belowOuter.contains(c[1].replace("a.", "")));
                }
            }

            final String pushedSubquerySql = """
                    SELECT id, val, cid FROM (
                        SELECT a.id, a.s, b.val, c.id cid
                        FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    ) WHERE s ~ '^[0-9]+$' AND s > 100
                    ORDER BY id, val, cid
                    """;
            assertQuery(pushedSubquerySql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .returns(expectedChained);

            final String multiTablePushdownSql = """
                    SELECT id, val FROM (
                        SELECT a.id, a.k, a.s, b.val
                        FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    ) WHERE (s ~ '^[0-9]+$' OR val = 999) AND k > 0 AND s > 100
                    ORDER BY id
                    """;
            assertReturnsWhereOuterJoinReduces(multiTablePushdownSql, "id\tval\n1\t10\n", "inconvertible value: `bad` [STRING -> INT]");
            assertEvaluatedAboveJoin(multiTablePushdownSql, "100<a.s", "100<s", "0<k");
            for (String innerWhere : new String[]{
                    "a.s ~ '^[0-9]+$' OR a.s IS NULL",
                    "b.val = 10",
                    "a.s ~ '^[0-9]+$' OR b.val = 999",
                    "a.id = 1 OR rnd_int(1, 2, 0) = 99",
            }) {
                final String innerGuardedSql = "SELECT id, s FROM ("
                        + " SELECT a.id, a.s FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                        + " WHERE " + innerWhere
                        + ") WHERE s > 100 ORDER BY id";
                if (innerWhere.contains("b.val")) {
                    assertReturnsWhereOuterJoinReduces(innerGuardedSql, "id\ts\n1\t200\n", "inconvertible value: `bad` [STRING -> INT]");
                    assertEvaluatedAboveJoin(innerGuardedSql, "100<a.s", "100<s");
                } else if (innerWhere.contains("rnd_int")) {
                    assertQuery(innerGuardedSql).noLeakCheck().returns("id\ts\n1\t200\n");
                    assertEvaluatedAboveJoin(innerGuardedSql, "100<a.s", "100<s");
                } else {
                    assertQuery(innerGuardedSql).noLeakCheck().returns("id\ts\n1\t200\n");
                    assertEvaluatedAboveJoin(innerGuardedSql, "100<a.s", "100<s", "s ~ ^[0-9]+$");
                }
            }
            bindVariableService.clear();
            bindVariableService.setInt(0, 200);
            final String innerGuardedCondSql = """
                    SELECT id, s FROM (
                        SELECT a.id, a.s FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                        WHERE a.s ~ '^[0-9]+$' OR a.s IS NULL
                    ) WHERE s = $1
                    ORDER BY id
                    """;
            assertQuery(innerGuardedCondSql).noLeakCheck().returns("id\ts\n1\t200\n");
            final String innerOnBehindRightSql = """
                    SELECT a.id, b.val, c.id cid, e.id eid
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    INNER JOIN c_sc c ON b.id = c.id AND a.s ~ '^[0-9]+$'
                    RIGHT JOIN e_sc e ON c.id = e.id
                    WHERE a.s > 100
                    ORDER BY a.id
                    """;
            assertQuery(innerOnBehindRightSql).noLeakCheck().returns("id\tval\tcid\teid\n1\t10\t1\t1\n");
            assertEvaluatedAboveJoin(innerOnBehindRightSql, "100<a.s", "100<s", "s ~ ^[0-9]+$");
            bindVariableService.clear();
            bindVariableService.setStr(0, "bad");
            assertFailsAsInnerJoin("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT a.id, a.k
                        FROM a_sc a
                        INNER JOIN c_sc c ON a.id = c.id
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.k = 999 AND sub.id = ($1::DECIMAL(6, 2))::INT
                    ORDER BY sub.id
                    """, "inconvertible value: `bad` [STRING -> DECIMAL(6,2)]");
            execute("CREATE TABLE a_feb (id INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_feb VALUES (1, '200', '2024-02-01T00:00:00.000000Z')");
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_feb a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^never_matches$' AND dateadd('M', 2_147_483_647, a.ts) > '2024-01-01T00:00:00.000000Z'
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("id\tval\n");
            final String andOffsetThrowingSql = """
                    SELECT id, t FROM (
                        SELECT a.id, dateadd('h', 1, a.ts) AS t, b.val
                        FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    ) WHERE val = 999 AND id > 0 AND (t::LONG)::DECIMAL(6, 2) > 0m
                    ORDER BY id
                    """;
            assertQuery(andOffsetThrowingSql).noLeakCheck().returns("id\tt\n");
            final String andOffsetRescannedSql = """
                    SELECT id, t FROM (
                        SELECT a.id, dateadd('M', 1, a.ts) AS t, b.val
                        FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id
                    ) WHERE t >= '2024-02-05T01:00:00.000000Z' AND id = 1
                    ORDER BY id, t
                    """;
            assertQuery(andOffsetRescannedSql)
                    .noLeakCheck()
                    .returns("""
                            id\tt
                            1\t2024-02-05T01:00:00.000000Z
                            1\t2024-02-05T01:00:00.000000Z
                            1\t2024-02-05T01:00:00.000000Z
                            """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "none");
            final String outerCondSql = """
                    SELECT id, val FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    ) WHERE coalesce(s, $1) = '200' AND (s ~ '^[0-9]+$' OR s IS NULL) AND s > 100
                    ORDER BY id
                    """;
            assertQuery(outerCondSql).noLeakCheck().returns("id\tval\n1\t10\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "200");
            assertQuery(outerCondSql).noLeakCheck().returns("id\tval\n1\t10\n");
            final String ampKeptSql = """
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a CROSS JOIN c_sc c RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.k = 10
                    ORDER BY a.id, c.id
                    """;
            assertQuery(ampKeptSql)
                    .noLeakCheck()
                    .returns("""
                            id\tval\tcid
                            1\t10\tnull
                            1\t10\t1
                            1\t10\t2
                            1\t10\t9
                            """);
            Assert.assertTrue(planFrom(ampKeptSql, "Hash Join Light").contains(isBatchEngine() ? "k = 10" : "k=10"));
            final String ampCastSql = """
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a CROSS JOIN c_sc c RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.u::STRING = '11111111-1111-1111-1111-111111111111'
                      AND a.ip::VARCHAR = '10.0.0.1'
                      AND left(a.s, 1) = '2'
                      AND right(a.s, 1) = '0'
                    ORDER BY a.id, c.id
                    """;
            assertQuery(ampCastSql)
                    .noLeakCheck()
                    .returns("""
                            id\tval\tcid
                            1\t10\tnull
                            1\t10\t1
                            1\t10\t2
                            1\t10\t9
                            """);
            final String ampCastBelow = planFrom(ampCastSql, "Hash Join Light");
            if (isBatchEngine()) {
                // Batch prints uppercase cast target types and qualified spaced function calls.
                Assert.assertTrue(
                        ampCastBelow,
                        ampCastBelow.contains("u::STRING")
                                && ampCastBelow.contains("ip::VARCHAR")
                                && ampCastBelow.contains("left(a.s, 1) = '2'")
                                && ampCastBelow.contains("right(a.s, 1) = '0'")
                );
            } else {
                Assert.assertTrue(
                        ampCastBelow,
                        ampCastBelow.contains("u::string")
                                && ampCastBelow.contains("ip::varchar")
                                && ampCastBelow.contains("left(s,1)='2'")
                                && ampCastBelow.contains("right(s,1)='0'")
                );
            }
            assertQuery("""
                    SELECT lat.s, c.id
                    FROM c_sc o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, a.s, b.val
                        FROM (SELECT id, s FROM a_sc WHERE id = o.id) a
                        FULL JOIN (SELECT id, val FROM b_sc WHERE id = o.id) b ON a.id = b.id
                    ) lat
                    RIGHT JOIN c_sc c ON lat.aid = c.id
                    WHERE lat.aid = 1 AND lat.s > 100
                    ORDER BY c.id
                    """)
                    .noLeakCheck()
                    .returns("s\tid\n200\t1\n");

            final String expectedCached = """
                    id\tval\tcid
                    1\t10\t1
                    """;
            for (String where : new String[]{
                    "(lower(a.status) = 'filled' OR a.status IS NULL) AND a.notional / a.qty > 100m",
                    "a.s ~ '^[0-9]+$' AND a.k = 10",
                    "a.k = 10",
                    "a.s ~ '^[0-9]+$' AND a.s > 100",
                    "a.k = 10 AND a.s ~ '^[0-9]+$' AND a.s > 100",
                    "(a.k = 10 OR a.k IS NULL) AND a.s ~ '^[0-9]+$' AND a.s > 100",
                    "(a.id = 1 OR rnd_int(1, 2, 0) = 99) AND a.s = 200",
                    "(a.id = 1 OR rnd_int(1, 2, 0) = 99) AND a.s > 100",
                    "a.k < rnd_int(15, 16, 0) AND a.s > 100",
                    "a.k + 1 BETWEEN 10 AND 20 AND a.s ~ '^[0-9]+$' AND a.s > 100",
            }) {
                final String sql = "SELECT a.id, b.val, c.id cid"
                        + " FROM a_sc a RIGHT JOIN b_sc b ON a.id > 0"
                        + " INNER JOIN c_sc c ON c.id = a.id AND c.id = b.id"
                        + " WHERE " + where + " ORDER BY a.id, b.val, cid";
                assertQuery(sql)
                        .noLeakCheck()
                        .returns(expectedCached);
            }
            final String cachedRejectingThrowingSql = """
                    SELECT a.id, b.val, c.id cid, e.id eid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id <= b.id
                    RIGHT JOIN c_sc c ON c.id = a.id
                    INNER JOIN e_sc e ON e.id = a.id AND e.id = b.id
                    WHERE (lower(a.status) = 'filled' OR a.status IS NULL) AND a.notional / a.qty > 100m
                    ORDER BY a.id, b.val, cid, eid
                    """;
            assertQuery(cachedRejectingThrowingSql)
                    .noLeakCheck()
                    .returns("""
                            id\tval\tcid\teid
                            1\t10\t1\t1
                            """);
            assertEvaluatedAbove(cachedRejectingThrowingSql, "condition: c.id=a.id", "a.notional/a.qty", "notional/qty", "to_lowercase(status)='filled'");

            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.s ~ '^[0-9]+$' AND a.k > $1 AND a.k < 15
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .returns(expectedChained);
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.s ~ '^[0-9]+$' AND a.k BETWEEN 1 AND (a.id + 15) AND a.k < 15
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .returns(expectedChained);
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.s ~ '^[0-9]+$' AND a.k > '1' AND a.k < 15
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .returns(expectedChained);
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.s ~ '^[0-9]+$' AND a.k > a.ch AND a.k < 15
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .returns(expectedChained);
            bindVariableService.clear();
            bindVariableService.setStr(0, "5");
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.s ~ '^[0-9]+$' AND a.k > $1 AND a.k < 15
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .returns(expectedChained);

            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.k = $1
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "guarded_filter(", "Conditional Filter", "guard:")
                    .withPlanContaining("Nested Loop Right Join", " unless ", "Conditional Filter guard: ")
                    .returns(expectedChained);
            bindVariableService.clear();
            bindVariableService.setInt(0, 200);
            assertQuery("""
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.k < rnd_int(15, 16, 0) AND a.s = $1
                    ORDER BY a.id, b.val, cid
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .withBatchPlanNotContaining("Conditional Filter")
                    .withPlanNotContaining("Conditional Filter")
                    .returns(expectedChained);

            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            final String compoundNullOnNullRowSql = """
                    SELECT a.id, b.val, c.id cid
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id RIGHT JOIN c_sc c ON a.id = c.id
                    WHERE a.s ~ '^[0-9]+$' AND (a.k + a.id) > $1 AND a.s > 100
                    ORDER BY a.id, b.val, cid
                    """;
            assertQuery(compoundNullOnNullRowSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join")
                    .withPlanContaining("Cross Join")
                    .returns(expectedChained);
            assertEvaluatedAboveJoin(compoundNullOnNullRowSql, "100<a.s", "100<s", "s ~ ^[0-9]+$", "k+id");
            bindVariableService.clear();

            assertQuery("""
                    SELECT a.id, b.id bid
                    FROM a_sc a SPLICE JOIN a_sc b
                    WHERE a.s ~ '^[0-9]+$' AND a.s > 100
                    ORDER BY a.id, bid
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t1
                            """);

            final String expectedSingle = """
                    id\tval
                    1\t10
                    """;
            for (String sql : new String[]{
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE (a.id = 1 OR systimestamp() < 0) AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a FULL OUTER JOIN b_sc b ON a.id = b.id WHERE (a.id = 1 OR systimestamp() < 0) AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE (a.id = 1 OR rnd_int(1, 2, 0) = 99) AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.k > 0 AND (a.id = 1 OR rnd_int(1, 2, 0) = 99) AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.k < rnd_int(15, 16, 0) AND a.s > 100 ORDER BY a.id",
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .returns(expectedSingle);
            }
            for (String sql : new String[]{
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.k < rnd_int(15, 16, 0) AND a.lg > 0 AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE b.val = 10 AND a.lg > 0 AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE b.val = 10 AND a.lg = 100L AND a.s > 100 ORDER BY a.id",
            }) {
                if (sql.contains("b.val = 10 AND a.lg > 0")) {
                    assertReturnsWhereOuterJoinReduces(sql, expectedSingle, "inconvertible value: `bad` [STRING -> INT]");
                } else {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanContaining("Hash Join", "Table Scan", "a_sc")
                            .withPlanContaining(EXPECTED_ASYNC_FILTER)
                            .returns(expectedSingle);
                }
                assertEvaluatedAboveJoin(sql, "100<a.s", "100<s", sql.contains("a.lg = 100L") ? "lg=100" : "0<lg");
            }

            final String innerJoinRightSql = """
                    SELECT a.id, b.val
                    FROM a_sc a INNER JOIN d_sc d ON a.id = d.id
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.k > 0 AND a.k < 15
                    ORDER BY a.id
                    """;
            assertQuery(innerJoinRightSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "filter: a.k > 0 AND a.k < 15")
                    .withPlanContaining(EXPECTED_ASYNC_FILTER)
                    .returns(expectedSingle);
            Assert.assertTrue(planFrom(innerJoinRightSql, "Hash Join Light").contains(batchExprToken("0<k")));
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT id, k, lg, sh, bt, s
                        FROM a_sc
                        WHERE (k > 0 AND lg > 0) AND (sh > 0 AND bt > 0)
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.s ~ '^[0-9]+$' AND sub.s > 100
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns(expectedSingle);

            execute("CREATE TABLE o_tag (id INT)");
            execute("INSERT INTO o_tag VALUES (1), (2)");
            execute("CREATE TABLE r_tag (id INT, s STRING)");
            execute("INSERT INTO r_tag VALUES (1, '200'), (2, 'bad')");
            assertReturnsWhereInnerJoinFails("""
                    SELECT o.id, l.rid, l.s
                    FROM o_tag o
                    CROSS JOIN LATERAL (
                        SELECT r.id rid, r.s
                        FROM (SELECT id FROM d_sc WHERE id = o.id) d
                        FULL JOIN (SELECT id, s FROM r_tag WHERE id = o.id) r ON d.id = r.id
                        RIGHT JOIN c_sc c ON r.id = c.id
                        WHERE o.id = 1 AND r.s > 100
                    ) l
                    ORDER BY o.id, l.rid
                    """, """
                    id\trid\ts
                    1\t1\t200
                    """, "inconvertible value: `bad` [STRING -> INT]");

            assertQuery("""
                    SELECT u.id, c.id cid FROM (
                        SELECT a.id, a.s, a.ts FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id WHERE a.s ~ '^never_matches$'
                        UNION ALL
                        SELECT a.id, a.s, a.ts FROM a_sc a RIGHT JOIN b_sc b ON a.id < b.id WHERE a.s ~ '^never_matches$'
                    ) u RIGHT JOIN c_sc c ON u.id = c.id
                    WHERE (u.ts::LONG)::DECIMAL(6, 2) > 0m
                    ORDER BY u.id, cid
                    """)
                    .noLeakCheck()
                    .returns("id\tcid\n");

            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                final String symPatRightJoinSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                        + " WHERE a.idx_sym ~ '^s1' AND a.id != 2 AND a.s > 100 ORDER BY a.id";
                assertQuery(symPatRightJoinSql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Frame Scan", "key filter: a.idx_sym ~ '^s1'", "filter: a.idx_sym ~ '^s1' AND a.id != 2")
                        .withPlanContaining("AdaptiveSymbolPattern")
                        .returns(expectedSingle);
                assertEvaluatedAboveJoin(symPatRightJoinSql, "100<a.s", "100<s", "id!=2");

                final String symPatSingleSql = "SELECT a.id FROM a_sc a"
                        + " WHERE a.idx_sym ~ '^s1' AND a.id != 2 AND a.s > 100 ORDER BY a.id";
                assertQuery(symPatSingleSql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Frame Scan", "key filter: idx_sym ~ '^s1'", "filter: idx_sym ~ '^s1' AND id != 2 AND s > 100")
                        .withPlanContaining("AdaptiveSymbolPattern", "id!=2 and 100<s")
                        .returns("id\n1\n");
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }

            final StringBuilder wideWhere = new StringBuilder("a.s ~ '^[0-9]+$'");
            for (int i = 0; i < 24; i++) {
                wideWhere.append(" AND a.k != ").append(100 + i);
            }
            wideWhere.append(" AND a.s > 100");
            final String wideSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE " + wideWhere;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(wideSql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertNotNull(factory);
                }
                compiler.clear();
            }
        });
    }

    @Test
    public void testConditionalFilterPreservesShortCircuitingWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createShortCircuitTables();
            execute("CREATE TABLE a_ns (id INT, s STRING, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a_ns VALUES
                    (1, '200', '2024-01-05T01:00:00.000000000Z'),
                    (2, 'bad', '2024-01-05T02:00:00.000000000Z')
                    """);

            final String expectedHit = """
                    id\tval
                    1\t10
                    """;

            final String regexCondSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE (a.s ~ '^[0-9]+$' OR a.id = $1) AND a.s = $2 ORDER BY a.id";
            final String decCondSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE (lower(a.status) = 'filled' OR a.id = $1) AND a.k >= $2 AND a.notional / a.qty > 100m ORDER BY a.id";
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);

                        bindVariableService.clear();
                        bindVariableService.setInt(0, 999);
                        bindVariableService.setInt(1, 200);
                        assertQuery(regexCondSql)
                                .noLeakCheck()
                                .withBatchPlanContaining("Hash Right Join")
                                .withPlanContaining("Hash Right Outer Join Light")
                                .returns(expectedHit);

                        bindVariableService.clear();
                        bindVariableService.setInt(0, 999);
                        bindVariableService.setInt(1, Numbers.INT_NULL);
                        assertQuery(regexCondSql)
                                .noLeakCheck()
                                .returns("id\tval\n");

                        bindVariableService.clear();
                        bindVariableService.setInt(0, 999);
                        bindVariableService.setInt(1, 5);
                        assertQuery(decCondSql)
                                .noLeakCheck()
                                .returns(expectedHit);

                        bindVariableService.clear();
                        bindVariableService.setInt(0, 999);
                        bindVariableService.setInt(1, Numbers.INT_NULL);
                        assertQuery(decCondSql)
                                .noLeakCheck()
                                .returns("id\tval\n");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                sqlExecutionContext.setParallelFilterEnabled(true);
            }

            // 2. Dynamic regex bind variable guard + throwing right conjunct.
            bindVariableService.clear();
            bindVariableService.setStr(0, "^[0-9]+$");
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ $1 AND a.s > 100
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns(expectedHit);

            bindVariableService.clear();
            bindVariableService.setInt(0, 999);
            bindVariableService.setInt(1, 5);
            bindVariableService.setInt(2, 200);
            final String mixedCondSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE (a.s ~ '^[0-9]+$' OR a.id = $1) AND a.k >= $2 AND a.s = $3 ORDER BY a.id";
            assertQuery(mixedCondSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: null >= $2")
                    .withPlanContaining("Conditional Filter", "k>=$1::int")
                    .returns(expectedHit);
            final String mixedCondBelow = planFrom(mixedCondSql, EXPECTED_ASYNC_FILTER);
            Assert.assertFalse(mixedCondBelow, mixedCondBelow.contains(isBatchEngine() ? "s = $3" : "s=$2"));

            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05T00:00:00.000000Z");
            bindVariableService.setInt(1, 999);
            bindVariableService.setInt(2, 200);
            final String condIntervalSql = """
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.ts >= $1 AND (a.s ~ '^[0-9]+$' OR a.id = $2) AND a.s = $3
                    ORDER BY a.id
                    """;
            assertQuery(condIntervalSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "Interval Scan", "a_sc")
                    .withPlanContaining("Conditional Filter", "Interval forward scan on: a_sc")
                    .returns(expectedHit);
            final String condIntervalBelow = planFrom(condIntervalSql, "Interval forward scan on: a_sc");
            Assert.assertFalse(condIntervalBelow, condIntervalBelow.contains(isBatchEngine() ? "s = $3" : "s=$2"));
            bindVariableService.clear();
            bindVariableService.setDate(0, 1_704_499_200_000L); // 2024-01-06
            final String monotonicDateSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND dateadd('h', 1, a.ts) <= $1 AND a.s > 100 ORDER BY a.id";
            assertQuery(monotonicDateSql).noLeakCheck().returns(expectedHit);
            Assert.assertFalse(planFrom(monotonicDateSql, "Hash Join Light").contains(isBatchEngine() ? "Interval Scan" : "Interval forward scan"));
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_416_400_000_000L); // 2024-01-05T01:00:00Z
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^[0-9]+$' AND dateadd('h', 1, a.ts) >= $1 AND a.s > 100
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Interval Scan", "a_sc")
                    .withPlanContaining("Interval forward scan on: a_sc")
                    .returns(expectedHit);
            // Rolling-window non-throwing timestamp bounds preserve Interval forward scan on RIGHT and FULL OUTER JOINs
            for (String joinType : new String[]{"RIGHT JOIN", "FULL OUTER JOIN"}) {
                for (String tsPred : new String[]{
                        "a.ts <= dateadd('d', -1, now())",
                        "a.ts <= now() - 3_600_000_000L",
                        "a.ts <= now() + 1_000_000L",
                        "a.ts <= date_trunc('day', now())",
                }) {
                    final String rollingSql = "SELECT a.id, b.val FROM a_sc a " + joinType + " b_sc b ON a.id = b.id"
                            + " WHERE a.s ~ '^[0-9]+$' AND " + tsPred + " AND a.s > 100 ORDER BY a.id";
                    assertQuery(rollingSql)
                            .noLeakCheck()
                            .withBatchPlanContaining("Interval Scan", "a_sc")
                            .withPlanContaining("Interval forward scan on: a_sc")
                            .returns(expectedHit);
                }
            }
            bindVariableService.clear();
            bindVariableService.setStr(0, "10.0.0.0/8");
            final String ipv4BindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.ip << $1 AND a.s > 100 ORDER BY a.id";
            assertQuery(ipv4BindSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(ipv4BindSql, "Hash Join Light").contains(isBatchEngine() ? "filter: a.s ~ '^[0-9]+$' AND " : "filter: (s ~ ^[0-9]+$ and "));
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^[0-9]+$' AND a.ts >= dateadd('h', 1, '2024-01-05T00:00:00.000000Z') AND a.s > 100
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Interval Scan", "a_sc")
                    .withPlanContaining("Interval forward scan on: a_sc")
                    .returns(expectedHit);
            assertQuery("""
                    SELECT a.id
                    FROM a_sc a
                    WHERE a.ts IN today()
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Interval Scan", "a_sc")
                    .withPlanContaining("Interval forward scan on: a_sc")
                    .returns("id\n");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_412_800_000_000L);
            bindVariableService.setTimestamp(1, 1_704_499_199_999_999L);
            final String intervalFuncSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.ts IN interval($1, $2) AND a.s > 100 ORDER BY a.id";
            assertQuery(intervalFuncSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(intervalFuncSql, "Hash Join Light").contains(isBatchEngine() ? "Interval Scan table: a_sc" : "Interval forward scan on: a_sc"));
            // Same precision TIMESTAMP bind still gets Interval forward scan
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_412_800_000_000L);
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^[0-9]+$' AND a.ts >= $1 AND a.s > 100
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Interval Scan", "a_sc")
                    .withPlanContaining("Interval forward scan on: a_sc")
                    .returns(expectedHit);

            bindVariableService.clear();
            bindVariableService.setStr(0, "x");
            final String nullInBindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND (a.k = 10 OR NULL IN ($1)) AND a.s > 100 ORDER BY a.id";
            assertQuery(nullInBindSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(nullInBindSql, "Hash Join Light").contains(isBatchEngine() ? "filter: a.s ~ '^[0-9]+$' AND " : "filter: (s ~ ^[0-9]+$ and "));
            bindVariableService.clear();
            bindVariableService.setInt(0, 100);
            final String strGtBindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.s > $1 ORDER BY a.id";
            assertQuery(strGtBindSql).noLeakCheck().returns(expectedHit);
            assertEvaluatedAboveJoin(strGtBindSql, "$0::int<a.s", "::int<", "s ~ ^[0-9]+$");

            bindVariableService.clear();
            bindVariableService.define(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), 0);
            final String bareArrBindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.arr != $1 AND a.s > 100 ORDER BY a.id";
            assertQuery(bareArrBindSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(bareArrBindSql, "Hash Join Light").contains(isBatchEngine() ? "filter: a.s ~ '^[0-9]+$' AND " : "filter: (s ~ ^[0-9]+$ and "));

            bindVariableService.clear();
            bindVariableService.setChar(0, '5');
            final String inCharBindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.s IN ('200', $1) AND a.s > 100 ORDER BY a.id";
            assertQuery(inCharBindSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(inCharBindSql, "Hash Join Light").contains(isBatchEngine() ? "filter: a.s ~ '^[0-9]+$' AND " : "filter: (s ~ ^[0-9]+$ and "));

            bindVariableService.clear();
            bindVariableService.setStr(0, "11111111-1111-1111-1111-111111111111");
            final String inUuidBindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.u IN ('11111111-1111-1111-1111-111111111111', $1) AND a.s > 100 ORDER BY a.id";
            assertQuery(inUuidBindSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(inUuidBindSql, "Hash Join Light").contains(isBatchEngine() ? "filter: a.s ~ '^[0-9]+$' AND " : "filter: (s ~ ^[0-9]+$ and "));

            bindVariableService.clear();
            final String castArrBindSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                    + " WHERE a.s ~ '^[0-9]+$' AND a.arr != $1::DOUBLE[] AND a.s > 100 ORDER BY a.id";
            assertQuery(castArrBindSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(castArrBindSql, "Hash Join Light").contains(isBatchEngine() ? "filter: a.s ~ '^[0-9]+$' AND " : "filter: (s ~ ^[0-9]+$ and "));
            bindVariableService.clear();
        });
    }

    @Test
    public void testGuardedConjunctsAcrossSubqueriesJoinsAndTransitives() throws Exception {
        assertMemoryLeak(() -> {
            createShortCircuitTables();
            execute("CREATE TABLE b_eq (id INT, val INT)");
            execute("INSERT INTO b_eq VALUES (1, 1), (2, 20), (9, 90)");
            execute("CREATE TABLE d_sc (id INT, k INT)");
            execute("INSERT INTO d_sc VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            execute("CREATE TABLE c_str (s STRING)");
            execute("INSERT INTO c_str VALUES ('200'), ('bad')");
            execute("CREATE TABLE c_int (id INT)");
            execute("INSERT INTO c_int VALUES (1), (2), (9)");
            execute("CREATE TABLE a_feb (id INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a_feb VALUES
                    (1, '200', '2024-01-05T01:00:00.000000Z'),
                    (2, 'bad', '2024-02-05T01:00:00.000000Z')
                    """);

            final String expectedHit = """
                    id\tval
                    1\t10
                    """;
            final String expectedEqHit = """
                    id\tval
                    1\t1
                    """;

            for (String sql : new String[]{
                    "SELECT sub.id, b.val FROM (SELECT id, s, lower(status) AS st FROM a_sc) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.st = 'filled' AND sub.s > 100 ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT id, notional, qty, lower(status) AS st FROM a_sc) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.st = 'filled' AND sub.notional / sub.qty > 100m ORDER BY sub.id",
                    "WITH sub AS (SELECT id, s, lower(status) AS st FROM a_sc) SELECT sub.id, b.val FROM sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.st = 'filled' AND sub.s > 100 ORDER BY sub.id",
                    """
                    SELECT s2.id, b.val
                    FROM (
                        SELECT s1.id, s1.s
                        FROM (SELECT id, s, lower(status) AS st FROM a_sc) s1
                        WHERE s1.st = 'filled'
                    ) s2
                    RIGHT JOIN b_sc b ON s2.id = b.id
                    WHERE s2.s > 100
                    ORDER BY s2.id
                    """,
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s, d.k FROM a_sc a INNER JOIN d_sc d ON a.id = d.id) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.k = 1 AND sub.s > 100 ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s, d.k FROM a_sc a INNER JOIN d_sc d ON a.id = d.id) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE (sub.k = 1 OR sub.id = 999) AND sub.s > 100 ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s FROM a_sc a INNER JOIN d_sc d ON a.id = d.id WHERE d.k = 1) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.s > 100 ORDER BY sub.id",
            }) {
                assertReturnsWhereOuterJoinReduces(sql, expectedHit, sql.contains("notional") ? "Division by zero" : "inconvertible value: `bad` [STRING -> INT]");
            }
            final String subMixedSql = """
                    SELECT sub.id, b.val
                    FROM (SELECT id, k, s, lower(status) AS st FROM a_sc) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.st = 'filled' AND sub.k > 0 AND sub.s > 100
                    ORDER BY sub.id
                    """;
            assertReturnsWhereOuterJoinReduces(subMixedSql, expectedHit, "inconvertible value: `bad` [STRING -> INT]");
            assertEvaluatedAboveJoin(subMixedSql, "100<sub.s", "100<s", "st='filled'", "0<k");

            final String subOffsetSql = """
                    SELECT sub.id, b.val
                    FROM (SELECT id, s, lower(status) AS st, dateadd('h', 1, ts) AS ts_plus FROM a_sc) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.st = 'filled' AND sub.ts_plus >= '2024-01-05T02:00:00.000000Z' AND sub.s > 100
                    ORDER BY sub.id
                    """;
            assertReturnsWhereOuterJoinReduces(subOffsetSql, expectedHit, "inconvertible value: `bad` [STRING -> INT]");
            if (isBatchEngine()) {
                // Batch prints Interval Scan above its filter line inside planText(factory).
                assertEvaluatedAboveJoin(subOffsetSql, "100<sub.s", "100<s", "Interval forward scan", "st='filled'");
            } else {
                assertEvaluatedAboveJoin(subOffsetSql, "100<sub.s", "100<s", "st='filled'", "Interval forward scan");
            }

            // dateadd() over months fails on the February row 'bad', which the RIGHT JOIN keeps for b_sc id 2, so it
            // filters the rows the join keeps, after sub.s = '200' dropped that row from the scan
            assertReturnsWhereOuterJoinReduces("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT id, s, ts FROM a_feb
                        UNION ALL
                        SELECT id, s, ts FROM a_feb
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.s = '200' AND dateadd('M', 2_147_483_647, sub.ts) > '2024-01-01'
                    ORDER BY sub.id
                    """, """
                    id\tval
                    1\t10
                    1\t10
                    """, "out of bounds");
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        (SELECT id, ts FROM a_feb LIMIT 1)
                        UNION ALL
                        SELECT id, ts FROM a_feb
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.ts < '2024-02-01' AND dateadd('M', 2_147_483_647, sub.ts) > '2024-01-01'
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t10
                            """);

            assertReturnsWhereOuterJoinReduces("""
                    SELECT a.id, b.val
                    FROM a_sc a
                    FULL OUTER JOIN b_eq b ON a.id = b.id
                    WHERE b.val = b.id AND a.s > 100
                    ORDER BY a.id
                    """, "id\tval\n1\t1\n", "inconvertible value: `bad` [STRING -> INT]");
            assertReturnsWhereOuterJoinReduces("""
                    SELECT a.id, b.val
                    FROM a_sc a
                    RIGHT JOIN b_eq b ON a.id = b.id
                    WHERE b.val = b.id AND a.s > 100
                    ORDER BY a.id
                    """, "id\tval\n1\t1\n", "inconvertible value: `bad` [STRING -> INT]");
            for (String emptySql : new String[]{
                    "SELECT a.id, b.val FROM a_sc a INNER JOIN d_sc d ON a.id = d.id AND now() < '1970-01-01' RIGHT JOIN b_sc b ON a.id = b.id WHERE a.s > 100 ORDER BY a.id",
                    "SELECT id, val FROM (SELECT a.id, a.s, b.val FROM a_sc a INNER JOIN d_sc d ON a.id = d.id AND now() < '1970-01-01' RIGHT JOIN b_sc b ON a.id = b.id) WHERE s > 100 ORDER BY id",
                    "SELECT id, val FROM (SELECT a.id, a.s, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE now() < '1970-01-01') WHERE s > 100 ORDER BY id",
            }) {
                assertQuery(emptySql).noLeakCheck().returns("id\tval\n");
            }
            assertReturnsWhereOuterJoinReduces("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        INNER JOIN d_sc d ON a.id = d.id
                        RIGHT JOIN b_sc b ON a.id = b.id
                        WHERE d.k = 1 AND b.val = 10
                    )
                    WHERE s > 100
                    ORDER BY id
                    """, "id\tval\n1\t10\n", "inconvertible value: `bad` [STRING -> INT]");

            final String innerOnSameTableSql = """
                    SELECT a.id, b.val
                    FROM a_sc a
                    INNER JOIN d_sc d ON a.id = d.id AND a.s ~ '^[0-9]+$'
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s > 100
                    ORDER BY a.id
                    """;
            assertQuery(innerOnSameTableSql).noLeakCheck().returns(expectedHit);
            assertEvaluatedAboveJoin(innerOnSameTableSql, "100<a.s", "100<s", "s ~ ^[0-9]+$");
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a
                    INNER JOIN d_sc d ON a.id = d.id AND d.id = 1
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s > 100
                    ORDER BY a.id
                    """).noLeakCheck().returns(expectedHit);
            final String innerOnKeepNonThrowSql = """
                    SELECT a.id, b.val
                    FROM a_sc a
                    INNER JOIN d_sc d ON a.id = d.id AND d.id = 1
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.k > 0 AND a.s > 100
                    ORDER BY a.id
                    """;
            assertQuery(innerOnKeepNonThrowSql).noLeakCheck().returns(expectedHit);
            assertEvaluatedAboveJoin(innerOnKeepNonThrowSql, "100<a.s", "100<s", "0<k");

            for (String outerOnSql : new String[]{
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id AND a.s ~ '^[0-9]+$' WHERE a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a LEFT JOIN d_sc d ON a.id = d.id AND a.s ~ '^[0-9]+$' RIGHT JOIN b_sc b ON d.id = b.id WHERE a.s > 100 ORDER BY a.id",
                    "SELECT id, val FROM (SELECT a.id, a.s, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id AND a.s ~ '^[0-9]+$') WHERE s > 100 ORDER BY id",
            }) {
                if (outerOnSql.contains("LEFT JOIN")) {
                    assertReturnsWhereOuterJoinReduces(outerOnSql, expectedHit, "inconvertible value: `bad` [STRING -> INT]");
                } else {
                    assertQuery(outerOnSql).noLeakCheck().returns(expectedHit);
                }
            }
            final String outerOnKeepNonThrowSql = """
                    SELECT a.id, b.val
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id AND a.s ~ '^[0-9]+$'
                    WHERE a.k > 0 AND a.s > 100
                    ORDER BY a.id
                    """;
            assertQuery(outerOnKeepNonThrowSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(outerOnKeepNonThrowSql, "Hash Join Light").contains(batchExprToken("0<k")));
            assertEvaluatedAboveJoin(outerOnKeepNonThrowSql, "100<a.s", "100<s", "s ~ ^[0-9]+$");

            for (String transSql : new String[]{
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s FROM a_sc a INNER JOIN c_str c ON a.s = c.s) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.id = 1 AND sub.s = 200 ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s FROM a_sc a INNER JOIN c_str c ON a.s = c.s) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.s ~ '^[0-9]+$' AND sub.s = 200 ORDER BY sub.id",
            }) {
                assertQuery(transSql).noLeakCheck().returns(expectedHit);
            }
            final String safeTransIntSql = """
                    SELECT sub.id, b.val
                    FROM (SELECT a.id, a.s FROM a_sc a INNER JOIN c_int c ON a.id = c.id) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.id = 1
                    ORDER BY sub.id
                    """;
            assertQuery(safeTransIntSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(safeTransIntSql, "Frame forward scan on: c_int").contains(isBatchEngine() ? "id = 1" : "id=1")
                    || planFrom(safeTransIntSql, "Hash Join Light").contains(isBatchEngine() ? "id = 1" : "id=1"));

            final String safeTransStrSql = """
                    SELECT sub.id, b.val
                    FROM (SELECT a.id, a.s FROM a_sc a INNER JOIN c_str c ON a.s = c.s) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.s = '200'
                    ORDER BY sub.id
                    """;
            assertQuery(safeTransStrSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(safeTransStrSql, "Hash Join Light").contains(isBatchEngine() ? "s = '200'" : "s='200'"));

            final String balancedTreeSql = """
                    SELECT a.id, b.val
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE ((a.id > 0 AND a.k > 0) AND (a.lg > 0 AND a.sh > 0))
                      AND ((a.s ~ '^[0-9]+$' AND a.s > 100) AND (a.bt > 0 AND a.d > 0))
                    ORDER BY a.id
                    """;
            assertQuery(balancedTreeSql).noLeakCheck().returns(expectedHit);
            Assert.assertTrue(planFrom(balancedTreeSql, "Hash Join Light").contains(batchExprToken("0<id")));
            assertEvaluatedAboveJoin(balancedTreeSql, "100<a.s", "100<s", "s ~ ^[0-9]+$");

            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_decimal");
            assertFailsAsInnerJoin("""
                    SELECT a.id, b.val
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^never_matches$' AND dateadd('h', 1, a.ts) >= ($1::DECIMAL(6, 2))::LONG
                    ORDER BY a.id
                    """, "inconvertible value: `not_a_decimal` [STRING -> DECIMAL(6,2)]");
            bindVariableService.clear();

            execute("CREATE TABLE d_bad (id INT, dval STRING)");
            execute("INSERT INTO d_bad VALUES (1, '200'), (2, 'bad')");
            execute("CREATE TABLE a_arr (id INT, arr DOUBLE[])");
            execute("INSERT INTO a_arr VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[1e30, 2.0])");
            for (String subPostJoinSql : new String[]{
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s, d.k FROM a_sc a INNER JOIN d_sc d ON a.id = d.id) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.s ~ '^[0-9]+$' AND sub.s > sub.k ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s, d.dval FROM a_sc a LEFT JOIN d_bad d ON a.id = d.id) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.s ~ '^[0-9]+$' AND sub.dval > 100 ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s, d.dval FROM a_sc a RIGHT JOIN d_bad d ON a.id = d.id) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.dval ~ '^[0-9]+$' AND sub.s > 100 ORDER BY sub.id",
                    "SELECT sub.id, b.val FROM (SELECT a.id, a.s, d.dval FROM a_sc a INNER JOIN d_bad d ON a.s = d.dval) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE b.val = 10 AND (sub.s > 100 OR sub.dval > 100) ORDER BY sub.id",
            }) {
                assertQuery(subPostJoinSql).noLeakCheck().returns(expectedHit);
            }
            assertQuery("""
                    SELECT sub.id, sub.uval, b.val
                    FROM (
                        SELECT a.id, u.val AS uval
                        FROM a_arr a
                        CROSS JOIN UNNEST(a.arr) AS u(val)
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE b.val = 10 AND sub.uval::DECIMAL(6, 2) > 0m
                    ORDER BY sub.id, sub.uval
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tuval\tval
                            1\t1.0\t10
                            1\t2.0\t10
                            """);
        });
    }

    @Test
    public void testGuardedConjunctBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createShortCircuitTables();
            execute("CREATE TABLE d_sc (id INT, k INT)");
            execute("INSERT INTO d_sc VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            execute("CREATE TABLE d_bad (id INT, k INT, dval STRING)");
            execute("INSERT INTO d_bad VALUES (1, 10, '200'), (2, 20, 'bad')");
            execute("CREATE TABLE c_int (id INT)");
            execute("INSERT INTO c_int VALUES (1), (2), (9)");
            execute("CREATE TABLE a_arr (id INT, arr DOUBLE[])");
            execute("INSERT INTO a_arr VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[1e30, 2.0])");

            final String expectedHit = """
                    id\tval
                    1\t10
                    """;

            // 1. Scalar subquery timestamp bound alongside inner WHERE extraction.
            assertQuery("""
                    SELECT a.id
                    FROM a_sc a
                    WHERE a.ts >= (SELECT max(ts) FROM a_sc WHERE id = 1)
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            2
                            3
                            4
                            """);

            // 2. Balanced and right-deep AND predicates over DISTINCT.
            assertQuery("""
                    SELECT id
                    FROM (SELECT DISTINCT id, k, lg, sh FROM a_sc)
                    WHERE (id > 0 AND k > 0) AND (lg > 0 AND sh > 0)
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id
                            1
                            2
                            4
                            """);
            assertQuery("""
                    SELECT id
                    FROM (SELECT DISTINCT id, k, lg FROM a_sc)
                    WHERE id > 0 AND (k > 0 AND lg > 0)
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id
                            1
                            2
                            4
                            """);

            assertQuery("""
                    SELECT a.id, count()
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.idx_sym = 's1'
                    GROUP BY a.id
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcount
                            1\t1
                            2\t1
                            """);
            assertQuery("""
                    SELECT a.id, count()
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.idx_sym = 's1' AND a.k > 0
                    GROUP BY a.id
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcount
                            1\t1
                            2\t1
                            """);

            final String expectedUnnestHit = """
                    id\tuval\tval
                    1\t1.0\t10
                    1\t2.0\t10
                    """;
            final String unnestPrunedToNullSql = """
                    SELECT sub.id, sub.uval, b.val
                    FROM (
                        SELECT a.id, u.val AS uval
                        FROM a_arr a
                        CROSS JOIN UNNEST(a.arr) AS u(val)
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE b.val = 10 AND sub.id > 0 AND sub.uval::DECIMAL(6, 2) > 0m
                    ORDER BY sub.id, sub.uval
                    """;
            assertReturnsWhereOuterJoinReduces(unnestPrunedToNullSql, "id\tuval\tval\n1\t1.0\t10\n1\t2.0\t10\n", "inconvertible value: 1.0E30 [DOUBLE -> DECIMAL(6,2)]");
            assertEvaluatedAboveJoin(unnestPrunedToNullSql, "sub.uval::DECIMAL(6,2)", "DECIMAL(6,2)", "0<id");

            final String unnestMixedSql = """
                    SELECT sub.id, sub.uval, b.val
                    FROM (
                        SELECT a.id, u.val AS uval
                        FROM a_arr a
                        CROSS JOIN UNNEST(a.arr) AS u(val)
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE b.val = 10 AND sub.id > 0 AND sub.uval > 0.0 AND sub.uval::DECIMAL(6, 2) > 0m
                    ORDER BY sub.id, sub.uval
                    """;
            assertReturnsWhereOuterJoinReduces(unnestMixedSql, "id\tuval\tval\n1\t1.0\t10\n1\t2.0\t10\n", "inconvertible value: 1.0E30 [DOUBLE -> DECIMAL(6,2)]");
            assertEvaluatedAboveJoin(unnestMixedSql, "sub.uval::DECIMAL(6,2)", "DECIMAL(6,2)", "0.0<u.val");

            assertQuery("""
                    SELECT a.id, u.val
                    FROM a_arr a
                    CROSS JOIN UNNEST(a.arr) AS u(val)
                    WHERE u.val > 1.0
                    ORDER BY a.id, u.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t2.0
                            2\t2.0
                            2\t1.0E30
                            """);

            for (String sibling : new String[]{
                    "left(a.s, NULL) IS NULL",
                    "arr[1] = 1.0",
            }) {
                final String sql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                        + " WHERE a.s ~ '^[0-9]+$' AND (" + sibling + ") AND a.s > 100 ORDER BY a.id";
                assertQuery(sql).noLeakCheck().returns(expectedHit);
                assertEvaluatedAboveJoin(sql, "100<a.s", "100<s", "s ~ ^[0-9]+$");
            }

            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a
                    RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.lg BETWEEN 10L AND '2024-01-01'
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            2\t20
                            """);
            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                        WHERE 1 = 0
                    )
                    WHERE s > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("id\tval\n");
            assertReturnsWhereOuterJoinReduces("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                        INNER JOIN d_sc d ON b.id = d.id
                        WHERE b.val = 10 AND d.k = 1
                    )
                    WHERE s > 100
                    ORDER BY id
                    """, "id\tval\n1\t10\n", "inconvertible value: `bad` [STRING -> INT]");
            assertReturnsWhereInnerJoinFails("""
                    SELECT o.id, lat.lk, lat.cid
                    FROM b_sc o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS lk, c.id AS cid
                        FROM (SELECT k, s FROM a_sc WHERE id = o.id) a
                        FULL JOIN (SELECT k, dval FROM d_bad WHERE id = o.id) d ON a.k = d.k
                        RIGHT JOIN c_sc c ON a.k = c.id * 10
                        WHERE o.id = 1 AND d.dval > 100
                    ) lat
                    ORDER BY o.id, lat.lk, lat.cid
                    """, """
                    id\tlk\tcid
                    1\t10\t1
                    """, "inconvertible value: `bad` [STRING -> INT]");
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT a.id, a.sym
                        FROM a_sc a
                        INNER JOIN d_bad d ON a.sym = d.dval
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.sym = '200'
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns(expectedHit);
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT u.id
                        FROM (SELECT id FROM a_sc UNION ALL SELECT id FROM c_int) u
                        INNER JOIN c_int c ON u.id = c.id
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.id = 1
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t10
                            """);
            assertQuery("""
                    SELECT sub.id, b.val
                    FROM (
                        SELECT c.id
                        FROM c_int c
                        INNER JOIN (SELECT id FROM a_sc UNION ALL SELECT id FROM c_int) u ON c.id = u.id
                    ) sub
                    RIGHT JOIN b_sc b ON sub.id = b.id
                    WHERE sub.id = 1
                    ORDER BY sub.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t10
                            """);

            final StringBuilder wideJoinSql = new StringBuilder("SELECT a0.id, b.val FROM a_sc a0");
            for (int t = 1; t <= 16; t++) {
                wideJoinSql.append(" INNER JOIN c_int c").append(t).append(" ON a0.id = c").append(t).append(".id");
            }
            wideJoinSql.append(" RIGHT JOIN b_sc b ON a0.id = b.id WHERE a0.id = 1");
            for (int t = 1; t <= 16; t++) {
                wideJoinSql.append(" AND c").append(t).append(".id = 1");
            }
            wideJoinSql.append(" ORDER BY a0.id");
            assertQuery(wideJoinSql.toString()).noLeakCheck().returns(expectedHit);

            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                    )
                    WHERE (id = 1 OR systimestamp() < 0) AND s > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns(expectedHit);
            assertQuery("""
                    SELECT id, val
                    FROM (
                        SELECT a.id, a.s, b.val
                        FROM a_sc a
                        RIGHT JOIN b_sc b ON a.id = b.id
                    )
                    WHERE s IS NULL
                    ORDER BY id, val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            null\t90
                            3\t30
                            """);
        });
    }

    @Test
    public void testGuardedCopyBindsLinearlyInItsConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder ddl = new StringBuilder("CREATE TABLE t (k INT");
            for (int i = 1; i <= 32; i++) {
                ddl.append(", v").append(i).append(" INT");
            }
            execute(ddl.append(')').toString());
            bindVariableService.clear();
            for (int i = 1; i <= 32; i++) {
                bindVariableService.setInt(i - 1, i);
            }
            final String[] froms = {
                    "t a %s JOIN t b ON a.k = b.k",
                    "t a %1$s JOIN t b ON a.k = b.k %1$s JOIN t c ON b.k = c.k",
                    "(SELECT * FROM t) a %s JOIN t b ON a.k = b.k",
            };
            // the filter over the join, its copy into the input, the guard, the guard's evaluation and the filtered
            // read each bind at most what the INNER spelling binds; the chain also copies the filter after the step
            // that NULL-extends the input before the last step, and places it
            final int[] innerShares = {5, 7, 5};
            final int[] widths = {1, 2, 4, 8, 16, 32};
            // Legacy SqlCompilerImpl.getBoundFunctionCount() tracks legacy FunctionParser bindings only.
            if (!isBatchEngine()) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    for (int f = 0; f < froms.length; f++) {
                        final String from = froms[f];
                        final int[] outer = new int[widths.length];
                        final int[] inner = new int[widths.length];
                        for (int i = 0; i < widths.length; i++) {
                            outer[i] = boundFunctionCount(compiler, guardWidthSql(from.formatted("RIGHT"), widths[i]));
                            inner[i] = boundFunctionCount(compiler, guardWidthSql(from.formatted("INNER"), widths[i]));
                        }
                        final String counts = from + " RIGHT " + Arrays.toString(outer) + " INNER " + Arrays.toString(inner);
                        for (int i = 3; i < widths.length; i++) {
                            Assert.assertEquals(counts, 2 * (outer[i - 1] - outer[i - 2]), outer[i] - outer[i - 1]);
                        }
                        for (int i = 0; i < widths.length; i++) {
                            Assert.assertTrue(counts, outer[i] <= innerShares[f] * (inner[i] + 1));
                        }
                    }
                }
            }

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 2);
            assertQuery(guardWidthSql(froms[0].formatted("RIGHT"), 2))
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Projection               |       |       1 |
                            |* 1 | └─Filter                 |       |       1 |
                            |* 2 |   └─Hash Right Join      |       |       1 |
                            |* 3 |     ├─Conditional Filter |       |       1 |
                            |* 4 |     │ ├─Table Scan       | t     |       1 |
                            |  5 |     │ └─Table Scan       | t     |       1 |
                            |  6 |     └─Hash Build         |       |       1 |
                            |  7 |       └─Table Scan       | t     |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [a.k]
                              1 - filter: a.v1 = $1 AND a.v2 = $2
                              2 - condition: a.k = b.k
                              3 - guard: null = $1 AND null = $2
                              4 - filter: v1 = $1 AND v2 = $2
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: (a.v1=$0::int and a.v2=$1::int)
                                    Hash Right Outer Join Light
                                      condition: b.k=a.k
                                        Conditional Filter guard: (null=$0::int and null=$1::int)
                                            %s workers: 1
                                              filter: (v1=$0::int and v2=$1::int)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                            """.formatted(EXPECTED_ASYNC_FILTER));

            bindVariableService.clear();
            for (int i = 1; i <= 32; i++) {
                bindVariableService.setInt(i - 1, i);
            }
            final String widePlan = explainPlan(guardWidthSql(froms[0].formatted("RIGHT"), 32));
            Assert.assertEquals(widePlan, 1, countOccurrences(widePlan, "Conditional Filter"));
            // Batch uses guarded_filter(...) and 1-based bind variables ($1..$32) without ::int casts.
            Assert.assertEquals(widePlan, 0, countOccurrences(widePlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            for (int i = 1; i <= 32; i++) {
                if (isBatchEngine()) {
                    // Use a delimiter after $i so $1 does not match $10..$19.
                    final String suffix = i < 32 ? " AND" : "\n";
                    Assert.assertEquals(widePlan, 1, countOccurrences(widePlan, "null = $" + i + suffix));
                    Assert.assertEquals(widePlan, 2, countOccurrences(widePlan, "v" + i + " = $" + i + suffix));
                } else {
                    Assert.assertEquals(widePlan, 1, countOccurrences(widePlan, "null=$" + (i - 1) + "::int"));
                    Assert.assertEquals(widePlan, 2, countOccurrences(widePlan, "v" + i + "=$" + (i - 1) + "::int"));
                }
            }
        });
    }

    @Test
    public void testGuardedConjunctSplitBindsLinearlyInItsConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder t = new StringBuilder("CREATE TABLE t (k INT");
            final StringBuilder u = new StringBuilder("CREATE TABLE u (k INT");
            for (int i = 1; i <= 64; i++) {
                t.append(", v").append(i).append(" INT");
                u.append(", w").append(i).append(" INT");
            }
            execute(t.append(')').toString());
            execute(u.append(')').toString());
            execute("CREATE TABLE b (k INT)");
            bindVariableService.clear();
            for (int i = 0; i < 128; i++) {
                bindVariableService.setInt(i, i + 1);
            }
            // the guarded copy of the filter over 2 * width conjuncts splits where they go: into the inputs of the
            // inner join, below the grouping keys of the aggregate, and below the plain columns of the projection;
            // finding where each conjunct goes binds no node, and each pair of conjuncts binds the same nodes
            final int slope = 22;
            final int[] offsets = {3, 3, 2};
            final int origJit = sqlExecutionContext.getJitMode();
            // Legacy SqlCompilerImpl.getBoundFunctionCount() tracks legacy FunctionParser bindings only.
            if (!isBatchEngine()) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (int shape = 0; shape < offsets.length; shape++) {
                            for (int width : new int[]{16, 32, 64}) {
                                final String sql = guardSplitSql(shape, width);
                                Assert.assertEquals(sql, slope * width + offsets[shape], boundFunctionCount(compiler, sql));
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setJitMode(origJit);
                }
            }

            final String joinPlan = planFrom(guardSplitSql(0, 2), "Hash Join Light");
            final String aggregatePlan = planFrom(guardSplitSql(1, 2), "Hash Right Outer Join");
            final String projectionPlan = planFrom(guardSplitSql(2, 2), "Hash Right Outer Join");
            if (isBatchEngine()) {
                // Batch prints Conditional Filter with 1-based bind variables and guarded_filter(...) for inline guards.
                Assert.assertTrue(joinPlan, joinPlan.contains("filter: v1 = $1 AND v2 = $3"));
                Assert.assertTrue(joinPlan, joinPlan.contains("filter: w1 = $2 AND w2 = $4"));
                Assert.assertEquals(joinPlan, 2, countOccurrences(joinPlan, "guard: null = $1 AND null = $2 AND null = $3 AND null = $4"));
                Assert.assertTrue(aggregatePlan, aggregatePlan.contains("guarded_filter(null = $1 AND null = $2 AND null = $3 AND null = $4, m1 = $2 AND m2 = $4)"));
                Assert.assertTrue(aggregatePlan, aggregatePlan.contains("guarded_filter(null = $1 AND null = $2 AND null = $3 AND null = $4, v1 = $1 AND v2 = $3)"));
                // Batch substitutes projection expressions and pushes all conjuncts into a single Conditional Filter on t.
                Assert.assertTrue(projectionPlan, projectionPlan.contains("Conditional Filter"));
                Assert.assertTrue(projectionPlan, projectionPlan.contains("guard: null = $1 AND null = $2 AND null = $3 AND null = $4"));
                Assert.assertTrue(projectionPlan, projectionPlan.contains("filter: v1 = $1 AND v1 + 1 = $2 AND v2 = $3 AND v2 + 1 = $4"));
            } else {
                final String guard = " unless (null=$0::int and null=$1::int and null=$2::int and null=$3::int))";
                Assert.assertTrue(joinPlan, joinPlan.contains("filter: (v1=$0::int and v2=$2::int)"));
                Assert.assertTrue(joinPlan, joinPlan.contains("filter: (w1=$1::int and w2=$3::int)"));
                Assert.assertEquals(joinPlan, 2, countOccurrences(joinPlan, "Conditional Filter guard: (null=$0::int and null=$1::int and null=$2::int and null=$3::int)"));
                Assert.assertTrue(aggregatePlan, aggregatePlan.contains("Filter filter: ((m1=$1::int and m2=$3::int)" + guard));
                Assert.assertTrue(aggregatePlan, aggregatePlan.contains("filter: ((v1=$0::int and v2=$2::int)" + guard));
                Assert.assertTrue(projectionPlan, projectionPlan.contains("Filter filter: ((p1=$1::int and p2=$3::int)" + guard));
                Assert.assertTrue(projectionPlan, projectionPlan.contains("filter: ((v1=$0::int and v2=$2::int)" + guard));
            }
        });
    }

    @Test
    public void testGuardedConjunctsHoistAndSubstituteApart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v1 INT)");
            execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, NULL), (4, 1)");
            execute("CREATE TABLE u (k INT, w1 INT)");
            execute("INSERT INTO u VALUES (1, 1), (2, 2), (3, NULL), (5, 1)");
            execute("CREATE TABLE c (k INT, z1 INT)");
            execute("INSERT INTO c VALUES (1, 1), (2, 0), (3, NULL), (4, 1)");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO b VALUES (1), (2), (3), (4), (5), (6)");
            // now() makes the guard a value of the execution that reads no bind variable, so the inner join places the
            // conjuncts under it: the one over the key of t moves into u in its substitute, the others go to the steps
            // that join the last input they read
            final String sql = "SELECT b.k bk, a.tk ak FROM (SELECT t.k tk, t.v1, u.w1, c.z1 FROM t JOIN u ON t.k = u.k JOIN c ON u.k = c.k) a"
                    + " RIGHT JOIN b ON a.tk = b.k WHERE (a.v1 + a.z1 = 2 OR now() = 0::timestamp)"
                    + " AND (a.v1 + a.w1 = 2 OR now() = 0::timestamp) AND (a.tk + a.w1 = 2 OR now() = 0::timestamp) ORDER BY bk, ak";
            final String plan = explainPlan(sql);
            if (isBatchEngine()) {
                // Batch places guarded_filter(...) over each join step and a Conditional Filter on the base scan.
                final String batchEpoch = "now() = 0::TIMESTAMP";
                final String batchGuard = batchEpoch + " AND " + batchEpoch + " AND " + batchEpoch;
                final int stepC = plan.indexOf("condition: u.k = c.k");
                final int stepU = plan.indexOf("condition: t.k = u.k");
                Assert.assertTrue(plan, stepC >= 0 && stepU > stepC);
                final String overC = "guarded_filter(" + batchGuard + ", t.v1 + c.z1 = 2 OR " + batchEpoch + ")";
                final String overU = "guarded_filter(" + batchGuard + ", t.v1 + u.w1 = 2 OR " + batchEpoch + ")";
                Assert.assertTrue(plan, plan.indexOf(overC) >= 0 && plan.indexOf(overC) < stepC);
                Assert.assertTrue(plan, plan.indexOf(overU) > stepC && plan.indexOf(overU) < stepU);
                Assert.assertEquals(plan, 1, countOccurrences(plan, "guard: " + batchGuard));
                Assert.assertTrue(plan, plan.substring(stepU).contains("filter: k + w1 = 2 OR " + batchEpoch));
                Assert.assertEquals(plan, 3, countOccurrences(plan, "guarded_filter(") + countOccurrences(plan, "Conditional Filter"));
            } else {
                final String epoch = "1970-01-01T00:00:00.000000Z=now()";
                final String guard = "(" + epoch + " and " + epoch + " and " + epoch + ")";
                final int stepC = plan.indexOf("condition: c.k=u.k");
                final int stepU = plan.indexOf("condition: u.k=t.k");
                Assert.assertTrue(plan, stepC >= 0 && stepU > stepC);
                final String overC = "Filter filter: ((t.v1+c.z1=2 or " + epoch + ") unless " + guard + ")";
                final String overU = "Filter filter: ((t.v1+u.w1=2 or " + epoch + ") unless " + guard + ")";
                Assert.assertTrue(plan, plan.indexOf(overC) >= 0 && plan.indexOf(overC) < stepC);
                Assert.assertTrue(plan, plan.indexOf(overU) > stepC && plan.indexOf(overU) < stepU);
                Assert.assertEquals(plan, 1, countOccurrences(plan, "Conditional Filter guard: " + guard));
                Assert.assertTrue(plan, plan.substring(stepU).contains("filter: (k+w1=2 or " + epoch + ")"));
                Assert.assertEquals(plan, 3, countOccurrences(plan, " unless ") + countOccurrences(plan, "Conditional Filter"));
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            bk\tak
                            1\t1
                            """);
            assertMatchesReference(sql, "SELECT bk, ak FROM (SELECT b.k bk, a.tk ak, a.tk, a.v1, a.w1, a.z1 FROM"
                    + " (SELECT t.k tk, t.v1, u.w1, c.z1 FROM t JOIN u ON t.k = u.k JOIN c ON u.k = c.k) a RIGHT JOIN b ON a.tk = b.k"
                    + " LIMIT 1_000_000_000) a WHERE (a.v1 + a.z1 = 2 OR now() = 0::timestamp)"
                    + " AND (a.v1 + a.w1 = 2 OR now() = 0::timestamp) AND (a.tk + a.w1 = 2 OR now() = 0::timestamp) ORDER BY bk, ak");
        });
    }

    @Test
    public void testGuardedConjunctsMoveApartWhereTheirReadsDo() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v1 INT, v2 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, 1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 2, 20, '2024-01-02T00:00:00.000000Z'),
                    (3, NULL, NULL, '2024-01-03T00:00:00.000000Z'),
                    (4, 1, 10, '2024-01-04T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE u (k INT, w1 INT, w2 INT)");
            execute("INSERT INTO u VALUES (1, 1, 10), (2, 2, 20), (3, NULL, NULL), (5, 1, 10)");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO b VALUES (1), (2), (3), (4), (5), (6)");
            final BindVariableTestSetter[] intBinds = {
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 10);
                        s.setInt(2, 1);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, Numbers.INT_NULL);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, 3);
                    },
                    s -> {
                        s.setInt(0, 2);
                        s.setInt(1, 1);
                        s.setInt(2, 2);
                    },
            };

            // the projection lets the conjuncts over k and v1 through, not the one over the shifted timestamp
            final String offsetSql = "SELECT b.k bk, a.k ak FROM (SELECT k, v1, dateadd('h', 1, ts) AS ts1 FROM t) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.v1 = $1 AND a.ts1 = $4 AND a.k = $3 ORDER BY bk, ak";
            final String offsetRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.k, a.v1, a.ts1 FROM"
                    + " (SELECT k, v1, dateadd('h', 1, ts) AS ts1 FROM t) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.v1 = $1 AND a.ts1 = $4 AND a.k = $3 ORDER BY bk, ak";
            final BindVariableTestSetter[] offsetBinds = {
                    s -> {
                        intBinds[0].assignBindVariables(s);
                        s.setTimestamp(3, 1_704_070_800_000_000L);
                    },
                    s -> {
                        intBinds[1].assignBindVariables(s);
                        s.setTimestamp(3, Numbers.LONG_NULL);
                    },
                    s -> {
                        intBinds[2].assignBindVariables(s);
                        s.setTimestamp(3, Numbers.LONG_NULL);
                    },
            };
            offsetBinds[0].assignBindVariables(bindVariableService);
            final String offsetPlan = explainPlan(offsetSql);
            if (isBatchEngine()) {
                // Batch substitutes ts1 = dateadd('h', 1, ts) and pushes all conjuncts into Conditional Filter + Interval Scan.
                final int rj = offsetPlan.indexOf("Hash Right Join");
                final int proj = offsetPlan.indexOf("Projection", rj);
                Assert.assertTrue(offsetPlan, proj > rj);
                final String offsetBelow = offsetPlan.substring(proj);
                Assert.assertTrue(offsetPlan, offsetBelow.contains("Conditional Filter"));
                Assert.assertTrue(offsetPlan, offsetBelow.contains("Interval Scan table: t"));
                Assert.assertTrue(offsetPlan, offsetBelow.contains("v1 = $1 AND dateadd('h', 1, ts) = $4 AND k = $3"));
            } else {
                final String offsetAbove = offsetPlan.substring(offsetPlan.indexOf("Hash Right Outer Join"), offsetPlan.indexOf("VirtualRecord"));
                Assert.assertTrue(offsetPlan, offsetAbove.contains("ts1") && offsetAbove.contains(" unless "));
                Assert.assertFalse(offsetPlan, offsetAbove.contains("v1="));
                Assert.assertTrue(offsetPlan, planFrom(offsetSql, "VirtualRecord").contains("((v1=$0::int and k=$2::int) unless "));
                Assert.assertEquals(offsetPlan, 2, countOccurrences(offsetPlan, " unless "));
            }
            assertMatchesReferenceForBinds(offsetSql, offsetRef, offsetBinds);

            // the cast keeps the timestamp in the scope of the projection, which lets the other conjuncts through
            final String castSql = "SELECT b.k bk, a.k ak FROM (SELECT k, v1, ts::timestamp AS tn FROM t) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.v1 = $1 AND a.tn >= $4 AND a.k = $3 ORDER BY bk, ak";
            final String castRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.k, a.v1, a.tn FROM"
                    + " (SELECT k, v1, ts::timestamp AS tn FROM t) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.v1 = $1 AND a.tn >= $4 AND a.k = $3 ORDER BY bk, ak";
            offsetBinds[0].assignBindVariables(bindVariableService);
            final String castPlan = explainPlan(castSql);
            if (isBatchEngine()) {
                // Batch substitutes ts::TIMESTAMP AS tn and pushes all conjuncts into Conditional Filter + Interval Scan.
                final int rj = castPlan.indexOf("Hash Right Join");
                final int proj = castPlan.indexOf("Projection", rj);
                Assert.assertTrue(castPlan, proj > rj);
                final String castBelow = castPlan.substring(proj);
                Assert.assertTrue(castPlan, castBelow.contains("Conditional Filter"));
                Assert.assertTrue(castPlan, castBelow.contains("Interval Scan table: t"));
                Assert.assertTrue(castPlan, castBelow.contains("v1 = $1"));
                Assert.assertTrue(castPlan, castBelow.contains("k = $3"));
            } else {
                final String castAbove = castPlan.substring(castPlan.indexOf("Hash Right Outer Join"), castPlan.indexOf("VirtualRecord"));
                Assert.assertTrue(castPlan, castAbove.contains("(tn>=$3::timestamp unless "));
                Assert.assertFalse(castPlan, castAbove.contains("v1="));
                Assert.assertTrue(castPlan, planFrom(castSql, "VirtualRecord").contains("((v1=$0::int and k=$2::int) unless "));
                Assert.assertEquals(castPlan, 2, countOccurrences(castPlan, " unless "));
            }
            assertMatchesReferenceForBinds(castSql, castRef, offsetBinds);

            // a keyed fill lets the conjuncts over its key through to the aggregate
            final String fillSql = "SELECT b.k bk, a.k ak FROM (SELECT ts, k, sum(v1) s FROM t SAMPLE BY 1d FILL(NULL)) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.k = $1 AND a.s = $2 AND a.k <> $3 ORDER BY bk, ak";
            final String fillRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.k, a.s FROM"
                    + " (SELECT ts, k, sum(v1) s FROM t SAMPLE BY 1d FILL(NULL)) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.k = $1 AND a.s = $2 AND a.k <> $3 ORDER BY bk, ak";
            final BindVariableTestSetter[] fillBinds = {
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 1);
                        s.setInt(2, 5);
                    },
                    intBinds[1],
                    s -> {
                        s.setInt(0, 2);
                        s.setInt(1, 2);
                        s.setInt(2, 1);
                    },
            };
            fillBinds[0].assignBindVariables(bindVariableService);
            final String fillPlan = explainPlan(fillSql);
            if (isBatchEngine()) {
                // Batch does not push filters below an unbounded SAMPLE BY ... FILL(NULL) because
                // dropping keys would shrink the data-derived fill span (questdb#8973).
                final int rj = fillPlan.indexOf("Hash Right Join");
                final int fillOp = fillPlan.indexOf("Fill", rj) >= 0 ? fillPlan.indexOf("Fill", rj) : fillPlan.indexOf("Sample By", rj);
                Assert.assertTrue(fillPlan, fillOp > rj);
                final String fillAbove = fillPlan.substring(rj, fillOp);
                Assert.assertTrue(fillPlan, fillAbove.contains("s = $2") && fillAbove.contains("guarded_filter("));
                Assert.assertTrue(fillPlan, fillAbove.contains("k = $1"));
            } else {
                final String fillAbove = fillPlan.substring(fillPlan.indexOf("Hash Right Outer Join"), fillPlan.indexOf("Sample By Fill"));
                Assert.assertTrue(fillPlan, fillAbove.contains("(s=$1::int unless "));
                Assert.assertFalse(fillPlan, fillAbove.contains("k=$0"));
                Assert.assertTrue(fillPlan, planFrom(fillSql, "Sample By Fill").contains("((k=$0::int and k!=$2::int) unless "));
                Assert.assertEquals(fillPlan, 2, countOccurrences(fillPlan, " unless "));
            }
            assertQuery(fillSql)
                    .noLeakCheck()
                    .returns("""
                            bk\tak
                            1\t1
                            """);
            assertMatchesReferenceForBinds(fillSql, fillRef, fillBinds);

            // grouping keys let the conjuncts over them through the aggregate
            final String aggregateSql = "SELECT b.k bk, a.k ak FROM (SELECT k, v1, count() c FROM t GROUP BY k, v1) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.v1 = $1 AND a.c = $2 AND a.k = $3 ORDER BY bk, ak";
            final String aggregateRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.k, a.v1, a.c FROM"
                    + " (SELECT k, v1, count() c FROM t GROUP BY k, v1) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.v1 = $1 AND a.c = $2 AND a.k = $3 ORDER BY bk, ak";
            intBinds[0].assignBindVariables(bindVariableService);
            final String aggregatePlan = explainPlan(aggregateSql);
            if (isBatchEngine()) {
                final int rj = aggregatePlan.indexOf("Hash Right Join");
                final int gb = aggregatePlan.indexOf("Group By", rj);
                final String aggregateAbove = aggregatePlan.substring(rj, gb);
                Assert.assertTrue(aggregatePlan, aggregateAbove.contains("c = $2") && aggregateAbove.contains("guarded_filter("));
                Assert.assertTrue(aggregatePlan, aggregatePlan.substring(gb).contains("v1 = $1 AND k = $3"));
                Assert.assertEquals(aggregatePlan, 2, countOccurrences(aggregatePlan, "guarded_filter("));
            } else {
                final String aggregateAbove = aggregatePlan.substring(aggregatePlan.indexOf("Hash Right Outer Join"), aggregatePlan.indexOf("Group By"));
                Assert.assertTrue(aggregatePlan, aggregateAbove.contains("(c=$1::int unless "));
                Assert.assertTrue(aggregatePlan, planFrom(aggregateSql, "Group By").contains("((v1=$0::int and k=$2::int) unless "));
                Assert.assertEquals(aggregatePlan, 2, countOccurrences(aggregatePlan, " unless "));
            }
            assertMatchesReferenceForBinds(aggregateSql, aggregateRef, intBinds);

            // the conjuncts over the partition key go below the window, the others stay over what it computes
            final String windowSql = "SELECT b.k bk, a.k ak FROM (SELECT k, v1, row_number() OVER (PARTITION BY k) rn FROM t) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.v1 = $1 AND a.rn = $2 AND a.k = $3 ORDER BY bk, ak";
            final String windowRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.k, a.v1, a.rn FROM"
                    + " (SELECT k, v1, row_number() OVER (PARTITION BY k) rn FROM t) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.v1 = $1 AND a.rn = $2 AND a.k = $3 ORDER BY bk, ak";
            intBinds[0].assignBindVariables(bindVariableService);
            final String windowPlan = explainPlan(windowSql);
            if (isBatchEngine()) {
                final int rj = windowPlan.indexOf("Hash Right Join");
                final int win = windowPlan.indexOf("Window", rj);
                final String windowAbove = windowPlan.substring(rj, win);
                Assert.assertTrue(windowPlan, windowAbove.contains("v1 = $1 AND rn = $2") && windowAbove.contains("guarded_filter("));
                Assert.assertTrue(windowPlan, windowPlan.substring(win).contains("k = $3"));
                Assert.assertEquals(windowPlan, 2, countOccurrences(windowPlan, "guarded_filter("));
            } else {
                final String windowAbove = windowPlan.substring(windowPlan.indexOf("Hash Right Outer Join"), windowPlan.indexOf("Window"));
                Assert.assertTrue(windowPlan, windowAbove.contains("((v1=$0::int and rn=$1::int) unless "));
                Assert.assertTrue(windowPlan, planFrom(windowSql, "Window").contains("(k=$2::int unless "));
                Assert.assertEquals(windowPlan, 2, countOccurrences(windowPlan, " unless "));
            }
            final BindVariableTestSetter[] windowBinds = {
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 1);
                        s.setInt(2, 1);
                    },
                    intBinds[1],
                    intBinds[2],
            };
            assertMatchesReferenceForBinds(windowSql, windowRef, windowBinds);

            // each input of the inner join takes the conjuncts that read it, under a guard of its own
            final String innerSql = "SELECT b.k bk, a.k ak FROM (SELECT t.k, t.v1, t.v2, u.w1, u.w2 FROM t JOIN u ON t.k = u.k) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.v1 = $1 AND a.w1 = $3 AND a.v2 = $2 AND a.w2 = $2 ORDER BY bk, ak";
            final String innerRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.v1, a.v2, a.w1, a.w2 FROM"
                    + " (SELECT t.k, t.v1, t.v2, u.w1, u.w2 FROM t JOIN u ON t.k = u.k) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.v1 = $1 AND a.w1 = $3 AND a.v2 = $2 AND a.w2 = $2 ORDER BY bk, ak";
            intBinds[0].assignBindVariables(bindVariableService);
            final String innerPlan = explainPlan(innerSql);
            Assert.assertEquals(innerPlan, 2, countOccurrences(innerPlan, "Conditional Filter"));
            Assert.assertEquals(innerPlan, 0, countOccurrences(innerPlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            Assert.assertTrue(innerPlan, innerPlan.contains(isBatchEngine() ? "filter: v1 = $1 AND v2 = $2" : "filter: (v1=$0::int and v2=$1::int)"));
            Assert.assertTrue(innerPlan, innerPlan.contains(isBatchEngine() ? "filter: w1 = $3 AND w2 = $2" : "filter: (w1=$2::int and w2=$1::int)"));
            assertMatchesReferenceForBinds(innerSql, innerRef, intBinds);

            // the LEFT join NULL-extends u, whose conjuncts stay over it under one guard, and its input takes their copy
            // under the value of that filter on the NULL row; t takes the conjunct over it
            final String leftSql = "SELECT b.k bk, a.k ak FROM (SELECT t.k, t.v1, u.w1, u.w2 FROM t LEFT JOIN u ON t.k = u.k) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.w1 = $1 AND a.w2 = $2 AND a.v1 = $3 ORDER BY bk, ak";
            final String leftRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.v1, a.w1, a.w2 FROM"
                    + " (SELECT t.k, t.v1, u.w1, u.w2 FROM t LEFT JOIN u ON t.k = u.k) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.w1 = $1 AND a.w2 = $2 AND a.v1 = $3 ORDER BY bk, ak";
            intBinds[0].assignBindVariables(bindVariableService);
            final String leftPlan = explainPlan(leftSql);
            if (isBatchEngine()) {
                final String batchGuard = "null = $1 AND null = $2 AND null = $3";
                final int rj = leftPlan.indexOf("Hash Right Join");
                final int lj = leftPlan.indexOf("Hash Left Join", rj);
                final String leftAbove = leftPlan.substring(rj, lj);
                Assert.assertTrue(leftPlan, leftAbove.contains("guarded_filter(" + batchGuard + ", u.w1 = $1 AND u.w2 = $2)"));
                Assert.assertEquals(leftPlan, 2, countOccurrences(leftPlan, "Conditional Filter"));
                Assert.assertTrue(leftPlan, leftPlan.contains("guard: " + batchGuard));
                Assert.assertTrue(leftPlan, leftPlan.contains("guard: guarded_filter(" + batchGuard + ", null = $1 AND null = $2)"));
                Assert.assertTrue(leftPlan, leftPlan.contains("filter: v1 = $3"));
            } else {
                final String guard = "(null=$0::int and null=$1::int and null=$2::int)";
                final String leftAbove = leftPlan.substring(leftPlan.indexOf("SelectedRecord", leftPlan.indexOf("Hash Right Outer Join")), leftPlan.indexOf("Hash Left Outer Join"));
                Assert.assertTrue(leftPlan, leftAbove.contains("((u.w1=$0::int and u.w2=$1::int) unless " + guard + ")"));
                Assert.assertEquals(leftPlan, 2, countOccurrences(leftPlan, "Conditional Filter"));
                Assert.assertTrue(leftPlan, leftPlan.contains("Conditional Filter guard: " + guard));
                Assert.assertTrue(leftPlan, leftPlan.contains("Conditional Filter guard: ((null=$0::int and null=$1::int) unless " + guard + ")"));
                Assert.assertEquals(leftPlan, 3, countOccurrences(leftPlan, " unless "));
                Assert.assertTrue(leftPlan, leftPlan.contains("filter: v1=$2::int"));
            }
            assertMatchesReferenceForBinds(leftSql, leftRef, intBinds);

            // the conjuncts over u alone keep their guard in the copy that u takes under the LEFT join
            final String leftOnlySql = "SELECT b.k bk, a.k ak FROM (SELECT t.k, u.w1, u.w2 FROM t LEFT JOIN u ON t.k = u.k) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.w1 = $1 AND a.w2 = $2 ORDER BY bk, ak";
            final String leftOnlyRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.w1, a.w2 FROM"
                    + " (SELECT t.k, u.w1, u.w2 FROM t LEFT JOIN u ON t.k = u.k) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.w1 = $1 AND a.w2 = $2 ORDER BY bk, ak";
            intBinds[0].assignBindVariables(bindVariableService);
            final String leftOnlyPlan = explainPlan(leftOnlySql);
            Assert.assertEquals(leftOnlyPlan, 1, countOccurrences(leftOnlyPlan, "Conditional Filter"));
            final String leftOnlyBelow = planFrom(leftOnlySql, "Hash Left Outer Join");
            Assert.assertTrue(leftOnlyPlan, leftOnlyBelow.contains(isBatchEngine() ? "guard: null = $1 AND null = $2" : "Conditional Filter guard: (null=$0::int and null=$1::int)"));
            Assert.assertTrue(leftOnlyPlan, leftOnlyBelow.contains(isBatchEngine() ? "filter: w1 = $1 AND w2 = $2" : "filter: (w1=$0::int and w2=$1::int)"));
            assertMatchesReferenceForBinds(leftOnlySql, leftOnlyRef, intBinds);

            // each branch of the set operation takes the conjuncts over the designated timestamp
            final String unionSql = "SELECT b.k bk, a.k ak FROM (SELECT k, v1, ts FROM t UNION ALL SELECT k, w1, ts FROM t2) a"
                    + " RIGHT JOIN b ON a.k = b.k WHERE a.ts = $4 AND a.v1 = $1 AND a.ts <> $5 ORDER BY bk, ak";
            execute("CREATE TABLE t2 AS (SELECT k, v1 AS w1, ts FROM t WHERE k < 3) TIMESTAMP(ts) PARTITION BY DAY");
            final String unionRef = "SELECT bk, ak FROM (SELECT b.k bk, a.k ak, a.v1, a.ts FROM"
                    + " (SELECT k, v1, ts FROM t UNION ALL SELECT k, w1, ts FROM t2) a RIGHT JOIN b ON a.k = b.k LIMIT 1_000_000_000) a"
                    + " WHERE a.ts = $4 AND a.v1 = $1 AND a.ts <> $5 ORDER BY bk, ak";
            final BindVariableTestSetter[] unionBinds = {
                    s -> {
                        s.setInt(0, 1);
                        s.setTimestamp(3, 1_704_067_200_000_000L);
                        s.setTimestamp(4, 1_704_153_600_000_000L);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setTimestamp(3, Numbers.LONG_NULL);
                        s.setTimestamp(4, 1_704_153_600_000_000L);
                    },
                    s -> {
                        s.setInt(0, 2);
                        s.setTimestamp(3, 1_704_153_600_000_000L);
                        s.setTimestamp(4, Numbers.LONG_NULL);
                    },
            };
            unionBinds[0].assignBindVariables(bindVariableService);
            final String unionPlan = explainPlan(unionSql);
            if (isBatchEngine()) {
                // Batch pushes all conjuncts (including v1/w1) into both Union All branches under guarded_filter(...).
                final int rj = unionPlan.indexOf("Hash Right Join");
                final int ua = unionPlan.indexOf("Union All", rj);
                Assert.assertTrue(unionPlan, ua > rj);
                final String unionBelow = unionPlan.substring(ua);
                Assert.assertEquals(unionPlan, 2, countOccurrences(unionBelow, "guarded_filter("));
                Assert.assertTrue(unionPlan, unionBelow.contains("ts = $4 AND v1 = $1 AND ts != $5"));
                Assert.assertTrue(unionPlan, unionBelow.contains("ts = $4 AND w1 = $1 AND ts != $5"));
            } else {
                final String unionAbove = unionPlan.substring(unionPlan.indexOf("Hash Right Outer Join"), unionPlan.indexOf("Union All"));
                Assert.assertTrue(unionPlan, unionAbove.contains("(v1=$0::int unless "));
                Assert.assertEquals(unionPlan, 1, countOccurrences(unionAbove, " unless "));
                final String unionBelow = planFrom(unionSql, "Union All");
                Assert.assertEquals(unionPlan, 2, countOccurrences(unionBelow, " unless "));
                Assert.assertEquals(unionPlan, 2, countOccurrences(unionBelow, "(($3::timestamp=ts and $4::timestamp!=ts) unless "));
            }
            assertMatchesReferenceForBinds(unionSql, unionRef, unionBinds);
        });
    }

    @Test
    public void testGuardedConjunctsPickTheReadPerBind() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g (k INT, v1 INT, v2 INT, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO g VALUES
                    (1, 1, 10, 'a', '2024-01-01T00:00:00.000000Z'),
                    (2, 2, 20, 'b', '2024-01-02T00:00:00.000000Z'),
                    (3, NULL, NULL, 'a', '2024-01-03T00:00:00.000000Z'),
                    (4, NULL, 20, 'b', '2024-01-04T00:00:00.000000Z'),
                    (5, 1, 10, 'c', '2024-01-05T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE r (k INT)");
            execute("INSERT INTO r VALUES (1), (2), (3), (4), (5), (6)");

            // NULL = NULL holds, so both binds NULL keep the NULL-extended row of r.k = 6 and read g unfiltered: a
            // filtered read would drop rows 1, 2, 4 and 5 of g and NULL-extend their r rows too
            final String valuesSql = "SELECT r.k rk, g.k gk FROM g RIGHT JOIN r ON g.k = r.k WHERE g.v1 = $1 AND g.v2 = $2 ORDER BY rk";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 10);
            assertQuery(valuesSql).noLeakCheck().withBatchPlanContaining("Conditional Filter", "guard: null = $1 AND null = $2").assertsPlanContaining("Conditional Filter guard: (null=$0::int and null=$1::int)");
            try (RecordCursorFactory factory = select(valuesSql)) {
                assertGuardedRows(factory, "rk\tgk\n1\t1\n5\t5\n", s -> {
                    s.setInt(0, 1);
                    s.setInt(1, 10);
                });
                assertGuardedRows(factory, "rk\tgk\n4\t4\n", s -> {
                    s.setInt(0, Numbers.INT_NULL);
                    s.setInt(1, 20);
                });
                assertGuardedRows(factory, "rk\tgk\n3\t3\n6\tnull\n", s -> {
                    s.setInt(0, Numbers.INT_NULL);
                    s.setInt(1, Numbers.INT_NULL);
                });
                assertGuardedRows(factory, "rk\tgk\n2\t2\n", s -> {
                    s.setInt(0, 2);
                    s.setInt(1, 20);
                });
                assertGuardedRows(factory, "rk\tgk\n", s -> {
                    s.setInt(0, 2);
                    s.setInt(1, 10);
                });
                assertGuardedRows(factory, "rk\tgk\n3\t3\n6\tnull\n", s -> {
                    s.setInt(0, Numbers.INT_NULL);
                    s.setInt(1, Numbers.INT_NULL);
                });
            }

            final String intervalSql = "SELECT r.k rk, g.k gk FROM g RIGHT JOIN r ON g.k = r.k WHERE g.ts >= $1 AND g.ts < $2 AND g.v2 = $3 ORDER BY rk";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-02");
            bindVariableService.setStr(1, "2024-01-05");
            bindVariableService.setInt(2, 20);
            // g.ts < $2 rejects the NULL of a NULL-extended row for every value, which the comparison parses as the
            // cursor opens, so the RIGHT JOIN reduces to INNER and the bounds read g by interval with no guard
            final String intervalPlan = explainPlan(intervalSql);
            Assert.assertFalse(intervalPlan, intervalPlan.contains("Conditional Filter"));
            Assert.assertTrue(intervalPlan, intervalPlan.contains(isBatchEngine() ? "Interval Scan table: g" : "Interval forward scan on: g"));
            try (RecordCursorFactory factory = select(intervalSql)) {
                assertGuardedRows(factory, "rk\tgk\n2\t2\n4\t4\n", s -> {
                    s.setStr(0, "2024-01-02");
                    s.setStr(1, "2024-01-05");
                    s.setInt(2, 20);
                });
                assertGuardedRows(factory, "rk\tgk\n1\t1\n", s -> {
                    s.setStr(0, "2024-01-01");
                    s.setStr(1, "2024-01-03");
                    s.setInt(2, 10);
                });
                assertGuardedRows(factory, "rk\tgk\n3\t3\n", s -> {
                    s.setStr(0, "2024-01-01");
                    s.setStr(1, "2024-01-06");
                    s.setInt(2, Numbers.INT_NULL);
                });
                assertGuardedRows(factory, "rk\tgk\n", s -> {
                    s.setStr(0, null);
                    s.setStr(1, "2024-01-06");
                    s.setInt(2, 20);
                });
            }

            final String symbolSql = "SELECT r.k rk, g.k gk FROM g RIGHT JOIN r ON g.k = r.k WHERE g.sym = $1 AND g.v1 = $2 ORDER BY rk";
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            bindVariableService.setInt(1, 1);
            final String symbolPlan = planFrom(symbolSql, "Conditional Filter");
            Assert.assertTrue(symbolPlan, symbolPlan.contains(isBatchEngine() ? "Index Scan" : "Index forward scan on: sym"));
            try (RecordCursorFactory factory = select(symbolSql)) {
                assertGuardedRows(factory, "rk\tgk\n1\t1\n", s -> {
                    s.setStr(0, "a");
                    s.setInt(1, 1);
                });
                assertGuardedRows(factory, "rk\tgk\n3\t3\n", s -> {
                    s.setStr(0, "a");
                    s.setInt(1, Numbers.INT_NULL);
                });
                assertGuardedRows(factory, "rk\tgk\n6\tnull\n", s -> {
                    s.setStr(0, null);
                    s.setInt(1, Numbers.INT_NULL);
                });
                assertGuardedRows(factory, "rk\tgk\n5\t5\n", s -> {
                    s.setStr(0, "c");
                    s.setInt(1, 1);
                });
                assertGuardedRows(factory, "rk\tgk\n", s -> {
                    s.setStr(0, null);
                    s.setInt(1, 1);
                });
                assertGuardedRows(factory, "rk\tgk\n", s -> {
                    s.setStr(0, "missing");
                    s.setInt(1, 1);
                });
            }
        });
    }

    @Test
    public void testScanFilterPreservesShortCircuitingForThrowingRightConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            createShortCircuitTables();

            final String expectedSingle = """
                    id\tval
                    1\t10
                    """;

            // 1. All guarded throwing predicates across RIGHT JOIN and FULL OUTER JOIN (equi and non-equi).
            final String[] guardedWheres = {
                    "a.s ~ '^[0-9]+$' AND a.s > 100",
                    "a.v ~ '^[0-9]+$' AND a.v > 100",
                    "a.sym ~ '^[0-9]+$' AND a.sym::DECIMAL(6, 2) > 100m",
                    "a.s ~ '^[0-9]+$' AND a.s = 200",
                    "a.s ~ '^[0-9]+$' AND a.s BETWEEN 100 AND 300",
                    "a.s LIKE '2%' AND a.s > 100",
                    "a.v ILIKE '2%' AND a.v > 100",
                    "a.s !~ '[a-z]' AND a.s > 100",
                    "lower(a.status) = 'filled' AND a.notional / a.qty > 100m",
                    "to_lowercase(a.status) = 'filled' AND a.notional / a.qty > 100m",
                    "upper(a.status) = 'FILLED' AND a.notional % a.qty = 0m AND a.notional > 100m",
                    "to_uppercase(a.status) = 'FILLED' AND a.notional / a.qty > 100m",
                    "trim(a.s) = '200' AND a.s > 100",
                    "ltrim(a.s) = '200' AND a.s > 100",
                    "rtrim(a.s) = '200' AND a.s > 100",
                    "substring(a.s, 1, 3) = '200' AND a.s > 100",
                    "a.s::INT IS NOT NULL AND a.s > 100",
                    "a.v::INT IS NOT NULL AND a.v > 100",
                    "md5(a.s) IS NOT NULL AND a.s ~ '^[0-9]+$' AND a.s::DECIMAL(6, 2) > 100m",
                    "lower(a.status) = 'filled' AND a.d::DECIMAL(6, 2) > 0m",
                    "lower(a.status) = 'filled' AND a.ch > 0 AND a.k = 10",
                    "lower(a.status) = 'filled' AND substring(a.s, 1, a.neg_len) = '2'",
                    "lower(a.status) = 'filled' AND geo_within_radius_latlon(a.lat, a.lon, 37.77, -122.42, 100_000)",
                    "lower(a.status) = 'filled' AND a.ts_ns > a.ts_pre AND a.k = 10",
                    "lower(a.status) = 'filled' AND a.s > a.id",
                    "lower(a.status) = 'filled' AND a.k > 0 AND a.id > (SELECT min(id) - 1 FROM b_sc) AND a.k = 10",
                    "a.ts IN '2024-01-05' AND a.s ~ '^[0-9]+$' AND a.s > 100",
            };

            for (String where : guardedWheres) {
                final String rightSql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE " + where + " ORDER BY a.id";
                assertQuery(rightSql).noLeakCheck().returns(expectedSingle);
            }

            final String[] matrixSqls = {
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100 ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a FULL OUTER JOIN b_sc b ON a.id = b.id WHERE lower(a.status) = 'filled' AND a.notional / a.qty > 100m ORDER BY a.id",
                    "SELECT a.id, b.val FROM a_sc a FULL OUTER JOIN b_sc b ON a.id < b.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100 AND b.id = 2 ORDER BY a.id",
                    "WITH w AS (SELECT a.id, a.s, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id) SELECT id, val FROM w WHERE s ~ '^[0-9]+$' AND s > 100 ORDER BY id",
                    "SELECT a.id, b.val FROM (SELECT id, s, ts FROM a_sc LATEST ON ts PARTITION BY id) a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100 ORDER BY a.id",
                    "SELECT sub.id, b.val FROM (SELECT id, k, s FROM a_sc WHERE k > 0) sub RIGHT JOIN b_sc b ON sub.id = b.id WHERE sub.s ~ '^[0-9]+$' AND sub.s > 100 ORDER BY sub.id",
                    "SELECT b.id, b.val FROM b_sc b WHERE b.id = (SELECT count(*) FROM a_sc a RIGHT JOIN b_sc b2 ON a.id = b2.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100) ORDER BY b.id",
                    "SELECT b.id, b.val FROM b_sc b WHERE b.id = 1 AND (SELECT count(*) > 0 FROM a_sc a RIGHT JOIN b_sc b2 ON a.id = b2.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100) ORDER BY b.id",
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.id = 1 AND a.sym IN (SELECT a2.sym FROM a_sc a2 RIGHT JOIN b_sc b2 ON a2.id = b2.id WHERE a2.s ~ '^[0-9]+$' AND a2.s > 100) ORDER BY a.id",
            };
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);
                        for (String sql : matrixSqls) {
                            final String expected = sql.contains("b.id = 2")
                                    ? "id\tval\n1\t20\n"
                                    : expectedSingle;
                            assertQuery(sql).noLeakCheck().returns(expected);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                sqlExecutionContext.setParallelFilterEnabled(true);
            }

            // Throwing right conjunct after a guard that matches zero rows returns empty without error.
            assertQuery("""
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^never_matches$' AND 1m / a.qty > 0m
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("id\tval\n");

            final String[][] keptCheapSiblings = {
                    {"a.k > 0", "0<k"},
                    {"a.k + 1 - 1 * 2 / 2 % 3 >= 0", "k+1-1>=0"},
                    {"-a.k < 0", "-k<0"},
                    {"NOT a.flag OR a.k = 10", "(not (flag) or k=10)"},
                    {"(a.k = 10 AND a.id = 1) OR a.id = 99", "k=10 and id=1"},
                    {"a.d > pi()", "3.141592653589793<d"},
                    {"a.k > 0 AND (a.k = 10 OR (1 + 2 = 4))", "k=10"},
                    {"a.k IN (10, 20, NULL)", "k in ["},
                    {"a.s IN ('200', '300', NULL)", "s in ["},
                    {"a.s IN ('200', '5')", "s in ["},
                    {"a.u IN ('11111111-1111-1111-1111-111111111111')", "u in ["},
                    {"a.ip IN ('10.0.0.1')", "ip in ["},
                    {"a.ch IN ('5')", "ch in ["},
                    {"a.ts2 IN ('2024-01-05T02:00:00.000000Z')", "ts2 in ["},
                    {"a.dt IN ('2024-01-05'::DATE)", "dt in ["},
                    {"a.k BETWEEN 1 AND 15", "k between 1 and 15"},
                    {"a.ts2 BETWEEN '2024-01-05T00:00:00.000000Z' AND '2024-01-05T23:59:59.000000Z'", "ts2 between"},
                    {"a.dt BETWEEN '2024-01-04'::DATE AND '2024-01-06'::DATE", "dt between"},
                    {"a.ts < now()", "Interval forward scan on: a_sc"},
                    {"a.ts2 < now()", "ts2<now()"},
                    {"a.ts_ns < now_ns()", "ts_ns<now_ns()"},
                    {"a.ts2 - a.ts >= 0L", "ts2-ts"},
                    {"a.ts2::TIMESTAMP = '2024-01-05T02:00:00.000000Z'", "2024-01-05T02:00:00.000000Z=ts2"},
                    {"a.flag = true", "flag"},
                    {"a.ch = '5'", "ch=5"},
                    {"a.dt = '2024-01-05'::DATE", "dt=1704412800000"},
                    {"a.ts2 >= '2024-01-05'::TIMESTAMP", "ts2>=2024-01-05T00:00:00.000000Z"},
                    {"a.ts2 >= dateadd('d', -1, '2024-01-06T00:00:00.000000Z')", "ts2>=2024-01-05T00:00:00.000000Z"},
                    {"a.k > abs(-5)", "5<k"},
                    {"abs(a.k) = 10", "abs(k)=10"},
                    {"floor(a.d) = 12.0", "floor(d)=12.0"},
                    {"ceil(a.d) = 13.0", "ceil(d)=13.0"},
                    {"ceiling(a.d) = 13.0", "ceil(d)=13.0"},
                    {"round(a.d) = 13.0", "round(d)=13.0"},
                    {"sqrt(a.d) > 3.0", "3.0<sqrt(d)"},
                    {"sign(a.k) = 1", "sign(k)=1"},
                    {"year(a.ts2) = 2024", "year(ts2)=2024"},
                    {"month(a.ts2) = 1", "month(ts2)=1"},
                    {"day(a.ts2) = 5", "day(ts2)=5"},
                    {"hour(a.ts2) = 2", "hour(ts2)=2"},
                    {"minute(a.ts2) = 0", "minute(ts2)=0"},
                    {"second(a.ts2) = 0", "second(ts2)=0"},
                    {"a.u = '11111111-1111-1111-1111-111111111111'", "u='11111111-1111-1111-1111-111111111111'"},
                    {"a.ip = '10.0.0.1'", "ip='10.0.0.1'"},
                    {"a.u = '11111111-1111-1111-1111-111111111111'::UUID", "u='11111111-1111-1111-1111-111111111111'"},
                    {"a.ip = '10.0.0.1'::IPv4", "ip=167772161"},
                    {"a.ip << '10.0.0.0/8'", "ip<<167772160"},
                    {"'10.0.0.0/8' >> a.ip", "ip<<167772160"},
                    {"a.l256 = 0x10", "l256=0x10"},
                    {"a.g = #u4pru", "g="},
                    {"a.notional >= a.qty", "notional>=qty"},
                    {"a.s != 'x'", "s!='x'"},
                    {"a.s <> 'y'", "s!='y'"},
                    {"a.s != '5'", "s!='5'"},
                    {"'5' != a.s", "s!='5'"},
                    {"a.k::DOUBLE = 10.0", "k::double=10.0"},
                    {"a.s = NULL OR a.k = 10", "s is null"},
                    {"NULL = a.s OR a.k = 10", "s is null"},
                    {"length(a.s) = 3", "length(s)=3"},
                    {"length_bytes(a.v) = 3", "length_bytes(v)=3"},
                    {"length(a.bin) = 4", "length(bin)=4"},
                    {"starts_with(a.s, '2')", "starts_with(s,'2')"},
            };
            for (String[] c : keptCheapSiblings) {
                final String sql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                        + " WHERE a.s ~ '^[0-9]+$' AND (" + c[0] + ") AND a.s > 100 ORDER BY a.id";
                assertQuery(sql).noLeakCheck().returns(expectedSingle);
                if (isBatchEngine()) {
                    // Batch keeps a.s > 100 above Hash Join and pushes a.s ~ '^[0-9]+$' plus the cheap sibling below it.
                    if (c[0].equals("a.ts < now()")) {
                        assertEvaluatedAboveJoin(sql, "100<a.s", "100<s", "Interval Scan table: a_sc", "s ~ ^[0-9]+$");
                    } else {
                        assertEvaluatedAboveJoin(sql, "100<a.s", "100<s", "a.s ~ '^[0-9]+$' AND ");
                    }
                } else {
                    assertEvaluatedAboveJoin(sql, "100<a.s", "100<s", "s ~ ^[0-9]+$", c[1]);
                }
            }

            final String[] prunedCheapSiblings = {
                    "a.k & 10 = 10",
                    "a.k IN (10, '20')",
                    "a.sym IN (SELECT '200')",
                    "to_date(a.s, 'yyyy') IS NULL",
                    "a.s = current_user() OR a.k = 10",
                    "a.k < a.notional",
                    "a.lg < a.notional",
                    "a.sh < a.notional",
                    "a.bt < a.notional",
                    "a.l256::STRING = '0x10'",
                    "array_sum(a.arr) = 3.0",
            };
            for (String sibling : prunedCheapSiblings) {
                final String sql = "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id"
                        + " WHERE a.s ~ '^[0-9]+$' AND (" + sibling + ") AND a.s > 100 ORDER BY a.id";
                assertQuery(sql).noLeakCheck().returns(expectedSingle);
                assertEvaluatedAboveJoin(sql, "100<a.s", "100<s", "s ~ ^[0-9]+$");
            }
            final String nullImplicitConvSql = """
                    SELECT a.id, b.val
                    FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id
                    WHERE a.s ~ '^[0-9]+$' AND (a.k = 10 OR (NULL + a.k) > 0) AND a.s > 100
                    ORDER BY a.id
                    """;
            assertQuery(nullImplicitConvSql)
                    .noLeakCheck()
                    .returns(expectedSingle);
            Assert.assertTrue(planFrom(nullImplicitConvSql, "Hash Join Light").contains(isBatchEngine() ? "k = 10" : "k=10"));
            assertQuery("""
                    SELECT DISTINCT a.id
                    FROM a_sc a
                    WHERE ((a.id > 0 AND a.k > 0) AND (a.lg > 0 AND a.sh > 0))
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n1\n2\n4\n");
            assertQuery("""
                    SELECT DISTINCT a.id
                    FROM a_sc a
                    WHERE (a.id > 0 AND (a.k > 0 AND a.lg > 0))
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n1\n2\n4\n");
            assertQuery("""
                    SELECT a.id
                    FROM a_sc a
                    WHERE (SELECT true)
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n1\n2\n3\n4\n");
            assertException(
                    "SELECT a.id FROM a_sc a WHERE a.k",
                    30,
                    "boolean expression expected"
            );
            assertException(
                    "SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.s ~ '^[0-9]+$' AND (a.k << 1 = 20)",
                    96,
                    "there is no matching operator `<<` with the argument types: INT << INT"
            );

            // Empty right table and empty left table return empty without error on guarded throwing predicates.
            execute("TRUNCATE TABLE b_sc");
            assertQuery("SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100 ORDER BY a.id")
                    .noLeakCheck()
                    .returns("id\tval\n");
            execute("TRUNCATE TABLE a_sc");
            assertQuery("SELECT a.id, b.val FROM a_sc a RIGHT JOIN b_sc b ON a.id = b.id WHERE a.s ~ '^[0-9]+$' AND a.s > 100 ORDER BY a.id")
                    .noLeakCheck()
                    .returns("id\tval\n");
        });
    }

    /**
     * Asserts that the scan evaluates the conjuncts, which no operator above repeats, in this order.
     */
    /**
     * The plan evaluates a conjunct that may fail on a column value on the rows of the join whose plan starts at
     * {@code join}, where it reads {@code above}, and no input below the join evaluates it, where it would read
     * {@code below}; the inputs evaluate the conjuncts below the join in their order, see
     * {@link #assertEvaluatedInOrder}.
     */
    private static String batchPlanMarker(String marker) {
        if (!isBatchEngine()) {
            return marker;
        }
        return switch (marker) {
            case "Hash Join Light" -> "Hash Join";
            case "Hash Left Outer Join Light", "Hash Left Outer Join" -> "Hash Left Join";
            case "Hash Right Outer Join Light", "Hash Right Outer Join" -> "Hash Right Join";
            case "Hash Full Outer Join Light", "Hash Full Outer Join" -> "Hash Full Join";
            case "Interval forward scan on: a_sc" -> "Interval Scan table: a_sc";
            case "Frame forward scan on: c_int" -> "Table Scan table: c_int";
            case "VirtualRecord" -> "Projection";
            case "Sample By Fill" -> "Sample By";
            case "Async JIT Filter", "Async Filter" -> "Table Scan";
            case "condition: c.id=a.id" -> "condition: a.id = c.id";
            default -> marker;
        };
    }

    private static String batchExprToken(String legacyExpr) {
        if (!isBatchEngine()) {
            return legacyExpr;
        }
        return switch (legacyExpr) {
            case "0<id" -> "id > 0";
            case "0<k" -> "k > 0";
            case "0<lg" -> "lg > 0";
            case "lg=100" -> "lg = 100";
            case "0.0<u.val" -> "u.val > 0.0";
            case "100<a.s" -> "a.s > 100";
            case "100<sub.s" -> "sub.s > 100";
            case "100<s" -> "s > 100";
            case "s ~ ^[0-9]+$" -> "s ~ '^[0-9]+$'";
            case "s ~ ^alpha" -> "s ~ '^alpha'";
            case "md5(s) is not null" -> "md5(a.s) IS NOT NULL";
            case "to_lowercase(status)='filled'" -> "lower(status) = 'filled'";
            case "st='filled'" -> "lower(status) = 'filled'";
            case "k+1-1>=0" -> "k + 1 - 1 >= 0";
            case "a.notional/a.qty" -> "a.notional / a.qty";
            case "notional/qty" -> "notional / qty";
            case "id!=2" -> "id != 2";
            case "k+id" -> "a.k + a.id";
            case "$0::int<a.s" -> "a.s > $1";
            case "::int<" -> "> $1";
            case "Interval forward scan" -> "Interval Scan";
            case "Frame forward scan on: a_geo" -> "Table Scan table: a_geo";
            default -> legacyExpr;
        };
    }

    private static void assertEvaluatedAbove(String sql, String join, String above, String below, String... inputConjuncts) throws SqlException {
        final String plan = explainPlan(sql);
        final String resolvedJoin = batchPlanMarker(join);
        final String resolvedAbove = batchExprToken(above);
        final String resolvedBelow = batchExprToken(below);
        final int at = plan.indexOf(resolvedJoin);
        Assert.assertTrue(sql + '\n' + plan, at >= 0);
        Assert.assertTrue(sql + '\n' + plan, plan.lastIndexOf(resolvedAbove, at) >= 0);
        final String inputs = plan.substring(at);
        Assert.assertFalse(sql + '\n' + plan, inputs.contains(resolvedBelow));
        final String[] resolvedInputs = new String[inputConjuncts.length];
        for (int i = 0; i < inputConjuncts.length; i++) {
            resolvedInputs[i] = batchExprToken(inputConjuncts[i]);
        }
        assertEvaluatedInOrder(inputs, resolvedInputs);
    }

    /**
     * See {@link #assertEvaluatedAbove}, over the topmost hash join.
     */
    private static void assertEvaluatedAboveJoin(String sql, String above, String below, String... inputConjuncts) throws SqlException {
        assertEvaluatedAbove(sql, "Hash Join Light", above, below, inputConjuncts);
    }

    private static void assertEvaluatedInOrder(String plan, String... conjuncts) {
        int from = 0;
        for (String conjunct : conjuncts) {
            int at = plan.indexOf(conjunct, from);
            if (at < 0 && isBatchEngine() && conjunct.equals("lower(status) = 'filled'")) {
                // Batch table-qualifies columns in direct scan filters (lower(a.status)).
                at = plan.indexOf("lower(a.status) = 'filled'", from);
                if (at >= 0) {
                    from = at + "lower(a.status) = 'filled'".length();
                    continue;
                }
            }
            Assert.assertTrue(conjunct + '\n' + plan, at >= 0);
            from = at + conjunct.length();
        }
    }

    private static String buildBalancedAnd(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        appendBalancedAnd(sb, prefix, lo, hi);
        return sb.toString();
    }

    private static void appendBalancedAnd(StringBuilder sb, String prefix, int lo, int hi) {
        if (lo == hi) {
            sb.append(prefix).append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedAnd(sb, prefix, lo, mid);
        sb.append(" AND ");
        appendBalancedAnd(sb, prefix, mid + 1, hi);
        sb.append(')');
    }

    private static String buildLeftDeepAnd(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        for (int i = lo; i <= hi; i++) {
            if (i > lo) {
                sb.append(" AND ");
            }
            sb.append(prefix).append(i);
        }
        return sb.toString();
    }

    private static String buildLeftDeepEqOr(String col, int count) {
        final StringBuilder sb = new StringBuilder(count * 18);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(" OR ");
            }
            sb.append(col).append(" = ").append(100_000 + i);
        }
        return sb.toString();
    }

    private static String buildLeftDeepGt(String col, int count) {
        final StringBuilder sb = new StringBuilder(count * 16);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(" AND ");
            }
            sb.append(col).append(" > ").append(500 + i);
        }
        return sb.toString();
    }

    private static String buildLeftDeepNeq(String col, int count) {
        final StringBuilder sb = new StringBuilder(count * 18);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(" AND ");
            }
            sb.append(col).append(" != ").append(100_000 + i);
        }
        return sb.toString();
    }

    private static String buildRightDeepAnd(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        for (int i = lo; i < hi; i++) {
            sb.append(prefix).append(i).append(" AND (");
        }
        sb.append(prefix).append(hi);
        for (int i = lo; i < hi; i++) {
            sb.append(')');
        }
        return sb.toString();
    }

    private static void appendBalancedOr(StringBuilder sb, int lo, int hi) {
        if (lo == hi) {
            sb.append("a.c = ").append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedOr(sb, lo, mid);
        sb.append(" OR ");
        appendBalancedOr(sb, mid + 1, hi);
        sb.append(')');
    }

    private static void assertFactoryStateSharedCount(RecordCursorFactory factory, int expectedCount, boolean isExact) throws SqlException {
        if (isBatchEngine()) {
            // Legacy [state-shared] PlanSink marker applies only to legacy worker-cloned function trees.
            return;
        }
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
            }
            planSink.of(factory, sqlExecutionContext);
            final String plan = planSink.getSink().toString();
            final int actual = countOccurrences(plan, "[state-shared]");
            if (isExact) {
                Assert.assertEquals(plan, expectedCount, actual);
            } else {
                Assert.assertTrue(plan, actual >= expectedCount);
            }
        }
    }

    private static int boundFunctionCount(SqlCompilerImpl compiler, String sql) throws SqlException {
        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            return compiler.getBoundFunctionCount();
        }
    }

    private static String guardSplitSql(int shape, int width) {
        final StringBuilder columns = new StringBuilder();
        final StringBuilder where = new StringBuilder();
        final char other = "wmp".charAt(shape);
        for (int i = 1; i <= width; i++) {
            switch (shape) {
                case 0 -> columns.append(", t.v").append(i).append(", u.w").append(i);
                case 1 -> columns.append(", v").append(i).append(", max(v").append(i).append(") m").append(i);
                default -> columns.append(", v").append(i).append(", v").append(i).append(" + 1 p").append(i);
            }
            where.append(i == 1 ? " WHERE " : " AND ").append("a.v").append(i).append(" = $").append(2 * i - 1)
                    .append(" AND a.").append(other).append(i).append(" = $").append(2 * i);
        }
        final String from = shape == 0 ? "(SELECT t.k" + columns + " FROM t JOIN u ON t.k = u.k) a" : "(SELECT k" + columns + " FROM t) a";
        return "SELECT a.k FROM " + from + " RIGHT JOIN b ON a.k = b.k" + where;
    }

    private static String guardWidthSql(String from, int width) {
        final StringBuilder sql = new StringBuilder("SELECT a.k FROM ").append(from).append(" WHERE a.v1 = $1");
        for (int i = 2; i <= width; i++) {
            sql.append(" AND a.v").append(i).append(" = $").append(i);
        }
        return sql.toString();
    }

    private static void assertReferenceHasPostJoinLimit(String refSql) throws SqlException {
        final String refPlan = explainPlan(refSql);
        // Batch prints "limit: 1000000000" and guarded_filter(...) in inline planText output.
        Assert.assertFalse("Reference query must not take Conditional Filter path: " + refSql + '\n' + refPlan,
                refPlan.contains("Conditional Filter") || (isBatchEngine() && refPlan.contains("guarded_filter(")));
        final int limitIdx = refPlan.indexOf(isBatchEngine() ? "limit: 1000000000" : "Limit value: 1000000000");
        Assert.assertTrue("Reference query must carry post-join LIMIT fence: " + refSql + '\n' + refPlan,
                limitIdx >= 0);
        final int joinIdx = refPlan.indexOf("Join", limitIdx);
        Assert.assertTrue("Reference query LIMIT must sit above the join: " + refSql + '\n' + refPlan,
                joinIdx > limitIdx);
    }

    private static void assertStateSharedCount(String sql, int expectedCount, boolean isExact) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            assertFactoryStateSharedCount(factory, expectedCount, isExact);
        }
    }

    private static ObjList<BindVarTuple> cases(BindVarTuple... cases) {
        final ObjList<BindVarTuple> list = new ObjList<>(cases.length);
        for (BindVarTuple c : cases) {
            list.add(c);
        }
        return list;
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int from = 0;
        while ((from = haystack.indexOf(needle, from)) >= 0) {
            count++;
            from += needle.length();
        }
        return count;
    }

    private static int countRowGroupsSkippedInSinglePass(String sql) throws SqlException {
        ParquetRowGroupFilter.resetRowGroupsSkipped();
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            while (cursor.hasNext()) {
            }
        }
        return ParquetRowGroupFilter.getRowGroupsSkipped();
    }

    private static void createRichTables() throws SqlException {
        execute("""
                CREATE TABLE a (
                    id INT,
                    c INT,
                    v INT,
                    s VARCHAR,
                    str STRING,
                    bin BINARY,
                    j VARCHAR,
                    lat DOUBLE,
                    lon DOUBLE,
                    sym SYMBOL,
                    idx_sym SYMBOL INDEX,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("""
                INSERT INTO a VALUES
                (1, 1, 100, 'alpha1', 'alpha1', rnd_bin(4, 4, 0), '{"k":"v1"}', 0.1, 0.1, 's1', 's1', '2024-01-05T01:00:00.000000Z'),
                (2, 2, 200, 'beta2',  'beta2',  rnd_bin(4, 4, 0), '{"k":"v2"}', 10.0, 10.0, 's2', 's2', '2024-01-05T02:00:00.000000Z'),
                (3, NULL, 300, NULL,  NULL,     NULL,             NULL,         NULL, NULL, NULL, NULL, '2024-01-05T03:00:00.000000Z'),
                (4, 1, 400, 'alpha4', 'alpha4', rnd_bin(4, 4, 0), '{"k":"v1"}', 0.2, 0.2, 's1', 's1', '2024-01-06T01:00:00.000000Z'),
                (0, 0, 50,  'zero0',  'zero0',  rnd_bin(4, 4, 0), '{"k":"v0"}', 0.0, 0.0, 's0', 's0', '2024-01-06T02:00:00.000000Z')
                """);
        execute("CREATE TABLE t1 (k INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t1 VALUES
                (1, 't1_a', '2024-01-05T01:00:00.000000Z'),
                (2, 't1_b', '2024-01-05T02:00:00.000000Z'),
                (5, 't1_c', '2024-01-06T01:00:00.000000Z')
                """);
        execute("CREATE TABLE b (k INT, v INT)");
        execute("INSERT INTO b VALUES (1, 50), (2, 150), (9, 250)");
    }

    private static void createShortCircuitTables() throws SqlException {
        execute("""
                CREATE TABLE a_sc (
                    id INT,
                    k INT,
                    bt BYTE,
                    sh SHORT,
                    lg LONG,
                    s STRING,
                    v VARCHAR,
                    sym SYMBOL,
                    idx_sym SYMBOL INDEX,
                    ch CHAR,
                    status VARCHAR,
                    notional DECIMAL(12, 2),
                    qty DECIMAL(12, 2),
                    d DOUBLE,
                    lat DOUBLE,
                    lon DOUBLE,
                    neg_len INT,
                    flag BOOLEAN,
                    ts TIMESTAMP,
                    ts2 TIMESTAMP,
                    ts_pre TIMESTAMP,
                    ts_ns TIMESTAMP_NS,
                    dt DATE,
                    u UUID,
                    ip IPv4,
                    l256 LONG256,
                    g GEOHASH(5c),
                    bin BINARY,
                    arr DOUBLE[]
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("""
                INSERT INTO a_sc VALUES
                (1, 10, 1, 12, 100L, '200', '200', '200', 's1', '5', 'FILLED', 1000.00m, 5.00m, 12.5, 37.77, -122.42, 1, true,
                 '2024-01-05T01:00:00.000000Z', '2024-01-05T02:00:00.000000Z', '2024-01-05T01:00:00.000000Z',
                 '2024-01-05T03:00:00.000000000Z', '2024-01-05', '11111111-1111-1111-1111-111111111111',
                 '10.0.0.1', 0x10, #u4pru, rnd_bin(4, 4, 0), ARRAY[1.0, 2.0]),
                (2, 20, 2, 22, 200L, 'bad', 'bad', 'bad', 's1', 'x', 'OPEN', 1000.00m, 0.00m, 1e30, 999.0, 0.0, -1, false,
                 '2024-01-05T02:00:00.000000Z', '2024-01-05T01:00:00.000000Z', '1600-01-01T00:00:00.000000Z',
                 '2024-01-05T00:00:00.000000000Z', '2024-01-04', '22222222-2222-2222-2222-222222222222',
                 '10.0.0.2', 0x20, #u4prv, rnd_bin(4, 4, 0), ARRAY[3.0, 4.0]),
                (3, NULL, 0, 0, NULL, NULL, NULL, NULL, NULL, 0::CHAR, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false,
                 '2024-01-05T03:00:00.000000Z', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                (4, 40, 4, 42, 400L, '50', '50', '50', 's2', '1', 'FILLED', 50.00m, 5.00m, -1.0, 0.0, 0.0, 1, true,
                 '2024-01-06T01:00:00.000000Z', '2024-01-06T02:00:00.000000Z', '2024-01-06T01:00:00.000000Z',
                 '2024-01-06T03:00:00.000000000Z', '2024-01-06', '44444444-4444-4444-4444-444444444444',
                 '10.0.0.4', 0x40, #u4prw, rnd_bin(4, 4, 0), ARRAY[5.0, 6.0])
                """);
        execute("CREATE TABLE b_sc (id INT, val INT)");
        execute("INSERT INTO b_sc VALUES (1, 10), (2, 20), (3, 30), (9, 90)");
        execute("CREATE TABLE c_sc (id INT)");
        execute("INSERT INTO c_sc VALUES (1), (2), (9), (NULL)");
    }

    private static String equiRightJoinRef(String where, String tail) {
        return "SELECT a.id, a.k FROM ("
                + "SELECT a.id, b.k, a.c, a.v, a.s, a.str, a.bin, a.j, a.lat, a.lon, a.sym, a.idx_sym, a.ts"
                + " FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                + ") a WHERE " + where + tail;
    }

    private static String explainPlan(String sql) throws SqlException {
        if (isBatchEngine()) {
            // Batch EXPLAIN separates the operator table from the predicate footer;
            // planText prints an inline top-down tree matching legacy EXPLAIN slicing.
            try (RecordCursorFactory factory = select(sql)) {
                return planText(factory);
            }
        }
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }

    private static String nonEquiRightJoinRef(String where) {
        return "SELECT a.id, a.k FROM ("
                + "SELECT a.id, b.k, a.c, a.v, a.s, a.idx_sym, a.ts"
                + " FROM a RIGHT JOIN b ON a.v > b.v LIMIT 1_000_000_000"
                + ") a WHERE " + where;
    }

    private static String planFrom(String sql, String marker) throws SqlException {
        return slicePlanFrom(explainPlan(sql), sql, marker);
    }

    private static String slicePlanFrom(String plan, String sql, String marker) {
        final String resolved = batchPlanMarker(marker);
        final int idx = plan.indexOf(resolved);
        Assert.assertTrue("Marker '" + resolved + "' not found in plan for: " + sql + '\n' + plan, idx >= 0);
        return plan.substring(idx);
    }

    /**
     * Asserts the rows of the join, and that its filter runs below the hash join alone.
     */
    private void assertFilterBelowJoin(String sql, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .returns(expected);
        final String plan = explainPlan(sql);
        final int joinIndex = plan.indexOf(batchPlanMarker("Hash Join Light"));
        Assert.assertTrue(plan, joinIndex >= 0);
        Assert.assertFalse(plan, plan.substring(0, joinIndex).contains("Filter"));
        Assert.assertTrue(plan, plan.substring(joinIndex).contains(isBatchEngine() ? "filter:" : "Filter"));
    }

    /**
     * The WHERE clause reduces the outer join to INNER, whose inputs each take the conjuncts that read them, so the query
     * fails on a value that an earlier conjunct drops over the join or over another input, as the INNER JOIN does.
     */
    private void assertMatchesReferenceForBinds(String sql, String refSql, BindVariableTestSetter... binds) throws Exception {
        for (BindVariableTestSetter bind : binds) {
            bindVariableService.clear();
            bind.assignBindVariables(bindVariableService);
            assertMatchesReference(sql, refSql);
        }
    }

    private void assertGuardedRows(RecordCursorFactory factory, String expected, BindVariableTestSetter bind) throws Exception {
        bindVariableService.clear();
        bind.assignBindVariables(bindVariableService);
        assertFactory(factory)
                .withContext(sqlExecutionContext)
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .returns(expected);
    }

    private void assertFailsAsInnerJoin(String sql, String message) throws Exception {
        final String innerSql = sql.replaceAll("(RIGHT|FULL OUTER|FULL) JOIN", "INNER JOIN");
        Assert.assertNotEquals(innerSql, sql);
        assertQuery(sql).noLeakCheck().failsWith(message);
        assertQuery(innerSql).noLeakCheck().failsWith(message);
    }

    private void assertMatchesReference(String sql, String refSql) throws Exception {
        Assert.assertNotEquals("Reference query must differ from query under test", sql, refSql);
        assertReferenceHasPostJoinLimit(refSql);
        // the two plans join in different orders, so rows no ORDER BY sorts compare sorted
        final StringBuilder orderBy = new StringBuilder();
        if (!sql.contains("ORDER BY")) {
            orderBy.append(" ORDER BY 1");
            try (RecordCursorFactory factory = select(sql)) {
                for (int i = 2, n = factory.getMetadata().getColumnCount(); i <= n; i++) {
                    orderBy.append(", ").append(i);
                }
            }
        }
        sink.clear();
        printSql(refSql + orderBy);
        final String expected = sink.toString();

        assertQuery(sql + orderBy)
                .noLeakCheck()
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .returns(expected);
    }

    private void assertPlanAndMatchesReference(String sql, String refSql, String marker, boolean expectPresent, String expectedSubstring) throws Exception {
        assertMatchesReference(sql, refSql);
        final String below = planFrom(sql, marker);
        final String expected = batchExprToken(expectedSubstring);
        Assert.assertEquals(sql + '\n' + below, expectPresent, below.contains(expected));
    }

    /**
     * The WHERE clause reduces the FULL join to a join that keeps every row of the sub-query whose conjunct reads the bad
     * value, and that sub-query takes o.id = 1 through its correlated key, so it never reads the row of the outer row 2.
     * The INNER JOIN spelling moves o.id = 1 into the first sub-query alone, as a transitive filter follows a key from
     * its master column to its slave column only, so it reads the bad value and fails.
     */
    private void assertReturnsWhereInnerJoinFails(String sql, String expected, String innerJoinMessage) throws Exception {
        final String innerSql = sql.replaceAll("(RIGHT|FULL OUTER|FULL) JOIN", "INNER JOIN");
        Assert.assertNotEquals(innerSql, sql);
        assertQuery(sql).noLeakCheck().expectSize().returns(expected);
        assertQuery(innerSql).noLeakCheck().failsWith(innerJoinMessage);
    }

    /**
     * The WHERE clause reduces the outer join, and a conjunct that may fail and reads the input whose rows the join drops
     * stays at the join, which evaluates it on the rows it keeps alone, so the query returns them, as the outer join
     * does. The INNER JOIN spelling, whose inputs each take the conjuncts that read them, fails on a value that an
     * earlier conjunct drops over the join or over another input.
     */
    private void assertReturnsWhereOuterJoinReduces(String sql, String expected, String innerJoinMessage) throws Exception {
        final String innerSql = sql.replaceAll("(RIGHT|FULL OUTER|FULL) JOIN", "INNER JOIN");
        Assert.assertNotEquals(innerSql, sql);
        assertQuery(sql).noLeakCheck().returns(expected);
        // The months overflow: the batch engine wraps such a date, where the calendar of legacy finds no such month. A
        // filter on a computed column reaches the scan there with the conjunct after it, which then reads the rows it keeps.
        if (innerJoinMessage.equals("out of bounds") || sql.contains("lower(status) AS st")) {
            if (!isBatchEngine()) {
                assertQuery(innerSql).noLeakCheck().failsWith(innerJoinMessage);
            } else {
                assertQuery(innerSql).noLeakCheck().withOrderQuery(sql).inferRandomAccess().sizeMayVary().returns(expected);
            }
        } else {
            assertQuery(innerSql).noLeakCheck().failsWith(innerJoinMessage);
        }
    }

    private int exprComplexity(String expr) throws SqlException {
        return exprComplexityOn("a", expr);
    }

    private int exprComplexityOn(String table, String expr) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT " + expr + " FROM " + table)) {
            RecordCursorFactory current = factory;
            while (current != null && !(current instanceof VirtualRecordCursorFactory)) {
                current = current.getBaseFactory();
            }
            Assert.assertNotNull("Expected VirtualRecordCursorFactory for: " + expr + " got " + factory.getClass().getSimpleName(), current);
            return ((VirtualRecordCursorFactory) current).getColumnComplexity(0);
        }
    }
}
