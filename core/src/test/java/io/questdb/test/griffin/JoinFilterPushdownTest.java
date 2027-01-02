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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class JoinFilterPushdownTest extends AbstractCairoTest {
    // a row of the operator table of a BATCH plan: its id, its operator and the table it scans
    private static final Pattern PLAN_ROW = Pattern.compile("(?m)^\\|[* ] *(\\d+) \\| [^\\w|]*([\\w ]*\\w) *\\| *(\\w*) *\\| *\\d+ \\|$");

    @Test
    public void testInnerKeyConstantsReachSlaveAfterPredicatePushdown() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                    + "WHERE l.k=1 ORDER BY lid,rid", """
                    lid	rid
                    1	11
                    """, 1, 1, false, false, false, 2);
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                    + "WHERE 1=l.k ORDER BY lid,rid", """
                    lid	rid
                    1	11
                    """, 1, 1, false, false, false, 2);
            assertOptimised("SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.k lk FROM lp_join_push_l l "
                            + "JOIN lp_join_push_r r ON l.k=r.k) q WHERE lk=1 ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            """,
                    1, 1, false, false, false, 2);
        });
    }

    @Test
    public void testInnerOnPartitionsConjunctsWithoutDuplicatingResidual() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r "
                            + "ON l.k=r.k AND l.id>0 AND r.id>0 AND l.v<r.v ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            """,
                    1, 1, false, true, false);
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r "
                            + "ON l.k=r.k AND l.id>0 AND r.id>0 ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            """,
                    1, 1, false, false, false);
        });
    }

    @Test
    public void testInnerWherePartitionsConjunctsAndPrunesBothSources() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                            + "WHERE l.id IN (1,2,3) AND r.id>0 AND l.v>0 AND r.k<4 AND l.v<r.v ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            """,
                    1, 1, false, true, false);
        });
    }

    @Test
    public void testLeftOnAndNullableWhereTermsKeepNullExtensionBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l LEFT JOIN lp_join_push_r r "
                            + "ON l.k=r.k AND l.id>1 AND r.v>10 ORDER BY lid,rid", """
                            lid	rid
                            1	null
                            2	null
                            3	null
                            4	null
                            """,
                    // BATCH pushes matched-side LEFT JOIN ON predicates (r.v > 10) onto the matched input.
                    0, isBatchEngine() ? 1 : 0, true, false, false);
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l LEFT JOIN lp_join_push_r r "
                            + "ON l.k=r.k WHERE l.id>1 AND r.v=null ORDER BY lid,rid", """
                            lid	rid
                            3	13
                            4	null
                            """,
                    1, 0, false, true, false);
            assertOptimised("SELECT lid,rid FROM (SELECT l.id lid,r.id rid,r.v rv FROM lp_join_push_l l "
                            + "LEFT JOIN lp_join_push_r r ON l.k=r.k) q WHERE lid>1 AND rv=null ORDER BY lid,rid", """
                            lid	rid
                            3	13
                            4	null
                            """,
                    1, 0, false, true, false);
        });
    }

    @Test
    public void testNullRejectingSymbolInFiltersNullExtendedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ns_a (s SYMBOL, x INT)");
            execute("CREATE TABLE ns_c (z INT)");
            execute("CREATE TABLE ns_d (k INT)");
            execute("INSERT INTO ns_a VALUES ('a', 1), ('b', 2), (NULL, 3)");
            execute("INSERT INTO ns_c VALUES (1)");
            execute("INSERT INTO ns_d VALUES (1), (2), (3), (4)");
            final String query = "SELECT a.s, a.x, d.k FROM ns_a a RIGHT JOIN ns_d d ON a.x = d.k WHERE %s ORDER BY 3";
            assertQuery(query.formatted("a.s IN ('a')"))
                    .withPlanContaining("filter: s in [a]")
                    .withBatchPlanContaining("filter: a.s IN ('a')", "Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join", "Hash Left Join", "Hash Full Join")
                    .returns("""
                            s\tx\tk
                            a\t1\t1
                            """);
            assertQuery(query.formatted("a.s IN ('a', NULL)"))
                    .withPlanNotContaining("filter: s in [a,null]")
                    .withBatchPlanContaining("Hash Right Join", "Filter", "2 - filter: a.s IN ('a', null)")
                    .withBatchPlanMatching("\\|  \\d+ \\| [^|]*Table Scan\\s+\\|\\s+ns_a\\s+\\|")
                    .returns("""
                            s\tx\tk
                            a\t1\t1
                            \t3\t3
                            \tnull\t4
                            """);
            assertQuery("SELECT a.s, a.x, d.k FROM ns_c c, ns_a a RIGHT JOIN ns_d d ON a.x = d.k WHERE a.x > 1 ORDER BY 3")
                    .withPlanContaining("filter: 1<x")
                    .withPlanNotContaining("1<x and 1<x")
                    .withBatchPlanContaining("filter: a.x > 1", "Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join", "a.x > 1 AND a.x > 1")
                    .returns("""
                            s\tx\tk
                            b\t2\t2
                            \t3\t3
                            """);
        });
    }

    @Test
    public void testNullRejectingUuidTextEqualityFiltersNullExtendedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nu_a (k INT, u UUID)");
            execute("CREATE TABLE nu_b (k INT)");
            execute("""
                    INSERT INTO nu_a VALUES
                        (1, '11111111-1111-1111-1111-111111111111'),
                        (2, '22222222-2222-2222-2222-222222222222'),
                        (3, NULL)
                    """);
            execute("INSERT INTO nu_b VALUES (1), (2), (3), (4)");
            assertQuery("""
                    SELECT a.k, b.k
                    FROM nu_a a RIGHT JOIN nu_b b ON a.k = b.k
                    WHERE a.u = '22222222-2222-2222-2222-222222222222'
                    ORDER BY b.k
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [k1]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.k=a.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: nu_b
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: u='22222222-2222-2222-2222-222222222222'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: nu_a
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | nu_b  |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | nu_a  |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [k1]
                              1 - columns: [a.k, b.k AS k1]
                              2 - condition: a.k = b.k
                              5 - filter: a.u = '22222222-2222-2222-2222-222222222222'
                            """)
                    .returns("""
                            k\tk1
                            2\t2
                            """);
        });
    }

    @Test
    public void testNullRejectingWhereFiltersNullExtendedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nr_a (x INT, y INT)");
            execute("CREATE TABLE nr_c (z INT)");
            execute("CREATE TABLE nr_d (k INT)");
            execute("INSERT INTO nr_a VALUES (1, 1), (2, 2), (3, 5), (4, NULL), (5, 0), (NULL, 9)");
            execute("INSERT INTO nr_c VALUES (1), (2)");
            execute("INSERT INTO nr_d VALUES (2), (3), (4), (5), (7), (NULL)");
            final String query = "SELECT a.x, c.z, d.k FROM nr_a a CROSS JOIN nr_c c %s JOIN nr_d d ON a.x = d.k WHERE %s ORDER BY 1, 2, 3";
            assertQuery(query.formatted("RIGHT", "a.x > 3"))
                    .withPlanContaining("filter: 3<x")
                    .withBatchPlanContaining("filter: a.x > 3", "Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            x\tz\tk
                            4\t1\t4
                            4\t2\t4
                            5\t1\t5
                            5\t2\t5
                            """);
            final String sum = """
                    x\tz\tk
                    2\t1\t2
                    2\t2\t2
                    3\t1\t3
                    3\t2\t3
                    5\t1\t5
                    5\t2\t5
                    """;
            assertQuery(query.formatted("RIGHT", "a.x + a.y > 3"))
                    .withPlanContaining("filter: 3<x+y")
                    .withBatchPlanContaining("filter: a.x + a.y > 3", "Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns(sum);
            assertQuery(query.formatted("FULL", "a.x + a.y > 3"))
                    .withPlanContaining("filter: 3<x+y")
                    .withBatchPlanContaining("filter: a.x + a.y > 3", "Hash Left Join")
                    .withBatchPlanNotContaining("Hash Full Join")
                    .returns(sum);
            assertQuery(query.formatted("RIGHT", "a.x = 4 OR a.y = 2"))
                    .withPlanContaining("filter: (x=4 or y=2)")
                    .withBatchPlanContaining("filter: a.x = 4 OR a.y = 2", "Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            x\tz\tk
                            2\t1\t2
                            2\t2\t2
                            4\t1\t4
                            4\t2\t4
                            """);
            assertQuery(query.formatted("RIGHT", "a.x = 4 OR a.y = NULL"))
                    .withPlanNotContaining("filter: (x=4 or y=null)")
                    .withBatchPlanContaining("Hash Right Join", "Filter", "3 - filter: a.x = 4 OR a.y IS NULL")
                    .withBatchPlanMatching("\\|  \\d+ \\| [^|]*Table Scan\\s+\\|\\s+nr_a\\s+\\|")
                    .returns("""
                            x\tz\tk
                            null\tnull\t7
                            4\t1\t4
                            4\t2\t4
                            """);
            assertQuery("SELECT d.k, a.x, c.z FROM nr_d d LEFT JOIN nr_a a ON a.x = d.k CROSS JOIN nr_c c WHERE a.x + a.y > 3 ORDER BY 1, 2, 3")
                    .withPlanContaining("filter: 3<x+y")
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("filter: a.x + a.y > 3", "Hash Join")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            k\tx\tz
                            2\t2\t1
                            2\t2\t2
                            3\t3\t1
                            3\t3\t2
                            5\t5\t1
                            5\t5\t2
                            """);
        });
    }

    @Test
    public void testReducedOuterJoinKeepsGuardsBeforeTheirCondition() throws Exception {
        // The guards keep a.s > 100 from reading 'bad', the text of a row 2, which b row 2 joins. a.s > 100 is false
        // on the rows that the join NULL-extends, so the join is an INNER JOIN. The guards filter a, and a.s > 100,
        // which may fail, filters the joined rows: the RIGHT JOIN drops the rows of a that match no row of b, and the
        // FULL JOIN as written evaluates a.s > 100 on the rows that the conjuncts written before it keep over the join.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ga (id INT, s STRING)");
            execute("INSERT INTO ga VALUES (1, '200'), (2, 'bad'), (3, NULL)");
            execute("CREATE TABLE gb (id INT, val INT)");
            execute("INSERT INTO gb VALUES (1, 10), (2, 20), (9, 90)");
            final String query = "SELECT a.id, b.id bid FROM ga a %s JOIN gb b ON a.id = b.id WHERE %s ORDER BY bid";
            final String guard = "(a.s ~ '^[0-9]+$' OR a.id = $1)";
            for (String join : new String[]{"RIGHT", "FULL"}) {
                for (int bindValue : new int[]{999, Numbers.INT_NULL}) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, bindValue);
                    assertQuery(query.formatted(join, guard + " AND a.s > 100"))
                            .noLeakCheck()
                            .withPlanContaining("Filter filter: 100<a.s\n", "filter: (s ~ ^[0-9]+$ or id=$0::int)\n")
                            .withBatchPlanContaining("2 - filter: a.s > 100\n", "filter: a.s ~ '^[0-9]+$' OR a.id = $1\n")
                            .returns("id\tbid\n1\t1\n");
                    // the conjunct of b filters b, whichever side the join preserved
                    assertQuery(query.formatted(join, guard + " AND b.val > 5 AND a.s > 100"))
                            .noLeakCheck()
                            .withPlanContaining("Filter filter: 100<a.s\n", "filter: (s ~ ^[0-9]+$ or id=$0::int)\n", "filter: 5<val\n")
                            .withPlanNotContaining("Outer Join")
                            .withBatchPlanContaining("2 - filter: a.s > 100\n", "4 - filter: a.s ~ '^[0-9]+$' OR a.id = $1\n", "6 - filter: b.val > 5\n")
                            .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                            .returns("id\tbid\n1\t1\n");
                }
                // a second guard drops row 2, which the first one keeps for $1 = 2
                bindVariableService.clear();
                bindVariableService.setInt(0, 2);
                assertQuery(query.formatted(join, guard + " AND (a.id < 2 OR a.s IS NULL) AND a.s > 100"))
                        .noLeakCheck()
                        .withPlanContaining("Filter filter: 100<a.s\n", "filter: ((s ~ ^[0-9]+$ or id=$0::int) and (id<2 or s is null))\n")
                        .withBatchPlanContaining("2 - filter: a.s > 100\n", "filter: (a.s ~ '^[0-9]+$' OR a.id = $1) AND (a.id < 2 OR a.s IS NULL)\n")
                        .returns("id\tbid\n1\t1\n");
            }
            // neither conjunct is false on the row that the join NULL-extends, so the join stays RIGHT, and the
            // second keeps b row 9 when $1 is NULL
            final String unrejected = query.formatted("RIGHT", guard + " AND (a.s IS NULL OR a.id > 0)");
            bindVariableService.clear();
            bindVariableService.setInt(0, 999);
            assertQuery(unrejected)
                    .noLeakCheck()
                    .withPlanContaining("Hash Right Outer Join Light\n")
                    .withPlanNotContaining("filter: ((s ~")
                    .withBatchPlanContaining("Hash Right Join", "2 - filter: (a.s ~ '^[0-9]+$' OR a.id = $1) AND (a.s IS NULL OR a.id > 0)\n")
                    .withBatchPlanMatching("\\|  \\d+ \\| [^|]*Table Scan\\s+\\|\\s+ga\\s+\\|")
                    .returns("id\tbid\n1\t1\n");
            bindVariableService.setInt(0, Numbers.INT_NULL);
            assertQuery(unrejected)
                    .noLeakCheck()
                    .withPlanContaining("Hash Right Outer Join Light\n")
                    .withPlanNotContaining("filter: ((s ~")
                    .withBatchPlanContaining("Hash Right Join", "2 - filter: (a.s ~ '^[0-9]+$' OR a.id = $1) AND (a.s IS NULL OR a.id > 0)\n")
                    .withBatchPlanMatching("\\|  \\d+ \\| [^|]*Table Scan\\s+\\|\\s+ga\\s+\\|")
                    .returns("id\tbid\n1\t1\nnull\t9\n");
        });
    }

    @Test
    public void testReducedOuterJoinEvaluatesFailingConjunctOnRealRowsOnly() throws Exception {
        // Reading CHAR NULL, '\0', as a number fails. ca.id > 1 is false on the rows that the RIGHT JOIN NULL-extends,
        // so the join is an INNER JOIN, which forms no such row: the conjunct reads the joined rows alone, and cb row
        // 3, which matches none, fails nothing. ca.ch < 9 may fail on a row of ca that the RIGHT JOIN drops, so it
        // filters the joined rows, and ca.id > 1 filters ca.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ca (id INT, ch CHAR)");
            execute("INSERT INTO ca VALUES (1, '1'), (2, '5')");
            execute("CREATE TABLE cb (id INT)");
            execute("INSERT INTO cb VALUES (1), (2), (3)");
            final String query = "SELECT ca.id, cb.id bid FROM ca RIGHT JOIN cb ON ca.id = cb.id WHERE %s ORDER BY bid";
            assertQuery(query.formatted("ca.ch < 9 AND ca.id > 1"))
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: ca.ch<9\n", "filter: 1<id\n")
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("2 - filter: ca.ch < 9\n", "4 - filter: ca.id > 1\n", "6 - filter: cb.id > 1\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("id\tbid\n2\t2\n");
            assertQuery(query.formatted("ca.id > 1 AND ca.ch < 9"))
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: ca.ch<9\n", "filter: 1<id\n")
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("2 - filter: ca.ch < 9\n", "4 - filter: ca.id > 1\n", "6 - filter: cb.id > 1\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("id\tbid\n2\t2\n");
            // nothing rejects the NULL-extended row of cb row 3, so the conjunct reads its NULL
            assertQuery(query.formatted("ca.ch < 9"))
                    .noLeakCheck()
                    .failsWith("[CHAR -> ");
        });
    }

    @Test
    public void testReducedOuterJoinEvaluatesFailingMixedConjunctOnRealRowsOnly() throws Exception {
        // ma.ch < mb.n fails on CHAR NULL, '\0', which it reads as a number. ma.v > 10 is false on the rows that the
        // RIGHT JOIN NULL-extends, so the join is an INNER JOIN and forms no such row, in whichever order the WHERE
        // clause names the conjuncts.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ma (id INT, ch CHAR, v INT)");
            execute("INSERT INTO ma VALUES (1, '1', 5), (2, '5', 20)");
            execute("CREATE TABLE mb (id INT, n INT)");
            execute("INSERT INTO mb VALUES (1, 5), (2, 9)");
            final String query = "SELECT ma.id, mb.id bid FROM ma RIGHT JOIN mb ON ma.id = mb.id WHERE %s ORDER BY bid";
            for (int i = 0; i < 2; i++) {
                for (String where : new String[]{"ma.ch < mb.n AND ma.v > 10", "ma.v > 10 AND ma.ch < mb.n"}) {
                    assertQuery(query.formatted(where))
                            .noLeakCheck()
                            .withPlanContaining("filter: 10<v\n")
                            .withPlanNotContaining("Outer Join")
                            .withBatchPlanContaining("2 - filter: ma.ch < mb.n\n", "6 - filter: ma.v > 10\n")
                            .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                            .returns("id\tbid\n2\t2\n");
                }
                // mb row 3 matches no row of ma
                execute("INSERT INTO mb VALUES (3, 1)");
            }
            assertQuery(query.formatted("ma.ch < mb.n"))
                    .noLeakCheck()
                    .failsWith("[CHAR -> ");
        });
    }

    @Test
    public void testNullUuidTextMembershipKeepsNullExtendedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nu_a (k INT, u UUID)");
            execute("CREATE TABLE nu_b (k INT)");
            execute("""
                    INSERT INTO nu_a VALUES
                        (1, '11111111-1111-1111-1111-111111111111'),
                        (2, '22222222-2222-2222-2222-222222222222'),
                        (3, NULL)
                    """);
            execute("INSERT INTO nu_b VALUES (1), (2), (3), (4)");
            assertQuery("""
                    SELECT a.k, b.k
                    FROM nu_a a RIGHT JOIN nu_b b ON a.k = b.k
                    WHERE a.u IN ('80000000-0000-0000-8000-000000000000', '22222222-2222-2222-2222-222222222222')
                    ORDER BY b.k
                    """)
                    .returns("""
                            k\tk1
                            2\t2
                            3\t3
                            null\t4
                            """);
        });
    }

    @Test
    public void testOrRemainsIndivisibleAndConstantsKeepTheirBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                            + "WHERE l.id>0 AND (l.v<r.v OR r.v=null) ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            3	13
                            """,
                    1, 0, false, true, false);
            bindVariableService.setBoolean(0, true);
            bindVariableService.setBoolean(1, true);
            // Parameter links report non-determinism and stay global. They do
            // not prevent independent source-local conjuncts from moving.
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                            + "WHERE $1 AND l.id>0 AND $2 AND r.id>0 ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            """,
                    1, 1, false, true, false, 3);
            assertOptimised("SELECT lid,rid FROM (SELECT l.id lid,r.id rid FROM lp_join_push_l l "
                            + "JOIN lp_join_push_r r ON l.k=r.k) q WHERE $1 AND lid>0 AND $2 AND rid>0 ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            """,
                    1, 1, false, false, false, 3);
            assertOptimised("SELECT lid,rid FROM (SELECT l.id lid,r.id rid FROM lp_join_push_l l "
                            + "JOIN lp_join_push_r r ON l.k=r.k ORDER BY l.id) q "
                            + "WHERE $1 AND lid>0 AND $2 AND rid>0 ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            """,
                    1, 1, false, false, false, 3);
        });
    }

    @Test
    public void testOuterConjunctOverSeveralInputsFiltersEarliestJoin() throws Exception {
        // A conjunct of a WHERE around a sub-query that reads several of its joined tables filters at the first join
        // that has them all. It stays above a RIGHT JOIN whose NULL-extended rows it keeps, above a LIMIT, and when
        // it may take another value for a row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT)");
            execute("CREATE TABLE b (k INT, y INT)");
            execute("CREATE TABLE c (k INT, z INT)");
            execute("INSERT INTO a VALUES (1, 1), (1, 5), (2, 3), (3, null), (null, 2)");
            execute("INSERT INTO b VALUES (1, 2), (2, 1), (2, 4), (3, null), (4, 9)");
            execute("INSERT INTO c VALUES (1, 10), (1, 11), (2, 20), (4, 40), (null, 5)");
            final String less = """
                    k\tx\ty\tz
                    1\t1\t2\t10
                    1\t1\t2\t11
                    2\t3\t4\t20
                    """;
            final String query = "SELECT * FROM (SELECT a.k, a.x, b.y, c.z FROM a %s) WHERE %s ORDER BY k, x, y, z";
            for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
                assertQuery(query.formatted("JOIN b ON b.k = a.k " + join + " c ON c.k = b.k", "x < y"))
                        .noLeakCheck()
                        .withPlanContaining("condition: c.k=b.k\n", "Filter filter: a.x<b.y\n", "condition: b.k=a.k\n")
                        .withBatchPlanContaining("2 - condition: b.k = c.k\n", "3 - filter: a.x < b.y\n", "4 - condition: a.k = b.k\n")
                        .returns(less);
            }
            assertQuery(query.formatted("JOIN b ON b.k = a.k JOIN c ON c.k = b.k", "x < y AND z > x + y"))
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: a.x+b.y<c.z\n", "condition: c.k=b.k\n", "Filter filter: a.x<b.y\n", "condition: b.k=a.k\n")
                    .withBatchPlanContaining("2 - filter: c.z > a.x + b.y\n", "3 - condition: b.k = c.k\n", "4 - filter: a.x < b.y\n", "5 - condition: a.k = b.k\n")
                    .returns(less);
            assertQuery(query.formatted("LEFT JOIN b ON b.k = a.k CROSS JOIN c", "x >= y AND z > 11"))
                    .noLeakCheck()
                    .withPlanContaining("Cross Join\n", "Filter filter: a.x>=b.y\n", "condition: b.k=a.k\n", "filter: 11<z\n")
                    .withBatchPlanContaining("Cross Join", "3 - filter: a.x >= b.y\n", "4 - condition: a.k = b.k\n", "9 - filter: c.z > 11\n")
                    .returns("""
                            k\tx\ty\tz
                            1\t5\t2\t20
                            1\t5\t2\t40
                            2\t3\t1\t20
                            2\t3\t1\t40
                            3\tnull\tnull\t20
                            3\tnull\tnull\t40
                            """);
            assertQuery(query.formatted("JOIN b ON b.k = a.k RIGHT JOIN c ON c.k = b.k", "x >= y"))
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: a.x>=b.y\n", "Hash Right Outer Join Light\n", "condition: b.k=a.k\n")
                    .withBatchPlanContaining("Hash Right Join", "2 - filter: a.x >= b.y\n", "3 - condition: b.k = c.k\n", "4 - condition: a.k = b.k\n")
                    .returns("""
                            k\tx\ty\tz
                            null\tnull\tnull\t5
                            null\tnull\tnull\t40
                            1\t5\t2\t10
                            1\t5\t2\t11
                            2\t3\t1\t20
                            """);
            assertQuery(query.formatted("JOIN b ON b.k = a.k JOIN c ON c.k = b.k LIMIT 100", "x < y"))
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: x<y\n", "Limit value: 100", "condition: c.k=b.k\n")
                    .withBatchPlanContaining("1 - filter: x < y\n", "2 - limit: 100\n", "4 - condition: b.k = c.k\n")
                    .returns(less);
            assertQuery(query.formatted("JOIN b ON b.k = a.k JOIN c ON c.k = b.k", "x < y + rnd_int(0, 1, 0) * 0"))
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: a.x<b.y+rnd_int(0,1,0)*0", "condition: c.k=b.k\n", "condition: b.k=a.k\n")
                    .withBatchPlanContaining("2 - filter: a.x < b.y + rnd_int(0, 1, 0) * 0\n", "3 - condition: b.k = c.k\n", "4 - condition: a.k = b.k\n")
                    .returns(less);
        });
    }

    @Test
    public void testOuterConjunctsReachEverySourceOfOrderedInnerRegion() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT lid,rid,xid FROM (SELECT l.id lid,r.id rid,x.id xid "
                    + "FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                    + "JOIN lp_join_push_l x ON r.k=x.k) q "
                    + "WHERE lid>0 AND rid>0 AND xid>0 ORDER BY lid,rid,xid";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                final JoinPlan join = findJoin(compiler.getPlanForTesting());
                Assert.assertNotNull(join);
                Assert.assertEquals(3, join.getOrderedInputs().size());
                for (int i = 0; i < 3; i++) {
                    Assert.assertEquals(1, countFilters(join.inputAt(i)));
                    assertPrunedInputs(join.inputAt(i));
                }
                assertPhysicalFilterCount(factory, 3);
                assertRowsOnly(factory, """
                        lid	rid	xid
                        1	11	1
                        2	12	2
                        3	13	3
                        """);
            }
        });
    }

    @Test
    public void testOuterOnConjunctsFilterMatchedInput() throws Exception {
        // A row of the side a LEFT or RIGHT join only matches takes part in no pair once it fails an ON conjunct that
        // reads that side alone, so the BATCH engine filters the side before it joins it. The conjuncts of the side
        // the join preserves stay, as do all conjuncts of a FULL JOIN. The expected rows follow from the data by hand.
        assertMemoryLeak(() -> {
            createOuterOnTables();
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > 4",
                    "id\tbid\n1\t12\n2\t13\n3\tnull\n4\t14\n",
                    "a: -", "b: x > 4", "Hash Left Join: a.k = b.k"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > 4 AND a.x < 2",
                    "id\tbid\n1\t12\n2\tnull\n3\tnull\n4\tnull\n",
                    "a: -", "b: x > 4", "Hash Left Join: a.k = b.k; a.x < 2"
            );
            // Both matches of a 1 fail the conjunct: the row still comes out, once and NULL-extended, not once per
            // match and not dropped, exactly as a 3, which has no match at all. RIGHT JOIN mirrors it.
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > 8",
                    "id\tbid\n1\tnull\n2\tnull\n3\tnull\n4\t14\n",
                    "a: -", "b: x > 8", "Hash Left Join: a.k = b.k"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM b RIGHT JOIN a ON a.k = b.k AND b.x > 8",
                    "id\tbid\n1\tnull\n2\tnull\n3\tnull\n4\t14\n",
                    "a: -", "b: x > 8", "Hash Right Join: b.k = a.k"
            );
            // an unmatched NULL and a stored one: only the row that holds NULL passes the conjunct
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.d IS NULL",
                    "id\tbid\n1\tnull\n2\t13\n3\tnull\n4\tnull\n",
                    "a: -", "b: d IS NULL", "Hash Left Join: a.k = b.k"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a RIGHT JOIN b ON a.k = b.k AND a.x > 1",
                    "id\tbid\nnull\t11\nnull\t12\n2\t13\n4\t14\n",
                    "a: x > 1", "b: -", "Hash Right Join: a.k = b.k"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a RIGHT JOIN b ON a.k = b.k AND b.x > 4",
                    "id\tbid\nnull\t11\n1\t12\n2\t13\n4\t14\n",
                    "a: -", "b: -", "Hash Right Join: a.k = b.k; b.x > 4"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a FULL JOIN b ON a.k = b.k AND b.x > 4",
                    "id\tbid\nnull\t11\n1\t12\n2\t13\n3\tnull\n4\t14\n",
                    "a: -", "b: -", "Hash Full Join: a.k = b.k; b.x > 4"
            );
            // without a key the join pairs every row that is left
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON b.x > 8",
                    "id\tbid\n1\t14\n2\t14\n3\t14\n4\t14\n",
                    "a: -", "b: x > 8", "Nested Loop Left Join: true"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON b.x > 9",
                    "id\tbid\n1\tnull\n2\tnull\n3\tnull\n4\tnull\n",
                    "a: -", "b: x > 9", "Nested Loop Left Join: true"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a RIGHT JOIN b ON a.x > 3",
                    "id\tbid\n4\t11\n4\t12\n4\t13\n4\t14\n",
                    "a: x > 3", "b: -", "Nested Loop Left Join: true"
            );
        });
    }

    @Test
    public void testOuterOnConjunctsFilterMatchedInputOfSeveralJoins() throws Exception {
        assertMemoryLeak(() -> {
            createOuterOnTables();
            // The matched side of the RIGHT JOIN is a join: a conjunct that reads one of its inputs filters that
            // input, and one that reads several filters or keys the first step that has them.
            assertOuterOn(
                    "SELECT a.id, c.id cid, b.id bid FROM a JOIN c ON a.k = c.k RIGHT JOIN b ON b.k = a.k AND c.x > 1",
                    "id\tcid\tbid\nnull\tnull\t11\nnull\tnull\t12\n2\t22\t13\nnull\tnull\t14\n",
                    "a: -", "b: -", "c: x > 1", "Hash Join: a.k = c.k", "Hash Right Join: a.k = b.k"
            );
            assertOuterOn(
                    "SELECT a.id, c.id cid, b.id bid FROM a JOIN c ON a.k = c.k RIGHT JOIN b ON b.k = a.k AND c.x + a.x > 3",
                    "id\tcid\tbid\nnull\tnull\t11\nnull\tnull\t12\n2\t22\t13\nnull\tnull\t14\n",
                    "a: -", "b: -", "c: -", "Filter: c.x + a.x > 3", "Hash Join: a.k = c.k", "Hash Right Join: a.k = b.k"
            );
            assertOuterOn(
                    "SELECT a.id, c.id cid, b.id bid FROM a CROSS JOIN c RIGHT JOIN b ON b.k = a.k AND c.k = a.k",
                    "id\tcid\tbid\n1\t21\t11\n1\t21\t12\n2\t22\t13\nnull\tnull\t14\n",
                    "a: -", "b: -", "c: -", "Hash Join: a.k = c.k", "Hash Right Join: a.k = b.k"
            );
            // the conjunct over b reads the side the second LEFT JOIN preserves
            assertOuterOn(
                    "SELECT a.id, b.id bid, c.id cid FROM a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON c.k = a.k AND b.x > 4 AND c.x < 2",
                    "id\tbid\tcid\n1\t11\tnull\n1\t12\t21\n2\t13\tnull\n3\tnull\tnull\n4\t14\tnull\n",
                    "a: -", "b: -", "c: x < 2", "Hash Left Join: a.k = b.k", "Hash Left Join: a.k = c.k; b.x > 4"
            );
            // The INNER JOIN implies the key of the LEFT JOIN, which its ON clause does not state: the clause, now
            // empty, still decides which rows the join NULL-extends.
            assertOuterOn(
                    "SELECT a.id, b.id bid, c.id cid FROM a LEFT JOIN b ON b.x > 4 JOIN c ON c.k = a.k AND c.k = b.k",
                    "id\tbid\tcid\n1\t12\t21\n2\t13\t22\n",
                    "a: -", "b: x > 4", "c: -", "Hash Join: b.k = c.k", "Hash Left Join: a.k = b.k; true"
            );
            // the conjuncts move on through the sub-query, and stop at the join that NULL-extends what they read
            assertOuterOn(
                    """
                            SELECT a.id, l.id bid, l.cid FROM a LEFT JOIN (
                                SELECT b.id, b.k, b.x, c.id cid, c.x cx FROM b LEFT JOIN c ON b.k = c.k AND c.x = 1
                            ) l ON a.k = l.k AND l.x > 4 AND l.cx IS NULL""",
                    "id\tbid\tcid\n1\tnull\tnull\n2\t13\tnull\n3\tnull\tnull\n4\t14\tnull\n",
                    "a: -", "b: x > 4", "c: x = 1", "Filter: c.x IS NULL", "Hash Left Join: b.k = c.k", "Hash Left Join: a.k = l.k"
            );
        });
    }

    @Test
    public void testOuterOnConjunctsThatVaryOrFailStayInJoin() throws Exception {
        assertMemoryLeak(() -> {
            createOuterOnTables();
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > 4 + rnd_int(0, 1, 0) * 0 AND b.d > 1",
                    "id\tbid\n1\t12\n2\tnull\n3\tnull\n4\tnull\n",
                    "a: -", "b: d > 1", "Hash Left Join: a.k = b.k; b.x > 4 + rnd_int(0, 1, 0) * 0"
            );
            assertOuterOn(
                    "SELECT a.id, b.id bid FROM a RIGHT JOIN b ON a.k = b.k AND a.x = 1 + rnd_int(0, 1, 0) * 0",
                    "id\tbid\n1\t11\n1\t12\nnull\t13\nnull\t14\n",
                    "a: -", "b: -", "Hash Right Join: a.k = b.k; a.x = 1 + rnd_int(0, 1, 0) * 0"
            );
            // the sum of e fails on the row of k = 40, which no row of a matches
            execute("CREATE TABLE e (id INT, k INT, m DECIMAL(76, 0))");
            execute("INSERT INTO e VALUES (31, 10, 1m), (32, 40, " + "9".repeat(76) + "m)");
            assertOuterOn(
                    "SELECT a.id, e.id eid FROM a LEFT JOIN e ON a.k = e.k AND e.m + e.m > 0m",
                    "id\teid\n1\t31\n2\tnull\n3\tnull\n4\tnull\n",
                    "a: -", "e: -", "Hash Left Join: a.k = e.k; e.m + e.m > DECIMAL(1,0) constant"
            );
            assertOuterOn(
                    "SELECT e.id eid, a.id FROM e RIGHT JOIN a ON a.k = e.k AND e.m + e.m > 0m",
                    "eid\tid\n31\t1\nnull\t2\nnull\t3\nnull\t4\n",
                    "a: -", "e: -", "Hash Right Join: e.k = a.k; e.m + e.m > DECIMAL(1,0) constant"
            );
        });
    }

    @Test
    public void testOuterOnFilterReadsNewDataAndBindValues() throws Exception {
        assertMemoryLeak(() -> {
            createOuterOnTables();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.clear();
                bindVariableService.setInt("x", 4);
                final String sql = "SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.k = b.k AND b.x > :x ORDER BY id, bid";
                try (RecordCursorFactory factory = select(sql)) {
                    assertRowsOnly(factory, "id\tbid\n1\t12\n2\t13\n3\tnull\n4\t14\n");
                    bindVariableService.setInt("x", 8);
                    assertRowsOnly(factory, "id\tbid\n1\tnull\n2\tnull\n3\tnull\n4\t14\n");
                    execute("INSERT INTO b VALUES (15, 30, 10, 'p', 1.0, '2024-01-04')");
                    assertRowsOnly(factory, "id\tbid\n1\tnull\n2\tnull\n3\t15\n4\t14\n");
                    execute("TRUNCATE TABLE b");
                    assertRowsOnly(factory, "id\tbid\n1\tnull\n2\tnull\n3\tnull\n4\tnull\n");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testSeparatedTimestampTermsReachOneNativeIntervalFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                            + "WHERE l.ts>='2020-01-02T00:00:00.000000Z' AND r.v>0 "
                            + "AND l.ts<'2020-01-04T00:00:00.000000Z' ORDER BY lid,rid", """
                            lid	rid
                            2	12
                            """,
                    1, 1, false, false, true);
            assertOptimised("SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.ts ts "
                            + "FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k) q "
                            + "WHERE q.ts>='2020-01-02T00:00:00.000000Z' AND q.rid>0 "
                            + "AND q.ts<'2020-01-04T00:00:00.000000Z' ORDER BY lid,rid", """
                            lid	rid
                            2	12
                            3	13
                            """,
                    1, 1, false, false, true);
        });
    }

    @Test
    public void testSourceLimitAndComputedProjectionRemainBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT l.id lid,r.id rid FROM (SELECT id,k,v FROM lp_join_push_l LIMIT 2) l "
                            + "JOIN lp_join_push_r r ON l.k=r.k WHERE l.id>1 AND r.id>0 ORDER BY lid,rid", """
                            lid	rid
                            2	12
                            """,
                    1, 1, false, false, false);
            assertOptimised("SELECT l.id lid,r.id rid FROM (SELECT id,k,v+1 value FROM lp_join_push_l) l "
                            + "JOIN lp_join_push_r r ON l.k=r.k WHERE l.value>1 AND r.id>0 ORDER BY lid,rid", """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            """,
                    1, 1, false, false, false);
        });
    }

    @Test
    public void testSplitNativeClosuresSurviveCompilerReuseAndClose() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            RecordCursorFactory retained = null;
            final String expected = """
                    lid	rid
                    1	11
                    """;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final String sql = "SELECT l.id lid,r.id rid FROM lp_join_push_l l JOIN lp_join_push_r r ON l.k=r.k "
                            + "WHERE l.id IN (1,2,3) AND r.id IN (11,12,13) AND l.v<r.v ORDER BY lid,rid";
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        assertRowsOnly(factory, expected);
                    }
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT count() FROM lp_join_push_l", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(ignored);
                    }
                    compiler.clear();
                }
                assertRowsOnly(retained, expected);
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testTransitiveConstantReachesJoinedTableThroughComputedSetOperationColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tc_a (k INT, v INT)");
            execute("CREATE TABLE tc_b (k INT, v INT)");
            execute("CREATE TABLE tc_c (k INT, x INT)");
            execute("CREATE TABLE tc_d (x INT)");
            execute("INSERT INTO tc_a VALUES (5, 1), (6, 2)");
            execute("INSERT INTO tc_b VALUES (5, 3), (7, 4)");
            execute("INSERT INTO tc_c VALUES (5, 1), (5, 2), (6, 1), (NULL, 1)");
            execute("INSERT INTO tc_d VALUES (1), (2), (3)");
            assertQuery("""
                    SELECT u.v, c.x, d.x dx
                    FROM (SELECT k, v FROM tc_a UNION ALL SELECT k + 0 AS k, v FROM tc_b) u
                    JOIN tc_c c ON c.k = u.k
                    RIGHT JOIN tc_d d ON d.x = c.x
                    WHERE u.k = 5
                    ORDER BY v, x
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [v, x]
                                SelectedRecord
                                    Hash Join Light
                                      condition: d.x=c.x
                                        Hash Join Light
                                          condition: c.k=u.k
                                            Filter filter: k=5
                                                Union All
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: tc_a
                                                    VirtualRecord
                                                      functions: [k+0,v]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: tc_b
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=5
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: tc_c
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tc_d
                            """)
                    .withBatchPlan("""
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Sort                   |       |       1 |
                            |   1 | └─Projection           |       |       1 |
                            |*  2 |   └─Hash Join          |       |       1 |
                            |*  3 |     ├─Hash Join        |       |       1 |
                            |   4 |     │ ├─Union All      |       |       1 |
                            |*  5 |     │ │ ├─Table Scan   | tc_a  |       1 |
                            |   6 |     │ │ └─Projection   |       |       1 |
                            |*  7 |     │ │   └─Table Scan | tc_b  |       1 |
                            |   8 |     │ └─Hash Build     |       |       1 |
                            |*  9 |     │   └─Table Scan   | tc_c  |       1 |
                            |  10 |     └─Hash Build       |       |       1 |
                            |  11 |       └─Table Scan     | tc_d  |       1 |
                            --------------------------------------------------
                            
                               0 - keys: [v, x]
                               1 - columns: [u.v, c.x, d.x AS dx]
                               2 - condition: c.x = d.x
                               3 - condition: u.k = c.k
                               5 - filter: k = 5
                               6 - columns: [k + 0 AS k, v]
                               7 - filter: k + 0 = 5
                               9 - filter: c.k = 5
                            """)
                    .returns("""
                            v\tx\tdx
                            1\t1\t1
                            1\t2\t2
                            3\t1\t1
                            3\t2\t2
                            """);
        });
    }

    private static void assertExpressionColumns(BoundExpression expression, OutputSchema input, int allowedPrunedTimestampId) {
        if (expression instanceof ColumnExpression column) {
            Assert.assertTrue(
                    column.getColumnId() == allowedPrunedTimestampId
                            || input.getColumnIndexById(column.getColumnId()) >= 0
            );
        } else if (expression instanceof FunctionExpression function) {
            for (int i = 0, n = function.getArgumentCount(); i < n; i++) {
                assertExpressionColumns(function.argumentAt(i), input, allowedPrunedTimestampId);
            }
        }
    }

    private static void assertPrunedInputs(LogicalPlan plan) {
        Assert.assertEquals(-1, plan.getOutput().getColumnIndexQuiet("unused"));
        if (plan instanceof FilterPlan filter) {
            int allowedPrunedTimestampId = -1;
            if (PlanToFactoryRules.isFusedFilter(filter)
                    && filter.getChild() instanceof ScanPlan scan
                    && scan.getNativeTimestampColumnId() >= 0
                    && scan.getNativeTimestampColumnName() != null) {
                Assert.assertNotEquals(ScanPlan.IntervalScan.NONE, scan.getIntervalScan());
                allowedPrunedTimestampId = scan.getNativeTimestampColumnId();
                if (scan.getResidual() != null) {
                    assertExpressionColumns(scan.getResidual(), scan.getOutput(), -1);
                }
            }
            assertExpressionColumns(filter.getPredicate(), filter.getChild().getOutput(), allowedPrunedTimestampId);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            assertPrunedInputs(plan.inputAt(i));
        }
    }

    private static int countFilters(LogicalPlan plan) {
        int count = plan instanceof FilterPlan ? 1 : 0;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            count += countFilters(plan.inputAt(i));
        }
        return count;
    }

    private static JoinPlan findJoin(LogicalPlan plan) {
        if (plan instanceof JoinPlan) {
            return (JoinPlan) plan;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final JoinPlan join = findJoin(plan.inputAt(i));
            if (join != null) {
                return join;
            }
        }
        return null;
    }

    private static List<String> sortedLines(String text) {
        return text.lines().sorted().toList();
    }

    private void assertIntervalPlan(RecordCursorFactory factory) {
        final TextPlanSink plan = new TextPlanSink();
        plan.of(factory, sqlExecutionContext);
        TestUtils.assertContains(plan.getSink(), isBatchEngine() ? "Interval Scan" : "Interval forward scan");
    }

    private void assertOptimised(String sql, String expected, int masterFilters, int slaveFilters, boolean hasOnResidual,
                                 boolean hasPostResidual, boolean hasIntervals, int physicalFilterCount) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            final JoinPlan join = findJoin(compiler.getPlanForTesting());
            Assert.assertNotNull(join);
            Assert.assertEquals(masterFilters, countFilters(join.inputAt(0)));
            Assert.assertEquals(slaveFilters, countFilters(join.inputAt(1)));
            final JoinInput step = join.getOrderedInputs().getQuick(1);
            Assert.assertEquals(hasOnResidual, step.getOnResidual() != null);
            Assert.assertEquals(hasPostResidual, step.getPostJoinFilter() != null);
            assertPrunedInputs(join.inputAt(0));
            assertPrunedInputs(join.inputAt(1));
            if (hasIntervals) {
                assertIntervalPlan(factory);
            }
            if (physicalFilterCount >= 0) {
                assertPhysicalFilterCount(factory, physicalFilterCount);
            }
            assertRowsOnly(factory, expected);
        }
    }

    private void assertOptimised(String sql, String expected, int masterFilters, int slaveFilters, boolean hasOnResidual,
                                 boolean hasPostResidual, boolean hasIntervals) throws Exception {
        assertOptimised(sql, expected, masterFilters, slaveFilters, hasOnResidual, hasPostResidual, hasIntervals, -1);
    }

    /**
     * Asserts the rows of the query in any order on both engines, and what each scan, filter and join of its BATCH plan
     * evaluates: "table: filter" without qualifiers, with "-" for none, "Filter: filter" and "Join: keys; filter", in any
     * order.
     */
    private void assertOuterOn(String sql, String expectedRows, String... expectedOperators) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        final StringSink plan = new StringSink();
        try {
            for (QueryEngine queryEngine : QueryEngine.values()) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                final StringSink rows = new StringSink();
                printSql(sql, rows);
                Assert.assertEquals(queryEngine + " " + sql, sortedLines(expectedRows), sortedLines(rows.toString()));
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            printSql("EXPLAIN " + sql, plan);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        final List<String> operators = new ArrayList<>();
        for (Matcher row = PLAN_ROW.matcher(plan); row.find(); ) {
            final String operator = row.group(2);
            final boolean isScan = operator.endsWith("Scan");
            if (!isScan && !operator.endsWith("Join") && !operator.equals("Filter")) {
                continue;
            }
            final Matcher details = Pattern.compile("(?m)^ +" + row.group(1) + " - (?:condition: (.*)(?:\n +|$))?(?:filter: (.*))?").matcher(plan);
            final String keys = details.find() ? details.group(1) : null;
            final String filter = details.hasMatch() ? details.group(2) : null;
            final String evaluated = keys != null && filter != null ? keys + "; " + filter : keys != null ? keys : filter;
            // EXPLAIN qualifies a column of a scan only where the join reads it too
            operators.add(isScan ? row.group(3) + ": " + (evaluated != null ? evaluated.replace(row.group(3) + ".", "") : "-")
                    : operator + ": " + (evaluated != null ? evaluated : "-"));
        }
        operators.sort(null);
        Assert.assertEquals(plan.toString(), Arrays.stream(expectedOperators).sorted().toList(), operators);
    }

    private void assertPhysicalFilterCount(RecordCursorFactory factory, int expectedCount) {
        final TextPlanSink plan = new TextPlanSink();
        plan.of(factory, sqlExecutionContext);
        int count = 0;
        for (int i = 1, n = plan.getLineCount(); i <= n; i++) {
            final String line = plan.getLine(i).toString();
            if (isBatchEngine() ? line.trim().startsWith("filter: ") : line.contains("Filter")) {
                count++;
            }
        }
        Assert.assertEquals(plan.getSink().toString(), expectedCount, count);
    }

    private void createOuterOnTables() throws Exception {
        execute("CREATE TABLE a (id INT, k INT, x INT)");
        execute("CREATE TABLE b (id INT, k INT, x INT, s SYMBOL, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE c (id INT, k INT, x INT)");
        execute("INSERT INTO a VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3), (4, null, 4)");
        execute("""
                INSERT INTO b VALUES
                (11, 10, 1, 'p', 1.5, '2024-01-01'), (12, 10, 5, 'q', 2.5, '2024-01-01'),
                (13, 20, 7, 'p', null, '2024-01-02'), (14, null, 9, 'q', 0.5, '2024-01-03')
                """);
        execute("INSERT INTO c VALUES (21, 10, 1), (22, 20, 2), (23, 40, 3)");
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_join_push_l(id INT,k INT,v INT,unused LONG,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("CREATE TABLE lp_join_push_r(id INT,k INT,v INT,unused LONG,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO lp_join_push_l VALUES
                (1,1,10,1,'2020-01-01'),(2,2,20,2,'2020-01-02'),
                (3,3,30,3,'2020-01-03'),(4,4,40,4,'2020-01-04')
                """);
        execute("""
                INSERT INTO lp_join_push_r VALUES
                (11,1,11,1,'2020-01-01'),(12,2,5,2,'2020-01-02'),(13,3,null,3,'2020-01-03')
                """);
    }
}
