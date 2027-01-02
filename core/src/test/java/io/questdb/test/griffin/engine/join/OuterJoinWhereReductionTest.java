/*******************************************************************************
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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * An outer join whose NULL-extended rows WHERE drops runs as the join its other spelling states: LEFT and RIGHT as
 * INNER, FULL as LEFT, RIGHT or INNER. Each case checks that the query compiles to the plan of that spelling, and
 * returns the rows of the written join, which a LIMIT between the joins and WHERE keeps from reducing.
 */
public class OuterJoinWhereReductionTest extends AbstractCairoTest {

    @Test
    public void testCascadeReducesEarlierFullJoin() throws Exception {
        // a.x > 0 drops the rows that RIGHT JOIN c NULL-extends on its master side, so it runs as an INNER join, whose
        // ON clause c.x > b.x then drops the rows that FULL JOIN b NULL-extends on its own side; a.x > 0 drops those it
        // NULL-extends on its master side, so FULL JOIN b runs as an INNER join too
        assertReduced(
                "a FULL JOIN b ON a.k = b.k RIGHT JOIN c ON c.x > b.x",
                "a.x > 0",
                "a JOIN b ON a.k = b.k JOIN c ON c.x > b.x"
        );
    }

    @Test
    public void testChainReducesOnlyRejectedJoins() throws Exception {
        // c.x > 0 drops the rows whose c is NULL, which FULL JOIN d NULL-extends on its master side, so it runs as LEFT
        // JOIN d. RIGHT JOIN c preserves c, and b is NULL in rows c.x > 0 keeps, so both stay.
        assertReduced(
                "a LEFT JOIN b ON a.k = b.k RIGHT JOIN c ON c.k = a.k FULL JOIN d ON d.k = c.k",
                "c.x > 0",
                "a LEFT JOIN b ON a.k = b.k RIGHT JOIN c ON c.k = a.k LEFT JOIN d ON d.k = c.k"
        );
    }

    @Test
    public void testChainReducesRejectedLeftJoinBeforeKeptOne() throws Exception {
        // b.x > 0 is false on the NULL row of b, and true or false on that of c
        assertReduced(
                "a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON b.k = c.k",
                "b.x > 0",
                "a JOIN b ON a.k = b.k LEFT JOIN c ON b.k = c.k"
        );
    }

    @Test
    public void testConstantFilterKeepsRightJoin() throws Exception {
        // a constant WHERE conjunct reads no input, so it reduces no join, and the join binds once, as written:
        // b.k 4 matches no a.k, and the NULL b.k matches the NULL a.k
        assertMemoryLeak(() -> {
            createTables();
            final String query = "SELECT a.k ak, b.k bk FROM a RIGHT JOIN b ON a.k = b.k WHERE 1 = 1 ORDER BY bk, ak";
            assertQuery(query)
                    .noLeakCheck()
                    .withPlanOf("SELECT a.k ak, b.k bk FROM a RIGHT JOIN b ON a.k = b.k ORDER BY bk, ak")
                    .withPlanContaining("Hash Right Outer Join")
                    .withBatchPlanContaining("Hash Right Join")
                    .returns("""
                            ak\tbk
                            null\tnull
                            1\t1
                            2\t2
                            null\t4
                            5\t5
                            """);
        });
    }

    @Test
    public void testFallibleConjunctKeepsWrittenJoin() throws Exception {
        // l.s > 100 may fail on a value of s, so the RIGHT JOIN binds as written and the conjunct stays behind the
        // unstable one, which keeps the l rows of id 1 and 4 alone and so never reads the bad value of id 2; the scan
        // of l runs l.v = 1, which drops id 4. The INNER JOIN spelling scans l by l.s > 100, which reads the bad value.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (id INT, s STRING, v INT)");
            execute("INSERT INTO l VALUES (1, '200', 1), (2, 'bad', 1), (3, NULL, 1), (4, '300', 0)");
            execute("CREATE TABLE r (id INT)");
            execute("INSERT INTO r VALUES (1), (2), (3), (4), (9)");
            final String query = "SELECT l.id, l.s FROM l RIGHT JOIN r ON l.id = r.id"
                    + " WHERE (l.id IN (1, 4) OR r.id = rnd_int(100, 200, 0)) AND l.s > 100 AND l.v = 1";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Filter filter: ((l.id in [1,4] or r.id=rnd_int(100,200,0)) and 100<l.s)\n",
                            "filter: v=1\n"
                    )
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining(
                            "1 - filter: (l.id IN (1, 4) OR r.id = rnd_int(100, 200, 0)) AND l.s > 100\n",
                            "5 - filter: l.v = 1\n"
                    )
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            id\ts
                            1\t200
                            """);
            assertQuery(query.replace("RIGHT JOIN", "JOIN"))
                    .noLeakCheck()
                    .failsWith("inconvertible value: `bad` [STRING -> INT]");
        });
    }

    @Test
    public void testFallibleConjunctOfFullJoinReadsEveryRow() throws Exception {
        // a FULL JOIN keeps the l row 'bad' that no r row matches, so WHERE reads its s and fails once l.s > 0
        // reduces the join to LEFT
        assertMemoryLeak(() -> {
            createFallibleTables();
            final String query = "SELECT l.k, r.k FROM l FULL JOIN r ON l.k = r.k WHERE l.s > 0";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join", "1 - filter: l.s > 0\n")
                    .assertsPlanContaining("Filter filter: 0<l.s\n");
            assertQuery(query)
                    .noLeakCheck()
                    .failsWith("inconvertible value: `bad` [VARCHAR -> INT]");
        });
    }

    @Test
    public void testFallibleConjunctStaysAboveReducedFullJoin() throws Exception {
        // the FULL JOIN as written filters both sides only after it joins them, in written order, so a conjunct that
        // may fail reads no row an earlier conjunct drops: l 'bad' of k 3 joins no r row, and r 'zz' of k 6 no l row
        assertMemoryLeak(() -> {
            createFallibleTables();
            final String expected = """
                    lk\trk
                    2\t2
                    5\t5
                    """;
            final String[][] cases = {
                    // r.v > 0 and l.s > 0 reduce the join to INNER, and r.v > 0, which cannot fail, filters the scan of r,
                    // so in either order the join drops 'bad' before l.s > 0 reads it
                    {"r.v > 0 AND l.s > 0", "Filter filter: 0<l.s\n", "2 - filter: l.s > 0\n"},
                    {"l.s > 0 AND r.v > 0", "Filter filter: 0<l.s\n", "2 - filter: l.s > 0\n"},
                    // l.s > 0 reduces it to LEFT
                    {"(r.v > 0 OR l.x < 5) AND l.s > 0", "Filter filter: ((0<r.v or l.x<5) and 0<l.s)\n", "2 - filter: (r.v > 0 OR l.x < 5) AND l.s > 0\n"},
                    // r.s > 0 reduces it to RIGHT
                    {"(l.x > 1 OR r.v < 3) AND r.s > 0", "Filter filter: ((1<l.x or r.v<3) and 0<r.s)\n", "2 - filter: (l.x > 1 OR r.v < 3) AND r.s > 0\n"},
            };
            for (String[] c : cases) {
                assertQuery("SELECT l.k lk, r.k rk FROM l FULL JOIN r ON l.k = r.k WHERE " + c[0] + " ORDER BY rk")
                        .noLeakCheck()
                        .withPlanContaining(c[1])
                        .withPlanNotContaining("Full Outer Join")
                        .withBatchPlanContaining(c[2])
                        .withBatchPlanNotContaining("Hash Full Join")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testFallibleConjunctOverSubqueryOfReducedJoin() throws Exception {
        // the WHERE of the sub-query reduces the join to INNER as it binds, and the outer WHERE, which may fail on a
        // value of s, still reads only the rows the outer join kept, not the l row 'bad' that no r row matches
        assertMemoryLeak(() -> {
            createFallibleTables();
            final String expected = """
                    ls\trk
                    7\t2
                    """;
            for (String join : new String[]{"l RIGHT JOIN r ON l.k = r.k", "r LEFT JOIN l ON l.k = r.k"}) {
                assertQuery("SELECT * FROM (SELECT l.s ls, r.k rk FROM " + join + " WHERE l.x > 1) WHERE ls > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join")
                        .withBatchPlanContaining("Hash Join", "filter: l.s > 0\n", "filter: l.x > 1\n")
                        .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                        .returns(expected);
                assertQuery("WITH j AS (SELECT l.s ls, r.k rk FROM " + join + " WHERE l.x > 1) SELECT * FROM j WHERE ls > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expected);
                assertQuery("SELECT ls, rk FROM (SELECT l.s ls, l.x lx, r.k rk FROM " + join + ") WHERE lx > 1 AND ls > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expected);
            }
            assertQuery("SELECT * FROM (SELECT l.s ls, r.k rk FROM l JOIN r ON l.k = r.k WHERE l.x > 1) WHERE ls > 0")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `bad` [VARCHAR -> INT]");
        });
    }

    @Test
    public void testFallibleOnConjunctOfReducedJoinFiltersJoinedRows() throws Exception {
        // an outer join evaluates its ON clause on the rows its keys match, so once WHERE reduces it, the conjuncts of
        // the ON clause that may fail on a column value still read those rows alone, whichever input they read: r.s
        // holds 'zz' and l.s 'bad' on rows no key matches
        assertMemoryLeak(() -> {
            createFallibleTables();
            final String expected = """
                    lk\trk
                    2\t2
                    """;
            for (String query : new String[]{
                    "SELECT l.k lk, r.k rk FROM l RIGHT JOIN r ON l.k = r.k AND r.s > 0 WHERE l.x > 1",
                    "SELECT l.k lk, r.k rk FROM r LEFT JOIN l ON l.k = r.k AND r.s > 0 WHERE l.x > 1",
                    "SELECT l.k lk, r.k rk FROM l RIGHT JOIN r ON l.k = r.k AND l.s > 0 WHERE l.x > 1",
                    "SELECT l.k lk, r.k rk FROM l FULL JOIN r ON l.k = r.k AND l.s > 0 WHERE r.v > 0 AND l.x > 1",
                    "SELECT l.k lk, r.k rk FROM l FULL JOIN r ON l.k = r.k AND r.s > 0 AND l.s > 0 WHERE r.v > 0 AND l.x > 1",
                    "SELECT lk, rk FROM (SELECT l.k lk, r.k rk, l.x lx FROM l RIGHT JOIN r ON l.k = r.k AND r.s > 0) WHERE lx > 1",
                    "SELECT lk, rk FROM (SELECT l.k lk, r.k rk, l.x lx FROM r LEFT JOIN l ON l.k = r.k AND r.s > 0) WHERE lx > 1",
            }) {
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join")
                        .withBatchPlanContaining("Hash Join", "filter: l.x > 1\n")
                        .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                        .returns(expected);
            }
            assertQuery("SELECT l.k lk, r.k rk FROM l FULL JOIN r ON l.k = r.k AND r.s > 0 WHERE l.x > 1 ORDER BY lk")
                    .noLeakCheck()
                    .returns("""
                            lk\trk
                            2\t2
                            3\tnull
                            """);
            // WHERE reads every r row the RIGHT JOIN keeps, and the INNER JOIN spelling reads r.s on every r row
            assertQuery("SELECT l.k lk, r.k rk FROM l RIGHT JOIN r ON l.k = r.k WHERE l.x > 1 AND r.s > 0")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `zz` [VARCHAR -> INT]");
            assertQuery("SELECT l.k lk, r.k rk FROM l JOIN r ON l.k = r.k AND r.s > 0 WHERE l.x > 1")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `zz` [VARCHAR -> INT]");
        });
    }

    @Test
    public void testFallibleConjunctStaysAboveReducedLeftJoin() throws Exception {
        // l.s > 0 drops the rows LEFT JOIN l NULL-extends, so it joins INNER, yet the LEFT JOIN drops the l row 'bad'
        // that no r row matches before WHERE reads it, so l.s > 0 filters the rows the join keeps, not the scan of l
        assertMemoryLeak(() -> {
            createFallibleTables();
            assertQuery("SELECT l.k lk, r.k rk FROM r LEFT JOIN l ON l.k = r.k WHERE l.s > 0 ORDER BY rk")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [rk]
                                SelectedRecord
                                    Hash Join Light
                                      condition: l.k=r.k
                                      filter: 0<l.s
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: r
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: l
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | r     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | l     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [rk]
                              1 - columns: [l.k AS lk, r.k AS rk]
                              2 - condition: r.k = l.k
                                  filter: l.s > 0
                            """)
                    .returns("""
                            lk	rk
                            2	2
                            5	5
                            """);
            // the ON clause filters the rows the reduced join keeps, as the LEFT JOIN read it on matched rows only
            assertQuery("SELECT l.k lk, r.k rk FROM r LEFT JOIN l ON l.k = r.k AND l.s > 0 WHERE l.x > 1 ORDER BY rk")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("Hash Join", "filter: l.s > 0\n", "5 - filter: l.x > 1\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            lk	rk
                            2	2
                            """);
        });
    }

    @Test
    public void testFallibleConjunctStaysAboveReducedRightJoin() throws Exception {
        // l.x > 1 drops the rows RIGHT JOIN r NULL-extends on its master side, so it joins INNER, yet the RIGHT JOIN
        // drops the l row 'bad' that no r row matches before WHERE reads it: l.x > 1 and l.y < 5 filter the scan of l,
        // and l.s > 0, which may fail on a value of s, the rows the join keeps
        assertMemoryLeak(() -> {
            createFallibleTables();
            final String expected = """
                    k	x	y	s	k1	v
                    2	5	1	7	2	1
                    """;
            assertQuery("SELECT l.k, l.x, l.y, l.s, r.k, r.v FROM l RIGHT JOIN r ON l.k = r.k WHERE l.x > 1 AND l.y < 5 AND l.s > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Filter filter: 0<l.s\n", "filter: (1<x and y<5)\n")
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("1 - filter: l.s > 0\n", "5 - filter: l.x > 1 AND l.y < 5\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 5);
            bindVariableService.setInt(2, 0);
            assertQuery("SELECT l.k, l.x, l.y, l.s, r.k, r.v FROM l RIGHT JOIN r ON l.k = r.k WHERE l.x > $1 AND l.y < $2 AND l.s > $3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Filter filter: $2::int<l.s\n")
                    .withBatchPlanContaining("1 - filter: l.s > $3\n", "5 - filter: l.x > $1 AND l.y < $2\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns(expected);
            bindVariableService.clear();
            // the INNER JOIN spelling reads every l row, as it does on the legacy planner
            assertQuery("SELECT l.k, r.k FROM l JOIN r ON l.k = r.k WHERE l.x > 1 AND l.y < 5 AND l.s > 0")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `bad` [VARCHAR -> INT]");
        });
    }

    @Test
    public void testFallibleConjunctStaysAtReducedRightJoin() throws Exception {
        // l JOIN m keeps the l row 'bad', which RIGHT JOIN r drops, so l.s > m.v, which reads l and m and may fail on a
        // value of s, filters the rows RIGHT JOIN r keeps once l.x > 1 reduces it to INNER, not those of l JOIN m
        assertMemoryLeak(() -> {
            createFallibleTables();
            execute("CREATE TABLE m (k INT, v INT)");
            execute("INSERT INTO m VALUES (2, 6), (3, 0), (5, 1)");
            assertQuery("SELECT l.k lk, m.v, r.k rk FROM l JOIN m ON l.k = m.k RIGHT JOIN r ON l.k = r.k WHERE l.x > 1 AND l.s > m.v ORDER BY rk")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("2 - filter: l.s > m.v\n", "3 - condition: l.k = r.k\n", "7 - filter: l.x > 1\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            lk	v	rk
                            2	6	2
                            """);
            // the ON clause of a LEFT JOIN reads the rows of l JOIN m that r matches as well, so once r.v > 0 reduces
            // it, l.s > m.v stays at the join with r rather than at l JOIN m, which keeps the l row 'bad' of id 3
            assertQuery("SELECT l.k lk, m.v, r.k rk FROM l JOIN m ON l.k = m.k LEFT JOIN r ON r.k = l.k AND l.s > m.v WHERE r.v > 0 ORDER BY rk")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("2 - filter: l.s > m.v\n", "3 - condition: l.k = r.k\n", "9 - filter: r.v > 0\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            lk	v	rk
                            2	6	2
                            5	1	5
                            """);
            // in the ON clause, l.s > m.v reads the rows of l JOIN m that r matches, not the l row 'bad' of id 3
            assertQuery("SELECT l.k lk, m.v, r.k rk FROM l JOIN m ON l.k = m.k RIGHT JOIN r ON l.k = r.k AND l.s > m.v WHERE l.x > 1 ORDER BY rk")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("2 - filter: l.s > m.v\n", "3 - condition: l.k = r.k\n", "7 - filter: l.x > 1\n")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            lk	v	rk
                            2	6	2
                            """);
        });
    }

    @Test
    public void testForwardReferenceOfReducedJoinFails() throws Exception {
        // the ON clause of the written FULL JOIN reads c, which joins later, so the query fails although WHERE reduces
        // the FULL JOIN to INNER, whose ON clause may read c
        assertMemoryLeak(() -> {
            createTables();
            final String query = query("a FULL JOIN b ON b.x > c.x JOIN c ON c.k = a.k", "a.x > 0 AND b.x > 0");
            assertExceptionNoLeakCheck(query, query.indexOf("> c.x") + 2, "join condition references a table joined later [column=c.x]");
            assertSqlCursors(
                    query("a JOIN c ON c.k = a.k JOIN b ON b.x > c.x", "a.x > 0 AND b.x > 0"),
                    query("a JOIN b ON b.x > c.x JOIN c ON c.k = a.k", "a.x > 0 AND b.x > 0")
            );
        });
    }

    @Test
    public void testFullJoinKeptByCoalesceOfBothSides() throws Exception {
        // coalesce(a.x, b.x) > 0 holds on the rows FULL JOIN NULL-extends on either side
        assertKept("a FULL JOIN b ON a.k = b.k", "coalesce(a.x, b.x) > 0", "Hash Full Outer Join Light");
    }

    @Test
    public void testFullJoinReducesToInner() throws Exception {
        // a.x > b.x is false when either side is NULL
        assertReduced("a FULL JOIN b ON a.k = b.k", "a.x > b.x", "a JOIN b ON a.k = b.k");
    }

    @Test
    public void testFullJoinReducesToLeft() throws Exception {
        // a.x > 0 drops the b rows that FULL JOIN NULL-extends a for
        assertReduced("a FULL JOIN b ON a.k = b.k", "a.x > 0", "a LEFT JOIN b ON a.k = b.k");
    }

    @Test
    public void testFullJoinReducesToRight() throws Exception {
        // b.x > 0 drops the a rows that FULL JOIN NULL-extends b for
        assertReduced("a FULL JOIN b ON a.k = b.k", "b.x > 0", "a RIGHT JOIN b ON a.k = b.k");
    }

    @Test
    public void testImpliedKeyOfEarlierOuterJoin() throws Exception {
        // b.x > 2 reduces LEFT JOIN b, whose key b.k = d.k and the keys of c then imply d.k = a.k, the key of LEFT JOIN d
        assertReduced(
                "a LEFT JOIN d ON a.x > d.x LEFT JOIN b ON b.k = d.k AND a.x > b.x JOIN c ON a.k = c.k AND b.k = c.k",
                "b.x > 2",
                "a LEFT JOIN d ON a.x > d.x JOIN b ON b.k = d.k AND a.x > b.x JOIN c ON a.k = c.k AND b.k = c.k"
        );
    }

    @Test
    public void testLeftJoinKeptByCoalesce() throws Exception {
        // coalesce(b.x, 0) >= 0 is true on the NULL row of b
        assertKept("a LEFT JOIN b ON a.k = b.k", "coalesce(b.x, 0) >= 0", "Hash Left Outer Join Light");
    }

    @Test
    public void testLeftJoinKeptByIsNull() throws Exception {
        // b.k IS NULL holds on the rows that the LEFT JOIN NULL-extends
        assertKept("a LEFT JOIN b ON a.k = b.k", "b.k IS NULL", "Hash Left Outer Join Light");
    }

    @Test
    public void testLeftJoinKeptByOrWithMaster() throws Exception {
        // a.x > 15 holds on the a rows that the LEFT JOIN NULL-extends, whatever b.x > 0 says
        assertKept("a LEFT JOIN b ON a.k = b.k", "b.x > 0 OR a.x > 15", "Hash Left Outer Join Light");
    }

    @Test
    public void testLeftJoinReducesToInner() throws Exception {
        assertReduced("a LEFT JOIN b ON a.k = b.k", "b.x > 0", "a JOIN b ON a.k = b.k");
    }

    @Test
    public void testNestedReducedJoinsOptimiseEachSubqueryOnce() throws Exception {
        // each level reduces its outer join to INNER as it binds, and binding the join's conditions again for INNER
        // reuses the sub-query the first binding bound, so the query optimises its levels as often as the INNER
        // spelling does: the root and one sub-query per level. Level 1 keeps the rows of v1 > 0 and v2 > 5, whose
        // largest k is 4; level 2 those of v2 > 4, whose largest k is 5, and so on.
        final String[][] spellings = {
                {
                        "SELECT max(a.k) FROM t a RIGHT JOIN t b ON a.k = b.k WHERE a.v1 > 0 AND b.v2 > (%s)",
                        "SELECT max(a.k) FROM t a JOIN t b ON a.k = b.k WHERE a.v1 > 0 AND b.v2 > (%s)"
                },
                {
                        "SELECT max(a.k) FROM t a LEFT JOIN t b ON a.k = b.k WHERE b.v1 > 0 AND b.v2 > (%s)",
                        "SELECT max(a.k) FROM t a JOIN t b ON a.k = b.k WHERE b.v1 > 0 AND b.v2 > (%s)"
                },
                {
                        "SELECT max(a.k) FROM t a FULL JOIN t b ON a.k = b.k WHERE a.v1 > 0 AND b.v2 > (%s)",
                        "SELECT max(a.k) FROM t a JOIN t b ON a.k = b.k WHERE a.v1 > 0 AND b.v2 > (%s)"
                }
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v1 INT, v2 INT)");
            execute("INSERT INTO t VALUES (5, 1, 5), (4, 1, 6), (3, 0, 100), (NULL, 1, 100), (1, 1, NULL), (2, NULL, 9)");
            try (OptimisedLevelCountingCompiler compiler = new OptimisedLevelCountingCompiler(engine)) {
                for (String[] spelling : spellings) {
                    String written = "SELECT max(k) FROM t";
                    String reduced = written;
                    for (int depth = 1; depth <= 4; depth++) {
                        written = String.format(spelling[0], written);
                        reduced = String.format(spelling[1], reduced);
                        assertQuery(written)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanOf(reduced)
                                .returns("max\n" + (depth % 2 == 1 ? 4 : 5) + "\n");
                        Assert.assertEquals(written, depth + 1, compiler.countOptimisedLevels(reduced, sqlExecutionContext));
                        Assert.assertEquals(written, depth + 1, compiler.countOptimisedLevels(written, sqlExecutionContext));
                        // BATCH prepares each subquery plan once and instantiates it once (linear 2 * depth).
                        Assert.assertEquals(written, isBatchEngine() ? 2L * depth : depth, compiler.getSubqueryGenerationCount());
                    }
                }
            }
        });
    }

    @Test
    public void testReducedJoinsOptimiseEachSubqueryOfWhereOnce() throws Exception {
        // a.v1 > -1 and b.v2 > 5 reduce FULL JOIN b and RIGHT JOIN c to INNER, and binding the conditions again
        // reuses each of the three sub-queries. a.v1 > -1 keeps k 5, 4, 3 and 1, b.v2 > 5 keeps k 4, 3 and 2, and
        // c.k < 5 keeps k 4, 3, 2 and 1.
        final String written = """
                SELECT a.k, b.v2, c.v1 FROM t a FULL JOIN t b ON a.k = b.k RIGHT JOIN t c ON c.k = b.k
                WHERE a.v1 > (SELECT min(v1) - 1 FROM t) AND b.v2 > (SELECT min(v2) FROM t) AND c.k < (SELECT max(k) FROM t WHERE k <= $1)
                ORDER BY 1
                """;
        final String reduced = written.replace("FULL JOIN", "JOIN").replace("RIGHT JOIN", "JOIN");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v1 INT, v2 INT)");
            execute("INSERT INTO t VALUES (5, 1, 5), (4, 1, 6), (3, 0, 100), (NULL, 1, 100), (1, 1, NULL), (2, NULL, 9)");
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertQuery(written)
                    .noLeakCheck()
                    .withPlanOf(reduced)
                    .returns("""
                            k\tv2\tv1
                            3\t100\t0
                            4\t6\t1
                            """);
            try (OptimisedLevelCountingCompiler compiler = new OptimisedLevelCountingCompiler(engine)) {
                Assert.assertEquals(4, compiler.countOptimisedLevels(reduced, sqlExecutionContext));
                Assert.assertEquals(4, compiler.countOptimisedLevels(written, sqlExecutionContext));
                // BATCH prepares each of the 3 subqueries once and instantiates it once.
                Assert.assertEquals(isBatchEngine() ? 6 : 3, compiler.getSubqueryGenerationCount());
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testRightJoinReducesToInner() throws Exception {
        assertReduced("a RIGHT JOIN b ON a.k = b.k", "a.x > 0", "a JOIN b ON a.k = b.k");
    }

    @Test
    public void testTimeSeriesJoinAfterRightJoinBindsOnce() throws Exception {
        // ASOF JOIN tq reads the timestamp of ta, which RIGHT JOIN tr drops, so the join binds once, as written,
        // and the graph orders the ASOF join ahead of the RIGHT JOIN; ta.x > 0 then reduces the RIGHT JOIN after
        // join ordering. tr.x 3 exceeds the ta.x of k 1 and 2, tr.x 0 that of k 2, and tr.x -5 none; ta.x > 0 keeps
        // k 1, whose latest tq row of k 1 is v 10
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ta VALUES
                    (1, 1, '2024-01-01T00:01:00.000000Z'),
                    (2, -1, '2024-01-01T00:02:00.000000Z'),
                    (3, 5, '2024-01-01T00:03:00.000000Z')
                    """);
            execute("CREATE TABLE tr (x INT)");
            execute("INSERT INTO tr VALUES (3), (0), (-5)");
            execute("CREATE TABLE tq (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO tq VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T00:02:00.000000Z'),
                    (1, 11, '2024-01-01T00:04:00.000000Z')
                    """);
            assertQuery("SELECT ta.k, tr.x, tq.v FROM ta RIGHT JOIN tr ON tr.x > ta.x ASOF JOIN tq ON (tq.k = ta.k)"
                    + " WHERE ta.x > 0 ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withPlanOf("SELECT ta.k, tr.x, tq.v FROM ta ASOF JOIN tq ON (tq.k = ta.k) JOIN tr ON tr.x > ta.x"
                            + " WHERE ta.x > 0 ORDER BY 1, 2, 3")
                    .returns("""
                            k\tx\tv
                            1\t3\t10
                            """);
        });
    }

    private static String columns(String join) {
        final StringBuilder columns = new StringBuilder();
        for (char table = 'a'; table <= 'd'; table++) {
            if (join.startsWith(table + " ") || join.contains(" " + table + " ")) {
                if (!columns.isEmpty()) {
                    columns.append(", ");
                }
                columns.append(table).append(".k ").append(table).append("k, ").append(table).append(".x ").append(table).append('x');
            }
        }
        return columns.toString();
    }

    // the l row 'bad' matches no r row
    private static void createFallibleTables() throws SqlException {
        execute("CREATE TABLE l (k INT, x INT, y INT, s VARCHAR)");
        execute("INSERT INTO l VALUES (2, 5, 1, '7'), (3, 5, 1, 'bad'), (5, 0, 1, '9')");
        execute("CREATE TABLE r (k INT, v INT, s VARCHAR)");
        execute("INSERT INTO r VALUES (2, 1, '1'), (5, 2, '2'), (6, 3, 'zz')");
    }

    private static void createTables() throws SqlException {
        execute("CREATE TABLE a (k INT, x INT)");
        execute("INSERT INTO a VALUES (1, 10), (2, 20), (3, null), (null, 40), (5, 3), (7, 70)");
        execute("CREATE TABLE b (k INT, x INT)");
        execute("INSERT INTO b VALUES (1, 11), (2, null), (4, 41), (null, 42), (5, 1)");
        execute("CREATE TABLE c (k INT, x INT)");
        execute("INSERT INTO c VALUES (1, 12), (3, 32), (5, 52), (null, 2)");
        execute("CREATE TABLE d (k INT, x INT)");
        execute("INSERT INTO d VALUES (2, 23), (4, null), (6, 63), (1, 1)");
    }

    private static String orderBy(String columns) {
        final StringBuilder orderBy = new StringBuilder(" ORDER BY 1");
        for (int i = 2, n = columns.split(",").length; i <= n; i++) {
            orderBy.append(", ").append(i);
        }
        return orderBy.toString();
    }

    private static String query(String join, String where) {
        final String columns = columns(join);
        return "SELECT " + columns + " FROM " + join + " WHERE " + where + orderBy(columns);
    }

    private static String reference(String join, String where) {
        final String columns = columns(join);
        return "SELECT * FROM (SELECT " + columns + " FROM " + join + " LIMIT 1_000_000) WHERE "
                + where.replaceAll("\\b([a-d])\\.([kx])\\b", "$1$2") + orderBy(columns);
    }

    private void assertKept(String join, String where, String outerJoin) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = query(join, where);
            assertSqlCursors(reference(join, where), query);
            final String batchOuterJoin = outerJoin.replace(" Outer ", " ").replace(" Light", "");
            assertQuery(query).noLeakCheck().withBatchPlanContaining(batchOuterJoin).assertsPlanContaining(outerJoin);
        });
    }

    private void assertReduced(String join, String where, String reducedJoin) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = query(join, where);
            final String spelling = query(reducedJoin, where);
            assertSqlCursors(reference(join, where), query);
            assertSqlCursors(spelling, query);
            assertQuery(query).noLeakCheck().assertsPlanOf(spelling);
        });
    }

    // counts the levels the planner optimises, the statement and each of its sub-queries, see authorizeColumnAccess()
    private static final class OptimisedLevelCountingCompiler extends SqlCompilerImpl {
        private int optimisedLevelCount;

        private OptimisedLevelCountingCompiler(CairoEngine engine) {
            super(engine);
        }

        @Override
        protected void authorizeColumnAccess(SqlExecutionContext executionContext, LogicalPlan root) throws SqlException {
            optimisedLevelCount++;
            super.authorizeColumnAccess(executionContext, root);
        }

        private int countOptimisedLevels(String query, SqlExecutionContext executionContext) throws SqlException {
            optimisedLevelCount = 0;
            try (RecordCursorFactory ignore = compile(query, executionContext).getRecordCursorFactory()) {
                return optimisedLevelCount;
            }
        }
    }
}
