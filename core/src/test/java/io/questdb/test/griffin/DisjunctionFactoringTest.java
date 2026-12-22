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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * A WHERE clause over a join whose conjunct is a disjunction of conjunctions keys and filters the join with what the
 * disjunction implies: the conjuncts every branch holds, and for each input every branch filters, the disjunction of
 * each branch's conjuncts over that input. The expected rows come from the data by hand:
 * <pre>
 * pa: pid pk   brand size     li: id lk   qty  mode
 *     1   1    A     1            1  1    5    AIR
 *     2   2    A     20           2  1    15   AIR
 *     3   3    B     5            3  2    5    AIR
 *     4   4    B     30           4  3    15   AIR
 *     5   5    NULL  5            5  3    25   AIR
 *     6   NULL A     1            6  4    15   AIR
 *                                 7  5    5    AIR
 *                                 8  NULL 5    AIR
 *                                 9  1    5    SHIP
 *                                 10 3    NULL AIR
 *                                 11 2    5    SHIP
 * </pre>
 * pk = lk pairs (pid, id): (1, 1), (1, 2), (1, 9), (2, 3), (2, 11), (3, 4), (3, 5), (3, 10), (4, 6), (5, 7) and (6, 8),
 * as QuestDB compares the NULL sentinel of an INT as a value; a comparison with a NULL INT is false.
 */
public class DisjunctionFactoringTest extends AbstractCairoTest {
    @Test
    public void testAbsorbedBranchKeysTheJoinAndStillBindsTheRest() throws Exception {
        createTables();
        // p.pk = l.lk OR (p.pk = l.lk AND l.mode = 'SHIP') is p.pk = l.lk; the key joins the inputs
        assertQuery("""
                SELECT l.id, p.pid FROM li l, pa p
                WHERE p.pk = l.lk OR (p.pk = l.lk AND l.mode = 'SHIP')
                ORDER BY l.id
                """)
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        2	1
                        3	2
                        4	3
                        5	3
                        6	4
                        7	5
                        8	6
                        9	1
                        10	3
                        11	2
                        """);
        // the disjunction stays as the join's filter, which the key implies
        assertPlan("SELECT l.id, p.pid FROM li l, pa p WHERE p.pk = l.lk OR (p.pk = l.lk AND l.mode = 'SHIP')", """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Scan
                        table: li
                        columns: [id, lk, mode]
                    INNER p
                      keys: [p.pk = l.lk]
                      filter: or(p.pk = l.lk, and(p.pk = l.lk, l.mode = 'SHIP'))
                      Scan
                        table: pa
                        columns: [pid, pk]
                """);
        // the branch the factor absorbs still binds: its unknown column fails the query at its position
        assertException(
                "SELECT l.id FROM li l, pa p WHERE p.pk = l.lk OR (p.pk = l.lk AND l.nosuch = 'SHIP')",
                66,
                "Invalid column: l.nosuch"
        );
    }

    @Test
    public void testBindVariablesInTheBranches() throws Exception {
        createTables();
        bindVariableService.clear();
        bindVariableService.setStr(0, "A");
        bindVariableService.setInt(1, 10);
        bindVariableService.setStr(2, "B");
        bindVariableService.setInt(3, 20);
        // the q19 shape with the brands and the bounds as bind variables, see testCommonKeyAndFiltersKeyTheJoin
        assertQuery("""
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND l.mode = 'AIR' AND p.brand = $1 AND p.size <= 10 AND l.qty < $2)
                   OR (p.pk = l.lk AND l.mode = 'AIR' AND p.brand = $3 AND p.size <= 10 AND l.qty < $4)
                ORDER BY l.id
                """)
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        4	3
                        8	6
                        """);
    }

    @Test
    public void testCommonKeyAndFiltersKeyTheJoin() throws Exception {
        createTables();
        // TPC-H q19's shape: a key and a filter of li common to the branches, filters of both inputs per branch
        final String query = """
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND l.mode = 'AIR' AND p.brand = 'A' AND p.size <= 10 AND l.qty < 10)
                   OR (p.pk = l.lk AND l.mode = 'AIR' AND p.brand = 'B' AND p.size <= 10 AND l.qty < 20)
                """;
        // (1, 1): A, size 1, qty 5; (4, 3): B, size 5, qty 15; (8, 6): NULL keys match, A, size 1, qty 5;
        // (10, 3) fails qty < 20 on its NULL, (7, 5) both brands on its NULL, (2, 1) qty < 10, (5, 3) qty < 20
        assertQuery(query + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        4	3
                        8	6
                        """);
        // l.mode = 'AIR' and p.size <= 10 filter their inputs, the key joins them, each input takes the disjunction of
        // its filters, and the disjunction of the rest filters the joined rows
        assertPlan(query, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Filter
                        predicate: and(l.mode = 'AIR', or(l.qty < 10, l.qty < 20))
                        Scan
                          table: li
                          columns: [id, lk, qty, mode]
                    INNER p
                      keys: [p.pk = l.lk]
                      filter: or(and(p.brand = 'A', l.qty < 10), and(p.brand = 'B', l.qty < 20))
                      Filter
                        predicate: and(p.size <= 10, or(p.brand = 'A', p.brand = 'B'))
                        Scan
                          table: pa
                          columns: [pid, pk, brand, size]
                """);
    }

    @Test
    public void testDerivedFiltersOfEachInputWithoutCommonConjuncts() throws Exception {
        createTables();
        // no conjunct is common, but every branch filters both inputs: (p.pk = 1 AND p.size = 1) OR p.pk = 3 filters
        // pa once and l.lk = 1 OR l.lk = 3 filters li, and the disjunction picks the pairs
        assertQuery("""
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = 1 AND p.size = 1 AND l.lk = 1) OR (p.pk = 3 AND l.lk = 3 AND p.size < l.qty)
                ORDER BY l.id
                """)
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        2	1
                        4	3
                        5	3
                        9	1
                        """);
        assertPlan("SELECT l.id, p.pid FROM li l, pa p WHERE (p.pk = 1 AND p.size = 1 AND l.lk = 1) OR (p.pk = 3 AND l.lk = 3 AND p.size < l.qty)", """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Filter
                        predicate: or(l.lk = 1, l.lk = 3)
                        Scan
                          table: li
                          columns: [id, lk, qty]
                    CROSS p
                      filter: or(and(and(p.pk = 1, p.size = 1), l.lk = 1), and(and(p.pk = 3, l.lk = 3), p.size < l.qty))
                      Filter
                        predicate: or(and(p.pk = 1, p.size = 1), p.pk = 3)
                        Scan
                          table: pa
                          columns: [pid, pk, size]
                """);
    }

    @Test
    public void testLeftJoinDerivesNoFilterOfItsNullExtendedInput() throws Exception {
        createTables();
        // the disjunction implies l.id IS NULL OR l.id = 9 over li, which must not filter li ahead of the LEFT join:
        // that would drop (2, 11) from the join and NULL-extend pid 2, which the first branch would then pass; the
        // second branch drops (2, 11) on its size and the first on its id
        assertQuery("""
                SELECT p.pid, l.id FROM pa p LEFT JOIN li l ON p.pk = l.lk AND l.mode = 'SHIP'
                WHERE (l.id IS NULL AND p.brand = 'A') OR (l.id = 9 AND p.size = 1)
                ORDER BY p.pid
                """)
                .onBothEngines()
                .returns("""
                        pid	id
                        1	9
                        6	null
                        """);
        assertPlan("""
                SELECT p.pid, l.id FROM pa p LEFT JOIN li l ON p.pk = l.lk AND l.mode = 'SHIP'
                WHERE (l.id IS NULL AND p.brand = 'A') OR (l.id = 9 AND p.size = 1)
                """, """
                Project
                  columns: [p.pid, l.id]
                  Join
                    Master p
                      Filter
                        predicate: or(p.brand = 'A', p.size = 1)
                        Scan
                          table: pa
                          columns: [pid, pk, brand, size]
                    LEFT l
                      keys: [l.lk = p.pk]
                      on: l.mode = 'SHIP'
                      filter: or(and(l.id = null, p.brand = 'A'), and(l.id = 9, p.size = 1))
                      Scan
                        table: li
                        columns: [id, lk, mode]
                """);
    }

    @Test
    public void testNullRejectingBranchesTurnTheLeftJoinIntoAnInnerJoinThatTheyFilter() throws Exception {
        createTables();
        // no branch passes a NULL-extended row, so the join is INNER and li takes its derived filter ahead of it
        final String query = """
                SELECT p.pid, l.id FROM pa p LEFT JOIN li l ON p.pk = l.lk
                WHERE (l.id = 2 AND p.brand = 'A') OR (l.id = 9 AND p.size = 1) OR (l.id = 2 AND p.size = 20)
                """;
        assertQuery(query + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        pid	id
                        1	2
                        1	9
                        """);
        assertPlan(query, """
                Project
                  columns: [p.pid, l.id]
                  Join
                    Master p
                      Filter
                        predicate: or(or(p.brand = 'A', p.size = 1), p.size = 20)
                        Scan
                          table: pa
                          columns: [pid, pk, brand, size]
                    INNER l
                      keys: [l.lk = p.pk]
                      filter: or(or(and(l.id = 2, p.brand = 'A'), and(l.id = 9, p.size = 1)), and(l.id = 2, p.size = 20))
                      Filter
                        predicate: or(l.id = 2, l.id = 9)
                        Scan
                          table: li
                          columns: [id, lk]
                """);
    }

    @Test
    public void testJoinsInCteAndUnionBranches() throws Exception {
        createTables();
        // the q19 shape, see testCommonKeyAndFiltersKeyTheJoin, in a CTE and in both branches of a UNION ALL
        assertQuery("""
                WITH j AS (
                    SELECT l.id, p.pid FROM li l, pa p
                    WHERE (p.pk = l.lk AND l.mode = 'AIR' AND p.brand = 'A' AND p.size <= 10 AND l.qty < 10)
                       OR (p.pk = l.lk AND l.mode = 'AIR' AND p.brand = 'B' AND p.size <= 10 AND l.qty < 20)
                )
                SELECT * FROM (
                    SELECT id, pid FROM j
                    UNION ALL
                    SELECT l.id, p.pid FROM li l JOIN pa p ON p.pk = l.lk
                    WHERE (p.brand = 'A' AND l.mode = 'SHIP') OR (p.brand = 'B' AND l.mode = 'SHIP')
                ) ORDER BY id
                """)
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        4	3
                        8	6
                        9	1
                        11	2
                        """);
    }

    @Test
    public void testLatestOnOverTheLeadingInputFiltersItsLatestRowsWithTheFactors() throws Exception {
        execute("CREATE TABLE tq (sym SYMBOL, px INT, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("INSERT INTO tq VALUES ('a', 1, '2024-01-01T00:00:00Z'), ('a', 2, '2024-01-01T00:00:01Z'), ('b', 1, '2024-01-01T00:00:02Z')");
        execute("CREATE TABLE tr (sym SYMBOL, lim INT)");
        execute("INSERT INTO tr VALUES ('a', 1), ('b', 2)");
        // a conjunct over the leading input alone filters its rows before LATEST ON, and the disjunction, which reads
        // both inputs, the joined latest rows after it, and so do its factors: the latest row of a has px 2, which
        // q.px = 1 drops; filtering ahead of LATEST ON would pick a's first row and return it
        assertQuery("""
                SELECT q.sym, q.px FROM tq q JOIN tr r ON q.sym = r.sym
                WHERE (q.px = 1 AND r.lim = 1) OR (q.px = 1 AND r.lim = 2)
                LATEST ON ts PARTITION BY sym
                """)
                .noRandomAccess()
                .onBothEngines()
                .returns("""
                        sym	px
                        b	1
                        """);
        assertPlan("""
                SELECT q.sym, q.px FROM tq q JOIN tr r ON q.sym = r.sym
                WHERE (q.px = 1 AND r.lim = 1) OR (q.px = 1 AND r.lim = 2)
                LATEST ON ts PARTITION BY sym
                """, """
                Project
                  columns: [q.sym, q.px]
                  Join
                    Master q
                      Filter
                        predicate: q.px = 1
                        LatestBy
                          keys: [q.sym]
                          timestamp: #2
                          Scan
                            table: tq
                            columns: [sym, px]
                    INNER r
                      keys: [r.sym = q.sym]
                      Filter
                        predicate: or(r.lim = 1, r.lim = 2)
                        Scan
                          table: tr
                          columns: [sym, lim]
                """);
    }

    @Test
    public void testFallibleConjunctsRunOnlyOnTheRowsTheirBranchesGuard() throws Exception {
        createTables();
        execute("CREATE TABLE ev (id INT, lk INT, v INT)");
        execute("INSERT INTO ev VALUES (1, 1, 5), (2, 1, 50), (3, 3, 7), (4, 3, 60), (5, 4, 2), (6, 4, NULL)");
        // the key leads every branch and factors out; the cast, which 50 and 60 fail, stays in the branches, whose ids
        // guard it
        final String keyFirst = """
                SELECT l.id, p.pid FROM ev l, pa p
                WHERE (p.pk = l.lk AND l.id < 2 AND l.v::DECIMAL(1, 0) > 4)
                   OR (p.pk = l.lk AND l.id IN (3, 5) AND l.v::DECIMAL(1, 0) > 4)
                """;
        assertQuery(keyFirst + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        3	3
                        """);
        assertPlan(keyFirst, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Filter
                        predicate: or(and(l.id < 2, cast(l.v, DECIMAL(1,0)) > DECIMAL(1,0) constant), and(in(l.id, 3, 5), cast(l.v, DECIMAL(1,0)) > DECIMAL(1,0) constant))
                        Scan
                          table: ev
                          columns: [id, lk, v]
                    INNER p
                      keys: [p.pk = l.lk]
                      Scan
                        table: pa
                        columns: [pid, pk]
                """);
        // the key follows the cast: it keys the join, and the branches keep it; the ids alone filter ev ahead of the join
        final String keyLast = """
                SELECT l.id, p.pid FROM ev l, pa p
                WHERE (l.id < 2 AND l.v::DECIMAL(1, 0) > 4 AND p.pk = l.lk)
                   OR (l.id IN (3, 5) AND l.v::DECIMAL(1, 0) > 4 AND p.pk = l.lk)
                """;
        assertQuery(keyLast + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        3	3
                        """);
        assertPlan(keyLast, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Filter
                        predicate: or(l.id < 2, in(l.id, 3, 5))
                        Scan
                          table: ev
                          columns: [id, lk, v]
                    INNER p
                      keys: [p.pk = l.lk]
                      filter: or(and(and(l.id < 2, cast(l.v, DECIMAL(1,0)) > DECIMAL(1,0) constant), p.pk = l.lk), and(and(in(l.id, 3, 5), cast(l.v, DECIMAL(1,0)) > DECIMAL(1,0) constant), p.pk = l.lk))
                      Scan
                        table: pa
                        columns: [pid, pk]
                """);
        // no term guards the cast in the second branch, which reads row 2 there
        assertQuery("""
                SELECT l.id, p.pid FROM ev l, pa p
                WHERE (p.pk = l.lk AND l.id < 2 AND l.v::DECIMAL(1, 0) > 4)
                   OR (p.pk = l.lk AND l.v::DECIMAL(1, 0) > 4 AND l.id = 3)
                """)
                .onBothEngines()
                .failsWith("inconvertible value: 50 [INT -> DECIMAL(1,0)]");
        // a term that does not bind fails the query at its own position
        assertException(
                "SELECT l.id FROM ev l, pa p WHERE (l.id = 1 AND p.pk = l.lk AND l.nosuch = 1) OR (l.id = 3 AND p.pk = l.lk)",
                64,
                "Invalid column: l.nosuch"
        );
    }

    @Test
    public void testUntypedBindVariablesTakeTheirTypesFromTheBranches() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // binding the clause gives $1 and $2 their type, not a trial of the terms, so the key, which follows other
            // terms, stays in the branches as it keys the join
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("""
                    SELECT l.id, p.pid FROM li l, pa p
                    WHERE (p.brand = 'A' AND p.pk = l.lk AND l.qty < $1) OR (p.brand = 'B' AND p.pk = l.lk AND l.qty < $2)
                    ORDER BY l.id
                    """)) {
                Assert.assertEquals(ColumnType.INT, bindVariableService.getFunction(0).getType());
                Assert.assertEquals(ColumnType.INT, bindVariableService.getFunction(1).getType());
                bindVariableService.setInt(0, 10);
                bindVariableService.setInt(1, 20);
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns("""
                        id	pid
                        1	1
                        3	2
                        4	3
                        6	4
                        8	6
                        9	1
                        11	2
                        """);
            }
        });
    }

    @Test
    public void testRestOverOneInputFiltersIt() throws Exception {
        createTables();
        // the key is common, and the rest reads pa alone and filters it
        assertQuery("""
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND p.brand = 'A' AND p.size < 10) OR (p.pk = l.lk AND p.brand = 'B')
                ORDER BY l.id
                """)
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        2	1
                        4	3
                        5	3
                        6	4
                        8	6
                        9	1
                        10	3
                        """);
        assertPlan("""
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND p.brand = 'A' AND p.size < 10) OR (p.pk = l.lk AND p.brand = 'B')
                """, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Scan
                        table: li
                        columns: [id, lk]
                    INNER p
                      keys: [p.pk = l.lk]
                      Filter
                        predicate: or(and(p.brand = 'A', p.size < 10), p.brand = 'B')
                        Scan
                          table: pa
                          columns: [pid, pk, brand, size]
                """);
    }

    @Test
    public void testSubqueryConjunctsStayInTheirBranches() throws Exception {
        createTables();
        // the key factors; the sub-query, whose minimum is 5, stays in its branch: (2, 1), (4, 3), (5, 3) and (6, 4)
        // have qty > 5, and of the B pairs (4, 3) and (6, 4) have qty < 20
        final String query = """
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND l.qty > (SELECT min(qty) FROM li))
                   OR (p.pk = l.lk AND p.brand = 'B' AND l.qty < 20)
                """;
        assertQuery(query + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        id	pid
                        2	1
                        4	3
                        5	3
                        6	4
                        """);
        assertPlan(query, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Scan
                        table: li
                        columns: [id, lk, qty]
                    INNER p
                      keys: [p.pk = l.lk]
                      filter: or(l.qty > (subquery #1), and(p.brand = 'B', l.qty < 20))
                      Scan
                        table: pa
                        columns: [pid, pk, brand]
                Subquery #1:
                Project
                  columns: [min]
                  Aggregate
                    keys: []
                    values: [min(qty) AS min]
                    Scan
                      table: li
                      columns: [qty]
                """);
        // a sub-query that every branch holds stays in each, and binds once per branch: of the pairs with qty > 5,
        // (2, 1) is A, (4, 3), (5, 3) and (6, 4) are B
        final String common = """
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND l.qty > (SELECT min(qty) FROM li) AND p.brand = 'A')
                   OR (p.pk = l.lk AND l.qty > (SELECT min(qty) FROM li) AND p.brand = 'B')
                """;
        assertQuery(common + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        id	pid
                        2	1
                        4	3
                        5	3
                        6	4
                        """);
        assertPlan(common, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Scan
                        table: li
                        columns: [id, lk, qty]
                    INNER p
                      keys: [p.pk = l.lk]
                      filter: or(and(l.qty > (subquery #1), p.brand = 'A'), and(l.qty > (subquery #2), p.brand = 'B'))
                      Filter
                        predicate: or(p.brand = 'A', p.brand = 'B')
                        Scan
                          table: pa
                          columns: [pid, pk, brand]
                Subquery #1:
                Project
                  columns: [min]
                  Aggregate
                    keys: []
                    values: [min(qty) AS min]
                    Scan
                      table: li
                      columns: [qty]
                Subquery #2:
                Project
                  columns: [min]
                  Aggregate
                    keys: []
                    values: [min(qty) AS min]
                    Scan
                      table: li
                      columns: [qty]
                """);
    }

    @Test
    public void testVolatileConjunctsStayInTheirBranches() throws Exception {
        createTables();
        // rnd_int(0, 1, 0) >= 0 always holds and rnd_int(0, 1, 0) * 0 is always 0, but a call of rnd_int() may read a
        // new value: the common key factors, the common call stays in each branch, and only pa gets a derived filter,
        // as li's terms call it
        final String query = """
                SELECT l.id, p.pid FROM li l, pa p
                WHERE (p.pk = l.lk AND rnd_int(0, 1, 0) >= 0 AND p.pid = 1 AND l.qty > rnd_int(0, 1, 0) * 0)
                   OR (p.pk = l.lk AND rnd_int(0, 1, 0) >= 0 AND p.pid = 3 AND l.qty > rnd_int(0, 1, 0) * 0 + 20)
                """;
        assertQuery(query + " ORDER BY l.id")
                .onBothEngines()
                .returns("""
                        id	pid
                        1	1
                        2	1
                        5	3
                        9	1
                        """);
        assertPlan(query, """
                Project
                  columns: [l.id, p.pid]
                  Join
                    Master l
                      Scan
                        table: li
                        columns: [id, lk, qty]
                    INNER p
                      keys: [p.pk = l.lk]
                      filter: or(and(and(rnd_int(0, 1, 0) >= 0, p.pid = 1), l.qty > (rnd_int(0, 1, 0) * 0)), and(and(rnd_int(0, 1, 0) >= 0, p.pid = 3), l.qty > ((rnd_int(0, 1, 0) * 0) + 20)))
                      Filter
                        predicate: or(p.pid = 1, p.pid = 3)
                        Scan
                          table: pa
                          columns: [pid, pk]
                """);
    }

    private void assertPlan(String query, String expectedPlan) throws Exception {
        assertQuery(query).noLeakCheck().assertsLogicalPlan(expectedPlan);
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE pa (pid INT, pk INT, brand SYMBOL, size INT)");
        execute("INSERT INTO pa VALUES (1, 1, 'A', 1), (2, 2, 'A', 20), (3, 3, 'B', 5), (4, 4, 'B', 30), (5, 5, NULL, 5), (6, NULL, 'A', 1)");
        execute("CREATE TABLE li (id INT, lk INT, qty INT, mode SYMBOL)");
        execute("""
                INSERT INTO li VALUES
                    (1, 1, 5, 'AIR'), (2, 1, 15, 'AIR'), (3, 2, 5, 'AIR'), (4, 3, 15, 'AIR'), (5, 3, 25, 'AIR'),
                    (6, 4, 15, 'AIR'), (7, 5, 5, 'AIR'), (8, NULL, 5, 'AIR'), (9, 1, 5, 'SHIP'), (10, 3, NULL, 'AIR'),
                    (11, 2, 5, 'SHIP')
                """);
    }
}
