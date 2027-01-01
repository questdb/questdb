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

import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * Binds sub-queries in the middle of the block state of the query that contains them, so a sub-query that bound
 * with the scope of its container would corrupt the container's result.
 */
public class BindScopeNestingTest extends AbstractCairoTest {

    @Test
    public void testDerivedEqualityAfterScalarSubquery() throws Exception {
        assertDerivedEquality("""
                SELECT a.id, a.val FROM outer_t a JOIN outer_t b ON a.id = b.id
                WHERE a.val >= (SELECT min(a.val) FROM inner_t a JOIN inner_t b ON a.id = b.id) AND a.id = a.val
                ORDER BY a.id
                """);
    }

    @Test
    public void testDerivedEqualityBeforeScalarSubquery() throws Exception {
        assertDerivedEquality("""
                SELECT a.id, a.val FROM outer_t a JOIN outer_t b ON a.id = b.id
                WHERE a.id = a.val AND a.val >= (SELECT min(a.val) FROM inner_t a JOIN inner_t b ON a.id = b.id)
                ORDER BY a.id
                """);
    }

    @Test
    public void testDerivedEqualityBeforeScalarSubqueryWithOtherAliases() throws Exception {
        assertDerivedEquality("""
                SELECT a.id, a.val FROM outer_t a JOIN outer_t b ON a.id = b.id
                WHERE a.id = a.val AND a.val >= (SELECT min(u.val) FROM inner_t u JOIN inner_t v ON u.id = v.id)
                ORDER BY a.id
                """);
    }

    @Test
    public void testDerivedEqualityInsideCorrelatedLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, val INT)");
            execute("INSERT INTO outer_t VALUES (1, 1), (2, 20), (3, 3)");
            execute("CREATE TABLE inner_t (id INT, val INT)");
            execute("INSERT INTO inner_t VALUES (5, 1), (2, 2)");
            assertQuery("""
                    SELECT a.id, l.m
                    FROM outer_t a
                    CROSS JOIN LATERAL (
                        SELECT max(x.val) m FROM outer_t x JOIN outer_t y ON x.id = y.id
                        WHERE x.id = x.val AND x.val >= (SELECT min(a.val) FROM inner_t a JOIN inner_t b ON a.id = b.id) AND x.id <= a.id
                    ) l
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tm
                            1\t1
                            2\t1
                            3\t3
                            """);
        });
    }

    @Test
    public void testGroupedSubqueryInsideAggregateArgument() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT k, sum(CASE WHEN v > (SELECT count() FROM (SELECT u.k FROM u JOIN t ON u.k = t.k GROUP BY u.k)) THEN v ELSE 0 END) s
                    FROM t
                    ORDER BY k
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ts
                            a\t3
                            b\t4
                            """);
        });
    }

    @Test
    public void testLateralBodyHoldsSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, l.c
                    FROM u a
                    CROSS JOIN LATERAL (SELECT count() c FROM t WHERE t.k = a.k AND t.v > (SELECT min(v) FROM t)) l
                    ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            a\t1
                            b\t2
                            """);
        });
    }

    @Test
    public void testLateralInsideSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT k, v
                    FROM t
                    WHERE v * 5 = (SELECT max(l.w) FROM u a CROSS JOIN LATERAL (SELECT w FROM u b WHERE b.k = a.k AND b.w > 15) l)
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            b\t4
                            """);
        });
    }

    @Test
    public void testOuterScopeDoesNotLeakIntoViewsCtesOrHavingAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, sym SYMBOL, volume LONG)");
            execute("INSERT INTO orders VALUES (1, 'A', 100), (2, 'A', 2), (3, 'B', 1)");
            execute("CREATE TABLE trades (id INT, sym SYMBOL, price LONG)");
            execute("INSERT INTO trades VALUES (1, 'A', 3), (2, 'A', 4), (3, 'B', 2)");
            execute("CREATE VIEW active AS (SELECT sym, sum(price) volume FROM trades GROUP BY sym HAVING volume > 5)");

            // 1. View with HAVING alias shadowed by outer column `orders.volume`:
            // active produces only ('A', 7); orders.volume must NOT leak into active's HAVING.
            final String viewInSql = "SELECT id, sym, volume FROM orders WHERE sym IN (SELECT sym FROM active) ORDER BY id";
            final String expectedActiveOrders = """
                    id\tsym\tvolume
                    1\tA\t100
                    2\tA\t2
                    """;
            assertBothEngines(viewInSql, expectedActiveOrders);

            final String viewScalarSql = "SELECT id, sym, volume FROM orders WHERE id <= (SELECT count() FROM active) ORDER BY id";
            assertBothEngines(viewScalarSql, """
                    id\tsym\tvolume
                    1\tA\t100
                    """);

            // Correlated EXISTS referencing view: outer orders is visible in EXISTS WHERE,
            // but must NOT leak into the view's own HAVING clause.
            assertBatchOnly(
                    "SELECT id, sym, volume FROM orders WHERE EXISTS (SELECT 1 FROM active WHERE active.sym = orders.sym) ORDER BY id",
                    expectedActiveOrders
            );

            // 2. Outer WITH CTE with HAVING alias shadowed by outer column `orders.volume`.
            final String outerCteSql = """
                    WITH active_cte AS (SELECT sym, sum(price) volume FROM trades GROUP BY sym HAVING volume > 5)
                    SELECT id, sym, volume FROM orders WHERE id < (SELECT max(volume) FROM active_cte) ORDER BY id
                    """;
            assertBothEngines(outerCteSql, """
                    id\tsym\tvolume
                    1\tA\t100
                    2\tA\t2
                    3\tB\t1
                    """);

            // 3. Direct WHERE scalar subquery and derived table with HAVING alias shadowed by outer column.
            final String directHavingSql = """
                    SELECT id, volume FROM orders
                    WHERE id < (SELECT sum(price) volume FROM trades GROUP BY sym HAVING volume > 5 ORDER BY volume LIMIT 1)
                    ORDER BY id
                    """;
            assertBothEngines(directHavingSql, """
                    id\tvolume
                    1\t100
                    2\t2
                    3\t1
                    """);

            final String derivedHavingSql = """
                    SELECT id, volume FROM orders
                    WHERE id < (SELECT max(volume) FROM (SELECT sym, sum(price) volume FROM trades GROUP BY sym HAVING volume > 5))
                    ORDER BY id
                    """;
            assertBothEngines(derivedHavingSql, """
                    id\tvolume
                    1\t100
                    2\t2
                    3\t1
                    """);

            assertBatchOnly(
                    "SELECT id, volume FROM orders WHERE EXISTS (SELECT sym, sum(price) volume FROM trades GROUP BY sym HAVING volume > 5) ORDER BY id",
                    """
                            id\tvolume
                            1\t100
                            2\t2
                            3\t1
                            """
            );

            // 4. Outer WITH CTE referencing a column that exists only on the outer table MUST fail.
            final String badOuterCteScalar = """
                    WITH bad_cte AS (SELECT price FROM trades WHERE volume > 1)
                    SELECT id FROM orders WHERE id < (SELECT max(price) FROM bad_cte)
                    """;
            final int badScalarPos = badOuterCteScalar.indexOf("volume");
            assertQuery(badOuterCteScalar).withQueryEngine(QueryEngine.LEGACY).noLeakCheck().fails(badScalarPos, "Invalid column: volume");
            assertQuery(badOuterCteScalar).withQueryEngine(QueryEngine.BATCH).noLeakCheck().fails(badScalarPos, "Invalid column: volume");

            final String badOuterCteExists = """
                    WITH bad_cte AS (SELECT price FROM trades WHERE volume > 1)
                    SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM bad_cte)
                    """;
            assertQuery(badOuterCteExists).withQueryEngine(QueryEngine.BATCH).noLeakCheck().fails(badOuterCteExists.indexOf("volume"), "Invalid column: volume");

            // 5. View whose column was dropped from its base table MUST fail instead of reading an outer column of the same name.
            execute("CREATE TABLE base_v (id INT, secret INT)");
            execute("INSERT INTO base_v VALUES (1, 10)");
            execute("CREATE VIEW v_drop AS (SELECT id, secret FROM base_v)");
            execute("ALTER TABLE base_v DROP COLUMN secret");
            execute("CREATE TABLE outer_s (id INT, secret INT)");
            execute("INSERT INTO outer_s VALUES (1, 999)");
            final String invalidViewSql = "SELECT id FROM outer_s WHERE id < (SELECT max(secret) FROM v_drop)";
            assertQuery(invalidViewSql).withQueryEngine(QueryEngine.LEGACY).noLeakCheck().failsWith("Invalid column: secret");
            assertQuery(invalidViewSql).withQueryEngine(QueryEngine.BATCH).noLeakCheck().failsWith("Invalid column: secret");

            // 6. Inner WITH CTE declared INSIDE a correlated subquery MUST still see the enclosing outer table.
            assertBatchOnly("""
                    SELECT o.id FROM orders o
                    WHERE o.volume > (
                        WITH c AS (SELECT t.price FROM trades t WHERE t.sym = o.sym)
                        SELECT sum(price) FROM c
                    )
                    ORDER BY o.id
                    """, """
                    id
                    1
                    """);

            // Same-name inner CTE shadowing an outer CTE still correlates with the outer table.
            assertBatchOnly("""
                    WITH c AS (SELECT price FROM trades WHERE price > 100)
                    SELECT o.id FROM orders o
                    WHERE o.volume > (
                        WITH c AS (SELECT t.price FROM trades t WHERE t.sym = o.sym)
                        SELECT sum(price) FROM c
                    )
                    ORDER BY o.id
                    """, """
                    id
                    1
                    """);

            // 7. Genuine LATERAL join still sees outer columns (including inside HAVING) and isolates outer CTE bodies.
            assertBothEngines("""
                    SELECT o.id, l.total
                    FROM orders o
                    CROSS JOIN LATERAL (
                        SELECT sum(t.price) total FROM trades t WHERE t.sym = o.sym HAVING sum(t.price) > o.volume - 95
                    ) l
                    ORDER BY o.id
                    """, """
                    id\ttotal
                    1\t7
                    2\t7
                    3\t2
                    """);

            assertBothEngines("""
                    WITH active_cte AS (SELECT sym, sum(price) volume FROM trades GROUP BY sym HAVING volume > 5)
                    SELECT o.id, l.volume
                    FROM orders o
                    CROSS JOIN LATERAL (SELECT c.volume FROM active_cte c WHERE c.sym = o.sym) l
                    ORDER BY o.id
                    """, """
                    id\tvolume
                    1\t7
                    2\t7
                    """);

            // Inner CTE declared inside a LATERAL body still correlates with the LATERAL's outer table.
            assertBothEngines("""
                    SELECT o.id, l.total
                    FROM orders o
                    CROSS JOIN LATERAL (
                        WITH inner_c AS (SELECT t.price FROM trades t WHERE t.sym = o.sym)
                        SELECT sum(price) total FROM inner_c
                    ) l
                    ORDER BY o.id
                    """, """
                    id\ttotal
                    1\t7
                    2\t7
                    3\t2
                    """);

            // Deeply nested subquery referencing an outer CTE still hides all intermediate outer scopes.
            final String deepOuterCteSql = """
                    WITH bad_cte AS (SELECT price FROM trades WHERE volume > 1)
                    SELECT o.id FROM orders o
                    WHERE EXISTS (SELECT 1 FROM trades t WHERE EXISTS (SELECT 1 FROM bad_cte))
                    """;
            assertQuery(deepOuterCteSql).withQueryEngine(QueryEngine.BATCH).noLeakCheck().fails(deepOuterCteSql.indexOf("volume"), "Invalid column: volume");
        });
    }

    @Test
    public void testPivotOverJoinFilteredBySubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT * FROM (
                        SELECT t.k, t.v FROM t JOIN u ON t.k = u.k
                        WHERE t.v > (SELECT min(t2.v) FROM t t2 JOIN u u2 ON t2.k = u2.k WHERE u2.w > 5)
                    ) PIVOT (sum(v) FOR k IN (SELECT DISTINCT k FROM u WHERE w >= (SELECT min(w) FROM u) ORDER BY k))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            3\t6
                            """);
        });
    }

    @Test
    public void testSubqueryInsideGroupedOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT k, sum(v) s
                    FROM t
                    ORDER BY CASE WHEN sum(v) * 4 > (SELECT max(m) FROM (SELECT k, max(w) m FROM u ORDER BY m DESC)) THEN 0 ELSE 1 END, k
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ts
                            b\t6
                            a\t4
                            """);
        });
    }

    @Test
    public void testSubqueryInsideQualifiedProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, b.k, CASE WHEN a.v < (SELECT count() FROM t x JOIN u y ON x.k = y.k) THEN a.v ELSE 0 END c
                    FROM t a
                    JOIN u b ON a.k = b.k
                    ORDER BY a.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tk1\tc
                            a\ta\t1
                            b\tb\t2
                            a\ta\t3
                            b\tb\t0
                            """);
        });
    }

    @Test
    public void testSubqueryInsideWindowArgument() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT v, sum(CASE WHEN v < (SELECT min(w) FROM u) THEN v ELSE 0 END) OVER (ORDER BY ts) cs
                    FROM t
                    ORDER BY ts
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            v\tcs
                            1\t1.0
                            2\t3.0
                            3\t6.0
                            4\t10.0
                            """);
        });
    }

    @Test
    public void testWindowedSubqueryInsideWindowedProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT v, row_number() OVER (ORDER BY ts) rn,
                           CASE WHEN v <= (SELECT max(r) FROM (SELECT row_number() OVER (PARTITION BY k ORDER BY w) r FROM u)) THEN 'x' ELSE 'y' END f,
                           sum(v) OVER () total
                    FROM t
                    ORDER BY ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\trn\tf\ttotal
                            1\t1\tx\t10.0
                            2\t2\ty\t10.0
                            3\t3\ty\t10.0
                            4\t4\ty\t10.0
                            """);
        });
    }

    private static void createTables() throws SqlException {
        execute("CREATE TABLE t (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('a', 1, '2024-01-01T00:00:00.000000Z'),
                ('b', 2, '2024-01-01T01:00:00.000000Z'),
                ('a', 3, '2024-01-01T02:00:00.000000Z'),
                ('b', 4, '2024-01-01T03:00:00.000000Z')
                """);
        execute("CREATE TABLE u (k SYMBOL, w INT)");
        execute("INSERT INTO u VALUES ('a', 10), ('b', 20)");
    }

    private void assertBatchOnly(String query, String expected) throws Exception {
        assertQuery(query).withQueryEngine(QueryEngine.BATCH).noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected);
    }

    private void assertBothEngines(String query, String expected) throws Exception {
        assertQuery(query).withQueryEngine(QueryEngine.LEGACY).noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected);
        assertQuery(query).withQueryEngine(QueryEngine.BATCH).noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected);
    }

    private void assertDerivedEquality(String query) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, val INT)");
            execute("INSERT INTO outer_t VALUES (1, 1), (2, 20), (3, 3)");
            execute("CREATE TABLE inner_t (id INT, val INT)");
            execute("INSERT INTO inner_t VALUES (5, 1), (2, 2)");
            assertQuery(query)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t1
                            3\t3
                            """);
        });
    }
}
