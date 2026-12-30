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

import io.questdb.Metrics;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Correlated scalar sub-queries that WHERE reads as values, such as {@code x < (SELECT max(b) FROM u WHERE u.a = t.a)}.
 * The block joins each one as a dependent LEFT step, as {@code LEFT JOIN LATERAL (...) ON true} would, and WHERE reads
 * the value from the step's column; decorrelation then turns the step into a join to the grouped sub-query. Both
 * engines run them.
 * <p>
 * DuckDB is the oracle of these expectations. QuestDB compares NULL equal to NULL, so a correlated equality matches a
 * NULL key to NULL, where DuckDB matches none; the tests note each result where the two differ.
 */
public class CorrelatedScalarSubqueryTest extends AbstractCairoTest {
    private static final String T = """
            CREATE TABLE t (id INT, a INT, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY""";
    private static final String T_ROWS = """
            INSERT INTO t VALUES
                (1, 1, 'x', 'x', '2024-01-01'),
                (2, 2, 'y', 'y', '2024-01-02'),
                (3, 3, 'z', 'z', '2024-01-03'),
                (4, NULL, NULL, NULL, '2024-01-04'),
                (5, 1, 'x', 'x', '2024-01-05')""";
    private static final String U = "CREATE TABLE u (a INT, s SYMBOL, v VARCHAR, b INT, d DECIMAL(10,2), uts TIMESTAMP)";
    private static final String U_ROWS = """
            INSERT INTO u VALUES
                (1, 'x', 'x', 10, 1.25m, '2024-01-01T12:00:00'),
                (1, 'x', 'x', 11, 2.50m, '2024-01-06'),
                (3, 'w', 'w', 99, 9.99m, '2024-01-02'),
                (NULL, NULL, NULL, 0, NULL, NULL)""";

    @Test
    public void testAggregateAsKeyAndResidual() throws Exception {
        // a correlated equality groups the sub-query by its key, a correlated inequality keeps the outer rows as a
        // residual; QuestDB counts NULL <> 1 as true where DuckDB does not, which changes no row here
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE (SELECT sum(b) FROM u WHERE u.a = t.a) > (SELECT count() FROM u WHERE u.a <> t.a) ORDER BY id", """
                    id
                    1
                    3
                    5
                    """);
            assertRows("SELECT id FROM t WHERE id = (SELECT min(a) FROM u WHERE u.b > t.id * 3) ORDER BY id", """
                    id
                    1
                    """);
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        // new values of the bind variables of the block and of the sub-query change the rows of a compiled query
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT id FROM t WHERE id * $1 < (SELECT max(b) FROM u WHERE u.a = t.a AND u.b < $2) ORDER BY id";
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            bindVariableService.setInt(1, 100);
            assertRows(sql, """
                    id
                    1
                    3
                    """);
            // no b of key 3 is below 11, and 2 * 5 does not undercut 10
            bindVariableService.setInt(0, 2);
            bindVariableService.setInt(1, 11);
            assertRows(sql, """
                    id
                    1
                    """);
        });
    }

    @Test
    public void testCaseAndDisjunction() throws Exception {
        // the value joins below the whole of WHERE, so a disjunction and a CASE arm read it as any column
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE id = 2 OR id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    2
                    3
                    """);
            assertRows("SELECT id FROM t WHERE CASE WHEN id > 2 THEN (SELECT max(b) FROM u WHERE u.a = t.a) ELSE 0 END > 50 ORDER BY id", """
                    id
                    3
                    """);
        });
    }

    @Test
    public void testContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertRows("WITH c AS (SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a)) SELECT * FROM c ORDER BY id", """
                    id
                    1
                    3
                    """);
            assertQuery("SELECT * FROM (SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a)) ORDER BY id DESC LIMIT 1")
                    .expectSize()
                    .returns("""
                            id
                            3
                            """);
            assertQuery("SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a) ORDER BY id LIMIT -1")
                    .expectSize()
                    .returns("""
                            id
                            3
                            """);
            assertQuery("SELECT count() FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
            // DuckDB adds no 104, as its count for the NULL key of t is 0
            assertRows("""
                    SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a)
                    UNION ALL
                    SELECT id + 100 FROM t WHERE (SELECT count() FROM u WHERE u.a = t.a) = 1
                    ORDER BY 1""", """
                    id
                    1
                    3
                    103
                    104
                    """);
            assertQuery("SELECT id, row_number() OVER (ORDER BY id DESC) rn FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a) ORDER BY id")
                    .expectSize()
                    .returns("""
                            id\trn
                            1\t2
                            3\t1
                            """);
            assertQuery("SELECT ts, count() FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a) SAMPLE BY 1d")
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tcount
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t1
                            """);
            // a correlated HAVING spelled as WHERE over the grouped rows; DuckDB keeps no NULL group
            assertRows("SELECT * FROM (SELECT a, count() c FROM t GROUP BY a) g WHERE c <= (SELECT count() FROM u WHERE u.a = g.a) ORDER BY a", """
                    a\tc
                    null\t1
                    1\t2
                    3\t1
                    """);
        });
    }

    @Test
    public void testCountBug() throws Exception {
        // a key without rows in the sub-query reads count() as 0 and any other aggregate as NULL; DuckDB keeps 2, 4 for
        // both, as its NULL key matches no row of u
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE (SELECT count() FROM u WHERE u.a = t.a) = 0 ORDER BY id", """
                    id
                    2
                    """);
            assertRows("SELECT id FROM t WHERE (SELECT max(b) FROM u WHERE u.a = t.a) IS NULL ORDER BY id", """
                    id
                    2
                    """);
        });
    }

    @Test
    public void testEmptySubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE e (a INT, b INT)");
            assertRows("SELECT id FROM t WHERE (SELECT count() FROM e WHERE e.a = t.a) = 0 ORDER BY id", """
                    id
                    1
                    2
                    3
                    4
                    5
                    """);
            assertRows("SELECT id FROM t WHERE (SELECT max(b) FROM e WHERE e.a = t.a) IS NULL ORDER BY id", """
                    id
                    1
                    2
                    3
                    4
                    5
                    """);
            assertRows("SELECT id FROM t WHERE id < (SELECT max(b) FROM e WHERE e.a = t.a) ORDER BY id", """
                    id
                    """);
        });
    }

    @Test
    public void testEqualityBecomesJoinKey() throws Exception {
        // the value is the key of an equality, which joins on it as on the correlation key
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a = (SELECT min(a) FROM u WHERE u.b > t.id) ORDER BY id", """
                    id
                    1
                    5
                    """);
            assertPlan("SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a)", """
                    QUERY PLAN
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |* 1 | └─Filter               |       |       1 |
                    |* 2 |   └─Hash Join          |       |       1 |
                    |  3 |     ├─Table Scan       | t     |       1 |
                    |  4 |     └─Hash Build       |       |       1 |
                    |  5 |       └─Projection     |       |       1 |
                    |  6 |         └─Group By     |       |       1 |
                    |  7 |           └─Table Scan | u     |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [t.id]
                      1 - filter: t.id * 5 < _xQdbA1.max
                      2 - condition: t.a = _xQdbA1.__qdb_outer_ref__0_a
                      5 - columns: [max, __qdb_outer_ref__0_a]
                      6 - keys: [a AS __qdb_outer_ref__0_a]
                          values: [max(b)]
                    """);
        });
    }

    @Test
    public void testScaledAggregateJoinsInner() throws Exception {
        // a constant times an aggregate is NULL over no rows as the aggregate is, so the value needs no restoring over
        // the join, and the comparison that drops NULL makes the join INNER, as TPC-H q17 has it
        assertMemoryLeak(() -> {
            createTables();
            final String plan = batchPlan("SELECT id FROM t WHERE id * 1.0m < (SELECT 0.5m * sum(d) FROM u WHERE u.a = t.a)");
            TestUtils.assertContains(plan, "Hash Join");
            Assert.assertFalse(plan, plan.contains("Left"));
            Assert.assertFalse(plan, plan.contains("__qdb_count_carrier__"));
            // a count is 0 over no rows, which the join restores: 2 exceeds twice the 0 rows of its key
            TestUtils.assertContains(batchPlan("SELECT id FROM t WHERE id > 2 * (SELECT count() FROM u WHERE u.a = t.a)"), "Hash Left Join");
            assertRows("SELECT id FROM t WHERE id > 2 * (SELECT count() FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    2
                    3
                    4
                    5
                    """);
        });
    }

    @Test
    public void testErrors() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            for (QueryEngine engine : QueryEngine.values()) {
                sqlExecutionContext.setQueryEngine(engine);
                try {
                    assertException(
                            "SELECT id FROM t WHERE id < (SELECT b FROM u WHERE u.a = t.a)",
                            29,
                            "correlated scalar sub-query must return at most one row: aggregate without GROUP BY or LIMIT 1"
                    );
                    assertException(
                            "SELECT id FROM t WHERE id < (SELECT max(b) FROM u WHERE u.a = t.a GROUP BY s)",
                            29,
                            "correlated scalar sub-query must return at most one row: aggregate without GROUP BY or LIMIT 1"
                    );
                    assertException(
                            "SELECT id FROM t WHERE id < (SELECT max(b), min(b) FROM u WHERE u.a = t.a)",
                            29,
                            "select must provide exactly one column"
                    );
                    assertException(
                            "SELECT id FROM t WHERE id < (SELECT max(b) OVER () FROM u WHERE u.a = t.a LIMIT 1)",
                            29,
                            "window functions are not supported in a correlated scalar sub-query"
                    );
                    // an uncorrelated sub-query keeps its runtime check of its row count
                    assertException(
                            "SELECT id FROM t WHERE id < (SELECT b FROM u)",
                            29,
                            "scalar sub-query returned more than one row"
                    );
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
            // the tables still serve queries after the errors
            assertRows("SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    3
                    """);
        });
    }

    @Test
    public void testJoinBlock() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE w (id INT, x INT)");
            execute("INSERT INTO w VALUES (1, 5), (2, 50), (3, 50), (5, 10)");
            // DuckDB keeps 1, 3, 5, as its join matches no NULL key
            assertRows("SELECT t.id FROM t, u WHERE t.a = u.a AND u.b >= (SELECT max(b) FROM u u2 WHERE u2.a = t.a) ORDER BY t.id", """
                    id
                    1
                    3
                    4
                    5
                    """);
            // the sub-query correlates with both inputs of the join
            assertRows("SELECT t.id FROM t JOIN w ON t.id = w.id WHERE (SELECT count() FROM u WHERE u.a = t.a AND u.b > w.x) >= 1 ORDER BY t.id", """
                    id
                    1
                    3
                    5
                    """);
            assertRows("SELECT t.id, w.x FROM t LEFT JOIN w ON t.id = w.id WHERE coalesce(w.x, 0) < (SELECT max(b) FROM u WHERE u.a = t.a) ORDER BY t.id", """
                    id\tx
                    1\t5
                    3\t50
                    5\t10
                    """);
        });
    }

    @Test
    public void testLimitOne() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE id < (SELECT b FROM u WHERE u.a = t.a ORDER BY b DESC LIMIT 1) ORDER BY id", """
                    id
                    1
                    3
                    5
                    """);
        });
    }

    @Test
    public void testNested() throws Exception {
        // a sub-query that correlates with the block two levels up, inside a sub-query that correlates with it as well
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE id < (SELECT max(b) FROM u WHERE u.a = t.a AND u.b < (SELECT max(b) FROM u u3 WHERE u3.a = t.a)) ORDER BY id", """
                    id
                    1
                    5
                    """);
        });
    }

    @Test
    public void testNestedInSubqueryPredicate() throws Exception {
        // only the batch engine joins the IN and EXISTS predicates whose sub-queries read the correlated values;
        // DuckDB keeps 1, 3, 5 for both, as its NULL key matches no row
        assertMemoryLeak(() -> {
            createTables();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT id FROM t WHERE a IN (SELECT a FROM u WHERE b >= (SELECT max(b) FROM u u2 WHERE u2.a = u.a)) ORDER BY id")
                        .noRandomAccess()
                        .returns("""
                                id
                                1
                                3
                                4
                                5
                                """);
                assertQuery("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.b = (SELECT max(b) FROM u u2 WHERE u2.a = t.a)) ORDER BY id")
                        .noRandomAccess()
                        .returns("""
                                id
                                1
                                3
                                4
                                5
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testParallel() throws Exception {
        // the drivers of pt against the LATERAL spelling of the same sub-queries, and against a join to the grouped
        // keys written by hand
        final TestWorkerPool pool = new TestWorkerPool("correlated-scalar", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pt AS (SELECT x id, (x % 1_000)::INT k, timestamp_sequence('2024-01-01', 60_000_000) ts "
                    + "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE pu AS (SELECT (x % 700)::INT k, x b FROM long_sequence(3_000))", context);
            final QueryEngine previous = context.getQueryEngine();
            try {
                for (QueryEngine queryEngine : QueryEngine.values()) {
                    context.setQueryEngine(queryEngine);
                    TestUtils.assertSqlCursors(compiler, context,
                            "SELECT id FROM pt LEFT JOIN LATERAL (SELECT max(b) m FROM pu WHERE pu.k = pt.k) s ON true WHERE id % 4_000 < s.m ORDER BY id",
                            "SELECT id FROM pt WHERE id % 4_000 < (SELECT max(b) FROM pu WHERE pu.k = pt.k) ORDER BY id", LOG);
                    TestUtils.assertSqlCursors(compiler, context,
                            "SELECT pt.id FROM pt JOIN (SELECT k, max(b) m FROM pu GROUP BY k) g ON pt.k = g.k WHERE pt.id % 4_000 < g.m ORDER BY pt.id",
                            "SELECT id FROM pt WHERE id % 4_000 < (SELECT max(b) FROM pu WHERE pu.k = pt.k) ORDER BY id", LOG);
                    // the keys of pt from 700 on have no rows in pu, and count them as 0
                    TestUtils.assertSqlCursors(compiler, context,
                            "SELECT id FROM pt WHERE k >= 700 ORDER BY id",
                            "SELECT id FROM pt WHERE (SELECT count() FROM pu WHERE pu.k = pt.k) = 0 ORDER BY id", LOG);
                }
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertContains(explain(compiler, context, "SELECT id FROM pt WHERE id % 4_000 < (SELECT max(b) FROM pu WHERE pu.k = pt.k)"),
                        "Hash Join");
            } finally {
                context.setQueryEngine(previous);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSingleSource() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // DuckDB agrees: the NULL key of t reads 0 here, which 20 does not undercut
            assertRows("SELECT id FROM t WHERE id * 5 < (SELECT max(b) FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    3
                    """);
            assertRows("SELECT id FROM t WHERE (SELECT avg(b) FROM u WHERE u.a = t.a) > 10 ORDER BY id", """
                    id
                    1
                    3
                    5
                    """);
        });
    }

    @Test
    public void testTypes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // SYMBOL keys of two symbol tables
            assertRows("SELECT id FROM t WHERE id < (SELECT max(b) FROM u WHERE u.s = t.s) ORDER BY id", """
                    id
                    1
                    5
                    """);
            // a VARCHAR value; DuckDB keeps 1, 5, as NULL equals no NULL there
            assertRows("SELECT id FROM t WHERE v = (SELECT v FROM u WHERE u.a = t.a ORDER BY b LIMIT 1) ORDER BY id", """
                    id
                    1
                    4
                    5
                    """);
            // a VARCHAR key
            assertRows("SELECT id FROM t WHERE (SELECT count() FROM u WHERE u.v = t.v) = 2 ORDER BY id", """
                    id
                    1
                    5
                    """);
            // a TIMESTAMP value
            assertRows("SELECT id FROM t WHERE ts < (SELECT max(uts) FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    5
                    """);
            // a DECIMAL value scaled by a DECIMAL constant, as TPC-H q17 has it: 1.875 for key 1, 4.995 for key 3
            assertRows("SELECT id FROM t WHERE id * 1.0m < (SELECT 0.5m * sum(d) FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    3
                    """);
        });
    }

    @Test
    public void testUncorrelatedPlanUnchanged() throws Exception {
        // an uncorrelated sub-query stays a sub-query that runs once, which no join reads
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE id * 20 < (SELECT max(b) FROM u) ORDER BY id", """
                    id
                    1
                    2
                    3
                    4
                    """);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertPlan("SELECT id FROM t WHERE id < (SELECT max(b) FROM u)", """
                        QUERY PLAN
                        -------------------------------------------
                        | Id | Operation        | Table | Workers |
                        -------------------------------------------
                        |* 0 | Table Scan       | t     |       1 |
                        |  1 | └─Subquery #1    |       |       1 |
                        |  2 |   └─Group By     |       |       1 |
                        |  3 |     └─Table Scan | u     |       1 |
                        -------------------------------------------
                        
                          0 - filter: id < (subquery #1)
                          2 - values: [max(b)]
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private static void assertPlan(String sql, String expected) throws Exception {
        TestUtils.assertEquals(expected, batchPlan(sql));
    }

    private static String batchPlan(String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static void createTables() throws Exception {
        execute(T);
        execute(T_ROWS);
        execute(U);
        execute(U_ROWS);
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private void assertRows(String sql, String expected) throws Exception {
        assertQuery(sql).returns(expected);
    }
}
