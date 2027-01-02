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

import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.str.Sinkable;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * HAVING filters the groups of an aggregation. The expected rows come from DuckDB over the same data.
 */
public class HavingTest extends AbstractCairoTest {
    private static final String DDL = """
            CREATE TABLE t (k SYMBOL, s VARCHAR, v INT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY""";
    private static final String ROWS = """
            INSERT INTO t VALUES
                ('a', 'a', 1, 1.5, '2024-01-01T00:00:00.000000Z'),
                ('a', 'a', 2, 2.5, '2024-01-01T01:00:00.000000Z'),
                ('b', 'b', 10, 10.0, '2024-01-01T02:00:00.000000Z'),
                ('c', 'c', 5, 5.0, '2024-01-02T00:00:00.000000Z'),
                ('c', 'c', 6, 6.0, '2024-01-02T01:00:00.000000Z'),
                (NULL, NULL, 7, 7.0, '2024-01-02T02:00:00.000000Z')""";

    @Test
    public void testAggregateInSelectAndHaving() throws Exception {
        assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 5 ORDER BY k NULLS FIRST")
                .ddl(DDL, ROWS)
                .returns("""
                        k\ts
                        \t7
                        b\t10
                        c\t11
                        """);
    }

    @Test
    public void testAggregateOnlyInHaving() throws Exception {
        assertQuery("SELECT k FROM t GROUP BY k HAVING count(*) > 1 ORDER BY k")
                .ddl(DDL, ROWS)
                .returns("""
                        k
                        a
                        c
                        """);
    }

    @Test
    public void testBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            bindVariableService.clear();
            bindVariableService.setLong(0, 9);
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > $1 ORDER BY k")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            b\t10
                            c\t11
                            """);
            bindVariableService.setLong(0, 10);
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > $1 ORDER BY k")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            c\t11
                            """);
        });
    }

    @Test
    public void testConjunctionAndDisjunction() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            // unlike in DuckDB, NULL <> 'c' holds in QuestDB, as it does in WHERE, so the NULL group stays
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 5 AND k <> 'c' ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            \t7
                            b\t10
                            """);
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 5 OR k = 'a' ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            \t7
                            a\t3
                            b\t10
                            c\t11
                            """);
        });
    }

    @Test
    public void testDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            // the grouping key is not projected, so DISTINCT reads the counts of the groups HAVING keeps
            assertQuery("SELECT DISTINCT count(*) c FROM t GROUP BY k HAVING count(*) > 1 ORDER BY c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c
                            2
                            """);
            // the projection is the tuple of the groups, so DISTINCT reads the groups HAVING keeps
            assertQuery("SELECT DISTINCT k, count(*) c FROM t GROUP BY k HAVING count(*) > 1 ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            a\t2
                            c\t2
                            """);
        });
    }

    @Test
    public void testDuplicateRowsOfShorthandSubquery() throws Exception {
        // the shorthand sub-query (u HAVING ...) groups by its implicit keys, every column of u, so it keeps HAVING
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (x INT)");
            execute("INSERT INTO u VALUES (1), (1), (2), (3), (3), (3)");
            assertQuery("SELECT * FROM (u HAVING count() > 1) ORDER BY x")
                    .noLeakCheck()
                    .returns("""
                            x
                            1
                            3
                            """);
            // without HAVING, the shorthand collapses into the table it reads
            assertQuery("SELECT count() FROM (u)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            6
                            """);
        });
    }

    @Test
    public void testFilterRunsAboveTheAggregate() throws Exception {
        assertQuery("SELECT k FROM t GROUP BY k HAVING count(*) > 1")
                .ddl(DDL, ROWS)
                .withBatchPlan("""
                        -------------------------------------------
                        | Id | Operation        | Table | Workers |
                        -------------------------------------------
                        |  0 | Projection       |       |       1 |
                        |* 1 | └─Filter         |       |       1 |
                        |  2 |   └─Group By     |       |       1 |
                        |  3 |     └─Table Scan | t     |       1 |
                        -------------------------------------------
                        
                          0 - columns: [k]
                          1 - filter: count > 1
                          2 - keys: [k]
                              values: [count()]
                        """)
                .assertsPlan("""
                        SelectedRecord
                            Filter filter: 1<count
                                GroupBy vectorized: true workers: 1
                                  keys: [k]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                        """);
    }

    @Test
    public void testGroupKeyInHaving() throws Exception {
        assertQuery("SELECT k, count(*) c FROM t GROUP BY k HAVING k IS NULL")
                .ddl(DDL, ROWS)
                .expectSize()
                .returns("""
                        k\tc
                        \t1
                        """);
    }

    @Test
    public void testHavingCannotFollowFill() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            assertExceptionNoLeakCheck("SELECT ts, sum(v) s FROM t SAMPLE BY 1d FILL(NULL) HAVING sum(v) > 1", 51, "HAVING is not supported with SAMPLE BY FILL, use a sub-query");
            assertExceptionNoLeakCheck("SELECT ts, sum(v) s FROM t SAMPLE BY 1d FILL(LINEAR) HAVING sum(v) > 1", 53, "HAVING is not supported with SAMPLE BY FILL, use a sub-query");
        });
    }

    @Test
    public void testHavingIsAKeyword() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            // an unquoted HAVING starts the clause, so it no longer reads as a table alias
            assertExceptionNoLeakCheck("SELECT k FROM t having", 16, "empty having clause");
            assertQuery("SELECT \"having\".k FROM t \"having\" WHERE v = 10")
                    .noLeakCheck()
                    .returns("""
                            k
                            b
                            """);
            assertQuery("select k from t group by k having count() > 1 order by k")
                    .noLeakCheck()
                    .returns("""
                            k
                            a
                            c
                            """);
        });
    }

    @Test
    public void testConstantPredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            // the optimiser drops a predicate that holds for every group, so the size of the groups stays known
            assertQuery("SELECT k, count() c FROM t GROUP BY k HAVING true ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            \t1
                            a\t2
                            b\t1
                            c\t2
                            """);
            assertQuery("SELECT k, count() c FROM t GROUP BY k HAVING 1 = 2")
                    .noLeakCheck()
                    .returns("k\tc\n");
        });
    }

    @Test
    public void testImplicitGroupBy() throws Exception {
        // the columns of the SELECT list outside any aggregate are the grouping keys, as they are without HAVING
        assertQuery("SELECT k, sum(v) s FROM t HAVING sum(v) > 5 ORDER BY k NULLS FIRST")
                .ddl(DDL, ROWS)
                .returns("""
                        k\ts
                        \t7
                        b\t10
                        c\t11
                        """);
    }

    @Test
    public void testInSubquery() throws Exception {
        assertQuery("SELECT k, v FROM t WHERE k IN (SELECT k FROM t GROUP BY k HAVING sum(v) > 9) ORDER BY k, v")
                .ddl(DDL, ROWS)
                .returns("""
                        k\tv
                        b\t10
                        c\t5
                        c\t6
                        """);
    }

    @Test
    public void testInvalidHaving() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            assertExceptionNoLeakCheck("SELECT k, sum(v) FROM t GROUP BY k HAVING v > 1", 42, "column must appear in GROUP BY clause or aggregate function");
            assertExceptionNoLeakCheck("SELECT k, sum(v) FROM t GROUP BY k HAVING sum(v)", 42, "boolean expression expected");
            assertExceptionNoLeakCheck("SELECT k, sum(v) FROM t GROUP BY k HAVING NULL", 42, "boolean expression expected");
            // HAVING reads aliases of the SELECT list when the name is not a grouping key
            assertQuery("SELECT k, sum(v) total FROM t GROUP BY k HAVING total > 5 ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            k\ttotal
                            \t7
                            b\t10
                            c\t11
                            """);
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING s > 5 ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            \t7
                            b\t10
                            c\t11
                            """);
            assertExceptionNoLeakCheck("SELECT count() FROM t HAVING k = 'a'", 29, "column must appear in GROUP BY clause or aggregate function");
            assertExceptionNoLeakCheck("SELECT k FROM t GROUP BY k HAVING", 27, "empty having clause");
            assertExceptionNoLeakCheck("SELECT k FROM t GROUP BY k HAVING count() > 1 HAVING count() > 2", 46, "duplicate HAVING clause");
            assertExceptionNoLeakCheck("SELECT k FROM t HAVING count() > 1 GROUP BY k", 35,
                    "unexpected token [GROUP] - HAVING must be placed after the WHERE, LATEST ON, PIVOT, SAMPLE BY and GROUP BY clauses");
        });
    }

    @Test
    public void testJoin() throws Exception {
        assertQuery("SELECT t1.k, count(*) c FROM t t1 JOIN t t2 ON t1.k = t2.k GROUP BY t1.k HAVING count(*) > 1 ORDER BY t1.k")
                .ddl(DDL, ROWS)
                .returns("""
                        k\tc
                        a\t4
                        c\t4
                        """);
    }

    @Test
    public void testKeyConjunctFiltersBeforeTheAggregate() throws Exception {
        // a conjunct that reads grouping keys alone holds for a group exactly when it holds for each of its rows
        assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 5 AND k <> 'c'")
                .ddl(DDL, ROWS)
                .withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |* 0 | Filter         |       |       1 |
                        |  1 | └─Group By     |       |       1 |
                        |* 2 |   └─Table Scan | t     |       1 |
                        -----------------------------------------
                        
                          0 - filter: s > 5
                          1 - keys: [k]
                              values: [sum(v) AS s]
                          2 - filter: k != 'c'
                        """)
                .assertsPlan("""
                        Filter filter: 5<s
                            Async JIT Group By workers: 1
                              keys: [k]
                              values: [sum(v)]
                              filter: k!='c'
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                        """);
    }

    @Test
    public void testMaterializedView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, k, sum(v) s FROM base SAMPLE BY 1d HAVING count() < 3 AND sum(v) > 2
                    ) PARTITION BY DAY""");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1, '2024-01-01T00:00'), ('a', 2, '2024-01-01T01:00'), ('b', 10, '2024-01-01T02:00'),
                    ('c', 5, '2024-01-02T00:00'), ('c', 6, '2024-01-02T01:00')""");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts, k, s FROM mv ORDER BY ts, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2024-01-01T00:00:00.000000Z\ta\t3
                            2024-01-01T00:00:00.000000Z\tb\t10
                            2024-01-02T00:00:00.000000Z\tc\t11
                            """);
            // a refresh recomputes each bucket the new rows touch: a third 'a' row takes the group out,
            // and the second 'd' row brings its group in
            execute("""
                    INSERT INTO base VALUES
                    ('a', 5, '2024-01-01T03:00'), ('d', 1, '2024-01-02T02:00'), ('d', 4, '2024-01-02T03:00')""");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts, k, s FROM mv ORDER BY ts, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2024-01-01T00:00:00.000000Z\tb\t10
                            2024-01-02T00:00:00.000000Z\tc\t11
                            2024-01-02T00:00:00.000000Z\td\t5
                            """);
        });
    }

    @Test
    public void testModelPrintsHaving() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel model = compiler.generateExecutionModel(
                        "SELECT k, count() c FROM t GROUP BY k HAVING count() > 1 ORDER BY k", sqlExecutionContext);
                sink.clear();
                ((Sinkable) model).toSink(sink);
                // the parser keeps GROUP BY and HAVING on the model of the source
                TestUtils.assertEquals("select-choose k, count() c from (t group by k having count() > 1)", sink);
            }
        });
    }

    @Test
    public void testNoGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            assertQuery("SELECT sum(v) FROM t HAVING sum(v) > 100")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("sum\n");
            assertQuery("SELECT sum(v) FROM t HAVING sum(v) > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sum
                            31
                            """);
            // the row count has a fast path that HAVING must not take
            assertQuery("SELECT count(*) FROM t HAVING count(*) > 100")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("count\n");
            assertQuery("SELECT count(*) FROM t WHERE v < 0 HAVING count(*) = 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testOrderByAndLimit() throws Exception {
        assertQuery("SELECT k, sum(v) s FROM t GROUP BY k HAVING count(*) > 1 ORDER BY s DESC LIMIT 1")
                .ddl(DDL, ROWS)
                .expectSize()
                .returns("""
                        k\ts
                        c\t11
                        """);
    }

    @Test
    public void testPivot() throws Exception {
        // HAVING after PIVOT filters the groups of the block that reads the pivoted rows
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            assertQuery("SELECT s, sum(a) x FROM t PIVOT (sum(v) FOR k IN ('a', 'c') GROUP BY s) GROUP BY s HAVING sum(a) > 1")
                    .noLeakCheck()
                    .returns("""
                            s\tx
                            a\t3
                            """);
            assertQuery("SELECT s, sum(c) x FROM t PIVOT (sum(v) FOR k IN ('a', 'c') GROUP BY s) HAVING sum(c) > 1")
                    .noLeakCheck()
                    .returns("""
                            s\tx
                            c\t11
                            """);
        });
    }

    @Test
    public void testRollup() throws Exception {
        assertQuery("SELECT k, sum(v) s FROM t GROUP BY ROLLUP(k) HAVING sum(v) > 10 ORDER BY s")
                .ddl(DDL, ROWS)
                .returns("""
                        k\ts
                        c\t11
                        \t31
                        """);
    }

    @Test
    public void testSampleBy() throws Exception {
        assertQuery("SELECT ts, sum(v) s FROM t SAMPLE BY 1d HAVING sum(v) > 15")
                .ddl(DDL, ROWS)
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\ts
                        2024-01-02T00:00:00.000000Z\t18
                        """);
    }

    @Test
    public void testScalarSubquery() throws Exception {
        assertQuery("SELECT k, sum(d) s FROM t GROUP BY k HAVING sum(d) > (SELECT avg(d) FROM t) ORDER BY k NULLS FIRST")
                .ddl(DDL, ROWS)
                .returns("""
                        k\ts
                        \t7.0
                        b\t10.0
                        c\t11.0
                        """);
    }

    @Test
    public void testSetOperationAndCte() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            assertQuery("""
                    SELECT k FROM t GROUP BY k HAVING count(*) > 1
                    UNION ALL
                    SELECT k FROM t GROUP BY k HAVING count(*) = 1
                    ORDER BY k NULLS FIRST""")
                    .noLeakCheck()
                    .returns("""
                            k
                            
                            a
                            b
                            c
                            """);
            assertQuery("WITH g AS (SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 5) SELECT * FROM g ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            \t7
                            b\t10
                            c\t11
                            """);
        });
    }

    @Test
    public void testView() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            execute("CREATE VIEW g AS (SELECT k, sum(v) s FROM t GROUP BY k HAVING sum(v) > 5)");
            drainWalAndViewQueues();
            assertQuery("SELECT * FROM g ORDER BY k NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            k\ts
                            \t7
                            b\t10
                            c\t11
                            """);
        });
    }

    @Test
    public void testWindowOverAggregate() throws Exception {
        assertQuery("""
                SELECT k, s, rank() OVER (ORDER BY s DESC) r
                FROM (SELECT k, sum(v) s FROM t GROUP BY k HAVING count(*) > 1)
                ORDER BY r""")
                .ddl(DDL, ROWS)
                .expectSize()
                .returns("""
                        k\ts\tr
                        c\t11\t1
                        a\t3\t2
                        """);
    }

    @Test
    public void testWindowJoinRejectsHaving() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            final String sql = """
                    SELECT t1.k, sum(t2.v) s FROM t t1
                    WINDOW JOIN t t2 ON (k) RANGE BETWEEN 1 hour PRECEDING AND CURRENT ROW
                    HAVING sum(t2.v) > 1""";
            assertExceptionNoLeakCheck(sql, sql.indexOf("HAVING"), "HAVING cannot be used with WINDOW JOIN");
            // without HAVING, the window join sums the rows of t2 in the hour up to each row of t1
            assertQuery(sql.substring(0, sql.indexOf("HAVING")) + "WHERE t1.k IN ('a', 'b') ORDER BY t1.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\ts
                            a\t1
                            a\t3
                            b\t10
                            """);
        });
    }
}
