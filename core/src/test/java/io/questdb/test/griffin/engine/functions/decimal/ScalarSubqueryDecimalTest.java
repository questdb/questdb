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

package io.questdb.test.griffin.engine.functions.decimal;

import io.questdb.griffin.QueryEngine;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * A scalar sub-query of one DECIMAL column reads as a value of the column's type wherever no overload takes the
 * sub-query itself. The expected rows come from DuckDB over the same data, except where noted.
 */
public class ScalarSubqueryDecimalTest extends AbstractCairoTest {
    // one column for each storage width: DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128 and DECIMAL256
    private static final String[] COLUMNS = {"d8", "d16", "d32", "d64", "d128", "d256"};
    private static final String DDL = """
            CREATE TABLE t (
                k SYMBOL, d8 DECIMAL(2,1), d16 DECIMAL(4,2), d32 DECIMAL(9,3), d64 DECIMAL(18,4), d128 DECIMAL(38,5),
                d256 DECIMAL(76,6), ts TIMESTAMP
            ) TIMESTAMP(ts) PARTITION BY DAY""";
    private static final String ROWS = """
            INSERT INTO t VALUES
            ('a', 1.1m, 11.11m, 111.111m, 1111.1111m, 11111.11111m, 111111.111111m, '2024-01-01T00:00:00.000000Z'),
            ('b', -2.2m, -22.22m, -222.222m, -2222.2222m, -22222.22222m, -222222.222222m, '2024-01-01T01:00:00.000000Z'),
            ('c', 3.3m, 33.33m, 333.333m, 3333.3333m, 33333.33333m, 333333.333333m, '2024-01-02T00:00:00.000000Z'),
            ('d', NULL, NULL, NULL, NULL, NULL, NULL, '2024-01-02T01:00:00.000000Z')""";
    // the value of each column in row a plus the least value of the column, then in row b, then in row c
    private static final String[][] SUMS = {
            {"-1.1", "-4.4", "1.1"},
            {"-11.11", "-44.44", "11.11"},
            {"-111.111", "-444.444", "111.111"},
            {"-1111.1111", "-4444.4444", "1111.1111"},
            {"-11111.11111", "-44444.44444", "11111.11111"},
            {"-111111.111111", "-444444.444444", "111111.111111"}
    };

    @Test
    public void testArithmeticReadsEveryWidth() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            for (int i = 0; i < COLUMNS.length; i++) {
                final String column = COLUMNS[i];
                assertQuery("SELECT k, " + column + " + (SELECT min(" + column + ") FROM t) v FROM t ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\tv\n"
                                + "a\t" + SUMS[i][0] + "\n"
                                + "b\t" + SUMS[i][1] + "\n"
                                + "c\t" + SUMS[i][2] + "\n"
                                + "d\t\n");
            }
        });
    }

    @Test
    public void testBindVariableInSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            final String sql = "SELECT k FROM t WHERE d64 >= (SELECT max(d64) FROM t WHERE k <> $1) ORDER BY k";
            bindVariableService.clear();
            bindVariableService.setStr(0, "c");
            assertQuery(sql).noLeakCheck().returns("""
                    k
                    a
                    c
                    """);
            bindVariableService.setStr(0, "a");
            assertQuery(sql).noLeakCheck().returns("""
                    k
                    c
                    """);
        });
    }

    @Test
    public void testComparisonReadsEveryWidth() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            for (String column : COLUMNS) {
                assertQuery("SELECT k FROM t WHERE " + column + " >= (SELECT max(" + column + ") FROM t WHERE k <> 'c') ORDER BY k")
                        .noLeakCheck()
                        .returns("""
                                k
                                a
                                c
                                """);
            }
        });
    }

    @Test
    public void testFilterThatWorkersClone() throws Exception {
        // the regex match is no thread-safe function, so each worker reads a clone of the filter, which takes the
        // value of the sub-query from the filter of the query instead of reading the sub-query again, on each execution
        assertQuery("SELECT k FROM t WHERE d64 >= (SELECT max(d64) FROM t WHERE k <> 'c') AND k ~ '[a-e]' ORDER BY k")
                .ddl(DDL, ROWS)
                .mutateWith("INSERT INTO t VALUES ('e', 4.4m, 44.44m, 444.444m, 4444.4444m, 44444.44444m, 444444.444444m, '2024-01-03T00:00:00.000000Z')")
                .returns("""
                        k
                        a
                        c
                        """, """
                        k
                        e
                        """);
    }

    @Test
    public void testHaving() throws Exception {
        assertQuery("SELECT k, sum(d64) s FROM t GROUP BY k HAVING sum(d64) > (SELECT sum(d64) * 0.5 FROM t) ORDER BY k")
                .ddl(DDL, ROWS)
                .returns("""
                        k\ts
                        c\t3333.3333
                        """);
    }

    @Test
    public void testInSubqueryIsNoScalar() throws Exception {
        // IN reads the rows of the sub-query as a set, so it never takes the single-row reading
        assertMemoryLeak(() -> {
            execute(DDL);
            final String sql = "SELECT k FROM t WHERE d64 IN (SELECT d64 FROM t)";
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // The batch engine binds DECIMAL IN (subquery) as a SEMI join set predicate (NULL matches NULL) rather than a single-row scalar.
                execute(ROWS);
                assertQuery(sql + " ORDER BY k")
                        .noLeakCheck()
                        .returns("""
                                k
                                a
                                b
                                c
                                d
                                """);
                assertQuery("SELECT k FROM t WHERE d64 IN (SELECT d64 FROM t WHERE d64 > 0) ORDER BY k")
                        .noLeakCheck()
                        .returns("""
                                k
                                a
                                c
                                """);
            } else {
                assertExceptionNoLeakCheck(sql, sql.indexOf("IN"), "there is no matching operator `in` with the argument types: DECIMAL(18,4) in CURSOR");
            }
        });
    }

    @Test
    public void testMoreThanOneColumnIsNoScalar() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            final String sql = "SELECT k FROM t WHERE d64 > (SELECT d64, d32 FROM t)";
            assertExceptionNoLeakCheck(sql, sql.indexOf('>'), "there is no matching operator `>` with the argument types: DECIMAL(18,4) > CURSOR");
        });
    }

    @Test
    public void testMoreThanOneRowFails() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            final String sql = "SELECT k FROM t WHERE d128 > (SELECT d128 FROM t)";
            assertExceptionNoLeakCheck(sql, sql.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testNarrowestWidthPlan() throws Exception {
        // the filter reads the sub-query once as it opens, and each row compares against that value
        assertQuery("SELECT k FROM t WHERE d8 > (SELECT avg(d8) FROM t)")
                .ddl(DDL)
                .withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation          | Table | Workers |
                        ---------------------------------------------
                        |  0 | Projection         |       |       1 |
                        |* 1 | └─Table Scan       | t     |       1 |
                        |  2 |   └─Subquery #1    |       |       1 |
                        |  3 |     └─Group By     |       |       1 |
                        |  4 |       └─Table Scan | t     |       1 |
                        ---------------------------------------------
                        
                          0 - columns: [k]
                          1 - filter: d8 > (subquery #1)
                          3 - values: [avg(d8)]
                        """)
                .assertsPlan("""
                        SelectedRecord
                            Async Filter workers: 1
                              filter: cursor\s
                                Async Group By workers: 1
                                  vectorized: false
                                  values: [avg(d8)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t<d8
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                        """);
    }

    @Test
    public void testNewRowsChangeTheValue() throws Exception {
        assertQuery("SELECT k FROM t WHERE d64 >= (SELECT max(d64) FROM t WHERE k <> 'c') ORDER BY k")
                .ddl(DDL, ROWS)
                .mutateWith("INSERT INTO t VALUES ('e', 4.4m, 44.44m, 444.444m, 4444.4444m, 44444.44444m, 444444.444444m, '2024-01-03T00:00:00.000000Z')")
                .returns("""
                        k
                        a
                        c
                        """, """
                        k
                        e
                        """);
    }

    @Test
    public void testNonScalarSubqueriesKeepTheirReading() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            // a BOOLEAN sub-query that an operator with no cursor overload reads, as before
            assertQuery("SELECT k, (SELECT max(d64) > 3000 FROM t) AND k = 'a' x FROM t ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tx
                            a\ttrue
                            b\tfalse
                            c\tfalse
                            d\tfalse
                            """);
            // a BOOLEAN sub-query that a CASE condition reads, as before
            assertQuery("SELECT k, CASE WHEN (SELECT max(d64) > 3000 FROM t) THEN k END x FROM t ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tx
                            a\ta
                            b\tb
                            c\tc
                            d\td
                            """);
            // a sub-query that IN reads as a set
            assertQuery("SELECT k FROM t WHERE k IN (SELECT k FROM t WHERE d64 > 0) ORDER BY k")
                    .noLeakCheck()
                    .returns("""
                            k
                            a
                            c
                            """);
        });
    }

    @Test
    public void testNoRowReadsNull() throws Exception {
        // unlike in DuckDB, a DECIMAL NULL equals NULL in QuestDB, as it does for a NULL constant, so row d stays
        assertMemoryLeak(() -> {
            execute(DDL);
            execute(ROWS);
            for (String column : COLUMNS) {
                assertQuery("SELECT k FROM t WHERE " + column + " = (SELECT " + column + " FROM t WHERE k = 'none')")
                        .noLeakCheck()
                        .returns("""
                                k
                                d
                                """);
            }
        });
    }
}
