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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.function.UnaryOperator;

/**
 * A function such as json_extract() allocates its result buffers in init() and frees them in
 * cursorClosed(). Each test runs such a function in one query context through assertQuery() with
 * its memory check on, which fails when the closed cursor keeps more than 64 KiB, so it confirms
 * that the operator calls cursorClosed() on every function it initializes, the per-worker copies
 * of the parallel paths included. json_extract() returning VARCHAR keeps 2 MiB at the default
 * buffer size.
 */
@RunWith(Parameterized.class)
public class CursorClosedFunctionMemoryTest extends AbstractCairoTest {
    private static final String JSON_ABC = "{\"p\":\"abc\"}";
    // The LIMIT tests take each limit as the length of one of these strings. length() reads the
    // VARCHAR json_extract(), whose buffers the memory check sees; json_extract(...)::int becomes
    // the INT extractor, which allocates no buffer.
    private static final String JSON_LIMITS = "{\"n\":\"ab\",\"lo\":\"a\",\"hi\":\"abc\"}";
    private static final String JSON_XYZ = "{\"p\":\"xyz\"}";
    private final boolean isParallel;

    public CursorClosedFunctionMemoryTest(boolean isParallel) {
        this.isParallel = isParallel;
    }

    @Parameterized.Parameters(name = "parallel={0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelFilterEnabled(isParallel);
        sqlExecutionContext.setParallelGroupByEnabled(isParallel);
        sqlExecutionContext.setParallelTopKEnabled(isParallel);
        sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
        sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
        sqlExecutionContext.setParallelHashJoinGroupByEnabled(isParallel);
    }

    @Test
    public void testAsOfJoinFilteredSlave() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s, b.v, b.ts FROM t a ASOF JOIN (SELECT * FROM t WHERE json_extract(v, '$.p') = 'abc') b",
                """
                        s\ts1\tv\tts
                        abc\t\t\t
                        xyz\t\t\t
                        zabcz\tzabcz\t{"p":"abc"}\t2024-01-02T00:00:00.000000Z
                        \tzabcz\t{"p":"abc"}\t2024-01-02T00:00:00.000000Z
                        """,
                q -> q.noRandomAccess().expectSize().withPlanContaining(asOfJoinPlan()).withBatchPlan("""
                        ---------------------------------------------------
                        | Id | Operation                | Table | Workers |
                        ---------------------------------------------------
                        |  0 | Projection               |       |       1 |
                        |  1 | └─Asof Join Frame Lookup |       |       1 |
                        |  2 |   ├─Table Scan           | t     |       1 |
                        |* 3 |   └─Table Scan           | t     |       1 |
                        ---------------------------------------------------
                        
                          0 - columns: [a.s, b.s AS s1, b.v, b.ts]
                          3 - filter: json_extract(v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testAsOfJoinKeyedFilteredSlave() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s, b.v, b.ts FROM t a ASOF JOIN (SELECT * FROM t WHERE json_extract(v, '$.p') = 'abc') b ON (s)",
                """
                        s\ts1\tv\tts
                        abc\t\t\t
                        xyz\t\t\t
                        zabcz\tzabcz\t{"p":"abc"}\t2024-01-02T00:00:00.000000Z
                        \t\t\t
                        """,
                q -> q.noRandomAccess().expectSize().withPlanContaining(asOfJoinPlan()).withBatchPlan("""
                        ---------------------------------------------------
                        | Id | Operation                | Table | Workers |
                        ---------------------------------------------------
                        |  0 | Projection               |       |       1 |
                        |* 1 | └─Asof Join Frame Lookup |       |       1 |
                        |  2 |   ├─Table Scan           | t     |       1 |
                        |* 3 |   └─Table Scan           | t     |       1 |
                        ---------------------------------------------------
                        
                          0 - columns: [a.s, b.s AS s1, b.v, b.ts]
                          1 - condition: a.s = b.s
                          3 - filter: json_extract(v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testCoveringIndexLatestByWithFilter() throws Exception {
        assertWithIndexedTable(
                "SELECT sc, v FROM ti WHERE sc IN ('zabcz', 'xyz') AND json_extract(v, '$.p') = 'abc' LATEST ON ts PARTITION BY sc",
                """
                        sc\tv
                        zabcz\t{"p":"abc"}
                        """,
                q -> q.noRandomAccess().withPlanContaining("CoveringIndex op: latest").withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Latest By    |       |       1 |
                        |* 1 | └─Index Scan | ti    |       1 |
                        ---------------------------------------
                        
                          0 - keys: [sc]
                              timestamp: ts
                          1 - keys: sc IN ('zabcz', 'xyz')
                              covering index: sc
                              filter: json_extract(v, '$.p') = 'abc'
                              order: ts desc
                        """)
        );
    }

    @Test
    public void testCteFilter() throws Exception {
        assertWithTable(
                "WITH q AS (SELECT * FROM t WHERE json_extract(v, '$.p') = 'abc') SELECT s FROM q",
                """
                        s
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterInitFailsAfterExtractInitialized() throws Exception {
        // Rebinding $2 as INT makes init() of the IN list fail after json_extract()
        // allocated its buffers (both LEGACY and BATCH treat dynamic IN bind variables
        // identically without throwing TableReferenceOutOfDateException). BATCH also tests
        // a same-type regex compilation failure in the second conjunct after json_extract() init().
        // In every case, repeated failures do not grow kept memory, the next successful cursor
        // closes with <= 64 KiB kept, and closing right after failure frees everything.
        final String query = "SELECT s FROM t WHERE v ~ json_extract($1, '$.p') AND s IN ($2, 'none')";
        final String batchInitFailQuery = "SELECT s FROM t WHERE v ~ json_extract($1, '$.p') AND v ~ $2";
        assertMemoryLeak(() -> {
            createTable();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    bindVariableService.clear();
                    bindVariableService.setStr(0, JSON_ABC);
                    bindVariableService.setStr(1, "zabcz");
                    try (RecordCursorFactory factory = select(query)) {
                        assertFactoryRows(factory, "s\nzabcz\n");
                        final long memoryBeforeFailure = QueryAssertion.getMemUsedByFactories();

                        assertInitFails(factory, query);
                        final long keptByFirstFailure = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                        assertInitFails(factory, query);
                        final long keptBySecondFailure = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                        Assert.assertTrue(
                                "the second failure grows the kept memory from " + keptByFirstFailure + " to " + keptBySecondFailure + " bytes",
                                keptBySecondFailure - keptByFirstFailure <= 64 * 1024
                        );

                        bindVariableService.clear();
                        bindVariableService.setStr(0, JSON_ABC);
                        bindVariableService.setStr(1, "abc");
                        assertFactoryRows(factory, "s\nabc\n");
                        final long kept = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                        Assert.assertTrue("the factory keeps " + kept + " bytes after the next execution", kept <= 64 * 1024);
                    }

                    bindVariableService.clear();
                    bindVariableService.setStr(0, JSON_ABC);
                    bindVariableService.setStr(1, "zabcz");
                    try (RecordCursorFactory factory = select(query)) {
                        assertInitFails(factory, query);
                    }
                }

                // On BATCH, trigger a real post-json_extract() filter init() failure with unchanged bind types.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.clear();
                bindVariableService.setStr(0, JSON_ABC);
                bindVariableService.setStr(1, "abc");
                try (RecordCursorFactory factory = select(batchInitFailQuery)) {
                    assertFactoryRows(factory, "s\nabc\nzabcz\n");
                    final long memoryBeforeFailure = QueryAssertion.getMemUsedByFactories();

                    assertSecondPatternFails(factory, batchInitFailQuery);
                    final long keptByFirstFailure = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                    assertSecondPatternFails(factory, batchInitFailQuery);
                    final long keptBySecondFailure = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                    Assert.assertTrue(
                            "the second BATCH failure grows the kept memory from " + keptByFirstFailure + " to " + keptBySecondFailure + " bytes",
                            keptBySecondFailure - keptByFirstFailure <= 64 * 1024
                    );

                    bindVariableService.clear();
                    bindVariableService.setStr(0, JSON_ABC);
                    bindVariableService.setStr(1, "abc");
                    assertFactoryRows(factory, "s\nabc\nzabcz\n");
                    final long kept = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                    Assert.assertTrue("the BATCH factory keeps " + kept + " bytes after the next execution", kept <= 64 * 1024);
                }

                bindVariableService.clear();
                bindVariableService.setStr(0, JSON_ABC);
                bindVariableService.setStr(1, "abc");
                try (RecordCursorFactory factory = select(batchInitFailQuery)) {
                    assertSecondPatternFails(factory, batchInitFailQuery);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFilterLimitExtract() throws Exception {
        // the limit is 3, the length of abc, and two rows have no $.p
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') IS NULL LIMIT length(json_extract($1, '$.p'))",
                """
                        s
                        abc
                        
                        """,
                q -> q.withPlanContaining(isParallel ? "limit: 3" : "Limit value: length(json_extract())[3]").withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Limit          |       |       1 |
                        |  1 | └─Projection   |       |       1 |
                        |* 2 |   └─Table Scan | t     |       1 |
                        -----------------------------------------
                        
                          0 - limit: length(json_extract($1, '$.p'))
                          1 - columns: [s]
                          2 - filter: json_extract(v, '$.p') IS NULL
                        """)
        );
    }

    @Test
    public void testFilterOnColumnExtract() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') = 'abc'",
                """
                        s
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterOnCrossJoin() throws Exception {
        // NULL = NULL is true in QuestDB, so the rows without $.p (the first and the last) match
        // each other as well
        assertWithTable(
                "SELECT a.s FROM t a CROSS JOIN t b WHERE json_extract(a.v, '$.p') = json_extract(b.v, '$.p')",
                """
                        s
                        abc
                        abc
                        xyz
                        zabcz
                        
                        
                        """,
                QueryAssertion::noRandomAccess
        );
    }

    @Test
    public void testFilterOnExcludedValues() throws Exception {
        assertWithIndexedTable(
                "SELECT si FROM ti WHERE si NOT IN ('xyz') AND json_extract(v, '$.p') = 'abc'",
                """
                        si
                        zabcz
                        """,
                q -> q.withPlanContaining("FilterOnExcludedValues").withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Projection   |       |       1 |
                        |* 1 | └─Frame Scan | ti    |       1 |
                        ---------------------------------------
                        
                          0 - columns: [si]
                          1 - key filter: si != 'xyz'
                              filter: json_extract(v, '$.p') = 'abc'
                              selectivity: at least 1 of 2 sampled rows, threshold 1/20
                        """)
        );
    }

    @Test
    public void testFilterOnRuntimeConstantExtract() throws Exception {
        assertWithTable(
                "SELECT s, v FROM t WHERE v = json_extract($1, '$.p')",
                """
                        s\tv
                        abc\tabc
                        """
        );
    }

    @Test
    public void testFilterOnSubQuery() throws Exception {
        assertWithIndexedTable(
                "SELECT si FROM ti WHERE si IN (SELECT si FROM ti WHERE json_extract(v, '$.p') = 'abc') AND json_extract(v, '$.p') = 'abc'",
                """
                        si
                        zabcz
                        """,
                q -> q.withPlanContaining("FilterOnSubQuery").withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation          | Table | Workers |
                        ---------------------------------------------
                        |  0 | Projection         |       |       1 |
                        |* 1 | └─Index Scan       | ti    |       1 |
                        |  2 |   └─Subquery #1    |       |       1 |
                        |  3 |     └─Projection   |       |       1 |
                        |* 4 |       └─Table Scan | ti    |       1 |
                        ---------------------------------------------
                        
                          0 - columns: [si]
                          1 - keys: si IN (subquery #1)
                              filter: json_extract(v, '$.p') = 'abc'
                          3 - columns: [si]
                          4 - filter: json_extract(v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testFilterOnValues() throws Exception {
        assertWithIndexedTable(
                "SELECT si, v FROM ti WHERE si IN ('abc', 'zabcz') AND json_extract(v, '$.p') = 'abc'",
                """
                        si\tv
                        zabcz\t{"p":"abc"}
                        """,
                q -> q.withPlanContaining("FilterOnValues").withBatchPlan("""
                        -------------------------------------
                        | Id | Operation  | Table | Workers |
                        -------------------------------------
                        |* 0 | Frame Scan | ti    |       1 |
                        -------------------------------------
                        
                          0 - key filter: si IN ('abc', 'zabcz')
                              filter: json_extract(v, '$.p') = 'abc'
                              selectivity: at least 1 of 2 sampled rows, threshold 1/20
                        """)
        );
    }

    @Test
    public void testFilterRegexOnSymbol() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE s ~ json_extract($1, '$.p')",
                """
                        s
                        abc
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterRegexOnVarchar() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE v ~ json_extract($1, '$.p')",
                """
                        s
                        abc
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterReusedWithChangedBindVariable() throws Exception {
        // the second cursor of the same factory must re-create the buffers the first one released
        assertBindsWithTable(
                "SELECT s FROM t WHERE v ~ json_extract($1, '$.p')",
                UnaryOperator.identity(),
                jsonCase(JSON_ABC, "s\nabc\nzabcz\n"),
                jsonCase(JSON_XYZ, "s\nxyz\n"),
                jsonCase("{\"q\":1}", "s\n"),
                jsonCase(JSON_ABC, "s\nabc\nzabcz\n")
        );
    }

    @Test
    public void testFilterWithNegativeLimit() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') IS NOT NULL LIMIT -1",
                """
                        s
                        zabcz
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGenerateSeriesExtract() throws Exception {
        assertWithTable(
                "SELECT * FROM generate_series(1, length(json_extract($1, '$.p')))",
                """
                        generate_series
                        1
                        2
                        3
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByKeyExtract() throws Exception {
        assertWithTable(
                "SELECT json_extract(v, '$.p') k, count() c FROM t ORDER BY k",
                """
                        k\tc
                        \t2
                        abc\t1
                        xyz\t1
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByKeyedAggregateExtract() throws Exception {
        assertWithTable(
                "SELECT s, max(json_extract(v, '$.p')) m FROM t ORDER BY s",
                """
                        s\tm
                        \t
                        abc\t
                        xyz\txyz
                        zabcz\tabc
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByKeyedWithFilter() throws Exception {
        assertWithTable(
                "SELECT s, count() c FROM t WHERE json_extract(v, '$.p') IS NOT NULL ORDER BY s",
                """
                        s\tc
                        xyz\t1
                        zabcz\t1
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByNotKeyedAggregateExtract() throws Exception {
        assertWithTable(
                "SELECT max(json_extract(v, '$.p')) m FROM t",
                """
                        m
                        xyz
                        """,
                a -> a.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testGroupByNotKeyedWithFilter() throws Exception {
        // count(v) keeps the filter inside the GROUP BY; count() would plan a Count over a filter
        assertWithTable(
                "SELECT count(v) c FROM t WHERE json_extract(v, '$.p') = 'abc'",
                """
                        c
                        1
                        """,
                a -> a.noRandomAccess().expectSize().withPlanContaining(
                        isParallel ? "Async Group By" : "GroupBy",
                        isParallel ? "filter: json_extract()='abc'" : "Filter filter: json_extract()='abc'"
                ).withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Group By     |       |       1 |
                        |* 1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - values: [count(v) AS c]
                          1 - filter: json_extract(v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testGroupingSetsAggregateExtract() throws Exception {
        // the grand total row has NULL for s, like the group of the NULL symbol
        assertWithTable(
                "SELECT s, count(json_extract(v, '$.p')) c FROM t GROUP BY GROUPING SETS ((s), ()) ORDER BY s, c",
                """
                        s\tc
                        \t0
                        \t2
                        abc\t0
                        xyz\t1
                        zabcz\t1
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupingSetsKeyExtract() throws Exception {
        assertWithTable(
                "SELECT json_extract(v, '$.p') k, s, count() c FROM t GROUP BY k, ROLLUP(s) ORDER BY k, s, c",
                """
                        k\ts\tc
                        \t\t1
                        \t\t2
                        \tabc\t1
                        abc\t\t1
                        abc\tzabcz\t1
                        xyz\t\t1
                        xyz\txyz\t1
                        """,
                q -> q.expectSize().withPlanContaining("groupingSets: true").withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Sort           |       |       1 |
                        |  1 | └─Group By     |       |       1 |
                        |  2 |   └─Table Scan | t     |       1 |
                        -----------------------------------------
                        
                          0 - keys: [k, s, c]
                          1 - keys: [json_extract(v, '$.p') AS k, s]
                              grouping sets: [(k, s), (k)]
                              values: [count() AS c]
                        """)
        );
    }

    @Test
    public void testHashFullJoinFilter() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a FULL JOIN t b ON a.s = b.s AND json_extract(b.v, '$.p') = 'abc' ORDER BY a.s, b.s",
                """
                        s\ts1
                        \t
                        \t
                        \tabc
                        \txyz
                        abc\t
                        xyz\t
                        zabcz\tzabcz
                        """,
                q -> q.withPlanContaining("Hash Full Outer Join Light", "filter: ").withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation          | Table | Workers |
                        ---------------------------------------------
                        |  0 | Sort               |       |       1 |
                        |  1 | └─Projection       |       |       1 |
                        |* 2 |   └─Hash Full Join |       |       1 |
                        |  3 |     ├─Table Scan   | t     |       1 |
                        |  4 |     └─Table Scan   | t     |       1 |
                        ---------------------------------------------
                        
                          0 - keys: [s, s1]
                          1 - columns: [a.s, b.s AS s1]
                          2 - condition: a.s = b.s
                              filter: json_extract(b.v, '$.p') = 'abc'
                        
                        Note
                          - operation 2 builds the input that reports fewer rows when it executes and probes the other
                        """)
        );
    }

    @Test
    public void testHashFullJoinFilterFullFat() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a FULL JOIN t b ON a.s = b.s AND json_extract(b.v, '$.p') = 'abc' ORDER BY a.s, b.s",
                """
                        s\ts1
                        \t
                        \t
                        \tabc
                        \txyz
                        abc\t
                        xyz\t
                        zabcz\tzabcz
                        """,
                QueryAssertion::fullFatJoins
        );
    }

    @Test
    public void testHashLeftJoinFilter() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a LEFT JOIN t b ON a.s = b.s AND json_extract(b.v, '$.p') = 'abc'",
                """
                        s\ts1
                        abc\t
                        xyz\t
                        zabcz\tzabcz
                        \t
                        """,
                q -> q.noRandomAccess().withPlanContaining("Hash Left Outer Join Light", "filter: ").withBatchPlan("""
                        -------------------------------------------
                        | Id | Operation        | Table | Workers |
                        -------------------------------------------
                        |  0 | Projection       |       |       1 |
                        |* 1 | └─Hash Left Join |       |       1 |
                        |  2 |   ├─Table Scan   | t     |       1 |
                        |  3 |   └─Hash Build   |       |       1 |
                        |* 4 |     └─Table Scan | t     |       1 |
                        -------------------------------------------
                        
                          0 - columns: [a.s, b.s AS s1]
                          1 - condition: a.s = b.s
                          4 - filter: json_extract(b.v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testHashLeftJoinFilterFullFat() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a LEFT JOIN t b ON a.s = b.s AND json_extract(b.v, '$.p') = 'abc'",
                """
                        s\ts1
                        abc\t
                        xyz\t
                        zabcz\tzabcz
                        \t
                        """,
                q -> q.noRandomAccess().fullFatJoins()
        );
    }

    @Test
    public void testHashRightJoinFilter() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a RIGHT JOIN t b ON a.s = b.s AND json_extract(a.v, '$.p') = 'abc' ORDER BY b.s",
                """
                        s\ts1
                        \t
                        \tabc
                        \txyz
                        zabcz\tzabcz
                        """,
                q -> q.withPlanContaining("Hash Right Outer Join Light", "filter: ").withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation           | Table | Workers |
                        ----------------------------------------------
                        |  0 | Sort                |       |       1 |
                        |  1 | └─Projection        |       |       1 |
                        |* 2 |   └─Hash Right Join |       |       1 |
                        |* 3 |     ├─Table Scan    | t     |       1 |
                        |  4 |     └─Hash Build    |       |       1 |
                        |  5 |       └─Table Scan  | t     |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [s1]
                          1 - columns: [a.s, b.s AS s1]
                          2 - condition: a.s = b.s
                          3 - filter: json_extract(a.v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testHashRightJoinFilterFullFat() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a RIGHT JOIN t b ON a.s = b.s AND json_extract(a.v, '$.p') = 'abc' ORDER BY b.s",
                """
                        s\ts1
                        \t
                        \tabc
                        \txyz
                        zabcz\tzabcz
                        """,
                QueryAssertion::fullFatJoins
        );
    }

    @Test
    public void testHorizonJoinAggregateExtract() throws Exception {
        // each master row finds itself at both offsets, and two of the rows have $.p
        assertWithTable(
                "SELECT h.offset, count(json_extract(p.v, '$.p')) c FROM t m HORIZON JOIN t p LIST (0s, 1s) AS h ORDER BY 1",
                """
                        offset\tc
                        0\t2
                        1000000\t2
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testHorizonJoinKeyExtract() throws Exception {
        assertWithTable(
                "SELECT h.offset, json_extract($1, '$.p') x, count() c FROM t m HORIZON JOIN t p LIST (0s, 1s) AS h ORDER BY 1",
                """
                        offset\tx\tc
                        0\tabc\t4
                        1000000\tabc\t4
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testHorizonJoinNotKeyedAggregateExtract() throws Exception {
        // each master row finds itself at both offsets, and two of the rows have $.p
        assertWithTable(
                "SELECT count(json_extract(p.v, '$.p')) c FROM t m HORIZON JOIN t p LIST (0s, 1s) AS h",
                """
                        c
                        4
                        """,
                q -> q.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testHorizonJoinProjectionWithFilter() throws Exception {
        // each master row finds itself, and two of them have no $.p
        assertWithTable(
                "SELECT h.offset, m.s, p.s FROM t m HORIZON JOIN t p LIST (0s) AS h WHERE json_extract(m.v, '$.p') IS NULL ORDER BY m.s",
                """
                        offset\ts\ts1
                        0\t\t
                        0\tabc\tabc
                        """,
                UnaryOperator.identity()
        );
    }

    @Test
    public void testIndexBackwardScanWithFilter() throws Exception {
        assertWithIndexedTable(
                "SELECT si FROM ti WHERE si = 'zabcz' AND json_extract(v, '$.p') = 'abc' ORDER BY ts DESC",
                """
                        si
                        zabcz
                        """,
                q -> q.withPlanContaining("Index backward scan on: si").withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Projection     |       |       1 |
                        |  1 | └─Projection   |       |       1 |
                        |* 2 |   └─Frame Scan | ti    |       1 |
                        -----------------------------------------
                        
                          0 - columns: [si]
                          1 - columns: [si, ts]
                          2 - key filter: si = 'zabcz'
                              filter: json_extract(v, '$.p') = 'abc'
                              order: ts desc
                              selectivity: at least 1 of 2 sampled rows, threshold 1/4
                        """)
        );
    }

    @Test
    public void testIndexForwardScanWithFilter() throws Exception {
        assertWithIndexedTable(
                "SELECT si FROM ti WHERE si = 'zabcz' AND json_extract(v, '$.p') = 'abc'",
                """
                        si
                        zabcz
                        """,
                q -> q.withPlanContaining("Index forward scan on: si").withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Projection   |       |       1 |
                        |* 1 | └─Index Scan | ti    |       1 |
                        ---------------------------------------
                        
                          0 - columns: [si]
                          1 - keys: si = 'zabcz'
                              filter: json_extract(v, '$.p') = 'abc'
                        """)
        );
    }

    @Test
    public void testIndexedLatestByWithFilter() throws Exception {
        assertWithIndexedTable(
                "SELECT si FROM ti WHERE si = 'abc' AND json_extract(v, '$.p') IS NULL LATEST ON ts PARTITION BY si",
                """
                        si
                        abc
                        """,
                q -> q.withPlanContaining("Index backward scan on: si").withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Projection     |       |       1 |
                        |  1 | └─Latest By    |       |       1 |
                        |* 2 |   └─Index Scan | ti    |       1 |
                        -----------------------------------------
                        
                          0 - columns: [si]
                          1 - keys: [si]
                              timestamp: ts
                          2 - keys: si = 'abc'
                              filter: json_extract(v, '$.p') IS NULL
                              order: ts desc
                        """)
        );
    }

    @Test
    public void testSampleByFirstLastTimezoneExtract() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tsfl (si SYMBOL INDEX, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tsfl VALUES
                    ('abc', 10, '2024-01-01T00:00:00.000000Z'),
                    ('abc', 20, '2024-01-01T00:30:00.000000Z'),
                    ('xyz', 30, '2024-01-01T01:00:00.000000Z')
                    """);
            bindVariableService.setStr(0, "{\"tz\":\"UTC\",\"off\":\"00:00\"}");
            assertQuery(
                    """
                            SELECT ts, si, first(x) f, last(x) l
                            FROM (SELECT * FROM tsfl WHERE si = 'abc')
                            SAMPLE BY 1h
                            ALIGN TO CALENDAR TIME ZONE json_extract($1, '$.tz') WITH OFFSET json_extract($1, '$.off')
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("SampleByFirstLast")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Sample By    |       |       1 |
                            |* 1 | └─Frame Scan | tsfl  |       1 |
                            ---------------------------------------
                            
                              0 - stride: 1h
                                  keys: [ts, si]
                                  values: [first(x) AS f, last(x) AS l]
                                  align: calendar
                                  timezone: json_extract($1, '$.tz')
                                  offset: coalesce(json_extract($1, '$.off'), '00:00')
                              1 - filter: si = 'abc'
                                  selectivity: at least 2 of 3 sampled rows, threshold 1/4
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tsi\tf\tl
                            2024-01-01T00:00:00.000000Z\tabc\t10\t20
                            """);
        });
    }

    @Test
    public void testInsertValuesExtract() throws Exception {
        // an INSERT keeps no cursor, so the insert itself releases what the functions built
        assertMemoryLeak(() -> {
            createTable();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    InsertOperation insert = compiler.compile(
                            "INSERT INTO t VALUES (json_extract($1, '$.p'), json_extract($1, '$.p'), '2024-01-03T00:00:00.000000Z')",
                            sqlExecutionContext
                    ).popInsertOperation()
            ) {
                for (String json : new String[]{JSON_ABC, JSON_XYZ}) {
                    bindVariableService.setStr(0, json);
                    final long memoryBefore = QueryAssertion.getMemUsedByFactories();
                    insert.execute(sqlExecutionContext);
                    final long kept = QueryAssertion.getMemUsedByFactories() - memoryBefore;
                    Assert.assertTrue("the executed insert keeps " + kept + " bytes", kept <= 64 * 1024);
                }
            }
            assertQuery("SELECT s, v FROM t WHERE ts = '2024-01-03T00:00:00.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            s\tv
                            abc\tabc
                            xyz\txyz
                            """);
        });
    }

    @Test
    public void testIntervalExtract() throws Exception {
        assertWithJson(
                "{\"d\":\"2024-01-02\"}",
                "SELECT s FROM t WHERE ts >= to_timestamp(json_extract($1, '$.d'), 'yyyy-MM-dd')",
                """
                        s
                        zabcz
                        
                        """,
                q -> q.withPlanContaining("Interval forward scan").withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation       | Table | Workers |
                        ------------------------------------------
                        |  0 | Projection      |       |       1 |
                        |* 1 | └─Interval Scan | t     |       1 |
                        ------------------------------------------
                        
                          0 - columns: [s]
                          1 - intervals: ts >= to_timestamp(json_extract($1, '$.d'), 'yyyy-MM-dd')
                        """)
        );
    }

    @Test
    public void testJitFilterLimitExtract() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE s = 'abc' OR s = 'xyz' LIMIT length(json_extract($1, '$.p'))",
                """
                        s
                        abc
                        xyz
                        """,
                q -> (isParallel
                        ? q.withPlanContaining("Async JIT Filter", "limit: 3")
                        : q.withPlanContaining("Limit value: length(json_extract())[3]"))
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Limit        |       |       1 |
                                |* 1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - limit: length(json_extract($1, '$.p'))
                                  1 - filter: s IN ('abc', 'xyz')
                                """)
        );
    }

    @Test
    public void testLateralJoinOverSharedNotKeyedGroupBy() throws Exception {
        // the LATERAL subquery reads the outer GROUP BY through a shared cursor, whose aggregate
        // copies initialize on their own
        assertWithTable(
                """
                        SELECT o.m, sub.s
                        FROM (SELECT max(json_extract(v, '$.p')) m FROM t) o
                        JOIN LATERAL (SELECT s FROM t WHERE json_extract(v, '$.p') = o.m) sub
                        """,
                """
                        m\ts
                        xyz\txyz
                        """,
                a -> a.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testLimitExtract() throws Exception {
        assertLimit(
                "SELECT s FROM t LIMIT length(json_extract($1, '$.n'))",
                "Limit value: length(json_extract())[2]",
                """
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Limit        |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - limit: length(json_extract($1, '$.n'))
                        """,
                """
                        s
                        abc
                        xyz
                        """
        );
    }

    @Test
    public void testLimitNullExtract() throws Exception {
        // a NULL limit returns every row; json_extract() returns NULL for the missing $.n,
        // length() of NULL is -1, and nullif() turns that into a NULL limit
        assertWithJson(
                "{}",
                "SELECT s FROM t LIMIT nullif(length(json_extract($1, '$.n')), -1)",
                """
                        s
                        abc
                        xyz
                        zabcz
                        
                        """,
                q -> q.expectSize()
                        .withPlanContaining("Limit value: nullif(length(json_extract()),-1)[null]")
                        .withPlanNotContaining("skip-rows")
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Limit        |       |       1 |
                                |  1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - limit: nullif(length(json_extract($1, '$.n')), -1)
                                """)
        );
    }

    @Test
    public void testLimitRangeExtract() throws Exception {
        assertLimit(
                "SELECT s FROM t LIMIT length(json_extract($1, '$.lo')), length(json_extract($1, '$.hi'))",
                "Limit left: length(json_extract())[1] right: length(json_extract())[3]",
                """
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Limit        |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - limit: length(json_extract($1, '$.lo')), length(json_extract($1, '$.hi'))
                        """,
                """
                        s
                        xyz
                        zabcz
                        """
        );
    }

    @Test
    public void testLimitReusedWithChangedBindVariable() throws Exception {
        // each execution of the same factory reads the LIMIT expressions again after the previous
        // one released their state
        assertMemoryLeak(() -> {
            createTable();
            final String[] queries = {
                    "SELECT s FROM t LIMIT length(json_extract($1, '$.n'))",
                    "SELECT s FROM t ORDER BY s DESC LIMIT length(json_extract($1, '$.n'))",
                    "SELECT s FROM (SELECT s FROM t UNION ALL SELECT s FROM t) ORDER BY s DESC LIMIT length(json_extract($1, '$.n'))"
            };
            final String[] plans = {
                    "Limit value: length(json_extract())",
                    "Encode sort light lo: length(json_extract())",
                    "Encode sort lo: length(json_extract())"
            };
            final String[] batchPlans = {
                    """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Limit        |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------

                      0 - limit: length(json_extract($1, '$.n'))
                    """,
                    """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Top K        |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------

                      0 - keys: [s desc]
                          limit: length(json_extract($1, '$.n'))
                    """,
                    """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Top K            |       |       1 |
                    |  1 | └─Union All      |       |       1 |
                    |  2 |   ├─Projection   |       |       1 |
                    |  3 |   │ └─Table Scan | t     |       1 |
                    |  4 |   └─Projection   |       |       1 |
                    |  5 |     └─Table Scan | t     |       1 |
                    -------------------------------------------

                      0 - keys: [s desc]
                          limit: length(json_extract($1, '$.n'))
                      2 - columns: [s::SYMBOL]
                      4 - columns: [s::SYMBOL]
                    """
            };
            final String[] expectedTwo = {"s\nabc\nxyz\n", "s\nzabcz\nxyz\n", "s\nzabcz\nzabcz\n"};
            final String[] expectedThree = {"s\nabc\nxyz\nzabcz\n", "s\nzabcz\nxyz\nabc\n", "s\nzabcz\nzabcz\nxyz\n"};
            for (int i = 0; i < queries.length; i++) {
                assertLimitBinds(queries[i], plans[i], batchPlans[i], expectedTwo[i], expectedThree[i]);
            }
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            assertLimitBinds(queries[1], "Sort light lo: length(json_extract())", batchPlans[1], expectedTwo[1], expectedThree[1]);
        });
    }

    @Test
    public void testMultiHorizonJoinAggregateExtract() throws Exception {
        assertWithTable(
                "SELECT h.offset, count(json_extract(p.v, '$.p')) c, count(json_extract(q.v, '$.p')) d FROM t m HORIZON JOIN t p HORIZON JOIN t q LIST (0s, 1s) AS h ORDER BY 1",
                """
                        offset\tc\td
                        0\t2\t2
                        1000000\t2\t2
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testMultiHorizonJoinKeyExtract() throws Exception {
        assertWithTable(
                "SELECT h.offset, json_extract($1, '$.p') x, count() c FROM t m HORIZON JOIN t p HORIZON JOIN t q LIST (0s, 1s) AS h ORDER BY 1",
                """
                        offset\tx\tc
                        0\tabc\t4
                        1000000\tabc\t4
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testMultiHorizonJoinNotKeyedAggregateExtract() throws Exception {
        assertWithTable(
                "SELECT count(json_extract(p.v, '$.p')) c, count(json_extract(q.v, '$.p')) d FROM t m HORIZON JOIN t p HORIZON JOIN t q LIST (0s, 1s) AS h",
                """
                        c\td
                        4\t4
                        """,
                q -> q.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testNestedLoopFullJoin() throws Exception {
        // every row has a partner, NULL = NULL included, so the full join returns the inner rows
        assertWithTable(
                "SELECT a.s, b.s FROM t a FULL JOIN t b ON json_extract(a.v, '$.p') = json_extract(b.v, '$.p') ORDER BY a.s, b.s",
                """
                        s\ts1
                        \t
                        \tabc
                        abc\t
                        abc\tabc
                        xyz\txyz
                        zabcz\tzabcz
                        """,
                q -> q.withPlanContaining("Nested Loop Full Join").withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation          | Table | Workers |
                        ---------------------------------------------
                        |  0 | Sort               |       |       1 |
                        |  1 | └─Projection       |       |       1 |
                        |* 2 |   └─Hash Full Join |       |       1 |
                        |  3 |     ├─Projection   |       |       1 |
                        |  4 |     │ └─Table Scan | t     |       1 |
                        |  5 |     └─Projection   |       |       1 |
                        |  6 |       └─Table Scan | t     |       1 |
                        ---------------------------------------------
                        
                          0 - keys: [s, s1]
                          1 - columns: [a.s, b.s AS s1]
                          2 - condition: json_extract(a.v, '$.p') = json_extract(b.v, '$.p')
                          3 - columns: [a.s, json_extract(a.v, '$.p') AS key]
                          5 - columns: [b.s, json_extract(b.v, '$.p') AS key]
                        
                        Note
                          - operation 2 builds the input that reports fewer rows when it executes and probes the other
                        """)
        );
    }

    @Test
    public void testNestedLoopLeftJoin() throws Exception {
        // NULL = NULL is true in QuestDB, so the rows without $.p (the first and the last) match
        // each other as well
        assertWithTable(
                "SELECT a.s, b.s FROM t a LEFT JOIN t b ON json_extract(a.v, '$.p') = json_extract(b.v, '$.p')",
                """
                        s\ts1
                        abc\tabc
                        abc\t
                        xyz\txyz
                        zabcz\tzabcz
                        \tabc
                        \t
                        """,
                q -> q.noRandomAccess().withPlanContaining("Nested Loop Left Join").withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation          | Table | Workers |
                        ---------------------------------------------
                        |  0 | Projection         |       |       1 |
                        |* 1 | └─Hash Left Join   |       |       1 |
                        |  2 |   ├─Projection     |       |       1 |
                        |  3 |   │ └─Table Scan   | t     |       1 |
                        |  4 |   └─Hash Build     |       |       1 |
                        |  5 |     └─Projection   |       |       1 |
                        |  6 |       └─Table Scan | t     |       1 |
                        ---------------------------------------------
                        
                          0 - columns: [a.s, b.s AS s1]
                          1 - condition: json_extract(a.v, '$.p') = json_extract(b.v, '$.p')
                          2 - columns: [a.s, json_extract(a.v, '$.p') AS key]
                          5 - columns: [b.s, json_extract(b.v, '$.p') AS key]
                        """)
        );
    }

    @Test
    public void testNestedLoopLeftJoinFilterInitFails() throws Exception {
        // the WHERE clause filters the left side to the row 'xyz', which matches 'abc' and 'zabcz'
        // through the pattern and 'xyz' through the key
        assertJoinFilterInitFails(
                "SELECT a.%1$s, b.%1$s FROM %2$s a LEFT JOIN %2$s b ON a.%1$s = b.%1$s OR b.v ~ $1 WHERE a.%1$s = 'xyz' AND %3$s",
                "Nested Loop Left Join\n      filter: (a.%1$s=b.%1$s or b.v ~ $0::string)",
                "filter: a.%1$s = b.%1$s OR b.v ~ $1",
                "abc",
                "xyz\tabc\nxyz\txyz\nxyz\tzabcz\n",
                "concat('[', a.v, ']') <> '[]'",
                "a.si = a.sc"
        );
    }

    @Test
    public void testNestedLoopRightJoin() throws Exception {
        assertWithTable(
                "SELECT a.s, b.s FROM t a RIGHT JOIN t b ON json_extract(a.v, '$.p') = json_extract(b.v, '$.p') ORDER BY a.s, b.s",
                """
                        s\ts1
                        \t
                        \tabc
                        abc\t
                        abc\tabc
                        xyz\txyz
                        zabcz\tzabcz
                        """,
                q -> q.withPlanContaining("Nested Loop Right Join").withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation            | Table | Workers |
                        -----------------------------------------------
                        |  0 | Sort                 |       |       1 |
                        |  1 | └─Projection         |       |       1 |
                        |* 2 |   └─Hash Right Join  |       |       1 |
                        |  3 |     ├─Projection     |       |       1 |
                        |  4 |     │ └─Table Scan   | t     |       1 |
                        |  5 |     └─Hash Build     |       |       1 |
                        |  6 |       └─Projection   |       |       1 |
                        |  7 |         └─Table Scan | t     |       1 |
                        -----------------------------------------------
                        
                          0 - keys: [s, s1]
                          1 - columns: [a.s, b.s AS s1]
                          2 - condition: json_extract(a.v, '$.p') = json_extract(b.v, '$.p')
                          3 - columns: [a.s, json_extract(a.v, '$.p') AS key]
                          6 - columns: [b.s, json_extract(b.v, '$.p') AS key]
                        """)
        );
    }

    @Test
    public void testNestedLoopRightJoinFilterInitFails() throws Exception {
        // the subquery filters the left side to the row 'xyz', whose v '{"p":"xyz"}' matches the
        // pattern 'xyz', so it joins every right row, NULL included
        assertJoinFilterInitFails(
                "SELECT a.%1$s, b.%1$s FROM (%2$s WHERE %1$s = 'xyz' AND %3$s) a RIGHT JOIN %2$s b ON a.%1$s = b.%1$s OR a.v ~ $1",
                "Nested Loop Right Join\n      filter: (a.%1$s=b.%1$s or a.v ~ $0::string)",
                "filter: a.%1$s = b.%1$s OR a.v ~ $1",
                "xyz",
                "xyz\tabc\nxyz\txyz\nxyz\tzabcz\nxyz\t\n",
                // a filter over sc would add a projection that drops sc above the scan
                "concat('[', v, ']') <> '[]'"
        );
    }

    @Test
    public void testOrderByLimitExtract() throws Exception {
        assertLimit(
                "SELECT s FROM t ORDER BY s DESC LIMIT length(json_extract($1, '$.n'))",
                "Encode sort light lo: length(json_extract())",
                """
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Top K        |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - keys: [s desc]
                              limit: length(json_extract($1, '$.n'))
                        """,
                """
                        s
                        zabcz
                        xyz
                        """
        );
    }

    @Test
    public void testOrderByLimitExtractOverUnion() throws Exception {
        assertLimit(
                "SELECT s FROM (SELECT s FROM t UNION ALL SELECT s FROM t) ORDER BY s DESC LIMIT length(json_extract($1, '$.n'))",
                "Encode sort lo: length(json_extract())",
                """
                        -------------------------------------------
                        | Id | Operation        | Table | Workers |
                        -------------------------------------------
                        |  0 | Top K            |       |       1 |
                        |  1 | └─Union All      |       |       1 |
                        |  2 |   ├─Projection   |       |       1 |
                        |  3 |   │ └─Table Scan | t     |       1 |
                        |  4 |   └─Projection   |       |       1 |
                        |  5 |     └─Table Scan | t     |       1 |
                        -------------------------------------------
                        
                          0 - keys: [s desc]
                              limit: length(json_extract($1, '$.n'))
                          2 - columns: [s::SYMBOL]
                          4 - columns: [s::SYMBOL]
                        """,
                """
                        s
                        zabcz
                        zabcz
                        """
        );
    }

    @Test
    public void testOrderByLimitExtractOverUnionWithoutEncodedSort() throws Exception {
        // the sort over a base without random access takes no LIMIT, so the Limit above it
        // evaluates its own copy of the LIMIT expression
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
        assertLimit(
                "SELECT s FROM (SELECT s FROM t UNION ALL SELECT s FROM t) ORDER BY s DESC LIMIT length(json_extract($1, '$.n'))",
                "Limit value: length(json_extract())",
                """
                        -------------------------------------------
                        | Id | Operation        | Table | Workers |
                        -------------------------------------------
                        |  0 | Top K            |       |       1 |
                        |  1 | └─Union All      |       |       1 |
                        |  2 |   ├─Projection   |       |       1 |
                        |  3 |   │ └─Table Scan | t     |       1 |
                        |  4 |   └─Projection   |       |       1 |
                        |  5 |     └─Table Scan | t     |       1 |
                        -------------------------------------------
                        
                          0 - keys: [s desc]
                              limit: length(json_extract($1, '$.n'))
                          2 - columns: [s::SYMBOL]
                          4 - columns: [s::SYMBOL]
                        """,
                """
                        s
                        zabcz
                        zabcz
                        """
        );
    }

    @Test
    public void testOrderByLimitExtractWithoutEncodedSort() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
        assertLimit(
                "SELECT s FROM t ORDER BY s DESC LIMIT length(json_extract($1, '$.n'))",
                "Sort light lo: length(json_extract())",
                """
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Top K        |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - keys: [s desc]
                              limit: length(json_extract($1, '$.n'))
                        """,
                """
                        s
                        zabcz
                        xyz
                        """
        );
    }

    @Test
    public void testOrderByLimitRangeExtract() throws Exception {
        assertLimit(
                "SELECT s FROM t ORDER BY s DESC LIMIT length(json_extract($1, '$.lo')), length(json_extract($1, '$.hi'))",
                "Encode sort light lo: length(json_extract()) hi: length(json_extract())",
                """
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Top K        |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - keys: [s desc]
                              limit: length(json_extract($1, '$.lo')), length(json_extract($1, '$.hi'))
                        """,
                """
                        s
                        xyz
                        abc
                        """
        );
    }

    @Test
    public void testOrderByLimitRangeExtractWithoutEncodedSort() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
        assertLimit(
                "SELECT s FROM t ORDER BY s DESC LIMIT length(json_extract($1, '$.lo')), length(json_extract($1, '$.hi'))",
                "Sort light lo: length(json_extract()) hi: length(json_extract())",
                """
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Top K        |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - keys: [s desc]
                              limit: length(json_extract($1, '$.lo')), length(json_extract($1, '$.hi'))
                        """,
                """
                        s
                        xyz
                        abc
                        """
        );
    }

    @Test
    public void testOrderByLimitWithFilter() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') IS NOT NULL ORDER BY s DESC LIMIT 1",
                """
                        s
                        zabcz
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testRuntimeConstantFilterReused() throws Exception {
        // the whole filter is a runtime constant, so each execution evaluates it once and passes
        // all rows or none
        assertBindsWithTable(
                "SELECT s FROM t WHERE json_extract($1, '$.p') = 'abc'",
                QueryAssertion::expectSize,
                jsonCase(JSON_ABC, "s\nabc\nxyz\nzabcz\n\n"),
                jsonCase(JSON_XYZ, "s\n"),
                jsonCase(JSON_ABC, "s\nabc\nxyz\nzabcz\n\n")
        );
    }

    @Test
    public void testRuntimeConstantFilterUnderGroupBy() throws Exception {
        assertWithTable(
                "SELECT count() c FROM t WHERE json_extract($1, '$.p') = 'abc'",
                """
                        c
                        4
                        """,
                q -> q.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testRuntimeConstantFilterUnderTopK() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract($1, '$.p') = 'abc' ORDER BY s LIMIT 2",
                """
                        s
                        
                        abc
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testRuntimeConstantFilterUnderTopKReused() throws Exception {
        // the parallel top K reads the page frames of the runtime-constant gate, which opens or
        // closes again on every execution
        assertBindsWithTable(
                "SELECT s FROM t WHERE json_extract($1, '$.p') = 'abc' ORDER BY s LIMIT 2",
                QueryAssertion::expectSize,
                jsonCase(JSON_ABC, "s\n\nabc\n"),
                jsonCase(JSON_XYZ, "s\n"),
                jsonCase(JSON_ABC, "s\n\nabc\n")
        );
    }

    @Test
    public void testSampleByAggregateExtract() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            assertQuery("SELECT ts, max(json_extract(v, '$.p')) m FROM t SAMPLE BY 1d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tm
                            2024-01-01T00:00:00.000000Z\txyz
                            2024-01-02T00:00:00.000000Z\tabc
                            """);
        });
    }

    @Test
    public void testSampleByFirstObservationExtract() throws Exception {
        // each day has one row with $.p
        assertWithTable(
                "SELECT ts, count(json_extract(v, '$.p')) c FROM t SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                """
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-02T00:00:00.000000Z\t1
                        """,
                q -> q.timestamp("ts").noRandomAccess()
        );
    }

    @Test
    public void testSampleByFirstObservationFillNullExtract() throws Exception {
        assertWithTable(
                "SELECT ts, count(json_extract(v, '$.p')) c FROM t SAMPLE BY 1d FILL(NULL) ALIGN TO FIRST OBSERVATION",
                """
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-02T00:00:00.000000Z\t1
                        """,
                q -> q.timestamp("ts").noRandomAccess()
        );
    }

    @Test
    public void testSampleByFirstObservationFillPrevExtract() throws Exception {
        assertWithTable(
                "SELECT ts, count(json_extract(v, '$.p')) c FROM t SAMPLE BY 1d FILL(PREV) ALIGN TO FIRST OBSERVATION",
                """
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-02T00:00:00.000000Z\t1
                        """,
                q -> q.timestamp("ts").noRandomAccess()
        );
    }

    @Test
    public void testSampleByFirstObservationFillValueExtract() throws Exception {
        assertWithTable(
                "SELECT ts, count(json_extract(v, '$.p')) c FROM t SAMPLE BY 1d FILL(10) ALIGN TO FIRST OBSERVATION",
                """
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-02T00:00:00.000000Z\t1
                        """,
                q -> q.timestamp("ts").noRandomAccess()
        );
    }

    @Test
    public void testSampleByFirstObservationKeyedFillNullExtract() throws Exception {
        // a keyed fill emits every key in every bucket, with NULL for a key that has no rows there
        assertWithTable(
                "SELECT * FROM (SELECT ts, s, count(json_extract(v, '$.p')) c FROM t SAMPLE BY 1d FILL(NULL) ALIGN TO FIRST OBSERVATION) ORDER BY ts, s",
                """
                        ts\ts\tc
                        2024-01-01T00:00:00.000000Z\t\tnull
                        2024-01-01T00:00:00.000000Z\tabc\t0
                        2024-01-01T00:00:00.000000Z\txyz\t1
                        2024-01-01T00:00:00.000000Z\tzabcz\tnull
                        2024-01-02T00:00:00.000000Z\t\t0
                        2024-01-02T00:00:00.000000Z\tabc\tnull
                        2024-01-02T00:00:00.000000Z\txyz\tnull
                        2024-01-02T00:00:00.000000Z\tzabcz\t1
                        """,
                q -> q.timestamp("ts")
        );
    }

    @Test
    public void testSampleByKeyedToExtractFillNull() throws Exception {
        // keyed SAMPLE BY ... FROM ... TO ... FILL(NULL) runs directly on SampleByFillNoneRecordCursor
        // and must release fillGrid's json_extract buffers on close
        assertWithJson(
                "{\"d\":\"2024-01-04\"}",
                "SELECT * FROM (SELECT ts, s, count() c FROM t SAMPLE BY 1d FROM '2024-01-01' TO to_timestamp(json_extract($1, '$.d'), 'yyyy-MM-dd') FILL(NULL)) ORDER BY ts, s",
                """
                        ts\ts\tc
                        2024-01-01T00:00:00.000000Z\t\tnull
                        2024-01-01T00:00:00.000000Z\tabc\t1
                        2024-01-01T00:00:00.000000Z\txyz\t1
                        2024-01-01T00:00:00.000000Z\tzabcz\tnull
                        2024-01-02T00:00:00.000000Z\t\t1
                        2024-01-02T00:00:00.000000Z\tabc\tnull
                        2024-01-02T00:00:00.000000Z\txyz\tnull
                        2024-01-02T00:00:00.000000Z\tzabcz\t1
                        2024-01-03T00:00:00.000000Z\t\tnull
                        2024-01-03T00:00:00.000000Z\tabc\tnull
                        2024-01-03T00:00:00.000000Z\txyz\tnull
                        2024-01-03T00:00:00.000000Z\tzabcz\tnull
                        """,
                q -> q.timestamp("ts")
        );
    }

    @Test
    public void testSampleByToExtractFillLinear() throws Exception {
        assertWithJson(
                "{\"d\":\"2024-01-03\"}",
                "SELECT ts, count() c FROM t SAMPLE BY 1d FROM '2024-01-01' TO to_timestamp(json_extract($1, '$.d'), 'yyyy-MM-dd') FILL(LINEAR)",
                """
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t2
                        2024-01-02T00:00:00.000000Z\t2
                        """,
                q -> q.timestamp("ts").expectSize()
        );
    }

    @Test
    public void testSampleByToExtractFillNull() throws Exception {
        // TO is exclusive, so the range ends with the empty bucket of 2024-01-03
        assertWithJson(
                "{\"d\":\"2024-01-04\"}",
                "SELECT ts, count() c FROM t SAMPLE BY 1d FROM '2024-01-01' TO to_timestamp(json_extract($1, '$.d'), 'yyyy-MM-dd') FILL(NULL)",
                """
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t2
                        2024-01-02T00:00:00.000000Z\t2
                        2024-01-03T00:00:00.000000Z\tnull
                        """,
                q -> q.timestamp("ts").noRandomAccess()
        );
    }

    @Test
    public void testSampleByWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            assertQuery("SELECT ts, count() c FROM t WHERE json_extract(v, '$.p') IS NOT NULL SAMPLE BY 1d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testSubqueryFilter() throws Exception {
        assertWithTable(
                "SELECT s FROM (SELECT * FROM t WHERE v = json_extract($1, '$.p'))",
                """
                        s
                        abc
                        """
        );
    }

    @Test
    public void testUnnestExtract() throws Exception {
        assertWithTable(
                "SELECT t.s, u.x FROM t, UNNEST(json_extract(t.v, '$.a') COLUMNS(x DOUBLE)) u",
                """
                        s\tx
                        """,
                q -> q.noRandomAccess().withPlanContaining("Unnest").withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Projection     |       |       1 |
                        |  1 | └─Unnest       |       |       1 |
                        |  2 |   └─Table Scan | t     |       1 |
                        -----------------------------------------
                        
                          0 - columns: [t.s, u.x]
                          1 - expressions: [json_extract(t.v, '$.a')]
                              columns: [x]
                        """)
        );
    }

    @Test
    public void testWindowJoinAggregateExtract() throws Exception {
        // each row sees the two rows of its day, and exactly one of them has $.p; the window of
        // zabcz starts at 23:00 of the first day, so it also includes the prevailing row xyz
        assertWithTable(
                "SELECT a.s, count(json_extract(b.v, '$.p')) c FROM t a WINDOW JOIN t b RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING",
                """
                        s\tc
                        abc\t1
                        xyz\t1
                        zabcz\t2
                        \t1
                        """,
                q -> q.noRandomAccess().expectSize(!isParallel)
        );
    }

    @Test
    public void testWindowJoinDynamicBoundExtract() throws Exception {
        // the window reaches 3 hours back, the length of abc, and it includes the prevailing row: the latest
        // row at or before its start, here xyz for both rows of the second day
        assertWithTable(
                "SELECT a.s, count() c FROM t a WINDOW JOIN t b RANGE BETWEEN length(json_extract($1, '$.p')) HOURS PRECEDING AND CURRENT ROW",
                """
                        s\tc
                        abc\t1
                        xyz\t2
                        zabcz\t2
                        \t3
                        """,
                q -> q.noRandomAccess().expectSize(!isParallel).withPlanContaining("window lo: dynamic").withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Projection     |       |       1 |
                        |  1 | └─Window Join  |       |       1 |
                        |  2 |   ├─Table Scan | t     |       1 |
                        |  3 |   └─Table Scan | t     |       1 |
                        -----------------------------------------
                        
                          0 - columns: [s, c]
                          1 - range: between length(json_extract($1, '$.p'))h preceding and current row
                              prevailing: include
                              values: [count() AS c]
                        """)
        );
    }

    @Test
    public void testWindowJoinFilter() throws Exception {
        assertWithTable(
                "SELECT a.s, count() c FROM t a WINDOW JOIN t b ON (a.s = b.s) AND json_extract(b.v, '$.p') = 'abc' RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING",
                """
                        s\tc
                        abc\t0
                        xyz\t0
                        zabcz\t1
                        \t0
                        """,
                q -> q.noRandomAccess().expectSize(!isParallel)
        );
    }

    @Test
    public void testWindowJoinMasterFilter() throws Exception {
        // the filter keeps the master row zabcz, whose window from 23:00 of the first day to 01:00
        // holds zabcz and the NULL row, plus the prevailing row xyz; the parallel window join runs
        // the master filter itself, in the owner copy and the per-worker copies
        assertWithTable(
                "SELECT a.s, count() c FROM t a WINDOW JOIN t b RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING WHERE json_extract(a.v, '$.p') = 'abc'",
                """
                        s\tc
                        zabcz\t3
                        """,
                q -> q.noRandomAccess().withPlanContaining(
                        isParallel ? "master filter: json_extract()='abc'" : "Filter filter: json_extract()='abc'"
                ).withBatchPlan("""
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Projection     |       |       1 |
                        |  1 | └─Window Join  |       |       1 |
                        |* 2 |   ├─Table Scan | t     |       1 |
                        |  3 |   └─Table Scan | t     |       1 |
                        -----------------------------------------
                        
                          0 - columns: [s, c]
                          1 - range: between 1h preceding and 1h following
                              prevailing: include
                              values: [count() AS c]
                          2 - filter: json_extract(v, '$.p') = 'abc'
                        """)
        );
    }

    private static void assertFactoryRows(RecordCursorFactory factory, String expected) throws Exception {
        final long memoryBefore = QueryAssertion.getMemUsedByFactories();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory, cursor);
        }
        Assert.assertEquals(expected, sink.toString());
        final long kept = QueryAssertion.getMemUsedByFactories() - memoryBefore;
        Assert.assertTrue("the closed cursor keeps " + kept + " bytes", kept <= 64 * 1024);
    }

    private static void assertInitFails(RecordCursorFactory factory, String query) throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, JSON_ABC);
        bindVariableService.setInt(1, 30);
        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
            Assert.fail("the IN list must reject an INT value");
        } catch (SqlException e) {
            Assert.assertEquals(query.indexOf("$2"), e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: INT -> SYMBOL");
        }
    }

    private static void assertSecondPatternFails(RecordCursorFactory factory, String query) throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, JSON_ABC);
        bindVariableService.setStr(1, "[");
        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
            Assert.fail("the second regex pattern must not compile");
        } catch (SqlException e) {
            Assert.assertEquals(query.indexOf("$2") + 1, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed character class");
        }
    }

    // The bad pattern fails the join filter's init() after the join has taken over both child cursors.
    private static void assertPatternFails(RecordCursorFactory factory, String query) throws Exception {
        bindVariableService.setStr(0, "[");
        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
            Assert.fail("the pattern must not compile");
        } catch (SqlException e) {
            // the position points at the rejected pattern character, counted after an opening quote
            Assert.assertEquals(query.indexOf("$1") + 1, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed character class");
        }
    }

    private static void createIndexedTable() throws Exception {
        execute("CREATE TABLE ti (si SYMBOL INDEX, sc SYMBOL INDEX TYPE POSTING INCLUDE (v), v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO ti VALUES
                ('abc', 'abc', 'abc', '2024-01-01T00:00:00.000000Z'),
                ('xyz', 'xyz', '{"p":"xyz"}', '2024-01-01T01:00:00.000000Z'),
                ('zabcz', 'zabcz', '{"p":"abc"}', '2024-01-02T00:00:00.000000Z'),
                (NULL, NULL, NULL, '2024-01-02T01:00:00.000000Z')
                """);
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('abc', 'abc', '2024-01-01T00:00:00.000000Z'),
                ('xyz', '{"p":"xyz"}', '2024-01-01T01:00:00.000000Z'),
                ('zabcz', '{"p":"abc"}', '2024-01-02T00:00:00.000000Z'),
                (NULL, NULL, '2024-01-02T01:00:00.000000Z')
                """);
    }

    // binds the JSON document to $1
    private static BindVarTuple jsonCase(String json, String expected) {
        return BindVarTuple.ok(json, expected, binds -> binds.setStr(0, json));
    }

    // only the async filter hands its filter to the join; the join reads the serial filter's cursor
    private String asOfJoinPlan() {
        return isParallel ? "Filtered AsOf Join Fast" : "Filter filter: ";
    }

    // runs every case through one factory, so each execution reads $1 again after the previous
    // one released the functions' buffers
    private void assertBindsWithTable(String query, UnaryOperator<QueryAssertion> properties, BindVarTuple... cases) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            properties.apply(assertQuery(query).noLeakCheck()).assertBinds(new ObjList<>(cases));
        });
    }

    // A join filter fails to initialize after the join has taken over both child cursors, and the
    // filtered left side reads its rows through a cursor whose close() releases its filter: an index
    // scan over ti with each of the given filters, or the serial filter over t with the first one.
    // concat() keeps its arguments in a list that its close() empties, and a comparison of two
    // symbol columns allocates its lookup cache again, so neither may get cursorClosed() once the
    // scan's factory has freed it. The factory still runs after the failure, and a factory that
    // closes right after the failure frees everything. The plan pins the scan right under the join,
    // as a projection in between would close the scan's cursor only once.
    private void assertJoinFilterInitFails(
            String queryTemplate,
            String joinPlanTemplate,
            String batchJoinFilterTemplate,
            String validPattern,
            String expectedRows,
            String... filters
    ) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            createIndexedTable();
            // key column, table, filter of the left side, plan of the left side
            final ObjList<String[]> cases = new ObjList<>();
            for (String filter : filters) {
                cases.add(new String[]{"si", "ti", filter, "PageFrame\n            Index forward scan on: si"});
            }
            // the JIT compiles s = 'xyz' and the Java filter re-checks the rows it keeps
            cases.add(new String[]{"s", "t", filters[0], isParallel ? "Async JIT Filter" : "Filter filter: "});
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            for (int i = 0, n = cases.size(); i < n; i++) {
                final String[] c = cases.getQuick(i);
                final String query = String.format(queryTemplate, c[0], c[1], c[2]);
                bindVariableService.clear();
                bindVariableService.setStr(0, validPattern);
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlanContaining(
                                "Nested Loop Left Join",
                                "Build",
                                String.format(batchJoinFilterTemplate, c[0]),
                                c[1].equals("ti") ? "Frame Scan" : "Table Scan",
                                c[1].equals("ti") ? "key filter: si = 'xyz'" : "s = 'xyz'"
                        )
                        .assertsPlanContaining(
                                String.format(joinPlanTemplate, c[0]) + "\n        " + c[3]
                        );
                try {
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(queryEngine);
                        try (RecordCursorFactory factory = select(query)) {
                            assertPatternFails(factory, query);
                            bindVariableService.setStr(0, validPattern);
                            assertFactoryRows(factory, c[0] + '\t' + c[0] + "1\n" + expectedRows);
                        }
                        try (RecordCursorFactory factory = select(query)) {
                            assertPatternFails(factory, query);
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    private void assertLimit(String query, String planFragment, String batchPlan, String expected) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_LIMITS);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(planFragment)
                    .withBatchPlan(batchPlan)
                    .returns(expected);
        });
    }

    // runs the query through one factory with a limit of two, three and two again; the caller
    // creates the table
    private void assertLimitBinds(String query, String planFragment, String batchPlan, String expectedTwo, String expectedThree) throws Exception {
        bindVariableService.setStr(0, "{\"n\":\"ab\"}");
        assertQuery(query).noLeakCheck().withBatchPlan(batchPlan).assertsPlanContaining(planFragment);
        assertQuery(query).noLeakCheck().expectSize().assertBinds(new ObjList<>(
                jsonCase("{\"n\":\"ab\"}", expectedTwo),
                jsonCase("{\"n\":\"abc\"}", expectedThree),
                jsonCase("{\"n\":\"ab\"}", expectedTwo)
        ));
    }

    private void assertWithIndexedTable(String query, String expected, UnaryOperator<QueryAssertion> properties) throws Exception {
        assertMemoryLeak(() -> {
            createIndexedTable();
            properties.apply(assertQuery(query).noLeakCheck()).returns(expected);
        });
    }

    private void assertWithJson(String json, String query, String expected, UnaryOperator<QueryAssertion> properties) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, json);
            properties.apply(assertQuery(query).noLeakCheck()).returns(expected);
        });
    }

    private void assertWithTable(String query, String expected) throws Exception {
        assertWithTable(query, expected, UnaryOperator.identity());
    }

    private void assertWithTable(String query, String expected, UnaryOperator<QueryAssertion> properties) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            properties.apply(assertQuery(query).noLeakCheck()).returns(expected);
        });
    }
}
