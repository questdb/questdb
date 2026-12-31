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
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class WindowDeduplicationTest extends AbstractCairoTest {
    private static final String CREATE_TABLE = "CREATE TABLE lp_window_prune (unused INT,id INT,grp SYMBOL,v DOUBLE)";
    private static final String INSERT_ROWS = "INSERT INTO lp_window_prune VALUES (30,3,'a',30),(10,1,'a',10),(20,2,'b',20),(40,4,'b',40)";

    @Test
    public void testCountOverWindowSkipsUnreadCalls() throws Exception {
        assertQuery("SELECT count(*) c FROM (SELECT id, sum(unused::DECIMAL(1,0)) OVER () s FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .noRandomAccess()
                .expectSize()
                .withPlan("""
                        Count
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        -------------------------------------------------
                        | Id | Operation    | Table           | Workers |
                        -------------------------------------------------
                        |  0 | Group By     |                 |       1 |
                        |  1 | └─Table Scan | lp_window_prune |       1 |
                        -------------------------------------------------
                        
                          0 - values: [count() AS c]
                        """)
                .returns("""
                        c
                        4
                        """);
    }

    @Test
    public void testEqualCallDesignatingConsumerTimestampStaysSeparate() throws Exception {
        // The window delivers rows in ts order, not in b order, so ORDER BY b keeps its sort: the planner cannot prove a
        // window value ordered (the same elision returned wrong rows for ORDER BY a non-designated TIMESTAMP column).
        assertQuery("SELECT ts, first_value(ts) OVER (ORDER BY ts) a, first_value(ts) OVER (ORDER BY ts) b FROM lp_window_ts ORDER BY b")
                .ddl("CREATE TABLE lp_window_ts AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY")
                .timestamp("b")
                .expectSize()
                .withPlan("""
                        Encode sort
                          keys: [b]
                            Window
                              functions: [first_value(ts) over (),first_value(ts) over ()]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: lp_window_ts
                        """)
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation        | Table        | Workers |
                        --------------------------------------------------
                        |  0 | Sort             |              |       1 |
                        |  1 | └─Projection     |              |       1 |
                        |  2 |   └─Window       |              |       1 |
                        |  3 |     └─Table Scan | lp_window_ts |       1 |
                        --------------------------------------------------
                        
                          0 - keys: [b]
                          1 - columns: [ts, a, b]
                          2 - functions: [first_value(ts) AS a, first_value(ts) AS b]
                              order by: [ts]
                              frame: range between unbounded preceding and current row
                        
                        Note
                          - output ordered by b
                        """)
                .returns("""
                        ts\ta\tb
                        2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                        2024-01-01T01:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                        2024-01-01T02:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testEqualCallsOfLowerWindowMergeIntoOneUpperCall() throws Exception {
        assertQuery("SELECT id, sum(v) OVER (PARTITION BY grp ORDER BY id) a, sum(v) OVER (PARTITION BY grp ORDER BY id) b, " +
                "sum(a) OVER (ORDER BY id) c, sum(b) OVER (ORDER BY id) d FROM lp_window_prune")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        SelectedRecord
                            CachedWindowLight
                              orderedFunctions: [[id] => [sum(a) over (rows between unbounded preceding and current row)]]
                                CachedWindowLight
                                  orderedFunctions: [[id] => [sum(v) over (partition by [grp] rows between unbounded preceding and current row)]]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ------------------------------------------------------
                        | Id | Operation         | Table           | Workers |
                        ------------------------------------------------------
                        |  0 | Projection        |                 |       1 |
                        |  1 | └─Cached Window   |                 |       1 |
                        |  2 |   └─Cached Window |                 |       1 |
                        |  3 |     └─Table Scan  | lp_window_prune |       1 |
                        ------------------------------------------------------
                        
                          0 - columns: [id, a, a AS b, c, c AS d]
                          1 - functions: [sum(a) AS c]
                              order by: [id]
                              frame: range between unbounded preceding and current row
                          2 - functions: [sum(v) AS a]
                              partition by: [grp]
                              order by: [id]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\ta\tb\tc\td
                        3\t40.0\t40.0\t70.0\t70.0
                        1\t10.0\t10.0\t10.0\t10.0
                        2\t20.0\t20.0\t30.0\t30.0
                        4\t60.0\t60.0\t130.0\t130.0
                        """);
    }

    @Test
    public void testEqualCallsOfNestedAndTopLevelWindowsComputeOnce() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT id, sum(v) OVER (ORDER BY id) a, sum(sum(v) OVER (ORDER BY id)) OVER (ORDER BY id) b FROM lp_window_prune")
                    .expectSize()
                    .withPlan("""
                            CachedWindowLight
                              orderedFunctions: [[id] => [sum(sum) over (rows between unbounded preceding and current row)]]
                                CachedWindowLight
                                  orderedFunctions: [[id] => [sum(v) over (rows between unbounded preceding and current row)]]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation         | Table           | Workers |
                            ------------------------------------------------------
                            |  0 | Projection        |                 |       1 |
                            |  1 | └─Cached Window   |                 |       1 |
                            |  2 |   └─Cached Window |                 |       1 |
                            |  3 |     └─Table Scan  | lp_window_prune |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [id, sum AS a, b]
                              1 - functions: [sum(sum) AS b]
                                  order by: [id]
                                  frame: range between unbounded preceding and current row
                              2 - functions: [sum(v)]
                                  order by: [id]
                                  frame: range between unbounded preceding and current row
                            """)
                    .returns("""
                            id\ta\tb
                            3\t60.0\t100.0
                            1\t10.0\t10.0
                            2\t30.0\t40.0
                            4\t100.0\t200.0
                            """);
        });
    }

    @Test
    public void testEqualCallsOfNestedAndTopLevelWindowsOrderedByAliasesComputeOnce() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT id + 1 a, id + 1 b, sum(v) OVER (ORDER BY a) s, " +
                    "sum(sum(v) OVER (ORDER BY b)) OVER (ORDER BY a) t FROM lp_window_prune";
            final String expected = """
                    a\tb\ts\tt
                    4\t4\t60.0\t100.0
                    2\t2\t10.0\t10.0
                    3\t3\t30.0\t40.0
                    5\t5\t100.0\t200.0
                    """;
            assertQuery(sql)
                    .expectSize()
                    .withPlan("""
                            CachedWindowLight
                              orderedFunctions: [[a] => [sum(sum) over (rows between unbounded preceding and current row)]]
                                CachedWindowLight
                                  orderedFunctions: [[b] => [sum(v) over (rows between unbounded preceding and current row)]]
                                    VirtualRecord
                                      functions: [id+1,id+1,v]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_window_prune
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation          | Table           | Workers |
                            -------------------------------------------------------
                            |  0 | Projection         |                 |       1 |
                            |  1 | └─Cached Window    |                 |       1 |
                            |  2 |   └─Cached Window  |                 |       1 |
                            |  3 |     └─Projection   |                 |       1 |
                            |  4 |       └─Table Scan | lp_window_prune |       1 |
                            -------------------------------------------------------
                            
                              0 - columns: [a, b, sum AS s, t]
                              1 - functions: [sum(sum) AS t]
                                  order by: [a]
                                  frame: range between unbounded preceding and current row
                              2 - functions: [sum(v)]
                                  order by: [b]
                                  frame: range between unbounded preceding and current row
                              3 - columns: [id + 1 AS a, id + 1 AS b, v]
                            """)
                    .returns(expected);
            assertQueryBothPaths(sql, expected);
        });
    }

    @Test
    public void testEqualCallsOrderedByEqualAliasesComputeOnce() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT id + 1 a, id + 1 b, sum(v) OVER (ORDER BY a) s1, sum(v) OVER (ORDER BY b) s2 FROM lp_window_prune")
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                CachedWindowLight
                                  orderedFunctions: [[a] => [sum(v) over (rows between unbounded preceding and current row)]]
                                    VirtualRecord
                                      functions: [id+1,id+1,v]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_window_prune
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation        | Table           | Workers |
                            -----------------------------------------------------
                            |  0 | Projection       |                 |       1 |
                            |  1 | └─Cached Window  |                 |       1 |
                            |  2 |   └─Projection   |                 |       1 |
                            |  3 |     └─Table Scan | lp_window_prune |       1 |
                            -----------------------------------------------------
                            
                              0 - columns: [a, b, s1, s1 AS s2]
                              1 - functions: [sum(v) AS s1]
                                  order by: [a]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [id + 1 AS a, id + 1 AS b, v]
                            """)
                    .returns("""
                            a\tb\ts1\ts2
                            4\t4\t60.0\t60.0
                            2\t2\t10.0\t10.0
                            3\t3\t30.0\t30.0
                            5\t5\t100.0\t100.0
                            """);
        });
    }

    @Test
    public void testEqualTopLevelCallsMergeIntoOneNestedCall() throws Exception {
        assertQuery("SELECT id, sum(v) OVER (ORDER BY id) a, sum(sum(v) OVER (ORDER BY id)) OVER (ORDER BY id) b, sum(v) OVER (ORDER BY id) c FROM lp_window_prune")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          orderedFunctions: [[id] => [sum(sum) over (rows between unbounded preceding and current row)]]
                            CachedWindowLight
                              orderedFunctions: [[id] => [sum(v) over (rows between unbounded preceding and current row)]]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ------------------------------------------------------
                        | Id | Operation         | Table           | Workers |
                        ------------------------------------------------------
                        |  0 | Projection        |                 |       1 |
                        |  1 | └─Cached Window   |                 |       1 |
                        |  2 |   └─Cached Window |                 |       1 |
                        |  3 |     └─Table Scan  | lp_window_prune |       1 |
                        ------------------------------------------------------
                        
                          0 - columns: [id, sum AS a, b, sum AS c]
                          1 - functions: [sum(sum) AS b]
                              order by: [id]
                              frame: range between unbounded preceding and current row
                          2 - functions: [sum(v)]
                              order by: [id]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\ta\tb\tc
                        3\t60.0\t100.0\t60.0
                        1\t10.0\t10.0\t10.0
                        2\t30.0\t40.0\t30.0
                        4\t100.0\t200.0\t100.0
                        """);
    }

    @Test
    public void testEqualWindowCallsComputeOnce() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT id, sum(v) OVER (PARTITION BY grp) a, sum(v) OVER (PARTITION BY grp) b, sum(lp_window_prune.v) OVER (PARTITION BY grp) c FROM lp_window_prune")
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                CachedWindowLight
                                  unorderedFunctions: [sum(v) over (partition by [grp])]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation       | Table           | Workers |
                            ----------------------------------------------------
                            |  0 | Projection      |                 |       1 |
                            |  1 | └─Cached Window |                 |       1 |
                            |  2 |   └─Table Scan  | lp_window_prune |       1 |
                            ----------------------------------------------------
                            
                              0 - columns: [id, a, a AS b, a AS c]
                              1 - functions: [sum(v) AS a]
                                  partition by: [grp]
                                  frame: range between unbounded preceding and current row
                            """)
                    .returns("""
                            id\ta\tb\tc
                            3\t40.0\t40.0\t40.0
                            1\t40.0\t40.0\t40.0
                            2\t60.0\t60.0\t60.0
                            4\t60.0\t60.0\t60.0
                            """);
        });
    }

    @Test
    public void testEqualWindowCallsMergeUnderAggregate() throws Exception {
        assertQuery("SELECT a = b eq, count() FROM (SELECT sum(v) OVER (PARTITION BY grp) a, sum(v) OVER (PARTITION BY grp) b FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        GroupBy vectorized: false
                          keys: [eq]
                          values: [count(*)]
                            SelectedRecord
                                CachedWindowLight
                                  unorderedFunctions: [sum(v) over (partition by [grp])]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Group By        |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - keys: [a = a AS eq]
                              values: [count()]
                          1 - functions: [sum(v) AS a]
                              partition by: [grp]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        eq\tcount
                        true\t4
                        """);
    }

    @Test
    public void testEqualWindowCallsMergeUnderFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT * FROM (SELECT id, row_number() OVER (ORDER BY v) a, row_number() OVER (ORDER BY v) b FROM lp_window_prune) WHERE b > 2")
                    .withPlan("""
                            SelectedRecord
                                Filter filter: 2<a
                                    CachedWindowLight
                                      orderedFunctions: [[v] => [row_number()]]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_window_prune
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation         | Table           | Workers |
                            ------------------------------------------------------
                            |  0 | Projection        |                 |       1 |
                            |* 1 | └─Filter          |                 |       1 |
                            |  2 |   └─Cached Window |                 |       1 |
                            |  3 |     └─Table Scan  | lp_window_prune |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [id, a, a AS b]
                              1 - filter: a > 2
                              2 - functions: [row_number() AS a]
                                  order by: [v]
                                  frame: range between unbounded preceding and current row
                            """)
                    .returns("""
                            id\ta\tb
                            3\t3\t3
                            4\t4\t4
                            """);
        });
    }

    @Test
    public void testEqualWindowCallsReadByOneExpressionComputeOnce() throws Exception {
        assertQuery("SELECT id, sum(v) OVER (PARTITION BY grp) + sum(v) OVER (PARTITION BY grp) * sum(v) OVER (PARTITION BY grp) s FROM lp_window_prune")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        VirtualRecord
                          functions: [id,sum+sum*sum]
                            CachedWindowLight
                              unorderedFunctions: [sum(v) over (partition by [grp])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Projection      |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [id, sum + sum * sum AS s]
                          1 - functions: [sum(v)]
                              partition by: [grp]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\ts
                        3\t1640.0
                        1\t1640.0
                        2\t3660.0
                        4\t3660.0
                        """);
    }

    @Test
    public void testFilterCannotChangeWindowPartition() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQueryBothPaths("SELECT id,rn FROM (SELECT id,row_number() OVER (ORDER BY id) rn FROM lp_window_prune) WHERE id>=3 ORDER BY id",
                    "id\trn\n3\t3\n4\t4\n");
        });
    }

    @Test
    public void testHiddenPartitionAndOrderColumnsSurvivePruning() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQueryBothPaths("SELECT rn FROM (SELECT id,row_number() OVER (PARTITION BY grp ORDER BY v DESC) rn FROM lp_window_prune) ORDER BY rn",
                    "rn\n1\n1\n2\n2\n");
        });
    }

    @Test
    public void testInputOrderIsPreservedThroughWindowBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQueryBothPaths("SELECT id,prev FROM (SELECT id,lag(id) OVER () prev FROM (SELECT id FROM lp_window_prune ORDER BY id DESC)) WHERE id<4",
                    "id\tprev\n3\t4\n2\t3\n1\t2\n");
        });
    }

    @Test
    public void testInsertSelectUsesWindowSource() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            execute("CREATE TABLE lp_window_insert (id INT,rn LONG)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                execute(compiler, "INSERT INTO lp_window_insert SELECT id,row_number() OVER (ORDER BY id) FROM lp_window_prune");
                Assert.assertNotNull(compiler.getPlanForTesting());
                assertWindowLayouts(compiler.getPlanForTesting());
            }
            assertQuery("SELECT * FROM lp_window_insert ORDER BY id").expectSize().returns("id\trn\n1\t1\n2\t2\n3\t3\n4\t4\n");
        });
    }

    @Test
    public void testMergedWindowCallReadThroughUnreadAlias() throws Exception {
        assertQuery("SELECT id, b FROM (SELECT id, sum(v) OVER (PARTITION BY grp) a, sum(v) OVER (PARTITION BY grp) b FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          unorderedFunctions: [sum(v) over (partition by [grp])]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Projection      |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [id, a AS b]
                          1 - functions: [sum(v) AS a]
                              partition by: [grp]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\tb
                        3\t40.0
                        1\t40.0
                        2\t60.0
                        4\t60.0
                        """);
    }

    @Test
    public void testMergedWindowCallWithUnreadAlias() throws Exception {
        assertQuery("SELECT id, a FROM (SELECT id, sum(v) OVER (PARTITION BY grp) a, sum(v) OVER (PARTITION BY grp) b FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          unorderedFunctions: [sum(v) over (partition by [grp])]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Projection      |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [id, a]
                          1 - functions: [sum(v) AS a]
                              partition by: [grp]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\ta
                        3\t40.0
                        1\t40.0
                        2\t60.0
                        4\t60.0
                        """);
    }

    @Test
    public void testNestedWindowReadByKeptAndUnreadCallsSurvives() throws Exception {
        assertQuery("""
                SELECT id, b FROM (
                    SELECT id, sum(row_number() OVER (ORDER BY v)) OVER (ORDER BY id) b,
                        sum((row_number() OVER (ORDER BY v) * 10)::DECIMAL(1,0)) OVER () c
                    FROM lp_window_prune
                )""")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          orderedFunctions: [[id] => [sum(row_number) over (rows between unbounded preceding and current row)]]
                            CachedWindowLight
                              orderedFunctions: [[v] => [row_number()]]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ------------------------------------------------------
                        | Id | Operation         | Table           | Workers |
                        ------------------------------------------------------
                        |  0 | Projection        |                 |       1 |
                        |  1 | └─Cached Window   |                 |       1 |
                        |  2 |   └─Cached Window |                 |       1 |
                        |  3 |     └─Table Scan  | lp_window_prune |       1 |
                        ------------------------------------------------------
                        
                          0 - columns: [id, b]
                          1 - functions: [sum(row_number) AS b]
                              order by: [id]
                              frame: range between unbounded preceding and current row
                          2 - functions: [row_number()]
                              order by: [v]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\tb
                        3\t6.0
                        1\t1.0
                        2\t3.0
                        4\t10.0
                        """);
    }

    @Test
    public void testNestedWindowReadOnlyByUnreadCallIsRemoved() throws Exception {
        assertQuery("SELECT id, x FROM (SELECT id, sum((row_number() OVER (ORDER BY v) * 10)::DECIMAL(1,0)) OVER () s, sum(v) OVER () x FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          unorderedFunctions: [sum(v) over ()]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Projection      |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [id, x]
                          1 - functions: [sum(v) AS x]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\tx
                        3\t100.0
                        1\t100.0
                        2\t100.0
                        4\t100.0
                        """);
    }

    @Test
    public void testNestedWindowsKeepSeparateInputLayouts() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQueryBothPaths("SELECT id,rn,lag(rn) OVER (ORDER BY id) prev FROM (SELECT id,row_number() OVER (PARTITION BY grp ORDER BY v) rn FROM lp_window_prune) ORDER BY id",
                    "id\trn\tprev\n1\t1\tnull\n2\t1\t1\n3\t2\t1\n4\t2\t2\n");
        });
    }

    @Test
    public void testNestedWindowsWithEveryCallUnreadAreRemoved() throws Exception {
        assertQuery("SELECT id FROM (SELECT id, sum((row_number() OVER (ORDER BY v) * 10)::DECIMAL(1,0)) OVER (ORDER BY id) b FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        PageFrame
                            Row forward scan
                            Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation  | Table           | Workers |
                        -----------------------------------------------
                        |  0 | Table Scan | lp_window_prune |       1 |
                        -----------------------------------------------
                        """)
                .returns("""
                        id
                        3
                        1
                        2
                        4
                        """);
    }

    @Test
    public void testUnreadWindowCallBetweenReadCallsIsDropped() throws Exception {
        assertQuery("""
                SELECT id, a, c FROM (
                    SELECT id, row_number() OVER (PARTITION BY grp ORDER BY v DESC) a,
                        sum(unused::DECIMAL(1,0)) OVER (PARTITION BY unused ORDER BY id) b,
                        sum(v) OVER () c
                    FROM lp_window_prune
                )""")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          orderedFunctions: [[v desc] => [row_number() over (partition by [grp])]]
                          unorderedFunctions: [sum(v) over ()]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Projection      |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [id, a, c]
                          1 - functions: [row_number() AS a]
                              partition by: [grp]
                              order by: [v desc]
                              frame: range between unbounded preceding and current row
                              functions: [sum(v) AS c]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\ta\tc
                        3\t1\t100.0
                        1\t2\t100.0
                        2\t2\t100.0
                        4\t1\t100.0
                        """);
    }

    @Test
    public void testUnreadWindowCallIsNotEvaluated() throws Exception {
        assertQuery("SELECT id FROM (SELECT id, sum(id::DECIMAL(2,0)) OVER () s FROM wp) ORDER BY id")
                .ddl("CREATE TABLE wp (id INT)", "INSERT INTO wp VALUES (1), (2), (3), (100)")
                .expectSize()
                .withPlan("""
                        Encode sort light
                          keys: [id]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: wp
                        """)
                .withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Sort         |       |       1 |
                        |  1 | └─Table Scan | wp    |       1 |
                        ---------------------------------------
                        
                          0 - keys: [id]
                        """)
                .returns("""
                        id
                        1
                        2
                        3
                        100
                        """);
    }

    @Test
    public void testUnreadWindowCallSharingInputWithReadCallIsDropped() throws Exception {
        assertQuery("SELECT id, a FROM (SELECT id, sum(v) OVER (ORDER BY id) a, sum(v::DECIMAL(1,0)) OVER (PARTITION BY grp) b FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        CachedWindowLight
                          orderedFunctions: [[id] => [sum(v) over (rows between unbounded preceding and current row)]]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation       | Table           | Workers |
                        ----------------------------------------------------
                        |  0 | Projection      |                 |       1 |
                        |  1 | └─Cached Window |                 |       1 |
                        |  2 |   └─Table Scan  | lp_window_prune |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [id, a]
                          1 - functions: [sum(v) AS a]
                              order by: [id]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id\ta
                        3\t60.0
                        1\t10.0
                        2\t30.0
                        4\t100.0
                        """);
    }

    @Test
    public void testUnreadWindowCallUnderReadFilterIsDropped() throws Exception {
        assertQuery("SELECT id FROM (SELECT id, row_number() OVER (ORDER BY v) rn, sum(unused::DECIMAL(1,0)) OVER () b FROM lp_window_prune) WHERE rn > 2")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .withPlan("""
                        SelectedRecord
                            Filter filter: 2<rn
                                CachedWindowLight
                                  orderedFunctions: [[v] => [row_number()]]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ------------------------------------------------------
                        | Id | Operation         | Table           | Workers |
                        ------------------------------------------------------
                        |  0 | Projection        |                 |       1 |
                        |* 1 | └─Filter          |                 |       1 |
                        |  2 |   └─Cached Window |                 |       1 |
                        |  3 |     └─Table Scan  | lp_window_prune |       1 |
                        ------------------------------------------------------
                        
                          0 - columns: [id]
                          1 - filter: rn > 2
                          2 - functions: [row_number() AS rn]
                              order by: [v]
                              frame: range between unbounded preceding and current row
                        """)
                .returns("""
                        id
                        3
                        4
                        """);
    }

    @Test
    public void testVolatileUnreadWindowCallIsDropped() throws Exception {
        assertQuery("SELECT id FROM (SELECT id, sum(rnd_int(1, 1_000_000, 0)) OVER () r FROM lp_window_prune)")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        PageFrame
                            Row forward scan
                            Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation  | Table           | Workers |
                        -----------------------------------------------
                        |  0 | Table Scan | lp_window_prune |       1 |
                        -----------------------------------------------
                        """)
                .returns("""
                        id
                        3
                        1
                        2
                        4
                        """);
    }

    @Test
    public void testVolatileWindowCallsDoNotMerge() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT a = b eq, count() FROM (SELECT first_value(rnd_int(1, 1_000_000, 0)) OVER (ORDER BY id ROWS CURRENT ROW) a, " +
                    "first_value(rnd_int(1, 1_000_000, 0)) OVER (ORDER BY id ROWS CURRENT ROW) b FROM lp_window_prune)")
                    .expectSize()
                    .withPlan("""
                            GroupBy vectorized: false
                              keys: [eq]
                              values: [count(*)]
                                CachedWindowLight
                                  orderedFunctions: [[id] => [first_value(rnd_int(1,1000000,0)) over (),first_value(rnd_int(1,1000000,0)) over ()]]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation       | Table           | Workers |
                            ----------------------------------------------------
                            |  0 | Group By        |                 |       1 |
                            |  1 | └─Cached Window |                 |       1 |
                            |  2 |   └─Table Scan  | lp_window_prune |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [a = b AS eq]
                                  values: [count()]
                              1 - functions: [first_value(rnd_int(1, 1000000, 0)) AS a, first_value(rnd_int(1, 1000000, 0)) AS b]
                                  order by: [id]
                                  frame: rows between current row and current row
                            """)
                    .returns("""
                            eq\tcount
                            false\t4
                            """);
        });
    }

    @Test
    public void testVolatileWindowOrderingAliasesKeepSeparateValues() throws Exception {
        assertQuery("SELECT rnd_int() a, rnd_int() b, row_number() OVER (ORDER BY a) r1, " +
                "row_number() OVER (ORDER BY a) r2, row_number() OVER (ORDER BY b) r3 FROM lp_window_prune")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .withBatchPlan("""
                        -----------------------------------------------------
                        | Id | Operation        | Table           | Workers |
                        -----------------------------------------------------
                        |  0 | Projection       |                 |       1 |
                        |  1 | └─Cached Window  |                 |       1 |
                        |  2 |   └─Projection   |                 |       1 |
                        |  3 |     └─Table Scan | lp_window_prune |       1 |
                        -----------------------------------------------------
                        
                          0 - columns: [a, b, r1, r1 AS r2, r3]
                          1 - functions: [row_number() AS r1]
                              order by: [a]
                              frame: range between unbounded preceding and current row
                              functions: [row_number() AS r3]
                              order by: [b]
                              frame: range between unbounded preceding and current row
                          2 - columns: [rnd_int() AS a, rnd_int() AS b]
                        """)
                .assertsPlan("""
                        SelectedRecord
                            CachedWindow
                              orderedFunctions: [[a] => [row_number()],[b] => [row_number()]]
                                VirtualRecord
                                  functions: [memoize(rnd_int()),memoize(rnd_int())]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_window_prune
                        """);
    }

    @Test
    public void testWindowOrderingAliasesWithReusedCompiler() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int i = 0; i < 3; i++) {
                    final boolean isSameOrder = i != 1;
                    final String sql = "SELECT sum(v) OVER (ORDER BY a) s1, sum(v) OVER (ORDER BY b) s2 " +
                            "FROM (SELECT id + 1 a, " + (isSameOrder ? "id + 1" : "-id") + " b, v FROM lp_window_prune)";
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(isSameOrder ? 1 : 0, compiler.getWindowCallComparisonCount());
                        assertWindowLayouts(compiler.getPlanForTesting());
                        assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().expectSize().returns(isSameOrder ? """
                                s1\ts2
                                60.0\t60.0
                                10.0\t10.0
                                30.0\t30.0
                                100.0\t100.0
                                """ : """
                                s1\ts2
                                60.0\t70.0
                                10.0\t100.0
                                30.0\t90.0
                                100.0\t40.0
                                """);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowUnderAggregateWithEveryCallUnreadIsRemoved() throws Exception {
        assertQuery("SELECT grp, c FROM (SELECT grp, max((row_number() OVER (ORDER BY v) * 10)::DECIMAL(1,0)) m, count() c FROM lp_window_prune) ORDER BY grp")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .expectSize()
                .withPlan("""
                        Encode sort light
                          keys: [grp]
                            GroupBy vectorized: true workers: 1
                              keys: [grp]
                              values: [count(*)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        ---------------------------------------------------
                        | Id | Operation      | Table           | Workers |
                        ---------------------------------------------------
                        |  0 | Sort           |                 |       1 |
                        |  1 | └─Group By     |                 |       1 |
                        |  2 |   └─Table Scan | lp_window_prune |       1 |
                        ---------------------------------------------------
                        
                          0 - keys: [grp]
                          1 - keys: [grp]
                              values: [count() AS c]
                        """)
                .returns("""
                        grp\tc
                        a\t2
                        b\t2
                        """);
    }

    @Test
    public void testWindowUnderFilterWithEveryCallUnreadIsRemoved() throws Exception {
        assertQuery("SELECT id FROM (SELECT id, sum(unused::DECIMAL(1,0)) OVER () s FROM lp_window_prune) WHERE id > 2")
                .ddl(CREATE_TABLE, INSERT_ROWS)
                .withPlan("""
                        Async JIT Filter workers: 1
                          filter: 2<id
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_window_prune
                        """)
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation  | Table           | Workers |
                        -----------------------------------------------
                        |* 0 | Table Scan | lp_window_prune |       1 |
                        -----------------------------------------------
                        
                          0 - filter: id > 2
                        """)
                .returns("""
                        id
                        3
                        4
                        """);
    }

    @Test
    public void testWideDistinctWindowCallsCompute() throws Exception {
        final StringSink expected = new StringSink();
        for (int i = 0; i < 1_024; i++) {
            expected.put(i > 0 ? "\tw" : "w").put(i);
        }
        expected.put('\n');
        for (int i = 0; i < 1_024; i++) {
            expected.put(i > 0 ? "\tnull" : "null");
        }
        expected.put('\n');
        assertQuery(wideDistinctWindowCalls(1_024))
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testWideWindowCallsMergeInLinearComparisons() throws Exception {
        assertMemoryLeak(() -> {
            final int windowCount = 1_024;
            final StringSink ddl = new StringSink();
            ddl.put("CREATE TABLE lp_window_wide (");
            for (int i = 0; i < windowCount; i++) {
                ddl.put(i > 0 ? ", c" : "c").put(i).put(" LONG");
            }
            ddl.put(')');
            execute(ddl);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compile(compiler, wideIdenticalWindowCalls(windowCount));
                final long identicalComparisons = compiler.getWindowCallComparisonCount();
                compile(compiler, wideDistinctWindowCalls(windowCount));
                final long distinctComparisons = compiler.getWindowCallComparisonCount();
                final StringSink orderedSql = new StringSink();
                final StringSink computedAliases = new StringSink();
                final StringSink volatileAliases = new StringSink();
                orderedSql.put("SELECT ");
                computedAliases.put("(SELECT ");
                volatileAliases.put("(SELECT ");
                for (int i = 0; i < windowCount; i++) {
                    orderedSql.put(i > 0 ? ", row_number() OVER (ORDER BY c" : "row_number() OVER (ORDER BY c").put(i).put(") w").put(i);
                    computedAliases.put(i > 0 ? ", c" : "c").put(i).put(" + 1 c").put(i);
                    volatileAliases.put(i > 0 ? ", rnd_int() c" : "rnd_int() c").put(i);
                }
                orderedSql.put(" FROM ");
                computedAliases.put(" FROM lp_window_wide)");
                volatileAliases.put(" FROM lp_window_wide)");
                final StringSink sql = new StringSink();
                sql.put(orderedSql).put("lp_window_wide");
                compile(compiler, sql);
                final long orderedComparisons = compiler.getWindowCallComparisonCount();
                sql.clear();
                sql.put(orderedSql).put(computedAliases);
                compile(compiler, sql);
                final long computedComparisons = compiler.getWindowCallComparisonCount();
                sql.clear();
                sql.put(orderedSql).put(volatileAliases);
                compile(compiler, sql);
                final long volatileComparisons = compiler.getWindowCallComparisonCount();
                Assert.assertTrue("window call comparisons grow superlinearly [windows=" + windowCount + ", identical=" + identicalComparisons
                                + ", distinct=" + distinctComparisons + ", ordered=" + orderedComparisons + ", computed=" + computedComparisons
                                + ", volatile=" + volatileComparisons + ']',
                        identicalComparisons < 2L * windowCount && distinctComparisons < 2L * windowCount
                                && orderedComparisons < 2L * windowCount && computedComparisons < 2L * windowCount && volatileComparisons < 2L * windowCount);
            }
        });
    }

    @Test
    public void testWideIdenticalWindowCallsMergeInLinearPlanColumns() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int planColumns = assertWideIdenticalWindowCalls(compiler, 1_024);
                final int widerPlanColumns = assertWideIdenticalWindowCalls(compiler, 2_048);
                Assert.assertTrue("plan columns grow superlinearly with the window count [1024=" + planColumns + ", 2048=" + widerPlanColumns + ']',
                        widerPlanColumns <= 2 * planColumns);
            }
        });
    }

    @Test
    public void testWideDuplicatedInputColumns() throws Exception {
        final StringSink sql = new StringSink();
        final StringSink expected = new StringSink();
        sql.put("SELECT ");
        for (int i = 0; i < 1_024; i++) {
            sql.put("x a").put(i).put(", ");
            expected.put('a').put(i).put('\t');
        }
        sql.put("lag(x) OVER () w FROM long_sequence(1)");
        expected.put("w\n");
        for (int i = 0; i < 1_024; i++) {
            expected.put("1\t");
        }
        expected.put("null\n");
        assertQuery(sql)
                .noRandomAccess()
                .expectSize()
                .withPlan("""
                        Window
                          functions: [lag(x, 1, NULL) over ()]
                            long_sequence count: 1
                        """)
                .withBatchPlan("""
                        ----------------------------------------------------
                        | Id | Operation         | Table         | Workers |
                        ----------------------------------------------------
                        |  0 | Projection        |               |       1 |
                        |  1 | └─Window          |               |       1 |
                        |  2 |   └─Function Scan | long_sequence |       1 |
                        ----------------------------------------------------
                        
                          0 - columns: [x AS a0, x AS a1, x AS a2, x AS a3, x AS a4, x AS a5, x AS a6, x AS a7, x AS a8, x AS a9, x AS a10, x AS a11, x AS a12, x AS a13, x AS a14, x AS a15, x AS a16, x AS a17, x AS a18, x AS a19, x AS a20, x AS a21, x AS a22, x AS a23, x AS a24, x AS a25, x AS a26, x AS a27, x AS a28, x AS a29, x AS a30, x AS a31, x AS a32, x AS a33, x AS a34, x AS a35, x AS a36, x AS a37, x AS a38, x AS a39, x AS a40, x AS a41, x AS a42, x AS a43, x AS a44, x AS a45, x AS a46, x AS a47, x AS a48, x AS a49, x AS a50, x AS a51, x AS a52, x AS a53, x AS a54, x AS a55, x AS a56, x AS a57, x AS a58, x AS a59, x AS a60, x AS a61, x AS a62, x AS a63, x AS a64, x AS a65, x AS a66, x AS a67, x AS a68, x AS a69, x AS a70, x AS a71, x AS a72, x AS a73, x AS a74, x AS a75, x AS a76, x AS a77, x AS a78, x AS a79, x AS a80, x AS a81, x AS a82, x AS a83, x AS a84, x AS a85, x AS a86, x AS a87, x AS a88, x AS a89, x AS a90, x AS a91, x AS a92, x AS a93, x AS a94, x AS a95, x AS a96, x AS a97, x AS a98, x AS a99, x AS a100, x AS a101, x AS a102, x AS a103, x AS a104, x AS a105, x AS a106, x AS a107, x AS a108, x AS a109, x AS a110, x AS a111, x AS a112, x AS a113, x AS a114, x AS a115, x AS a116, x AS a117, x AS a118, x AS a119, x AS a120, x AS a121, x AS a122, x AS a123, x AS a124, x AS a125, x AS a126, x AS a127, x AS a128, x AS a129, x AS a130, x AS a131, x AS a132, x AS a133, x AS a134, x AS a135, x AS a136, x AS a137, x AS a138, x AS a139, x AS a140, x AS a141, x AS a142, x AS a143, x AS a144, x AS a145, x AS a146, x AS a147, x AS a148, x AS a149, x AS a150, x AS a151, x AS a152, x AS a153, x AS a154, x AS a155, x AS a156, x AS a157, x AS a158, x AS a159, x AS a160, x AS a161, x AS a162, x AS a163, x AS a164, x AS a165, x AS a166, x AS a167, x AS a168, x AS a169, x AS a170, x AS a171, x AS a172, x AS a173, x AS a174, x AS a175, x AS a176, x AS a177, x AS a178, x AS a179, x AS a180, x AS a181, x AS a182, x AS a183, x AS a184, x AS a185, x AS a186, x AS a187, x AS a188, x AS a189, x AS a190, x AS a191, x AS a192, x AS a193, x AS a194, x AS a195, x AS a196, x AS a197, x AS a198, x AS a199, x AS a200, x AS a201, x AS a202, x AS a203, x AS a204, x AS a205, x AS a206, x AS a207, x AS a208, x AS a209, x AS a210, x AS a211, x AS a212, x AS a213, x AS a214, x AS a215, x AS a216, x AS a217, x AS a218, x AS a219, x AS a220, x AS a221, x AS a222, x AS a223, x AS a224, x AS a225, x AS a226, x AS a227, x AS a228, x AS a229, x AS a230, x AS a231, x AS a232, x AS a233, x AS a234, x AS a235, x AS a236, x AS a237, x AS a238, x AS a239, x AS a240, x AS a241, x AS a242, x AS a243, x AS a244, x AS a245, x AS a246, x AS a247, x AS a248, x AS a249, x AS a250, x AS a251, x AS a252, x AS a253, x AS a254, x AS a255, x AS a256, x AS a257, x AS a258, x AS a259, x AS a260, x AS a261, x AS a262, x AS a263, x AS a264, x AS a265, x AS a266, x AS a267, x AS a268, x AS a269, x AS a270, x AS a271, x AS a272, x AS a273, x AS a274, x AS a275, x AS a276, x AS a277, x AS a278, x AS a279, x AS a280, x AS a281, x AS a282, x AS a283, x AS a284, x AS a285, x AS a286, x AS a287, x AS a288, x AS a289, x AS a290, x AS a291, x AS a292, x AS a293, x AS a294, x AS a295, x AS a296, x AS a297, x AS a298, x AS a299, x AS a300, x AS a301, x AS a302, x AS a303, x AS a304, x AS a305, x AS a306, x AS a307, x AS a308, x AS a309, x AS a310, x AS a311, x AS a312, x AS a313, x AS a314, x AS a315, x AS a316, x AS a317, x AS a318, x AS a319, x AS a320, x AS a321, x AS a322, x AS a323, x AS a324, x AS a325, x AS a326, x AS a327, x AS a328, x AS a329, x AS a330, x AS a331, x AS a332, x AS a333, x AS a334, x AS a335, x AS a336, x AS a337, x AS a338, x AS a339, x AS a340, x AS a341, x AS a342, x AS a343, x AS a344, x AS a345, x AS a346, x AS a347, x AS a348, x AS a349, x AS a350, x AS a351, x AS a352, x AS a353, x AS a354, x AS a355, x AS a356, x AS a357, x AS a358, x AS a359, x AS a360, x AS a361, x AS a362, x AS a363, x AS a364, x AS a365, x AS a366, x AS a367, x AS a368, x AS a369, x AS a370, x AS a371, x AS a372, x AS a373, x AS a374, x AS a375, x AS a376, x AS a377, x AS a378, x AS a379, x AS a380, x AS a381, x AS a382, x AS a383, x AS a384, x AS a385, x AS a386, x AS a387, x AS a388, x AS a389, x AS a390, x AS a391, x AS a392, x AS a393, x AS a394, x AS a395, x AS a396, x AS a397, x AS a398, x AS a399, x AS a400, x AS a401, x AS a402, x AS a403, x AS a404, x AS a405, x AS a406, x AS a407, x AS a408, x AS a409, x AS a410, x AS a411, x AS a412, x AS a413, x AS a414, x AS a415, x AS a416, x AS a417, x AS a418, x AS a419, x AS a420, x AS a421, x AS a422, x AS a423, x AS a424, x AS a425, x AS a426, x AS a427, x AS a428, x AS a429, x AS a430, x AS a431, x AS a432, x AS a433, x AS a434, x AS a435, x AS a436, x AS a437, x AS a438, x AS a439, x AS a440, x AS a441, x AS a442, x AS a443, x AS a444, x AS a445, x AS a446, x AS a447, x AS a448, x AS a449, x AS a450, x AS a451, x AS a452, x AS a453, x AS a454, x AS a455, x AS a456, x AS a457, x AS a458, x AS a459, x AS a460, x AS a461, x AS a462, x AS a463, x AS a464, x AS a465, x AS a466, x AS a467, x AS a468, x AS a469, x AS a470, x AS a471, x AS a472, x AS a473, x AS a474, x AS a475, x AS a476, x AS a477, x AS a478, x AS a479, x AS a480, x AS a481, x AS a482, x AS a483, x AS a484, x AS a485, x AS a486, x AS a487, x AS a488, x AS a489, x AS a490, x AS a491, x AS a492, x AS a493, x AS a494, x AS a495, x AS a496, x AS a497, x AS a498, x AS a499, x AS a500, x AS a501, x AS a502, x AS a503, x AS a504, x AS a505, x AS a506, x AS a507, x AS a508, x AS a509, x AS a510, x AS a511, x AS a512, x AS a513, x AS a514, x AS a515, x AS a516, x AS a517, x AS a518, x AS a519, x AS a520, x AS a521, x AS a522, x AS a523, x AS a524, x AS a525, x AS a526, x AS a527, x AS a528, x AS a529, x AS a530, x AS a531, x AS a532, x AS a533, x AS a534, x AS a535, x AS a536, x AS a537, x AS a538, x AS a539, x AS a540, x AS a541, x AS a542, x AS a543, x AS a544, x AS a545, x AS a546, x AS a547, x AS a548, x AS a549, x AS a550, x AS a551, x AS a552, x AS a553, x AS a554, x AS a555, x AS a556, x AS a557, x AS a558, x AS a559, x AS a560, x AS a561, x AS a562, x AS a563, x AS a564, x AS a565, x AS a566, x AS a567, x AS a568, x AS a569, x AS a570, x AS a571, x AS a572, x AS a573, x AS a574, x AS a575, x AS a576, x AS a577, x AS a578, x AS a579, x AS a580, x AS a581, x AS a582, x AS a583, x AS a584, x AS a585, x AS a586, x AS a587, x AS a588, x AS a589, x AS a590, x AS a591, x AS a592, x AS a593, x AS a594, x AS a595, x AS a596, x AS a597, x AS a598, x AS a599, x AS a600, x AS a601, x AS a602, x AS a603, x AS a604, x AS a605, x AS a606, x AS a607, x AS a608, x AS a609, x AS a610, x AS a611, x AS a612, x AS a613, x AS a614, x AS a615, x AS a616, x AS a617, x AS a618, x AS a619, x AS a620, x AS a621, x AS a622, x AS a623, x AS a624, x AS a625, x AS a626, x AS a627, x AS a628, x AS a629, x AS a630, x AS a631, x AS a632, x AS a633, x AS a634, x AS a635, x AS a636, x AS a637, x AS a638, x AS a639, x AS a640, x AS a641, x AS a642, x AS a643, x AS a644, x AS a645, x AS a646, x AS a647, x AS a648, x AS a649, x AS a650, x AS a651, x AS a652, x AS a653, x AS a654, x AS a655, x AS a656, x AS a657, x AS a658, x AS a659, x AS a660, x AS a661, x AS a662, x AS a663, x AS a664, x AS a665, x AS a666, x AS a667, x AS a668, x AS a669, x AS a670, x AS a671, x AS a672, x AS a673, x AS a674, x AS a675, x AS a676, x AS a677, x AS a678, x AS a679, x AS a680, x AS a681, x AS a682, x AS a683, x AS a684, x AS a685, x AS a686, x AS a687, x AS a688, x AS a689, x AS a690, x AS a691, x AS a692, x AS a693, x AS a694, x AS a695, x AS a696, x AS a697, x AS a698, x AS a699, x AS a700, x AS a701, x AS a702, x AS a703, x AS a704, x AS a705, x AS a706, x AS a707, x AS a708, x AS a709, x AS a710, x AS a711, x AS a712, x AS a713, x AS a714, x AS a715, x AS a716, x AS a717, x AS a718, x AS a719, x AS a720, x AS a721, x AS a722, x AS a723, x AS a724, x AS a725, x AS a726, x AS a727, x AS a728, x AS a729, x AS a730, x AS a731, x AS a732, x AS a733, x AS a734, x AS a735, x AS a736, x AS a737, x AS a738, x AS a739, x AS a740, x AS a741, x AS a742, x AS a743, x AS a744, x AS a745, x AS a746, x AS a747, x AS a748, x AS a749, x AS a750, x AS a751, x AS a752, x AS a753, x AS a754, x AS a755, x AS a756, x AS a757, x AS a758, x AS a759, x AS a760, x AS a761, x AS a762, x AS a763, x AS a764, x AS a765, x AS a766, x AS a767, x AS a768, x AS a769, x AS a770, x AS a771, x AS a772, x AS a773, x AS a774, x AS a775, x AS a776, x AS a777, x AS a778, x AS a779, x AS a780, x AS a781, x AS a782, x AS a783, x AS a784, x AS a785, x AS a786, x AS a787, x AS a788, x AS a789, x AS a790, x AS a791, x AS a792, x AS a793, x AS a794, x AS a795, x AS a796, x AS a797, x AS a798, x AS a799, x AS a800, x AS a801, x AS a802, x AS a803, x AS a804, x AS a805, x AS a806, x AS a807, x AS a808, x AS a809, x AS a810, x AS a811, x AS a812, x AS a813, x AS a814, x AS a815, x AS a816, x AS a817, x AS a818, x AS a819, x AS a820, x AS a821, x AS a822, x AS a823, x AS a824, x AS a825, x AS a826, x AS a827, x AS a828, x AS a829, x AS a830, x AS a831, x AS a832, x AS a833, x AS a834, x AS a835, x AS a836, x AS a837, x AS a838, x AS a839, x AS a840, x AS a841, x AS a842, x AS a843, x AS a844, x AS a845, x AS a846, x AS a847, x AS a848, x AS a849, x AS a850, x AS a851, x AS a852, x AS a853, x AS a854, x AS a855, x AS a856, x AS a857, x AS a858, x AS a859, x AS a860, x AS a861, x AS a862, x AS a863, x AS a864, x AS a865, x AS a866, x AS a867, x AS a868, x AS a869, x AS a870, x AS a871, x AS a872, x AS a873, x AS a874, x AS a875, x AS a876, x AS a877, x AS a878, x AS a879, x AS a880, x AS a881, x AS a882, x AS a883, x AS a884, x AS a885, x AS a886, x AS a887, x AS a888, x AS a889, x AS a890, x AS a891, x AS a892, x AS a893, x AS a894, x AS a895, x AS a896, x AS a897, x AS a898, x AS a899, x AS a900, x AS a901, x AS a902, x AS a903, x AS a904, x AS a905, x AS a906, x AS a907, x AS a908, x AS a909, x AS a910, x AS a911, x AS a912, x AS a913, x AS a914, x AS a915, x AS a916, x AS a917, x AS a918, x AS a919, x AS a920, x AS a921, x AS a922, x AS a923, x AS a924, x AS a925, x AS a926, x AS a927, x AS a928, x AS a929, x AS a930, x AS a931, x AS a932, x AS a933, x AS a934, x AS a935, x AS a936, x AS a937, x AS a938, x AS a939, x AS a940, x AS a941, x AS a942, x AS a943, x AS a944, x AS a945, x AS a946, x AS a947, x AS a948, x AS a949, x AS a950, x AS a951, x AS a952, x AS a953, x AS a954, x AS a955, x AS a956, x AS a957, x AS a958, x AS a959, x AS a960, x AS a961, x AS a962, x AS a963, x AS a964, x AS a965, x AS a966, x AS a967, x AS a968, x AS a969, x AS a970, x AS a971, x AS a972, x AS a973, x AS a974, x AS a975, x AS a976, x AS a977, x AS a978, x AS a979, x AS a980, x AS a981, x AS a982, x AS a983, x AS a984, x AS a985, x AS a986, x AS a987, x AS a988, x AS a989, x AS a990, x AS a991, x AS a992, x AS a993, x AS a994, x AS a995, x AS a996, x AS a997, x AS a998, x AS a999, x AS a1000, x AS a1001, x AS a1002, x AS a1003, x AS a1004, x AS a1005, x AS a1006, x AS a1007, x AS a1008, x AS a1009, x AS a1010, x AS a1011, x AS a1012, x AS a1013, x AS a1014, x AS a1015, x AS a1016, x AS a1017, x AS a1018, x AS a1019, x AS a1020, x AS a1021, x AS a1022, x AS a1023, w]
                          1 - functions: [lag(x) AS w]
                              frame: range between unbounded preceding and current row
                          2 - count: 1
                        """)
                .returns(expected);
    }

    @Test
    public void testWideReorderedWindowOutputs() throws Exception {
        final StringSink sql = new StringSink();
        final StringSink expected = new StringSink();
        sql.put("SELECT ");
        for (int i = 1_023; i >= 0; i--) {
            sql.put(i < 1_023 ? ", w" : "w").put(i);
            expected.put(i < 1_023 ? "\tw" : "w").put(i);
        }
        sql.put(" FROM (").put(wideDistinctWindowCalls(1_024)).put(')');
        expected.put('\n');
        for (int i = 0; i < 1_024; i++) {
            expected.put(i > 0 ? "\tnull" : "null");
        }
        expected.put('\n');
        assertQuery(sql)
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("""
                        Window
                          functions: [lag(x, 1024, NULL) over (),lag(x, 1023, NULL) over (),""")
                .withBatchPlanContaining(
                        "└─Window ",
                        "functions: [lag(x, 1) AS w0, lag(x, 2) AS w1,"
                )
                .returns(expected);
    }

    @Test
    public void testWideUnreadWindowCalls() throws Exception {
        final StringSink sql = new StringSink();
        final StringSink expected = new StringSink();
        sql.put("SELECT ");
        for (int i = 512; i < 1_024; i++) {
            sql.put(i > 512 ? ", w" : "w").put(i);
            expected.put(i > 512 ? "\tw" : "w").put(i);
        }
        sql.put(" FROM (").put(wideDistinctWindowCalls(1_024)).put(')');
        expected.put('\n');
        for (int i = 512; i < 1_024; i++) {
            expected.put(i > 512 ? "\tnull" : "null");
        }
        expected.put('\n');
        assertQuery(sql)
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("""
                        Window
                          functions: [lag(x, 513, NULL) over (),lag(x, 514, NULL) over (),""")
                .withBatchPlanContaining(
                        "└─Window ",
                        "functions: [lag(x, 513) AS w512, lag(x, 514) AS w513,"
                )
                .withBatchPlanNotContaining("lag(x, 1) AS w0")
                .returns(expected);
    }

    private static void assertWindowLayouts(LogicalPlan plan) {
        if (plan instanceof WindowPlan) {
            final WindowPlan window = (WindowPlan) plan;
            final OutputSchema input = window.getChild().getOutput();
            final OutputSchema output = window.getOutput();
            Assert.assertEquals(input.getColumnCount() + window.getFunctions().size(), output.getColumnCount());
            for (int i = 0, n = input.getColumnCount(); i < n; i++) {
                Assert.assertEquals(input.getColumnId(i), output.getColumnId(i));
            }
            for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
                Assert.assertEquals(window.getFunctionColumnIds().getQuick(i), output.getColumnId(input.getColumnCount() + i));
            }
            Assert.assertEquals(-1, input.getColumnIndexQuiet("unused"));
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            assertWindowLayouts(plan.inputAt(i));
        }
    }

    private static void compile(SqlCompilerImpl compiler, CharSequence sql) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.assertNotNull(factory);
        }
    }

    private static StringSink wideDistinctWindowCalls(int windowCount) {
        final StringSink sql = new StringSink();
        sql.put("SELECT ");
        for (int i = 0; i < windowCount; i++) {
            sql.put(i > 0 ? ", lag(x, " : "lag(x, ").put(i + 1).put(") OVER () w").put(i);
        }
        sql.put(" FROM long_sequence(1)");
        return sql;
    }

    private static StringSink wideIdenticalWindowCalls(int windowCount) {
        final StringSink sql = new StringSink();
        sql.put("SELECT ");
        for (int i = 0; i < windowCount; i++) {
            sql.put(i > 0 ? ", sum(x) OVER () w" : "sum(x) OVER () w").put(i);
        }
        sql.put(" FROM long_sequence(1)");
        return sql;
    }

    private void assertQueryBothPaths(String sql, String expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
            }
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertWindowLayouts(compiler.getPlanForTesting());
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
            }
        }
    }

    private int assertWideIdenticalWindowCalls(SqlCompilerImpl compiler, int windowCount) throws Exception {
        final StringSink expected = new StringSink();
        for (int i = 0; i < windowCount; i++) {
            expected.put(i > 0 ? "\tw" : "w").put(i);
        }
        expected.put('\n');
        for (int i = 0; i < windowCount; i++) {
            expected.put(i > 0 ? "\t1.0" : "1.0");
        }
        expected.put('\n');
        final StringSink sql = wideIdenticalWindowCalls(windowCount);
        assertQuery(sql)
                .noLeakCheck()
                .expectSize()
                .withPlan("""
                        SelectedRecord
                            CachedWindowLight
                              unorderedFunctions: [sum(x) over ()]
                                long_sequence count: 1
                        """)
                .withBatchPlanContaining(
                        "└─Cached Window",
                        "functions: [sum(x) AS w0]\n"
                )
                .returns(expected);
        compile(compiler, sql);
        return compiler.getPlanColumnPoolCapacity();
    }

    private void createRows() throws Exception {
        execute(CREATE_TABLE);
        execute(INSERT_ROWS);
    }
}
