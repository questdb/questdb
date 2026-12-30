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

import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import org.junit.Assert;
import org.junit.Test;

public class ProjectionFilterRewriteTest extends AbstractCairoTest {
    @Test
    public void testAdjacentColumnProjectsCollapseWithReorderedRepeatedOutputs() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertCollapsed("""
                    SELECT second AS value,first AS duplicate
                    FROM (SELECT a AS first,a AS second FROM (SELECT id AS a FROM lp_pushdown))
                    """, "value\tduplicate\n3\t3\n1\t1\n2\t2\n4\t4\n", 1);
        });
    }

    @Test
    public void testAdjacentFiltersCombineAfterColumnRemapping() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("SELECT value FROM (SELECT id AS value FROM lp_pushdown WHERE id IN(1,2,3)) WHERE value>1 ORDER BY value",
                    "value\n2\n3\n", ScanPlan.class);
            assertOptimised("SELECT id FROM (SELECT id FROM (SELECT id FROM lp_pushdown WHERE id IN(1,2,3)) WHERE id<3) WHERE id>1",
                    "id\n2\n", ScanPlan.class);
            assertOptimised("SELECT id FROM (SELECT id FROM lp_pushdown WHERE false) WHERE id IN(1,2,3)",
                    "id\n", ScanPlan.class);
        });
    }

    @Test
    public void testAdjacentProjectionCollapseKeepsTimestampMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_projection_ts (id INT,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO lp_projection_ts VALUES (1,'2020-01-01T00:00:00.000000Z'),(2,'2020-01-01T00:00:01.000000Z')");
            final String expected = "b\n2020-01-01T00:00:00.000000Z\n2020-01-01T00:00:01.000000Z\n";
            assertCollapsed("SELECT b FROM (SELECT ts AS a,ts AS b FROM lp_projection_ts)", expected, 1);
            assertCollapsed("SELECT b FROM (SELECT ts AS b FROM lp_projection_ts ORDER BY lp_projection_ts.ts)", expected, 1);
        });
    }

    @Test
    public void testBindInListCrossesComputedProjection() throws Exception {
        assertMemoryLeak(() -> {
            createBindRows();
            bindVariableService.clear();
            bindVariableService.setStr("b1", "c");
            bindVariableService.setStr("b2", "C");
            final String indexedRows = """
                    sym\tx
                    a\t2
                    b\t3
                    c\t4
                    """;
            // On the indexed symbol alone the IN turns into an index lookup; the OR keeps it a filter.
            assertFilterReachesScan("SELECT sym, x FROM (SELECT sym, k, lk + 1 x FROM lp_in_bind) WHERE sym IN ('a', :b1) OR k > 1")
                    .returns(indexedRows);
            assertFilterReachesScan("SELECT sym, x FROM (SELECT sym, k, lk + 1 x FROM lp_in_bind) WHERE sym IN ('a', :b1::SYMBOL) OR k > 1")
                    .returns(indexedRows);
            assertFilterReachesScan("SELECT sym, x FROM (SELECT sym, k, lk + 1 x FROM lp_in_bind) WHERE sym IN ('a', lower(:b2::SYMBOL)) OR k > 1")
                    .returns(indexedRows);
            assertFilterReachesScan("SELECT * FROM (SELECT sym, k, lk + 1 x FROM lp_in_bind) WHERE sym IN ('a', :b1) OR k > 1")
                    .returns("""
                            sym\tk\tx
                            a\t0\t2
                            b\t2\t3
                            c\t0\t4
                            """);
            assertFilterReachesScan("""
                    WITH q AS (SELECT sym, k, lk IS NULL n FROM lp_in_bind)
                    SELECT count() FROM q WHERE sym IN ('a', :b1) OR k > 1
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n3\n");
            final String plainRows = """
                    plain\tx
                    a\t2
                    c\t4
                    """;
            assertFilterReachesScan("SELECT plain, x FROM (SELECT plain, lk + 1 x FROM lp_in_bind) WHERE plain IN ('a', :b1)")
                    .returns(plainRows);
            assertFilterReachesScan("SELECT plain, x FROM (SELECT plain, lk + 1 x FROM lp_in_bind) WHERE plain IN ('a', :b1::VARCHAR)")
                    .returns(plainRows);
            assertFilterReachesScan("SELECT plain, x FROM (SELECT plain, lk + 1 x FROM lp_in_bind) WHERE plain NOT IN ('a', :b1)")
                    .returns("""
                            plain\tx
                            b\t3
                            \t5
                            d\tnull
                            """);
        });
    }

    @Test
    public void testBindInListCrossesComputedProjectionOnEveryExecution() throws Exception {
        assertMemoryLeak(() -> {
            createBindRows();
            bindVariableService.clear();
            bindVariableService.setStr("b1", "c");
            try (RecordCursorFactory factory = select(
                    "SELECT sym, x FROM (SELECT sym, k, lk + 1 x FROM lp_in_bind) WHERE sym IN ('a', :b1) OR k > 1"
            )) {
                final String first = """
                        sym\tx
                        a\t2
                        b\t3
                        c\t4
                        """;
                assertFactory(factory).withContext(sqlExecutionContext).returns(first);
                bindVariableService.setStr("b1", "d");
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        sym\tx
                        a\t2
                        b\t3
                        d\tnull
                        """);
                bindVariableService.setStr("b1", null);
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        sym\tx
                        a\t2
                        b\t3
                        \t5
                        """);
                bindVariableService.setStr("b1", "");
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        sym\tx
                        a\t2
                        b\t3
                        """);
                bindVariableService.setStr("b1", "c");
                assertFactory(factory).withContext(sqlExecutionContext).returns(first);
            }
        });
    }

    @Test
    public void testColumnConjunctsCrossTimestampCastProjection() throws Exception {
        assertMemoryLeak(() -> {
            createCastRows();
            final String sql = "SELECT id FROM (SELECT id,ts::timestamp AS renamed FROM lp_cast_ts) WHERE renamed>'2020-01-01T12:00:00.000000Z' AND id>2";
            assertQuery(sql)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: 2020-01-01T12:00:00.000000Z<renamed
                                    VirtualRecord
                                      functions: [id,ts]
                                        Async JIT Filter workers: 1
                                          filter: 2<id
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cast_ts
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Projection      |            |       1 |
                            |* 1 | └─Interval Scan | lp_cast_ts |       1 |
                            -----------------------------------------------
                            
                              0 - columns: [id]
                              1 - intervals: ts in [2020-01-01T12:00:00.000001Z, +inf)
                                  filter: id > 2
                            """)
                    .returns("id\n3\n");
            assertSqlCursors("SELECT id FROM lp_cast_ts WHERE ts>'2020-01-01T12:00:00.000000Z' AND id>2", sql);
            final String sorted = "SELECT id,renamed FROM (SELECT id,ts::timestamp AS renamed FROM lp_cast_ts ORDER BY id DESC)"
                    + " WHERE renamed>'2020-01-01T12:00:00.000000Z' AND id<3";
            assertQuery(sorted)
                    .withPlan("""
                            Filter filter: 2020-01-01T12:00:00.000000Z<renamed
                                VirtualRecord
                                  functions: [id,ts]
                                    Encode sort light
                                      keys: [id desc]
                                        Async JIT Filter workers: 1
                                          filter: id<3
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cast_ts
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation         | Table      | Workers |
                            -------------------------------------------------
                            |  0 | Projection        |            |       1 |
                            |  1 | └─Sort            |            |       1 |
                            |* 2 |   └─Interval Scan | lp_cast_ts |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [id, ts AS renamed]
                              1 - keys: [id desc]
                              2 - intervals: ts in [2020-01-01T12:00:00.000001Z, +inf)
                                  filter: id < 3
                            """)
                    .returns("id\trenamed\n2\t2020-01-02T00:00:00.000000Z\n");
            assertSqlCursors("SELECT id,ts renamed FROM lp_cast_ts WHERE ts>'2020-01-01T12:00:00.000000Z' AND id<3 ORDER BY id DESC", sorted);
            final String unstable = "SELECT id FROM (SELECT id,ts::timestamp AS renamed FROM lp_cast_ts)"
                    + " WHERE renamed>'2020-01-01T12:00:00.000000Z' AND id>2 AND rnd_int(1,2,0)>0";
            assertQuery(unstable)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: (2020-01-01T12:00:00.000000Z<renamed and 2<id and 0<rnd_int(1,2,0))
                                    VirtualRecord
                                      functions: [id,ts]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_cast_ts
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation           | Table      | Workers |
                            ---------------------------------------------------
                            |  0 | Projection          |            |       1 |
                            |* 1 | └─Filter            |            |       1 |
                            |  2 |   └─Projection      |            |       1 |
                            |* 3 |     └─Interval Scan | lp_cast_ts |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [id]
                              1 - filter: rnd_int(1, 2, 0) > 0
                              2 - columns: [id]
                              3 - intervals: ts in [2020-01-01T12:00:00.000001Z, +inf)
                                  filter: id > 2
                            
                            Note
                              - operation 1 computes each value when an operation above it first reads it
                            """)
                    .returns("id\n3\n");
        });
    }

    @Test
    public void testComputedProjectionPushesColumnFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("""
                    SELECT value FROM (SELECT id+1 AS value,id AS raw FROM lp_pushdown) q
                    WHERE q.raw>1 ORDER BY value
                    """, "value\n3\n4\n5\n", ScanPlan.class);
            // BATCH substitutes id + 1 into the filter and pushes it down to ScanPlan
            assertOptimised("""
                    SELECT value FROM (SELECT id+1 AS value,id AS raw FROM lp_pushdown) q
                    WHERE q.value>2 ORDER BY value
                    """, "value\n3\n4\n5\n", isBatchEngine() ? ScanPlan.class : ProjectPlan.class);
        });
    }

    @Test
    public void testFilterCrossesAliasedColumnProjection() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("""
                    SELECT value FROM (SELECT id AS value,unused AS extra FROM lp_pushdown) q
                    WHERE q.value>1 ORDER BY value
                    """, "value\n2\n3\n4\n", ScanPlan.class);
        });
    }

    @Test
    public void testFilterCrossesConsecutiveProjectsAndSort() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("""
                    SELECT b FROM
                    (SELECT a AS b FROM (SELECT id AS a FROM lp_pushdown ORDER BY id DESC) q) q
                    WHERE q.b>1
                    """, "b\n4\n3\n2\n", ScanPlan.class);
        });
    }

    @Test
    public void testInnerLimitKeepsItsOriginalRowSelection() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("""
                    SELECT id FROM (SELECT id FROM lp_pushdown ORDER BY id LIMIT 2) q
                    WHERE q.id>1
                    """, "id\n2\n", LimitPlan.class);
        });
    }

    @Test
    public void testOrderIndependentConjunctsCrossSortUnderUnstableFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT id FROM (SELECT id FROM lp_pushdown ORDER BY id) WHERE id>1 AND rnd_int(1,2,0)>0";
            assertQuery(sql)
                    .withPlan("""
                            Filter filter: 0<rnd_int(1,2,0)
                                Encode sort light
                                  keys: [id]
                                    Async JIT Filter workers: 1
                                      filter: 1<id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_pushdown
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation        | Table       | Workers |
                            -------------------------------------------------
                            |  0 | Projection       |             |       1 |
                            |* 1 | └─Filter         |             |       1 |
                            |  2 |   └─Sort         |             |       1 |
                            |* 3 |     └─Table Scan | lp_pushdown |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [id]
                              1 - filter: rnd_int(1, 2, 0) > 0
                              2 - keys: [id]
                              3 - filter: id > 1
                            
                            Note
                              - operation 1 computes each value when an operation above it first reads it
                            """)
                    .returns("id\n2\n3\n4\n");
            assertSqlCursors("SELECT id FROM lp_pushdown WHERE id>1 ORDER BY id", sql);
        });
    }

    @Test
    public void testProjectionCollapseAcrossLimitKeepsRowSelection() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertCollapsed("SELECT value FROM (SELECT id AS value FROM lp_pushdown LIMIT 2)", "value\n3\n1\n", 1);
            assertCollapsed("SELECT value AS final_value FROM (SELECT value FROM (SELECT id AS value FROM lp_pushdown LIMIT 3) LIMIT 1,2)",
                    "final_value\n1\n", 1);
        });
    }

    @Test
    public void testPushedFunctionSurvivesCompilerResetAndClose() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile("""
                            SELECT value FROM (SELECT id AS value FROM lp_pushdown WHERE id IN(1,2,3,4)) q
                            WHERE q.value+1>2 ORDER BY value
                            """, sqlExecutionContext).getRecordCursorFactory();
                    assertFilterInput(compiler.getPlanForTesting(), ScanPlan.class);
                    try (RecordCursorFactory other = compiler.compile(
                            "SELECT id FROM lp_pushdown WHERE id<3", sqlExecutionContext
                    ).getRecordCursorFactory()) {
                        assertRowsOnly(other, "id\n1\n2\n");
                    }
                    compiler.clear();
                    assertRowsOnly(retained, "value\n2\n3\n4\n");
                }
                assertRowsOnly(retained, "value\n2\n3\n4\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testQualifiedPredicatesKeepQuotedDotsThroughProjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_prefix (unused INT,id INT,active BOOLEAN,note STRING)");
            execute("INSERT INTO lp_prefix VALUES (10,1,false,'x'),(20,2,true,'y'),(30,3,true,'X'),(40,4,true,NULL)");
            assertOptimised("""
                    SELECT "t.alias".id FROM lp_prefix AS "t.alias"
                    WHERE "t.alias".active ORDER BY id
                    """, "id\n2\n3\n4\n", ScanPlan.class);
            assertOptimised("""
                    SELECT "q.alias"."result id" AS id FROM
                    (SELECT id AS "result id",active AS enabled,note AS message FROM lp_prefix) AS "q.alias"
                    WHERE "q.alias".enabled AND "q.alias"."result id"+1>2
                    AND "q.alias"."result id" IN (1,2,3) AND upper("q.alias".message)='X'
                    ORDER BY id
                    """, "id\n3\n", ScanPlan.class);
        });
    }

    @Test
    public void testRepeatedAliasesMapToOneSourceColumn() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertOptimised("""
                    SELECT a FROM (SELECT id AS a,id AS b FROM lp_pushdown) q
                    WHERE q.a=q.b AND q.b>1 ORDER BY a
                    """, "a\n2\n3\n4\n", ScanPlan.class);
        });
    }

    @Test
    public void testRuntimeConstantFilterReachesScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_runtime (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO lp_runtime VALUES
                        (1, '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-02T00:00:00.000000Z'),
                        (3, '2024-01-02T12:00:00.000000Z'),
                        (4, '2024-01-03T00:00:00.000000Z')
                    """);
            setCurrentMicros(MicrosTimestampDriver.floor("2024-01-03T00:00:00.000000Z"));
            assertQuery("SELECT * FROM (SELECT * FROM lp_runtime ORDER BY x DESC) WHERE ts > dateadd('d', -1, now())")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort light
                              keys: [x desc]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_runtime
                                      intervals: [("2024-01-02T00:00:00.000001Z","MAX")]
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Sort            |            |       1 |
                            |* 1 | └─Interval Scan | lp_runtime |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [x desc]
                              1 - intervals: ts > dateadd('d', -1, now())
                            """)
                    .returns("""
                            x	ts
                            4	2024-01-03T00:00:00.000000Z
                            3	2024-01-02T12:00:00.000000Z
                            """);
            assertQuery("SELECT * FROM (SELECT x + 1 y, ts FROM lp_runtime) WHERE ts > dateadd('d', -1, now())")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlan("""
                            VirtualRecord
                              functions: [x+1,ts]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_runtime
                                      intervals: [("2024-01-02T00:00:00.000001Z","MAX")]
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Projection      |            |       1 |
                            |* 1 | └─Interval Scan | lp_runtime |       1 |
                            -----------------------------------------------
                            
                              0 - columns: [x + 1 AS y, ts]
                              1 - intervals: ts > dateadd('d', -1, now())
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            y	ts
                            4	2024-01-02T12:00:00.000000Z
                            5	2024-01-03T00:00:00.000000Z
                            """);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-02T00:00:00.000000Z"));
            assertQuery("SELECT * FROM (SELECT x + 1 y, ts FROM lp_runtime) WHERE ts > $1")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlan("""
                            VirtualRecord
                              functions: [x+1,ts]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_runtime
                                      intervals: [("2024-01-02T00:00:00.000001Z","MAX")]
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Projection      |            |       1 |
                            |* 1 | └─Interval Scan | lp_runtime |       1 |
                            -----------------------------------------------
                            
                              0 - columns: [x + 1 AS y, ts]
                              1 - intervals: ts > $1
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            y	ts
                            4	2024-01-02T12:00:00.000000Z
                            5	2024-01-03T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampCastProjectionComparesAtConsumerPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_projection_ts (id INT,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO lp_projection_ts VALUES (1,'2020-01-01'),(2,'2020-01-02')");
            final String literal = "'2020-01-01T00:00:00.000000001Z'";
            assertOptimised("SELECT id FROM (SELECT id,ts::timestamp AS renamed FROM lp_projection_ts) WHERE renamed=" + literal,
                    "id\n", ScanPlan.class);
            assertOptimised("SELECT id FROM (SELECT id,ts::timestamp AS ts FROM lp_projection_ts) WHERE ts=" + literal,
                    "id\n", ScanPlan.class);
            assertOptimised("SELECT id FROM (SELECT id,renamed AS second FROM"
                            + " (SELECT id,ts::timestamp AS renamed FROM lp_projection_ts)) WHERE second=" + literal,
                    "id\n", ScanPlan.class);
            assertOptimised("SELECT id FROM (SELECT id,ts::timestamp AS renamed FROM lp_projection_ts) WHERE renamed=" + literal + " AND id>0",
                    "id\n", ScanPlan.class);
            assertOptimised("SELECT renamed FROM (SELECT id,ts::timestamp AS renamed FROM lp_projection_ts) WHERE id>0",
                    "renamed\n2020-01-01T00:00:00.000000Z\n2020-01-02T00:00:00.000000Z\n", ScanPlan.class);
        });
    }

    private static void assertExpressionInputs(BoundExpression expression, OutputSchema input) {
        if (expression instanceof ColumnExpression column) {
            final int index = input.getColumnIndexById(column.getColumnId());
            Assert.assertTrue("predicate refers to an unavailable logical column", index >= 0);
            Assert.assertEquals(column.getDataType(), input.getColumnType(index));
        } else if (expression instanceof FunctionExpression function) {
            for (int i = 0, n = function.getArgumentCount(); i < n; i++) {
                assertExpressionInputs(function.argumentAt(i), input);
            }
        }
    }

    private static void assertFilterInput(LogicalPlan root, Class<? extends LogicalPlan> expectedInput) {
        LogicalPlan node = root;
        while (!(node instanceof FilterPlan)) {
            Assert.assertEquals("expected a filter in the unary plan", 1, node.inputCount());
            node = node.inputAt(0);
        }
        final FilterPlan filter = (FilterPlan) node;
        Assert.assertSame(expectedInput, filter.getChild().getClass());
        assertExpressionInputs(filter.getPredicate(), filter.getChild().getOutput());
        while (node.inputCount() > 0) {
            node = node.inputAt(0);
        }
        Assert.assertEquals(-1, node.getOutput().getColumnIndexQuiet("unused"));
    }

    private static int countProjects(LogicalPlan plan) {
        int count = plan instanceof ProjectPlan ? 1 : 0;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            count += countProjects(plan.inputAt(i));
        }
        return count;
    }

    private void assertCollapsed(String sql, String expected, int expectedProjects) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.assertEquals(expectedProjects, countProjects(compiler.getPlanForTesting()));
            assertRowsOnly(factory, expected);
        }
    }

    private QueryAssertion assertFilterReachesScan(String sql) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            assertFilterInput(compiler.getPlanForTesting(), ScanPlan.class);
        }
        return assertQuery(sql).noLeakCheck();
    }

    private void assertOptimised(String sql, String expected, Class<? extends LogicalPlan> expectedFilterInput) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            assertFilterInput(compiler.getPlanForTesting(), expectedFilterInput);
            assertRowsOnly(factory, expected);
        }
    }

    private void createBindRows() throws Exception {
        execute("CREATE TABLE lp_in_bind (sym SYMBOL INDEX, plain SYMBOL, k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO lp_in_bind VALUES
                    ('a', 'a', 0, 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 'b', 2, 2, '2024-01-01T01:00:00.000000Z'),
                    ('c', 'c', 0, 3, '2024-01-02T00:00:00.000000Z'),
                    (NULL, NULL, 0, 4, '2024-01-02T01:00:00.000000Z'),
                    ('d', 'd', 0, NULL, '2024-01-03T00:00:00.000000Z')
                """);
    }

    private void createCastRows() throws Exception {
        execute("CREATE TABLE lp_cast_ts (id INT,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("INSERT INTO lp_cast_ts VALUES (1,'2020-01-01'),(2,'2020-01-02'),(3,'2020-01-03')");
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_pushdown (unused INT,id INT)");
        execute("INSERT INTO lp_pushdown VALUES (30,3),(10,1),(20,2),(40,4)");
    }
}
