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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.CountRecordCursorFactory;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CountAggregateTest extends AbstractCairoTest {
    @Test
    public void testCountNormalizationsAndEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (String count : new String[]{"count()", "count(*)", "count(1)", "count('x')", "count(true)"}) {
                assertAggregate("SELECT " + count + " AS total FROM lp_count", "total\n4\n", 0);
                assertAggregate("SELECT " + count + " FROM lp_count WHERE false", "count\n0\n", 0);
            }
            assertAggregate("SELECT count()", "count\n1\n", 0);
            assertAggregate("SELECT COUNT() FROM lp_count", "count\n4\n", 0);
            assertAggregate("SELECT count() AS COUNT FROM lp_count", "count\n4\n", 0);
            assertAggregate("SELECT count() AS \"COUNT\" FROM lp_count", "count\n4\n", 0);
            assertAggregate("SELECT COUNT FROM (SELECT count() AS COUNT FROM lp_count)", "COUNT\n4\n", 0);
            assertAggregate("SELECT * FROM (SELECT count() AS COUNT FROM lp_count)", "COUNT\n4\n", 0);
            assertAggregate("SELECT count FROM (SELECT count() AS COUNT FROM lp_count)", "count\n4\n", 0);
            assertAggregate("SELECT count() AS \"Number of Rows\" FROM lp_count", "Number of Rows\n4\n", 0);
        });
    }

    @Test
    public void testCountOfConstantExpressionCountsRows() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (String count : new String[]{"count(1 + 1)", "count(1 = 1)", "count('x' || 'y')", "count(1e10)", "count(-1)"}) {
                assertAggregate("SELECT " + count + " AS total FROM lp_count", "total\n4\n", 0);
                assertAggregate("SELECT " + count + " FROM lp_count WHERE false", "count\n0\n", 0);
                assertSqlCursors("EXPLAIN SELECT count() total FROM lp_count", "EXPLAIN SELECT " + count + " total FROM lp_count");
                assertSqlCursors("EXPLAIN SELECT count() a, count() b FROM lp_count", "EXPLAIN SELECT " + count + " a, count() b FROM lp_count");
                assertSqlCursors("EXPLAIN SELECT id, count() a, count() b FROM lp_count", "EXPLAIN SELECT id, " + count + " a, count() b FROM lp_count");
                assertSqlCursors("EXPLAIN SELECT count() c FROM lp_count", "EXPLAIN SELECT count() c FROM lp_count ORDER BY " + count);
                assertSqlCursors("EXPLAIN SELECT count() OVER () c FROM lp_count", "EXPLAIN SELECT " + count + " OVER () c FROM lp_count");
            }
            assertQuery("SELECT count(1e400) FROM lp_count").noLeakCheck().fails(13, "invalid constant: 1e400");
            assertQuery("SELECT count(1e400::double) FROM lp_count").noLeakCheck().fails(13, "invalid constant: 1e400");
            assertQuery("SELECT count(1e400) OVER () FROM lp_count").noLeakCheck().fails(13, "invalid constant: 1e400");
            bindVariableService.clear();
            bindVariableService.setLong(0, 7);
            assertAggregate("SELECT count($1) FROM lp_count", "count\n4\n", 0);
            bindVariableService.setLong(0, Long.MIN_VALUE);
            assertAggregate("SELECT count($1) FROM lp_count", "count\n0\n", 0);
        });
    }

    @Test
    public void testCountRetainsAggregateRowAndFilterBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertAggregate("SELECT 7 AS answer FROM (SELECT count() FROM lp_count WHERE false)", "answer\n7\n", 0);
            assertAggregate("SELECT total FROM (SELECT count() AS total FROM lp_count) WHERE total>3", "total\n4\n", 0);
            assertAggregate("SELECT total FROM (SELECT count() AS total FROM lp_count) WHERE total>4", "total\n", 0);
            assertAggregate("SELECT count() FROM (SELECT count() FROM lp_count WHERE false)", "count\n1\n", 0);
        });
    }

    @Test
    public void testCountOverSetsKeepsEqualityAndMultiplicity() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertAggregate("SELECT count() FROM (SELECT id FROM lp_count UNION SELECT id FROM lp_count)", "count\n3\n", 0);
            assertAggregate("SELECT count() FROM (SELECT id FROM lp_count UNION ALL SELECT id FROM lp_count)", "count\n8\n", 0);
            assertAggregate("SELECT count() FROM (SELECT id FROM lp_count EXCEPT SELECT id FROM lp_count WHERE id=1)", "count\n2\n", 0);
            assertAggregate("SELECT count() FROM lp_count UNION ALL SELECT count() FROM lp_count WHERE false", "count\n4\n0\n", 0);
        });
    }

    @Test
    public void testCountRemovesUnobservableSortAndKeepsLimitSelection() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertAggregate("SELECT count() FROM (SELECT id FROM lp_count ORDER BY id DESC)", "count\n4\n", 0);
            assertAggregate("SELECT count() FROM (SELECT id FROM lp_count ORDER BY id DESC LIMIT 2) WHERE id>1", "count\n2\n", 1);
            assertAggregate("SELECT count() FROM lp_count LIMIT 0", "count\n", 0);
            assertAggregate("SELECT count() FROM lp_count LIMIT 1,2", "count\n", 0);
            assertAggregate("SELECT count() AS total FROM lp_count ORDER BY total DESC LIMIT 1", "total\n4\n", 0);
            assertAggregate("SELECT count() FROM lp_count ORDER BY count()", "count\n4\n", 0);
        });
    }

    @Test
    public void testCountUsesExistingSpecializationAndIntervals() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertAggregate("SELECT count() FROM lp_count WHERE ts>='2020-01-02'", "count\n3\n", 0);
            assertAggregate("SELECT count() FROM lp_count WHERE id>1 AND ts>='2020-01-02'", "count\n2\n", 0);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile("SELECT count() FROM lp_count", sqlExecutionContext).getRecordCursorFactory()) {
                    // CountRecordCursorFactory is a LEGACY-only factory; BATCH compiles to a BatchRecordCursorFactory.
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        Assert.assertEquals(CountRecordCursorFactory.class, factory.getBaseFactory().getClass());
                    }
                    Assert.assertEquals(ColumnType.LONG, factory.getMetadata().getColumnType(0));
                    Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
                    Assert.assertFalse(factory.recordCursorSupportsRandomAccess());
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n4\n");
                }
            }
        });
    }

    @Test
    public void testCountFactorySurvivesCompilerReuseAndRefreshesParameters() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setInt(0, 1);
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile("SELECT count() AS total FROM lp_count WHERE id>$1", sqlExecutionContext).getRecordCursorFactory();
                    assertRowsOnly(retained, "total\n2\n");
                    try (RecordCursorFactory other = compiler.compile("SELECT count() FROM lp_count WHERE false", sqlExecutionContext).getRecordCursorFactory()) {
                        assertRowsOnly(other, "count\n0\n");
                    }
                    compiler.clear();
                }
                bindVariableService.setInt(0, 2);
                assertRowsOnly(retained, "total\n1\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testCountCanFeedInsert() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            execute("CREATE TABLE lp_totals (total LONG)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                CairoEngine.execute(compiler, "INSERT INTO lp_totals SELECT count() FROM lp_count", sqlExecutionContext, null);
            }
            assertQuery("SELECT * FROM lp_totals").expectSize().returns("total\n4\n");
        });
    }

    @Test
    public void testWindowCountUsesWindowContext() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile("SELECT count() OVER () FROM lp_count", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, "count\n4\n4\n4\n4\n");
                }
            }
        });
    }

    @Test
    public void testAggregateOutsideAggregateContext() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT id FROM lp_count LIMIT count()").noLeakCheck()
                    .fails(30, "LIMIT expressions must be convertible to INT");
            if (isBatchEngine()) {
                assertQuery("SELECT id, row_number() OVER (ORDER BY count()) FROM lp_count").noLeakCheck()
                        .fails(39, "aggregate functions in order by are not supported");
                assertQuery("SELECT id, sum(id) OVER (ORDER BY count() + 1) FROM lp_count").noLeakCheck()
                        .fails(34, "Aggregate function cannot be passed as an argument");
            } else {
                assertQuery("SELECT id, row_number() OVER (ORDER BY count()) FROM lp_count").noLeakCheck()
                        .fails(39, "Invalid column: count");
                assertQuery("SELECT id, sum(id) OVER (ORDER BY count() + 1) FROM lp_count").noLeakCheck()
                        .fails(42, "Invalid column: +");
            }
            assertQuery("SELECT count() FROM lp_count SAMPLE BY 1d FROM count()").noLeakCheck()
                    .fails(47, "Aggregate function cannot be passed as an argument");
            assertQuery("SELECT count() FROM lp_count SAMPLE BY 1d FILL(count())").noLeakCheck()
                    .fails(47, "invalid fill value: count");
            assertQuery("SELECT id FROM lp_count WHERE count() > 1").noLeakCheck()
                    .fails(30, "Aggregate function cannot be passed as an argument");
            assertQuery("SELECT id FROM lp_count UNION ALL SELECT id FROM lp_count ORDER BY count(), id").noLeakCheck().expectSize()
                    .returns("""
                            id
                            2
                            3
                            1
                            """);
            assertQuery("SELECT id FROM lp_count UNION ALL SELECT id FROM lp_count ORDER BY count() DESC LIMIT 1").noLeakCheck().expectSize()
                    .returns("""
                            id
                            1
                            """);
        });
    }

    @Test
    public void testCountOfConstantInPivotAndWindowJoinCountsRows() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (String count : new String[]{"count(1 + 1)", "count(1 = 1)", "count('x')", "count(true)", "count('a'::char)"}) {
                for (String shape : new String[]{
                        "SELECT * FROM lp_count PIVOT (%s AS a, count(*) AS b FOR id IN (1, 2))",
                        "SELECT * FROM lp_count PIVOT (count(*) AS b, %s AS a FOR id IN (1, 2))",
                        "SELECT l.ts, %s a, count(*) b FROM lp_count l WINDOW JOIN lp_count r RANGE BETWEEN 1 day PRECEDING AND 1 day FOLLOWING",
                        "SELECT l.ts, count(*) b, %s a FROM lp_count l WINDOW JOIN lp_count r RANGE BETWEEN 1 day PRECEDING AND 1 day FOLLOWING",
                        "SELECT * FROM (SELECT l.id, %s a, count(*) b FROM lp_count l WINDOW JOIN lp_count r RANGE BETWEEN 1 day PRECEDING AND 1 day FOLLOWING) "
                                + "PIVOT (sum(a) a FOR id IN (1, 2))"
                }) {
                    assertSqlCursors(shape.replace("%s", "count()"), shape.replace("%s", count));
                    assertSqlCursors("EXPLAIN " + shape.replace("%s", "count()"), "EXPLAIN " + shape.replace("%s", count));
                }
            }
        });
    }

    @Test
    public void testCountOfTypedNullCountsAsCountOfNullColumn() throws Exception {
        assertMemoryLeak(() -> {
            final String[] types = {
                    "BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMP_NS", "STRING",
                    "VARCHAR", "SYMBOL", "UUID", "IPv4", "LONG256", "GEOHASH(5c)", "DECIMAL(18,2)", "DECIMAL(40,2)", "BINARY", "DOUBLE[]"
            };
            final StringBuilder ddl = new StringBuilder("CREATE TABLE t (k SYMBOL, ts TIMESTAMP");
            for (int i = 0; i < types.length; i++) {
                ddl.append(", c").append(i).append(' ').append(types[i]);
            }
            execute(ddl.append(") TIMESTAMP(ts) PARTITION BY DAY").toString());
            execute("INSERT INTO t (k, ts) VALUES ('a', '2024-01-01T00:00:00'), ('a', '2024-01-01T00:30:00'), ('b', '2024-01-01T02:00:00')");
            final String[] shapes = {
                    "SELECT %s FROM t",
                    "SELECT k, %s FROM t ORDER BY k",
                    "SELECT ts, %s FROM t SAMPLE BY 1h",
                    "SELECT %w FROM t",
                    "t PIVOT (%p FOR k IN ('a', 'b'))",
                    "SELECT a.ts, %j FROM t a WINDOW JOIN t b RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING ORDER BY a.ts"
            };
            for (int i = 0; i < types.length; i++) {
                for (String shape : shapes) {
                    for (boolean isCountFirst : new boolean[]{false, true}) {
                        // BOOLEAN has no NULL and count no BOOLEAN overload: a BOOLEAN constant counts every row, as the
                        // literals TRUE and FALSE do, while a BOOLEAN column fails to bind
                        final String column = (shape.contains("%j") ? "b.c" : "c") + i;
                        final String reference = countOfNull(shape, types[i].equals("BOOLEAN") ? "*" : column, isCountFirst);
                        final String actual = countOfNull(shape, "NULL::" + types[i], isCountFirst);
                        Assert.assertEquals(actual, outcome(reference), outcome(actual));
                    }
                }
            }
        });
    }

    @Test
    public void testCountOfNullConstantCountsNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (String count : new String[]{"count(NaN)", "count(nan)", "count(NULL)", "count(NaN::double)", "count(NaN::float)", "count('NaN'::double)", "count(NULL::char)"}) {
                assertAggregate("SELECT " + count + " FROM lp_count", "count\n0\n", 0);
                assertAggregate("SELECT " + count + " FROM lp_count WHERE id > 1", "count\n0\n", 0);
                assertAggregate("SELECT * FROM (SELECT " + count + " c FROM lp_count)", "c\n0\n", 0);
                assertAggregate("SELECT " + count + " c FROM lp_count ORDER BY " + count, "c\n0\n", 0);
                assertAggregate("SELECT " + count + " c, count() n FROM lp_count", "c\tn\n0\t4\n", 0);
                assertAggregate("SELECT count() n, " + count + " c FROM lp_count", "n\tc\n4\t0\n", 0);
                assertAggregate("SELECT id, " + count + " c FROM lp_count ORDER BY id", "id\tc\n1\t0\n2\t0\n3\t0\n", 1);
                assertAggregate("SELECT id FROM lp_count GROUP BY id ORDER BY " + count + ", id DESC", "id\n3\n2\n1\n", 1);
                assertAggregate("SELECT ts, " + count + " c FROM lp_count SAMPLE BY 2d", """
                        ts\tc
                        2020-01-01T00:00:00.000000Z\t0
                        2020-01-03T00:00:00.000000Z\t0
                        """, 1);
            }
            assertAggregate("SELECT count('NaN') FROM lp_count", "count\n4\n", 0);
            assertAggregate("SELECT id, count('NaN') c FROM lp_count ORDER BY id", "id\tc\n1\t2\n2\t1\n3\t1\n", 1);
            assertQuery("SELECT id, count(NaN::double) OVER () c FROM lp_count")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            3\t0
                            2\t0
                            1\t0
                            """);
            assertQuery("SELECT id, count(NaN) OVER () FROM lp_count")
                    .noLeakCheck()
                    .fails(11, "window function count does not support an untyped NULL argument; cast it to a concrete type, e.g. null::double");
            assertQuery("SELECT id, count(NULL) OVER () FROM lp_count")
                    .noLeakCheck()
                    .fails(11, "window function count does not support an untyped NULL argument; cast it to a concrete type, e.g. null::double");
        });
    }

    @Test
    public void testRebuiltAggregatesAndWhereAggregateFails() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertAggregate("SELECT count(null) FROM lp_count", "count\n0\n", 0);
            assertAggregate("SELECT ksum(id)+1 total FROM lp_count", "total\n8.0\n", 0);
            assertAggregate("SELECT id,ksum(id) FROM lp_count GROUP BY id ORDER BY id", "id\tksum\n1\t2.0\n2\t2.0\n3\t3.0\n", 1);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory ignored = compiler.compile("SELECT id FROM lp_count WHERE count()>1", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.fail("aggregate accepted in WHERE");
                } catch (SqlException e) {
                    Assert.assertEquals(30, e.getPosition());
                    TestUtils.assertEquals("Aggregate function cannot be passed as an argument", e.getFlyweightMessage());
                }
                try (RecordCursorFactory ignored = compiler.compile("SELECT id FROM lp_count WHERE count()", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.fail("aggregate accepted in WHERE");
                } catch (SqlException e) {
                    Assert.assertEquals(30, e.getPosition());
                    TestUtils.assertEquals("boolean expression expected", e.getFlyweightMessage());
                }
                try (RecordCursorFactory recovery = compiler.compile("SELECT count() FROM lp_count", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(recovery, "count\n4\n");
                }
            }
        });
    }

    @Test
    public void testGroupedValidationRejectsWildcardOrdinalsAndNestedAliases() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final ObjList<String> queries = new ObjList<>();
            queries.add("SELECT * FROM lp_count GROUP BY 1");
            queries.add("SELECT lp_count.*,count() FROM lp_count GROUP BY 1");
            queries.add("SELECT id AS key,sum(id) FROM lp_count GROUP BY id ORDER BY key+1");
            queries.add("SELECT id,count() FROM lp_count GROUP BY");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String sql = queries.getQuick(i);
                    String expectedMessage = null;
                    int expectedPosition = -1;
                    try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail(sql);
                    } catch (SqlException e) {
                        expectedMessage = e.getFlyweightMessage().toString();
                        expectedPosition = e.getPosition();
                    }
                    try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail(sql);
                    } catch (SqlException e) {
                        Assert.assertEquals(sql, expectedPosition, e.getPosition());
                        TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
                    }
                    try (RecordCursorFactory recovery = compiler.compile("SELECT count() FROM lp_count", sqlExecutionContext).getRecordCursorFactory()) {
                        assertRowsOnly(recovery, "count\n4\n");
                    }
                }
            }
        });
    }

    /**
     * The query of {@code shape} with a count of {@code argument} named x next to count(*) named y, the row count first
     * when {@code isCountFirst} holds: %s and %j stand for the counts, %w for them over a window, %p for them as PIVOT
     * measures.
     */
    private static String countOfNull(String shape, String argument, boolean isCountFirst) {
        final String suffix = shape.contains("%w") ? " OVER ()" : "";
        final String alias = shape.contains("%p") ? " AS " : " ";
        final String counted = "count(" + argument + ")" + suffix + alias + "x";
        final String rows = "count(*)" + suffix + alias + "y";
        final String counts = isCountFirst ? rows + ", " + counted : counted + ", " + rows;
        return shape.replace("%s", counts).replace("%w", counts).replace("%p", counts).replace("%j", counts);
    }

    /**
     * The rows the query returns, or its error message.
     */
    private static String outcome(String sql) throws SqlException {
        final StringSink rows = new StringSink();
        try {
            printSql(sql, rows);
            return rows.toString();
        } catch (SqlException | CairoException e) {
            return "error: " + e.getFlyweightMessage();
        }
    }

    private static int countSorts(LogicalPlan plan) {
        int count = plan instanceof SortPlan ? 1 : 0;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            count += countSorts(plan.inputAt(i));
        }
        return count;
    }

    private void assertAggregate(String sql, String expected, int sortCount) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.assertEquals(sortCount, countSorts(compiler.getPlanForTesting()));
            assertRowsOnly(factory, expected);
        }
    }

    private void createRows() throws SqlException {
        execute("CREATE TABLE lp_count (unused STRING,id INT,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO lp_count VALUES ('a',1,'2020-01-01'),('b',3,'2020-01-02'),('c',2,'2020-01-03'),('d',1,'2020-01-04')");
    }
}
