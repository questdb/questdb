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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * EXPLAIN ANALYZE runs the query and shows the rows each operation put out and the time the threads worked for it. The
 * rows an operation should put out come from a query that counts them on the legacy engine.
 */
public class BatchExplainAnalyzeTest extends AbstractCairoTest {
    // the operations that a plan of several threads adds to that of one thread
    private static final Set<String> PARALLEL_OPERATIONS = Set.of("Gather", "Ordered Gather", "Partial Group By", "Partial Sort", "Partial Top K");
    private static final Pattern ROW = Pattern.compile("\\|[* ] *(\\d+) \\|(?: S\\d+ +\\|)? [│├└─ ]*(.*?) *\\|(?: \\w* +\\|)? +(\\d+) \\| +([\\d,]*) \\| +(?:([\\d,]+\\.\\d{1,2}) (us|ms|s))? *\\|");
    private static final Pattern SUMMARY = Pattern.compile(
            "\nCPU Time: ([\\d,]+\\.\\d{1,2}) (us|ms|s), Wall Time: ([\\d,]+\\.\\d{1,2}) (us|ms|s)(?:, Peak Mem: ([\\d,]+(?:\\.\\d)? (?:B|KiB|MiB|GiB|TiB|PiB|EiB)))?\n"
    );
    private static final String T_GROUPS = "SELECT k FROM t GROUP BY k";
    // each query with the operations of its plan, and for each a query that has its rows, or null for one that the
    // operation over it reads other than through batches
    private static final String[][] STEPS = {
            {"SELECT k, x FROM t WHERE x > 5_000",
                    "Table Scan", "t WHERE x > 5_000"},
            {"SELECT x + 1 y FROM t WHERE k = 3",
                    "Projection", "t WHERE k = 3",
                    "Table Scan", "t WHERE k = 3"},
            {"SELECT * FROM t WHERE ts IN '1970-01-01T02'",
                    "Interval Scan", "t WHERE ts IN '1970-01-01T02'"},
            // joins
            {"SELECT t.x, d.n FROM t JOIN d ON t.k = d.k WHERE t.x > 100",
                    "Projection", "t JOIN d ON t.k = d.k WHERE t.x > 100",
                    "Hash Join", "t JOIN d ON t.k = d.k WHERE t.x > 100",
                    "Table Scan", "t WHERE x > 100",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            {"SELECT count() FROM t JOIN d ON t.k = d.k",
                    "Group By", "ONE",
                    "Hash Join", "t JOIN d ON t.k = d.k",
                    "Table Scan", "t",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            {"SELECT t.x, d.n FROM t LEFT JOIN d ON t.k = d.k AND d.n > 3",
                    "Projection", "t LEFT JOIN d ON t.k = d.k AND d.n > 3",
                    "Hash Left Join", "t LEFT JOIN d ON t.k = d.k AND d.n > 3",
                    "Table Scan", "t",
                    "Hash Build", "d WHERE n > 3",
                    "Table Scan", "d WHERE n > 3"},
            {"SELECT t.x, d.n FROM (SELECT * FROM t WHERE k > 4) t RIGHT JOIN d ON t.k = d.k",
                    "Projection", "(SELECT * FROM t WHERE k > 4) t RIGHT JOIN d ON t.k = d.k",
                    "Hash Right Join", "(SELECT * FROM t WHERE k > 4) t RIGHT JOIN d ON t.k = d.k",
                    "Table Scan", "t WHERE k > 4",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            {"SELECT t.x, d.n FROM (SELECT * FROM t WHERE k > 4) t FULL JOIN d ON t.k = d.k",
                    "Projection", "(SELECT * FROM t WHERE k > 4) t FULL JOIN d ON t.k = d.k",
                    "Hash Full Join", "(SELECT * FROM t WHERE k > 4) t FULL JOIN d ON t.k = d.k",
                    "Table Scan", "t WHERE k > 4",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            // the join hands its rows to no one: it counts them, the rows nothing matched included
            {"SELECT count() FROM (SELECT * FROM t WHERE k > 4) t FULL JOIN d ON t.k = d.k",
                    "Group By", "ONE",
                    "Hash Full Join", "(SELECT * FROM t WHERE k > 4) t FULL JOIN d ON t.k = d.k",
                    "Table Scan", "t WHERE k > 4",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            {"SELECT x FROM t WHERE EXISTS (SELECT 1 FROM d WHERE d.k = t.k AND d.n > 5)",
                    "Projection", "t WHERE k IN (6, 7, 8)",
                    "Hash Semi Join", "t WHERE k IN (6, 7, 8)",
                    "Table Scan", "t",
                    "Hash Build", "d WHERE n > 5",
                    "Projection", "d WHERE n > 5",
                    "Table Scan", "d WHERE n > 5"},
            {"SELECT x FROM t WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.k = t.k)",
                    "Projection", "t WHERE k IN (0, 9)",
                    "Hash Anti Join", "t WHERE k IN (0, 9)",
                    "Table Scan", "t",
                    "Hash Build", "d",
                    "Projection", "d",
                    "Table Scan", "d"},
            // a join without a key chooses the input it builds as it executes
            {"SELECT count() FROM t JOIN d ON t.x > d.n",
                    "Group By", "ONE",
                    "Filter", "t JOIN d ON t.x > d.n",
                    "Cross Join", "t CROSS JOIN d",
                    "Table Scan", "t",
                    "Table Scan", "d"},
            // the filter of an input of the join runs in its scan
            {"SELECT count(), sum(t.x + d.n) FROM t CROSS JOIN d WHERE d.n > 6",
                    "Group By", "ONE",
                    "Cross Join", "t CROSS JOIN d WHERE d.n > 6",
                    "Table Scan", "t",
                    "Table Scan", "d WHERE n > 6"},
            {"SELECT t.x, d1.n, d2.n FROM t JOIN d d1 ON t.k = d1.k JOIN d d2 ON d1.k = d2.k",
                    "Projection", "t JOIN d d1 ON t.k = d1.k JOIN d d2 ON d1.k = d2.k",
                    "Hash Join", "t JOIN d d1 ON t.k = d1.k JOIN d d2 ON d1.k = d2.k",
                    "Hash Join", "t JOIN d d1 ON t.k = d1.k",
                    "Table Scan", "t",
                    "Hash Build", "d",
                    "Table Scan", "d",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            // one thread reads the probing side of a join of several
            {"SELECT a.x, d.n FROM (SELECT k, x FROM t LIMIT 10_000) a JOIN d ON a.k = d.k",
                    "Projection", "(SELECT k, x FROM t LIMIT 10_000) a JOIN d ON a.k = d.k",
                    "Hash Join", "(SELECT k, x FROM t LIMIT 10_000) a JOIN d ON a.k = d.k",
                    "Limit", "t WHERE x <= 10_000",
                    "Table Scan", "t WHERE x <= 10_000",
                    "Hash Build", "d",
                    "Table Scan", "d"},
            {"SELECT t.x, d.n FROM t ASOF JOIN d",
                    "Projection", "t",
                    "Asof Join Frame Lookup", "t",
                    "Table Scan", "t",
                    "Table Scan", null},
            {"SELECT * FROM t LT JOIN d",
                    "Projection", "t",
                    "Lt Join Frame Lookup", "t",
                    "Table Scan", "t",
                    "Table Scan", null},
            {"SELECT * FROM t SPLICE JOIN d",
                    "Projection", "t SPLICE JOIN d",
                    "Splice Join", "t SPLICE JOIN d",
                    "Table Scan", "t",
                    "Table Scan", "d"},
            {"SELECT t.x, sum(d.n) s FROM t WINDOW JOIN d ON (k) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING",
                    "Projection", "t",
                    "Window Join", "t",
                    "Table Scan", "t",
                    "Table Scan", null},
            // one thread reads the other table through batches, several look its rows up
            {"SELECT t.x, h.offset, d.n FROM t HORIZON JOIN d ON (k) LIST (0s, 1s) AS h",
                    "Projection", "t CROSS JOIN long_sequence(2)",
                    "Horizon Join", "t CROSS JOIN long_sequence(2)",
                    "Table Scan", "t",
                    "Table Scan", null},
            // aggregates
            {"SELECT k, s, count() FROM t GROUP BY ROLLUP(k, s)",
                    "Group By", "SELECT k, s, count() FROM t GROUP BY ROLLUP(k, s)",
                    "Table Scan", "t"},
            {"SELECT k, sum(x) FROM t GROUP BY k",
                    "Group By", T_GROUPS,
                    "Table Scan", "t"},
            {"SELECT s, first(x), count_distinct(x) FROM t GROUP BY s",
                    "Group By", "SELECT DISTINCT s FROM t",
                    "Table Scan", "t"},
            {"SELECT s, count() FROM (SELECT k, sum(x) % 3 s FROM t GROUP BY k) GROUP BY s",
                    "Group By", "SELECT DISTINCT s FROM (SELECT k, sum(x) % 3 s FROM t GROUP BY k)",
                    "Projection", T_GROUPS,
                    "Group By", T_GROUPS,
                    "Table Scan", "t"},
            {"SELECT k, sum(x) FROM t GROUP BY k HAVING sum(x) > 20_002_000",
                    "Filter", "(SELECT k, sum(x) v FROM t GROUP BY k) WHERE v > 20_002_000",
                    "Group By", T_GROUPS,
                    "Table Scan", "t"},
            {"SELECT DISTINCT k FROM t WHERE k < 7",
                    "Group By", "SELECT DISTINCT k FROM t WHERE k < 7",
                    "Table Scan", "t WHERE k < 7"},
            // the scan tells the count without reading a row
            {"SELECT count() FROM t",
                    "Group By", "ONE",
                    "Table Scan", "NONE"},
            {"SELECT ts, count() FROM t SAMPLE BY 1h",
                    "Stream Group By", "SELECT ts, count() FROM t SAMPLE BY 1h",
                    "Table Scan", "t"},
            {"SELECT ts, count() FROM t WHERE x < 9_000 OR x > 17_000 SAMPLE BY 1h FILL(0)",
                    "Fill", "SELECT ts, count() FROM t WHERE x < 9_000 OR x > 17_000 SAMPLE BY 1h FILL(0)",
                    "Stream Group By", "SELECT ts, count() FROM t WHERE x < 9_000 OR x > 17_000 SAMPLE BY 1h",
                    "Table Scan", "t WHERE x < 9_000 OR x > 17_000"},
            {"SELECT ts, s, sum(x) FROM t SAMPLE BY 2h FILL(LINEAR)",
                    "Fill", "SELECT ts, s, sum(x) FROM t SAMPLE BY 2h FILL(LINEAR)",
                    "Sample By", "SELECT ts, s, sum(x) FROM t SAMPLE BY 2h",
                    "Table Scan", "t"},
            // several stages do the work of the one operation
            {"SELECT ts, sum(x) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    "Sample By", "SELECT ts, sum(x) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    "Table Scan", "t"},
            // set operations, shared results and sub-queries
            {"SELECT k, count() FROM (SELECT k, x FROM t UNION ALL SELECT k, n FROM d WHERE n > 2) GROUP BY k",
                    "Group By", T_GROUPS,
                    "Union All", "SELECT k FROM t UNION ALL SELECT k FROM d WHERE n > 2",
                    "Table Scan", "t",
                    "Projection", "d WHERE n > 2",
                    "Table Scan", "d WHERE n > 2"},
            {"SELECT ts, x FROM t UNION ALL SELECT ts, n FROM d ORDER BY ts",
                    "Merge Union All", "SELECT ts, x FROM t UNION ALL SELECT ts, n FROM d",
                    "Table Scan", "t",
                    "Table Scan", "d"},
            {"WITH g AS (SELECT k, sum(x) s FROM t WHERE k > 2 GROUP BY k) SELECT a.k, b.s FROM g a JOIN g b ON a.k = b.k",
                    "Projection", "t WHERE k > 2 AND x <= 10",
                    "Hash Join", "t WHERE k > 2 AND x <= 10",
                    "Projection", "t WHERE k > 2 AND x <= 10",
                    "Shared Result #1", "t WHERE k > 2 AND x <= 10",
                    "Group By", "t WHERE k > 2 AND x <= 10",
                    "Table Scan", "t WHERE k > 2",
                    "Hash Build", "t WHERE k > 2 AND x <= 10",
                    "Shared Read #1", "t WHERE k > 2 AND x <= 10"},
            {"SELECT count() FROM t WHERE k = (SELECT max(k) FROM d)",
                    "Group By", "ONE",
                    "Table Scan", "t WHERE k = 8",
                    "Subquery #1", "ONE",
                    "Group By", "ONE",
                    "Table Scan", "d"},
            // sorts and windows
            {"SELECT k, x, s FROM t ORDER BY s, x",
                    "Sort", "t",
                    "Table Scan", "t"},
            {"SELECT k, x FROM t ORDER BY x DESC LIMIT 7",
                    "Top K", "t WHERE x <= 7",
                    "Table Scan", "t"},
            {"SELECT k, x, row_number() OVER (PARTITION BY k ORDER BY x) r FROM t",
                    "Projection", "t",
                    "Cached Window", "t",
                    "Table Scan", "t"},
            {"SELECT x, sum(x) OVER (ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) v FROM t WHERE k > 6",
                    "Projection", "t WHERE k > 6",
                    "Window", "t WHERE k > 6",
                    "Table Scan", "t WHERE k > 6"},
            {"SELECT * FROM t LATEST ON ts PARTITION BY k",
                    "Latest By", T_GROUPS,
                    "Table Scan", "t"},
            // tables without rows; the join reads none of the other table once it finds nothing to match
            {"SELECT * FROM e",
                    "Table Scan", "e"},
            {"SELECT k, count() FROM e GROUP BY k",
                    "Group By", "e",
                    "Table Scan", "e"},
            {"SELECT count(), sum(x) FROM e",
                    "Group By", "ONE",
                    "Table Scan", "e"},
            {"SELECT t.k, e.x FROM t JOIN e ON t.k = e.k",
                    "Projection", "e",
                    "Hash Join", "e",
                    "Table Scan", "NONE",
                    "Hash Build", "e",
                    "Table Scan", "e"},
            {"SELECT x v FROM long_sequence(3_000)",
                    "Projection", "long_sequence(3_000)",
                    "Function Scan", "long_sequence(3_000)"},
    };

    @Test
    public void testAnalyzeAsTableName() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (a INT)");
            for (QueryEngine queryEngine : QueryEngine.values()) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    execute("CREATE TABLE \"analyze\" (a INT)");
                    // EXPLAIN of the implicit SELECT over the table, which runs nothing
                    for (String tail : new String[]{"", " WHERE a = 1", " LIMIT 1", " b", " AS b JOIN x ON b.a = x.a", " UNION ALL x"}) {
                        try (QuietCloseable ignored = TestExecutionMode.freezeReadMode()) {
                            final String plan = plan("EXPLAIN SELECT * FROM \"analyze\"" + tail);
                            for (String name : new String[]{"analyze", "ANALYZE", "\"analyze\"", "/* c */ analyze"}) {
                                TestUtils.assertEquals(plan, plan("EXPLAIN " + name + tail));
                            }
                        }
                    }
                    // what opens a statement follows the keyword, whether the table exists or not
                    if (queryEngine == QueryEngine.BATCH) {
                        for (String query : new String[]{"SELECT * FROM analyze", "WITH q AS (analyze) SELECT * FROM q", "(FORMAT BASIC) SELECT * FROM analyze",
                                "DECLARE @a := 1 SELECT a + @a FROM analyze"}) {
                            Assert.assertTrue(query, plan("EXPLAIN ANALYZE " + query).contains("Wall Time: "));
                        }
                    }
                    assertFails("EXPLAIN analyze INSERT INTO x VALUES (1)", 16, "EXPLAIN ANALYZE runs the statement and supports SELECT queries only");
                    execute("DROP TABLE \"analyze\"");
                    if (queryEngine == QueryEngine.BATCH) {
                        // the implicit SELECT over another table
                        Assert.assertTrue(plan("EXPLAIN ANALYZE x WHERE a = 1").contains("Wall Time: "));
                    }
                    assertFails("EXPLAIN analyze", 15, "'select', 'with' or '(' expected");
                    assertFails("EXPLAIN analyze WHERE a = 1", 16, "such as \"WHERE\"");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            context.getBindVariableService().clear();
            context.getBindVariableService().setLong(0, 19_990);
            try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE SELECT x FROM t WHERE x > $1", context).getRecordCursorFactory()) {
                Assert.assertEquals(10, steps(rows(factory, context)).getQuick(1).rows);
                context.getBindVariableService().setLong(0, 0);
                Assert.assertEquals(20_000, steps(rows(factory, context)).getQuick(1).rows);
            }
        });
    }

    @Test
    public void testCancelledRun() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                final String sql = "EXPLAIN ANALYZE SELECT count() FROM t JOIN d ON t.x > d.n";
                final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // the checks the run passes before it finds the query cancelled
                    for (int checks : new int[]{0, 1, 3}) {
                        final AtomicInteger left = new AtomicInteger(checks);
                        ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(context.getCairoEngine()) {
                            @Override
                            public void statefulThrowExceptionIfTrippedTimeThrottled() {
                                if (left.getAndDecrement() <= 0) {
                                    throw CairoException.queryCancelled(-1);
                                }
                            }
                        });
                        try (RecordCursor ignored = factory.getCursor(context)) {
                            Assert.fail("the run went on after " + checks + " checks");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isCancellation());
                        } finally {
                            ((SqlExecutionContextImpl) context).with(previous);
                        }
                    }
                    Assert.assertEquals(1, steps(rows(factory, context)).getQuick(0).rows);
                }
            });
        }
    }

    @Test
    public void testEveryRunStartsFromZero() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                context.getCairoEngine().execute("CREATE TABLE g AS (SELECT x FROM long_sequence(5_000))", context);
                try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE SELECT x FROM g WHERE x > 10", context).getRecordCursorFactory()) {
                    for (int rows : new int[]{4_990, 4_990, 9_980, 0}) {
                        if (rows == 9_980) {
                            context.getCairoEngine().execute("INSERT INTO g SELECT x FROM long_sequence(5_000)", context);
                        } else if (rows == 0) {
                            context.getCairoEngine().execute("TRUNCATE TABLE g", context);
                        }
                        final String plan = rows(factory, context);
                        final ObjList<Step> steps = steps(plan);
                        for (int i = 0; i < steps.size(); i++) {
                            Assert.assertEquals(plan, rows, steps.getQuick(i).rows);
                        }
                        Assert.assertEquals(plan, 1, plan.split("Wall Time:", -1).length - 1);
                        Assert.assertEquals(plan, 1, plan.split("CPU Time:", -1).length - 1);
                    }
                }
            });
        }
    }

    @Test
    public void testFailedRun() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                final String near = "geo_within_radius_latlon(CASE WHEN x = :bad THEN 91.0 ELSE 0.0 END, 0.0, 0.0, 0.0, 1.0)";
                for (String query : new String[]{
                        // a filter that the drivers of the scan evaluate
                        "SELECT count(), sum(x) FROM t WHERE " + near,
                        // values that the client of the query would compute as it reads the rows
                        "SELECT x, " + near + " p FROM t",
                        "SELECT x, " + near + " p FROM t ORDER BY x DESC",
                }) {
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setLong("bad", 15_000);
                    final Throwable expected = failure(compiler, context, query);
                    TestUtils.assertContains(((FlyweightMessageContainer) expected).getFlyweightMessage(), "latitude must be between -90 and 90 [value=91.0]");
                    try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE " + query, context).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            context.getBindVariableService().setLong("bad", 15_000);
                            try {
                                rows(factory, context);
                                Assert.fail(query);
                            } catch (CairoException e) {
                                TestUtils.assertEquals(((FlyweightMessageContainer) expected).getFlyweightMessage(), e.getFlyweightMessage());
                                Assert.assertEquals(query, ((FlyweightMessageContainer) expected).getPosition() + "EXPLAIN ANALYZE ".length(), e.getPosition());
                            }
                            // the statement runs again once no value fails
                            context.getBindVariableService().setLong("bad", 0);
                            Assert.assertTrue(rows(factory, context).contains("Wall Time: "));
                        }
                    }
                }
                context.getBindVariableService().clear();
            });
        }
    }

    @Test
    public void testFormats() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            final String sql = "SELECT k, sum(x) v FROM t WHERE x > 100 GROUP BY k";
            final String table = """
                    ------------------------------------------------------------------------
                    | Id | Seg | Operation          | Table | Workers |   Rows |      Time |
                    ------------------------------------------------------------------------
                    |  0 | S0  | Group By           |       |       4 |     10 |    #.# ms |
                    ------------------------------------------------------------------------
                    |  1 | S1  | └─Partial Group By |       |       4 |     40 |    #.# ms |
                    |* 2 | S1  |   └─Table Scan     | t     |       4 | 19,900 |    #.# ms |
                    ------------------------------------------------------------------------
                    CPU Time: #.# ms, Wall Time: #.# ms, Peak Mem: #.# KiB
                    """;
            // the groups each driver found depend on the morsels it took
            final String details = """

                      0 - keys: [k]
                          values: [sum(x) AS v]
                    """;
            final String expectedMode = configuration.getBatchReadMode() == ColumnReadMode.IO
                    ? (configuration.isBatchReadDirectIoEnabled() ? "direct_io" : "io")
                    : "mmap";
            final String plan = masked(explainAnalyze(compiler, context, sql));
            TestUtils.assertEquals(masked(table), plan.substring(0, plan.indexOf("\n\n") + 1));
            Assert.assertTrue(plan, plan.contains(masked(details)));
            Assert.assertTrue(plan, plan.contains(" 2 - filter: x > 100\n"));
            Assert.assertTrue(plan, plan.contains(" read mode: " + expectedMode + " (native)\n"));
            Assert.assertTrue(plan, plan.contains(" bytes read: "));
            TestUtils.assertEquals(plan, masked(explainAnalyze(compiler, context, "(FORMAT TEXT) " + sql)));
            // BASIC keeps the numbers and drops the details and the mark of the filter
            TestUtils.assertEquals(masked(table).replace("|* 2", "| 2"), masked(explainAnalyze(compiler, context, "(FORMAT BASIC) " + sql)));
            final String all = masked(explainAnalyze(compiler, context, "(FORMAT ALL) " + sql));
            Assert.assertTrue(all, all.startsWith(masked(table)) && all.contains("output: "));
            // the plan of an EXPLAIN that runs nothing has no numbers or runtime scan stats
            final String explained = masked(rows(compiler, context, "EXPLAIN " + sql));
            Assert.assertFalse(explained, explained.contains("Rows") || explained.contains("Wall Time") || explained.contains("read mode:") || explained.contains("bytes read:"));
            final String explainedDetails = explained.substring(explained.indexOf("\n\n"))
                    .replaceAll(" read: (direct_)?io\n", "");
            final String analyzedDetailsWithoutScanStats = plan.substring(plan.indexOf("\n\n"))
                    .replaceAll(" read mode: [^\n]*\n", "")
                    .replaceAll(" bytes read: [^\n]*\n", "");
            TestUtils.assertEquals(explainedDetails, analyzedDetailsWithoutScanStats);

            final String json = explainAnalyze(compiler, context, "(FORMAT JSON) " + sql);
            Assert.assertEquals(json, 3, json.split("\"rows\": ", -1).length - 1);
            TestUtils.assertContains(json, "\"Node Type\": \"Group By\",");
            TestUtils.assertContains(json, "\"segment\": \"S0\",");
            TestUtils.assertContains(json, "\"segment\": \"S1\",");
            TestUtils.assertContains(json, "\"workers\": 4,");
            TestUtils.assertContains(json, "\"rows\": 10,");
            TestUtils.assertContains(json, "\"rows\": 19900,");
            TestUtils.assertContains(json, "\"readMode\": \"" + expectedMode + "\",");
            TestUtils.assertContains(json, "\"storageFormat\": \"native\",");
            TestUtils.assertContains(json, "\"bytesRead\": ");
            TestUtils.assertContains(json, "\"cpuTimeNs\": ");
            TestUtils.assertContains(json, "\"wallTimeNs\": ");
            TestUtils.assertContains(json, "\"peakMemoryBytes\": ");
            // PostgreSQL-style EXPLAIN (ANALYZE, FORMAT JSON) works identically
            final String pgJson = rows(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql).substring("QUERY PLAN\n".length());
            TestUtils.assertContains(pgJson, "\"cpuTimeNs\": ");
            TestUtils.assertContains(pgJson, "\"wallTimeNs\": ");
            TestUtils.assertContains(pgJson, "\"rows\": 19900,");
        });
    }

    @Test
    public void testLimitEndsTheInputEarly() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                // each query with its rows and those of its input
                final String[][] queries = {
                        {"SELECT x FROM t LIMIT 10", "10", "20000"},
                        {"SELECT x FROM t WHERE k = 5 LIMIT 10", "10", "2000"},
                        {"SELECT x FROM t WHERE k = 5 LIMIT -10", "10", "2000"},
                        {"SELECT x FROM t WHERE k = 5 LIMIT 5, -5", "1990", "2000"},
                        {"SELECT x FROM t LIMIT 0", "0", "20000"},
                        {"SELECT k, count() FROM t GROUP BY k LIMIT 3", "3", "20000"},
                        {"SELECT ts, x FROM t ORDER BY ts, x DESC LIMIT 10", "10", "20000"},
                };
                for (String[] query : queries) {
                    final String plan = explainAnalyze(compiler, context, query[0]);
                    final ObjList<Step> steps = steps(plan);
                    Assert.assertEquals(plan, Long.parseLong(query[1]), steps.getQuick(0).rows);
                    // the scan stops once the limit has its rows, so it puts out as many at least, and none twice
                    final long scanned = steps.getLast().rows;
                    Assert.assertTrue(plan, scanned >= steps.getQuick(0).rows && scanned <= Long.parseLong(query[2]));
                }
            });
        }
    }

    @Test
    public void testLimitThatCountsItsInputFirst() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                context.getCairoEngine().execute("""
                        CREATE TABLE i AS (
                            SELECT x, ('s' || x % 2)::SYMBOL s, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)
                        ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""", context);
                // an index read in the order of its keys has no tail to start from: under a memory limit the LIMIT reads its
                // input twice, first to count it, and the rows are those of the second pass alone
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 << 20);
                try {
                    final String plan = explainAnalyze(compiler, context,
                            "SELECT x, s, ts FROM i WHERE ts IN '1970-01-01' AND s IN ('s0', 's1') AND x > 1_000 ORDER BY s, ts LIMIT -10");
                    final ObjList<Step> steps = steps(plan);
                    Assert.assertEquals(plan, 10, steps.getQuick(0).rows);
                    // the drivers of the read filter its rows
                    Assert.assertEquals(plan, "Index Scan", steps.getLast().operation);
                    Assert.assertEquals(plan, 19_000, steps.getLast().rows);
                    // the drivers of the scan count here, and the second pass ends once the LIMIT has its rows
                    final String filtered = explainAnalyze(compiler, context, "SELECT x FROM i WHERE x % 3 = 0 LIMIT -6_000, -5_990");
                    Assert.assertEquals(filtered, 10, steps(filtered).getQuick(0).rows);
                    Assert.assertTrue(filtered, steps(filtered).getLast().rows <= 6_666);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        }
    }

    @Test
    public void testMemoryLimit() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 << 10);
                try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE SELECT x, sum(k) FROM t GROUP BY x", context).getRecordCursorFactory()) {
                    try {
                        rows(factory, context);
                        Assert.fail("the run passed the limit");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "memory limit exceeded");
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    Assert.assertEquals(20_000, steps(rows(factory, context)).getQuick(0).rows);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        }
    }

    @Test
    public void testRowsOfOneThread() throws Exception {
        runOnWorkers(4, (compiler, context) -> assertSteps(compiler, context, 1));
    }

    @Test
    public void testRowsOfOneWorker() throws Exception {
        // the thread of the query and the worker
        runOnWorkers(1, (compiler, context) -> assertSteps(compiler, context, 2));
    }

    @Test
    public void testRowsOfSeveralThreads() throws Exception {
        runOnWorkers(4, (compiler, context) -> assertSteps(compiler, context, 5));
    }

    @Test
    public void testRowsReadExplicitly() throws Exception {
        // the reads of the scans wait for a device, and a wait is no work of a step
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        runOnWorkers(4, (compiler, context) -> assertSteps(compiler, context, 5));
    }

    @Test
    public void testUnsupportedStatements() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                // LEGACY runs no plan of batches
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                assertFails("EXPLAIN ANALYZE SELECT * FROM x", 8, "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
                assertFails("EXPLAIN  analyze (FORMAT JSON) SELECT * FROM x", 9, "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String message = "EXPLAIN ANALYZE runs the statement and supports SELECT queries only";
                for (String statement : new String[]{
                        "INSERT INTO x VALUES (1, 0)", "INSERT INTO x SELECT 1, 0::TIMESTAMP", "UPDATE x SET a = 1", "CREATE TABLE y AS (SELECT * FROM x)",
                        "CREATE TABLE y (a INT)", "ALTER TABLE x ADD COLUMN b INT", "DROP TABLE x", "REFRESH MATERIALIZED VIEW x"
                }) {
                    assertFails("EXPLAIN ANALYZE " + statement, 16, message);
                    assertFails("EXPLAIN ANALYZE (FORMAT JSON) " + statement, 30, message);
                }
                assertFails("EXPLAIN ANALYZE WITH q AS (SELECT 1 b) INSERT INTO x SELECT b, 0::TIMESTAMP FROM q", 39, message);
                assertFails("EXPLAIN ANALYZE WITH q AS (SELECT 1 b) UPDATE x SET a = b FROM q", 39, message);
                assertFails("EXPLAIN ANALYZE", 15, "'select', 'with' or '(' expected");
                assertFails("EXPLAIN ANALYZE (FORMAT XML) SELECT 1", 24, "unexpected explain format found");
                assertFails("EXPLAIN ANALYZE SELECT b FROM x", 23, "Invalid column: b");
                assertFails("EXPLAIN ANALYZE ANALYZE SELECT 1", 24, "such as \"SELECT\"");
                Assert.assertEquals("count\n0\n", plan("SELECT count() FROM x"));
                // When a table named "analyze" exists, EXPLAIN ANALYZE REFRESH still recognizes ANALYZE as the modifier,
                // while EXPLAIN analyze WHERE ... still explains the table named analyze.
                execute("CREATE TABLE analyze (a INT)");
                assertFails("EXPLAIN ANALYZE REFRESH MATERIALIZED VIEW x", 16, message);
                TestUtils.assertContains(plan("EXPLAIN analyze WHERE a = 1"), "analyze");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void assertFails(String sql, int position, String message) throws Exception {
        try {
            plan(sql);
            Assert.fail(sql);
        } catch (SqlException e) {
            TestUtils.assertContains(sql, e.getFlyweightMessage(), message);
            Assert.assertEquals(sql, position, e.getPosition());
        }
    }

    /**
     * Compares the operations of the plan of each query with {@link #STEPS}, and the rows of each with the rows that the
     * legacy engine counts.
     */
    /**
     * Checks the rows of each step of the queries, which {@code threads} threads run, the thread of the query included.
     */
    private static void assertSteps(SqlCompiler compiler, SqlExecutionContext context, int threads) throws Exception {
        for (String[] expected : STEPS) {
            // the outermost SELECT is the one that no parentheses hold
            final int select = expected[0].startsWith("WITH") ? expected[0].indexOf(") SELECT") + 2 : 0;
            Assert.assertTrue(expected[0], expected[0].startsWith("SELECT", select));
            final String hinted = expected[0].substring(0, select) + "SELECT /*+ parallel(1) */" + expected[0].substring(select + "SELECT".length());
            final String plan = explainAnalyze(compiler, context, threads > 1 ? expected[0] : hinted);
            final ObjList<Step> steps = steps(plan);
            int next = 1;
            double time = 0;
            for (int i = 0, n = steps.size(); i < n; i++) {
                final Step step = steps.getQuick(i);
                time += Math.max(step.millis, 0);
                if (PARALLEL_OPERATIONS.contains(step.operation)) {
                    Assert.assertTrue(plan, threads > 1);
                    final Step input = steps.getQuick(i + 1);
                    if (step.operation.endsWith("Gather")) {
                        Assert.assertEquals(plan, input.rows, step.rows);
                    } else {
                        // the drivers find each row of the operation above, some more than one of them, in the rows they read
                        Assert.assertTrue(plan, step.rows <= Math.max(input.rows, threads));
                        Assert.assertTrue(plan, step.rows >= Math.min(input.rows, steps.getQuick(i - 1).rows));
                        Assert.assertTrue(plan, step.millis >= 0);
                    }
                    continue;
                }
                Assert.assertTrue(plan, next < expected.length);
                Assert.assertEquals(plan, expected[next], step.operation);
                final String rows = expected[next + 1];
                final long count = rows == null ? -1 : rows.equals("ONE") ? 1 : rows.equals("NONE") ? 0 : count(compiler, context, rows);
                Assert.assertEquals(plan + "\noperation " + i, count, step.rows);
                // the operation that evaluates the sort of a FILL shows its time, and a sub-query's heading does no work
                if (!step.operation.equals("Sort") && !step.operation.startsWith("Subquery")) {
                    Assert.assertEquals(plan, count < 0, step.millis < 0);
                }
                next += 2;
            }
            Assert.assertEquals(plan, expected.length, next);
            // each time is rounded adaptively (at most 0.05 ms for ms, 0.05 us for us, 5 ms for s)
            final Summary summary = summary(plan);
            Assert.assertTrue(plan, summary.cpuMillis >= 0 && summary.wallMillis >= 0);
            Assert.assertTrue(plan, summary.cpuMillis <= threads * (summary.wallMillis + 0.1) + 0.1 * steps.size());
            Assert.assertTrue(plan, time <= threads * (summary.wallMillis + 0.1) + 0.1 * steps.size());
        }
    }

    private static long count(SqlCompiler compiler, SqlExecutionContext context, String rows) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try {
            final String result = rows(compiler, context, "SELECT count() FROM (" + (rows.startsWith("SELECT") ? rows : "SELECT * FROM " + rows) + ")");
            return Long.parseLong(result.substring("count\n".length(), result.length() - 1));
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String explainAnalyze(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String plan = rows(compiler, context, "EXPLAIN ANALYZE " + sql);
        return plan.substring("QUERY PLAN\n".length());
    }

    private static Throwable failure(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        try {
            rows(compiler, context, sql);
        } catch (CairoException e) {
            return CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
        }
        throw new AssertionError(sql);
    }

    /**
     * {@code plan} without the numbers that differ between runs, and without the width they take.
     */
    private static String masked(String plan) {
        return plan
                .replaceAll("[\\d#,]+\\.[\\d#]{1,2} (?:us|ms|s)", "# ms")
                .replaceAll("Peak Mem: [\\d#,]+(?:\\.[\\d#])? (?:B|KiB|MiB|GiB|TiB|PiB|EiB)", "Peak Mem: # B")
                .replaceAll("(Partial Group By [^\\d]*\\d+ \\| +)\\d+", "$1#")
                .replaceAll(" +", " ")
                .replaceAll("-{3,}", "---");
    }

    private static double toMillis(String value, String unit) {
        final double parsed = Double.parseDouble(value.replace(",", ""));
        return switch (unit) {
            case "us" -> parsed / 1_000.0;
            case "ms" -> parsed;
            case "s" -> parsed * 1_000.0;
            default -> throw new AssertionError("unexpected time unit: " + unit);
        };
    }

    private static String plan(String sql) throws SqlException {
        final StringSink sink = new StringSink();
        printSql(sql, sink);
        return sink.toString();
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private static ObjList<Step> steps(String plan) {
        final ObjList<Step> steps = new ObjList<>();
        final Matcher matcher = ROW.matcher(plan);
        while (matcher.find()) {
            Assert.assertEquals(plan, steps.size(), Integer.parseInt(matcher.group(1)));
            steps.add(new Step(matcher.group(2), matcher.group(4).isEmpty() ? -1 : Long.parseLong(matcher.group(4).replace(",", "")),
                    matcher.group(5) == null ? -1 : toMillis(matcher.group(5), matcher.group(6))));
        }
        Assert.assertTrue(plan, steps.size() > 0);
        return steps;
    }

    private static Summary summary(String plan) {
        final Matcher matcher = SUMMARY.matcher(plan);
        Assert.assertTrue(plan, matcher.find());
        return new Summary(toMillis(matcher.group(1), matcher.group(2)), toMillis(matcher.group(3), matcher.group(4)));
    }

    private void runOnWorkers(int workers, Check check) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("DROP ALL TABLES", context);
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 10)::INT k, x, ('s' || x % 7)::SYMBOL s, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE d AS (
                        SELECT x::INT k, x n, (x * 1_900_000_000)::TIMESTAMP ts FROM long_sequence(8)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE e (k INT, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.setQueryEngine(QueryEngine.BATCH);
            check.run(compiler, context);
        }, configuration, LOG));
    }

    private interface Check {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    private record Step(String operation, long rows, double millis) {
    }

    private record Summary(double cpuMillis, double wallMillis) {
    }
}
