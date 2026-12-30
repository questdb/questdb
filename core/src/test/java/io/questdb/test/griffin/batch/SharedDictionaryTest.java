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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * The drivers of a batch execution share the dictionary of a computed SYMBOL: a query over {@code v::SYMBOL} runs on as
 * many workers as the same query over {@code v}, a VARCHAR, and returns what the legacy engine returns. A {@code #} in
 * a query stands for the computed column.
 */
public class SharedDictionaryTest extends AbstractCairoTest {
    // the texts of a row in eleven: NULL, empty, of one and of two UTF-16 units, longer than a buffer of a dictionary
    // grows by, and of a few or, for more than half the rows, of many thousand values
    private static final String TEXT = "CASE (x % 11)::INT WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN '\u00e9\u4e2d' WHEN 3 THEN '\ud83d\ude00' || (x % 7)"
            + " WHEN 4 THEN rpad('', 3_000 + (x % 5)::INT, 'xyz') ELSE 'k' || (x % 9_973) END";
    private static final int WORKERS = 4;

    @Test
    public void testAggregatesReturnComputedSymbols() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String sql : new String[]{
                    "SELECT k, first(v::SYMBOL) a, last(v::SYMBOL) b, first_not_null(v::SYMBOL) c, last_not_null(v::SYMBOL) d FROM t ORDER BY k",
                    "SELECT first(v::SYMBOL) a, last(upper(v)::SYMBOL) b, count() c FROM t",
                    "SELECT k, first('abc'::SYMBOL) a, last(NULL::SYMBOL) b FROM t ORDER BY k",
                    "SELECT k, last(v::SYMBOL) a, avg(px) b FROM (SELECT * FROM t LIMIT 30_000) ORDER BY k",
                    "SELECT id % 5_000 g, last(v::SYMBOL) a, first(y) b FROM t ORDER BY g",
                    "SELECT ts, first(v::SYMBOL) a FROM t SAMPLE BY 1h",
                    "SELECT ts, k, last(v::SYMBOL) a FROM t SAMPLE BY 1h ORDER BY ts, k",
                    "SELECT ts, k, last(v::SYMBOL) a FROM t WHERE k <> 3 OR ts > '2024-01-01T05' SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                    "SELECT h.offset / 1_000_000 o, last(u.v::SYMBOL) a, first(t.v::SYMBOL) b FROM t HORIZON JOIN u ON (k) LIST (-2s, 0s, 3s) AS h ORDER BY o"
            }) {
                final String plan = operations(compiler, context, sql);
                TestUtils.assertContains(plan, "| " + WORKERS + " |");
                TestUtils.assertNotContains(plan, "runs on one driver");
                assertLegacyRows(compiler, context, sql);
            }
            assertLegacyRows(compiler, context, "SELECT k, y, first(v::SYMBOL) a FROM t WHERE id < 5_000 GROUP BY ROLLUP(k, y) ORDER BY k, y");
            // the calls that read one SYMBOL share its column, and a column of a table needs none
            TestUtils.assertContains(explain(compiler, context, "SELECT k, first(v::SYMBOL) a, last(v::SYMBOL) b, last(y) c FROM t"),
                    "columns: [k, y, v::SYMBOL AS symbol]");
        });
    }

    @Test
    public void testAggregatesWithFilterRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT k, sum(id) FILTER (WHERE # = 'k17' OR length(#) = 2) s, count() FILTER (WHERE # IS NULL) c FROM t ORDER BY k",
                "SELECT k, sum(length(#)) s FROM t ORDER BY k"
        );
    }

    @Test
    public void testBindVariablesChangeTheTexts() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final String sql = "SELECT s, count() c, min(id) i FROM (SELECT concat(v, $1)::SYMBOL s, id FROM t) GROUP BY s ORDER BY s, i";
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "first");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (String suffix : new String[]{"first", null, "second", "first"}) {
                    context.getBindVariableService().setStr(0, suffix);
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final String expected = print(compiler, context, sql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(expected, print(factory, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDistinctRunsInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT DISTINCT s FROM (SELECT # s FROM t)",
                "SELECT DISTINCT s, k FROM (SELECT # s, k FROM t)",
                "SELECT k, min(s), max(s), first(s), last(s) FROM (SELECT k, # s FROM t) ORDER BY k",
                "SELECT k, first(#) a, last(#) b FROM t ORDER BY k"
        );
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            // the keys of a SYMBOL merge, which the texts of a VARCHAR do not
            for (String sql : new String[]{
                    "SELECT count_distinct(s) FROM (SELECT v::SYMBOL s FROM t)",
                    "SELECT k, count_distinct(v::SYMBOL) c FROM t ORDER BY k"
            }) {
                TestUtils.assertContains(operations(compiler, context, sql), "| Partial Group By | | " + WORKERS + " |");
                assertLegacyRows(compiler, context, sql);
            }
        });
    }

    @Test
    public void testDriversReadTextsWhileAnotherAddsMore() throws Exception {
        // one thread computes the SYMBOLs of a LIMIT, and the drivers of the join and of the operators after it read the
        // texts of its first batches while it adds those of the next ones, most of them new
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String source : new String[]{
                    "SELECT id, v::SYMBOL s FROM t LIMIT 30_000",
                    "SELECT id, concat(id, v)::SYMBOL s FROM t LIMIT 30_000"
            }) {
                final String join = "SELECT a.id, b.k, a.s, length(a.s) l, upper(a.s) u FROM (" + source + ") a JOIN t b ON (id)";
                TestUtils.assertContains(operations(compiler, context, join), "Hash Join | | " + WORKERS + " |");
                assertLegacyRows(compiler, context, join + " ORDER BY a.id");
                assertLegacyRows(compiler, context, "SELECT a.id, b.id bid FROM (" + source + ") a JOIN u b ON b.v = a.s WHERE b.id < 50 ORDER BY a.id, bid");
                assertLegacyRows(compiler, context, "SELECT s, count() c, sum(id) i FROM (" + source + ") GROUP BY s");
            }
        });
    }

    @Test
    public void testFiltersRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT count() FROM t WHERE length(#) = 4",
                "SELECT id, # s FROM t WHERE # IN ('k17', 'k18', '')",
                "SELECT id, s FROM (SELECT id, # s FROM t) WHERE s = 'k17' OR s IS NULL OR s LIKE 'k99%'"
        );
    }

    @Test
    public void testGroupByRunsInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT s, sum(px) p, count() c FROM (SELECT # s, px FROM t) GROUP BY s",
                "SELECT # s, sum(id) p FROM t",
                "SELECT s, k, sum(id) p FROM (SELECT # s, k, id FROM t) GROUP BY s, k",
                "SELECT s, first(px) p, last(px) q FROM (SELECT # s, px FROM t) GROUP BY s HAVING count() > 1 ORDER BY s",
                "SELECT c, count() n FROM (SELECT s, count() c FROM (SELECT # s FROM t) GROUP BY s) GROUP BY c ORDER BY c"
        );
    }

    @Test
    public void testInsertsReadTheTextsOfKeys() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(queryEngine);
                try {
                    engine.execute("CREATE TABLE copy_" + queryEngine.name() + " AS (SELECT id, v::SYMBOL s, ts FROM t) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    engine.execute("INSERT INTO copy_" + queryEngine.name() + " SELECT id, upper(v)::SYMBOL, ts + 100_000_000_000L FROM t", context);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            TestUtils.assertEquals(print(compiler, context, "copy_LEGACY"), print(compiler, context, "copy_BATCH"));
        });
    }

    @Test
    public void testJoinsRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT a.id, b.id bid, a.s, b.s bs FROM (SELECT id, # s FROM u) a JOIN (SELECT id, # s FROM u) b ON (s) WHERE a.id < 200 AND b.id < 2_000",
                "SELECT a.id, b.id bid FROM (SELECT id, # s FROM t) a JOIN (SELECT id + 7 id, # s FROM u) b ON (id) WHERE a.s != b.s",
                "SELECT a.id, b.id bid FROM (SELECT id, # s FROM t WHERE id < 500) a LEFT JOIN u b ON b.v = a.s",
                "SELECT a.id, b.id bid, a.s FROM (SELECT id, # s, ts FROM t) a ASOF JOIN u b ON b.v = a.s"
        );
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String sql : new String[]{
                    "SELECT t.id, min(#) a, max(#) b, first(#) c, last(#) d, count(#) e FROM t WINDOW JOIN u ON (k) RANGE BETWEEN 20 SECONDS PRECEDING AND 20 SECONDS FOLLOWING",
                    "SELECT t.id, sum(length(#)) a FROM t WINDOW JOIN u ON (k) RANGE BETWEEN 20 SECONDS PRECEDING AND 20 SECONDS FOLLOWING",
                    "SELECT h.offset / 1_000_000 o, min(#) a, last(#) b, count_distinct(#) c FROM t HORIZON JOIN u ON (k) LIST (-2s, 0s, 3s) AS h ORDER BY o"
            }) {
                assertLegacyRows(compiler, context, sql.replace("#", "u.v::SYMBOL"));
                assertLegacyRows(compiler, context, sql.replace("#", "upper(u.v)::SYMBOL"));
            }
        });
    }

    @Test
    public void testMemoryLimitFailsTheQueryAlone() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final String sql = "SELECT s, count() c FROM (SELECT v::SYMBOL s FROM t) GROUP BY s ORDER BY s";
            final String[] expected = new String[1];
            withQueryEngine(QueryEngine.LEGACY, context, () -> expected[0] = print(compiler, context, sql));
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{1_024, 64 * 1_024, 512 * 1_024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                            Assert.fail("expected the memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(context.getMemoryTracker());
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        TestUtils.assertEquals(expected[0], print(factory, context));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testNewRowsBringNewTexts() throws Exception {
        // a compiled query reads the texts of each execution alone, first those of no row
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            engine.execute("CREATE TABLE e AS (SELECT v, s, ts FROM t WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT s, count() c FROM (SELECT v::SYMBOL s FROM e UNION ALL SELECT s::SYMBOL FROM e) GROUP BY s ORDER BY s";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                TestUtils.assertEquals("s\tc\n", print(factory, context).replaceAll(":[A-Z]+", ""));
                for (String rows : new String[]{
                        "SELECT v, s, ts FROM t",
                        "SELECT 'new' || x, 'new' || x, timestamp_sequence('2024-02-01', 1_000) FROM long_sequence(20_000)",
                        "SELECT 'new' || -x, 'k1', timestamp_sequence('2024-03-01', 1_000) FROM long_sequence(3_000)"
                }) {
                    context.setQueryEngine(QueryEngine.LEGACY);
                    engine.execute("INSERT INTO e " + rows, context);
                    final String expected = print(compiler, context, sql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(expected, print(factory, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T06'", context);
            for (String sql : new String[]{
                    "SELECT s, sum(id) p FROM (SELECT # s, id FROM t) GROUP BY s ORDER BY s",
                    "SELECT id, # s FROM t UNION ALL SELECT id, # FROM u",
            }) {
                assertPlanOfVarchar(compiler, context, sql);
            }
        });
    }

    @Test
    public void testProjectionRunsInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, # s FROM t",
                "SELECT id, # a, upper(#) b, #::STRING c, length(#) d, # || '!' e, # = 'k1' f FROM t",
                "SELECT id, # s FROM t WHERE id % 3 = 0 LIMIT 100",
                "SELECT id, # s FROM t LIMIT -100"
        );
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            // every type casts to SYMBOL in the drivers, and functions of SYMBOLs may return one
            for (String symbol : new String[]{"id::SYMBOL", "px::SYMBOL", "ts::SYMBOL", "s::SYMBOL", "y::STRING::SYMBOL", "(id % 2 = 0)::SYMBOL", "upper(y)::SYMBOL",
                    "'constant'::SYMBOL", "NULL::SYMBOL", "CASE WHEN id % 3 = 0 THEN y ELSE v::SYMBOL END", "coalesce(v::SYMBOL, y)"}) {
                final String sql = "SELECT id, " + symbol + " z FROM t";
                TestUtils.assertNotContains(operations(compiler, context, sql), "Projection");
                assertLegacyRows(compiler, context, sql);
            }
        });
    }

    @Test
    public void testSampleByAndLatestOnRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT ts, s, sum(id) p FROM (SELECT ts, # s, id FROM t) TIMESTAMP(ts) SAMPLE BY 1h",
                "SELECT ts, s, sum(px) p FROM (SELECT ts, # s, px FROM t) SAMPLE BY 1h ORDER BY ts, s",
                "SELECT id, s FROM (SELECT id, # s, ts FROM t) TIMESTAMP(ts) LATEST ON ts PARTITION BY s"
        );
    }

    @Test
    public void testSetOperationsRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, # s FROM t UNION ALL SELECT id, # FROM u",
                "SELECT id, ts, # s FROM t UNION ALL SELECT id, ts, # FROM u ORDER BY ts",
                "SELECT # s FROM t UNION SELECT # FROM u",
                "SELECT # s FROM t EXCEPT SELECT # FROM u",
                "SELECT # s FROM u INTERSECT SELECT # FROM t",
                "SELECT s, count() c FROM (SELECT # s FROM t UNION ALL SELECT # FROM u) GROUP BY s",
                "SELECT s, count() c FROM (SELECT # s FROM t UNION SELECT # FROM u) GROUP BY s"
        );
    }

    @Test
    public void testSetOperationsShareDictionariesAcrossChains() throws Exception {
        // the branches bring SYMBOLs of two tables and of two casts, and texts that they share, that one alone has, and
        // that a cast repeats
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String sql : new String[]{
                    "SELECT y FROM t UNION ALL SELECT y FROM u UNION ALL SELECT v::SYMBOL FROM u UNION ALL SELECT 'k1'::SYMBOL FROM u",
                    "SELECT y FROM t UNION SELECT y FROM u UNION SELECT v::SYMBOL FROM u UNION ALL SELECT s::SYMBOL FROM u",
                    "SELECT y FROM t UNION ALL (SELECT y FROM u UNION SELECT v::SYMBOL FROM u)",
                    "SELECT y FROM t UNION ALL SELECT v FROM u",
                    "SELECT y a, v::SYMBOL b FROM t UNION SELECT v::SYMBOL, y FROM u",
                    "SELECT y, y z FROM t UNION SELECT y, v::SYMBOL FROM u",
                    "SELECT y, id FROM t UNION ALL SELECT y, id::LONG FROM u",
                    "SELECT y FROM (SELECT y FROM t UNION ALL SELECT y FROM u) WHERE y = 'y3' OR y IS NULL",
                    "SELECT a.y, b.id FROM (SELECT y FROM t UNION SELECT y FROM u) a JOIN u b ON (y)",
                    "SELECT count() FROM (SELECT y a, v::SYMBOL b FROM t UNION ALL SELECT y, y FROM u) WHERE a = b",
                    "SELECT y FROM t EXCEPT SELECT v::SYMBOL FROM u",
                    "SELECT y FROM t UNION SELECT y FROM u EXCEPT SELECT 'y3'::SYMBOL FROM u",
                    "SELECT y FROM (SELECT y FROM t UNION ALL SELECT y FROM u) ORDER BY y LIMIT 50"
            }) {
                assertLegacyRows(compiler, context, sql);
            }
            // the GROUP BY of a UNION compares keys, not texts, where the next operation of the chain goes on with its rows
            TestUtils.assertNotContains(explain(compiler, context, "SELECT y FROM t UNION SELECT y FROM u UNION ALL SELECT v::SYMBOL FROM u"), "::STRING");
            TestUtils.assertNotContains(explain(compiler, context, "SELECT y FROM t UNION ALL (SELECT y FROM u UNION SELECT v::SYMBOL FROM u)"), "::STRING");
            // GROUP BY over UNION ALL of scans aggregates in the drivers of the scans, as over a VARCHAR
            final String sql = "SELECT $, count() c, sum(id) i FROM (SELECT $, id FROM t UNION ALL SELECT $, id FROM u UNION ALL SELECT $, id FROM t WHERE id > 9) GROUP BY $";
            Assert.assertEquals(operations(compiler, context, sql.replace("$", "v")), operations(compiler, context, sql.replace("$", "y")));
            assertLegacyRows(compiler, context, sql.replace("$", "y"));
        });
    }

    @Test
    public void testSortReadsTheTextsOfKeys() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, s FROM (SELECT id, # s FROM t) ORDER BY s, id",
                "SELECT id, s FROM (SELECT id, # s FROM t) ORDER BY s DESC, id LIMIT 100"
        );
    }

    @Test
    public void testSubqueryOfSymbolsKeepsItsValues() throws Exception {
        // IN over a sub-query stays an expression of a SYMBOL, a column of a table included, and joins for a VARCHAR
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            assertLegacyRows(compiler, context, "SELECT id, s FROM (SELECT id, v::SYMBOL s FROM t) WHERE s IN (SELECT v::SYMBOL FROM u WHERE id < 50)");
            assertLegacyRows(compiler, context, "SELECT id, s FROM (SELECT id, v::SYMBOL s FROM t) WHERE s NOT IN (SELECT y FROM u)");
        });
    }

    @Test
    public void testWindowsRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, s, row_number() OVER (PARTITION BY s ORDER BY id) r FROM (SELECT id, # s FROM t)",
                "SELECT id, s, sum(px) OVER (PARTITION BY s ORDER BY ts) r FROM (SELECT id, # s, px, ts FROM t)",
                "SELECT id, s, count() OVER (PARTITION BY s) c FROM (SELECT id, # s FROM t)"
        );
    }

    /**
     * Asserts that batch returns the rows that legacy returns, in its order if {@code sql} asks for one, in two executions.
     */
    private static void assertLegacyRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final boolean isJoined = sql.contains(" JOIN ") && !sql.contains("ASOF JOIN");
        final boolean isOrdered = sql.contains("ORDER BY") || !isJoined && !sql.contains("DISTINCT") && !sql.contains("GROUP BY") && !sql.contains("SAMPLE BY") && !sql.contains("sum(")
                && !sql.matches(".* (UNION|EXCEPT|INTERSECT) SELECT .*");
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.LEGACY);
            final String expected = print(compiler, context, sql);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    final String actual = print(factory, context);
                    TestUtils.assertEquals(sql, isOrdered ? expected : sorted(expected), isOrdered ? actual : sorted(actual));
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertPlanOfVarchar(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        for (String column : new String[]{"v", "upper(v)"}) {
            final String query = sql.replace("#", column + "::SYMBOL");
            final String plan = operations(compiler, context, sql.replace("#", column.equals("v") ? "lower(v)" : column));
            TestUtils.assertContains(plan, "| " + WORKERS + " |");
            Assert.assertEquals(query, plan, operations(compiler, context, query));
            assertLegacyRows(compiler, context, query);
        }
    }

    private static void assertPlansOfVarchar(String... queries) throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String sql : queries) {
                assertPlanOfVarchar(compiler, context, sql);
            }
        });
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        for (String table : new String[]{"t", "u"}) {
            final boolean isLarge = table.equals("t");
            engine.execute("DROP TABLE IF EXISTS " + table, context);
            engine.execute("CREATE TABLE " + table + " AS (SELECT x::INT id, (x % 7)::INT k, (" + TEXT + ")::VARCHAR v, (" + TEXT + ")::STRING s,"
                    + " (CASE WHEN x % 13 = 0 THEN NULL ELSE 'y' || (x % " + (isLarge ? 1_000 : 1_100) + ") END)::SYMBOL y, (x % 9)::DOUBLE px,"
                    + " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(" + (isLarge ? 40_000 : 9_000) + ")) TIMESTAMP(ts) PARTITION BY HOUR", context);
        }
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            return print(compiler, context, "EXPLAIN " + sql);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * The operations of the plan of batch, with their tables and workers, and the reasons for one worker. Leaves out the
     * projections of the drivers, as the branches of a UNION have one more for the keys of their SYMBOLs.
     */
    private static String operations(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringBuilder operations = new StringBuilder();
        for (String line : explain(compiler, context, sql).split("\n")) {
            if (line.startsWith("|") && !line.matches(".*Projection .* " + WORKERS + " \\|.*")) {
                // without the number of the operation, optional segment column, and the branches of the tree
                operations.append(line.replaceAll("^\\|[^|]*\\|(?:\\s*(?:Seg|S\\d+)\\s*\\|)?[^A-Z]*", "| ").replaceAll(" +", " ")).append('\n');
            } else if (line.contains("runs on one driver")) {
                operations.append(line.replaceAll(".*(runs on one driver)", "$1")).append('\n');
            }
        }
        return operations.toString();
    }

    private static String print(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, true);
        }
        return sink.toString();
    }

    private static String print(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return print(factory, context);
        }
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("shared-dictionary", WORKERS, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), runnable, configuration, LOG));
    }

    private static String sorted(String rows) {
        final String[] lines = rows.split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }
}
