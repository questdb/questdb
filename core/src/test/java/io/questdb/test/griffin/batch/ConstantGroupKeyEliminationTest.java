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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies batch-only Constant GROUP BY Key Elimination across folded constants, subquery/CTE
 * constant columns, bind variables, runtime-fallible bind functions, Constness.ROW side-effecting
 * functions, empty-table semantics, HAVING/ORDER BY/LIMIT/window/CTE contexts, all key column
 * types, special floating-point values, WAL/Parquet partitions, and safety exclusions (volatile,
 * now(), LEFT JOIN nullable constants, UNION ALL, GROUPING SETS/ROLLUP/CUBE, SAMPLE BY).
 */
public class ConstantGroupKeyEliminationTest extends AbstractCairoTest {

    @Test
    public void testAllConstantKeysPreserveEmptyTableSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_t (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE nonempty_t (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO nonempty_t VALUES
                        (1, 10, '2024-01-01T00:00:00.000000Z'),
                        (2, 20, '2024-01-01T01:00:00.000000Z'),
                        (1, 30, '2024-01-01T02:00:00.000000Z')
                    """);

            // Empty table with all-constant GROUP BY must return 0 rows (not 1 row like ungrouped).
            final ObjList<String> emptyQueries = new ObjList<>();
            emptyQueries.add("SELECT 1 AS a, 2 AS b, count(*) AS c FROM empty_t GROUP BY 1, 2");
            emptyQueries.add("SELECT upper('a') AS k1, lower('B') AS k2, count(*) AS c FROM empty_t GROUP BY 1, 2");
            emptyQueries.add("SELECT c1, c2, count(*) AS c FROM (SELECT 'wide_text' AS c1, 1::INT AS c2, v FROM empty_t) GROUP BY c1, c2");
            emptyQueries.add("SELECT c1, c2, count(*) AS c FROM (SELECT NULL AS c1, NULL AS c2, v FROM empty_t) GROUP BY c1, c2");
            emptyQueries.add("SELECT c1, c2, count(*) AS c FROM (SELECT 's1'::SYMBOL AS c1, 's2'::SYMBOL AS c2, v FROM empty_t) GROUP BY c1, c2");
            emptyQueries.add("SELECT upper('a') AS k1, k, count(*) AS c FROM empty_t GROUP BY 1, k");
            emptyQueries.add("SELECT upper('a') AS k1, lower('B') AS k2 FROM empty_t GROUP BY 1, 2");
            for (int i = 0, n = emptyQueries.size(); i < n; i++) {
                final String sql = emptyQueries.getQuick(i);
                assertBatchAndLegacyMatch(sql);
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink rows = new StringSink();
                    printSql(sql, rows);
                    // Only header line, 0 data rows.
                    Assert.assertEquals("expected 0 data rows for " + sql, 1, rows.toString().lines().count());
                });
            }

            // Two-pass cursor verification on empty all-constant GROUP BY.
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(
                    "SELECT upper('a') AS k1, lower('B') AS k2, count(*) AS c FROM empty_t GROUP BY 1, 2"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k1\tk2\tc\n"));

            // Contrast: ungrouped aggregate on empty table returns 1 row.
            assertBatchAndLegacyMatch("SELECT 1 AS a, count(*) AS c FROM empty_t");
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery("SELECT 1 AS a, count(*) AS c FROM empty_t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            a\tc
                            1\t0
                            """));

            // Non-empty table with all-constant keys returns 1 row and retains only the cheapest constant key (INT over STRING/SYMBOL, UUID over VARCHAR).
            final String allConstSubquery = "SELECT c1, c2, sum(v) AS s, count(*) AS c FROM (SELECT 'wide_text' AS c1, 7::INT AS c2, v FROM nonempty_t) GROUP BY c1, c2";
            assertBatchAndLegacyMatch(allConstSubquery);
            final String plan = explainBatch(allConstSubquery);
            TestUtils.assertContains(plan, "keys: [7 AS c2]");
            Assert.assertFalse("expected wide constant key to be eliminated:\n" + plan, plan.contains("keys: ['wide_text'"));
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(allConstSubquery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            c1\tc2\ts\tc
                            wide_text\t7\t60\t3
                            """));

            final String symVsInt = "SELECT c1, c2, sum(v) AS s FROM (SELECT 'sym'::SYMBOL AS c1, 7::INT AS c2, v FROM nonempty_t) GROUP BY c1, c2";
            assertBatchAndLegacyMatch(symVsInt);
            TestUtils.assertContains(explainBatch(symVsInt), "keys: [7 AS c2]");

            final String uuidVsVarchar = "SELECT c1, c2, sum(v) AS s FROM (SELECT 'wide'::VARCHAR AS c1, '11111111-2222-3333-4444-555555555555'::UUID AS c2, v FROM nonempty_t) GROUP BY c1, c2";
            assertBatchAndLegacyMatch(uuidVsVarchar);
            TestUtils.assertContains(explainBatch(uuidVsVarchar), "keys: [UUID constant AS c2]");

            // All-constant NULL and SYMBOL keys on non-empty table.
            final String allNullConst = "SELECT c1, c2, sum(v) AS s, count(*) AS c FROM (SELECT NULL AS c1, NULL AS c2, v FROM nonempty_t) GROUP BY c1, c2";
            assertBatchAndLegacyMatch(allNullConst);
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(allNullConst)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            c1\tc2\ts\tc
                            null\tnull\t60\t3
                            """));

            final String allSymbolConst = "SELECT c1, c2, sum(v) AS s, count(*) AS c FROM (SELECT 's1'::SYMBOL AS c1, 's2'::SYMBOL AS c2, v FROM nonempty_t) GROUP BY c1, c2";
            assertBatchAndLegacyMatch(allSymbolConst);
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(allSymbolConst)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            c1\tc2\ts\tc
                            s1\ts2\t60\t3
                            """));

            // All-constant bind variables ($1, $2): retains cheaper INT ($2) over VARCHAR ($1),
            // preserves 0 rows on empty table, and updates values on factory reuse.
            final String allBindNonEmpty = "SELECT c1, c2, sum(v) AS s, count(*) AS c FROM (SELECT $1 AS c1, $2 AS c2, v FROM nonempty_t) GROUP BY c1, c2";
            final String allBindEmpty = "SELECT c1, c2, sum(v) AS s, count(*) AS c FROM (SELECT $1 AS c1, $2 AS c2, v FROM empty_t) GROUP BY c1, c2";
            bindVariableService.clear();
            bindVariableService.setVarchar(0, new Utf8String("alpha"));
            bindVariableService.setInt(1, 10);
            try {
                final String allBindPlan = explainBatch(allBindNonEmpty);
                TestUtils.assertContains(allBindPlan, "keys: [$2 AS c2]");
                assertBatchAndLegacyMatch(allBindEmpty);
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink emptyRows = new StringSink();
                    printSql(allBindEmpty, emptyRows);
                    Assert.assertEquals("expected 0 data rows for all-bind empty table", 1, emptyRows.toString().lines().count());
                });

                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (SqlCompiler compiler = engine.getSqlCompiler();
                         RecordCursorFactory factory = compiler.compile(allBindNonEmpty, sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertEquals("c1\tc2\ts\tc\nalpha\t10\t60\t3\n", printFactory(factory, sqlExecutionContext));
                        bindVariableService.setVarchar(0, new Utf8String("beta"));
                        bindVariableService.setInt(1, 20);
                        TestUtils.assertEquals("c1\tc2\ts\tc\nbeta\t20\t60\t3\n", printFactory(factory, sqlExecutionContext));
                        bindVariableService.setVarchar(0, null);
                        bindVariableService.setInt(1, Numbers.INT_NULL);
                        TestUtils.assertEquals("c1\tc2\ts\tc\n\tnull\t60\t3\n", printFactory(factory, sqlExecutionContext));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            } finally {
                bindVariableService.clear();
            }

            final String allConstFuncs = "SELECT upper('a') AS k1, lower('B') AS k2, sum(v) AS s FROM nonempty_t GROUP BY 1, 2";
            assertBatchAndLegacyMatch(allConstFuncs);
            final String funcPlan = explainBatch(allConstFuncs);
            TestUtils.assertContains(funcPlan, "keys: ['A' AS k1]");
            Assert.assertFalse("expected second constant key to be eliminated:\n" + funcPlan, funcPlan.contains("keys: ['A' AS k1, 'b'"));

            // Zero-aggregate all-constant GROUP BY on non-empty table returns 1 row.
            final String distinctAllConst = "SELECT upper('a') AS k1, lower('B') AS k2 FROM nonempty_t GROUP BY 1, 2";
            assertBatchAndLegacyMatch(distinctAllConst);
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(distinctAllConst)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k1\tk2
                            A\tb
                            """));
        });
    }

    @Test
    public void testAllNullColumnAndConstantKeyTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, null_col VARCHAR, v LONG)");
            execute("INSERT INTO t VALUES (1, NULL, 10), (2, NULL, 20), (1, NULL, 30)");

            // All-NULL non-constant column with constant key produces 1 group (const, NULL, count).
            final String allNullSql = "SELECT upper('a') AS tag, null_col, count(*) AS c, sum(v) AS s FROM t GROUP BY 1, null_col";
            assertBatchAndLegacyMatch(allNullSql);
            final String allNullPlan = explainBatch(allNullSql);
            TestUtils.assertContains(allNullPlan, "keys: [null_col]");
            Assert.assertFalse(allNullPlan, allNullPlan.contains("keys: ['A', null_col]"));
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(allNullSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            tag\tnull_col\tc\ts
                            A\t\t3\t60
                            """));

            // Every constant key type and special floating-point value traced from a subquery projection.
            final ObjList<String> typedConstants = new ObjList<>();
            typedConstants.add("true");
            typedConstants.add("1::BYTE");
            typedConstants.add("2::SHORT");
            typedConstants.add("3::INT");
            typedConstants.add("4::LONG");
            typedConstants.add("1.5::FLOAT");
            typedConstants.add("-0.0::FLOAT");
            typedConstants.add("NaN::FLOAT");
            typedConstants.add("'Infinity'::FLOAT");
            typedConstants.add("'-Infinity'::FLOAT");
            typedConstants.add("2.5::DOUBLE");
            typedConstants.add("-0.0::DOUBLE");
            typedConstants.add("NaN::DOUBLE");
            typedConstants.add("'Infinity'::DOUBLE");
            typedConstants.add("'-Infinity'::DOUBLE");
            typedConstants.add("'z'::CHAR");
            typedConstants.add("'hello'::STRING");
            typedConstants.add("'world'::VARCHAR");
            typedConstants.add("'sym_val'::SYMBOL");
            typedConstants.add("'2024-01-01'::DATE");
            typedConstants.add("'2024-01-01T00:00:00.000000Z'::TIMESTAMP");
            typedConstants.add("'2024-01-01T00:00:00.000000001Z'::TIMESTAMP_NS");
            typedConstants.add("'11111111-2222-3333-4444-555555555555'::UUID");
            typedConstants.add("'127.0.0.1'::IPv4");
            typedConstants.add("'u33db8'::GEOHASH(6c)");
            typedConstants.add("0x01::LONG256");
            typedConstants.add("12.34m");
            typedConstants.add("12345678901234567890.12m");
            typedConstants.add("1234567890123456789012345678901234567890.12m");
            typedConstants.add("NULL");
            typedConstants.add("NULL::INT");
            typedConstants.add("NULL::VARCHAR");
            typedConstants.add("NULL::SYMBOL");
            typedConstants.add("NULL::BINARY");
            for (int i = 0, n = typedConstants.size(); i < n; i++) {
                final String expr = typedConstants.getQuick(i);
                final String sql = "SELECT c, k, sum(v) AS s FROM (SELECT " + expr + " AS c, k, v FROM t) GROUP BY c, k ORDER BY k";
                assertBatchAndLegacyMatch(sql);
                final String plan = explainBatch(sql);
                TestUtils.assertContains(plan, "keys: [k]");
                Assert.assertFalse("expected constant key " + expr + " to be eliminated:\n" + plan, plan.contains("keys: [c, k]"));
            }

            // Unfolded array cast NULL::DOUBLE[] has no infallible native lowering and stays safely un-eliminated.
            final String nullArraySql = "SELECT c, k, sum(v) AS s FROM (SELECT NULL::DOUBLE[] AS c, k, v FROM t) GROUP BY c, k ORDER BY k";
            assertBatchAndLegacyMatch(nullArraySql);
            TestUtils.assertContains(explainBatch(nullArraySql), "keys: [c, k]");
        });
    }

    @Test
    public void testBindVariableConstantKeyReuseAndFallibility() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hits (url VARCHAR, v LONG)");
            execute("INSERT INTO hits VALUES ('a', 1), ('a', 2), ('b', 3)");

            // Direct bind variable and pure infallible function over bind variable compiled once and executed
            // with different values (including NULL).
            final ObjList<String> bindQueries = new ObjList<>();
            bindQueries.add("SELECT $1 AS tag, url, count(*) AS c FROM hits GROUP BY 1, url ORDER BY url");
            bindQueries.add("SELECT tag, url, count(*) AS c FROM (SELECT $1 AS tag, url FROM hits) GROUP BY tag, url ORDER BY url");
            bindQueries.add("SELECT tag, url, count(*) AS c FROM (SELECT upper($1) AS tag, url FROM hits) GROUP BY tag, url ORDER BY url");
            for (int i = 0, n = bindQueries.size(); i < n; i++) {
                final String sql = bindQueries.getQuick(i);
                bindVariableService.clear();
                bindVariableService.setVarchar(0, new Utf8String("first"));
                final String plan = explainBatch(sql);
                TestUtils.assertContains(plan, "keys: [url]");
                Assert.assertFalse("expected bind constant key eliminated:\n" + plan, plan.contains("keys: [tag, url]"));

                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (SqlCompiler compiler = engine.getSqlCompiler();
                         RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        final StringSink firstBatch = printFactory(factory, sqlExecutionContext);
                        bindVariableService.setVarchar(0, new Utf8String("second"));
                        final StringSink secondBatch = printFactory(factory, sqlExecutionContext);
                        bindVariableService.setVarchar(0, null);
                        final StringSink nullBatch = printFactory(factory, sqlExecutionContext);

                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        bindVariableService.setVarchar(0, new Utf8String("first"));
                        final StringSink firstLegacy = new StringSink();
                        printSql(sql, firstLegacy);
                        bindVariableService.setVarchar(0, new Utf8String("second"));
                        final StringSink secondLegacy = new StringSink();
                        printSql(sql, secondLegacy);
                        bindVariableService.setVarchar(0, null);
                        final StringSink nullLegacy = new StringSink();
                        printSql(sql, nullLegacy);

                        TestUtils.assertEquals(firstLegacy, firstBatch);
                        TestUtils.assertEquals(secondLegacy, secondBatch);
                        TestUtils.assertEquals(nullLegacy, nullBatch);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                    bindVariableService.clear();
                }
            }

            // Fallible implicit cast over a bind variable (CHAR '\0' < 9 throws ImplicitCastException)
            // must NOT be eliminated and dropped when unselected.
            bindVariableService.clear();
            bindVariableService.setChar(0, '\0');
            try {
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final String fallibleSql = "SELECT url, count(*) AS c FROM (SELECT ($1 < 9) AS k, url FROM hits) GROUP BY k, url ORDER BY url";
                    Assert.assertThrows(ImplicitCastException.class, () -> {
                        final StringSink sink = new StringSink();
                        printSql(fallibleSql, sink);
                    });
                });
            } finally {
                bindVariableService.clear();
            }

            // Runtime-fallible functions validating bind arguments in init()/execution must NOT be eliminated
            // (otherwise ColumnPruning drops an unselected grouping key and hides the runtime error).
            assertRuntimeFallibleBindKeyNotEliminated(
                    "SELECT url, count(*) AS c FROM (SELECT split_part('a,b', ',', $1) AS k, url FROM hits) GROUP BY k, url ORDER BY url",
                    () -> bindVariableService.setInt(0, 1),
                    () -> bindVariableService.setInt(0, 0)
            );
            assertRuntimeFallibleBindKeyNotEliminated(
                    "SELECT url, count(*) AS c FROM (SELECT ('abc' ~ $1) AS k, url FROM hits) GROUP BY k, url ORDER BY url",
                    () -> bindVariableService.setStr(0, "a.*"),
                    () -> bindVariableService.setStr(0, "[")
            );
            assertRuntimeFallibleBindKeyNotEliminated(
                    "SELECT url, count(*) AS c FROM (SELECT to_timezone('2024-01-01T00:00:00.000000Z'::TIMESTAMP, $1) AS k, url FROM hits) GROUP BY k, url ORDER BY url",
                    () -> bindVariableService.setStr(0, "UTC"),
                    () -> bindVariableService.setStr(0, "Not/A_Real_Zone")
            );
            assertRuntimeFallibleBindKeyNotEliminated(
                    "SELECT url, count(*) AS c FROM (SELECT to_timezone('2024-01-01T00:00:00.000000Z'::TIMESTAMP, $1) AS k, url FROM hits) GROUP BY k, url ORDER BY url",
                    () -> bindVariableService.setStr(0, "UTC"),
                    () -> bindVariableService.setStr(0, null)
            );
            assertRuntimeFallibleBindKeyNotEliminated(
                    "SELECT url, count(*) AS c FROM (SELECT from_base64($1) AS k, url FROM hits) GROUP BY k, url ORDER BY url",
                    () -> bindVariableService.setStr(0, "YWJj"),
                    () -> bindVariableService.setStr(0, "!!!")
            );
        });
    }

    @Test
    public void testClickBenchQ35AndLiteralConstantKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hits (URL STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO hits VALUES ('abc', 0), ('abc', 1), ('def', 2), ('ghi', 3)");
            drainWalQueue();

            final ObjList<String> queries = new ObjList<>();
            queries.add("SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC, URL LIMIT 10");
            queries.add("SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY URL, 1 ORDER BY c DESC, URL LIMIT 10");
            queries.add("SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, 2 ORDER BY c DESC, URL LIMIT 10");
            queries.add("SELECT 'a' AS tag, URL, NULL AS n, COUNT(*) AS c FROM hits GROUP BY 'a', URL, NULL ORDER BY c DESC, URL");
            for (int i = 0, n = queries.size(); i < n; i++) {
                final String sql = queries.getQuick(i);
                assertBatchAndLegacyMatch(sql);
                final String plan = explainBatch(sql);
                TestUtils.assertContains(plan, "keys: [URL]");
            }

            // Two-pass cursor verification for ClickBench Q35 shape.
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(
                    "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC, URL LIMIT 10"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            1\tURL\tc
                            1\tabc\t2
                            1\tdef\t1
                            1\tghi\t1
                            """));
        });
    }

    @Test
    public void testFoldedConstantFunctionKeysEliminatedInBatchOnly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hits (url VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO hits VALUES
                        ('a', 10, '2024-01-01T00:00:00.000000Z'),
                        ('a', 20, '2024-01-01T01:00:00.000000Z'),
                        ('b', 30, '2024-01-01T02:00:00.000000Z'),
                        ('c', 40, '2024-01-02T00:00:00.000000Z')
                    """);

            final ObjList<String> queries = new ObjList<>();
            queries.add("SELECT upper('abc') AS k, url, count(*) AS c FROM hits GROUP BY upper('abc'), url ORDER BY c DESC, url");
            queries.add("SELECT coalesce(NULL, 42) AS k, url, sum(v) AS s FROM hits GROUP BY 1, url ORDER BY url");
            queries.add("SELECT CASE WHEN true THEN 'x' ELSE 'y' END AS k, url, count(*) AS c FROM hits GROUP BY 1, url ORDER BY url");
            queries.add("SELECT 1 + length('hello') AS k, url, count(*) AS c FROM hits GROUP BY url, 1 ORDER BY url");
            queries.add("SELECT upper('a') AS k1, url, coalesce(NULL::INT, NULL::INT) AS k2, lower('B') AS k3, count(*) AS c FROM hits GROUP BY 1, 2, 3, 4 ORDER BY url");
            queries.add("SELECT CASE WHEN false THEN 'never' END AS k, url, count(*) AS c FROM hits GROUP BY 1, url ORDER BY url");
            for (int i = 0, n = queries.size(); i < n; i++) {
                final String sql = queries.getQuick(i);
                assertBatchAndLegacyMatch(sql);
                final String batchPlan = explainBatch(sql);
                TestUtils.assertContains(batchPlan, "keys: [url]");
                Assert.assertFalse("expected constant key eliminated in batch:\n" + batchPlan, batchPlan.contains("keys: ['ABC'"));
                Assert.assertFalse("expected constant key eliminated in batch:\n" + batchPlan, batchPlan.contains("keys: [42"));
                Assert.assertFalse("expected constant key eliminated in batch:\n" + batchPlan, batchPlan.contains("keys: ['x'"));
                Assert.assertFalse("expected constant key eliminated in batch:\n" + batchPlan, batchPlan.contains("keys: [url, 6]"));
                Assert.assertFalse("expected constant key eliminated in batch:\n" + batchPlan, batchPlan.contains("keys: ['A'"));
            }

            // Two-pass cursor verification on multi-constant elimination.
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(
                    "SELECT upper('a') AS k1, url, coalesce(NULL::INT, NULL::INT) AS k2, lower('B') AS k3, count(*) AS c FROM hits GROUP BY 1, 2, 3, 4 ORDER BY url"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k1\turl\tk2\tk3\tc
                            A\ta\tnull\tb\t2
                            A\tb\tnull\tb\t1
                            A\tc\tnull\tb\t1
                            """));

            // Confirm LEGACY plan is untouched (still retains the folded constant key).
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(
                    "SELECT upper('abc') AS k, url, count(*) AS c FROM hits GROUP BY upper('abc'), url ORDER BY url"
            ).noLeakCheck().assertsPlanContaining("keys: [upper,url]"));
        });
    }

    @Test
    public void testHavingOrderByLimitWindowDistinctAndCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hits (grp INT, url VARCHAR, v LONG)");
            execute("INSERT INTO hits VALUES (1, 'a', 10), (1, 'a', 20), (1, 'a', 10), (2, 'b', 30), (3, 'c', 40)");

            // HAVING referencing the eliminated constant key (always true, always false, AND, OR).
            final ObjList<String> havingQueries = new ObjList<>();
            havingQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url HAVING k = 'A' ORDER BY url");
            havingQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url HAVING k = 'B' ORDER BY url");
            havingQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url HAVING k = 'A' AND count(*) > 1 ORDER BY url");
            havingQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url HAVING k = 'B' OR count(*) > 1 ORDER BY url");
            havingQueries.add("SELECT c, url, count(*) AS cnt FROM (SELECT 'x' AS c, url FROM hits) GROUP BY c, url HAVING c = 'x' AND count(*) >= 1 ORDER BY url");
            for (int i = 0, n = havingQueries.size(); i < n; i++) {
                final String sql = havingQueries.getQuick(i);
                assertBatchAndLegacyMatch(sql);
                final String plan = explainBatch(sql);
                TestUtils.assertContains(plan, "keys: [url]");
            }

            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(
                    "SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url HAVING k = 'A' AND count(*) > 1 ORDER BY url"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\turl\tc
                            A\ta\t3
                            """));

            // ORDER BY referencing the eliminated constant key, positive LIMIT, and negative LIMIT.
            final ObjList<String> orderQueries = new ObjList<>();
            orderQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url ORDER BY k, c DESC, url");
            orderQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url ORDER BY k DESC, url ASC LIMIT 2");
            orderQueries.add("SELECT upper('a') AS k, url, count(*) AS c FROM hits GROUP BY 1, url ORDER BY k, url LIMIT -2");
            orderQueries.add("SELECT upper('a') AS k, concat(upper('a'), ':', url) AS tagged, count(*) AS c FROM hits GROUP BY 1, url ORDER BY url");
            for (int i = 0, n = orderQueries.size(); i < n; i++) {
                final String sql = orderQueries.getQuick(i);
                assertBatchAndLegacyMatch(sql);
                final String plan = explainBatch(sql);
                TestUtils.assertContains(plan, "keys: [url]");
            }

            // Window function over aggregate with eliminated constant key.
            final String windowSql = "SELECT upper('a') AS k, url, sum(v) AS s, rank() OVER (ORDER BY sum(v) DESC) AS r FROM hits GROUP BY 1, 2 ORDER BY r, url";
            assertBatchAndLegacyMatch(windowSql);
            TestUtils.assertContains(explainBatch(windowSql), "keys: [url]");

            // DISTINCT with constant key.
            final String distinctSql = "SELECT DISTINCT upper('a') AS k, url FROM hits ORDER BY url";
            assertBatchAndLegacyMatch(distinctSql);

            // Eliminating the constant key unlocks single-stage radix GROUP BY + COUNT(DISTINCT) over fixed-width key grp.
            final String distinctAggSql = "SELECT upper('a') AS k, grp, count_distinct(v) AS d FROM hits GROUP BY 1, grp ORDER BY grp";
            assertBatchAndLegacyMatch(distinctAggSql);
            final String distinctAggPlan = explainBatch(distinctAggSql);
            TestUtils.assertContains(distinctAggPlan, "keys: [grp]");
            Assert.assertFalse("expected single-stage count_distinct after eliminating constant key:\n" + distinctAggPlan,
                    distinctAggPlan.contains("distinct_arg"));
        });
    }

    @Test
    public void testNonConstantAndSpecialAggregatesNotEliminated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, v LONG)");
            execute("""
                    INSERT INTO a VALUES
                        (1, 10, '2024-01-01T00:00:00.000000Z'),
                        (2, 20, '2024-01-01T01:00:00.000000Z'),
                        (3, 30, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("INSERT INTO b VALUES (1, 100), (2, 200)");

            // Clock / volatile / non-deterministic functions must NOT be eliminated.
            final String nowSubquerySql = "SELECT t, k, count(*) AS c FROM (SELECT now() AS t, k FROM a) GROUP BY t, k ORDER BY k";
            assertBatchAndLegacyMatch(nowSubquerySql);
            TestUtils.assertContains(explainBatch(nowSubquerySql), "keys: [t, k]");

            final String todaySubquerySql = "SELECT t, k, count(*) AS c FROM (SELECT today() AS t, k FROM a) GROUP BY t, k ORDER BY k";
            assertBatchAndLegacyMatch(todaySubquerySql);
            TestUtils.assertContains(explainBatch(todaySubquerySql), "keys: [t, k]");

            final String todayTzSubquerySql = "SELECT t, k, count(*) AS c FROM (SELECT today('UTC') AS t, k FROM a) GROUP BY t, k ORDER BY k";
            assertBatchAndLegacyMatch(todayTzSubquerySql);
            TestUtils.assertContains(explainBatch(todayTzSubquerySql), "keys: [t, k]");

            final String sysTsSubquerySql = "SELECT t, k, count(*) AS c FROM (SELECT systimestamp() AS t, k FROM a) GROUP BY t, k ORDER BY k";
            TestUtils.assertContains(explainBatch(sysTsSubquerySql), "keys: [t, k]");

            sqlExecutionContext.setRandom(new Rnd(1L, 2L));
            try {
                final String rndSql = "SELECT rnd_int(0, 1, 0) AS r, k, count(*) AS c FROM a GROUP BY r, k ORDER BY k, r";
                TestUtils.assertContains(explainBatch(rndSql), "keys: [rnd_int(0, 1, 0) AS r, k]");
            } finally {
                sqlExecutionContext.setRandom(null);
            }

            // Constness.ROW / RecordFreeFunctionFactory side-effecting 1+-arg function must NOT be eliminated.
            final String hydrateDirectSql = "SELECT hydrate_table_metadata('a') AS h, k, count(*) AS c FROM a GROUP BY 1, k ORDER BY k";
            assertBatchAndLegacyMatch(hydrateDirectSql);
            TestUtils.assertContains(explainBatch(hydrateDirectSql), "keys: [hydrate_table_metadata('a') AS h, k]");

            final String hydrateSubquerySql = "SELECT h, k, count(*) AS c FROM (SELECT hydrate_table_metadata('a') AS h, k FROM a) GROUP BY h, k ORDER BY k";
            assertBatchAndLegacyMatch(hydrateSubquerySql);
            TestUtils.assertContains(explainBatch(hydrateSubquerySql), "keys: [h, k]");

            // LEFT JOIN constant on the nullable right side can be NULL on unmatched rows: must NOT be eliminated.
            final String leftJoinSql = "SELECT s.c, a.k, count(*) AS cnt FROM a LEFT JOIN (SELECT 1 AS c, k FROM b) s ON a.k = s.k GROUP BY s.c, a.k ORDER BY a.k, s.c";
            assertBatchAndLegacyMatch(leftJoinSql);
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(leftJoinSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            c\tk\tcnt
                            1\t1\t1
                            1\t2\t1
                            null\t3\t1
                            """));

            // UNION ALL with distinct constants per branch: must NOT be eliminated.
            final String unionAllSql = "SELECT c, k, count(*) AS cnt FROM (SELECT 1 AS c, k FROM a UNION ALL SELECT 2 AS c, k FROM b) GROUP BY c, k ORDER BY c, k";
            assertBatchAndLegacyMatch(unionAllSql);
            TestUtils.assertContains(explainBatch(unionAllSql), "keys: [c, k]");

            // Nested non-deterministic argument (upper(now())) must NOT be eliminated.
            final String upperNowSql = "SELECT t, k, count(*) AS c FROM (SELECT upper(now()::VARCHAR) AS t, k FROM a) GROUP BY t, k ORDER BY k";
            assertBatchAndLegacyMatch(upperNowSql);
            TestUtils.assertContains(explainBatch(upperNowSql), "keys: [t, k]");

            // GROUPING SETS / ROLLUP / CUBE must be skipped safely so grouping()/grouping_id() bitmasks stay exact.
            final ObjList<String> groupingSetQueries = new ObjList<>();
            groupingSetQueries.add("SELECT c, k, grouping(c) AS gc, grouping(k) AS gk, grouping_id(c, k) AS gid, count(*) AS cnt FROM (SELECT upper('a') AS c, k FROM a) GROUP BY GROUPING SETS ((c, k), (k), ()) ORDER BY 1, 2, 3, 4");
            groupingSetQueries.add("SELECT c, k, grouping(c) AS gc, grouping(k) AS gk, count(*) AS cnt FROM (SELECT 1 AS c, k FROM a) GROUP BY ROLLUP (c, k) ORDER BY 1, 2, 3, 4");
            groupingSetQueries.add("SELECT c, k, grouping(c) AS gc, grouping(k) AS gk, count(*) AS cnt FROM (SELECT 1 AS c, k FROM a) GROUP BY CUBE (c, k) ORDER BY 1, 2, 3, 4");
            for (int i = 0, n = groupingSetQueries.size(); i < n; i++) {
                assertBatchAndLegacyMatch(groupingSetQueries.getQuick(i));
            }

            // SAMPLE BY must be skipped safely.
            assertBatchAndLegacyMatch("SELECT ts, upper('a') AS tag, count(*) AS c FROM a SAMPLE BY 1h ORDER BY ts");

            // Scalar subquery grouping key must NOT be misclassified as a compile-time constant.
            final String scalarSubquerySql = "SELECT s, k, count(*) AS c FROM (SELECT 1 < (SELECT max(k) FROM b) AS s, k FROM a) GROUP BY s, k ORDER BY k";
            assertBatchAndLegacyMatch(scalarSubquerySql);
            TestUtils.assertContains(explainBatch(scalarSubquerySql), "keys: [s, k]");
        });
    }

    @Test
    public void testSubqueryCteSharedCteAndParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hits (url VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO hits VALUES
                        ('a', 10, '2024-01-01T00:00:00.000000Z'),
                        ('a', 20, '2024-01-01T01:00:00.000000Z'),
                        ('b', 30, '2024-01-02T00:00:00.000000Z'),
                        ('c', 40, '2024-01-02T01:00:00.000000Z')
                    """);
            execute("ALTER TABLE hits CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00.000000Z'");

            // Subquery constant column eliminated and inner constant projection absorbed.
            final String subSql = "SELECT c, url, count(*) AS cnt FROM (SELECT 1 AS c, url FROM hits) GROUP BY c, url ORDER BY url";
            assertBatchAndLegacyMatch(subSql);
            final String subPlan = explainBatch(subSql);
            TestUtils.assertContains(subPlan, "keys: [url]");
            Assert.assertFalse(subPlan, subPlan.contains("keys: [c, url]"));

            // CTE with filter and intra-projection alias chain (plus two-pass cursor verification).
            final String cteSql = """
                    WITH sub AS (
                        SELECT 'tag' AS c1, c1 AS c2, url, v
                        FROM hits
                        WHERE v > 0
                    )
                    SELECT c2, url, sum(v) AS s
                    FROM sub
                    GROUP BY c2, url
                    ORDER BY url
                    """;
            assertBatchAndLegacyMatch(cteSql);
            TestUtils.assertContains(explainBatch(cteSql), "keys: [url]");
            withQueryEngine(QueryEngine.BATCH, () -> assertQuery(cteSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            c2\turl\ts
                            tag\ta\t30
                            tag\tb\t30
                            tag\tc\t40
                            """));

            // Nested aggregate: inner eliminated constant feeds outer GROUP BY, eliminating it at both levels.
            final String nestedSql = """
                    SELECT k, url, sum(cnt) AS total
                    FROM (SELECT upper('z') AS k, url, count(*) AS cnt FROM hits GROUP BY 1, 2)
                    GROUP BY k, url
                    ORDER BY url
                    """;
            assertBatchAndLegacyMatch(nestedSql);
            final String nestedPlan = explainBatch(nestedSql);
            TestUtils.assertContains(nestedPlan, "keys: [url]");
            Assert.assertFalse(nestedPlan, nestedPlan.contains("keys: [k, url]"));
            Assert.assertFalse(nestedPlan, nestedPlan.contains("keys: ['Z', url]"));

            // Unselected constant grouping key is eliminated and completely pruned out of the projection.
            final String unselectedSql = "SELECT url, count(*) AS cnt FROM (SELECT 'drop_me' AS c, url FROM hits) GROUP BY c, url ORDER BY url";
            assertBatchAndLegacyMatch(unselectedSql);
            final String unselectedPlan = explainBatch(unselectedSql);
            TestUtils.assertContains(unselectedPlan, "keys: [url]");
            Assert.assertFalse(unselectedPlan, unselectedPlan.contains("drop_me"));

            // Shared CTE read twice eliminates the constant key before SubplanSharing.
            final String sharedCteSql = """
                    WITH g AS (
                        SELECT upper('a') AS k, url, count(*) AS c
                        FROM hits
                        GROUP BY 1, 2
                    )
                    SELECT a.k, a.url, a.c, b.c AS c2
                    FROM g a
                    JOIN g b ON a.url = b.url
                    ORDER BY a.url
                    """;
            assertBatchAndLegacyMatch(sharedCteSql);
            final String sharedPlan = explainBatch(sharedCteSql);
            TestUtils.assertContains(sharedPlan, "keys: [url]");
            Assert.assertFalse(sharedPlan, sharedPlan.contains("keys: ['A', url]"));

            // Constant key traced through ORDER BY + LIMIT (including LIMIT 0 preserving 0 rows).
            final String sortLimitSql = "SELECT c, url, count(*) AS cnt FROM (SELECT 1 AS c, url FROM hits ORDER BY v DESC LIMIT 3) GROUP BY c, url ORDER BY url";
            assertBatchAndLegacyMatch(sortLimitSql);
            TestUtils.assertContains(explainBatch(sortLimitSql), "keys: [url]");

            final String limitZeroSql = "SELECT c1, c2, count(*) AS cnt FROM (SELECT 1 AS c1, 2 AS c2, url FROM hits ORDER BY v LIMIT 0) GROUP BY c1, c2";
            assertBatchAndLegacyMatch(limitZeroSql);

            // Designated timestamp as the second grouping key keeps its timestamp designation when key 0 is eliminated.
            final String designatedTsSql = "SELECT upper('a') AS k, ts, count(*) AS cnt FROM hits GROUP BY 1, ts ORDER BY ts";
            assertBatchAndLegacyMatch(designatedTsSql);
            TestUtils.assertContains(explainBatch(designatedTsSql), "keys: [ts]");
        });
    }

    private static StringSink printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink;
    }

    private void assertBatchAndLegacyMatch(String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final StringSink legacy = new StringSink();
            printSql(sql, legacy);

            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final StringSink batch = new StringSink();
            printSql(sql, batch);

            TestUtils.assertEquals("BATCH vs LEGACY mismatch for: " + sql, legacy, batch);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private void assertRuntimeFallibleBindKeyNotEliminated(
            String sql,
            SqlRunnable bindValid,
            SqlRunnable bindInvalid
    ) throws Exception {
        bindVariableService.clear();
        try {
            bindValid.run();
            final String validPlan = explainBatch(sql);
            TestUtils.assertContains("expected runtime-fallible bind key retained:\n" + validPlan, validPlan, "keys: [k, url]");
            assertBatchAndLegacyMatch(sql);

            bindInvalid.run();
            final Throwable legacyError = captureFailure(QueryEngine.LEGACY, sql);
            Assert.assertNotNull("expected LEGACY to fail for invalid bind in: " + sql, legacyError);
            final Throwable batchError = captureFailure(QueryEngine.BATCH, sql);
            Assert.assertNotNull("expected BATCH to fail for invalid bind in: " + sql, batchError);
            Assert.assertEquals(legacyError.getClass(), batchError.getClass());
        } finally {
            bindVariableService.clear();
        }
    }

    private Throwable captureFailure(QueryEngine engineMode, String sql) {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(engineMode);
            final StringSink sink = new StringSink();
            printSql(sql, sink);
            return null;
        } catch (Throwable th) {
            return th;
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private String explainBatch(String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    @FunctionalInterface
    private interface SqlRunnable {
        void run() throws SqlException;
    }
}
