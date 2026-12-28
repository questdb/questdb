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

import io.questdb.PropertyKey;
import io.questdb.ServerMain;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.StaleViewCheckFactory;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.log.LogFactory;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.cutlass.http.TestHttpClient;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.PGStatement;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;

/**
 * End-to-end tests for the {@code query_engine(batch | legacy)} plan hint: engine switching,
 * EXPLAIN / EXPLAIN ANALYZE / EXPLAIN (FORMAT JSON), scope rules, validation notes, context
 * isolation, SelectCache isolation, SQL contexts, QueryProgress logging, and PGWire/HTTP paths.
 */
public class QueryEngineHintTest extends AbstractBatchPlanTest {
    private static final String EXPECTED_JOIN_ROWS = "aid\tbid\n1\t11\n2\t12\n2\t13\n";
    private static final String INVALID_ARG = " ignored: expected 'batch' or 'legacy'";
    private static final String JOIN_QUERY = " a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k ORDER BY aid, bid";
    private static final String NOT_OUTERMOST = " ignored: " + PlanHints.QUERY_ENGINE_NOT_OUTERMOST;

    @Test
    public void testBatchHintWhenDefaultIsLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            withQueryEngine(QueryEngine.LEGACY, () -> {
                // Baseline unhinted query uses LEGACY
                assertEffectiveEngine(QueryEngine.LEGACY, "SELECT" + JOIN_QUERY, EXPECTED_JOIN_ROWS);
                final String legacyPlan = explain(QueryEngine.LEGACY, "SELECT" + JOIN_QUERY);
                Assert.assertFalse(legacyPlan, legacyPlan.contains("| Id |"));

                // query_engine(batch) switches to BATCH even when context is LEGACY
                final String sql = "SELECT /*+ query_engine(batch) */" + JOIN_QUERY;
                assertEffectiveEngine(QueryEngine.BATCH, sql, EXPECTED_JOIN_ROWS);
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());

                // EXPLAIN shows BATCH plan with zero ignored notes
                final String batchPlan = explain(QueryEngine.LEGACY, sql);
                Assert.assertTrue(batchPlan, batchPlan.contains("| Id |"));
                Assert.assertFalse(batchPlan, batchPlan.contains(" ignored: "));

                // EXPLAIN ANALYZE works when query_engine(batch) overrides LEGACY
                final String analyzed = rows(QueryEngine.LEGACY, "EXPLAIN ANALYZE " + sql);
                Assert.assertTrue(analyzed, analyzed.contains("Wall Time:"));
                Assert.assertTrue(analyzed, analyzed.contains("read mode:"));
                Assert.assertFalse(analyzed, analyzed.contains(" ignored: "));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());

                // EXPLAIN (FORMAT JSON) and EXPLAIN (ANALYZE, FORMAT JSON) work too
                final String jsonPlan = rows(QueryEngine.LEGACY, "EXPLAIN (FORMAT JSON) " + sql);
                Assert.assertTrue(jsonPlan, jsonPlan.contains("\"Plan\""));
                Assert.assertTrue(jsonPlan, jsonPlan.contains("\"Node Type\""));
                final String jsonAnalyzed = rows(QueryEngine.LEGACY, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql);
                Assert.assertTrue(jsonAnalyzed, jsonAnalyzed.contains("\"wallTimeNs\""));
                Assert.assertTrue(jsonAnalyzed, jsonAnalyzed.contains("\"readMode\""));

                // Works on Parquet partitions (verifies CursorContext reports BATCH at open time)
                execute("CREATE TABLE pq AS (SELECT x, (x % 5)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO pq VALUES (501, 1, '1970-01-03T00:00:00.000000Z')");
                execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                final String pqSql = "SELECT /*+ query_engine(batch) */ k, count() c, sum(x) s FROM pq WHERE x > 10 GROUP BY k ORDER BY k";
                final String expectedPq = rows(QueryEngine.LEGACY, withoutHints(pqSql));
                assertEffectiveEngine(QueryEngine.BATCH, pqSql, expectedPq);
                final String pqAnalyzed = rows(QueryEngine.LEGACY, "EXPLAIN ANALYZE " + pqSql);
                Assert.assertTrue(pqAnalyzed, pqAnalyzed.contains("parquet"));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
            });
        });
    }

    @Test
    public void testCaseInsensitivityWhitespaceAndComments() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            withQueryEngine(QueryEngine.LEGACY, () -> {
                for (String hint : new String[]{
                        "query_engine(batch)",
                        "QUERY_ENGINE(BATCH)",
                        "Query_Engine(Batch)",
                        "query_engine ( batch )",
                        "query_engine(\"batch\")",
                        "QUERY_ENGINE(\"BATCH\")",
                        "query_engine(/* force batch */ batch -- eol\n )",
                        "\n query_engine\n(\nbatch\n)\n"
                }) {
                    final String sql = "SELECT /*+ " + hint + " */" + JOIN_QUERY;
                    assertEffectiveEngine(QueryEngine.BATCH, sql, EXPECTED_JOIN_ROWS);
                    final String plan = explain(QueryEngine.LEGACY, sql);
                    Assert.assertTrue(sql + '\n' + plan, plan.contains("| Id |"));
                    Assert.assertFalse(sql + '\n' + plan, plan.contains(" ignored: "));
                }

                // Before DISTINCT
                final String distinctSql = "SELECT /*+ QUERY_ENGINE(BATCH) */ DISTINCT a.k FROM ja a ORDER BY a.k";
                assertEffectiveEngine(QueryEngine.BATCH, distinctSql, "k\n10\n20\n30\n50\n60\n");
            });

            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String hint : new String[]{
                        "query_engine(legacy)",
                        "QUERY_ENGINE(LEGACY)",
                        "Query_Engine(Legacy)",
                        "query_engine ( legacy )",
                        "query_engine(\"LEGACY\")",
                        "query_engine(/* force legacy */ legacy -- eol\n )"
                }) {
                    final String sql = "SELECT /*+ " + hint + " */" + JOIN_QUERY;
                    assertEffectiveEngine(QueryEngine.LEGACY, sql, EXPECTED_JOIN_ROWS);
                    final String plan = explain(QueryEngine.BATCH, sql);
                    Assert.assertFalse(sql + '\n' + plan, plan.contains("| Id |"));
                }
            });
        });
    }

    @Test
    public void testCompositionWithOtherPlanHints() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            withQueryEngine(QueryEngine.LEGACY, () -> {
                // query_engine(batch) enables parallel, leading, runtime_filter, and read_mode even when context is LEGACY
                final String composed = "SELECT /*+ query_engine(batch) parallel(1) leading(b a) runtime_filter((a b)) read_mode(io) */" + JOIN_QUERY;
                assertEffectiveEngine(QueryEngine.BATCH, composed, EXPECTED_JOIN_ROWS);
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final CompiledQuery cq = compiler.compile(composed, sqlExecutionContext);
                    try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                        Assert.assertEquals(1, compiler.getPlanHintsForTesting().getWorkerLimit());
                    }
                }
                final String plan = explain(QueryEngine.LEGACY, composed);
                Assert.assertTrue(plan, plan.contains("| Operation"));
                Assert.assertTrue(plan, plan.contains("read: io"));
                Assert.assertTrue(plan, plan.contains("dynamic filter: rf#1"));
                Assert.assertFalse(plan, plan.contains(" ignored: "));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
            });

            // Reverse: query_engine(legacy) when context is BATCH causes batch-only hints to record BATCH_ONLY
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final String legacyComposed = "SELECT /*+ query_engine(legacy) runtime_filter read_mode(io) */" + JOIN_QUERY;
                    final CompiledQuery cq = compiler.compile(legacyComposed, sqlExecutionContext);
                    try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                        Assert.assertFalse(unwrapFactory(factory) instanceof BatchRecordCursorFactory);
                        final ObjList<String> notes = new ObjList<>();
                        compiler.getPlanHintsForTesting().addNotes(notes);
                        Assert.assertTrue(notes.toString(), notes.indexOf("runtime_filter() ignored: " + PlanHints.BATCH_ONLY) >= 0);
                        Assert.assertTrue(notes.toString(), notes.indexOf("read_mode(io) ignored: " + PlanHints.BATCH_ONLY) >= 0);
                    }
                    Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());
                }
            });
        });
    }

    @Test
    public void testContextNonLeakAcrossStatementsAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // 1. LEGACY context does not leak after query_engine(batch)
            withQueryEngine(QueryEngine.LEGACY, () -> {
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT /*+ query_engine(batch) */" + JOIN_QUERY, EXPECTED_JOIN_ROWS);
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
                assertEffectiveEngine(QueryEngine.LEGACY, "SELECT" + JOIN_QUERY, EXPECTED_JOIN_ROWS);

                // 2. Compile error on hinted query restores context
                Assert.assertThrows(SqlException.class, () -> select("SELECT /*+ query_engine(batch) */ no_such_col FROM ja"));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
            });

            // 3. BATCH context does not leak after query_engine(legacy) or failed EXPLAIN ANALYZE
            withQueryEngine(QueryEngine.BATCH, () -> {
                assertEffectiveEngine(QueryEngine.LEGACY, "SELECT /*+ query_engine(legacy) */" + JOIN_QUERY, EXPECTED_JOIN_ROWS);
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT" + JOIN_QUERY, EXPECTED_JOIN_ROWS);

                final SqlException ex = Assert.assertThrows(SqlException.class,
                        () -> rows(QueryEngine.BATCH, "EXPLAIN ANALYZE SELECT /*+ query_engine(legacy) */" + JOIN_QUERY));
                TestUtils.assertContains(ex.getFlyweightMessage(), "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());
            });

            // 4. Multi-statement compileBatch does not leak from statement 1 to statement 2
            withQueryEngine(QueryEngine.LEGACY, () -> {
                final ObjList<QueryEngine> seen = new ObjList<>();
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.compileBatch(
                            "SELECT /*+ query_engine(batch) */ id FROM ja ORDER BY id; SELECT id FROM ja ORDER BY id;",
                            sqlExecutionContext,
                            new BatchCallback() {
                                @Override
                                public void postCompile(SqlCompiler c, CompiledQuery cq, CharSequence queryText) throws Exception {
                                    try (RecordCursorFactory f = cq.getRecordCursorFactory()) {
                                        seen.add(((QueryProgress) f).getQueryEngine());
                                        try (RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                                            while (cursor.hasNext()) {
                                                cursor.getRecord().getInt(0);
                                            }
                                        }
                                    }
                                }

                                @Override
                                public boolean preCompile(SqlCompiler c, CharSequence sqlText) {
                                    return true;
                                }
                            }
                    );
                }
                Assert.assertEquals(2, seen.size());
                Assert.assertEquals(QueryEngine.BATCH, seen.getQuick(0));
                Assert.assertEquals(QueryEngine.LEGACY, seen.getQuick(1));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
            });
        });
    }

    @Test
    public void testDuplicatesAndInvalidArgumentsNeverThrow() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Duplicate on outermost SELECT: last wins, earlier gets standard note
            withQueryEngine(QueryEngine.LEGACY, () -> {
                final String lastBatch = "SELECT /*+ query_engine(legacy) query_engine(batch) */" + JOIN_QUERY;
                assertEffectiveEngine(QueryEngine.BATCH, lastBatch, EXPECTED_JOIN_ROWS);
                assertIgnoredNotes(QueryEngine.LEGACY, lastBatch, "query_engine(legacy) ignored: the SELECT has another one after it");

                // Valid followed by invalid: valid survives, invalid gets expected note
                final String validThenInvalid = "SELECT /*+ query_engine(batch) query_engine(foo) */" + JOIN_QUERY;
                assertEffectiveEngine(QueryEngine.BATCH, validThenInvalid, EXPECTED_JOIN_ROWS);
                assertIgnoredNotes(QueryEngine.LEGACY, validThenInvalid, "query_engine(foo)" + INVALID_ARG);
            });

            // Duplicate where last is legacy (under BATCH default): legacy wins, earlier recorded in PlanHints
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final String lastLegacy = "SELECT /*+ query_engine(batch) query_engine(legacy) */" + JOIN_QUERY;
                    final CompiledQuery cq = compiler.compile(lastLegacy, sqlExecutionContext);
                    try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                        Assert.assertFalse(unwrapFactory(factory) instanceof BatchRecordCursorFactory);
                        final ObjList<String> notes = new ObjList<>();
                        compiler.getPlanHintsForTesting().addNotes(notes);
                        Assert.assertEquals(1, notes.size());
                        Assert.assertEquals("query_engine(batch) ignored: the SELECT has another one after it", notes.getQuick(0));
                    }
                }
            });

            // Invalid argument values never fail query, run on default engine, and emit exact EXPLAIN notes
            for (String[] tc : new String[][]{
                    {"query_engine", "query_engine()" + INVALID_ARG},
                    {"query_engine()", "query_engine()" + INVALID_ARG},
                    {"query_engine(foo)", "query_engine(foo)" + INVALID_ARG},
                    {"query_engine(batch legacy)", "query_engine(batch legacy)" + INVALID_ARG},
                    {"query_engine(batch, legacy)", "query_engine(batch , legacy)" + INVALID_ARG},
                    {"query_engine(123)", "query_engine(123)" + INVALID_ARG}
            }) {
                final String sql = "SELECT /*+ " + tc[0] + " */" + JOIN_QUERY;
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    assertEffectiveEngine(QueryEngine.BATCH, sql, EXPECTED_JOIN_ROWS);
                    assertIgnoredNotes(QueryEngine.BATCH, sql, tc[1]);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    assertEffectiveEngine(QueryEngine.LEGACY, sql, EXPECTED_JOIN_ROWS);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }

            // Syntax errors with exact positions (unterminated / nested parens) never throw
            assertSyntaxError("query_engine(^(batch))", "query_engine ignored: syntax error");
            assertSyntaxError("query_engine(batch ^", "query_engine ignored: syntax error");

            // Hostile quoted arguments never throw on either engine
            for (String hostile : new String[]{
                    "SELECT /*+ query_engine(\"a\"\" )\") */ 1",
                    "SELECT /*+ query_engine(\"batch\"\" \") */ 1"
            }) {
                TestUtils.assertEquals(hostile, "1\n1\n", rows(QueryEngine.LEGACY, hostile));
                TestUtils.assertEquals(hostile, "1\n1\n", rows(QueryEngine.BATCH, hostile));
                Assert.assertTrue(hostile, explain(QueryEngine.BATCH, hostile).contains(" ignored: "));
            }
        });
    }

    @Test
    public void testLegacyHintWhenDefaultIsBatch() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Baseline unhinted query uses BATCH
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT" + JOIN_QUERY, EXPECTED_JOIN_ROWS);

                // query_engine(legacy) switches to LEGACY even when context is BATCH
                final String sql = "SELECT /*+ query_engine(legacy) */" + JOIN_QUERY;
                assertEffectiveEngine(QueryEngine.LEGACY, sql, EXPECTED_JOIN_ROWS);
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                // EXPLAIN shows LEGACY plan
                final String plan = explain(QueryEngine.BATCH, sql);
                Assert.assertFalse(plan, plan.contains("| Id |"));
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                // EXPLAIN (FORMAT JSON) matches LEGACY JSON plan under BATCH default
                final String expectedLegacyJson = rows(QueryEngine.LEGACY, "EXPLAIN (FORMAT JSON) SELECT" + JOIN_QUERY);
                final String batchJson = rows(QueryEngine.BATCH, "EXPLAIN (FORMAT JSON) SELECT" + JOIN_QUERY);
                final String hintedLegacyJson = rows(QueryEngine.BATCH, "EXPLAIN (FORMAT JSON) " + sql);
                Assert.assertTrue(hintedLegacyJson, hintedLegacyJson.contains("\"Hash Join Light\""));
                Assert.assertNotEquals(batchJson, hintedLegacyJson);
                TestUtils.assertEquals(expectedLegacyJson, hintedLegacyJson);
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                // EXPLAIN ANALYZE rejects cleanly because EXPLAIN ANALYZE is batch-only
                final SqlException ex = Assert.assertThrows(SqlException.class,
                        () -> rows(QueryEngine.BATCH, "EXPLAIN ANALYZE " + sql));
                TestUtils.assertContains(ex.getFlyweightMessage(), "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                // Works on Parquet partitions (verifies LEGACY cursor open sees LEGACY engine)
                execute("CREATE TABLE pq_l AS (SELECT x, (x % 4)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO pq_l VALUES (201, 1, '1970-01-03T00:00:00.000000Z')");
                execute("ALTER TABLE pq_l CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                final String pqSql = "SELECT /*+ query_engine(legacy) */ k, count() c FROM pq_l WHERE x > 5 GROUP BY k ORDER BY k";
                final String expectedPq = rows(QueryEngine.BATCH, withoutHints(pqSql));
                assertEffectiveEngine(QueryEngine.LEGACY, pqSql, expectedPq);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLegacyPlannerEnabledDoesNotCrash() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            createTables();
            TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, "SELECT /*+ query_engine(batch) */" + JOIN_QUERY));
            TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, "SELECT /*+ query_engine(legacy) */" + JOIN_QUERY));
            TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, "SELECT /*+ query_engine(batch) read_mode(direct_io) */" + JOIN_QUERY));
        });
    }

    @Test
    public void testLegacyPlannerRejectsExplainAnalyzeAndBatchEngineRequests() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            createTables();
            final String expectedAnalyzeErr = "EXPLAIN ANALYZE needs the batch query engine; disable cairo.sql.legacy.planner.enabled";
            assertException("EXPLAIN ANALYZE SELECT 1", 8, expectedAnalyzeErr);
            assertException("EXPLAIN (ANALYZE) SELECT 1", 9, expectedAnalyzeErr);
            assertException("EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1", 22, expectedAnalyzeErr);
            assertException("EXPLAIN (FORMAT JSON, ", 21, "explain option expected");

            // L3: table named "analyze" still works with EXPLAIN analyze / EXPLAIN (analyze)
            execute("CREATE TABLE analyze (x INT)");
            execute("INSERT INTO analyze VALUES (1)");
            Assert.assertTrue(rows(QueryEngine.LEGACY, "EXPLAIN analyze").contains("analyze"));
            Assert.assertTrue(rows(QueryEngine.LEGACY, "EXPLAIN (analyze)").contains("analyze"));
            assertException("EXPLAIN ANALYZE SELECT 1", 8, expectedAnalyzeErr);
            assertException("EXPLAIN (ANALYZE) SELECT 1", 9, expectedAnalyzeErr);

            try (ServerMain server = ServerMain.create(
                    root,
                    Map.of(
                            PropertyKey.HTTP_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.PG_NET_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED.getEnvVarName(), "true"
                    )
            )) {
                server.start();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();
                final String expectedEngineErr = "query_engine=batch is not supported while cairo.sql.legacy.planner.enabled=true";

                try (HttpClient http = HttpClientFactory.newPlainTextInstance()) {
                    final Utf8StringSink body = new Utf8StringSink();
                    final HttpClient.Request batchReq = http.newRequest("localhost", httpPort);
                    batchReq.GET().url("/exec").query("query", "SELECT 1").query("query_engine", "batch");
                    try (HttpClient.ResponseHeaders rsp = batchReq.send()) {
                        rsp.await();
                        rsp.getResponse().copyTextTo(body);
                    }
                    TestUtils.assertEquals(
                            "{\"query\":\"SELECT 1\",\"error\":\"" + expectedEngineErr + "\",\"position\":0}",
                            body
                    );

                    body.clear();
                    final HttpClient.Request legacyReq = http.newRequest("localhost", httpPort);
                    legacyReq.GET().url("/exec").query("query", "SELECT 1").query("query_engine", "legacy");
                    try (HttpClient.ResponseHeaders rsp = legacyReq.send()) {
                        rsp.await();
                        rsp.getResponse().copyTextTo(body);
                    }
                    TestUtils.assertEquals(
                            "{\"query\":\"SELECT 1\",\"columns\":[{\"name\":\"1\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}",
                            body
                    );
                }

                final Properties batchProps = new Properties();
                batchProps.setProperty("user", "admin");
                batchProps.setProperty("password", "quest");
                batchProps.setProperty("options", "-c query_engine=batch");
                final SQLException pgErr = Assert.assertThrows(
                        SQLException.class,
                        () -> DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb", batchProps)
                );
                TestUtils.assertContains(pgErr.getMessage(), expectedEngineErr);

                final Properties legacyProps = new Properties();
                legacyProps.setProperty("user", "admin");
                legacyProps.setProperty("password", "quest");
                legacyProps.setProperty("options", "-c query_engine=legacy");
                try (Connection conn = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb", legacyProps);
                     Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT 1")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(1, rs.getInt(1));
                }
            }
        });
    }

    @Test
    public void testOutermostScopeAndSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String batchSelect = "SELECT /*+ query_engine(batch) */" + JOIN_QUERY;
            final String innerBatch = "SELECT /*+ query_engine(batch) */ a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k";
            final String innerLegacy = "SELECT /*+ query_engine(legacy) */ a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k";

            // Outermost parenthesized, CTE, UNION/EXCEPT/INTERSECT first branch take effect
            withQueryEngine(QueryEngine.LEGACY, () -> {
                assertEffectiveEngine(QueryEngine.BATCH, "(" + batchSelect + ")", EXPECTED_JOIN_ROWS);
                assertEffectiveEngine(QueryEngine.BATCH, "((" + innerBatch + " LIMIT 4)) ORDER BY aid, bid LIMIT 3", EXPECTED_JOIN_ROWS);
                assertEffectiveEngine(QueryEngine.BATCH, "WITH x AS (SELECT a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k) SELECT /*+ query_engine(batch) */ * FROM x ORDER BY aid, bid", EXPECTED_JOIN_ROWS);
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT /*+ query_engine(batch) */ id FROM ja UNION ALL SELECT id FROM jb ORDER BY id",
                        "id\n1\n2\n3\n4\n5\n11\n12\n13\n14\n");
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT /*+ query_engine(batch) */ k FROM ja EXCEPT SELECT k FROM jb ORDER BY k",
                        "k\n30\n50\n60\n");
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT /*+ query_engine(batch) */ k FROM ja INTERSECT SELECT k FROM jb ORDER BY k",
                        "k\n10\n20\n");

                // Inner SELECT / CTE / subquery / second UNION branch ignored with exact note
                assertEffectiveEngine(QueryEngine.LEGACY, "SELECT * FROM (" + innerBatch + ") ORDER BY aid, bid", EXPECTED_JOIN_ROWS);
                assertIgnoredNotes(QueryEngine.BATCH, "SELECT * FROM (" + innerBatch + ") ORDER BY aid, bid", "query_engine(batch)" + NOT_OUTERMOST);
                assertIgnoredNotes(QueryEngine.LEGACY, "SELECT /*+ query_engine(batch) */ * FROM (" + innerLegacy + ") ORDER BY aid, bid", "query_engine(legacy)" + NOT_OUTERMOST);
                assertEffectiveEngine(QueryEngine.LEGACY, "WITH x AS (" + innerBatch + ") SELECT * FROM x ORDER BY aid, bid", EXPECTED_JOIN_ROWS);
                assertIgnoredNotes(QueryEngine.BATCH, "WITH x AS (" + innerBatch + ") SELECT * FROM x ORDER BY aid, bid", "query_engine(batch)" + NOT_OUTERMOST);
                assertIgnoredNotes(QueryEngine.BATCH, "SELECT id FROM ja WHERE k = (SELECT /*+ query_engine(legacy) */ max(k) FROM jb)", "query_engine(legacy)" + NOT_OUTERMOST);
                assertIgnoredNotes(QueryEngine.BATCH, "SELECT id FROM ja WHERE k IN (SELECT /*+ query_engine(legacy) */ k FROM jb)", "query_engine(legacy)" + NOT_OUTERMOST);
                assertIgnoredNotes(QueryEngine.LEGACY, "SELECT /*+ query_engine(batch) */ id FROM ja UNION ALL SELECT /*+ query_engine(legacy) */ id FROM jb", "query_engine(legacy)" + NOT_OUTERMOST);
                assertEffectiveEngine(QueryEngine.LEGACY, "SELECT id FROM ja UNION ALL SELECT /*+ query_engine(batch) */ id FROM jb ORDER BY id",
                        "id\n1\n2\n3\n4\n5\n11\n12\n13\n14\n");

                // Views: inner view hint is ignored; outer hint over view takes effect
                execute("CREATE VIEW v_qe AS (" + innerBatch + ")");
                drainWalAndViewQueues();
                assertEffectiveEngine(QueryEngine.LEGACY, "SELECT * FROM v_qe ORDER BY aid, bid", EXPECTED_JOIN_ROWS);
                assertIgnoredNotes(QueryEngine.BATCH, "SELECT * FROM v_qe ORDER BY aid, bid", "query_engine(batch)" + NOT_OUTERMOST);
                assertEffectiveEngine(QueryEngine.BATCH, "SELECT /*+ query_engine(batch) */ * FROM v_qe ORDER BY aid, bid", EXPECTED_JOIN_ROWS);
                assertIgnoredNotes(QueryEngine.LEGACY, "SELECT /*+ query_engine(batch) */ * FROM v_qe ORDER BY aid, bid", "query_engine(batch)" + NOT_OUTERMOST);

                // CTAS and INSERT INTO ... SELECT honor outermost query_engine hint (both directions)
                final String ctasExplain = rows(QueryEngine.LEGACY, "EXPLAIN CREATE TABLE ctas_b AS (" + batchSelect + ")");
                Assert.assertTrue(ctasExplain, ctasExplain.contains("| Id |"));
                execute("CREATE TABLE ctas_b AS (" + batchSelect + ")");
                TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, "SELECT * FROM ctas_b ORDER BY aid, bid"));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());

                execute("CREATE TABLE ins_b (aid INT, bid INT)");
                final String insExplain = rows(QueryEngine.LEGACY, "EXPLAIN INSERT INTO ins_b " + batchSelect);
                Assert.assertTrue(insExplain, insExplain.contains("| Id |"));
                execute("INSERT INTO ins_b " + batchSelect);
                TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, "SELECT * FROM ins_b ORDER BY aid, bid"));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
            });

            // CTAS and INSERT INTO ... SELECT with query_engine(legacy) under BATCH default
            withQueryEngine(QueryEngine.BATCH, () -> {
                final String legacySelect = "SELECT /*+ query_engine(legacy) */" + JOIN_QUERY;
                final String ctasLegacyExplain = rows(QueryEngine.BATCH, "EXPLAIN CREATE TABLE ctas_l AS (" + legacySelect + ")");
                Assert.assertFalse(ctasLegacyExplain, ctasLegacyExplain.contains("| Id |"));
                execute("CREATE TABLE ctas_l AS (" + legacySelect + ")");
                TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.BATCH, "SELECT * FROM ctas_l ORDER BY aid, bid"));
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                execute("CREATE TABLE ins_l (aid INT, bid INT)");
                final String insLegacyExplain = rows(QueryEngine.BATCH, "EXPLAIN INSERT INTO ins_l " + legacySelect);
                Assert.assertFalse(insLegacyExplain, insLegacyExplain.contains("| Id |"));
                execute("INSERT INTO ins_l " + legacySelect);
                TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.BATCH, "SELECT * FROM ins_l ORDER BY aid, bid"));
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());
            });
        });
    }

    @Test
    public void testLiveViewCreationAndRefreshIgnoresBatchHintOnLegacyServer() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_base (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO lv_base VALUES"
                    + " ('2026-01-01T00:00:01.000000Z', 'a', 10.0),"
                    + " ('2026-01-01T00:00:02.000000Z', 'a', -5.0),"
                    + " ('2026-01-01T00:00:03.000000Z', 'a', 20.0)");
            drainWalQueue();

            final String createSql = "CREATE LIVE VIEW lv_b FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT /*+ query_engine(batch) */ ts, sym, px * 2 AS px2, "
                    + "avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS 1 PRECEDING) AS a "
                    + "FROM lv_base WHERE px > 0";

            withQueryEngine(QueryEngine.LEGACY, () -> {
                assertExplainPlanHintNotes(QueryEngine.LEGACY, "EXPLAIN " + createSql,
                        "query_engine(batch) ignored: " + PlanHints.QUERY_ENGINE_LIVE_VIEW);
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());

                execute(createSql);
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());

                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int i = 0; i < 64 && job.run(); i++) {
                        // initial refresh
                    }
                    drainWalQueue();
                    TestUtils.assertEquals(
                            """
                                    ts\tsym\tpx2\ta
                                    2026-01-01T00:00:01.000000Z\ta\t20.0\t10.0
                                    2026-01-01T00:00:03.000000Z\ta\t40.0\t15.0
                                    """,
                            rows(QueryEngine.LEGACY, "SELECT ts, sym, px2, a FROM lv_b ORDER BY ts")
                    );

                    execute("INSERT INTO lv_base VALUES ('2026-01-01T00:00:04.000000Z', 'a', 30.0)");
                    drainWalQueue();
                    for (int i = 0; i < 64 && job.run(); i++) {
                        // incremental refresh
                    }
                    drainWalQueue();
                    TestUtils.assertEquals(
                            """
                                    ts\tsym\tpx2\ta
                                    2026-01-01T00:00:01.000000Z\ta\t20.0\t10.0
                                    2026-01-01T00:00:03.000000Z\ta\t40.0\t15.0
                                    2026-01-01T00:00:04.000000Z\ta\t60.0\t25.0
                                    """,
                            rows(QueryEngine.LEGACY, "SELECT ts, sym, px2, a FROM lv_b ORDER BY ts")
                    );
                }
            });
        });
    }

    @Test
    public void testLiveViewCreationAndRefreshIgnoresLegacyHintOnBatchServer() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_base_b (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO lv_base_b VALUES"
                    + " ('2026-01-01T00:00:01.000000Z', 'a', 10.0),"
                    + " ('2026-01-01T00:00:02.000000Z', 'a', -5.0),"
                    + " ('2026-01-01T00:00:03.000000Z', 'a', 20.0)");
            drainWalQueue();

            final String createSql = "CREATE LIVE VIEW lv_l FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT /*+ query_engine(legacy) */ ts, sym, px * 2 AS px2, "
                    + "avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS 1 PRECEDING) AS a "
                    + "FROM lv_base_b WHERE px > 0";

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertExplainPlanHintNotes(QueryEngine.BATCH, "EXPLAIN " + createSql,
                        "query_engine(legacy) ignored: " + PlanHints.QUERY_ENGINE_LIVE_VIEW);
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                execute(createSql);
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());

                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int i = 0; i < 64 && job.run(); i++) {
                        // initial refresh
                    }
                    drainWalQueue();
                    TestUtils.assertEquals(
                            """
                                    ts\tsym\tpx2\ta
                                    2026-01-01T00:00:01.000000Z\ta\t20.0\t10.0
                                    2026-01-01T00:00:03.000000Z\ta\t40.0\t15.0
                                    """,
                            rows(QueryEngine.BATCH, "SELECT ts, sym, px2, a FROM lv_l ORDER BY ts")
                    );

                    execute("INSERT INTO lv_base_b VALUES ('2026-01-01T00:00:04.000000Z', 'a', 30.0)");
                    drainWalQueue();
                    for (int i = 0; i < 64 && job.run(); i++) {
                        // incremental refresh
                    }
                    drainWalQueue();
                    TestUtils.assertEquals(
                            """
                                    ts\tsym\tpx2\ta
                                    2026-01-01T00:00:01.000000Z\ta\t20.0\t10.0
                                    2026-01-01T00:00:03.000000Z\ta\t40.0\t15.0
                                    2026-01-01T00:00:04.000000Z\ta\t60.0\t25.0
                                    """,
                            rows(QueryEngine.BATCH, "SELECT ts, sym, px2, a FROM lv_l ORDER BY ts")
                    );
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testViewAndMaterializedViewIgnoreQueryEngineHintOnLegacyServer() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy");
        assertMemoryLeak(() -> {
            createTables();
            withQueryEngine(QueryEngine.LEGACY, () -> {
                // EXPLAIN CREATE VIEW stays on LEGACY and records ignore note in PlanHints
                final String createViewSql = "CREATE VIEW v_ign_b AS (SELECT /*+ query_engine(batch) */" + JOIN_QUERY + ")";
                final String explainViewLegacy = rows(QueryEngine.LEGACY, "EXPLAIN " + createViewSql);
                Assert.assertFalse(explainViewLegacy, explainViewLegacy.contains("| Id |"));
                assertExplainPlanHintNotes(QueryEngine.LEGACY, "EXPLAIN " + createViewSql,
                        "query_engine(batch) ignored: " + PlanHints.QUERY_ENGINE_VIEW);
                execute(createViewSql);
                drainWalAndViewQueues();
                TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, "SELECT * FROM v_ign_b ORDER BY aid, bid"));
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());

                // CREATE MATERIALIZED VIEW + refresh ignores query_engine(batch) on LEGACY server
                execute("CREATE TABLE mv_base (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO mv_base VALUES"
                        + " ('2026-01-01T00:05:00.000000Z', 'a', 10.0),"
                        + " ('2026-01-01T00:10:00.000000Z', 'a', 5.0)");
                drainWalQueue();

                final String createMvSql = "CREATE MATERIALIZED VIEW mv_ign_b WITH BASE mv_base REFRESH IMMEDIATE AS ("
                        + "SELECT /*+ query_engine(batch) */ ts, sym, sum(v) s FROM mv_base SAMPLE BY 1h)";
                final String explainMvLegacy = rows(QueryEngine.LEGACY, "EXPLAIN " + createMvSql);
                Assert.assertFalse(explainMvLegacy, explainMvLegacy.contains("| Id |"));
                assertExplainPlanHintNotes(QueryEngine.LEGACY, "EXPLAIN " + createMvSql,
                        "query_engine(batch) ignored: " + PlanHints.QUERY_ENGINE_MAT_VIEW);
                execute(createMvSql);
                drainWalAndMatViewQueues();
                TestUtils.assertEquals(
                        "ts\tsym\ts\n2026-01-01T00:00:00.000000Z\ta\t15.0\n",
                        rows(QueryEngine.LEGACY, "SELECT ts, sym, s FROM mv_ign_b ORDER BY ts")
                );

                execute("INSERT INTO mv_base VALUES ('2026-01-01T01:05:00.000000Z', 'a', 25.0)");
                drainWalAndMatViewQueues();
                TestUtils.assertEquals(
                        "ts\tsym\ts\n2026-01-01T00:00:00.000000Z\ta\t15.0\n2026-01-01T01:00:00.000000Z\ta\t25.0\n",
                        rows(QueryEngine.LEGACY, "SELECT ts, sym, s FROM mv_ign_b ORDER BY ts")
                );
                Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
            });
        });
    }

    @Test
    public void testViewAndMaterializedViewIgnoreQueryEngineHintOnBatchServer() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
        assertMemoryLeak(() -> {
            createTables();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // EXPLAIN CREATE VIEW stays on BATCH and prints the ignore note directly in EXPLAIN
                final String createViewLegacyHint = "CREATE VIEW v_ign_l AS (SELECT /*+ query_engine(legacy) */" + JOIN_QUERY + ")";
                final String explainViewBatch = rows(QueryEngine.BATCH, "EXPLAIN " + createViewLegacyHint);
                Assert.assertTrue(explainViewBatch, explainViewBatch.contains("| Id |"));
                Assert.assertTrue(explainViewBatch, explainViewBatch.contains("  - query_engine(legacy) ignored: " + PlanHints.QUERY_ENGINE_VIEW));
                execute(createViewLegacyHint);
                drainWalAndViewQueues();
                TestUtils.assertEquals(EXPECTED_JOIN_ROWS, rows(QueryEngine.BATCH, "SELECT * FROM v_ign_l ORDER BY aid, bid"));

                // Even query_engine(batch) on CREATE VIEW emits the view-definition ignore note in EXPLAIN
                final String explainViewBatchHint = rows(QueryEngine.BATCH,
                        "EXPLAIN CREATE VIEW v_ign_b2 AS (SELECT /*+ query_engine(batch) */" + JOIN_QUERY + ")");
                Assert.assertTrue(explainViewBatchHint, explainViewBatchHint.contains("| Id |"));
                Assert.assertTrue(explainViewBatchHint, explainViewBatchHint.contains("  - query_engine(batch) ignored: " + PlanHints.QUERY_ENGINE_VIEW));

                // CREATE MATERIALIZED VIEW + refresh ignores query_engine(legacy) on BATCH server
                execute("CREATE TABLE mv_base_b (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO mv_base_b VALUES"
                        + " ('2026-01-01T00:05:00.000000Z', 'a', 10.0),"
                        + " ('2026-01-01T00:10:00.000000Z', 'a', 5.0)");
                drainWalQueue();

                final String createMvSql = "CREATE MATERIALIZED VIEW mv_ign_l WITH BASE mv_base_b REFRESH IMMEDIATE AS ("
                        + "SELECT /*+ query_engine(legacy) */ ts, sym, sum(v) s FROM mv_base_b SAMPLE BY 1h)";
                final String explainMvBatch = rows(QueryEngine.BATCH, "EXPLAIN " + createMvSql);
                Assert.assertTrue(explainMvBatch, explainMvBatch.contains("| Id |"));
                Assert.assertTrue(explainMvBatch, explainMvBatch.contains("  - query_engine(legacy) ignored: " + PlanHints.QUERY_ENGINE_MAT_VIEW));
                execute(createMvSql);
                drainWalAndMatViewQueues();
                TestUtils.assertEquals(
                        "ts\tsym\ts\n2026-01-01T00:00:00.000000Z\ta\t15.0\n",
                        rows(QueryEngine.BATCH, "SELECT ts, sym, s FROM mv_ign_l ORDER BY ts")
                );

                execute("INSERT INTO mv_base_b VALUES ('2026-01-01T01:05:00.000000Z', 'a', 25.0)");
                drainWalAndMatViewQueues();
                TestUtils.assertEquals(
                        "ts\tsym\ts\n2026-01-01T00:00:00.000000Z\ta\t15.0\n2026-01-01T01:00:00.000000Z\ta\t25.0\n",
                        rows(QueryEngine.BATCH, "SELECT ts, sym, s FROM mv_ign_l ORDER BY ts")
                );
                Assert.assertEquals(QueryEngine.BATCH, sqlExecutionContext.getQueryEngine());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPgWireHintedBatchSelectCacheParameterOidsAndDdlRetry() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(
                    root,
                    Map.of(
                            PropertyKey.HTTP_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.PG_NET_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "legacy",
                            PropertyKey.PG_SELECT_CACHE_ENABLED.getEnvVarName(), "true",
                            PropertyKey.METRICS_ENABLED.getEnvVarName(), "true"
                    )
            )) {
                server.start();
                final int pgPort = server.getPgWireServerPort();
                final Properties props = new Properties();
                props.setProperty("user", "admin");
                props.setProperty("password", "quest");
                final String url = "jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb";
                final String paramSql = "SELECT /*+ query_engine(batch) */ count() FROM t_oid WHERE id > ?";

                try (Connection conn1 = DriverManager.getConnection(url, props);
                     Connection conn2 = DriverManager.getConnection(url, props);
                     Statement ddl = conn1.createStatement()) {
                    ddl.execute("CREATE TABLE t_oid (id LONG, v INT)");
                    ddl.execute("INSERT INTO t_oid VALUES (1, 10), (50, 20), (100, 30), (5000000000, 40)");

                    final var misses = server.getEngine().getMetrics().pgWireMetrics().selectCacheMissCounter();
                    try (PreparedStatement psInt = conn1.prepareStatement(paramSql);
                         PreparedStatement psLong = conn2.prepareStatement(paramSql)) {
                        psInt.unwrap(PGStatement.class).setPrepareThreshold(1);
                        psLong.unwrap(PGStatement.class).setPrepareThreshold(1);

                        // Warm both INT4 and INT8 parameter OID entries on a LEGACY-default server
                        psInt.setInt(1, 50);
                        try (ResultSet rs = psInt.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(2L, rs.getLong(1));
                        }
                        psLong.setLong(1, 100L);
                        try (ResultSet rs = psLong.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }

                        // Both parameter OID entries coexist in selectCache without evicting each other
                        final long missesBeforeHits = misses.getValue();
                        try (PreparedStatement checkInt = conn2.prepareStatement(paramSql)) {
                            checkInt.setInt(1, 10);
                            try (ResultSet rs = checkInt.executeQuery()) {
                                Assert.assertTrue(rs.next());
                                Assert.assertEquals(3L, rs.getLong(1));
                            }
                        }
                        try (PreparedStatement checkLong = conn1.prepareStatement(paramSql)) {
                            checkLong.setLong(1, 4_000_000_000L);
                            try (ResultSet rs = checkLong.executeQuery()) {
                                Assert.assertTrue(rs.next());
                                Assert.assertEquals(1L, rs.getLong(1));
                            }
                        }
                        Assert.assertEquals(missesBeforeHits, misses.getValue());

                        // DDL bumps table metadata version -> triggers TableReferenceOutOfDateException on prepared statements
                        ddl.execute("ALTER TABLE t_oid ADD COLUMN extra INT");

                        // Refresh INT8 plan first, then execute stale INT4 statement to exercise retry reconciliation
                        psLong.setLong(1, 100L);
                        try (ResultSet rs = psLong.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }
                        psInt.setInt(1, 50);
                        try (ResultSet rs = psInt.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(2L, rs.getLong(1));
                        }
                        // Both statements remain healthy after retry
                        psLong.setLong(1, 4_000_000_000L);
                        try (ResultSet rs = psLong.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }
                        psInt.setInt(1, 10);
                        try (ResultSet rs = psInt.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(3L, rs.getLong(1));
                        }
                    }

                    // Session default remains LEGACY
                    final SQLException stillLegacy = Assert.assertThrows(SQLException.class,
                            () -> ddl.executeQuery("EXPLAIN ANALYZE SELECT count() FROM t_oid"));
                    TestUtils.assertContains(stillLegacy.getMessage(), "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
                }
            }
        });
    }

    @Test
    public void testPgWireHttpAndSelectCacheIsolation() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(
                    root,
                    Map.of(
                            PropertyKey.HTTP_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.PG_NET_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "legacy",
                            PropertyKey.PG_SELECT_CACHE_ENABLED.getEnvVarName(), "true",
                            PropertyKey.HTTP_QUERY_CACHE_ENABLED.getEnvVarName(), "true"
                    )
            )) {
                server.start();
                final int pgPort = server.getPgWireServerPort();
                final int httpPort = server.getHttpServerPort();
                final Properties props = new Properties();
                props.setProperty("user", "admin");
                props.setProperty("password", "quest");

                // 1. PGWire: LEGACY default server executes query_engine(batch), EXPLAIN ANALYZE, and prepared statements twice
                try (Connection conn = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb", props);
                     Statement stmt = conn.createStatement()) {
                    stmt.execute("CREATE TABLE t_pg AS (SELECT x::INT id, (x % 5)::INT k FROM long_sequence(100))");

                    // Plain EXPLAIN ANALYZE fails on LEGACY default
                    final SQLException legacyErr = Assert.assertThrows(SQLException.class,
                            () -> stmt.executeQuery("EXPLAIN ANALYZE SELECT count() FROM t_pg"));
                    TestUtils.assertContains(legacyErr.getMessage(), "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");

                    // Hinted EXPLAIN ANALYZE succeeds on BATCH
                    try (ResultSet rs = stmt.executeQuery("EXPLAIN ANALYZE SELECT /*+ query_engine(batch) */ count() FROM t_pg")) {
                        final String plan = readAllPlan(rs);
                        Assert.assertTrue(plan, plan.contains("| Id |"));
                        Assert.assertTrue(plan, plan.contains("Wall Time:"));
                    }

                    // SelectCache isolation: unhinted (LEGACY), batch-hinted (BATCH), and legacy-hinted (LEGACY) coexist cleanly
                    try (ResultSet rs = stmt.executeQuery("EXPLAIN SELECT count() FROM t_pg")) {
                        Assert.assertFalse(readAllPlan(rs).contains("| Id |"));
                    }
                    try (ResultSet rs = stmt.executeQuery("EXPLAIN SELECT /*+ query_engine(batch) */ count() FROM t_pg")) {
                        Assert.assertTrue(readAllPlan(rs).contains("| Id |"));
                    }
                    try (ResultSet rs = stmt.executeQuery("EXPLAIN SELECT /*+ query_engine(legacy) */ count() FROM t_pg")) {
                        Assert.assertFalse(readAllPlan(rs).contains("| Id |"));
                    }

                    // Prepared statement executed twice with bind variables on query_engine(batch)
                    try (PreparedStatement ps = conn.prepareStatement("SELECT /*+ query_engine(batch) */ count() FROM t_pg WHERE id > ?")) {
                        ps.setInt(1, 50);
                        try (ResultSet rs = ps.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(50L, rs.getLong(1));
                        }
                        ps.setInt(1, 80);
                        try (ResultSet rs = ps.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(20L, rs.getLong(1));
                        }
                    }

                    // Subsequent unhinted statement still runs on LEGACY (no session leak)
                    final SQLException stillLegacy = Assert.assertThrows(SQLException.class,
                            () -> stmt.executeQuery("EXPLAIN ANALYZE SELECT count() FROM t_pg"));
                    TestUtils.assertContains(stillLegacy.getMessage(), "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
                }

                // 2. HTTP /exec smoke test with query_engine(batch) + cache hits
                try (TestHttpClient http = new TestHttpClient(HttpClientFactory.newPlainTextInstance())) {
                    final String batchSql = "SELECT /*+ query_engine(batch) */ count() c FROM t_pg";
                    final String expectedJson = "{\"query\":\"" + batchSql + "\",\"columns\":[{\"name\":\"c\",\"type\":\"LONG\"}],\"timestamp\":-1,\"dataset\":[[100]],\"count\":1}";
                    http.assertGet("/exec", expectedJson, batchSql, "localhost", httpPort, null, null, null);
                    // Second execution hits HTTP query cache cleanly
                    http.assertGet("/exec", expectedJson, batchSql, "localhost", httpPort, null, null, null);

                    // Unhinted query still executes cleanly on LEGACY
                    final String unhintedSql = "SELECT count() c FROM t_pg";
                    final String unhintedJson = "{\"query\":\"" + unhintedSql + "\",\"columns\":[{\"name\":\"c\",\"type\":\"LONG\"}],\"timestamp\":-1,\"dataset\":[[100]],\"count\":1}";
                    http.assertGet("/exec", unhintedJson, unhintedSql, "localhost", httpPort, null, null, null);
                }
            }
        });
    }

    @Test
    public void testQueryProgressLogsHintedEngine() throws Exception {
        final LogCapture capture = new LogCapture();
        LogFactory.enableGuaranteedLogging(QueryProgress.class);
        try {
            capture.start();
            assertMemoryLeak(() -> {
                createTables();
                withQueryEngine(QueryEngine.LEGACY, () -> {
                    final String batchSql = "SELECT /*+ query_engine(batch) */ count() qe_logged_batch FROM ja";
                    try (RecordCursorFactory factory = select(batchSql)) {
                        Assert.assertEquals(QueryEngine.BATCH, ((QueryProgress) factory).getQueryEngine());
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(5L, cursor.getRecord().getLong(0));
                        }
                    }
                    capture.drain();
                    capture.assertLoggedRE("exe \\[id=.*qe_logged_batch.*engine=batch");
                    capture.assertLoggedRE("fin \\[id=.*qe_logged_batch.*engine=batch");
                });

                withQueryEngine(QueryEngine.BATCH, () -> {
                    final String legacySql = "SELECT /*+ query_engine(legacy) */ count() qe_logged_legacy FROM ja";
                    try (RecordCursorFactory factory = select(legacySql)) {
                        Assert.assertEquals(QueryEngine.LEGACY, ((QueryProgress) factory).getQueryEngine());
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(5L, cursor.getRecord().getLong(0));
                        }
                    }
                    capture.drain();
                    capture.assertLoggedRE("exe \\[id=.*qe_logged_legacy.*engine=legacy");
                    capture.assertLoggedRE("fin \\[id=.*qe_logged_legacy.*engine=legacy");
                });
            });
        } finally {
            capture.stop();
            LogFactory.disableGuaranteedLogging(QueryProgress.class);
        }
    }

    private static String readAllPlan(ResultSet rs) throws SQLException {
        final StringSink sink = new StringSink();
        while (rs.next()) {
            sink.put(rs.getString(1)).put('\n');
        }
        return sink.toString();
    }

    private static RecordCursorFactory unwrapFactory(RecordCursorFactory factory) {
        RecordCursorFactory cur = factory;
        if (cur instanceof QueryProgress progress) {
            cur = progress.getBaseFactory();
        }
        return StaleViewCheckFactory.unwrap(cur);
    }

    private void assertEffectiveEngine(QueryEngine expectedEngine, String sql, String expectedRows) throws Exception {
        final QueryEngine callerEngine = sqlExecutionContext.getQueryEngine();
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            try (
                    RecordCursorFactory factory = cq.getRecordCursorFactory();
                    Operation op = cq.getOperation()
            ) {
                Assert.assertNull(sql, op);
                Assert.assertNotNull(sql, factory);
                Assert.assertTrue(sql, factory instanceof QueryProgress);
                Assert.assertEquals(sql, expectedEngine, ((QueryProgress) factory).getQueryEngine());
                Assert.assertEquals(sql, expectedEngine == QueryEngine.BATCH, unwrapFactory(factory) instanceof BatchRecordCursorFactory);
                final StringSink sink = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expectedRows, cursor, factory.getMetadata(), true, sink);
                }
            } finally {
                cq.closeAllButSelect();
            }
        }
        Assert.assertEquals("caller context engine leaked for: " + sql, callerEngine, sqlExecutionContext.getQueryEngine());
    }

    private void assertExplainPlanHintNotes(QueryEngine contextEngine, String explainSql, String... expectedNotes) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(contextEngine);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery cq = compiler.compile(explainSql, sqlExecutionContext);
            try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                Assert.assertNotNull(explainSql, factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getStrA(0);
                    }
                }
                final ObjList<String> actual = new ObjList<>();
                compiler.getPlanHintsForTesting().addNotes(actual);
                Assert.assertEquals(explainSql + " -> " + actual, expectedNotes.length, actual.size());
                for (int i = 0; i < expectedNotes.length; i++) {
                    Assert.assertEquals(explainSql, expectedNotes[i], actual.getQuick(i));
                }
            } finally {
                cq.closeAllButSelect();
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private void assertIgnoredNotes(QueryEngine contextEngine, String sql, String... notes) throws Exception {
        final String plan = explain(contextEngine, sql);
        final StringBuilder expected = new StringBuilder();
        for (String note : notes) {
            if (!note.isEmpty()) {
                expected.append("  - ").append(note).append('\n');
            }
        }
        final StringBuilder actual = new StringBuilder();
        plan.lines().filter(line -> line.contains(" ignored: ")).forEach(line -> actual.append(line).append('\n'));
        Assert.assertEquals(sql + '\n' + plan, expected.toString(), actual.toString());
    }

    private void assertSyntaxError(String hints, String... notes) throws Exception {
        final int position = "EXPLAIN SELECT /*+ ".length() + hints.indexOf('^');
        for (int i = 0; i < notes.length; i++) {
            notes[i] += " [position=" + position + ']';
        }
        final String sql = "SELECT /*+ " + hints.replace("^", "") + "*/" + JOIN_QUERY;
        assertIgnoredNotes(QueryEngine.BATCH, sql, notes);
        TestUtils.assertEquals(sql, EXPECTED_JOIN_ROWS, rows(QueryEngine.BATCH, sql));
        TestUtils.assertEquals(sql, EXPECTED_JOIN_ROWS, rows(QueryEngine.LEGACY, sql));
    }

    private void createTables() throws SqlException {
        execute("CREATE TABLE ja (id INT, k INT)");
        execute("CREATE TABLE jb (id INT, k INT)");
        execute("INSERT INTO ja VALUES (1, 10), (2, 20), (3, 30), (4, 50), (5, 60)");
        execute("INSERT INTO jb VALUES (11, 10), (12, 20), (13, 20), (14, 40)");
    }
}
