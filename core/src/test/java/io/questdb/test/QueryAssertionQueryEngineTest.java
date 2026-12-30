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

package io.questdb.test;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.cairo.TestExecutionMode.EngineMode;
import io.questdb.test.cairo.TestExecutionMode.ReadMode;
import io.questdb.test.cairo.TestSqlExecutionContext;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Tests the single-engine-per-run behavior of {@link QueryAssertion} and {@link AbstractCairoTest}:
 * each assertion compiles and executes once on the execution context's active {@link QueryEngine},
 * selects {@code withBatchPlan*} when provided on {@link QueryEngine#BATCH} (falling back to
 * {@code withPlan*} otherwise), relaxes legacy-only factory declarations only under
 * {@code -Dquestdb.test.query.engine=batch}, and resets leaked engine state in
 * {@link AbstractCairoTest#setUp()}.
 */
public class QueryAssertionQueryEngineTest extends AbstractCairoTest {
    private static final String CREATE_T = "CREATE TABLE t AS (SELECT x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY";
    private static final String EXPECTED_V = "v\n1\n2\n3\n";
    private static final String LEGACY_SCAN_PLAN = """
            PageFrame
                Row forward scan
                Frame forward scan on: t
            """;

    @Test
    public void testBatchRelaxedModeVsStrictExplicitBatchContext() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            final String sql = "SELECT v, ts FROM t";
            final String expected = """
                    v\tts
                    1\t1970-01-01T00:00:01.000000Z
                    2\t1970-01-01T00:00:02.000000Z
                    3\t1970-01-01T00:00:03.000000Z
                    """;
            if (Overrides.isBatchTestEngine()) {
                // Under -Dquestdb.test.query.engine=batch, legacy-only implementation checks (base factory
                // class, random access, and concrete size) follow the batch factory's own declarations,
                // while column types, timestamp and row data remain strictly asserted.
                assertQuery(sql)
                        .noLeakCheck()
                        .withBaseFactoryClass(PageFrameRecordCursorFactory.class)
                        .columnType(0, ColumnType.LONG)
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
                Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                        .noLeakCheck()
                        .columnType(0, ColumnType.INT)
                        .timestamp("ts")
                        .returns(expected));
                Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("v\tts\n99\t1970-01-01T00:00:01.000000Z\n"));
            } else {
                // Under default -Dquestdb.test.query.engine=legacy, a test that explicitly switches the
                // context to BATCH keeps strict factory and exact row-order assertions so batch-specific
                // tests are never weakened; explicit withOrderQuery() still invokes PlanOrderOracle.
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBaseFactoryClass(PageFrameRecordCursorFactory.class)
                            .noRandomAccess()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expected));
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expected));
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expected);
                    final String groupBy = "SELECT v, count() c FROM t GROUP BY v";
                    final String actualOrder = printOn(QueryEngine.BATCH, groupBy);
                    final String reversedOrder = reverseDataLines(actualOrder);
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(groupBy)
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .returns(reversedOrder));
                    assertQuery(groupBy)
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withOrderQuery(groupBy)
                            .returns(reversedOrder);
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
        });
    }

    @Test
    public void testIsExplainSkipsLeadingWhitespaceAndSqlComments() {
        final ObjList<String> explainCases = new ObjList<>(
                "EXPLAIN SELECT 1",
                "  \n\texplain select 1",
                "-- line comment\nEXPLAIN SELECT 1",
                "-- line comment\r\nEXPLAIN (FORMAT TEXT) SELECT 1",
                "/* block comment */ EXPLAIN SELECT 1",
                "/* multi\nline */ -- another\n /* trailing **/ EXPLAIN SELECT 1",
                "/**/EXPLAIN SELECT 1",
                "/* outer /* inner */ still comment */ EXPLAIN SELECT 1",
                "/* /* /* */ */ */ EXPLAIN SELECT 1"
        );
        for (int i = 0, n = explainCases.size(); i < n; i++) {
            final String sql = explainCases.getQuick(i);
            Assert.assertTrue("expected isExplain=true for: " + sql, QueryAssertion.isExplain(sql));
        }

        final ObjList<String> nonExplainCases = new ObjList<>(
                "",
                "   \t\n  ",
                "SELECT 1",
                "-- EXPLAIN SELECT 1",
                "/* EXPLAIN */ SELECT 1",
                "/* unterminated comment",
                "/*/ EXPLAIN SELECT 1",
                "/* outer /* inner */ EXPLAIN SELECT 1",
                "/* a /*/",
                "/* /*/ */ EXPLAIN SELECT 1",
                "explain_table",
                "explain1 FROM t"
        );
        for (int i = 0, n = nonExplainCases.size(); i < n; i++) {
            final String sql = nonExplainCases.getQuick(i);
            Assert.assertFalse("expected isExplain=false for: " + sql, QueryAssertion.isExplain(sql));
        }
    }

    @Test
    public void testPlanAssertionsSelectActiveEnginePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            final String sql = "SELECT v FROM t";
            try (QuietCloseable ignored = TestExecutionMode.freezeReadMode()) {
                final String batchPlan = explainOn(QueryEngine.BATCH, sql);
                TestUtils.assertContains(batchPlan, "Table Scan");

                // Combined legacy + batch plan expectations pass on whichever engine is active.
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .withPlan(LEGACY_SCAN_PLAN)
                        .withBatchPlan(batchPlan)
                        .returns(EXPECTED_V);
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .withPlan(LEGACY_SCAN_PLAN)
                        .withBatchPlan("QUERY PLAN\n" + batchPlan)
                        .returns(EXPECTED_V);
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanOf("SELECT v FROM t WHERE true")
                        .withBatchPlanOf("SELECT v FROM t")
                        .withPlanContaining("Frame forward scan on: t")
                        .withPlanNotContaining("Table Scan")
                        .withPlanMatching(Pattern.compile("Row\\s+forward\\s+scan"))
                        .withPlanMatching("Frame\\s+forward\\s+scan")
                        .withBatchPlanContaining("Table Scan")
                        .withBatchPlanNotContaining("PageFrame")
                        .withBatchPlanMatching(Pattern.compile("Table\\s+Scan"))
                        .withBatchPlanMatching("Table\\s+Scan")
                        .returns(EXPECTED_V);

                // Plan-only terminals with paired batch plans and additive chaining.
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlan(batchPlan)
                        .assertsPlan(LEGACY_SCAN_PLAN);
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanOf("SELECT v FROM t")
                        .assertsPlanOf("SELECT v FROM t");
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanNotContaining("Table Scan")
                        .withBatchPlanContaining("Table Scan")
                        .withBatchPlanNotContaining("PageFrame")
                        .assertsPlanContaining("PageFrame");
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining("PageFrame")
                        .withBatchPlanMatching("Table\\s+Scan")
                        .assertsPlanMatching("Row\\s+forward\\s+scan");
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanMatching(Pattern.compile("Table\\s+Scan"))
                        .assertsPlanMatching(Pattern.compile("Row\\s+forward\\s+scan"));

                // Duplicate exact/query plan combinations and unsupported logical-plan options throw IllegalStateException.
                Assert.assertThrows(IllegalStateException.class,
                        () -> assertQuery(sql).noLeakCheck().withPlan(LEGACY_SCAN_PLAN).assertsPlan(LEGACY_SCAN_PLAN));
                Assert.assertThrows(IllegalStateException.class,
                        () -> assertQuery(sql).noLeakCheck().withPlanOf(sql).assertsPlanOf(sql));
                Assert.assertThrows(IllegalStateException.class,
                        () -> assertQuery(sql).noLeakCheck().withBatchPlan(batchPlan).assertsLogicalPlan(""));
                Assert.assertThrows(IllegalStateException.class,
                        () -> assertQuery(sql).noLeakCheck().fullFatJoins().assertsLogicalPlan(""));

                // Engine-specific mismatch checks: each engine checks only its own plan expectation.
                if (!isBatchEngine()) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlan("WRONG BATCH PLAN\n")
                            .assertsPlan(LEGACY_SCAN_PLAN);
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlan(batchPlan)
                            .assertsPlan("WRONG LEGACY PLAN\n"));
                } else {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlan(batchPlan)
                            .assertsPlan("WRONG LEGACY PLAN\n");
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlan("WRONG BATCH PLAN\n")
                            .assertsPlan(LEGACY_SCAN_PLAN));
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanContaining("PageFrame")
                            .assertsPlan(LEGACY_SCAN_PLAN));
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanNotContaining("Table Scan")
                            .assertsPlan(LEGACY_SCAN_PLAN));
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanMatching("NoSuchOperator")
                            .assertsPlan(LEGACY_SCAN_PLAN));
                    Assert.assertThrows(AssertionError.class, () -> assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanOf("SELECT v FROM t ORDER BY v DESC")
                            .assertsPlan(LEGACY_SCAN_PLAN));

                    // On BATCH without withBatchPlan*, withPlan*/assertsPlan* assert directly against the batch plan.
                    assertQuery(sql).noLeakCheck().withPlan(batchPlan).returns(EXPECTED_V);
                    assertQuery(sql).noLeakCheck().assertsPlan(batchPlan);
                    assertQuery(sql).noLeakCheck().assertsPlanContaining("Table Scan");
                    assertQuery(sql).noLeakCheck().assertsPlanNotContaining("PageFrame");
                    assertQuery(sql).noLeakCheck().assertsPlanMatching("Table\\s+Scan");
                    assertQuery(sql).noLeakCheck().assertsPlanOf(sql);
                    // A legacy-only plan without withBatchPlan* naturally fails on BATCH with a plan mismatch.
                    Assert.assertThrows(AssertionError.class,
                            () -> assertQuery(sql).noLeakCheck().withPlan(LEGACY_SCAN_PLAN).returns(EXPECTED_V));
                    Assert.assertThrows(AssertionError.class,
                            () -> assertQuery(sql).noLeakCheck().assertsPlan(LEGACY_SCAN_PLAN));
                }
            }
        });
    }

    @Test
    public void testRawExplainQueriesWithCommentsAndBatchPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            try (QuietCloseable ignored = TestExecutionMode.freezeReadMode()) {
                final String batchPlan = explainOn(QueryEngine.BATCH, "SELECT v FROM t");
                final String legacyWithHeader = "QUERY PLAN\n" + LEGACY_SCAN_PLAN;
                final String batchWithHeader = "QUERY PLAN\n" + batchPlan;

                // Raw EXPLAIN with leading SQL comments and withBatchPlan (with and without QUERY PLAN header).
                assertQuery("-- leading comment\n/* block */ EXPLAIN SELECT v FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan(batchPlan)
                        .returns(legacyWithHeader);
                assertQuery("/* outer /* inner */ */ EXPLAIN SELECT v FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan(batchWithHeader)
                        .returns(legacyWithHeader);
                assertQuery("/* block */ EXPLAIN SELECT v FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Table Scan")
                        .withBatchPlanNotContaining("PageFrame")
                        .returns(legacyWithHeader);

                // fullFatJoins() on raw EXPLAIN handles withBatchPlan* uniformly on BATCH.
                assertQuery("EXPLAIN SELECT v FROM t")
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan(batchWithHeader)
                        .returns(legacyWithHeader);
                assertQuery("EXPLAIN SELECT v FROM t")
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Table Scan")
                        .withBatchPlanNotContaining("PageFrame")
                        .returns(legacyWithHeader);

                if (isBatchEngine()) {
                    Assert.assertThrows(AssertionError.class, () -> assertQuery("EXPLAIN SELECT v FROM t")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("PageFrame")
                            .returns(legacyWithHeader));
                    Assert.assertThrows(AssertionError.class, () -> assertQuery("EXPLAIN SELECT v FROM t")
                            .noLeakCheck()
                            .fullFatJoins()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("PageFrame")
                            .returns(legacyWithHeader));
                }

                // Raw EXPLAIN without withBatchPlan* compares directly against expected on the active engine.
                assertQuery("EXPLAIN SELECT v FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(isBatchEngine() ? batchWithHeader : legacyWithHeader);
            }
        });
    }

    @Test
    public void testSetUpResetsLeakedQueryEngine() throws Exception {
        final QueryEngine suiteEngine = configuration.getSqlQueryEngine();
        final QueryEngine otherEngine = suiteEngine == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
        sqlExecutionContext.setQueryEngine(otherEngine);
        Assert.assertEquals(otherEngine, sqlExecutionContext.getQueryEngine());
        super.tearDown();
        super.setUp();
        Assert.assertEquals(
                "AbstractCairoTest.setUp() must reset sqlExecutionContext to configuration.getSqlQueryEngine()",
                suiteEngine,
                sqlExecutionContext.getQueryEngine()
        );
    }

    @Test
    public void testSingleExecutionPerAssertionAcrossTerminals() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            final AtomicInteger batchCompiles = new AtomicInteger();
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                    batchCompiles.incrementAndGet();
                }

                @Override
                public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
                }
            });
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final int expectedPerQuery = isBatchEngine() ? 1 : 0;

                // 1. returns()
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t").noLeakCheck().expectSize().returns(EXPECTED_V);
                Assert.assertEquals("returns()", expectedPerQuery, batchCompiles.get());

                // 2. withCompiler() + returns() (also verifies batch factory memory snapshot)
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t").noLeakCheck().withCompiler(compiler).expectSize().returns(EXPECTED_V);
                Assert.assertEquals("withCompiler().returns()", expectedPerQuery, batchCompiles.get());

                // 3. fullFatJoins() + returns()
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t").noLeakCheck().fullFatJoins().expectSize().returns(EXPECTED_V);
                Assert.assertEquals("fullFatJoins().returns()", expectedPerQuery, batchCompiles.get());

                // 4. mutateWith() + returns(before, after)
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t")
                        .noLeakCheck()
                        .mutateWith("INSERT INTO t VALUES (4, '1970-01-01T00:00:04.000000Z')")
                        .expectSize()
                        .returns(EXPECTED_V, EXPECTED_V + "4\n");
                Assert.assertEquals("mutateWith().returns(before, after)", expectedPerQuery, batchCompiles.get());

                // 5. fails() - compile-time error (0 batch generates) and runtime error (1 batch generate on BATCH)
                batchCompiles.set(0);
                assertQuery("SELECT v::int::uuid FROM t").noLeakCheck().fails(13, "cast");
                Assert.assertEquals("compile-time fails()", 0, batchCompiles.get());

                batchCompiles.set(0);
                assertQuery("SELECT (CASE WHEN v = 2 THEN 'bad' ELSE '1' END)::DECIMAL(4, 2) FROM t")
                        .noLeakCheck()
                        .failsWith("inconvertible");
                Assert.assertEquals("runtime fails()", expectedPerQuery, batchCompiles.get());

                // 6. assertBinds()
                final ObjList<BindVarTuple> bindCases = new ObjList<>();
                bindCases.add(BindVarTuple.ok("v > 2", "v\n3\n4\n", b -> b.setLong(0, 2)));
                bindCases.add(BindVarTuple.ok("v > 3", "v\n4\n", b -> b.setLong(0, 3)));
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t WHERE v > $1").noLeakCheck().assertBinds(bindCases);
                Assert.assertEquals("assertBinds()", expectedPerQuery, batchCompiles.get());

                // 6b. assertBinds() with a bind-variable type change recompiles cleanly on TableReferenceOutOfDateException
                final ObjList<BindVarTuple> typeChangeCases = new ObjList<>();
                typeChangeCases.add(BindVarTuple.ok("long bind", "v\n3\n4\n", b -> b.setLong(0, 2L)));
                typeChangeCases.add(BindVarTuple.ok("int bind", "v\n4\n", b -> b.setInt(0, 3)));
                typeChangeCases.add(BindVarTuple.fails(
                        "bad type",
                        isBatchEngine() ? "inconvertible" : "unsupported bind variable type: STRING",
                        b -> b.setStr(0, "not-a-number")
                ));
                typeChangeCases.add(BindVarTuple.ok("recover after failing bind", "v\n2\n3\n4\n", b -> b.setLong(0, 1L)));
                assertQuery("SELECT v FROM t WHERE v > $1").noLeakCheck().assertBinds(typeChangeCases);

                // 7. mutateStepwise()
                final ObjList<MutationStep> steps = new ObjList<>();
                steps.add(MutationStep.of("INSERT INTO t VALUES (5, '1970-01-01T00:00:05.000000Z')", EXPECTED_V + "4\n5\n"));
                steps.add(MutationStep.of("INSERT INTO t VALUES (6, '1970-01-01T00:00:06.000000Z')", EXPECTED_V + "4\n5\n6\n"));
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t").noLeakCheck().expectSize().mutateStepwise(steps);
                Assert.assertEquals("mutateStepwise()", expectedPerQuery, batchCompiles.get());

                // 8. returnsOnce() on a time-varying query (explicitly testing the returnsOnce terminal)
                batchCompiles.set(0);
                currentMicros = 0L;
                sqlExecutionContext.initNow();
                try {
                    assertQuery("SELECT now()").noLeakCheck().returnsOnce("now\n1970-01-01T00:00:00.000000Z\n");
                } finally {
                    currentMicros = -1L;
                }
                Assert.assertEquals("returnsOnce()", expectedPerQuery, batchCompiles.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });

        // 9. returnsRecords() (always leak-checked, so run outside outer assertMemoryLeak)
        final AtomicInteger recordCompiles = new AtomicInteger();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
                recordCompiles.incrementAndGet();
            }

            @Override
            public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
            }
        });
        try {
            final Record[] expectedRecords = new Record[]{
                    new SingleLongRecord(1L),
                    new SingleLongRecord(2L)
            };
            assertQuery("SELECT x FROM long_sequence(2)")
                    .expectSize()
                    .returnsRecords(expectedRecords);
            Assert.assertEquals("returnsRecords()", isBatchEngine() ? 1 : 0, recordCompiles.get());
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
        }
    }

    @Test
    public void testStripBatchReadDetailsNormalizesOnlyReadModeLines() {
        // 1. Scan whose sole detail is read: io drops the details block and blank line cleanly.
        final String onlyRead = """
                -------------------------------------
                | Id | Operation  | Table | Workers |
                -------------------------------------
                |  0 | Table Scan | t     |       1 |
                -------------------------------------
                
                  0 - read: io
                """;
        final String bareTable = """
                -------------------------------------
                | Id | Operation  | Table | Workers |
                -------------------------------------
                |  0 | Table Scan | t     |       1 |
                -------------------------------------
                """;
        TestUtils.assertEquals(bareTable, QueryAssertion.stripBatchReadDetails(onlyRead));

        // 2. Scan with filter + read: direct_io + read after filter keeps filter only.
        final String withFilter = """
                --------------------------------------
                | Id | Operation   | Table | Workers |
                --------------------------------------
                |* 0 | Table Scan  | t     |       1 |
                --------------------------------------
                
                  0 - filter: x > 1
                      read: direct_io
                      read after filter: y, z
                """;
        final String expectedFilter = """
                --------------------------------------
                | Id | Operation   | Table | Workers |
                --------------------------------------
                |* 0 | Table Scan  | t     |       1 |
                --------------------------------------
                
                  0 - filter: x > 1
                """;
        TestUtils.assertEquals(expectedFilter, QueryAssertion.stripBatchReadDetails(withFilter));

        // 3. Scan with read: io first followed by output promotes output to carry the node id prefix.
        final String readFirst = """
                -------------------------------------
                | Id | Operation  | Table | Workers |
                -------------------------------------
                |  0 | Table Scan | t     |       1 |
                -------------------------------------
                
                  0 - read: io
                      output: [v LONG]
                """;
        final String expectedOutput = """
                -------------------------------------
                | Id | Operation  | Table | Workers |
                -------------------------------------
                |  0 | Table Scan | t     |       1 |
                -------------------------------------
                
                  0 - output: [v LONG]
                """;
        TestUtils.assertEquals(expectedOutput, QueryAssertion.stripBatchReadDetails(readFirst));

        // 4. Notes following stripped details keep their blank separator line.
        final String withNotes = """
                -------------------------------------
                | Id | Operation  | Table | Workers |
                -------------------------------------
                |  0 | Table Scan | t     |       1 |
                -------------------------------------
                
                  0 - read: direct_io
                
                  - runs on one thread as parallel(1) says
                """;
        final String expectedNotes = """
                -------------------------------------
                | Id | Operation  | Table | Workers |
                -------------------------------------
                |  0 | Table Scan | t     |       1 |
                -------------------------------------
                
                  - runs on one thread as parallel(1) says
                """;
        TestUtils.assertEquals(expectedNotes, QueryAssertion.stripBatchReadDetails(withNotes));
    }

    @Test
    public void testWithQueryEngineOverridesAndRestoresContext() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            final AtomicInteger batchCompiles = new AtomicInteger();
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                    batchCompiles.incrementAndGet();
                }
            });
            try {
                // Explicit withQueryEngine(LEGACY) runs on LEGACY and restores initial context engine.
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t")
                        .noLeakCheck()
                        .withQueryEngine(QueryEngine.LEGACY)
                        .expectSize()
                        .returns(EXPECTED_V);
                Assert.assertEquals(0, batchCompiles.get());
                Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());

                // Explicit withQueryEngine(BATCH) runs on BATCH with strict factory assertions and restores context.
                batchCompiles.set(0);
                assertQuery("SELECT v FROM t")
                        .noLeakCheck()
                        .withQueryEngine(QueryEngine.BATCH)
                        .noRandomAccess()
                        .expectSize()
                        .returns(EXPECTED_V);
                Assert.assertEquals(1, batchCompiles.get());
                Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());

                // Restores context even when the assertion fails.
                Assert.assertThrows(AssertionError.class, () -> assertQuery("SELECT v FROM t")
                        .noLeakCheck()
                        .withQueryEngine(QueryEngine.BATCH)
                        .expectSize()
                        .returns(EXPECTED_V));
                Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testWithOrderQueryComparesBatchOutputThroughPlanOrderOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, '2024-01-01T00:00:01Z'), (2, '2024-01-01T00:00:03Z')");
            execute("INSERT INTO s VALUES (10, '2024-01-01T00:00:00Z'), (20, '2024-01-01T00:00:02Z')");
            final String descLeftAsof = "SELECT m.id mid, s.id sid FROM (SELECT * FROM m ORDER BY ts DESC) m ASOF JOIN s";
            final String reference = "SELECT m.id mid, s.id sid FROM m ASOF JOIN s";
            if (!isBatchEngine()) {
                assertQuery(descLeftAsof)
                        .noLeakCheck()
                        .fails(descLeftAsof.indexOf("ASOF"), "left side of time series join doesn't have ASC timestamp order");
            } else {
                // withOrderQuery lets PlanOrderOracle inspect the legacy-compilable reference query
                // when comparing rows of a batch-only unsorted ASOF join.
                assertQuery(descLeftAsof)
                        .noLeakCheck()
                        .withOrderQuery(reference)
                        .noRandomAccess()
                        .returns("""
                                mid\tsid
                                1\t10
                                2\t20
                                """);
                Assert.assertThrows(AssertionError.class, () -> assertQuery(descLeftAsof)
                        .noLeakCheck()
                        .withOrderQuery(reference)
                        .noRandomAccess()
                        .returns("""
                                mid\tsid
                                1\t99
                                2\t20
                                """));
                // Unordered GROUP BY: PlanOrderOracle accepts a permuted row order on BATCH and rejects wrong values.
                assertQuery("SELECT id, count() c FROM m GROUP BY id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tc
                                2\t1
                                1\t1
                                """);
                Assert.assertThrows(AssertionError.class, () -> assertQuery("SELECT id, count() c FROM m GROUP BY id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tc
                                2\t99
                                1\t1
                                """));
            }
        });
    }

    @Test
    public void testExpectedReadModeDetailsAreNeverStrippedUnderRandomMode() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            // Capture the exact MMAP batch plan from the compiler so spacing matches.
            final String actualMmapPlan;
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.MMAP, 42L, "NoStrip#capture")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
                actualMmapPlan = explainOn(QueryEngine.BATCH, "SELECT v FROM t");
            }
            final String planExpectingDirectIo = actualMmapPlan + "\n  0 - read: direct_io\n";
            final String planExpectingLateRead = actualMmapPlan + "\n  0 - read after filter: [v]\n";

            // Find a seed whose first random query draw is MMAP so asserting read: direct_io or read after filter MUST fail.
            long mmapSeed = 1L;
            while (TestExecutionMode.selectQueryReadMode(mmapSeed, TestExecutionMode.hashTestId("NoStrip#fail"), 0L) != ScanReadMode.MMAP) {
                mmapSeed++;
            }
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, mmapSeed, "NoStrip#fail")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
                try (QuietCloseable frozen = TestExecutionMode.freezeReadMode()) {
                    Assert.assertThrows(
                            "expected plan asserting read: direct_io must NOT be stripped under ReadMode.RANDOM",
                            AssertionError.class,
                            () -> assertQuery("SELECT v FROM t")
                                    .noLeakCheck()
                                    .withBatchPlan(planExpectingDirectIo)
                                    .assertsPlan(LEGACY_SCAN_PLAN)
                    );
                    Assert.assertThrows(
                            "expected plan asserting read after filter must NOT be stripped under ReadMode.RANDOM",
                            AssertionError.class,
                            () -> assertQuery("SELECT v FROM t")
                                    .noLeakCheck()
                                    .withBatchPlan(planExpectingLateRead)
                                    .assertsPlan(LEGACY_SCAN_PLAN)
                    );
                    Assert.assertThrows(
                            "raw EXPLAIN asserting read: direct_io must NOT be stripped under ReadMode.RANDOM",
                            AssertionError.class,
                            () -> assertQuery("EXPLAIN SELECT v FROM t")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("QUERY PLAN\n" + planExpectingDirectIo)
                    );
                }
            }

            // Observing configuration.getBatchReadMode() (making isReadModeObserved() true) disables stripping too.
            long ioSeed = 1L;
            while (TestExecutionMode.selectTestReadMode(ioSeed, TestExecutionMode.hashTestId("NoStrip#observed")) != ScanReadMode.IO) {
                ioSeed++;
            }
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, ioSeed, "NoStrip#observed")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
                Assert.assertEquals(ScanReadMode.IO, configuration.getBatchReadMode());
                Assert.assertTrue(TestExecutionMode.isReadModeObserved());
                Assert.assertThrows(
                        "observing read mode must disable silent stripping of read: io",
                        AssertionError.class,
                        () -> assertQuery("SELECT v FROM t")
                                .noLeakCheck()
                                .withBatchPlan(actualMmapPlan)
                                .assertsPlan(LEGACY_SCAN_PLAN)
                );
            }

            // Wrapping a pinned CairoTestConfiguration in CairoConfigurationWrapper still disables stripping.
            engine.releaseInactive();
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "NoStrip#wrapped")) {
                final CairoConfiguration wrapped = new CairoConfigurationWrapper(configuration);
                try (CairoEngine wrappedEngine = new CairoEngine(wrapped)) {
                    try (SqlExecutionContext wrappedCtx = new SqlExecutionContextImpl(wrappedEngine, 1)
                            .with(AllowAllSecurityContext.INSTANCE)) {
                        wrappedCtx.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertThrows(
                                "wrapped pinned CairoTestConfiguration must disable silent stripping",
                                AssertionError.class,
                                () -> assertQuery("SELECT v FROM t")
                                        .withEngine(wrappedEngine)
                                        .withContext(wrappedCtx)
                                        .noLeakCheck()
                                        .withBatchPlan(actualMmapPlan)
                                        .assertsPlan(LEGACY_SCAN_PLAN)
                        );
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, (String) null);
            }
        });
    }

    @Test
    public void testPairedPlanCompilationsFreezeReadModeUnderRandomMode() throws Exception {
        assertMemoryLeak(() -> {
            execute(CREATE_T);
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "PairedFreeze#test")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
                // Paired assertsPlanOf / withBatchPlanOf and non-text EXPLAIN must never fail due to
                // drawing two different random read modes for the two paired compilations.
                for (int i = 0; i < 15; i++) {
                    assertQuery("SELECT v FROM t")
                            .noLeakCheck()
                            .withBatchPlanOf("SELECT v FROM t")
                            .assertsPlanOf("SELECT v FROM t");
                    assertQuery("EXPLAIN SELECT v FROM t")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Table Scan")
                            .returns("QUERY PLAN\n" + LEGACY_SCAN_PLAN);
                }
            }
        });
    }

    @Test
    public void testStripBatchReadDetailsPreservesTrailingNewline() {
        final String withKeptAndNewline = """
                ------------------------------------
                | Id | Operation  | Table | Workers |
                ------------------------------------
                |  0 | Table Scan | t     |       1 |
                ------------------------------------
                
                  0 - filter: x > 1
                      read: io
                """;
        final String expectedKeptWithNewline = """
                ------------------------------------
                | Id | Operation  | Table | Workers |
                ------------------------------------
                |  0 | Table Scan | t     |       1 |
                ------------------------------------
                
                  0 - filter: x > 1
                """;
        TestUtils.assertEquals(expectedKeptWithNewline, QueryAssertion.stripBatchReadDetails(withKeptAndNewline));

        // Same input without trailing newline must NOT gain a spurious trailing newline.
        final String withKeptNoNewline = withKeptAndNewline.substring(0, withKeptAndNewline.length() - 1);
        final String expectedKeptNoNewline = expectedKeptWithNewline.substring(0, expectedKeptWithNewline.length() - 1);
        TestUtils.assertEquals(expectedKeptNoNewline, QueryAssertion.stripBatchReadDetails(withKeptNoNewline));

        // All details stripped with and without trailing newline.
        final String onlyReadWithNewline = """
                ------------------------------------
                | Id | Operation  | Table | Workers |
                ------------------------------------
                |  0 | Table Scan | t     |       1 |
                ------------------------------------
                
                  0 - read: direct_io
                """;
        final String expectedTableOnlyWithNewline = """
                ------------------------------------
                | Id | Operation  | Table | Workers |
                ------------------------------------
                |  0 | Table Scan | t     |       1 |
                ------------------------------------
                """;
        TestUtils.assertEquals(expectedTableOnlyWithNewline, QueryAssertion.stripBatchReadDetails(onlyReadWithNewline));

        final String onlyReadNoNewline = onlyReadWithNewline.substring(0, onlyReadWithNewline.length() - 1);
        final String expectedTableOnlyNoNewline = expectedTableOnlyWithNewline.substring(0, expectedTableOnlyWithNewline.length() - 1);
        TestUtils.assertEquals(expectedTableOnlyNoNewline, QueryAssertion.stripBatchReadDetails(onlyReadNoNewline));
    }

    private static String reverseDataLines(String printed) {
        final String[] lines = printed.split("\n");
        final StringSink out = new StringSink();
        out.put(lines[0]).put('\n');
        for (int i = lines.length - 1; i >= 1; i--) {
            out.put(lines[i]).put('\n');
        }
        return out.toString();
    }

    private String explainOn(QueryEngine targetEngine, String sql) throws Exception {
        final String out = printOn(targetEngine, "EXPLAIN " + sql);
        Assert.assertTrue(out.startsWith("QUERY PLAN\n"));
        return out.substring("QUERY PLAN\n".length());
    }

    private String printOn(QueryEngine targetEngine, String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(targetEngine);
        try {
            final StringSink out = new StringSink();
            printSql(sql, out);
            return out.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static final class SingleLongRecord implements Record {
        private final long value;

        private SingleLongRecord(long value) {
            this.value = value;
        }

        @Override
        public long getLong(int col) {
            Assert.assertEquals(0, col);
            return value;
        }
    }
}
