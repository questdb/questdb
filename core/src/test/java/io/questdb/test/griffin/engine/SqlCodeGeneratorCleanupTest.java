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

package io.questdb.test.griffin.engine;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.legacy.griffin.LegacyPlannerImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.GenerationStepContext;
import io.questdb.test.tools.FaultInjectedException;
import io.questdb.test.tools.FaultInjectingConfiguration;
import io.questdb.test.tools.FaultInjectingConfiguration.FaultMethod;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class SqlCodeGeneratorCleanupTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        // enables the test_fault() instrumentation
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        super.setUp();
    }

    @Test
    public void testCompilerReturnKeepsTheCompiledQueryReadable() throws Exception {
        // Returning a compiler to the pool resets the flyweight CompiledQuery, so that an idle pooled
        // compiler does not pin factories. Ownership of the extracted RecordCursorFactory has already
        // transferred to the caller, so the factory must stay open and readable after the return.
        assertMemoryLeak(() -> {
            createPartitionedTable("x");
            final CompiledQuery compiledQuery;
            final RecordCursorFactory factory;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiledQuery = compiler.compile("SELECT name FROM table_partitions('x')", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.SELECT, compiledQuery.getType());
                factory = compiledQuery.getRecordCursorFactory();
                Assert.assertNotNull(factory);
            }
            try (RecordCursorFactory f = factory) {
                Assert.assertEquals(CompiledQuery.NONE, compiledQuery.getType());
                Assert.assertNull(compiledQuery.getRecordCursorFactory());
                assertHasRows(f);
            }
        });
    }

    @Test
    public void testDiscardedRetryAttemptReleasesItsFactory() throws Exception {
        // Advance the row-expiry policy epoch while the first insert-select attempt is in flight.
        // The compiler discards that attempt and re-parses through the shared reset, which closes
        // the discarded attempt's factory. The statement still lands its rows.
        assertMemoryLeak(() -> {
            createPartitionedTable("x");
            execute("CREATE TABLE dst (name VARCHAR)");
            final AtomicInteger attempts = new AtomicInteger();
            SqlCompilerImpl.setInsertSelectFactoryGenerationBarrier(() -> {
                if (attempts.getAndIncrement() == 0) {
                    engine.getMetadataCache().publishExpiryPolicyUpdate();
                }
            });
            try {
                execute("INSERT INTO dst SELECT name FROM table_partitions('x')");
            } finally {
                SqlCompilerImpl.setInsertSelectFactoryGenerationBarrier(null);
            }
            Assert.assertEquals("the first attempt must have been discarded", 2, attempts.get());
            assertQuery("SELECT count() FROM dst").noRandomAccess().expectSize().returns("count\n1\n");
        });
    }

    @Test
    public void testGenerationFailureBelowALatestByHoistReleasesItsFactory() throws Exception {
        // The latest-by hoist relocates the WHERE clause across query shapes; when generation fails
        // mid-flight, compiler cleanup must still close the table function factory without leaking.
        assertMemoryLeak(() -> {
            createPartitionedTable("x");
            execute("CREATE TABLE y (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO y VALUES ('2024-01-01T00:00:00.000000Z', '2024-01-01')");
            execute("CREATE TABLE dst (s SYMBOL)");
            SqlCompilerImpl.setInsertSelectFactoryGenerationBarrier(() -> {
                throw new RuntimeException("generation failed");
            });
            try {
                execute("""
                        INSERT INTO dst
                        SELECT s FROM y
                        WHERE s IN (SELECT name FROM table_partitions('x'))
                        LATEST ON ts PARTITION BY s""");
                Assert.fail("expected the forced generation failure");
            } catch (RuntimeException e) {
                TestUtils.assertContains(e.getMessage(), "generation failed");
            } finally {
                SqlCompilerImpl.setInsertSelectFactoryGenerationBarrier(null);
            }
        });
    }

    @Test
    public void testLegacyAsyncGroupByConstructorFailureClosesAdoptedResourcesOnce() throws Exception {
        assertLegacyConstructorFailuresCloseOnce(
                FaultMethod.CIRCUIT_BREAKER_CONFIGURATION,
                4,
                true,
                "SELECT sym, sum(CASE WHEN " + TestFaultFunctionFactory.CALL + " THEN price ELSE 0 END) FROM trades GROUP BY sym"
        );
    }

    @Test
    public void testLegacyAsyncWindowJoinConstructorFailureClosesAdoptedResourcesOnce() throws Exception {
        assertLegacyConstructorFailuresCloseOnce(
                FaultMethod.SQL_AS_OF_JOIN_LOOK_AHEAD,
                4,
                true,
                "SELECT t.ts, t.price, sum(p.px) FROM (SELECT * FROM trades WHERE price > 10 AND "
                        + TestFaultFunctionFactory.CALL + ") t WINDOW JOIN prices p ON (t.sym = p.sym AND "
                        + TestFaultFunctionFactory.CALL + ") RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING",
                "SELECT t.ts, t.price, sum(p.px) FROM (SELECT * FROM trades WHERE price > 10 AND "
                        + TestFaultFunctionFactory.CALL + ") t WINDOW JOIN prices p ON (t.price > p.px AND "
                        + TestFaultFunctionFactory.CALL + ") RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING"
        );
    }

    @Test
    public void testLegacyCachedWindowConstructorFailureClosesAdoptedResourcesOnce() throws Exception {
        assertLegacyConstructorFailuresCloseOnce(
                FaultMethod.SQL_WINDOW_STORE_PAGE_SIZE,
                1,
                false,
                // Random-access base -> CachedWindowLightRecordCursorFactory
                "SELECT sym, ts, sum(CASE WHEN " + TestFaultFunctionFactory.CALL
                        + " THEN price ELSE 0 END) OVER (PARTITION BY sym ORDER BY price) FROM trades",
                // Non-random-access UNION ALL base -> CachedWindowRecordCursorFactory
                "SELECT sym, ts, sum(CASE WHEN " + TestFaultFunctionFactory.CALL
                        + " THEN price ELSE 0 END) OVER (PARTITION BY sym ORDER BY price) FROM "
                        + "(SELECT sym, price, ts FROM trades UNION ALL SELECT sym, price, ts FROM trades)"
        );
    }

    @Test
    public void testLegacyHashJoinGroupByFilterContextFailuresCloseStolenFiltersOnce() throws Exception {
        // Fails each read of the getter that AsyncFilterContext and every other page frame reducer
        // allocate from, in turn. The build filter context adopts the filter stolen from the build input
        // and frees it when its constructor fails, so the generator must not free it again.
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        final FaultInjectingConfiguration config = new FaultInjectingConfiguration(
                configuration,
                FaultMethod.PAGE_FRAME_REDUCE_ROW_ID_LIST_CAPACITY,
                null,
                false
        );
        TestUtils.assertMemoryLeak(() -> {
            try (
                    CairoEngine faultEngine = new CairoEngine(config);
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(faultEngine, 4)
                            .with(faultEngine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null);
                    SqlCompiler compiler = faultEngine.getSqlCompiler()
            ) {
                context.setParallelGroupByEnabled(true);
                context.setParallelHashJoinGroupByEnabled(true);
                faultEngine.execute("CREATE TABLE r (plant_id INT, energy DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                faultEngine.execute("CREATE TABLE p (plant_id INT, country SYMBOL, capacity DOUBLE)", context);
                faultEngine.execute("""
                        INSERT INTO r SELECT (x % 4)::INT, x::DOUBLE, timestamp_sequence('2024-01-01', 3_600_000_000L)
                        FROM long_sequence(100)""", context);
                faultEngine.execute("INSERT INTO p VALUES (1, 'ES', 5.0), (2, 'IT', 7.0), (3, 'DE', 0.5)", context);
                final String query = "SELECT p.country, count(*) n, sum(r.energy) energy FROM r JOIN p ON r.plant_id = p.plant_id"
                        + " WHERE p.capacity > 1 AND (" + TestFaultFunctionFactory.CALL + " OR p.capacity < 0)"
                        + " AND r.energy > 2 AND (" + TestFaultFunctionFactory.CALL + " OR r.energy < 0) ORDER BY country";
                final String expected = """
                        country\tn\tenergy
                        ES\t24\t1224.0
                        IT\t24\t1248.0
                        """;
                final StringSink planSink = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + query, planSink);
                TestUtils.assertContains(planSink, "Async Hash Join Group By");
                TestUtils.assertContains(planSink, "buildFilter: (1<capacity and (test_fault() or capacity<0))");
                int faultCount = 0;
                for (int skippedReads = 0; ; skippedReads++) {
                    TestFaultFunctionFactory.armCloseFailures(Integer.MAX_VALUE);
                    config.setArmed(true, skippedReads);
                    boolean isCompiled = false;
                    try {
                        try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                            isCompiled = true;
                            config.setArmed(false);
                            final StringSink resultSink = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, resultSink);
                            }
                        } catch (FaultInjectedException e) {
                            faultCount++;
                        }
                        Assert.assertTrue("query must instantiate test_fault()", TestFaultFunctionFactory.created() > 0);
                        Assert.assertEquals(
                                "each test_fault() must be closed exactly once, skipped reads: " + skippedReads,
                                TestFaultFunctionFactory.created(),
                                TestFaultFunctionFactory.closeCalls()
                        );
                    } finally {
                        config.setArmed(false);
                        TestFaultFunctionFactory.disarm();
                    }
                    if (isCompiled) {
                        break;
                    }
                }
                Assert.assertTrue("the sweep must fail the build and probe filter contexts", faultCount >= 2);
            }
        });
    }

    @Test
    public void testLegacySerialWindowJoinConstructorFailureClosesAdoptedResourcesOnce() throws Exception {
        assertLegacyConstructorFailuresCloseOnce(
                FaultMethod.SQL_AS_OF_JOIN_LOOK_AHEAD,
                1,
                false,
                "SELECT t.ts, t.price, sum(p.px) FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym AND "
                        + TestFaultFunctionFactory.CALL + ") RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING",
                "SELECT t.ts, t.price, sum(p.px) FROM trades t WINDOW JOIN prices p ON (t.price > p.px AND "
                        + TestFaultFunctionFactory.CALL + ") RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING"
        );
    }

    @Test
    public void testLimitBoundedInputsDoNotOutliveTheCompile() throws Exception {
        // The generator records the master of each ASOF join and the branches of each UNION ALL, for
        // the LIMITs of the compilation to follow to the parallel hash joins under them. The records
        // hold the compilation's factories, so neither a compilation that returns its factory nor one
        // that fails once it recorded some keeps any, and none pile up over the compilations of one
        // compiler.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 4)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d AS (SELECT (x % 4)::INT k, x * 10 w FROM long_sequence(4))");
            execute("CREATE TABLE q AS (SELECT (x % 4)::INT k, x * 7 p, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(128)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = "SELECT t.v, d.w, q.p FROM t JOIN d ON t.k = d.k ASOF JOIN q ON (k)";
            final String query = join + " UNION ALL " + join + " LIMIT 3";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Union All", "AsOf Join", "Async Hash Join");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    GenerationStepContext context = new GenerationStepContext(engine)
            ) {
                // Each step reads how many inputs the generation has recorded so far.
                final int[] steps = {0};
                final int[] maxRecorded = {0};
                context.setStep(() -> {
                    steps[0]++;
                    maxRecorded[0] = Math.max(maxRecorded[0], compiler.getLimitBoundedInputCount());
                });
                int stepCount = 0;
                for (int i = 0; i < 2; i++) {
                    steps[0] = 0;
                    try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                        stepCount = steps[0];
                        Assert.assertEquals(0, compiler.getLimitBoundedInputCount());
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                    }
                }
                Assert.assertTrue("the generation must record inputs", maxRecorded[0] > 0);
                // Fail the generation at each step in turn: the ones after the first record leave none behind either.
                int failuresAfterRecords = 0;
                for (int i = 0; i < stepCount; i++) {
                    final int failingStep = i;
                    final OutOfMemoryError failure = new OutOfMemoryError("injected generation failure");
                    final int[] recordedAtFailure = {0};
                    steps[0] = 0;
                    context.setStep(() -> {
                        if (steps[0]++ == failingStep) {
                            recordedAtFailure[0] = compiler.getLimitBoundedInputCount();
                            throw failure;
                        }
                    });
                    try (RecordCursorFactory ignored = compiler.compile(query, context).getRecordCursorFactory()) {
                        Assert.fail("expected the generation to fail at step " + failingStep);
                    } catch (OutOfMemoryError e) {
                        Assert.assertSame(failure, e);
                    }
                    Assert.assertEquals(0, compiler.getLimitBoundedInputCount());
                    if (recordedAtFailure[0] > 0) {
                        failuresAfterRecords++;
                    }
                }
                Assert.assertTrue("a failure must follow the first record", failuresAfterRecords > 0);
                context.setStep(null);
                try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                    Assert.assertEquals(0, compiler.getLimitBoundedInputCount());
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testRegeneratedBranchFailureClosesAdoptedFunctionsOnce() throws Exception {
        assertEveryGenerationFailure("SELECT x::TIMESTAMP ts, x FROM long_sequence(200) WHERE x IN (101, 200) AND "
                + TestFaultFunctionFactory.CALL + " LIMIT 1");
    }

    @Test
    public void testShowFactorySurvivesCompilerReset() throws Exception {
        // Code generation transfers ownership of the SHOW cursor factory to the caller, so
        // resetting the compiler must leave the caller's factory open and readable.
        assertMemoryLeak(() -> {
            createPartitionedTable("x");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final RecordCursorFactory factory = compiler
                        .compile("SHOW PARTITIONS FROM x", sqlExecutionContext)
                        .getRecordCursorFactory();
                try (RecordCursorFactory f = factory) {
                    compiler.clear();
                    assertHasRows(f);
                }
            }
        });
    }

    @Test
    public void testTableFunctionFactorySurvivesCompilerReset() throws Exception {
        assertMemoryLeak(() -> {
            createPartitionedTable("x");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final RecordCursorFactory factory = compiler
                        .compile("SELECT name FROM table_partitions('x')", sqlExecutionContext)
                        .getRecordCursorFactory();
                try (RecordCursorFactory f = factory) {
                    compiler.clear();
                    assertHasRows(f);
                }
            }
        });
    }

    @Test
    public void testUnionTailFailureClosesGroupedHeadFunctionsOnce() throws Exception {
        assertEveryGenerationFailure("SELECT x::TIMESTAMP ts, max(x) x FROM long_sequence(200) WHERE x IN (1, 101) AND "
                + TestFaultFunctionFactory.CALL + " GROUP BY ts "
                + "UNION ALL SELECT x::TIMESTAMP ts, x FROM long_sequence(200) WHERE x = 200 AND " + TestFaultFunctionFactory.CALL);
    }

    private static void assertHasRows(RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue("the factory must still be usable", cursor.hasNext());
        }
    }

    private static void createPartitionedTable(CharSequence tableName) throws Exception {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + tableName + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
        final TableToken tableToken = engine.verifyTableName(tableName);
        Assert.assertNotNull(tableToken);
    }

    private static boolean isSuppressedBy(Throwable primary, Throwable failure) {
        for (Throwable suppressed : primary.getSuppressed()) {
            if (suppressed == failure || isSuppressedBy(suppressed, failure)) {
                return true;
            }
        }
        return false;
    }

    private void assertLegacyConstructorFailuresCloseOnce(
            FaultMethod faultMethod,
            int workerCount,
            boolean parallelWindowJoinEnabled,
            String... queries
    ) throws Exception {
        final FaultInjectingConfiguration config =
                new FaultInjectingConfiguration(configuration, faultMethod, null, false);
        TestUtils.assertMemoryLeak(() -> {
            try (
                    CairoEngine faultEngine = new CairoEngine(config);
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(faultEngine, workerCount)
                            .with(faultEngine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null);
                    io.questdb.legacy.griffin.SqlCompiler compiler = LegacyPlannerImpl.getSqlCompiler(faultEngine)
            ) {
                context.setParallelWindowJoinEnabled(parallelWindowJoinEnabled);
                faultEngine.execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                faultEngine.execute("CREATE TABLE prices (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                faultEngine.execute("INSERT INTO trades VALUES ('a', 100.0, '2022-01-01T00:00:00.000000Z'), ('b', 200.0, '2022-01-01T00:01:00.000000Z')", context);
                faultEngine.execute("INSERT INTO prices VALUES ('a', 1.0, '2022-01-01T00:00:00.000000Z'), ('b', 2.0, '2022-01-01T00:01:00.000000Z')", context);

                for (String query : queries) {
                    TestFaultFunctionFactory.armCloseFailures(Integer.MAX_VALUE);
                    config.setArmed(true);
                    try {
                        try (RecordCursorFactory ignored = compiler.compile(query, context).getRecordCursorFactory()) {
                            Assert.fail("expected the injected " + faultMethod + " fault for query: " + query);
                        } catch (FaultInjectedException expected) {
                            // The failing shared factory constructor owns every adopted handle and
                            // must close each exactly once while legacy SqlCodeGenerator frees nothing.
                        }
                        Assert.assertTrue("query must instantiate test_fault(): " + query, TestFaultFunctionFactory.created() > 0);
                        Assert.assertEquals(
                                "each test_fault() must be closed exactly once for query: " + query,
                                TestFaultFunctionFactory.created(),
                                TestFaultFunctionFactory.closeCalls()
                        );
                    } finally {
                        config.setArmed(false);
                        TestFaultFunctionFactory.disarm();
                    }
                }
            }
        });
    }

    /**
     * Fails generation at each of its steps in turn, after binding prepared the counted functions,
     * while every created instance fails to close.
     */
    private void assertEveryGenerationFailure(String source) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts FROM long_sequence(50)) TIMESTAMP(ts)");
            final String query = "SELECT o.ts, o.x, l.c FROM (" + source + ") o "
                    + "JOIN LATERAL (SELECT count() c FROM u WHERE u.ts <= o.ts AND " + TestFaultFunctionFactory.CALL + ") l ON true ORDER BY o.x";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    GenerationStepContext context = new GenerationStepContext(engine)
            ) {
                final int[] steps = {0};
                context.setStep(() -> steps[0]++);
                compiler.compile(query, context).getRecordCursorFactory().close();
                final int stepCount = steps[0];
                Assert.assertTrue("generation must have steps", stepCount > 1);
                int totalCreated = 0;
                for (int i = 0; i < stepCount; i++) {
                    final int failingStep = i;
                    final OutOfMemoryError failure = new OutOfMemoryError("injected logical generation");
                    steps[0] = 0;
                    context.setStep(() -> {
                        if (steps[0]++ == failingStep) {
                            throw failure;
                        }
                    });
                    TestFaultFunctionFactory.armCloseFailures();
                    try {
                        try (RecordCursorFactory ignored = compiler.compile(query, context).getRecordCursorFactory()) {
                            Assert.fail("generation must fail");
                        } catch (OutOfMemoryError e) {
                            Assert.assertSame(failure, e);
                        }
                        totalCreated += TestFaultFunctionFactory.created();
                        Assert.assertEquals("each prepared function closes exactly once",
                                TestFaultFunctionFactory.created(), TestFaultFunctionFactory.closeCalls());
                        for (int j = 0, n = TestFaultFunctionFactory.closeFailureCount(); j < n; j++) {
                            Assert.assertTrue("close failures must not replace the primary error",
                                    isSuppressedBy(failure, TestFaultFunctionFactory.closeFailure(j)));
                        }
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                }
                Assert.assertTrue("must instantiate counted functions during generation", totalCreated > 0);
                context.setStep(null);
                assertQuery("SELECT x FROM long_sequence(2) WHERE x = 2").withCompiler(compiler).returns("x\n2\n");
            }
        });
    }
}
