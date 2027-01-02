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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.AssumptionViolatedException;
import org.junit.Test;

/**
 * The suite runs one query engine, chosen in one place ({@code -Dquestdb.test.query.engine=legacy|batch}).
 * A test gets its configuration through {@link Overrides} ({@code AbstractCairoTest}),
 * {@link DefaultTestCairoConfiguration} (direct instantiation), or the generated {@code server.conf}
 * ({@code AbstractBootstrapTest}); a path that sets no engine follows the shipped default, so changing that
 * default would move its coverage without failing anything. This class asserts the first two paths and
 * {@link BootstrapQueryEngineTest} the third.
 */
public class TestQueryEngineSwitchTest extends AbstractCairoTest {

    @Test
    public void testAssumeHelpersGateOnActiveSuiteEngine() {
        if (Overrides.isBatchTestEngine()) {
            Overrides.assumeBatchEngine("active engine is batch");
            final AssumptionViolatedException e = Assert.assertThrows(
                    AssumptionViolatedException.class,
                    () -> Overrides.assumeLegacyEngine("legacy-only check")
            );
            TestUtils.assertContains(e.getMessage(), "legacy-only check");
        } else {
            Overrides.assumeLegacyEngine("active engine is legacy");
            final AssumptionViolatedException e = Assert.assertThrows(
                    AssumptionViolatedException.class,
                    () -> Overrides.assumeBatchEngine("batch-only check")
            );
            TestUtils.assertContains(e.getMessage(), "batch-only check");
        }
    }

    @Test
    public void testEveryConfigurationPathAgreesOnTheSuiteQueryEngine() {
        final QueryEngine expected = Overrides.getTestQueryEngine();
        Assert.assertNotNull(
                "questdb.test.query.engine must name a real query engine, was: " + Overrides.TEST_QUERY_ENGINE,
                expected
        );
        Assert.assertEquals(expected == QueryEngine.BATCH, Overrides.isBatchTestEngine());
        Assert.assertEquals(expected == QueryEngine.BATCH, isBatchEngine());

        // Path 1: the configuration and execution context this test itself is running under.
        Assert.assertEquals(
                "the running test configuration must use the suite query engine",
                expected,
                configuration.getSqlQueryEngine()
        );
        Assert.assertEquals(
                "the running execution context must start on the suite query engine",
                expected,
                sqlExecutionContext.getQueryEngine()
        );

        // Path 2: direct instantiation, used by tests that build their own configuration.
        Assert.assertEquals(
                "DefaultTestCairoConfiguration must use the suite query engine",
                expected,
                new DefaultTestCairoConfiguration(root).getSqlQueryEngine()
        );

        // Path 3: Overrides properties path, switched on by any unrelated property override.
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_MODEL_POOL_CAPACITY, 17);
        final CairoConfiguration viaProperties = engine.getConfiguration();
        Assert.assertTrue(
                "the override must have switched this test to the properties path",
                node1.getConfigurationOverrides().isPropertySet(PropertyKey.CAIRO_SQL_COPY_MODEL_POOL_CAPACITY)
        );
        Assert.assertEquals(
                "Overrides properties configuration must use the suite query engine",
                expected,
                viaProperties.getSqlQueryEngine()
        );
    }

    @Test
    public void testParseTestQueryEngineAndBatchReadModeValidateValues() {
        Assert.assertEquals(QueryEngine.LEGACY, Overrides.parseTestQueryEngine("legacy"));
        Assert.assertEquals(QueryEngine.LEGACY, Overrides.parseTestQueryEngine("LEGACY"));
        Assert.assertEquals(QueryEngine.BATCH, Overrides.parseTestQueryEngine("batch"));
        Assert.assertEquals(QueryEngine.BATCH, Overrides.parseTestQueryEngine("BATCH"));
        Assert.assertEquals(QueryEngine.BATCH, Overrides.parseTestQueryEngine("Batch"));

        for (String invalid : new String[]{null, "", "unknown", "random", "rust", "both"}) {
            final IllegalArgumentException e = Assert.assertThrows(
                    IllegalArgumentException.class,
                    () -> Overrides.parseTestQueryEngine(invalid)
            );
            TestUtils.assertContains(e.getMessage(), "questdb.test.query.engine must name a query engine (legacy or batch)");
        }

        Assert.assertEquals(ScanReadMode.MMAP, Overrides.parseTestBatchReadMode("mmap"));
        Assert.assertEquals(ScanReadMode.IO, Overrides.parseTestBatchReadMode("io"));
        Assert.assertEquals(ScanReadMode.DIRECT_IO, Overrides.parseTestBatchReadMode("direct_io"));

        for (String invalid : new String[]{null, "", "unknown", "random"}) {
            final IllegalArgumentException e = Assert.assertThrows(
                    IllegalArgumentException.class,
                    () -> Overrides.parseTestBatchReadMode(invalid)
            );
            TestUtils.assertContains(e.getMessage(), "questdb.test.batch.read.mode must name a read mode (mmap, io, or direct_io)");
        }
    }

    @Test
    public void testReadModeConfigurationPathsAgree() {
        final DefaultTestCairoConfiguration directConfig = new DefaultTestCairoConfiguration(root);
        Assert.assertEquals(
                "DefaultTestCairoConfiguration and running test configuration must agree on batch read mode",
                configuration.getBatchReadMode(),
                directConfig.getBatchReadMode()
        );

        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_MODEL_POOL_CAPACITY, 17);
        final CairoConfiguration viaProperties = engine.getConfiguration();
        Assert.assertEquals(
                "Overrides properties path must agree on batch read mode",
                configuration.getBatchReadMode(),
                viaProperties.getBatchReadMode()
        );
    }

    @Test
    public void testShippedDefaultAndSuiteDefault() {
        // The shipped default is asserted unconditionally: no sweep flag may move DefaultCairoConfiguration.
        Assert.assertEquals(
                "the shipped default query engine is legacy",
                QueryEngine.LEGACY,
                new DefaultCairoConfiguration(root).getSqlQueryEngine()
        );
        // The suite default is asserted only when nobody explicitly set -Dquestdb.test.query.engine.
        Assume.assumeFalse(
                "explicit -Dquestdb.test.query.engine=" + Overrides.TEST_QUERY_ENGINE
                        + ": sweeping, so the suite-default pin does not apply",
                Overrides.TEST_QUERY_ENGINE_EXPLICIT
        );
        Assert.assertEquals(
                "the suite default query engine is batch when unset",
                QueryEngine.BATCH,
                Overrides.getTestQueryEngine()
        );
        Assert.assertTrue(Overrides.isBatchTestEngine());
    }

    @Test
    public void testWithQueryEngineRestoresPreviousEngineOnSuccessAndException() throws Exception {
        final QueryEngine initial = sqlExecutionContext.getQueryEngine();
        final QueryEngine other = initial == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;

        // Default-context overload: restores on normal completion.
        withQueryEngine(other, () -> Assert.assertEquals(other, sqlExecutionContext.getQueryEngine()));
        Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());

        // Default-context overload: restores when the body throws.
        final IllegalStateException boom1 = Assert.assertThrows(
                IllegalStateException.class,
                () -> withQueryEngine(other, () -> {
                    Assert.assertEquals(other, sqlExecutionContext.getQueryEngine());
                    throw new IllegalStateException("default-context boom");
                })
        );
        Assert.assertEquals("default-context boom", boom1.getMessage());
        Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());

        // Explicit-context overload: restores on both normal completion and throw without touching the shared context.
        try (SqlExecutionContextImpl customContext = new SqlExecutionContextImpl(engine, 1)) {
            customContext.setQueryEngine(initial);
            withQueryEngine(other, customContext, () -> {
                Assert.assertEquals(other, customContext.getQueryEngine());
                Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());
            });
            Assert.assertEquals(initial, customContext.getQueryEngine());

            final IllegalStateException boom2 = Assert.assertThrows(
                    IllegalStateException.class,
                    () -> withQueryEngine(other, customContext, () -> {
                        Assert.assertEquals(other, customContext.getQueryEngine());
                        throw new IllegalStateException("explicit-context boom");
                    })
            );
            Assert.assertEquals("explicit-context boom", boom2.getMessage());
            Assert.assertEquals(initial, customContext.getQueryEngine());
            Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());
        }
    }
}
