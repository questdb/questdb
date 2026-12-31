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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

public class SqlFilterGenerationOwnershipTest extends AbstractCairoTest {
    private static final String QUERY = "SELECT * FROM f_owner WHERE id > 0 LIMIT owned_long($1)";

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = AsyncFilterConstructionFault.CONFIGURATION_FACTORY;
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testAsyncConstructorFailureClosesInputsOnce() throws Exception {
        assertFilter(true, (fixture, compiler) -> {
            final RuntimeException primary = new RuntimeException("filter construction");
            final RuntimeException cleanup = new RuntimeException("limit cleanup");
            fixture.failLongClose(cleanup);
            AsyncFilterConstructionFault.arm(primary);
            try {
                final RuntimeException actual = Assert.assertThrows(RuntimeException.class,
                        () -> compiler.compile(QUERY, sqlExecutionContext));
                Assert.assertSame(primary, actual);
                Assert.assertTrue(OwnershipFixture.hasSuppressed(actual, cleanup));
                fixture.assertAllClosedOnce();
            } finally {
                AsyncFilterConstructionFault.disarm();
            }
        });
    }

    @Test
    public void testSerialAndAsyncFactoriesOwnInputsAfterGeneratorCloses() throws Exception {
        for (int mode = 0; mode < 2; mode++) {
            final boolean isParallel = mode == 0;
            assertFilter(isParallel, (fixture, compiler) -> {
                try (RecordCursorFactory factory = compiler.compile(QUERY, sqlExecutionContext).getRecordCursorFactory()) {
                    final TextPlanSink plan = new TextPlanSink();
                    plan.of(factory, sqlExecutionContext);
                    TestUtils.assertContains(plan.getSink(), isParallel ? "Async Filter" : "Filter filter");
                    Assert.assertEquals(1, fixture.longCount());
                    if (isParallel) {
                        fixture.assertNoneClosed();
                    }
                    assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary()
                            .returns("id\n1\n2\n");
                }
                fixture.assertAllClosedOnce();
            });
        }
    }

    @Test
    public void testSerialUnusedLimitCloseFailureStillClosesInputs() throws Exception {
        assertFilter(false, (fixture, compiler) -> {
            final RuntimeException primary = new RuntimeException("unused limit cleanup");
            fixture.failLongClose(primary);
            final RecordCursorFactory factory = compiler.compile(QUERY, sqlExecutionContext).getRecordCursorFactory();
            final RuntimeException actual = Assert.assertThrows(RuntimeException.class, factory::close);
            Assert.assertSame(primary, actual);
            fixture.assertAllClosedOnce();
        });
    }

    @Test
    public void testWindowJoinCompileFailureReleasesStolenMasterFilter() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_JOIN_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wj_trades (sym SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE wj_prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wj_trades VALUES
                        ('a', 1.0, '2024-01-01T00:01:00Z'),
                        ('b', 0.0, '2024-01-01T00:02:00Z'),
                        ('a', 2.0, '2024-01-01T00:03:00Z')
                    """);
            execute("""
                    INSERT INTO wj_prices VALUES
                        ('a', 10.0, '2024-01-01T00:00:30Z'),
                        ('b', 20.0, '2024-01-01T00:01:30Z'),
                        ('a', 30.0, '2024-01-01T00:02:30Z')
                    """);
            final String sql = "SELECT t.ts, t.sym, sum(p.price) s FROM wj_trades t WINDOW JOIN wj_prices p ON (t.sym = p.sym) "
                    + "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING WHERE t.qty > 0";
            sqlExecutionContext.setParallelWindowJoinEnabled(true);
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                fixture.assertCompileOomSweep(compiler, sqlExecutionContext, sql);
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async Window Fast Join", "master filter: 0<qty")
                    .returns("""
                            ts\tsym\ts
                            2024-01-01T00:01:00.000000Z\ta\t10.0
                            2024-01-01T00:03:00.000000Z\ta\t30.0
                            """);
        });
    }

    private static void assertFilter(boolean isParallel, FilterAssertion assertion) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f_owner(id INT)");
            execute("INSERT INTO f_owner VALUES (1),(2),(3)");
            final int oldMode = sqlExecutionContext.getJitMode();
            final boolean wasParallel = sqlExecutionContext.isParallelFilterEnabled();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            sqlExecutionContext.setParallelFilterEnabled(isParallel);
            bindVariableService.clear();
            bindVariableService.setLong(0, 2);
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertion.run(fixture, compiler);
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
                sqlExecutionContext.setParallelFilterEnabled(wasParallel);
            }
            execute("DROP TABLE f_owner");
        });
    }

    @FunctionalInterface
    private interface FilterAssertion {
        void run(OwnershipFixture fixture, SqlCompilerImpl compiler) throws Exception;
    }
}
