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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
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
        assertLegacyFilter(true, (fixture, compiler) -> {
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
    public void testBatchGenerationFaultsCloseEveryFunctionOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a, x % 3 k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(30)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT x a, x % 3 k FROM long_sequence(5))");
            try (
                    OwnershipFixture fixture = new OwnershipFixture(engine);
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine)
            ) {
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    // owned_long is a runtime constant, so each takes a constant argument
                    for (String sql : new String[]{
                            "SELECT a + owned_long(1) o, a * owned_long(2) p FROM t",
                            "SELECT a FROM t WHERE a > owned_long(2) AND k < owned_long(9)",
                            "SELECT k, sum(a + owned_long(1)) s, max(a * owned_long(2)) m FROM t GROUP BY k",
                            "SELECT a FROM t ORDER BY a + owned_long(1) DESC, k * owned_long(2) LIMIT 5",
                            "SELECT a, sum(a * owned_long(2)) OVER (PARTITION BY k ORDER BY ts) w FROM t",
                            "SELECT t.a, u.a b FROM t JOIN u ON t.k = u.k AND t.a > u.a + owned_long(1)"
                    }) {
                        fixture.assertLongInstantiationFaultSweep(compiler, sqlExecutionContext, sql);
                        fixture.failLongClose(new RuntimeException("owned_long close"));
                        fixture.assertLongInstantiationFaultSweep(compiler, sqlExecutionContext, sql);
                        fixture.failLongClose(null);
                    }
                    // the plan compiles both columns and frees them, then the build does: the second column's kernel fails to
                    // compile in each
                    final String sql = "SELECT owned_long(a) o, owned_long(k) p FROM t";
                    int instantiationCount = 0;
                    for (int compilation = 2; compilation < 5; compilation += 2) {
                        fixture.reset();
                        fixture.failLongCompilation(compilation);
                        final SqlException failure = Assert.assertThrows(SqlException.class, () -> compiler.compile(sql, sqlExecutionContext));
                        Assert.assertEquals(sql.lastIndexOf("owned_long"), failure.getPosition());
                        TestUtils.assertEquals(OwnershipFixture.LONG_COMPILATION_FAULT, failure.getFlyweightMessage());
                        fixture.assertAllClosedOnce();
                        instantiationCount = fixture.longCount();
                    }
                    // only the built projection's copy of the first column, the last one, fails to close
                    Assert.assertEquals(3, instantiationCount);
                    final RuntimeException closeFailure = new RuntimeException("owned_long close");
                    fixture.reset();
                    fixture.failLongClose(closeFailure, instantiationCount - 1);
                    final SqlException thrown = Assert.assertThrows(SqlException.class, () -> compiler.compile(sql, sqlExecutionContext));
                    TestUtils.assertEquals(OwnershipFixture.LONG_COMPILATION_FAULT, thrown.getFlyweightMessage());
                    Assert.assertTrue(OwnershipFixture.hasSuppressed(thrown, closeFailure));
                    fixture.failLongCompilation(-1);
                    fixture.failLongClose(null);
                    fixture.assertAllClosedOnce();
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
        });
    }

    @Test
    public void testBatchJoinClosesEveryInputOnFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (OwnershipFixture fixture = new OwnershipFixture(engine)) {
                bindVariableService.setLong(0, 1);
                final String input = "(t WHERE x > owned_long($1))";
                for (String sql : new String[]{
                        "SELECT m.x, s.x, q.x FROM " + input + " m HORIZON JOIN " + input
                                + " s HORIZON JOIN " + input + " q LIST (0s) AS h",
                        "SELECT /*+ markout_horizon(m o) */ m.x, o.x, m.ts + o.x ht FROM " + input
                                + " m CROSS JOIN (SELECT x FROM long_sequence(owned_long($1))) o ORDER BY m.ts + o.x",
                        "SELECT sum(s.x + owned_long($1)), max(s.x + owned_long($1)) FROM t m WINDOW JOIN t s "
                                + "ON (s.x > m.x + owned_long($1)) RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"
                }) {
                    fixture.reset();
                    final RecordCursorFactory factory = select(sql);
                    final RuntimeException failure = new RuntimeException(sql);
                    fixture.failLiveLongClose(failure);
                    Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, factory::close));
                    fixture.assertAllClosedOnce();
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testBatchCursorOnlyExtensionRunsLikeLegacy() throws Exception {
        // a table function whose factory serves no batches runs on the batch engine through its own cursor: each
        // statement returns or writes what legacy's does, and closes every factory of the call once
        assertMemoryLeak(() -> {
            execute("create table dest (id int)");
            execute("create table cursor_symbols (k symbol)");
            execute("insert into cursor_symbols values ('a'), (null)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try (OwnershipFixture fixture = new OwnershipFixture(engine)) {
                fixture.table("id", ColumnType.INT);
                fixture.table("k", ColumnType.VARCHAR);
                for (String sql : new String[]{
                        "select x from long_sequence(2) where x != (select max(id) from owned_table(0))",
                        "select id from owned_table(0) union all select id from owned_table(0)",
                        "select k, k in owned_table(1) m from cursor_symbols"
                }) {
                    final String[] outcomes = new String[2];
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        fixture.reset();
                        final StringSink rows = new StringSink();
                        printSql(sql, rows);
                        outcomes[mode.ordinal()] = rows.toString();
                        Assert.assertTrue(sql, fixture.tableCount() > 0);
                        fixture.assertAllClosedOnce();
                    }
                    TestUtils.assertEquals(sql, outcomes[QueryEngine.LEGACY.ordinal()], outcomes[QueryEngine.BATCH.ordinal()]);
                }
                for (String sql : new String[]{
                        "insert into dest select id from owned_table(0)",
                        "insert into dest select 42 from cursor_symbols where k in owned_table(1)",
                        "create table made as (select id from owned_table(0))"
                }) {
                    final String[] outcomes = new String[2];
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        fixture.reset();
                        execute(sql);
                        Assert.assertTrue(sql, fixture.tableCount() > 0);
                        fixture.assertAllClosedOnce();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        final StringSink rows = new StringSink();
                        printSql(sql.startsWith("create") ? "select * from made" : "select count() from dest", rows);
                        outcomes[mode.ordinal()] = rows.toString();
                        execute(sql.startsWith("create") ? "drop table made" : "truncate table dest");
                    }
                    TestUtils.assertEquals(sql, outcomes[QueryEngine.LEGACY.ordinal()], outcomes[QueryEngine.BATCH.ordinal()]);
                }
                Assert.assertEquals(TableUtils.TABLE_DOES_NOT_EXIST, engine.getTableStatus("made"));
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testBatchTableFunctionCloseFailureReachesCaller() throws Exception {
        // the batch factory owns the factory of a table function that serves no batches: it opens the factory's cursor
        // once per execution and closes the factory once, and the factory's close failure reaches the caller
        assertMemoryLeak(() -> {
            try (OwnershipFixture fixture = new OwnershipFixture(engine)) {
                final RuntimeException closeFailure = new RuntimeException("table close");
                fixture.table("id", ColumnType.INT).closeFailure = closeFailure;
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final RecordCursorFactory factory = compiler.compile("SELECT * FROM owned_table(0)", sqlExecutionContext).getRecordCursorFactory();
                    fixture.assertNoneClosed();
                    fixture.assertNoTableCursorOpened();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(1, fixture.tableCursorOpens());
                    Assert.assertSame(closeFailure, Assert.assertThrows(RuntimeException.class, factory::close));
                    fixture.assertAllClosedOnce();
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
        });
    }

    @Test
    public void testBoundDependencyInspectionClosesSourcesWithoutOpeningThem() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table dependency (id int)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try (OwnershipFixture fixture = new OwnershipFixture(engine); SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final OwnershipFixture.TableSpec table = fixture.table("id", ColumnType.INT);
                final String sql = "select a.id from dependency a join owned_table(0) b on a.id=b.id";
                final ObjList<TableToken> dependencies = new ObjList<>();
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    fixture.reset();
                    table.closeFailure = null;
                    compiler.generateExecutionModel(sql, sqlExecutionContext);
                    final int[] visits = {0};
                    dependencies.clear();
                    compiler.collectTableDependencies(dependencies, source -> visits[0]++);
                    Assert.assertEquals(1, visits[0]);
                    Assert.assertEquals(1, dependencies.size());
                    Assert.assertEquals(engine.getTableTokenIfExists("dependency"), dependencies.getQuick(0));
                    fixture.assertNoTableCursorOpened();
                    fixture.assertAllClosedOnce();

                    fixture.reset();
                    table.closeFailure = new RuntimeException("source close");
                    final RuntimeException failure = new RuntimeException("visit source");
                    compiler.generateExecutionModel(sql, sqlExecutionContext);
                    final RuntimeException actual = Assert.assertThrows(RuntimeException.class, () ->
                            compiler.collectTableDependencies(dependencies, source -> { throw failure; }));
                    Assert.assertSame(failure, actual);
                    Assert.assertTrue(OwnershipFixture.hasSuppressed(actual, table.closeFailure));
                    fixture.assertNoTableCursorOpened();
                    fixture.assertAllClosedOnce();
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testSerialAndAsyncFactoriesOwnInputsAfterGeneratorCloses() throws Exception {
        for (int mode = 0; mode < 2; mode++) {
            final boolean isParallel = mode == 0;
            assertLegacyFilter(isParallel, (fixture, compiler) -> {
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
        assertLegacyFilter(false, (fixture, compiler) -> {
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

    private static void assertLegacyFilter(boolean isParallel, FilterAssertion assertion) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f_owner(id INT)");
            execute("INSERT INTO f_owner VALUES (1),(2),(3)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final int oldMode = sqlExecutionContext.getJitMode();
            final boolean wasParallel = sqlExecutionContext.isParallelFilterEnabled();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            sqlExecutionContext.setParallelFilterEnabled(isParallel);
            bindVariableService.clear();
            bindVariableService.setLong(0, 2);
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertion.run(fixture, compiler);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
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
